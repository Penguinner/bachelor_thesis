use crate::{
    AFFILIATIONS_FILE, ALIAS_FILE, AUTHOR_FILE, AUTHOR_WEBSITES_FILE, Dataset, EDITOR_FILE,
    PUBLICATION_AUTHORS_FILE, PUBLICATION_EDITOR_FILE, PUBLICATION_FILE, PUBLISHER_FILE,
    REFERENCE_FILE, RESOURCES_FILE, VENUE_FILE,
};
use bollard::Docker;
use bollard::models::{ContainerCreateBody, HostConfig, PortBinding};
use bollard::plugin::{Mount, MountType};
use bollard::query_parameters::{
    CreateContainerOptionsBuilder, LogsOptionsBuilder, PruneBuildOptions, PruneImagesOptions,
    RestartContainerOptions,
};
use futures::{StreamExt, TryStreamExt};
use log::{debug, info};
use postgres::{Client, NoTls};
use regex::Regex;
use std::collections::HashMap;
use std::error::Error;
use std::fs::{File, create_dir_all, remove_dir_all};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::Command;
use std::sync::OnceLock;
use std::thread::sleep;
use std::time::{Duration, Instant};
use std::{eprintln, format, panic, vec};
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

/// Connection for PostgreSQL Database
pub struct PostgresConnection {
    dataset: Dataset,
    client: Client,
    docker_id: String,
    log_rx: mpsc::Receiver<String>,
    rt: Runtime,
}

impl PostgresConnection {
    /// Create new [`PostgresConnection`] and its docker container
    pub fn new(dataset: &Dataset) -> Result<Self, Box<dyn Error>> {
        // Create directory for postgres data
        create_dir_all(format!("/extern/data/{}-postgresql", dataset.name()))?;
        // Get dependencies
        dataset.get_sql_dependencies();
        // Startup Docker container
        info!("Starting postgres container");
        let rt = Runtime::new()?;
        let handle = rt.handle();
        let id = handle.block_on(async {
            let docker = Docker::connect_with_defaults().unwrap();
            let mut image = "postgres:19.0-trixie";

            // Switch image to postgis for spatial
            if dataset.is_geo() {
                image = "postgis/postgis:19-3.7";
            }

            // Create Image
            docker
                .create_image(
                    Some(
                        bollard::query_parameters::CreateImageOptionsBuilder::default()
                            .from_image(image)
                            .build(),
                    ),
                    None,
                    None,
                )
                .try_collect::<Vec<_>>()
                .await
                .expect("Failed Creating Docker Image");

            let mut port_bindings = HashMap::new();
            port_bindings.insert(
                "5432/tcp".to_string(),
                Some(vec![PortBinding {
                    host_ip: Some("0.0.0.0".to_string()),
                    host_port: Some("5432".to_string()),
                }]),
            );

            // Create Container
            let config = ContainerCreateBody {
                image: Some(image.into()),
                env: Some(vec![
                    "POSTGRES_PASSWORD=password".to_string(),
                    "POSTGRES_USER=postgres".to_string(),
                    "POSTGRES_DB=database".to_string(),
                    "PGDATA=/var/lib/postgresql".to_string(),
                ]),
                cmd: Some(vec![
                    "-c".to_string(),
                    "log_min_duration_statement=0".to_string(),
                    "-c".to_string(),
                    "statement_timeout=600s".to_string(),
                ]),
                host_config: Some(HostConfig {
                    port_bindings: Some(port_bindings),
                    memory: Some(103079215104), // 96 GB in bytes
                    mounts: Some(vec![Mount {
                        target: Some("/var/lib/postgresql".to_string()),
                        source: Some(format!("/extern/data/{}-postgresql", dataset.name())),
                        typ: Some(MountType::BIND),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
                exposed_ports: Some(vec![String::from("5432/tcp")]),
                ..Default::default()
            };

            let options = CreateContainerOptionsBuilder::default()
                .name("postgres")
                .build();

            let id = docker
                .create_container(Some(options), config)
                .await
                .expect("Failed to create Docker Container")
                .id;
            // Start Container
            docker
                .start_container(
                    &id,
                    None::<bollard::query_parameters::StartContainerOptions>,
                )
                .await
                .expect("Failed to start Docker Container");
            id
        });
        // Create log reader
        let (tx, log_rx) = mpsc::channel::<String>(256);
        {
            let container = id.clone();
            rt.spawn(async move {
                let docker = Docker::connect_with_defaults().unwrap();
                let options = Some(
                    LogsOptionsBuilder::new()
                        .stdout(true)
                        .follow(true)
                        .tail("0")
                        .stderr(true)
                        .build(),
                );

                let mut stream = docker.logs(&container, options);
                let mut buf = String::new();
                while let Some(item) = stream.next().await {
                    match item {
                        Ok(out) => {
                            buf.push_str(&out.to_string());
                            while let Some(nl) = buf.find('\n') {
                                let line: String = buf.drain(..=nl).collect();
                                if tx.send(line).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            debug!("log stream error: {e}");
                            eprintln!("log stream error: {e}")
                        }
                    }
                }
            });
        }

        // Connect to Postgres DB
        let client = create_client();
        let mut conn = PostgresConnection {
            dataset: dataset.clone(),
            client,
            docker_id: id,
            rt,
            log_rx,
        };
        // Additional initialization depending on dataset
        info!("Starting Postgres preprocessing");
        let pre_insert = Instant::now();
        match dataset {
            Dataset::Dblp => {
                conn.create_tables_dblp();
                conn.insert_dblp_data();
            }
            Dataset::OsmPlanet => {
                let _ = conn.client.execute("CREATE EXTENSION postgis;", &[]);
                conn.insert_osm_data();
            }
        }
        let duration = Instant::now() - pre_insert;
        info!("Finished Postgres preprocessing with duration: {duration:?}");
        info!("Finished creating Postgres client");
        Ok(conn)
    }

    /// Restart Docker container to ensure cold running condition
    pub fn cooldown(&mut self) {
        self.rt.block_on(async {
            let docker = Docker::connect_with_defaults().unwrap();
            docker
                .restart_container(&self.docker_id, Some(RestartContainerOptions::default()))
                .await
                .expect("restart failed")
        });

        self.client = create_client();

        self.log_rx = self.create_log_reader();

        self.flush_logs();
    }

    /// Load OSM planet data to postgres via osm2pgsql
    fn insert_osm_data(&self) {
        let osm2pgsql = Command::new("bash")
            .args([
                "-c",
                "osm2pgsql -c -d database -U postgres -H 172.17.0.1 -P 5432 --latlong /extern/data/planet-latest.osm.pbf",
            ])
            .output()
            .unwrap();
        debug!("status: {}", osm2pgsql.status);
        debug!("stdout:\n{}", String::from_utf8_lossy(&osm2pgsql.stdout));
        debug!("stderr:\n{}", String::from_utf8_lossy(&osm2pgsql.stderr));
        info!("Finished creating tables and inserting data for OSM");
    }

    /// Create all tables necessary for the dblp dataset
    pub fn create_tables_dblp(&mut self) {
        let mut file = File::open("create_tables_dblp.sql").unwrap();
        let mut query = String::new();
        file.read_to_string(&mut query).unwrap();
        self.client.batch_execute(&query).unwrap();
        info!("Finished creating tables DBLP");
    }

    /// Reads the different csv files generated by the parser and reads them into the database via CSV Reader
    pub fn insert_dblp_data(&mut self) {
        let queries = [
            ("Venues", VENUE_FILE),
            ("Publishers", PUBLISHER_FILE),
            ("Editors", EDITOR_FILE),
            ("Authors", AUTHOR_FILE),
            ("Publications", PUBLICATION_FILE),
            ("Resources", RESOURCES_FILE),
            ("PublicationEditors", PUBLICATION_EDITOR_FILE),
            ("Reference", REFERENCE_FILE),
            ("PublicationAuthors", PUBLICATION_AUTHORS_FILE),
            ("AuthorWebsites", AUTHOR_WEBSITES_FILE),
            ("Affiliations", AFFILIATIONS_FILE),
            ("Alias", ALIAS_FILE),
        ];
        let mut transaction = self.client.transaction().unwrap();
        // Iterate over the tables to add
        for (table, file) in queries.iter() {
            let file = File::open(file).unwrap();
            let mut reader = BufReader::new(file);
            let mut sink = transaction
                .copy_in(&format!(
                    "COPY {} FROM STDIN (FORMAT CSV, DELIMITER E'\\t', HEADER true)",
                    table
                ))
                .unwrap();

            let mut buffer = String::new();
            loop {
                let bytes_read = reader.read_line(&mut buffer).unwrap();
                if bytes_read == 0 {
                    break;
                }
                sink.write_all(buffer.as_ref()).unwrap();
                buffer.clear();
            }
            sink.finish().unwrap();
        }
        transaction.commit().unwrap();
        info!("Inserted DBLP data into Postgres");
    }

    /// Create a mpsc receiver to read the postgres logs while they are created
    fn create_log_reader(&self) -> mpsc::Receiver<String> {
        // Create log reader
        let (tx, log_rx) = mpsc::channel::<String>(256);
        let container = self.docker_id.clone();
        self.rt.spawn(async move {
            let docker = Docker::connect_with_defaults().unwrap();
            let options = Some(
                LogsOptionsBuilder::new()
                    .stdout(true)
                    .follow(true)
                    .tail("0")
                    .stderr(true)
                    .build(),
            );

            let mut stream = docker.logs(&container, options);
            let mut buf = String::new();
            while let Some(item) = stream.next().await {
                match item {
                    Ok(out) => {
                        buf.push_str(&out.to_string());
                        while let Some(nl) = buf.find('\n') {
                            let line: String = buf.drain(..=nl).collect();
                            if tx.send(line).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(e) => {
                        debug!("log stream error: {e}");
                        eprintln!("log stream error: {e}")
                    }
                }
            }
        });
        log_rx
    }

    /// Reads postgres logs and returns latest runtime in ms
    pub fn read_latest_duration(&mut self) -> Result<u128, Box<dyn Error>> {
        const QUIET: Duration = Duration::from_millis(50);
        const DEADLINE: Duration = Duration::from_secs(60);
        let deadline = Instant::now() + DEADLINE;
        let mut duration = QueryTiming::new_empty();

        loop {
            let now = Instant::now();
            if now >= deadline {
                return Err("timed out waiting for query timing".into());
            }
            let wait = QUIET.min(deadline - now);
            let res = self
                .rt
                .block_on(async { tokio::time::timeout(wait, self.log_rx.recv()).await });
            match res {
                Ok(Some(line)) => {
                    if let Some((phase, stmt_id, ms)) = parse_duration_ms(&line) {
                        if !duration.check_same_statement(&stmt_id) {
                            continue;
                        }
                        // Adds different Query processing phases together for total time
                        match phase {
                            TimingPhase::Bind => duration.bind = ms,
                            TimingPhase::Parse => duration.parse = ms,
                            TimingPhase::Execute => {
                                duration.execute = ms;

                                return Ok(duration.total());
                            }
                        }
                    }
                }
                Ok(None) => return Err("log stream ended".into()),
                Err(_elapsed) => {}
            }
        }
    }

    /// Flush logs from mpsc receiver
    pub fn flush_logs(&mut self) {
        while self.log_rx.try_recv().is_ok() {}
    }

    /// Run a test query on the PostgreSQL database.
    pub fn run_test_query(&mut self, query: &str) -> Result<u128, Box<dyn Error>> {
        self.flush_logs();
        // Execute Query
        let stmt = self.client.prepare(query)?;
        let response = self.client.query(&stmt, &[]);
        // Write Result info to log
        let result: Result<u128, Box<dyn Error>> = match response {
            Ok(data) => {
                // Get columns from first row
                let duration = self.read_latest_duration()?;
                let columns = stmt.columns().len();
                let rows = data.len();

                info!(
                    "Query: {0}\nDuration: {1}\nResult Size: Columns {2} Rows {3}\n",
                    query, duration, columns, rows
                );
                Ok(duration)
            }
            Err(e) => {
                if let Some(db_error) = e.as_db_error() {
                    info!("Query: {0} failed\n{1}", query, db_error.message());
                } else {
                    info!("Query: {0} failed\n{1}", query, e);
                }
                Err(e.into())
            }
        };
        result
    }

    // Close connection by stopping and removing the container.
    pub fn close(&mut self) -> Result<(), Box<dyn Error>> {
        //Stop docker container
        info!("Stopping postgres container");
        self.rt.block_on(async {
            let docker = Docker::connect_with_defaults().unwrap();

            docker
                .stop_container(
                    self.docker_id.as_str(),
                    None::<bollard::query_parameters::StopContainerOptions>,
                )
                .await
                .unwrap();

            docker
                .remove_container(
                    self.docker_id.as_str(),
                    None::<bollard::query_parameters::RemoveContainerOptions>,
                )
                .await
                .unwrap();
            docker.prune_build(None::<PruneBuildOptions>).await.unwrap();
            docker
                .prune_images(None::<PruneImagesOptions>)
                .await
                .unwrap();
        });
        // Remove mounted files from host
        remove_dir_all(format!("/extern/data/{}-postgresql", self.dataset.name()))?;
        Ok(())
    }
}

impl Drop for PostgresConnection {
    fn drop(&mut self) {
        self.close().unwrap();
    }
}

/// Create a new client to access the database
pub fn create_client() -> Client {
    let host = if cfg!(target_os = "linux") {
        "172.17.0.1"
    } else {
        "host.docker.internal"
    };
    let conn_str = format!(
        "user=postgres password=password host={} dbname=database",
        host
    );
    // Attempt to connect to Postgres DB
    const DEADLINE: Duration = Duration::from_secs(60);
    let deadline = Instant::now() + DEADLINE;
    let mut attempt: u32 = 0;
    loop {
        attempt += 1;
        match Client::connect(&conn_str, NoTls) {
            Ok(mut cli) => match cli.simple_query("SELECT 1") {
                Ok(_) => {
                    info!("postgres ready after {attempt} attemps(s)");
                    return cli;
                }
                Err(e) if is_starting_up(&e) => {
                    info!("postgres still starting up (attempt {attempt})");
                }
                Err(e) => {
                    panic!("postgres query failed: {e}");
                }
            },
            Err(e) => {
                debug!("{}", e)
            }
        }

        if Instant::now() >= deadline {
            panic!("postgres not ready after {DEADLINE:?} ({attempt} attempts)")
        }
        sleep(Duration::from_millis(200));
    }
}

/// Check if the Docker container is still starting up or has some other problem
fn is_starting_up(err: &postgres::Error) -> bool {
    // 57P03 = cannot_connect_now: "the database system is starting up"
    if let Some(code) = err.code().map(|c| c.code()) {
        code == "57P03"
    } else {
        false
    }
}

/// Parses duration from log line to [`TimingPhase`], stmt_id and time in ms
fn parse_duration_ms(line: &str) -> Option<(TimingPhase, String, f64)> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"duration:\s+(\d+(?:\.\d+)?)\s+ms\s+(parse|bind|execute)\s+(s\d+)").unwrap()
    });
    let caps = re.captures(line)?;
    let ms: f64 = caps.get(1)?.as_str().parse().ok()?;
    let phase = match caps.get(2)?.as_str() {
        "parse" => TimingPhase::Parse,
        "bind" => TimingPhase::Bind,
        "execute" => TimingPhase::Execute,
        _ => return None,
    };
    let stmt_id = caps.get(3)?.as_str().to_string();
    Some((phase, stmt_id, ms))
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum TimingPhase {
    Parse,
    Bind,
    Execute,
}

pub struct QueryTiming {
    pub stmt_id: String,
    pub parse: f64,
    pub bind: f64,
    pub execute: f64,
}

impl QueryTiming {
    pub fn new_empty() -> QueryTiming {
        QueryTiming {
            stmt_id: String::new(),
            parse: 0.0,
            bind: 0.0,
            execute: 0.0,
        }
    }

    pub fn check_same_statement(&mut self, stmt_id: &String) -> bool {
        if self.stmt_id.is_empty() {
            self.stmt_id = stmt_id.to_string();
        }
        self.stmt_id.eq(stmt_id)
    }

    pub fn total(&self) -> u128 {
        let total_f64: f64 = self.parse + self.bind + self.execute;

        total_f64.round() as u128
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_eq;

    #[test]
    fn test_duration_parse() {
        let result = parse_duration_ms("duration: 20.000 ms execute s21");
        assert!(result.is_some());
        let tuple = result.unwrap();
        assert_eq!(tuple.0, TimingPhase::Execute);
        assert_eq!(tuple.1, "s21".to_string());
        assert_eq!(tuple.2, 20.0f64);

        assert!(parse_duration_ms("Test Test").is_none())
    }
}
