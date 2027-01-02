use crate::{
    AFFILIATIONS_FILE, ALIAS_FILE, AUTHOR_FILE, AUTHOR_WEBSITES_FILE, EDITOR_FILE,
    PUBLICATION_AUTHORS_FILE, PUBLICATION_EDITOR_FILE, PUBLICATION_FILE, PUBLISHER_FILE,
    REFERENCE_FILE, RESOURCES_FILE, VENUE_FILE,
};
use duckdb::{Config, Connection};
use log::info;
use std::error::Error;
use std::fs;
use std::fs::File;
use std::io::Read;
use std::ops::Mul;
use std::time::Instant;

use crate::Dataset;

/// Connection for a DuckDB Database
pub struct DuckDBConnection {
    connection: Connection,
}

impl DuckDBConnection {
    /// Create a new [`DuckDBConnection`] from a [`Dataset`]
    pub fn new(dataset: &Dataset) -> Result<DuckDBConnection, Box<dyn Error>> {
        info!("Creating DuckDB connection");
        dataset.get_sql_dependencies();
        // Create DuckDB database at db.duckdb
        let config = Config::default()
            .max_memory("96GB")?
            .with("max_execution_time", "600000")?;
        let mut conn = DuckDBConnection {
            connection: Connection::open_with_flags("db.duckdb", config).unwrap(),
        };
        // Additional initialization depending on dataset
        info!("Starting DuckDB preprocessing");
        let pre_insert = Instant::now();
        match dataset {
            Dataset::Dblp => {
                conn.create_tables_dblp();
                conn.insert_dblp_data();
            }
            Dataset::OsmPlanet => {
                conn.load_spatial_module();
                conn.load_osm_planet_data();
            }
        }
        let duration = Instant::now() - pre_insert;
        info!("Finished DuckDB preprocessing with duration: {duration:?}");
        // Activate Profiling for query timing
        conn.activate_profiling();
        Ok(conn)
    }

    /// Flushes the statement cache to ensure cold queries
    pub fn cooldown(&mut self) {
        self.connection.flush_prepared_statement_cache();
    }

    /// Activates DuckDBs profiling to time queries
    fn activate_profiling(&self) {
        info!("Enabling Profiling");
        self.connection
            .execute("CALL enable_profiling(format:='no_output', coverage:='all', metrics:=['query.total_time']);", [])
            .unwrap();
    }

    /// Reads the query duration from the profiling
    fn read_duration_from_profiling(&self) -> Result<u128, Box<dyn Error>> {
        match self.connection.get_profiling_info() {
            Some(infos) => {
                let duration = infos
                    .children
                    .first()
                    .unwrap()
                    .metrics
                    .get("total_time")
                    .unwrap()
                    .parse::<f64>()
                    .unwrap()
                    .mul(1000.0)
                    .round();
                Ok(duration as u128)
            }
            None => Err("No profiling stats could be read. Check if profiling is enabled".into()),
        }
    }

    /// Installs and loads the DuckDB spatial module to work with spatial data
    fn load_spatial_module(&mut self) {
        info!("Load duckdb spatial module");
        self.connection
            .execute("INSTALL osmium FROM community VERSION 'c5744ee';", [])
            .unwrap();
        self.connection
            .execute("INSTALL spatial VERSION 'v0.6.1';", [])
            .unwrap();
        self.connection.execute("LOAD osmium;", []).unwrap();
        self.connection.execute("LOAD spatial;", []).unwrap();
    }

    /// Use ST_ReadOSM to read osm planet data to duckdb.
    fn load_osm_planet_data(&mut self) {
        let query = "
            BEGIN;
            CREATE TABLE planet_osm_point AS 
            SELECT id AS osm_id, tags, geometry
            FROM '/extern/data/planet-latest.osm.pbf'
            WHERE kind = 'node';

            CREATE TABLE planet_osm_line AS
            SELECT id AS osm_id, tags, geometry
            FROM '/extern/data/planet-latest.osm.pbf'
            WHERE kind = 'line';

            CREATE TABLE planet_osm_polygon AS
            SELECT id AS osm_id, tags, geometry
            FROM '/extern/data/planet-latest.osm.pbf'
            WHERE kind = 'area';

            CREATE INDEX point_idx ON planet_osm_point USING RTREE(geometry);
            CREATE INDEX line_idx ON planet_osm_line USING RTREE(geometry);
            CREATE INDEX polygon_idx ON planet_osm_polygon USING RTREE(geometry);

            SET geometry_always_xy = true;
            COMMIT;
        ";
        self.connection.execute_batch(query).unwrap();
    }

    /// Creates all tables necessary for the dblp dataset.
    pub fn create_tables_dblp(&mut self) {
        let mut file = File::open("create_tables_dblp.sql").unwrap();
        let mut query = String::new();
        file.read_to_string(&mut query).unwrap();
        query = format!("BEGIN;\n {}\n COMMIT;", query);
        self.connection.execute_batch(&query).unwrap();
        info!("Created Tables DBLP");
    }

    /// Reads the different csv files generated by the parser and reads them into the database via CSV Reader
    pub fn insert_dblp_data(&mut self) {
        let query = format!(
            "BEGIN;\n\
             COPY Venues FROM '{0}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Publishers FROM '{1}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Editors FROM '{2}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Authors FROM '{3}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Publications FROM '{4}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Resources FROM '{5}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY PublicationEditors FROM '{6}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Reference FROM '{7}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY PublicationAuthors FROM '{8}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY AuthorWebsites FROM '{9}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Affiliations FROM '{10}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COPY Alias FROM '{11}' (FORMAT CSV, DELIMITER E'\\t', HEADER true);\n\
             COMMIT;",
            VENUE_FILE,
            PUBLISHER_FILE,
            EDITOR_FILE,
            AUTHOR_FILE,
            PUBLICATION_FILE,
            RESOURCES_FILE,
            PUBLICATION_EDITOR_FILE,
            REFERENCE_FILE,
            PUBLICATION_AUTHORS_FILE,
            AUTHOR_WEBSITES_FILE,
            AFFILIATIONS_FILE,
            ALIAS_FILE
        );
        self.connection.execute_batch(&query).unwrap();
        info!("Inserted DBLP data into DuckDB");
    }

    /// Runs a test query on duckdb database
    pub fn run_test_query(&mut self, query: &str) -> Result<u128, Box<dyn Error>> {
        // Execute the query
        self.activate_profiling();
        let mut stmt = self.connection.prepare(query).unwrap();
        let response = stmt.query([]);
        // Write query result info to log
        let result: Result<u128, Box<dyn Error>> = match response {
            Ok(_) => {
                // Get timing info from profiling
                let duration = self.read_duration_from_profiling().unwrap();
                let rows = stmt.row_count();
                let columns = stmt.column_count();
                info!(
                    "Query: {0}\nDuration: {1}\nResult Size: Rows {2} Columns {3}",
                    query, duration, rows, columns,
                );
                Ok(duration)
            }
            Err(e) => {
                info!("Query: {0} failed\n {e}", query);
                Err(e.into())
            }
        };

        result
    }

    /// Close Connection and delete the database file
    pub fn close(self) -> Result<(), Box<dyn Error>> {
        fs::remove_file("db.duckdb").unwrap();
        self.connection.close().expect("connection close failed");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_test_db() -> DuckDBConnection {
        let conn = DuckDBConnection {
            connection: Connection::open_in_memory().unwrap(),
        };

        conn.connection
            .execute_batch(
                r#"
                BEGIN;
                CREATE TABLE users (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR NOT NULL,
                    email VARCHAR UNIQUE,
                );

                CREATE TABLE products (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR NOT NULL,
                    price DECIMAL(10, 2) NOT NULL,
                    stock INTEGER NOT NULL DEFAULT 0,
                );

                CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    user_id INTEGER NOT NULL REFERENCES users(id),
                    product_id INTEGER NOT NULL REFERENCES products(id),
                    quantity INTEGER NOT NULL CHECK (quantity > 0)
                );
                COMMIT;
                "#,
            )
            .unwrap();

        conn.connection
            .execute_batch(
                r#"
                INSERT INTO users (id, name, email) VALUES
                    (1, 'Alice',   'alice@example.com'),
                    (2, 'Bob',     'bob@example.com'),
                    (3, 'Carol',   'carol@example.com'),
                    (4, 'Dave',    NULL);

                INSERT INTO products (id, name, price, stock) VALUES
                    (1, 'Widget',     9.99,  100),
                    (2, 'Gadget',    19.99,   50),
                    (3, 'Doohickey',  4.50,  200),
                    (4, 'Gizmo',      0.00,    0);

                INSERT INTO orders (id, user_id, product_id, quantity) VALUES
                    (1, 1, 1, 2),
                    (2, 1, 2, 1),
                    (3, 2, 3, 5),
                    (4, 3, 1, 1),
                    (5, 3, 3, 10);
                "#,
            )
            .unwrap();

        conn
    }

    #[test]
    fn test_profiling_simple() {
        let conn = setup_test_db();
        conn.activate_profiling();

        conn.connection.execute("SELECT 42", []).unwrap();
        let _ = conn.read_duration_from_profiling().unwrap();
    }

    #[test]
    fn test_profiling_normal() {
        let conn = setup_test_db();
        conn.activate_profiling();

        conn.connection
            .execute("SELECT * AS count FROM orders", [])
            .unwrap();
        let _ = conn.read_duration_from_profiling().unwrap();
    }

    #[test]
    fn test_profiling_eager_aggregate() {
        let conn = setup_test_db();
        conn.activate_profiling();

        conn.connection
            .execute("SELECT COUNT(*) AS count FROM orders", [])
            .unwrap();
        let _ = conn.read_duration_from_profiling().unwrap();
    }

    #[test]
    fn test_profiling_join() {
        let conn = setup_test_db();
        conn.activate_profiling();

        conn.connection
            .execute(
                "SELECT u.name, SUM(p.price * o.quantity) AS total
                FROM orders o
                JOIN users u ON u.id = o.user_id
                JOIN products p ON p.id = o.product_id
                GROUP BY u.name
                ORDER BY u.name
            ",
                [],
            )
            .unwrap();
        let _ = conn.read_duration_from_profiling().unwrap();
    }

    #[test]
    fn test_run_query_simple() {
        let mut conn = setup_test_db();
        conn.activate_profiling();

        let result = conn.run_test_query("SELECT 42");

        assert!(result.is_ok())
    }

    #[test]
    fn test_run_query_normal() {
        let mut conn = setup_test_db();
        conn.activate_profiling();

        let result = conn.run_test_query("SELECT * FROM users");

        assert!(result.is_ok())
    }

    #[test]
    fn test_run_query_eager_aggregate() {
        let mut conn = setup_test_db();
        conn.activate_profiling();

        let result = conn.run_test_query("SELECT COUNT(*) FROM users");

        assert!(result.is_ok())
    }

    #[test]
    fn test_run_query_join() {
        let mut conn = setup_test_db();
        conn.activate_profiling();

        let result = conn.run_test_query(
            "SELECT u.name, SUM(p.price * o.quantity) AS total
                FROM orders o
                JOIN users u ON u.id = o.user_id
                JOIN products p ON p.id = o.product_id
                GROUP BY u.name
                ORDER BY u.name
            ",
        );

        assert!(result.is_ok())
    }

    #[test]
    fn test_load_spatial() {
        let mut conn = DuckDBConnection {
            connection: Connection::open_in_memory().unwrap(),
        };

        conn.load_spatial_module();

        let mut stmt = conn
            .connection
            .prepare("SELECT * FROM ST_Drivers()")
            .unwrap();

        let result = stmt.query([]);

        assert!(result.is_ok())
    }
}
