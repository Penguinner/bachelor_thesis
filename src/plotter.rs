use itertools::Itertools;
use plotters::{
    backend::SVGBackend,
    chart::ChartBuilder,
    data::fitting_range,
    drawing::IntoDrawingArea,
    element::{Rectangle, Text},
    style::{BLACK, Color, IntoFont, Palette, Palette99, WHITE},
};
use plotters_statistical::{BoxPlotSeries, BoxStyle};
use std::collections::{BTreeMap, HashSet};
use std::error::Error;

use crate::{Test, TestResult};

const MARGIN: u32 = 10;
const X_LABEL_AREA: i32 = 50;
const BODY_W: i32 = 560;
const ROW_PX: f64 = 50.0;
const CHAR_PX: f64 = 9.0;

pub fn create_plots(benchmarks: Vec<(Test, Vec<TestResult>, Vec<TestResult>)>) {
    benchmarks
        .iter()
        .flat_map(|(t, r_cold, r_hot)| {
            // Map Test results into the BoxPlotData struct
            let macro_queries = t.dataset.macro_queries();
            let db = t.db.name();
            let dataset = t.dataset.name();
            let mut data: Vec<BoxPlotData> = Vec::new();
            let cold_data = r_cold.iter().map(|tr| BoxPlotData {
                db: db.clone(),
                dataset: dataset.clone(),
                query_id: tr.id,
                macro_query: macro_queries.contains(&tr.id),
                hot: false,
                data: tr.results.iter().map(|&v| v as f64).collect(),
            });
            let hot_data = r_hot.iter().map(|tr| BoxPlotData {
                db: db.clone(),
                dataset: dataset.clone(),
                query_id: tr.id,
                macro_query: macro_queries.contains(&tr.id),
                hot: true,
                data: tr.results.iter().map(|&v| v as f64).collect(),
            });

            data.extend(cold_data);
            data.extend(hot_data);

            data
        })
        // Group data by dataset and if its a hot or cold run and chunk the queries into 10 query chunks
        .into_group_map_by(|data| {
            let group: usize = if data.macro_query { 0 } else { data.query_id / 10 + 1};
            (data.dataset.clone(), data.hot, group)
        })
        .iter()
        .for_each(|((dataset, hot, group), data)| {
            let query_range = query_range(data).unwrap();
            let filename = file_name(dataset, &query_range, *hot, *group == 0);
            let caption = caption(dataset, &query_range, *hot, *group == 0);
            let render_data = RenderData::new(data).unwrap();
            create_plot(filename, caption, render_data);
        });
}

fn create_plot(filename: String, caption: String, data: RenderData) {
    let layout = Layout::new(
        data.databases.len(),
        data.queries.len(),
        data.queries.iter().map(String::len).max().unwrap_or(2),
        data.databases.iter().map(String::len).max().unwrap_or(2),
    );

    let gutter_w = layout.canvas_w as i32 - layout.split_x;

    // Create File with white background
    let root = SVGBackend::new(&filename, (layout.canvas_w, layout.canvas_h)).into_drawing_area();
    root.fill(&WHITE).expect("drawing couldn't be filled");

    let (plot_area, legend_area) = root.split_horizontally(layout.split_x);

    // Define Axis range and description
    let val_range = fitting_range(data.all_vals.iter());

    let mut chart = ChartBuilder::on(&plot_area)
        .caption(&caption, ("sans-serif", 28))
        .x_label_area_size(X_LABEL_AREA)
        .y_label_area_size(layout.y_label_area)
        .margin(MARGIN)
        .build_cartesian_2d(
            (val_range.start - 5.0)..(val_range.end + 5.0),
            (-0.5)..((data.queries.len() as f64) - 0.5),
        )
        .expect("failed to build chart");

    chart
        .configure_mesh()
        .disable_mesh()
        .x_desc("Time (ms)")
        .y_desc("")
        .y_label_formatter(&|y| {
            let idx = y.round() as i32;
            if (y - y.round()).abs() < 1e-6 && idx >= 0 && (idx as usize) < data.queries.len() {
                data.queries[idx as usize].clone()
            } else {
                String::new()
            }
        })
        .draw()
        .expect("Failed to draw mesh");

    let legend_bottom = 52 + (data.databases.len() as i32 - 1) * 26 + 20;
    legend_area
        .draw(&Rectangle::new(
            [(4, 6), (gutter_w - 4, legend_bottom)],
            BLACK.mix(0.6).stroke_width(1),
        ))
        .expect("Failed to draw legend frame");

    legend_area
        .draw(&Text::new(
            "Database:",
            (12, 20),
            ("sans serifs", 16).into_font(),
        ))
        .expect("Failed to create legend area");

    for (db_idx, db) in data.databases.iter().enumerate() {
        // Draw Legend
        let legend_y = 52 + (db_idx as i32) * 26;
        let color = Palette99::pick(db_idx);

        legend_area
            .draw(&Rectangle::new(
                [(12, legend_y), (32, legend_y + 12)],
                color.mix(0.45).filled(),
            ))
            .expect("Failed to draw database legend box");

        legend_area
            .draw(&Text::new(
                db.clone(),
                (40, legend_y - 2),
                ("sans-serif", 14).into_font().color(&BLACK),
            ))
            .expect("Failed to write database legend text");

        // Draw BoxPlots
        let groups: Vec<(f64, Vec<f64>)> = data
            .queries
            .iter()
            .enumerate()
            .filter_map(|(i, q)| {
                let samples = data.btree.get(q)?.get(db)?;
                Some((i as f64 + layout.offsets[db_idx], samples.clone()))
            })
            .collect();

        if groups.is_empty() {
            continue;
        }

        // Define series style
        let style = BoxStyle {
            box_fill: color.mix(0.45).filled(),
            outlier_radius: 2,
            ..Default::default()
        };

        // Create BoxPlotSeries
        chart
            .draw_series(
                BoxPlotSeries::horizontal_from_samples(groups)
                    .expect("invalid samples fro boxplot")
                    .width(12)
                    .style(style),
            )
            .expect("failed to draw boxplot series");
    }

    root.present().expect("failed to write SVG");
}

fn query_range(data: &[BoxPlotData]) -> Result<String, Box<dyn Error>> {
    let min_max = data.iter().map(|i| i.query_id).minmax();
    let query_range: String = match min_max {
        itertools::MinMaxResult::NoElements => {
            return Err("Tried creating plot with empty data".into());
        }
        itertools::MinMaxResult::OneElement(i) => format!("{}", i + 1),
        itertools::MinMaxResult::MinMax(min, max) => format!("{}-{}", min + 1, max + 1),
    };
    Ok(query_range)
}

fn file_name(dataset: &String, query_range: &String, hot: bool, macro_query: bool) -> String {
    let suffix = if hot { "hot" } else { "cold" };
    if macro_query {
        format!("/extern/results/plots/{dataset}_macro.{suffix}.svg")
    } else {
        format!("/extern/results/plots/{dataset}_{query_range}.{suffix}.svg")
    }
}

fn caption(dataset: &String, query_range: &String, hot: bool, macro_query: bool) -> String {
    let kind = if hot { "Hot" } else { "Cold" };
    if macro_query {
        format!("{kind} run of {dataset} Queries: Macro")
    } else {
        format!("{kind} run of {dataset} Queries: {query_range}")
    }
    
}

#[derive(Clone)]
struct BoxPlotData {
    dataset: String,
    hot: bool,
    macro_query: bool,
    db: String,
    query_id: usize,
    data: Vec<f64>,
}

struct RenderData {
    databases: Vec<String>,
    queries: Vec<String>,
    btree: BTreeMap<String, BTreeMap<String, Vec<f64>>>,
    all_vals: Vec<f64>,
}

impl RenderData {
    pub fn new(data: &[BoxPlotData]) -> Result<RenderData, Box<dyn Error>> {
        let mut db_set: HashSet<String> = HashSet::new();
        let mut categories: Vec<String> = Vec::new();
        let mut all_vals: Vec<f64> = Vec::new();
        let mut btree: BTreeMap<String, BTreeMap<String, Vec<f64>>> = BTreeMap::new();
        for d in data {
            let query: String = format!("Q{}", d.query_id + 1);
            db_set.insert(d.db.clone());

            let entry = btree.entry(query.clone()).or_insert_with(|| {
                categories.push(query);
                BTreeMap::new()
            });

            all_vals.extend_from_slice(&d.data);
            entry.insert(d.db.clone(), d.data.clone());
        }

        let dbs: Vec<String> = {
            let mut v: Vec<String> = db_set.into_iter().collect();
            v.sort();
            v
        };

        Ok(RenderData {
            databases: dbs,
            queries: categories,
            btree,
            all_vals,
        })
    }
}

struct Layout {
    canvas_w: u32,
    canvas_h: u32,
    split_x: i32,
    y_label_area: i32,
    offsets: Vec<f64>,
}

impl Layout {
    fn new(n_dbs: usize, rows: usize, max_query_chars: usize, max_db_chars: usize) -> Layout {
        let y_label_area = ((max_query_chars as f64 * CHAR_PX).ceil() as i32 + 24).min(260);
        let gutter_w = ((max_db_chars as f64 * CHAR_PX).ceil() as i32 + 60).min(320);

        let split_x = MARGIN as i32 * 2 + y_label_area + BODY_W;
        let canvas_w = (split_x + gutter_w) as u32;

        let overhead = MARGIN * 2 + X_LABEL_AREA as u32 + 42;
        let canvas_h = overhead + (rows as f64 * ROW_PX).ceil() as u32;

        let box_h = ((ROW_PX / n_dbs as f64) * 0.9).clamp(6.0, 12.0) as i32;
        let step_seg = box_h as f64 / ROW_PX;
        let offsets: Vec<f64> = (0..n_dbs)
            .map(|i| ((n_dbs as f64 - 1.0) / 2.0 - i as f64) * step_seg)
            .collect();

        Layout {
            canvas_w,
            canvas_h,
            split_x,
            y_label_area,
            offsets,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs::create_dir_all;

    use itertools::{Itertools, iproduct};
    use rand::RngExt;
    use tempfile::tempdir_in;

    use crate::plotter::{BoxPlotData, RenderData, caption, create_plot, file_name, query_range};

    fn box_plot_dummy(id: usize, db: &str, point_count: usize) -> BoxPlotData {
        let mut rng = rand::rng();
        let values: Vec<f64> = (0..point_count)
            .map(|_| rng.random_range(10.0..50.0))
            .collect();

        BoxPlotData {
            dataset: "test".into(),
            hot: false,
            db: db.into(),
            macro_query: false,
            query_id: id,
            data: values,
        }
    }

    #[test]
    fn test_query_range_empty() {
        let result = query_range(&Vec::new());

        assert!(result.is_err());
    }

    #[test]
    fn test_query_range_single() {
        let data = vec![box_plot_dummy(0, "test_db", 5)];

        let result = query_range(&data);

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), String::from("1"));
    }

    #[test]
    fn test_query_range_min_max() {
        let data = vec![
            box_plot_dummy(0, "test_db", 5),
            box_plot_dummy(1, "test_db", 5),
            box_plot_dummy(2, "test_db", 5),
            box_plot_dummy(3, "test_db", 5),
            box_plot_dummy(4, "test_db", 5),
            box_plot_dummy(5, "test_db", 5),
        ];

        let result = query_range(&data);

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), String::from("1-6"));
    }

    #[test]
    fn test_file_name() {
        assert_eq!(
            file_name(&"Test".to_string(), &"1-8".to_string(), true, false),
            String::from("/extern/results/plots/Test_1-8.hot.svg")
        );

        assert_eq!(
            file_name(&"Test".to_string(), &"1-8".to_string(), false, false),
            String::from("/extern/results/plots/Test_1-8.cold.svg")
        );

        assert_eq!(
            file_name(&"Test".to_string(), &"1-8".to_string(), true, true),
            String::from("/extern/results/plots/Test_macro.hot.svg")
        );

        assert_eq!(
            file_name(&"Test".to_string(), &"1-8".to_string(), false, true),
            String::from("/extern/results/plots/Test_macro.cold.svg")
        );
    }

    #[test]
    fn test_caption() {
        assert_eq!(
            caption(&"Test".to_string(), &"1-8".to_string(), true, false),
            String::from("Hot run of Test Queries: 1-8")
        );

        assert_eq!(
            caption(&"Test".to_string(), &"1-8".to_string(), false, false),
            String::from("Cold run of Test Queries: 1-8")
        );

        assert_eq!(
            caption(&"Test".to_string(), &"1-8".to_string(), true, true),
            String::from("Hot run of Test Queries: Macro")
        );

        assert_eq!(
            caption(&"Test".to_string(), &"1-8".to_string(), false, true),
            String::from("Cold run of Test Queries: Macro")
        );
    }

    #[test]
    fn test_render_data_creation() {
        let data = vec![
            box_plot_dummy(0, "test_db_1", 5),
            box_plot_dummy(1, "test_db_1", 5),
            box_plot_dummy(2, "test_db_1", 5),
            box_plot_dummy(3, "test_db_1", 5),
            box_plot_dummy(4, "test_db_1", 5),
            box_plot_dummy(5, "test_db_1", 5),
            box_plot_dummy(0, "test_db_2", 5),
            box_plot_dummy(1, "test_db_2", 5),
            box_plot_dummy(2, "test_db_2", 5),
            box_plot_dummy(3, "test_db_2", 5),
            box_plot_dummy(4, "test_db_2", 5),
            box_plot_dummy(5, "test_db_2", 5),
            box_plot_dummy(0, "test_db_3", 5),
            box_plot_dummy(1, "test_db_3", 5),
            box_plot_dummy(2, "test_db_3", 5),
            box_plot_dummy(3, "test_db_3", 5),
            box_plot_dummy(4, "test_db_3", 5),
            box_plot_dummy(5, "test_db_3", 5),
        ];

        let result = RenderData::new(&data);

        assert!(result.is_ok());
    }

    #[test]
    fn test_render() {
        let dbs = vec!["PostgreSQL", "DuckDB", "QLever"];
        let data: Vec<BoxPlotData> = iproduct!(dbs, 0..10)
            .map(|(db, id)| box_plot_dummy(id, db, 50))
            .collect_vec();
        create_dir_all("target/test-output").unwrap();

        let dir = tempdir_in("target/test-output").unwrap();
        let path = dir.path().join("boxplot.svg");
        let filename = path.clone().into_string().unwrap();

        let query_range = query_range(&data).unwrap();
        let render_data = RenderData::new(&data).unwrap();
        let caption = caption(&String::from("Test Set"), &query_range, true, false);

        create_plot(filename, caption, render_data);
        let _ = dir.keep();
        assert!(path.exists())
    }
}
