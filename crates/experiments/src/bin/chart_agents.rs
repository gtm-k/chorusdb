//! Draw the chart of the agents' questions (`examples/agents`).
//!
//! Reads `results/agent_questions/by_group_size.csv` and writes
//! `docs/charts/agent_questions.svg`: of the work a group of agents did on
//! one job, how much another agent of the group also did, for the data
//! they read and for the questions they asked, against the size of the
//! group.
//!
//! ```text
//! cargo run --release -p chorusdb-experiments --bin chart_agents
//! ```

use std::fs;

use chorusdb_experiments::chart::{Label, LineChart, RefLine, Series, AQUA, VIOLET, YELLOW};

/// The stop rule set before the measurement: below this share of repeated
/// questions, sharing answers between machines is not built.
const LINE: f64 = 10.0;

fn percent(v: f64) -> String {
    format!("{v:.0}%")
}

/// (agents, mean, lowest, highest), in percent, for one group and one way
/// of calling two things the same.
fn curve(rows: &[Vec<String>], group: &str, same_by: &str) -> Vec<(f64, f64, f64, f64)> {
    let mut out: Vec<(f64, f64, f64, f64)> = rows
        .iter()
        .filter(|f| f[0] == group && f[1] == same_by && f[3] == "one_after_another")
        .map(|f| {
            let n = |i: usize| f[i].parse::<f64>().expect("a number");
            (n(2), 100.0 * n(5), 100.0 * n(6), 100.0 * n(7))
        })
        .collect();
    out.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    out
}

fn series(name: &str, color: &'static str, curve: &[(f64, f64, f64, f64)], label: String) -> Series {
    Series {
        name: name.to_string(),
        color,
        points: curve.iter().map(|c| (c.0, c.1)).collect(),
        band: curve.iter().map(|c| (c.2, c.3)).collect(),
        labels: vec![Label::right(curve.len() - 1, label)],
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let results = args.next().unwrap_or_else(|| "results/agent_questions".to_string());
    let out = args.next().unwrap_or_else(|| "docs/charts/agent_questions.svg".to_string());
    let text =
        fs::read_to_string(format!("{results}/by_group_size.csv")).expect("results/agent_questions/by_group_size.csv");
    let rows: Vec<Vec<String>> =
        text.lines().skip(1).map(|line| line.split(',').map(str::to_string).collect()).collect();
    let asked = fs::read_to_string(format!("{results}/questions.csv"))
        .expect("questions.csv")
        .lines()
        .filter(|line| line.starts_with("same,"))
        .count();

    let blocks = curve(&rows, "same", "blocks");
    let answers = curve(&rows, "same", "answer");
    let statements = curve(&rows, "same", "tree");
    let last = |c: &[(f64, f64, f64, f64)]| c.last().expect("a point").1;
    let agents = blocks.len();

    let chart = LineChart {
        title: "Agents on the same job read the same data, but rarely ask the same question".to_string(),
        subtitle: vec![
            format!("{agents} agents, each with its own node, got the same open job and wrote their own SQL: {asked} questions."),
            "Share of a group's work that another agent of the group also did, at any time during the job.".to_string(),
            "Lines: average over every group of that size picked from the ten. Shading: lowest to highest.".to_string(),
        ],
        x_title: "Agents in the group".to_string(),
        y_title: "Share that another agent needed or asked too".to_string(),
        x_ticks: (1..=agents).map(|k| k as f64).collect(),
        x_log: false,
        y_max: Some(100.0),
        y_format: percent,
        series: vec![
            series("Data: bytes of blocks read", VIOLET, &blocks, format!("{:.1}%", last(&blocks))),
            series("Questions: same rows in the answer, any wording", AQUA, &answers, format!("{:.1}%", last(&answers))),
            series("Questions: same statement", YELLOW, &statements, format!("{:.1}%", last(&statements))),
        ],
        reference: Some(RefLine { y: LINE, text: "set beforehand: build only above 10%".to_string() }),
        right_pad: 120.0,
        width: 820.0,
        height: 500.0,
    };
    fs::write(&out, chart.to_svg()).expect("chart written");
    println!("wrote {out}");
}
