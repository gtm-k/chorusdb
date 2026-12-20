//! Hand-written SVG line charts. No dependencies, deterministic output.
//!
//! The look follows a fixed set of rules: one y axis starting at zero, solid
//! hairline gridlines, 2 px lines, ringed markers, a legend whenever there
//! are two or more lines, a few direct value labels (never one on every
//! point), and text always in the text colours, never in a line's colour.

use std::fmt::Write as _;

/// Chart background.
pub const SURFACE: &str = "#ffffff";
/// Titles and value labels.
pub const INK: &str = "#191919";
/// Subtitles, axis text, legend.
pub const INK_SECONDARY: &str = "#666666";
/// Gridlines.
pub const GRID: &str = "#e7e7e7";
/// The zero line.
pub const AXIS: &str = "#c2c2c2";
/// First series colour.
pub const BLUE: &str = "#257de0";
/// Second series colour.
pub const ORANGE: &str = "#f47230";
/// Third series colour.
pub const AQUA: &str = "#00b894";
/// Fourth series colour.
pub const YELLOW: &str = "#f2a600";
/// Fifth line colour. Too close to [`BLUE`] to share a chart with it (and
/// [`YELLOW`] is too close to [`ORANGE`]): the palette check fails for
/// those pairs, so no chart draws them together.
pub const VIOLET: &str = "#6a4ce2";
/// A variant of the violet line (the same swarm with one setting changed).
/// Checked only next to [`VIOLET`]; too close to [`AQUA`] to share a chart
/// with it.
pub const GREEN: &str = "#2e9e5b";

const FONT: &str = "system-ui, -apple-system, 'Segoe UI', sans-serif";

/// A value label attached to one point of a series.
#[derive(Clone, Debug)]
pub struct Label {
    /// Index of the point in the series.
    pub index: usize,
    /// The text to show.
    pub text: String,
    /// Offset from the point in pixels.
    pub dx: f64,
    /// Offset from the point in pixels (positive is down).
    pub dy: f64,
    /// SVG `text-anchor`: `start`, `middle` or `end`.
    pub anchor: &'static str,
}

impl Label {
    /// A label centred above the point.
    pub fn above(index: usize, text: impl Into<String>) -> Label {
        Label { index, text: text.into(), dx: 0.0, dy: -11.0, anchor: "middle" }
    }
    /// A label centred below the point.
    pub fn below(index: usize, text: impl Into<String>) -> Label {
        Label { index, text: text.into(), dx: 0.0, dy: 20.0, anchor: "middle" }
    }
    /// A label to the left of the point.
    pub fn left(index: usize, text: impl Into<String>) -> Label {
        Label { index, text: text.into(), dx: -10.0, dy: 4.0, anchor: "end" }
    }
    /// A label to the right of the point.
    pub fn right(index: usize, text: impl Into<String>) -> Label {
        Label { index, text: text.into(), dx: 10.0, dy: 4.0, anchor: "start" }
    }
    /// The same label moved by `(dx, dy)` pixels.
    pub fn nudge(mut self, dx: f64, dy: f64) -> Label {
        self.dx += dx;
        self.dy += dy;
        self
    }
}

/// One line.
#[derive(Clone, Debug)]
pub struct Series {
    /// Name shown in the legend.
    pub name: String,
    /// Line colour (one of the series colours above).
    pub color: &'static str,
    /// The points, in x order.
    pub points: Vec<(f64, f64)>,
    /// Optional low/high range per point (empty, or one pair per point).
    pub band: Vec<(f64, f64)>,
    /// Value labels.
    pub labels: Vec<Label>,
}

/// A horizontal reference line.
#[derive(Clone, Debug)]
pub struct RefLine {
    /// Where it sits on the y axis.
    pub y: f64,
    /// Its name, shown at the right end.
    pub text: String,
}

/// A line chart.
#[derive(Clone, Debug)]
pub struct LineChart {
    /// Headline.
    pub title: String,
    /// One or two lines under the headline.
    pub subtitle: Vec<String>,
    /// Title under the x axis.
    pub x_title: String,
    /// Unit shown above the y axis.
    pub y_title: String,
    /// Tick positions on the x axis.
    pub x_ticks: Vec<f64>,
    /// Space the x axis by ratio (1, 2, 5, 10... evenly) instead of by
    /// difference.
    pub x_log: bool,
    /// Force the top of the y axis to at least this value.
    pub y_max: Option<f64>,
    /// How y tick values are written.
    pub y_format: fn(f64) -> String,
    /// The lines.
    pub series: Vec<Series>,
    /// Optional reference line.
    pub reference: Option<RefLine>,
    /// Space kept free to the right of the plot, for labels at line ends.
    pub right_pad: f64,
    /// Width in pixels.
    pub width: f64,
    /// Height in pixels.
    pub height: f64,
}

/// `1234567.0` as `1,234,567` (rounded to a whole number).
pub fn thousands(v: f64) -> String {
    let n = v.round() as i64;
    let digits = n.unsigned_abs().to_string();
    let mut out = String::new();
    if n < 0 {
        out.push('-');
    }
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// A step that gives about `target` round ticks between 0 and `max`.
fn nice_step(max: f64, target: f64) -> f64 {
    let raw = (max / target).max(f64::MIN_POSITIVE);
    let mag = 10f64.powf(raw.log10().floor());
    let norm = raw / mag;
    let step = if norm <= 1.0 {
        1.0
    } else if norm <= 2.0 {
        2.0
    } else if norm <= 2.5 {
        2.5
    } else if norm <= 5.0 {
        5.0
    } else {
        10.0
    };
    step * mag
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

/// Rough width of `text` at `size` px in a system sans-serif face.
fn text_width(text: &str, size: f64) -> f64 {
    text.chars()
        .map(|c| match c {
            'i' | 'l' | 'j' | '.' | ',' | ':' | ';' | '\'' | '|' | '!' | ' ' => 0.3,
            'm' | 'w' | 'M' | 'W' | '%' => 0.85,
            c if c.is_ascii_uppercase() => 0.66,
            _ => 0.55,
        })
        .sum::<f64>()
        * size
}

impl LineChart {
    /// Render the chart as a standalone SVG document.
    ///
    /// Requires: every series has at least one point; when `x_log` is set
    /// all x values and ticks are positive; `x_ticks` is not empty.
    pub fn to_svg(&self) -> String {
        let (w, h) = (self.width, self.height);
        let left_pad = 20.0;

        // Vertical layout of the header.
        let title_y = 30.0;
        let mut y = title_y;
        let sub_ys: Vec<f64> = self
            .subtitle
            .iter()
            .map(|_| {
                y += 19.0;
                y
            })
            .collect();
        let legend_y = if self.series.len() >= 2 {
            y += 26.0;
            Some(y)
        } else {
            None
        };
        y += 28.0;
        let y_title_y = y;
        let top = y + 12.0;
        let bottom = h - 54.0;

        // The y scale.
        let mut data_max = self.y_max.unwrap_or(0.0);
        for s in &self.series {
            for p in &s.points {
                data_max = data_max.max(p.1);
            }
            for b in &s.band {
                data_max = data_max.max(b.1);
            }
        }
        if let Some(r) = &self.reference {
            data_max = data_max.max(r.y);
        }
        if data_max <= 0.0 {
            data_max = 1.0;
        }
        let step = nice_step(data_max, 5.0);
        let tick_count = (data_max / step - 1e-9).ceil().max(1.0) as usize;
        let y_top = step * tick_count as f64;
        let y_labels: Vec<String> = (0..=tick_count).map(|i| (self.y_format)(step * i as f64)).collect();
        let label_w = y_labels.iter().map(|l| text_width(l, 12.0)).fold(0.0, f64::max);
        let left = left_pad + label_w + 10.0;
        let right = w - self.right_pad;
        let inset = 18.0; // keeps the first and last markers off the edges

        let tx = |v: f64| if self.x_log { v.ln() } else { v };
        let (x0, x1) =
            self.x_ticks.iter().fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &t| (lo.min(tx(t)), hi.max(tx(t))));
        let span = if x1 > x0 { x1 - x0 } else { 1.0 };
        let px = |v: f64| left + inset + (tx(v) - x0) / span * (right - left - 2.0 * inset);
        let py = |v: f64| bottom - v / y_top * (bottom - top);

        let mut o = String::new();
        let _ = write!(
            o,
            r#"<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" role="img" font-family="{FONT}">"#
        );
        let _ = write!(o, "<title>{}</title>", escape(&self.title));
        // The numbers behind the picture, for readers who cannot see it.
        let mut desc = String::new();
        for s in &self.series {
            let _ = write!(desc, "{}: ", s.name);
            for (i, p) in s.points.iter().enumerate() {
                let sep = if i + 1 == s.points.len() { ". " } else { "; " };
                let _ = write!(desc, "{} at {}{}", (self.y_format)(p.1), fmt_x(p.0), sep);
            }
        }
        let _ = write!(o, "<desc>{}</desc>", escape(desc.trim_end()));
        let _ = write!(o, r#"<rect width="{w}" height="{h}" fill="{SURFACE}"/>"#);

        // Header.
        let _ = write!(
            o,
            r#"<text x="{left_pad}" y="{title_y}" font-size="17" font-weight="600" fill="{INK}">{}</text>"#,
            escape(&self.title)
        );
        for (line, sy) in self.subtitle.iter().zip(&sub_ys) {
            let _ = write!(
                o,
                r#"<text x="{left_pad}" y="{sy}" font-size="12.5" fill="{INK_SECONDARY}">{}</text>"#,
                escape(line)
            );
        }
        if let Some(ly) = legend_y {
            let mut lx = left_pad;
            for s in &self.series {
                let _ = write!(
                    o,
                    r#"<line x1="{:.1}" y1="{:.1}" x2="{:.1}" y2="{:.1}" stroke="{}" stroke-width="2" stroke-linecap="round"/>"#,
                    lx,
                    ly - 4.0,
                    lx + 22.0,
                    ly - 4.0,
                    s.color
                );
                let _ = write!(
                    o,
                    r#"<circle cx="{:.1}" cy="{:.1}" r="4" fill="{}" stroke="{SURFACE}" stroke-width="2"/>"#,
                    lx + 11.0,
                    ly - 4.0,
                    s.color
                );
                let _ = write!(
                    o,
                    r#"<text x="{:.1}" y="{ly}" font-size="12.5" fill="{INK_SECONDARY}">{}</text>"#,
                    lx + 29.0,
                    escape(&s.name)
                );
                lx += 29.0 + text_width(&s.name, 12.5) + 26.0;
            }
        }
        let _ = write!(
            o,
            r#"<text x="{left_pad}" y="{y_title_y}" font-size="12" fill="{INK_SECONDARY}">{}</text>"#,
            escape(&self.y_title)
        );

        // Gridlines, y tick labels, zero line.
        for (i, label) in y_labels.iter().enumerate() {
            let gy = py(step * i as f64);
            let colour = if i == 0 { AXIS } else { GRID };
            let _ = write!(
                o,
                r#"<line x1="{left:.1}" y1="{gy:.1}" x2="{right:.1}" y2="{gy:.1}" stroke="{colour}" stroke-width="1"/>"#
            );
            let _ = write!(
                o,
                r#"<text x="{:.1}" y="{:.1}" font-size="12" text-anchor="end" fill="{INK_SECONDARY}" style="font-variant-numeric: tabular-nums">{}</text>"#,
                left - 8.0,
                gy + 4.0,
                escape(label)
            );
        }
        // X ticks and title.
        for &t in &self.x_ticks {
            let gx = px(t);
            let _ = write!(
                o,
                r#"<line x1="{gx:.1}" y1="{bottom:.1}" x2="{gx:.1}" y2="{:.1}" stroke="{AXIS}" stroke-width="1"/>"#,
                bottom + 5.0
            );
            let _ = write!(
                o,
                r#"<text x="{gx:.1}" y="{:.1}" font-size="12" text-anchor="middle" fill="{INK_SECONDARY}" style="font-variant-numeric: tabular-nums">{}</text>"#,
                bottom + 21.0,
                fmt_x(t)
            );
        }
        let _ = write!(
            o,
            r#"<text x="{:.1}" y="{:.1}" font-size="12" text-anchor="middle" fill="{INK_SECONDARY}">{}</text>"#,
            (left + right) / 2.0,
            bottom + 43.0,
            escape(&self.x_title)
        );

        // Ranges first, so every line sits on top of every wash.
        for s in &self.series {
            if s.band.len() == s.points.len() && !s.band.is_empty() {
                let mut d = String::new();
                for (i, (p, b)) in s.points.iter().zip(&s.band).enumerate() {
                    let _ = write!(d, "{}{:.1},{:.1}", if i == 0 { "M" } else { "L" }, px(p.0), py(b.1));
                }
                for (p, b) in s.points.iter().zip(&s.band).rev() {
                    let _ = write!(d, "L{:.1},{:.1}", px(p.0), py(b.0));
                }
                let _ = write!(o, r#"<path d="{d}Z" fill="{}" fill-opacity="0.13"/>"#, s.color);
            }
        }
        if let Some(r) = &self.reference {
            let ry = py(r.y);
            let _ = write!(
                o,
                r#"<line x1="{left:.1}" y1="{ry:.1}" x2="{right:.1}" y2="{ry:.1}" stroke="{INK_SECONDARY}" stroke-width="1.5" stroke-dasharray="6 4"/>"#
            );
            let _ = write!(
                o,
                r#"<text x="{right:.1}" y="{:.1}" font-size="12" text-anchor="end" fill="{INK_SECONDARY}">{}</text>"#,
                ry - 7.0,
                escape(&r.text)
            );
        }
        for s in &self.series {
            let mut d = String::new();
            for (i, p) in s.points.iter().enumerate() {
                let _ = write!(d, "{}{:.1},{:.1}", if i == 0 { "M" } else { "L" }, px(p.0), py(p.1));
            }
            let _ = write!(
                o,
                r#"<path d="{d}" fill="none" stroke="{}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>"#,
                s.color
            );
        }
        for s in &self.series {
            for p in &s.points {
                let _ = write!(
                    o,
                    r#"<circle cx="{:.1}" cy="{:.1}" r="4.5" fill="{}" stroke="{SURFACE}" stroke-width="2"/>"#,
                    px(p.0),
                    py(p.1),
                    s.color
                );
            }
        }
        for s in &self.series {
            for l in &s.labels {
                let Some(p) = s.points.get(l.index) else { continue };
                let _ = write!(
                    o,
                    r#"<text x="{:.1}" y="{:.1}" font-size="12.5" font-weight="600" text-anchor="{}" fill="{INK}" stroke="{SURFACE}" stroke-width="3.5" stroke-linejoin="round" paint-order="stroke">{}</text>"#,
                    px(p.0) + l.dx,
                    py(p.1) + l.dy,
                    l.anchor,
                    escape(&l.text)
                );
            }
        }
        o.push_str("</svg>\n");
        o
    }
}

fn fmt_x(v: f64) -> String {
    if v.fract() == 0.0 {
        thousands(v)
    } else {
        format!("{v}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> LineChart {
        LineChart {
            title: "A & B <test>".into(),
            subtitle: vec!["first line".into(), "second line".into()],
            x_title: "Clients".into(),
            y_title: "milliseconds".into(),
            x_ticks: vec![1.0, 2.0, 5.0, 10.0],
            x_log: true,
            y_max: None,
            y_format: thousands,
            series: vec![
                Series {
                    name: "one".into(),
                    color: BLUE,
                    points: vec![(1.0, 100.0), (2.0, 300.0), (5.0, 1200.0), (10.0, 2400.0)],
                    band: vec![(90.0, 110.0), (250.0, 350.0), (1100.0, 1300.0), (2000.0, 2600.0)],
                    labels: vec![Label::above(3, "2,400")],
                },
                Series {
                    name: "two".into(),
                    color: ORANGE,
                    points: vec![(1.0, 120.0), (2.0, 200.0), (5.0, 180.0), (10.0, 150.0)],
                    band: vec![],
                    labels: vec![Label::below(3, "150")],
                },
            ],
            reference: Some(RefLine { y: 1000.0, text: "limit: 1,000".into() }),
            right_pad: 40.0,
            width: 720.0,
            height: 420.0,
        }
    }

    #[test]
    fn thousands_separators() {
        assert_eq!(thousands(0.0), "0");
        assert_eq!(thousands(999.4), "999");
        assert_eq!(thousands(1000.0), "1,000");
        assert_eq!(thousands(1234567.0), "1,234,567");
        assert_eq!(thousands(-12345.0), "-12,345");
    }

    #[test]
    fn steps_are_round() {
        assert_eq!(nice_step(2600.0, 5.0), 1000.0);
        assert_eq!(nice_step(900.0, 5.0), 200.0);
        assert_eq!(nice_step(16.0, 5.0), 5.0);
        assert_eq!(nice_step(0.6, 5.0), 0.2);
    }

    #[test]
    fn output_is_a_complete_escaped_deterministic_document() {
        let svg = sample().to_svg();
        assert!(svg.starts_with("<svg xmlns="));
        assert!(svg.trim_end().ends_with("</svg>"));
        assert!(svg.contains("A &amp; B &lt;test&gt;"));
        assert!(!svg.contains("<test>"));
        assert_eq!(svg, sample().to_svg());
        // One path per line, one per range, a marker per point plus legend keys.
        assert_eq!(svg.matches("<path").count(), 3);
        assert_eq!(svg.matches("<circle").count(), 8 + 2);
        // The y axis covers the highest range value with round ticks.
        assert!(svg.contains(">3,000<"));
        // Text never takes a series colour.
        for line in svg.split("<text").skip(1) {
            let tag = &line[..line.find('>').unwrap()];
            assert!(!tag.contains(BLUE) && !tag.contains(ORANGE), "{tag}");
        }
    }
}
