#!/usr/bin/env python3
"""Draw one chart from the per-run file that run.py writes.

    python3 chart.py wait   results/orders22.runs.csv docs/charts/bench_orders22_wait.svg
    python3 chart.py origin results/orders22.runs.csv docs/charts/bench_orders22_origin.svg
    python3 chart.py wait   results/orders22.runs.csv docs/charts/bench_orders22_sharing.svg origin-only,swarm
    python3 chart.py wait   results/orders22.runs.csv,results/orders22_bucket.runs.csv out.svg direct,bucket,local

`wait` is how long the middle client waited for all its answers, against
the number of clients. `origin` is how much the far origin had to send.
One line per way of reaching the data, or only for the ways named in a
fourth argument. Several per-run files, joined by commas, are read as
one. Where a setting was run more than once, the line is the middle run
(the higher of two) and the shading spans the lowest and the highest.

Standard library only. The output is a plain SVG file.
"""
import csv, math, sys
from collections import defaultdict

INK, SOFT, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
# Fixed colours per way of reaching the data, the same in every chart.
ARMS = [
    ("direct", "Plain web server, far away", "#00b894", ""),
    ("bucket", "ChorusDB nodes in front of that web server", "#f2a600", ""),   # never drawn with orange
    ("origin-only", "ChorusDB, sharing switched off", "#f47230", ""),   # orange, as in the earlier charts
    ("swarm", "ChorusDB swarm", "#6a4ce2", ""),
    ("local", "Files on the client's own disk", "#8a8a8a", "4 4"),
]
SUITES = {
    "orders22": ("The 22 Orders-22 questions",
                 ["This workload is derived from the TPC-H Benchmark and is not comparable to published TPC-H Benchmark",
                  "results, as this implementation does not comply with all requirements of the TPC-H Benchmark."]),
    "retail99": ("The 99 Retail-99 questions",
                 ["This workload is derived from the TPC-DS Benchmark and is not comparable to published TPC-DS Benchmark",
                  "results, as this implementation does not comply with all requirements of the TPC-DS Benchmark."]),
    "clickbench": ("The 43 ClickBench questions",
                   ["Not a ClickBench result: only the first files of its data, several clients at once, and each client",
                    "keeps one DuckDB session open. ClickBench runs one question at a time on all of the data."]),
}
W, H, LEFT, RIGHT = 760, 500, 58, 640


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def text(x, y, s, size=12.5, fill=SOFT, weight=None, anchor=None, tab=False):
    extra = (f' font-weight="{weight}"' if weight else "") + (f' text-anchor="{anchor}"' if anchor else "")
    extra += ' style="font-variant-numeric: tabular-nums"' if tab else ""
    return f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}"{extra}>{esc(s)}</text>'


def number(v, unit):
    if unit == "s":
        return f"{v:.1f} s" if v < 10 else f"{v:,.0f} s"
    return f"{v:,.0f} MB" if v >= 10 else f"{v:.1f} MB"


def ticks(top):
    """About five round steps from 0 to at least `top`."""
    raw = top / 5 if top > 0 else 1
    mag = 10 ** math.floor(math.log10(raw))
    step = next(m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw)
    n = math.ceil(top / step)
    return [i * step for i in range(n + 1)]


def main():
    what, source, target = sys.argv[1:4]
    only = set(sys.argv[4].split(",")) if len(sys.argv) > 4 else None
    rows = [r for path in source.split(",") for r in csv.DictReader(open(path))
            if only is None or r["arm"] in only]
    assert len({r["suite"] for r in rows}) == 1, "the files are from different workloads"
    assert not {"bucket", "origin-only"} <= {r["arm"] for r in rows}, "yellow and orange are too alike: name the lines"
    suite = rows[0]["suite"]
    name, note = SUITES[suite]
    field, unit = ("median_client_s", "s") if what == "wait" else ("origin_bytes", "MB")
    values = defaultdict(list)                       # (arm, clients) -> one value per run
    for r in rows:
        v = float(r[field]) / (1e6 if unit == "MB" else 1)
        values[(r["arm"], int(r["clients"]))].append(v)
    counts = sorted({c for _, c in values})
    arms = [a for a in ARMS if any((a[0], c) in values for c in counts)]
    if what == "origin":
        arms = [a for a in arms if a[0] != "local"]
    r0 = rows[0]
    size_mb = int(r0["data_bytes"]) / 1e6
    far = int(r0["origin_mbit"]) > 0
    link = (f"Far link: {r0['origin_mbit']} Mbit/s in total, every answer {r0['origin_delay_ms']} ms late."
            if far else "No slow link: the origin is on the same machine.")
    runs = sorted({len(v) for v in values.values()})
    later = r0.get("one_first") == "1"               # one client read everything before the others joined
    if what == "wait" and later:
        title = f"{name}: joining after one reader has finished"
        y_label = "Seconds the middle later client waited for all its answers"
    elif what == "wait":
        title = (f"{name}: the files stay on a far web server" if any(a[0] == "bucket" for a in arms)
                 else f"{name}: how long a client waits for all its answers")
        y_label = "Seconds the middle client waited for all its answers"
    elif any(a[0] == "bucket" for a in arms):       # the far machine is a web server, not an origin of ours
        title = f"{name}: how much the far web server had to send"
        y_label = "Megabytes sent by the far web server, all clients together"
    else:
        title = f"{name}: how much the far origin had to send"
        y_label = "Megabytes sent by the origin, all clients together"
    if runs[-1] == 1:
        spread = "One run per point."
    elif runs[-1] == 2:
        spread = "Line: the higher of two runs. Shading: down to the lower" + (
            "." if runs[0] == 2 else " (some points have one run).")
    else:
        spread = f"Line: middle run. Shading: lowest to highest ({runs[0]} to {runs[-1]} runs per point)."
    ramp = f"{float(r0['ramp_s']):g} s"
    sub = [f"Each client is its own DuckDB process, all on one machine. {size_mb:,.0f} MB of Parquet. "
           "Every cache starts empty.",
           f"{link} " + (f"One client reads everything first; the others then join within {ramp}."
                         if later else f"Clients join within {ramp}."),
           spread]

    top_y, bottom_y = 49 + 19 * len(sub) + 14 + 62, H - 92
    peak = max(max(v) for (a, _), v in values.items() if a in [x[0] for x in arms])
    marks = ticks(peak)
    y = lambda v: bottom_y - (v / marks[-1]) * (bottom_y - top_y)
    x = lambda c: LEFT + 20 + counts.index(c) * (RIGHT - LEFT - 40) / max(1, len(counts) - 1)

    desc = []
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" '
           f'font-family="system-ui, -apple-system, \'Segoe UI\', sans-serif">', f"<title>{esc(title)}</title>", "DESC",
           f'<rect width="{W}" height="{H}" fill="#ffffff"/>', text(20, 30, title, 17, INK, 600)]
    for i, line in enumerate(sub):
        out.append(text(20, 49 + 19 * i, line))
    # Legend, in one row.
    lx, ly = 20.0, 49 + 19 * len(sub) + 14
    for key, label, colour, dash in arms:
        if lx + 29 + 6.6 * len(label) > W - 20:      # no room left in this row
            lx, ly = 20.0, ly + 20
        d = f' stroke-dasharray="{dash}"' if dash else ""
        out.append(f'<line x1="{lx:.1f}" y1="{ly}" x2="{lx + 22:.1f}" y2="{ly}" stroke="{colour}" stroke-width="2" '
                   f'stroke-linecap="round"{d}/>')
        if not dash:
            out.append(f'<circle cx="{lx + 11:.1f}" cy="{ly}" r="4" fill="{colour}" stroke="#ffffff" stroke-width="2"/>')
        out.append(text(lx + 29, ly + 4, label))
        lx += 29 + 6.6 * len(label) + 24
    out.append(text(20, max(top_y - 18, ly + 28), y_label, 12))
    for m in marks:
        out.append(f'<line x1="{LEFT - 8}" y1="{y(m):.1f}" x2="{RIGHT}" y2="{y(m):.1f}" '
                   f'stroke="{AXIS if m == 0 else GRID}" stroke-width="1"/>')
        out.append(text(LEFT - 14, y(m) + 4, f"{m:,.0f}" if m >= 10 or m == int(m) else f"{m:g}", 12, SOFT,
                        anchor="end", tab=True))
    for c in counts:
        out.append(text(x(c), bottom_y + 20, c, 12, SOFT, anchor="middle", tab=True))
    out.append(text((LEFT + RIGHT) / 2, bottom_y + 42, "Number of clients", 12, SOFT, anchor="middle"))

    ends = []
    for key, label, colour, dash in arms:
        pts = [(c, sorted(values[(key, c)])) for c in counts if (key, c) in values]
        mid = [(c, v[len(v) // 2]) for c, v in pts]
        if any(len(v) > 1 for _, v in pts):
            band = ([f"{x(c):.1f},{y(v[-1]):.1f}" for c, v in pts]
                    + [f"{x(c):.1f},{y(v[0]):.1f}" for c, v in reversed(pts)])
            out.append(f'<polygon points="{" ".join(band)}" fill="{colour}" fill-opacity="0.14"/>')
        d = f' stroke-dasharray="{dash}"' if dash else ""
        out.append(f'<polyline points="{" ".join(f"{x(c):.1f},{y(v):.1f}" for c, v in mid)}" fill="none" '
                   f'stroke="{colour}" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"{d}/>')
        for c, v in mid:
            if not dash:
                out.append(f'<circle cx="{x(c):.1f}" cy="{y(v):.1f}" r="4" fill="{colour}" stroke="#ffffff" '
                           f'stroke-width="2"><title>{esc(label)}, {c} clients: {number(v, unit)}</title></circle>')
        ends.append([y(mid[-1][1]), mid[-1][1], x(mid[-1][0]), label])
        desc.append(f"{label}: " + "; ".join(f"{number(v, unit)} at {c}" for c, v in mid) + ".")
    # Value labels at the right end, moved apart where they would touch.
    ends.sort()
    for i in range(1, len(ends)):
        if ends[i][0] - ends[i - 1][0] < 15:
            ends[i][0] = ends[i - 1][0] + 15
    overflow = ends[-1][0] - (bottom_y + 4) if ends else 0
    for e in ends:
        if overflow > 0:
            e[0] -= overflow
        out.append(text(max(e[2] + 12, RIGHT + 8), e[0] + 4, number(e[1], unit), 12.5, INK, 600, tab=True))
    for i, line in enumerate(note):
        out.append(text(20, H - 30 + 15 * i, line, 11))
    out.append("</svg>")
    svg = "".join(out).replace("DESC", f"<desc>{esc(' '.join(desc))}</desc>")
    open(target, "w").write(svg + "\n")
    print(f"{target}: " + " ".join(desc))


if __name__ == "__main__":
    main()
