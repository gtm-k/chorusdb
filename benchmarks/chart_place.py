#!/usr/bin/env python3
"""Draw where ChorusDB sits between a far source and the client's own disk.

    python3 chart_place.py results/standard/orders22.runs.csv results/standard/orders22_one_first.runs.csv \
        docs/charts/bench_where_it_sits.svg

Four bars for one client: reading a far web server directly, through a
node as the first reader, through a node after someone else has read the
data, and from its own disk. The engine is DuckDB in every bar, so the
last bar is the floor: it is what a database leaderboard measures.

Standard library only. The output is a plain SVG file.
"""
import csv, sys

INK, SOFT, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
FAR, CHORUS, DISK = "#00b894", "#6a4ce2", "#8a8a8a"      # the same colours as chart.py
W, H, LEFT, RIGHT, TOP, STEP, THICK = 760, 400, 316, 690, 112, 52, 22


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def text(x, y, s, size=12.5, fill=SOFT, weight=None, anchor=None):
    extra = (f' font-weight="{weight}"' if weight else "") + (f' text-anchor="{anchor}"' if anchor else "")
    return f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}"{extra}>{esc(s)}</text>'


def middle(rows, arm, clients, field="median_client_s"):
    """The middle run of a setting: the higher of two."""
    values = sorted(float(r[field]) for r in rows if r["arm"] == arm and int(r["clients"]) == clients)
    return values[len(values) // 2]


def main():
    cold, later, target = sys.argv[1:4]
    cold, later = list(csv.DictReader(open(cold))), list(csv.DictReader(open(later)))
    r0 = cold[0]
    bars = [("Straight from a far web server", "", middle(cold, "direct", 1), FAR),
            ("Through ChorusDB", "the first reader", middle(cold, "swarm", 1), CHORUS),
            ("Through ChorusDB", "after someone else has read it", middle(later, "swarm", 2), CHORUS),
            ("Files on the client's own disk", "what a database leaderboard measures", middle(cold, "local", 1), DISK)]
    top = 60
    x = lambda v: LEFT + (v / top) * (RIGHT - LEFT)
    title = "Where ChorusDB sits: between a far source and your own disk"
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" role="img" '
           f'font-family="system-ui, -apple-system, \'Segoe UI\', sans-serif">', f"<title>{esc(title)}</title>",
           "<desc>" + esc(" ".join(f"{a}{', ' + b if b else ''}: {v:.1f} s." for a, b, v, _ in bars)) + "</desc>",
           f'<rect width="{W}" height="{H}" fill="#ffffff"/>', text(20, 30, title, 17, INK, 600),
           text(20, 49, "Seconds one client waits for its 22 answers (Orders-22, "
                        f"{int(r0['data_bytes']) / 1e6:,.0f} MB of Parquet)."),
           text(20, 68, "The engine is unmodified DuckDB in every bar. Only the way the bytes arrive differs."),
           text(20, 87, f"Far link: {r0['origin_mbit']} Mbit/s, every answer {r0['origin_delay_ms']} ms late. "
                        "Everything on one machine.")]
    bottom = TOP + STEP * len(bars)
    for m in range(0, top + 1, 10):
        out.append(f'<line x1="{x(m):.1f}" y1="{TOP - 6}" x2="{x(m):.1f}" y2="{bottom - 8}" '
                   f'stroke="{AXIS if m == 0 else GRID}" stroke-width="1"/>')
        out.append(text(x(m), bottom + 10, m, 12, SOFT, anchor="middle"))
    out.append(text((LEFT + RIGHT) / 2, bottom + 32, "Seconds", 12, SOFT, anchor="middle"))
    for i, (name, note, v, colour) in enumerate(bars):
        y = TOP + STEP * i
        out.append(text(LEFT - 12, y + (11 if note else 16), name, 12.5, INK, anchor="end"))
        if note:
            out.append(text(LEFT - 12, y + 27, note, 11.5, SOFT, anchor="end"))
        w = max(x(v) - LEFT, 5)
        # A bar that starts flat on the axis and has a rounded end.
        out.append(f'<path d="M{LEFT},{y} h{w - 4:.1f} a4,4 0 0 1 4,4 v{THICK - 8} a4,4 0 0 1 -4,4 h{-(w - 4):.1f} z" '
                   f'fill="{colour}"><title>{esc(name)}{", " + esc(note) if note else ""}: {v:.1f} s</title></path>')
        out.append(text(LEFT + w + 8, y + 16, f"{v:.1f} s", 12.5, INK, 600))
    out.append(text(20, H - 30, "This workload is derived from the TPC-H Benchmark and is not comparable to published "
                                "TPC-H Benchmark", 11))
    out.append(text(20, H - 15, "results, as this implementation does not comply with all requirements of the "
                                "TPC-H Benchmark.", 11))
    out.append("</svg>")
    open(target, "w").write("".join(out) + "\n")
    print(f"{target}: " + "; ".join(f"{a}{' (' + b + ')' if b else ''} {v:.2f} s" for a, b, v, _ in bars))


if __name__ == "__main__":
    main()
