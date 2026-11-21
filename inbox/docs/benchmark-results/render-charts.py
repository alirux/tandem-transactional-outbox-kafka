#!/usr/bin/env python3
"""Draws the performance charts of the user guide from the archived runs of this directory.

Python standard library only. Everything plotted is parsed from the archives (results.csv and
timeseries.csv under the run directories): no number is typed here, so a redraw either reproduces the
committed SVGs from the committed data or `--check` fails.

    python3 docs/benchmark-results/render-charts.py            # writes guide/assets/benchmark/*.svg
    python3 docs/benchmark-results/render-charts.py --check    # fails when the committed SVGs differ

The charts are on a light background so that they read on the guide and in a printed page; colours are
the Okabe and Ito palette, which stays distinguishable under the common colour vision deficiencies,
and every series is also named in a legend or a label, so colour is never the only carrier.
"""

import csv
import html
import math
import pathlib
import sys
import xml.etree.ElementTree as ET

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent.parent
ARCHIVE = "2026-11-21-first-release"
BASE = HERE / ARCHIVE
OUT = ROOT / "guide" / "assets" / "benchmark"
RUNS = ("run7-durable/a", "run7-durable/b", "run7-durable/c")
CPU_RUN = "run7-durable/a"
HOST = "laptop (Intel i7-8850H, Docker Desktop), durable PostgreSQL, not a reference host"

BG = "#FFFFFF"
INK = "#1B2430"
MUTED = "#5A6678"
GRID = "#E3E8EF"
AXIS = "#8793A6"
BAND = "#F2F5F9"

BLUE = "#0072B2"
ORANGE = "#E69F00"
GREEN = "#009E73"
VERMILLION = "#D55E00"
PINK = "#CC79A7"
SKY = "#56B4E9"
SLATE = "#7A8799"

SANS = 'Helvetica,Arial,sans-serif'


# --------------------------------------------------------------------------- #
# Data
# --------------------------------------------------------------------------- #
# Drains disturbed by the host, named in the archive's README and left out of every figure.
DISTURBED = {("run7-durable/b", "I3", "dup100-plain")}


def load_results(run):
    """{(scenario, variant, metric): float} of one run; rows whose value is not a number, and the rows of
    a disturbed drain, are skipped."""
    path = BASE / run / "results.csv"
    if not path.exists():
        raise SystemExit(f"missing archive: {path}")
    data = {}
    with path.open(newline="") as fh:
        for row in csv.DictReader(fh):
            if (run, row["scenario"], row["variant"]) in DISTURBED:
                continue
            try:
                data[(row["scenario"], row["variant"], row["metric"])] = float(row["value"])
            except ValueError:
                continue
    return data


def load_timeseries(run):
    path = BASE / run / "timeseries.csv"
    if not path.exists():
        raise SystemExit(f"missing archive: {path}")
    rows = []
    with path.open(newline="") as fh:
        for row in csv.DictReader(fh):
            rows.append({"t": float(row["elapsed_s"]), "scenario": row["scenario"], "variant": row["variant"],
                         "harness": float(row["harness_cpu_cores"]), "postgres": float(row["postgres_cpu_cores"]),
                         "kafka": float(row["kafka_cpu_cores"]), "done": int(row["records_done"])})
    return rows


def spread(runs, scenario, variant, metric):
    """(mean, min, max) of a metric over the runs that carry it."""
    values = [r[(scenario, variant, metric)] for r in runs if (scenario, variant, metric) in r]
    if not values:
        raise SystemExit(f"no run has {scenario}/{variant}/{metric}")
    return sum(values) / len(values), min(values), max(values)


# --------------------------------------------------------------------------- #
# A very small SVG toolkit
# --------------------------------------------------------------------------- #
def esc(s):
    return html.escape(str(s), quote=True)


def n(v):
    """A coordinate, with one decimal: deterministic, so a redraw is byte for byte the same."""
    return f"{v:.1f}"


def nice_axis(maxval, ticks=5):
    """An axis top and a step that read as round numbers and cover maxval."""
    if maxval <= 0:
        return 1.0, 0.2
    raw = maxval / ticks
    mag = 10 ** math.floor(math.log10(raw))
    step = next((m * mag for m in (1, 2, 2.5, 5, 10) if m * mag >= raw), 10 * mag)
    return math.ceil(maxval / step - 1e-9) * step, step


def thousands(v, decimals=0):
    return f"{v:,.{decimals}f}"


class Svg:
    def __init__(self, width, height, title, description):
        self.w, self.h = width, height
        self.title, self.description = title, description
        self.parts = []

    def add(self, s):
        self.parts.append(s)

    def text(self, x, y, s, size=12, fill=INK, anchor="start", weight=None, rotate=None):
        extra = f' font-weight="{weight}"' if weight else ""
        if rotate is not None:
            extra += f' transform="rotate({rotate} {n(x)} {n(y)})"'
        self.add(f'<text x="{n(x)}" y="{n(y)}" font-size="{size}" fill="{fill}" text-anchor="{anchor}"{extra}>'
                 f'{esc(s)}</text>')

    def rect(self, x, y, w, h, fill, stroke=None, rx=0, opacity=None):
        extra = (f' stroke="{stroke}" stroke-width="1"' if stroke else "")
        extra += (f' fill-opacity="{opacity}"' if opacity is not None else "")
        self.add(f'<rect x="{n(x)}" y="{n(y)}" width="{n(max(w, 0))}" height="{n(max(h, 0))}" rx="{rx}" '
                 f'fill="{fill}"{extra}/>')

    def line(self, x1, y1, x2, y2, stroke=AXIS, width=1, dash=None):
        extra = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<line x1="{n(x1)}" y1="{n(y1)}" x2="{n(x2)}" y2="{n(y2)}" stroke="{stroke}" '
                 f'stroke-width="{width}"{extra}/>')

    def polyline(self, points, stroke, width=2):
        pts = " ".join(f"{n(x)},{n(y)}" for x, y in points)
        self.add(f'<polyline points="{pts}" fill="none" stroke="{stroke}" stroke-width="{width}" '
                 f'stroke-linejoin="round" stroke-linecap="round"/>')

    def circle(self, x, y, r, fill):
        self.add(f'<circle cx="{n(x)}" cy="{n(y)}" r="{r}" fill="{fill}" stroke="{BG}" stroke-width="1.5"/>')

    def header(self, title, subtitle):
        self.text(32, 38, title, 20, INK, weight="bold")
        self.text(32, 60, subtitle, 13, MUTED)

    def footer(self, source):
        self.line(32, self.h - 50, self.w - 32, self.h - 50, GRID)
        self.text(32, self.h - 30, source, 11.5, MUTED)
        self.text(32, self.h - 14, "Host: " + HOST + ".", 11.5, MUTED)

    def legend(self, x, y, items, size=12.5):
        """items: (label, colour); laid out in one row from x."""
        for label, colour in items:
            self.rect(x, y - 10, 12, 12, colour, rx=2)
            self.text(x + 18, y, label, size, INK)
            x += 18 + 7.0 * len(label) + 22
        return x

    def render(self):
        body = "\n  ".join(self.parts)
        return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.w}" height="{self.h}" '
                f'viewBox="0 0 {self.w} {self.h}" role="img" font-family="{SANS}">\n'
                f'  <title>{esc(self.title)}</title>\n  <desc>{esc(self.description)}</desc>\n'
                f'  <rect x="0" y="0" width="{self.w}" height="{self.h}" fill="{BG}"/>\n'
                f'  {body}\n</svg>\n')


class Plot:
    """A plot area with a linear y axis from 0 and gridlines; the caller places the x marks."""

    def __init__(self, svg, left, top, width, height, ymax, ylabel, decimals=0, ticks=5):
        self.svg, self.l, self.t, self.w, self.h = svg, left, top, width, height
        self.ytop, step = nice_axis(ymax, ticks)
        v = 0.0
        while v <= self.ytop + 1e-9:
            y = self.y(v)
            svg.line(left, y, left + width, y, GRID)
            svg.text(left - 8, y + 4, thousands(v, decimals if step < 1 else 0), 11.5, MUTED, anchor="end")
            v += step
        svg.line(left, top + height, left + width, top + height, AXIS)
        svg.text(left - 58, top + height / 2, ylabel, 12, MUTED, anchor="middle", rotate=-90)

    def y(self, v):
        return self.t + self.h - (v / self.ytop) * self.h


def whisker(svg, x, y_lo, y_hi, colour=INK):
    svg.line(x, y_lo, x, y_hi, colour, 1.6)
    for y in (y_lo, y_hi):
        svg.line(x - 5, y, x + 5, y, colour, 1.6)


# --------------------------------------------------------------------------- #
# a. I1: throughput and service time
# --------------------------------------------------------------------------- #
I1_VARIANTS = (("baseline", "baseline (no inbox)", SLATE), ("inline", "inline", BLUE),
               ("inline-observed", "inline, observed", ORANGE))


def chart_overhead(runs, _cpu):
    W, H = 980, 560
    svg = Svg(W, H, "I1: the overhead of the inbox",
              "Drain throughput and service time at p50 and p99 of the baseline, the inline inbox and the inline "
              "inbox with observability, with the range over three runs.")
    svg.header("What the inbox costs per event (I1)",
               "Drain of 60 thousand records, the handler is two statements; bars are the mean of 3 runs, whiskers the min to max")
    svg.legend(32, 92, [(label, colour) for _, label, colour in I1_VARIANTS])

    # left: throughput
    stats = {v: spread(runs, "I1", v, "throughput") for v, _, _ in I1_VARIANTS}
    plot = Plot(svg, 100, 120, 330, 300, max(s[2] for s in stats.values()) * 1.12, "throughput, events per second")
    slot = plot.w / 3
    for i, (v, label, colour) in enumerate(I1_VARIANTS):
        mean, lo, hi = stats[v]
        cx = plot.l + slot * i + slot / 2
        svg.rect(cx - 30, plot.y(mean), 60, plot.t + plot.h - plot.y(mean), colour)
        whisker(svg, cx, plot.y(lo), plot.y(hi))
        svg.text(cx, plot.y(hi) - 8, thousands(mean), 12.5, INK, anchor="middle", weight="bold")
        svg.text(cx, plot.t + plot.h + 20, ["baseline", "inline", "observed"][i], 12, MUTED, anchor="middle")
    svg.text(plot.l + plot.w / 2, plot.t + plot.h + 44, "higher is better", 11.5, MUTED, anchor="middle")

    # right: service time p50 and p99
    times = {(v, p): spread(runs, "I1", v, f"service_time.{p}") for v, _, _ in I1_VARIANTS for p in ("p50", "p99")}
    plot2 = Plot(svg, 570, 120, 370, 300, max(s[2] for s in times.values()) * 1.12, "service time of one record, ms",
                 decimals=1)
    group = plot2.w / 2
    for g, p in enumerate(("p50", "p99")):
        for i, (v, _, colour) in enumerate(I1_VARIANTS):
            mean, lo, hi = times[(v, p)]
            cx = plot2.l + group * g + group / 2 + (i - 1) * 46
            svg.rect(cx - 19, plot2.y(mean), 38, plot2.t + plot2.h - plot2.y(mean), colour)
            whisker(svg, cx, plot2.y(lo), plot2.y(hi))
            svg.text(cx, plot2.y(hi) - 8, f"{mean:.2f}", 11.5, INK, anchor="middle", weight="bold")
        svg.text(plot2.l + group * g + group / 2, plot2.t + plot2.h + 20, p, 12.5, INK, anchor="middle")
    svg.text(plot2.l + plot2.w / 2, plot2.t + plot2.h + 44, "lower is better", 11.5, MUTED, anchor="middle")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/run7-durable a to c (results.csv, scenario I1).")
    return svg.render()


# --------------------------------------------------------------------------- #
# b. I3: throughput by duplicate ratio
# --------------------------------------------------------------------------- #
def chart_duplicates(runs, _cpu):
    W, H = 980, 540
    svg = Svg(W, H, "I3: throughput by duplicate ratio",
              "Drain throughput with 0, 10 and 100 percent duplicates and a full re-read, plain against guarded "
              "form of the conditional write, with the range over three runs.")
    svg.header("What a duplicate costs (I3)",
               "Throughput of a drain by share of duplicates; bars are the mean of 3 runs, whiskers the min to max")
    forms = (("plain", "plain form (kept)", BLUE), ("guarded", "guarded form", PINK))
    svg.legend(32, 92, [(label, colour) for _, label, colour in forms])
    groups = (("dup0", "0% duplicates"), ("dup10", "10% duplicates"), ("dup100", "100% duplicates"),
              ("dup100|reread", "100%, a second group re-reads"))

    def variant(group, form):
        return f"{group}-{form}" if "|" not in group else f"{group.split('|')[0]}-{form}-reread"

    stats = {(g, f): spread(runs, "I3", variant(g, f), "throughput") for g, _ in groups for f, _, _ in forms}
    plot = Plot(svg, 100, 120, 840, 290, max(s[2] for s in stats.values()) * 1.12, "throughput, events per second")
    slot = plot.w / len(groups)
    for gi, (g, label) in enumerate(groups):
        for fi, (f, _, colour) in enumerate(forms):
            mean, lo, hi = stats[(g, f)]
            cx = plot.l + slot * gi + slot / 2 + (fi - 0.5) * 78
            svg.rect(cx - 30, plot.y(mean), 60, plot.t + plot.h - plot.y(mean), colour)
            whisker(svg, cx, plot.y(lo), plot.y(hi))
            svg.text(cx, plot.y(hi) - 8, thousands(mean), 12.5, INK, anchor="middle", weight="bold")
        svg.text(plot.l + slot * gi + slot / 2, plot.t + plot.h + 22, label, 12.5, INK, anchor="middle")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/run7-durable a to c (results.csv, scenario I3).")
    return svg.render()


# --------------------------------------------------------------------------- #
# c. I4: size and p99 by mark count
# --------------------------------------------------------------------------- #
def log_ticks(lo, hi):
    ticks, v = [], lo
    while v <= hi * 1.0001:
        ticks.append(v)
        v *= 10
    return ticks


def mark_label(v):
    return {10_000: "10 thousand", 100_000: "100 thousand", 1_000_000: "1 million", 10_000_000: "10 million"}.get(
        int(v), thousands(v))


def chart_marks(runs, _cpu):
    data = runs[0]
    counts = sorted({int(v.split("-")[1]) for (s, v, m) in data if s == "I4" and v.startswith("marks-")})
    W, H = 980, 540
    svg = Svg(W, H, "I4: the mark table by number of marks",
              "Size of the mark table and its index in MiB and the 99th percentile service time, by number of "
              "pre-seeded marks from ten thousand to ten million.")
    svg.header("The growth of the marks (I4)",
               "Mark table pre-seeded to N rows, then a drain over it (one run); the x axis is logarithmic")
    lo, hi = counts[0], counts[-1]
    lx = lambda v, left, width: left + (math.log10(v) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * width

    # left: stacked size
    sizes = {c: (data[("I4", f"marks-{c}", "marks.table_before")], data[("I4", f"marks-{c}", "marks.index_before")])
             for c in counts}
    svg.legend(32, 92, [("table", BLUE), ("index", SKY)])
    plot = Plot(svg, 100, 120, 340, 290, max(t + i for t, i in sizes.values()) * 1.1, "table and index size, MiB")
    pad = 30
    inner = plot.w - 2 * pad
    for c in counts:
        cx = lx(c, plot.l + pad, inner)
        table, index = sizes[c]
        svg.rect(cx - 22, plot.y(table), 44, plot.t + plot.h - plot.y(table), BLUE)
        svg.rect(cx - 22, plot.y(table + index), 44, plot.y(table) - plot.y(table + index), SKY)
        total = table + index
        svg.text(cx, plot.y(total) - 8, thousands(total, 1 if total < 100 else 0), 11.5, INK, anchor="middle",
                 weight="bold")
        svg.text(cx, plot.t + plot.h + 20, mark_label(c).replace(" thousand", "k").replace(" million", "M"), 12,
                 MUTED, anchor="middle")
    svg.text(plot.l + plot.w / 2, plot.t + plot.h + 44, "marks in the table (log scale)", 12, MUTED, anchor="middle")

    # right: p99
    p99 = {c: data[("I4", f"marks-{c}", "service_time.p99")] for c in counts}
    p50 = {c: data[("I4", f"marks-{c}", "service_time.p50")] for c in counts}
    plot2 = Plot(svg, 570, 120, 360, 290, max(p99.values()) * 1.15, "service time of one record, ms", decimals=1)
    inner2 = plot2.w - 2 * pad
    for name, series, colour in (("p99", p99, VERMILLION), ("p50", p50, GREEN)):
        pts = [(lx(c, plot2.l + pad, inner2), plot2.y(series[c])) for c in counts]
        svg.polyline(pts, colour, 2.5)
        for (x, y), c in zip(pts, counts):
            svg.circle(x, y, 4.5, colour)
            svg.text(x, y - 11, f"{series[c]:.2f}", 11.5, colour, anchor="middle", weight="bold")
    for c in counts:
        svg.text(lx(c, plot2.l + pad, inner2), plot2.t + plot2.h + 20,
                 mark_label(c).replace(" thousand", "k").replace(" million", "M"), 12, MUTED, anchor="middle")
    svg.legend(plot2.l, plot2.t - 12, [("p99", VERMILLION), ("p50", GREEN)])
    svg.text(plot2.l + plot2.w / 2, plot2.t + plot2.h + 44, "marks in the table (log scale)", 12, MUTED, anchor="middle")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/run7-durable/a (results.csv, scenario I4); one run.")
    return svg.render()


# --------------------------------------------------------------------------- #
# d. I6: marks against the processed table, per simulated week
# --------------------------------------------------------------------------- #
def chart_growth(runs, _cpu):
    data = runs[0]
    weeks = sorted({int(v[4:]) for (s, v, m) in data if s == "I6" and v.startswith("week")})
    mib = lambda w, series: data[("I6", f"week{w}", f"{series}.bytes")] / (1024 * 1024)
    marks = [mib(w, "marks") for w in weeks]
    processed = [mib(w, "processed") for w in weeks]
    # The crossover, interpolated linearly between the two weeks that bracket it.
    cross = None
    for i in range(1, len(weeks)):
        before, after = marks[i - 1] - processed[i - 1], marks[i] - processed[i]
        if before <= 0 < after:
            cross = weeks[i - 1] + (-before) / (after - before)
            cross_value = marks[i - 1] + (marks[i] - marks[i - 1]) * (cross - weeks[i - 1])
            first_week = weeks[i]
            break
    W, H = 980, 540
    svg = Svg(W, H, "I6: marks against the processed table",
              "Size in MiB of the mark table and of a processed messages table with 7 days retention, per simulated "
              "week, with short lived aggregates of four events; the marks overtake the processed table in week 6.")
    svg.header("Marks against a processed table, short lived aggregates (I6)",
               "Orders of 4 events, 20 thousand new orders a day, 7 day retention on the processed table (one run)")
    svg.legend(32, 92, [("marks (one row per order, never removed)", BLUE),
                        ("processed table (7 days kept)", ORANGE)])
    plot = Plot(svg, 100, 120, 840, 290, max(marks + processed) * 1.15, "table size, MiB")
    x0, x1 = weeks[0], weeks[-1]
    X = lambda w: plot.l + 40 + (w - x0) / (x1 - x0) * (plot.w - 80)
    for w in weeks:
        svg.line(X(w), plot.t + plot.h, X(w), plot.t + plot.h + 5, AXIS)
        svg.text(X(w), plot.t + plot.h + 20, str(w), 12, MUTED, anchor="middle")
    svg.text(plot.l + plot.w / 2, plot.t + plot.h + 44, "simulated week", 12, MUTED, anchor="middle")
    for series, colour, dy in ((marks, BLUE, -12), (processed, ORANGE, 20)):
        svg.polyline([(X(w), plot.y(v)) for w, v in zip(weeks, series)], colour, 2.8)
        for w, v in zip(weeks, series):
            svg.circle(X(w), plot.y(v), 4.5, colour)
    svg.text(X(weeks[-1]) + 4, plot.y(marks[-1]) - 12, f"{marks[-1]:.0f}", 12, BLUE, anchor="end", weight="bold")
    svg.text(X(weeks[-1]) + 4, plot.y(processed[-1]) + 20, f"{processed[-1]:.0f}", 12, ORANGE, anchor="end",
             weight="bold")
    if cross is not None:
        cx, cy = X(cross), plot.y(cross_value)
        svg.line(cx, plot.t, cx, plot.t + plot.h, VERMILLION, 1.5, "5 4")
        svg.circle(cx, cy, 7, VERMILLION)
        svg.text(cx - 10, plot.t + 20, f"crossover near week {cross:.1f}:", 12.5, VERMILLION, anchor="end",
                 weight="bold")
        svg.text(cx - 10, plot.t + 37, f"the marks are larger from week {first_week}", 12.5, VERMILLION,
                 anchor="end")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/run7-durable/a (results.csv, scenario I6); sizes measured after VACUUM.")
    return svg.render()


# --------------------------------------------------------------------------- #
# e. CPU per 1000 events
# --------------------------------------------------------------------------- #
CPU_ROWS = (("I1", "baseline", "I1 baseline, no inbox"), ("I1", "inline", "I1 inline"),
            ("I1", "inline-observed", "I1 inline, observed"),
            ("I3", "dup0-plain", "I3 0% duplicates"), ("I3", "dup100-plain-reread", "I3 100% duplicates, re-read"),
            ("I5", "marks", "I5 marks"), ("I5", "processed", "I5 processed table"))
COMPONENTS = (("harness", "consumer (harness JVM)", ORANGE), ("postgres", "PostgreSQL", BLUE),
              ("kafka", "Kafka", GREEN))


def chart_cpu(_runs, cpu):
    W, H = 980, 580
    svg = Svg(W, H, "CPU per 1000 events",
              "Milliseconds of CPU per thousand events, split into the consumer, PostgreSQL and Kafka, for the "
              "baseline, the inline inbox, duplicates, and marks against a processed table.")
    svg.header("CPU per 1000 events, by component",
               "Milliseconds of CPU time per thousand events over the measured window of a drain (one run)")
    svg.legend(32, 92, [(label, colour) for _, label, colour in COMPONENTS])
    values = []
    for scenario, variant, _ in CPU_ROWS:
        values.append([cpu[(scenario, variant, f"cpu.{c}.per_1k")] for c, _, _ in COMPONENTS])
    top, step = nice_axis(max(sum(v) for v in values) * 1.12, 5)
    left, right, y0, rowh = 250, 80, 120, 44
    width = W - left - right
    X = lambda v: left + v / top * width
    height = rowh * len(CPU_ROWS)
    v = 0.0
    while v <= top + 1e-9:
        svg.line(X(v), y0 - 6, X(v), y0 + height, GRID)
        svg.text(X(v), y0 + height + 20, thousands(v), 11.5, MUTED, anchor="middle")
        v += step
    svg.text(left + width / 2, y0 + height + 44, "CPU time per 1000 events, milliseconds (lower is better)", 12, MUTED,
             anchor="middle")
    for i, ((scenario, variant, label), vals) in enumerate(zip(CPU_ROWS, values)):
        y = y0 + rowh * i + 6
        svg.text(left - 12, y + 19, label, 12.5, INK, anchor="end")
        x = 0.0
        for val, (_, _, colour) in zip(vals, COMPONENTS):
            svg.rect(X(x), y, X(x + val) - X(x), 30, colour)
            if X(x + val) - X(x) > 34:
                svg.text((X(x) + X(x + val)) / 2, y + 19, f"{val:.0f}", 11.5, "#FFFFFF", anchor="middle",
                         weight="bold")
            x += val
        svg.text(X(x) + 8, y + 19, f"{x:.0f}", 12.5, INK, weight="bold")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/{CPU_RUN} (results.csv, cpu rows); consumer = harness JVM.")
    return svg.render()


# --------------------------------------------------------------------------- #
# f. CPU cores over time
# --------------------------------------------------------------------------- #
def moving_average(values, window):
    out, total = [], 0.0
    for i, v in enumerate(values):
        total += v
        if i >= window:
            total -= values[i - window]
        out.append(total / min(i + 1, window))
    return out


def chart_timeline(_runs, _cpu, series=None):
    rows = series
    W, H = 1100, 540
    svg = Svg(W, H, "CPU cores over time",
              "Cores used by the harness, PostgreSQL and Kafka every second over the whole run, with the "
              "scenarios shaded.")
    svg.header("CPU over the whole run",
               "Cores used, one sample per second, smoothed over 5 s; the bands are the scenarios (the E1 segment of this run had a defect of the load driver, see the archive README)")
    svg.legend(32, 92, [(label, colour) for _, label, colour in COMPONENTS])
    smooth = {c: moving_average([r[c] for r in rows], 5) for c, _, _ in COMPONENTS}
    ymax = max(max(v) for v in smooth.values()) * 1.1
    tmax = rows[-1]["t"]
    plot = Plot(svg, 100, 130, 960, 270, ymax, "cores used", decimals=1)
    X = lambda t: plot.l + t / tmax * plot.w
    # scenario bands, from the labels of the samples
    spans, start = [], None
    for i, r in enumerate(rows):
        if start is None or r["scenario"] != rows[start]["scenario"]:
            if start is not None:
                spans.append((rows[start]["scenario"], rows[start]["t"], r["t"]))
            start = i
    spans.append((rows[start]["scenario"], rows[start]["t"], tmax))
    shade = 0
    for name, t0, t1 in spans:
        if name == "-":
            continue
        if shade % 2 == 0:
            svg.rect(X(t0), plot.t, X(t1) - X(t0), plot.h, BAND)
        shade += 1
        if X(t1) - X(t0) > 22:
            svg.text((X(t0) + X(t1)) / 2, plot.t + 16, name, 12.5, INK, anchor="middle", weight="bold")
    # grid again over the bands
    v = 0.0
    while v <= plot.ytop + 1e-9:
        svg.line(plot.l, plot.y(v), plot.l + plot.w, plot.y(v), GRID)
        v += nice_axis(ymax, 5)[1]
    for c, _, colour in COMPONENTS:
        svg.polyline([(X(r["t"]), plot.y(v)) for r, v in zip(rows, smooth[c])], colour, 1.8)
    ticks = nice_axis(tmax, 8)[1]
    t = 0.0
    while t <= tmax:
        svg.line(X(t), plot.t + plot.h, X(t), plot.t + plot.h + 5, AXIS)
        svg.text(X(t), plot.t + plot.h + 20, f"{t / 60:.0f}", 11.5, MUTED, anchor="middle")
        t += ticks
    svg.text(plot.l + plot.w / 2, plot.t + plot.h + 44, "elapsed time, minutes", 12, MUTED, anchor="middle")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/{CPU_RUN} (timeseries.csv). Cores of the Docker VM, "
               f"which has 12.")
    return svg.render()


# --------------------------------------------------------------------------- #
# g. E1: latency percentiles
# --------------------------------------------------------------------------- #
E1_RUNS = ("run8-e/a", "run8-e/b", "run8-e/c")


def chart_latency(_runs, _cpu):
    runs = [load_results(r) for r in E1_RUNS]
    percentiles = ("p50", "p99", "p99.9")
    series = (("latency", "end to end: producer's write to consumer's commit", SLATE),
              ("latency.from_publish", "consumer's share: relay's publish to consumer's commit", BLUE))
    stats = {(m, p): spread(runs, "E1", "paced", f"{m}.{p}") for m, _, _ in series for p in percentiles}
    rate = runs[0][("E1", "paced", "rate.target")]
    W, H = 980, 520
    svg = Svg(W, H, "E1: end to end latency",
              "Latency at 500 events per second, p50, p99 and p99.9 in milliseconds on a log scale: from the "
              "producer's intended write time to the consumer's commit, and from the relay's publish to the "
              "consumer's commit; the median of three runs with the range.")
    svg.header(f"End to end latency at {rate:.0f} events per second (E1)",
               "Bars are the median of 3 runs, whiskers the min to max; log scale")
    svg.legend(32, 92, [(label, colour) for _, label, colour in series])
    left, top, width, height = 100, 124, 840, 290
    lo_exp, hi_exp = 0, 3  # 1 ms to 1 s

    def y(v):
        v = max(v, 10 ** lo_exp)
        return top + height - (math.log10(v) - lo_exp) / (hi_exp - lo_exp) * height

    for e in range(lo_exp, hi_exp + 1):
        yy = y(10 ** e)
        svg.line(left, yy, left + width, yy, GRID)
        svg.text(left - 8, yy + 4, thousands(10 ** e), 11.5, MUTED, anchor="end")
    svg.line(left, top + height, left + width, top + height, AXIS)
    svg.text(left - 58, top + height / 2, "latency, ms (log)", 12, MUTED, anchor="middle", rotate=-90)
    group = width / len(percentiles)
    for g, p in enumerate(percentiles):
        for i, (m, _, colour) in enumerate(series):
            values = sorted(r[("E1", "paced", f"{m}.{p}")] for r in runs)
            median = values[len(values) // 2]
            cx = left + group * g + group / 2 + (i - 0.5) * 80
            svg.rect(cx - 32, y(median), 64, top + height - y(median), colour)
            whisker(svg, cx, y(values[0]), y(values[-1]))
            svg.text(cx, y(values[-1]) - 8, f"{median:,.0f} ms", 12, INK, anchor="middle", weight="bold")
        svg.text(left + group * g + group / 2, top + height + 22, p, 13, INK, anchor="middle")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/run8-e a to c (results.csv, scenario E1).")
    return svg.render()


# --------------------------------------------------------------------------- #
# h. E1: the tail, second by second, before and after the outbox had statistics
# --------------------------------------------------------------------------- #
E1_DIAGNOSIS = (("run6-e1/diagnosis-before/e1-probe.csv", "outbox left to autovacuum", VERMILLION),
                ("run6-e1/probe/e1-probe.csv", "outbox analyzed in the warm up", BLUE))


def load_probe(path):
    with open(BASE / path, newline="") as f:
        return [(float(r["elapsed_s"]), float(r["e2e_p99_ms"]), int(r["outbox_autovacuums"] or 0))
                for r in csv.DictReader(f) if r["e2e_p99_ms"]]


def chart_tail(_runs, _cpu):
    W, H = 980, 520
    svg = Svg(W, H, "E1: the tail second by second",
              "The p99 of the end to end latency of the events applied in each second of E1, on a log scale: "
              "a run whose outbox is left to autovacuum, and a run whose outbox is analyzed early in the warm "
              "up; the first autovacuum of the outbox is marked.")
    svg.header("Where the tail of E1 came from",
               "p99 end to end of each second, log scale; the warm up (first 20 s) is shaded and not measured")
    svg.legend(32, 92, [(label, colour) for _, label, colour in E1_DIAGNOSIS])
    left, top, width, height = 100, 124, 840, 290
    lo_exp, hi_exp = 1, 4  # 10 ms to 10 s
    series = [(load_probe(path), colour) for path, _, colour in E1_DIAGNOSIS]
    tmax = max(rows[-1][0] for rows, _ in series)
    X = lambda t: left + t / tmax * width

    def y(v):
        v = min(max(v, 10 ** lo_exp), 10 ** hi_exp)
        return top + height - (math.log10(v) - lo_exp) / (hi_exp - lo_exp) * height

    svg.rect(X(0), top, X(20) - X(0), height, BAND)
    for e in range(lo_exp, hi_exp + 1):
        svg.line(left, y(10 ** e), left + width, y(10 ** e), GRID)
        svg.text(left - 8, y(10 ** e) + 4, thousands(10 ** e), 11.5, MUTED, anchor="end")
    svg.line(left, top + height, left + width, top + height, AXIS)
    svg.text(left - 58, top + height / 2, "p99, ms (log)", 12, MUTED, anchor="middle", rotate=-90)
    for rows, colour in series:
        svg.polyline([(X(t), y(v)) for t, v, _ in rows], colour, 2)
        first = next((t for t, _, vacuums in rows if vacuums > 0), None)
        if first is not None:
            svg.line(X(first), top, X(first), top + height, colour, 1, dash="4 4")
            svg.text(X(first) + 4, top + 14, "first autovacuum", 11.5, colour)
    for t in range(0, int(tmax) + 1, 10):
        svg.line(X(t), top + height, X(t), top + height + 5, AXIS)
        svg.text(X(t), top + height + 20, str(t), 11.5, MUTED, anchor="middle")
    svg.text(left + width / 2, top + height + 44, "elapsed time of the scenario, seconds", 12, MUTED,
             anchor="middle")
    svg.footer(f"Source: docs/benchmark-results/{ARCHIVE}/run6-e1 diagnosis-before and probe (e1-probe.csv), with fsync off.")
    return svg.render()


# --------------------------------------------------------------------------- #
CHARTS = (("overhead", chart_overhead), ("duplicates", chart_duplicates), ("marks", chart_marks),
          ("growth", chart_growth), ("cpu-per-1k", chart_cpu), ("cpu-timeline", chart_timeline),
          ("latency", chart_latency), ("tail", chart_tail))


def render_all():
    runs = [load_results(r) for r in RUNS]
    cpu = load_results(CPU_RUN)
    series = load_timeseries(CPU_RUN)
    out = {}
    for name, fn in CHARTS:
        svg = fn(runs, cpu, series) if name == "cpu-timeline" else fn(runs, cpu)
        ET.fromstring(svg)  # must parse
        out[f"{name}.svg"] = svg
    return out


def main(argv):
    rendered = render_all()
    if "--check" in argv:
        stale = [name for name, svg in rendered.items()
                 if not (OUT / name).exists() or (OUT / name).read_text() != svg]
        if stale:
            print(f"the committed charts differ from a fresh render: {', '.join(stale)}\n"
                  f"run: python3 docs/benchmark-results/render-charts.py", file=sys.stderr)
            return 1
        print(f"{len(rendered)} charts match the archives")
        return 0
    OUT.mkdir(parents=True, exist_ok=True)
    for name, svg in rendered.items():
        (OUT / name).write_text(svg)
        print(f"wrote {OUT / name} ({len(svg)} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
