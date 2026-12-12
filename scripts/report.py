#!/usr/bin/env python3
"""Turns results/*.jsonl into docs/RESULTS.md and SVG charts. Standard library only.

    python3 scripts/report.py results/e1.jsonl results/e2.jsonl ... --out docs
"""
import argparse
import json
import statistics
from collections import defaultdict
from pathlib import Path

PALETTE = ["#1f6feb", "#d1242f", "#2da44e", "#bf8700", "#8250df", "#0a7e8c", "#cf222e", "#57606a"]


def load(paths):
    rows = []
    for p in paths:
        for line in Path(p).read_text().splitlines():
            if line.strip():
                rows.append(json.loads(line))
    return rows


def by(rows, typ, **where):
    return [r for r in rows if r["type"] == typ and all(r.get(k) == v for k, v in where.items())]


def fmt_ms(ms):
    return f"{ms / 1000:.1f} s" if ms >= 1000 else f"{ms:.0f} ms"


def mb(b):
    return b / 1e6


# ---------------------------------------------------------------- SVG helpers
def svg_lines(title, xlabel, ylabel, series, path, width=720, height=360, ylog=False):
    """series: {name: [(x, y), ...]}"""
    ml, mr, mt, mb_ = 64, 150, 40, 48
    w, h = width - ml - mr, height - mt - mb_
    xs = [x for pts in series.values() for x, _ in pts]
    ys = [y for pts in series.values() for _, y in pts if y is not None]
    if not xs or not ys:
        return
    x0, x1 = min(xs), max(xs)
    y1 = max(ys) * 1.08
    y0 = 0

    def sx(x):
        return ml + (x - x0) / ((x1 - x0) or 1) * w

    def sy(y):
        return mt + h - (y - y0) / ((y1 - y0) or 1) * h

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" font-family="system-ui,sans-serif" font-size="12">',
           f'<rect width="{width}" height="{height}" fill="white"/>',
           f'<text x="{ml}" y="22" font-size="14" font-weight="600">{title}</text>']
    for i in range(5):
        yv = y0 + (y1 - y0) * i / 4
        out.append(f'<line x1="{ml}" x2="{ml + w}" y1="{sy(yv):.1f}" y2="{sy(yv):.1f}" stroke="#d0d7de"/>')
        out.append(f'<text x="{ml - 8}" y="{sy(yv) + 4:.1f}" text-anchor="end" fill="#57606a">{yv:.0f}</text>')
    for x in sorted(set(xs)):
        out.append(f'<text x="{sx(x):.1f}" y="{mt + h + 18}" text-anchor="middle" fill="#57606a">{x:g}</text>')
    out.append(f'<text x="{ml + w / 2}" y="{height - 8}" text-anchor="middle" fill="#57606a">{xlabel}</text>')
    out.append(f'<text x="14" y="{mt + h / 2}" transform="rotate(-90 14 {mt + h / 2})" text-anchor="middle" fill="#57606a">{ylabel}</text>')
    for i, (name, pts) in enumerate(series.items()):
        c = PALETTE[i % len(PALETTE)]
        pts = [(x, y) for x, y in pts if y is not None]
        d = " ".join(f"{sx(x):.1f},{sy(y):.1f}" for x, y in pts)
        out.append(f'<polyline fill="none" stroke="{c}" stroke-width="2.2" points="{d}"/>')
        for x, y in pts:
            out.append(f'<circle cx="{sx(x):.1f}" cy="{sy(y):.1f}" r="3" fill="{c}"/>')
        ly = mt + 6 + i * 18
        out.append(f'<rect x="{ml + w + 14}" y="{ly - 9}" width="12" height="12" fill="{c}"/>')
        out.append(f'<text x="{ml + w + 32}" y="{ly + 1}">{name}</text>')
    out.append("</svg>")
    Path(path).write_text("\n".join(out))


def svg_bars(title, ylabel, groups, path, width=720, height=360):
    """groups: [(label, value)]"""
    ml, mr, mt, mb_ = 64, 20, 40, 92
    w, h = width - ml - mr, height - mt - mb_
    if not groups:
        return
    y1 = max(v for _, v in groups) * 1.12 or 1
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" font-family="system-ui,sans-serif" font-size="12">',
           f'<rect width="{width}" height="{height}" fill="white"/>',
           f'<text x="{ml}" y="22" font-size="14" font-weight="600">{title}</text>']
    for i in range(5):
        yv = y1 * i / 4
        yy = mt + h - yv / y1 * h
        out.append(f'<line x1="{ml}" x2="{ml + w}" y1="{yy:.1f}" y2="{yy:.1f}" stroke="#d0d7de"/>')
        out.append(f'<text x="{ml - 8}" y="{yy + 4:.1f}" text-anchor="end" fill="#57606a">{yv:.1f}</text>')
    out.append(f'<text x="14" y="{mt + h / 2}" transform="rotate(-90 14 {mt + h / 2})" text-anchor="middle" fill="#57606a">{ylabel}</text>')
    bw = w / len(groups)
    for i, (label, v) in enumerate(groups):
        c = PALETTE[0] if label.startswith("hudi") else PALETTE[2] if label.startswith("iceberg") else PALETTE[3] if label.startswith("delta") else PALETTE[7]
        x = ml + i * bw + bw * 0.15
        bh = v / y1 * h
        out.append(f'<rect x="{x:.1f}" y="{mt + h - bh:.1f}" width="{bw * 0.7:.1f}" height="{bh:.1f}" fill="{c}"/>')
        out.append(f'<text x="{x + bw * 0.35:.1f}" y="{mt + h - bh - 5:.1f}" text-anchor="middle">{v:.1f}</text>')
        out.append(f'<text x="{x + bw * 0.35:.1f}" y="{mt + h + 14}" text-anchor="end" transform="rotate(-35 {x + bw * 0.35:.1f} {mt + h + 14})" fill="#57606a">{label}</text>')
    out.append("</svg>")
    Path(path).write_text("\n".join(out))


# ---------------------------------------------------------------- report
def table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    for r in rows:
        out.append("| " + " | ".join(str(c) for c in r) + " |")
    return "\n".join(out)


def runs_of(rows, label):
    fm = defaultdict(list)
    for r in by(rows, "batch", label=label):
        fm[r["format"]].append(r)
    return {k: sorted(v, key=lambda r: r["batch"]) for k, v in fm.items()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("results", nargs="+")
    ap.add_argument("--out", default="docs")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    rows = load(a.results)
    md = []
    labels = sorted({r["label"] for r in rows if "label" in r})

    for label in labels:
        runs = runs_of(rows, label)
        if not runs:
            continue
        md.append(f"## {label}\n")
        keysets = sorted({r["keys"] for rs in runs.values() for r in rs})
        # batch time per format
        table_rows = []
        for fmt, rs in sorted(runs.items()):
            upd = [r for r in rs if r["batch"] >= 1]
            if not upd:
                continue
            first, last = upd[0], upd[-1]
            wa = statistics.mean(r["write_amplification"] for r in upd)
            table_rows.append([
                fmt, ",".join(sorted({r["keys"] for r in rs})),
                fmt_ms(first["apply_ms"]), fmt_ms(last["apply_ms"]),
                f"{statistics.mean(r['apply_ms'] for r in upd) / 1000:.1f} s",
                f"{wa:.1f}x", last["files_total"], last["live_files"], f"{mb(last['table_bytes_total']):.0f} MB",
                fmt_ms(sum(r["maintain_ms"] for r in upd)) if any(r["maintain_ms"] for r in upd) else "-",
            ])
        md.append(table(["format", "keys", "first batch", "last batch", "mean batch", "write amp. (mean)",
                         "data files on storage", "files a query reads", "bytes on storage", "maintenance total"],
                        table_rows))
        md.append("")
        series = {}
        for fmt, rs in sorted(runs.items()):
            series[fmt] = [(r["batch"], r["apply_ms"] / 1000) for r in rs if r["batch"] >= 1]
        svg_lines(f"{label}: seconds per batch", "batch", "seconds", series, out / f"{label}-batch-time.svg")
        wa_groups = []
        for fmt, rs in sorted(runs.items()):
            upd = [r for r in rs if r["batch"] >= 1]
            if upd:
                wa_groups.append((fmt, statistics.mean(r["write_amplification"] for r in upd)))
        svg_bars(f"{label}: write amplification (bytes written per byte changed)", "x", wa_groups,
                 out / f"{label}-write-amp.svg")
        # probes
        probes = [r for r in by(rows, "probe", label=label)]
        if probes:
            last_batch = max(r["batch"] for r in probes)
            prow = []
            for r in sorted([p for p in probes if p["batch"] == last_batch], key=lambda r: (r["format"], r["view"])):
                prow.append([r["format"], r["view"], f"{r['point_lookup_ms']:.0f}", f"{r['selective_scan_ms']:.0f}", f"{r['aggregate_ms']:.0f}"])
            md.append(f"\nRead latency after batch {last_batch} (median of 3, milliseconds, Spark SQL):\n")
            md.append(table(["format", "view", "point lookup", "selective scan", "full aggregate"], prow))
            md.append("")
            ps = {}
            for r in probes:
                ps.setdefault(f"{r['format']}/{r['view']}", []).append((r["batch"], r["aggregate_ms"]))
            svg_lines(f"{label}: full-aggregate latency", "batch", "ms", ps, out / f"{label}-read.svg")
        sums = by(rows, "summary", label=label)
        if sums:
            md.append("\nFinal table (row count and checksum) per format:\n")
            md.append(table(["format", "rows", "checksum"], [[s["format"], s["rows"], s["checksum"]] for s in sorted(sums, key=lambda s: s["format"])]))
            md.append("")
    (out / "RESULTS.md").write_text("# Results\n\nGenerated by `scripts/report.py` from `results/*.jsonl`.\n\n" + "\n".join(md) + "\n")
    print("wrote", out / "RESULTS.md")


if __name__ == "__main__":
    main()
