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
def svg_lines(title, xlabel, ylabel, series, path, width=920, height=380, ylog=False):
    """series: {name: [(x, y), ...]}"""
    ml, mr, mt, mb_ = 64, 290, 40, 48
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
    uniq = sorted(set(xs))
    ticks = uniq if len(uniq) <= 9 else [x0 + (x1 - x0) * i / 5 for i in range(6)]
    for x in ticks:
        out.append(f'<text x="{sx(x):.1f}" y="{mt + h + 18}" text-anchor="middle" fill="#57606a">{x:,.0f}</text>')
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


def group_runs(rows, label):
    """One entry per run: key (format, keys, compact_every, hot) -> its batch rows in order."""
    runs = defaultdict(list)
    for r in by(rows, "batch", label=label):
        runs[(r["format"], r["keys"], r.get("compact_every", 0), r.get("hot", 1.0))].append(r)
    return {k: sorted(v, key=lambda r: r["batch"]) for k, v in runs.items()}


def namer(keys):
    """Name each run by the attributes that differ between the runs of one experiment."""
    varying = [i for i in range(1, 4) if len({k[i] for k in keys}) > 1]

    def name(k):
        parts = [k[0]]
        if 1 in varying:
            parts.append(f"{k[1]} keys")
        if 2 in varying:
            parts.append("never compacted" if k[2] == 0 else f"compact every {k[2]}")
        if 3 in varying:
            parts.append("recent only" if k[3] < 1 else "whole table")
        return ", ".join(parts)

    return name


TITLES = {
    "e1-formats": "E1. The same workload in each format",
    "e2-index": "E2. Hudi Merge-on-Read: which index, as the table grows",
    "e3-compaction": "E3. Hudi Merge-on-Read: compaction off the write path",
    "e4-recent-updates": "E4. Control: updates only touch the newest tenth of the table",
}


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
        runs = group_runs(rows, label)
        if not runs:
            continue
        name = namer(list(runs))
        md.append(f"## {TITLES.get(label, label)}\n")
        trs = []
        for k, rs in sorted(runs.items(), key=lambda kv: name(kv[0])):
            upd = [r for r in rs if r["batch"] >= 1]
            if not upd:
                continue
            first, last = upd[0], upd[-1]
            live = [r["live_files"] for r in rs if r["live_files"] >= 0]
            trs.append([
                name(k),
                fmt_ms(first["apply_ms"]), fmt_ms(last["apply_ms"]),
                f"{last['apply_ms'] / first['apply_ms']:.1f}x",
                f"{statistics.mean(r['write_amplification'] for r in upd):.1f}x",
                last["files_total"], live[-1] if live else "-",
                f"{mb(last['table_bytes_total']):.0f} MB",
                fmt_ms(sum(r["maintain_ms"] for r in upd)) if any(r["maintain_ms"] for r in upd) else "-",
                "yes" if len(upd) == max(len(v) for v in runs.values()) - 1 else "stopped early",
            ])
        md.append(table(["run", "first batch", "last batch", "last / first", "write amp. (mean)",
                         "data files on storage", "files a query reads", "bytes on storage",
                         "maintenance (total)", "finished"], trs))
        md.append("")

        series = {name(k): [(r["batch"], r["apply_ms"] / 1000) for r in rs if r["batch"] >= 1] for k, rs in runs.items()}
        svg_lines(f"{label}: seconds per batch", "batch", "seconds", series, out / f"{label}-batch-time.svg")
        if max(len(v) for v in runs.values()) > 6:
            vs_files = {name(k): [(r["files_total"], r["apply_ms"] / 1000) for r in rs if r["batch"] >= 1]
                        for k, rs in runs.items()}
            svg_lines(f"{label}: seconds per batch against data files on storage", "data files on storage",
                      "seconds", vs_files, out / f"{label}-batch-time-vs-files.svg")
        groups = []
        for k, rs in sorted(runs.items(), key=lambda kv: name(kv[0])):
            upd = [r for r in rs if r["batch"] >= 1]
            if upd:
                groups.append((name(k), statistics.mean(r["write_amplification"] for r in upd)))
        svg_bars(f"{label}: write amplification (bytes written per byte changed)", "x", groups,
                 out / f"{label}-write-amp.svg")

        probes = by(rows, "probe", label=label)
        if probes:
            def pk(r):
                return (r["format"], r["keys"], r.get("compact_every", 0), r.get("hot", 1.0))
            last_batch = max(r["batch"] for r in probes)
            prow = []
            for r in sorted([p for p in probes if p["batch"] == last_batch], key=lambda r: (name(pk(r)), r["view"])):
                prow.append([name(pk(r)), r["view"], f"{r['point_lookup_ms']:.0f}",
                             f"{r['selective_scan_ms']:.0f}", f"{r['aggregate_ms']:.0f}"])
            md.append(f"\nRead latency after batch {last_batch}, milliseconds (median of 3 after a warm-up, Spark SQL):\n")
            md.append(table(["run", "view", "point lookup", "selective scan", "full aggregate"], prow))
            md.append("")
            ps = defaultdict(list)
            for r in probes:
                ps[f"{name(pk(r))} / {r['view']}"].append((r["batch"], r["aggregate_ms"]))
            svg_lines(f"{label}: full-aggregate latency", "batch", "ms", dict(ps), out / f"{label}-read.svg")

        sums = by(rows, "summary", label=label)
        if sums:
            groups = defaultdict(set)
            for s in sums:
                groups[s.get("keys", "uuid")].add((s["rows"], s["checksum"]))
            ok = all(len(v) == 1 for v in groups.values())
            md.append(f"\nEnd state: {len(sums)} runs finished; "
                      + ("every run that used the same key layout ended with the identical row count and content "
                         "checksum." if ok else "**row counts or checksums DIFFER between runs of the same workload.**"))
            md.append("")

    (out / "RESULTS.md").write_text("# Results\n\nGenerated by `scripts/report.py` from `results/*.jsonl`.\n\n"
                                    + "\n".join(md) + "\n")
    print("wrote", out / "RESULTS.md")


if __name__ == "__main__":
    main()
