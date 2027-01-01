#!/usr/bin/env python3
"""Plot a completed four-host Titanic fuse-split trace (two 60 s phases).

.venv/bin/python bench/plot_titanic_4hosts.py logs/run_YYYYMMDD_HHMMSS
Requires matplotlib and numpy. Original logs are read-only.
"""

import argparse
import csv
import itertools
import json
from collections import Counter
from pathlib import Path

import matplotlib as mpl

mpl.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.patches import Patch
from matplotlib.ticker import FixedLocator, FuncFormatter

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("run", type=Path)
args = parser.parse_args()
root = args.run
out = root / "plots"
out.mkdir(exist_ok=True)
data = out / "data"
data.mkdir(exist_ok=True)


def read(name):
    with (root / name).open() as f:
        return [json.loads(line) for line in f if line.strip()]


def export(name, headers, rows):
    with (data / (name + ".csv")).open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


d = json.loads((root / "master_summary.json").read_text())
hosts = ["host1", "host2", "host3", "host4"]
stages = ["ingest", "parse", "calibrate", "seal", "sink"]
physical = stages + ["parse_calibrate", "calibrate_seal"]
log = {h: read(("" if h == "host1" else "worker_" + h + "/") + "master.jsonl") for h in hosts}
master = log["host1"]
agents = {role: read(role + "_agent.jsonl") for role in ["logical", "physical"]}
hints = read("hints_bus.jsonl")
source = next(i for i in master if i["msg"] == "dataset source finished")
duration = float(source["elapsed_s"])
if abs(duration - 120) > 0.5:
    raise ValueError("Expected the complete 120 s Titanic trace")
# CSV, plots and analyses use source seconds. The collector stores absolute
# integer-second buckets and monotonic sample times relative to test start.
zero = source["ts"] - duration
offset = zero - d["test_start_wall"]
x_recv = np.array(d["lat_ts_labels"]) + int(d["test_start_wall"]) - zero
counts = np.array(d["recv_per_second"])
total = d["counters"]["source_admitted"]
target = d["intents"]["spec"]["latency"]["p99_ms"]
budget = d["intents"]["spec"]["budget"]["max_instances"]
queue_cap = d["run_config"]["transport"]["mpmc_edge_capacity_events"]
history = d["intents"]["history"]
status = Counter(i["latency"]["status"] for i in history)
e2e = d["latency_ms"]["e2e"]
sample = np.array(e2e["samples"])
rows = d["events"]["rows"]
if any([h[0].split("#")[0] for h in row[2]] != stages for row in rows):
    raise ValueError("Need five ordered logical hops on every sampled trace")
received = np.array([row[0] for row in rows]) - offset
lat = np.array([row[1] for row in rows])
sent = received - lat / 1000
hops = np.array([[h[1:] for h in row[2]] for row in rows]) - zero
wait = 1000 * (hops[:, 1:, 0] - hops[:, :-1, 1])
svc = 1000 * (hops[:, :, 1] - hops[:, :, 0])
edges = [f"{a} → {b}" for a, b in itertools.pairwise(stages)]
slow = lat > target
first = sent < 3
shift = (sent >= 60) & (sent < 68)
hot = first | shift
bins = np.arange(120)
quant = np.array(
    [
        np.percentile(lat[(sent >= b) & (sent < b + 1)], [50, 95, 99])
        if np.any((sent >= b) & (sent < b + 1))
        else [np.nan] * 3
        for b in bins
    ]
)
export("throughput", ["bucket_start_s", "received"], zip(x_recv, counts))
export(
    "traces",
    ["sent_s", "received_s", "e2e_ms"]
    + [f"{s}_ms" for s in stages]
    + [f"gap_before_{s}_ms" for s in stages[1:]],
    np.column_stack([sent, received, lat, svc, wait]),
)
export(
    "latency",
    ["send_bucket_s", "n", "above_target", "p50_ms", "p95_ms", "p99_ms"],
    ([b, k.sum(), (slow & k).sum(), *q] for b, q in zip(bins, quant) for k in [(sent >= b) & (sent < b + 1)]),
)
export(
    "intent",
    ["source_s", "observed_p99_ms", "status"],
    ((i["t_s"] - offset, i["latency"]["observed"], i["latency"]["status"]) for i in history),
)

# Use worker lifetimes. The coordinator's scaling series omits remote stages.
workers = []
pressure = []
for h, records in log.items():
    by_id = {}
    for rec in records:
        msg, t = rec["msg"], rec["ts"] - zero
        stage = rec["component"].split("/")[-1]
        if msg == "worker booted":
            by_id[rec["rid"]] = (t, rec)
        elif msg == "worker drained":
            start, boot = by_id.pop(rec["rid"])
            workers.append(
                (h, stage, rec["rid"], start, t, int(rec["invocations"]), float(boot["cold_start_ms"]))
            )
        elif msg in ("scale up", "scale down") or msg.startswith(("scale up deferred", "SLO breach")):
            pressure.append((t, h, stage, msg, rec.get("qd"), rec.get("current"), rec.get("new")))
    if by_id:
        raise ValueError(f"{h} has unmatched replica lifetimes")
workers.sort(key=lambda w: w[3])
export("replicas", ["host", "stage", "id", "boot_s", "drain_s", "invocations", "cold_ms"], workers)
export("scaling", ["source_s", "host", "stage", "message", "queue", "current", "new"], sorted(pressure))
times = np.unique([t for w in workers for t in w[3:5]] + [0.0, 120.0])


def live(host=None, stage=None):
    return sum(
        (
            (times >= a) & (times < b)
            for h, s, _, a, b, *_ in workers
            if (host is None or host == h) and (stage is None or stage == s)
        ),
        np.zeros(len(times), dtype=int),
    )


by_host = np.array([live(host=h) for h in hosts])
by_stage = np.array([live(stage=s) for s in physical])
all_live = by_stage.sum(0)
export("occupancy", ["source_s", "all"] + hosts + physical, np.vstack([times, all_live, by_host, by_stage]).T)
work = np.array([[sum(w[5] for w in workers if w[:2] == (h, s)) for h in hosts] for s in physical])
logical_counts = [
    sum(row.sum() for stage, row in zip(physical, work) if s in stage.split("_")) for s in stages
]
if list(logical_counts) != [d["counters"]["per_stage_count"][s] for s in stages]:
    raise ValueError("Replica invocations disagree with logical hop counts")
export("invocations", ["physical_stage"] + hosts, ([s, *row] for s, row in zip(physical, work)))

# Use only final outcomes and committed placement changes. A generation
# rejection has no switch interval. Fused stages retain both logical hops.
agent_by_id = {
    i["submit_response"]["action_id"]: i
    for ticks in agents.values()
    for i in ticks
    if (i.get("submit_response") or {}).get("action_id")
}
ends = {int(i["action_id"]): i for i in master if i["msg"] == "morph end"}
actions = [a for a in d["actions"] if a["status"] in ("committed", "rejected", "failed")]
places = dict(zip(stages, ["host1", "host2", "host3", "host4", "host1"]))
placement = [(0.0, places.copy(), "")]
fused = ""
changes = []
for a in actions:
    idx = a["action_id"]
    agent = agent_by_id.get(idx, {})
    sec = a["t_s"] - offset
    ms = float(ends[idx]["switch_ms"]) if idx in ends else None
    begin = sec - ms / 1000 if ms is not None else None
    name = a["action"]
    if a["status"] == "committed":
        if name.startswith("move"):
            for s in name.split()[1].split("_"):
                places[s] = name.split()[-1]
        elif name.startswith("fuse"):
            fused = name[5:].replace(" -> ", "_")
        elif name.startswith("split"):
            fused = ""
        placement.append((sec, places.copy(), fused))
    k = (sent >= begin) & (sent < begin + 1) if begin is not None else None
    changes.append(
        (
            idx,
            name,
            a["status"],
            begin,
            sec,
            ms,
            a["resulting_generation"],
            agent.get("action", {}).get("reason", "") if ms is not None else a["reason"],
            int(k.sum()) if k is not None else None,
            np.percentile(lat[k], 99) if k is not None and k.any() else None,
        )
    )
export(
    "actions",
    [
        "id",
        "action",
        "status",
        "begin_s",
        "decision_end_s",
        "switch_ms",
        "generation",
        "reason",
        "next_1s_n",
        "next_1s_p99_ms",
    ],
    changes,
)
export("placement", ["start_s"] + stages + ["fused"], ([t, *p.values(), f] for t, p, f in placement))
ms = np.array([c[5] for c in changes if c[5] is not None])
wait_share = wait[slow].sum(0) / max(1e-12, lat[slow].sum()) * 100
summary = {
    "events": int(total),
    "logical_counts": dict(zip(stages, map(int, logical_counts))),
    "latency_status": dict(status),
    "over_target_fraction": float(np.mean(sample > target)),
    "trace_over": int(slow.sum()),
    "trace_over_in_two_windows": int((hot & slow).sum()),
    "gap_share_of_slow_latency_pct": dict(zip(edges, wait_share.tolist())),
    "switch_ms_total": float(ms.sum()),
    "workers": len(workers),
    "peak_workers": int(all_live.max()),
    "host_peaks": dict(zip(hosts, by_host.max(1).tolist())),
}
intervals = [(0, 3), (3, 60), (60, 68), (68, 120), (0, 60), (60, 120), (0, 120)]


def window(a, b):
    k = (sent >= a) & (sent < b)
    return [
        a,
        b,
        k.sum(),
        slow[k].sum(),
        *np.percentile(lat[k], [50, 95, 99]),
        *wait[k].mean(0),
        *svc[k].mean(0),
    ]


export(
    "windows",
    ["start_s", "end_s", "n", "above_target", "p50_ms", "p95_ms", "p99_ms"]
    + [f"mean_gap_before_{s}_ms" for s in stages[1:]]
    + [f"mean_{s}_ms" for s in stages],
    (window(a, b) for a, b in intervals),
)
(data / "checks.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))

# Visual conventions remain the same across all figures.
ink, muted, grid = "#132943", "#4b647b", "#dce6ec"
teal, blue, red, amber, purple = "#00796d", "#235eaf", "#c1392c", "#b86407", "#7650a1"
hc = [blue, teal, purple, amber]
sc = [blue, "#56a3cb", teal, amber, "#425375", purple, "#ae4976"]
mpl.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 10.5,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.spines.left": False,
        "axes.edgecolor": grid,
        "axes.labelcolor": muted,
        "text.color": ink,
        "xtick.color": muted,
        "ytick.color": muted,
        "xtick.major.size": 0,
        "ytick.major.size": 0,
        "axes.titleweight": "bold",
        "axes.titlelocation": "left",
        "axes.titlepad": 10,
        "axes.titlesize": 12,
        "axes.axisbelow": True,
        "legend.frameon": False,
        "legend.fontsize": 9.5,
        "pdf.fonttype": 42,
    }
)
pdf = PdfPages(out / "titanic.pdf", metadata={"Title": f"Epico | Titanic | {root.name}"})
pages = []


def page(title, subtitle):
    fig = plt.figure(figsize=(14, 9), facecolor="white")
    fig.text(
        0.055,
        0.949,
        "EPICO    /    TITANIC                                        FOUR-HOST BENCHMARK",
        weight="bold",
        size=10,
        color=teal,
    )
    fig.text(
        0.946,
        0.949,
        root.name + "     /     " + d["environment"]["git_tag"],
        ha="right",
        color=muted,
        size=10,
    )
    fig.text(0.054, 0.887, title, size=22, weight="bold")
    fig.text(0.055, 0.848, subtitle, size=11.5, color=muted)
    return fig


def save(name, note):
    fig = plt.gcf()
    fig.add_artist(plt.Line2D([0.055, 0.946], [0.063, 0.063], transform=fig.transFigure, color=grid, lw=1))
    fig.text(0.055, 0.028, note, color=muted, size=9.5)
    pages.append(f"{len(pages) + 1:02d}_{name}")
    fig.text(0.945, 0.028, f"{len(pages):02d}", ha="right", weight="bold", color=teal)
    fig.savefig(out / (pages[-1] + ".png"), dpi=170)
    pdf.savefig(fig, dpi=180)
    plt.close(fig)


def axis(box, title, time=False, ylabel=None):
    a = plt.axes(box)
    a.set_title(title)
    a.grid(axis="y", lw=0.7, color=grid)
    if ylabel:
        a.set_ylabel(ylabel, labelpad=7)
    if time:
        a.set_xticks(np.arange(0, 121, 10))
        a.set_xlim(-0.15, 120.9)
        a.axvline(60, color=muted, ls="--", lw=1, zorder=1)
    return a


def target_line(a):
    a.axhline(target, color=red, lw=1.25, ls=(0, (4, 3)), label=f"{target:g} ms target")


def label_time(a):
    a.set_xlabel("Seconds since source start", labelpad=6)


def logy(a, ticks):
    a.set_yscale("log")
    a.yaxis.set_major_locator(FixedLocator(ticks))
    a.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:g}"))
    a.minorticks_off()


def keys(colors, labels):
    return [Patch(facecolor=c, label=l) for c, l in zip(colors, labels)]


def kpis(items, y=0.765):
    f = plt.gcf()
    for j, (label, val, c) in enumerate(items):
        x = 0.056 + j * (0.91 / len(items))
        f.text(x, y + 0.019, label, color=muted, size=9.5, weight="bold")
        f.text(x, y - 0.025, val, color=c, size=17, weight="bold")


# 1 | Throughput, tail latency, and runtime decisions
fig = page(
    "Delivery and latency",
    f"{d['lifecycle']['outcome'].capitalize()} in {d['duration']:.1f} s   /   "
    f"{total:,} admitted   /   {d['counters']['sink_accepted']:,} accepted at sink   /   "
    f"{d['counters']['source_dropped']:,} dropped   /   {d['counters']['failed']:,} failed",
)
kpis(
    [
        ("SUSTAINED RATE", f"{d['throughput']['sustained_eps']:,.0f} events/s", ink),
        ("MEDIAN", f"{e2e['p50']:.2f} ms", teal),
        ("P99", f"{e2e['p99']:.1f} ms", red),
        ("P99 TARGET", f"{target:g} ms", ink),
        ("CHANGES", f"{len(ms)} committed", teal),
    ]
)
a = axis([0.093, 0.565, 0.845, 0.122], "Terminal throughput", True, "k events/s")
a.bar(x_recv, counts / 1000, width=1, align="edge", color=blue, alpha=0.83)
a.set_ylim(0, max(counts) * 0.00115)
a.text(34, 27.5, "24,000 events/s base rate", color=blue, weight="bold", ha="center")
a.text(88, 12.8, "6,480 events/s base rate", color=blue, weight="bold", ha="center")
a = axis([0.093, 0.354, 0.845, 0.149], "End-to-end latency by send time", True, "ms")
for j, color in [(2, amber), (1, blue), (0, teal)]:
    a.plot(bins + 0.5, quant[:, j], color=color, lw=1.8, label=["p50", "p95", "p99"][j])
target_line(a)
logy(a, [1, 5, 10, 50, 100, 500])
a.set_ylim(0.6, 700)
a.legend(loc="upper right", ncol=4, bbox_to_anchor=(1, 1.32))
a = axis([0.093, 0.145, 0.845, 0.14], "Runtime p99 over a rolling 10 seconds", True, "ms")
xx = np.array([i["t_s"] - offset for i in history])
yy = np.array([i["latency"]["observed"] for i in history], float)
a.step(xx, yy, where="post", color=ink, lw=1.3)
a.fill_between(xx, target, np.maximum(yy, target), step="post", color=red, alpha=0.22)
target_line(a)
a.set_ylim(0, 550)
a.text(
    0.99,
    1.09,
    f"{status['met']} met    /    {status['violated']} violated    /    {status['unavailable']} unavailable",
    transform=a.transAxes,
    ha="right",
    color=muted,
)
label_time(a)
save(
    "overview",
    f"Throughput uses wall-clock seconds with partial endpoints. Percentiles use {len(rows):,} sampled traces by send second. The dashed line at 60 s marks the phase change.",
)

# 2 | Attribute the excursions to gaps between logical hops.
frac = (hot & slow).sum() / max(1, slow.sum())
fig = page(
    f"Two short windows contain {frac:.1%} of sampled delays above {target:g} ms",
    "Dots show individual events by send time. A gap runs from one stage’s exit to the next stage’s entry and includes queueing and transport.",
)
for col, (lo, hi, focus, k, gap, caption) in enumerate(
    [(0, 3.5, "calibrate", first, 1, "Startup"), (59.5, 69, "seal", shift, 2, "Workload change")]
):
    x = 0.085 + 0.46 * col
    c = sc[stages.index(focus)]
    a = axis([x, 0.555, 0.389, 0.205], f"{caption}   /   {edges[gap]}", False, "ms")
    sub = (sent >= lo) & (sent < hi)
    a.scatter(sent[sub], lat[sub], s=13, color=ink, label="End to end", alpha=0.7, lw=0)
    a.scatter(sent[sub], wait[sub, gap], s=6, color=c, label="Gap", alpha=0.85, lw=0)
    target_line(a)
    a.set(xlim=(lo, hi), ylim=(0, 520))
    a.legend(loc="upper right", ncol=1)
    a = axis([x, 0.357, 0.389, 0.127], f"Live {focus} replicas", False, "workers")
    a.step(times, live(stage=focus), where="post", lw=2.1, color=c)
    a.set(xlim=(lo, hi), ylim=(0, 9), yticks=[0, 2, 4, 6, 8])
    a = axis([x, 0.161, 0.389, 0.124], f"{focus.capitalize()} input queue", False, "events")
    if focus in d["queue_depth"]:
        qt, qv = np.array(d["queue_depth"][focus]).T
        a.plot(qt - offset, qv, color=c, lw=1.5)
    for t, h, s, msg, qd, *_ in pressure:
        if s != focus or not lo <= t <= hi:
            continue
        if qd is not None:
            a.scatter(t, int(qd), color=c, s=32, lw=0.6, edgecolor="white", zorder=4)
        if "deferred" in msg:
            a.scatter(t, queue_cap * 1.12, marker="v", color=red, s=39, zorder=5)
    a.axhline(queue_cap, lw=1, color=muted, ls=":")
    a.set(xlim=(lo, hi), ylim=(0, queue_cap * 1.24), yticks=[0, 512, 1024])
    label_time(a)
    fig.text(
        x,
        0.802,
        f"{(slow & k).sum():,} of {k.sum():,} traces above target   /   p99 {np.percentile(lat[k], 99):.1f} ms",
        color=c,
        weight="bold",
    )
save(
    "pressure_windows",
    "Left queue dots are worker log observations only. The right curve is host1 telemetry. Red triangles mark logged scale-up deferrals at the eight-replica cap.",
)

# 3 | Distributions
fig = page(
    "Where events spent time",
    f"In traces above {target:g} ms, the gaps before calibrate and seal account for "
    f"{wait_share[1:3].sum():.1f}% of their combined latency.",
)
a = axis([0.092, 0.538, 0.381, 0.224], "Events slower than each latency", False, "percent")
for arr, c, name in [
    (sample, ink, "Full run"),
    (lat[sent < 60], teal, "Phase 1"),
    (lat[sent >= 60], amber, "Phase 2"),
]:
    a.plot(np.sort(arr), 100 * np.arange(len(arr), 0, -1) / len(arr), label=name, color=c, lw=1.8)
a.set_xscale("log")
logy(a, [0.01, 0.1, 1, 10, 100])
a.set(ylim=(0.005, 130), xlim=(0.35, 600), xlabel="End-to-end latency (ms)")
a.axvline(target, color=red, ls="--", lw=1.25)
a.legend(loc="lower left")
a = axis([0.565, 0.538, 0.368, 0.224], "End-to-end percentiles", False, "ms")
pct = ["p50", "p90", "p95", "p99", "p999", "max"]
vals = [e2e[p] for p in pct]
a.bar(
    ["p50", "p90", "p95", "p99", "p99.9", "max"],
    vals,
    color=[teal if v <= target else red for v in vals],
    width=0.6,
)
a.set_ylim(0, max(vals) * 1.21)
for j, v in enumerate(vals):
    a.text(j, v + 9, f"{v:.1f}", ha="center", size=10)
target_line(a)
for col, (title, arrays, labels) in enumerate(
    [
        ("Time inside each logical stage", [d["latency_ms"]["per_stage"][s] for s in stages], stages),
        (
            "Gaps between stages",
            [next(e for e in d["inter_stage"]["edges"] if e["from"] == s) for s in stages[:-1]],
            edges,
        ),
    ]
):
    a = axis([0.111 + 0.493 * col, 0.166, 0.343, 0.256], title)
    for j, v in enumerate(arrays):
        a.plot([v["p50"], v["p99"]], [j, j], color=grid, lw=4)
        for key, c in [("p50", teal), ("p99", amber)]:
            a.scatter(v[key], j, s=42, color=c, label=key if j == 0 else None, zorder=3)
        a.annotate(f"{v['p99']:.3g}", (v["p99"], j), xytext=(8, -3), textcoords="offset points", size=9.5)
    a.set_xscale("log")
    a.set(
        xlim=(0.0005, 10) if not col else (0.0003, 3000),
        yticks=range(len(labels)),
        yticklabels=labels,
        ylim=(len(labels) - 0.5, -0.5),
        xlabel="ms    /    logarithmic scale",
    )
    a.legend(loc="upper right", ncol=2, bbox_to_anchor=(1, 1.18))
save(
    "latency",
    f"Run percentiles use {len(sample):,} samples. Phase curves and gaps use {len(rows):,} traces. Stage distributions use up to 4,096 samples each. Percentiles do not add.",
)

# 4 | Routing history and migration overhead
fig = page(
    "Placement and fusion over time",
    "Host colors show the committed owner of each logical stage. A dark band marks stages that share a fused worker.",
)
a = axis([0.121, 0.585, 0.811, 0.192], "Stage placement", True)
a.grid(False)
a.legend(handles=keys(hc, hosts), loc="upper right", ncol=4, bbox_to_anchor=(1, 1.27))
switches = []
for (t, p, f), end in zip(placement, [z[0] for z in placement[1:]] + [120]):
    for j, s in enumerate(stages):
        a.barh(j, end - t, left=t, height=0.86, color=hc[hosts.index(p[s])], edgecolor="none")
    if f:
        a.barh(stages.index(f.split("_")[0]) + 0.5, end - t, left=t, height=0.17, color=ink)
    switches.append(sum(p[u] != p[v] for u, v in itertools.pairwise(stages)))
a.set(yticks=range(5), yticklabels=stages, ylim=(4.5, -0.5))
a = axis([0.121, 0.405, 0.811, 0.10], "Cross-host links between the five logical stages", True)
a.step([p[0] for p in placement] + [120], switches + [switches[-1]], where="post", color=blue, lw=2.2)
a.set(yticks=[0, 1, 2, 3, 4], ylim=(-0.2, 4.35))
label_time(a)
a = axis([0.121, 0.134, 0.811, 0.155], "Control-plane switch duration by action ID", False, "ms")
verbs = {"move": blue, "fuse": teal, "split": purple}
for j, (idx, name, result, _, _, dur, *_) in enumerate(changes):
    if dur is None:
        a.text(j, 12, result, ha="center", color=red, size=9)
    else:
        a.bar(j, dur, width=0.62, color=verbs.get(name.split()[0], muted))
        a.text(j, dur + 6, f"{dur:.0f}", ha="center", size=9.5)
a.set(xticks=range(len(changes)), xticklabels=[f"#{c[0]}" for c in changes], ylim=(0, max(ms) * 1.23))
a.legend(handles=keys(verbs.values(), verbs.keys()), loc="upper right", ncol=3, bbox_to_anchor=(1, 1.28))
save(
    "placement",
    f"Links exclude the source and collector. Switches total {ms.sum() / 1000:.3f} s and can overlap processing. The duration is not a measure of delivery downtime.",
)

# 5 | Capacity use
active = np.flatnonzero(by_stage.max(1))
mean_live = np.average(all_live[:-1], weights=np.diff(np.clip(times, 0, 120)))
fig = page(
    "Replica occupancy across all four hosts",
    f"{mean_live:.1f} live replicas on average   /   {all_live.max()} at peak, including moves   /   {budget} cluster slots   /   8 slots per host",
)
fig.legend(
    handles=keys([sc[i] for i in active], [physical[i] for i in active]),
    loc="center",
    bbox_to_anchor=(0.51, 0.80),
    ncol=len(active),
)
a = axis([0.088, 0.578, 0.848, 0.17], "Live replicas by physical stage", True, "workers")
a.stackplot(times, by_stage[active], step="post", colors=[sc[i] for i in active], alpha=0.94)
a.axhline(budget, color=red, ls="--", lw=1)
a.set(ylim=(0, budget * 1.07), yticks=np.arange(0, budget + 1, 8))
for i, h in enumerate(hosts):
    a = axis([0.088, 0.142 + (3 - i) * 0.101, 0.848, 0.081], "", True, h)
    a.stackplot(
        times, [live(host=h, stage=physical[j]) for j in active], step="post", colors=[sc[j] for j in active]
    )
    a.set(ylim=(0, 8.5), yticks=[0, 4, 8])
    a.set_ylabel(h, rotation=0, ha="right", va="center", labelpad=9, weight="bold")
    if i != 3:
        a.tick_params(labelbottom=False)
    else:
        label_time(a)
save(
    "replicas",
    "Occupancy runs from each worker’s boot to drain log entry, including overlap during moves. Vertical spikes can be much shorter than a second.",
)

# 6 | Control plane
fig = page(
    "Agent decisions and coordination",
    f"{len(agents['physical'])} physical ticks   /   {len(agents['logical'])} logical ticks   /   {len(hints)} hints   /   {len(actions)} submitted actions",
)
colors = {"met": teal, "violated": red, "unavailable": muted}
a = axis([0.174, 0.659, 0.756, 0.117], "Latency attainment seen by each agent", True)
for j, (role, ticks) in enumerate(agents.items()):
    for i in ticks:
        a.scatter(i["t_s"] - offset, j, c=colors.get(i["attainment"], muted), marker="s", s=27, lw=0)
        if i["submit_response"]:
            a.text(
                i["t_s"] - offset,
                j - 0.24,
                str(i["submit_response"].get("action_id", "×")),
                ha="center",
                size=8,
                weight="bold",
            )
a.set(yticks=[0, 1], yticklabels=list(agents), ylim=(1.45, -0.66))
a.legend(handles=keys(colors.values(), colors), ncol=3, loc="upper right", bbox_to_anchor=(1, 1.4))
kinds = Counter(i["kind"] for i in hints).most_common()
a = axis([0.174, 0.387, 0.756, 0.191], "Hints sent to the other agent", True)
for j, (kind, n) in enumerate(kinds):
    for i in hints:
        if i["kind"] == kind:
            a.scatter(i["created_at_s"] - zero, j, c=purple if i["from"] == "logical" else blue, s=26, lw=0)
a.set(yticks=range(len(kinds)), yticklabels=[f"{k}  ({n})" for k, n in kinds], ylim=(len(kinds) - 0.4, -0.6))
a.legend(handles=keys([purple, blue], agents), ncol=2, loc="upper right", bbox_to_anchor=(1, 1.24))
a = axis([0.174, 0.15, 0.756, 0.154], "Time spent choosing an action", True, "ms")
for (role, ticks), c in zip(agents.items(), [purple, blue]):
    a.plot(
        [i["t_s"] - offset for i in ticks],
        [i["decision_ms"] for i in ticks],
        color=c,
        marker="o",
        ms=3,
        lw=0.95,
        label=role,
    )
a.set_ylim(bottom=0)
label_time(a)
save(
    "agents",
    "Numbers identify submissions in the action log. Decision time excludes time waiting for the runtime to perform the requested change.",
)

# 7 | Actions
fig = page(
    "Action log",
    f"{len(ms)} commits   /   {len(actions) - len(ms)} other outcomes   /   median switch {np.median(ms):.1f} ms   /   longest switch {max(ms):.1f} ms",
)


def table(box, headers, body, widths, fontsize=10):
    a = plt.axes(box)
    a.axis("off")
    tab = a.table(
        cellText=body, colLabels=headers, colWidths=widths, cellLoc="left", colLoc="left", bbox=[0, 0, 1, 1]
    )
    tab.auto_set_font_size(False)
    tab.set_fontsize(fontsize)
    for (i, j), cell in tab.get_celld().items():
        cell.set_edgecolor("white")
        cell.PAD = 0.05
        cell.set_facecolor(ink if i == 0 else ("#eef4f7" if i % 2 else "#f8fafc"))
        cell.set_text_props(color="white" if i == 0 else ink, weight="bold" if i == 0 else "normal")
    return tab


body = []
for idx, name, result, begin, end, dur, g, reason, n, p99 in changes:
    body.append(
        [
            str(idx),
            f"{end:.2f}",
            name.replace("->", "→"),
            str(g),
            f"{dur:.1f}" if dur is not None else result,
            f"{p99:.1f}" if p99 is not None else "—",
            reason,
        ]
    )
tab = table(
    [0.054, 0.191, 0.892, 0.595],
    [
        "ID",
        "End (s)",
        "Requested change",
        "Gen.",
        "Switch (ms)",
        "p99 (ms)",
        "Agent rationale or rejection reason",
    ],
    body,
    [0.04, 0.063, 0.234, 0.049, 0.097, 0.083, 0.434],
    9.5,
)
for j, c in enumerate(changes, 1):
    if c[2] != "committed":
        for col in [4, 6]:
            tab[j, col].set_text_props(color=red)
    if c[-1] is not None and c[-1] > target:
        tab[j, 5].set_text_props(color=red, weight="bold")
fig.text(
    0.055,
    0.134,
    "The p99 column uses traces sent in the first second from the start of each switch. High values can reflect an existing backlog.",
    color=ink,
)
save(
    "actions",
    "End times use the source clock. Gen. is the resulting topology generation. Scores and predicted gains in the rationale are agent estimates.",
)

# 8 | Worker placement and lifetime
fig = page(
    "Worker activity and startup costs",
    "Each invocation of a fused worker processes two logical stages. A new worker ID is counted whenever an operator restarts.",
)
cold = np.array([w[-1] for w in workers])
kpis(
    [
        ("STARTS", f"{len(cold)}", ink),
        ("MEDIAN", f"{np.median(cold):.3f} ms", teal),
        ("P95", f"{np.percentile(cold, 95):.3f} ms", blue),
        ("SLOWEST", f"{max(cold):.3f} ms", amber),
    ]
)
table(
    [0.055, 0.415, 0.89, 0.28],
    ["Physical stage", *hosts, "Total"],
    [[physical[i]] + [f"{v:,}" if v else "—" for v in work[i]] + [f"{work[i].sum():,}"] for i in active],
    [0.21, 0.15, 0.15, 0.15, 0.15, 0.19],
)
a = axis([0.087, 0.147, 0.405, 0.183], "Cold starts by boot time", False, "ms")
for h, c in zip(hosts, hc):
    sub = [w for w in workers if w[0] == h]
    a.scatter([w[3] for w in sub], [w[-1] for w in sub], c=c, s=23, alpha=0.72, lw=0)
logy(a, [0.25, 0.5, 1, 2, 5, 10, 20])
a.set(xlim=(-3, 121), ylim=(0.15, max(cold) * 1.3))
label_time(a)
a = axis([0.576, 0.147, 0.354, 0.183], "Replica lifetimes", False, "seconds")
for j, (h, c) in enumerate(zip(hosts, hc)):
    vals = np.sort([w[4] - w[3] for w in workers if w[0] == h])
    a.scatter(j + np.linspace(-0.19, 0.19, len(vals)), vals, color=c, s=17, lw=0)
    a.plot([j - 0.3, j + 0.3], [np.median(vals)] * 2, color=ink, lw=2)
a.set(xticks=range(4), xticklabels=hosts, ylim=(0, None))
save(
    "workers",
    "Every worker ID has a matching drain record. The four colors identify the same hosts in both plots. Horizontal bars indicate median lifetime.",
)

# 9 | Coordinator telemetry is not cluster-wide
fig = page(
    "Coordinator resources and queue depth",
    "Host1 is the only process with continuous resource samples in the pulled logs. Blank queue intervals indicate missing local observations.",
)
for j, (field, title, unit, color) in enumerate(
    [
        ("cpu_pct_samples", "CPU use relative to eight assigned cores", "%", blue),
        ("rss_mb_samples", "Resident memory", "MiB", teal),
    ]
):
    a = axis([0.093, 0.622 - j * 0.222, 0.844, 0.146], title, True, unit)
    tt, v = np.array(d["resources"][field]).T
    a.plot(tt - offset, v, color=color, lw=1.6)
    a.fill_between(tt - offset, 0, v, color=color, alpha=0.11)
    a.set_ylim(0, max(v) * 1.14)
    a.text(
        0.99,
        1.09,
        f"mean {v.mean():.1f}    /    peak {v.max():.1f}",
        transform=a.transAxes,
        ha="right",
        color=muted,
    )
a = axis([0.093, 0.155, 0.844, 0.163], "Input queues sampled on host1", True, "events")
for s, points in d["queue_depth"].items():
    qt, qv = np.array(points).T
    a.scatter(qt - offset, qv, c=sc[stages.index(s)], s=6, lw=0, label=f"{s}   max {int(max(qv)):,}")
a.set_yscale("symlog", linthresh=1)
a.set(ylim=(-0.15, 1900), yticks=[0, 1, 10, 100, 1024], yticklabels=["0", "1", "10", "100", "1,024"])
a.legend(loc="upper right", bbox_to_anchor=(1, 1.29), ncol=3, markerscale=2.2)
label_time(a)
save(
    "resources",
    "The queue scale is logarithmic above one event. The remote processes have worker logs but no continuous CPU, memory or queue series in this capture.",
)

# 10 | Transport counters from the coordinator and end-to-end logical gaps
fig = page(
    "Local transfer counters and pipeline gaps",
    "The coordinator records only its own producer boundaries. Sampled event timestamps cover the entire path, including remote workers.",
)
tr = d["physical_transfers"]["edges"]
rows_t = [
    [
        str(i["generation"]),
        i["from"] + " → " + i["to"],
        i["transport"].upper(),
        f"{i['events']:,}",
        f"{i['encoded_bytes'] / 1e6:,.2f}",
        f"{i['encoded_bytes'] / max(1, i['events']):.0f}",
    ]
    for i in tr
]
table(
    [0.055, 0.496, 0.89, 0.289],
    ["Producer gen.", "Boundary", "Transport", "Events", "Encoded MB", "Bytes / event"],
    rows_t,
    [0.15, 0.23, 0.15, 0.16, 0.15, 0.16],
    10,
)
a = axis([0.096, 0.154, 0.836, 0.259], "Mean gap by send second", True, "ms")
for j, c in enumerate([blue, teal, amber, purple]):
    values = [np.mean(wait[(sent >= b) & (sent < b + 1), j]) for b in bins]
    a.plot(bins + 0.5, values, lw=1.5, color=c, label=edges[j])
logy(a, [0.001, 0.01, 0.1, 1, 10, 100])
a.set_ylim(0.0003, 900)
a.legend(loc="upper right", ncol=4, bbox_to_anchor=(1, 1.19), fontsize=8.5)
label_time(a)
save(
    "transport",
    "A producer’s generation can span multiple topology changes. Gaps include waiting and transport. Encoded byte counts exclude protocol overhead.",
)

# 11 | Repeated scale-downs in the second phase
downs = sorted(
    t
    for t, _, s, msg, _, cur, _ in pressure
    if s == "calibrate" and msg == "scale down" and int(cur) == 2 and 68 <= t < 120
)
after_down = np.zeros_like(slow)
for t in downs:
    after_down |= (sent >= t) & (sent < t + 0.5)
late = slow & (sent >= 68)
fig = page(
    "Late latency spikes and replica changes",
    f"Of {late.sum()} sampled events above {target:g} ms after 68 s, {(late & after_down).sum()} were sent within half a second of a cut from two calibrate replicas to one.",
)
for j, title in enumerate(
    ["End-to-end latency", "Replica counts by physical stage", "Gaps into calibrate and seal"]
):
    a = axis(
        [0.092, [0.62, 0.419, 0.159][j], 0.843, [0.151, 0.123, 0.175][j]],
        title,
        False,
        ["ms", "workers", "ms"][j],
    )
    for t in downs:
        a.axvspan(t, t + 0.5, color=purple, alpha=0.12, lw=0)
        a.axvline(t, color=purple, alpha=0.65, lw=0.8, ls="--")
    a.set(xlim=(68, 120), xticks=np.arange(68, 121, 4))
    if j == 0:
        a.scatter(sent, lat, c=np.where(slow, red, blue), s=6, lw=0, alpha=0.75, rasterized=True)
        a.set_ylim(0, max(target * 1.35, 1.1 * max(lat[sent >= 68])))
        target_line(a)
    elif j == 1:
        for i in [2, 3]:
            a.step(times, by_stage[i], where="post", color=sc[i], label=stages[i], lw=1.8)
        a.step(times, by_stage[5], where="post", lw=1.6, color=purple, label="parse_calibrate")
        a.set(ylim=(-0.2, 8.5), yticks=[0, 2, 4, 6, 8])
        a.legend(ncol=3, loc="upper right", bbox_to_anchor=(1, 1.39))
    else:
        for i in [1, 2]:
            a.scatter(
                sent, wait[:, i], color=sc[i + 1], s=7, lw=0, alpha=0.7, label=edges[i], rasterized=True
            )
        a.set(ylim=(0, 1.12 * max(1, wait[sent >= 68].max())))
        a.legend(ncol=2, loc="upper right", bbox_to_anchor=(1, 1.29), markerscale=2.3)
        label_time(a)
save(
    "scale_downs",
    "Shading marks the 0.5 s after each 2-to-1 cut. Worker counts include boot and drain overlap. The timing shows association and cannot prove causality.",
)
pdf.close()
