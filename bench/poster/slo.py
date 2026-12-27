"""Score fuse-split runs against an end-to-end latency SLO.

For every validated run under one or more campaign roots (the layout written by
run.py), this reports:

  attain_pct          share of W-second windows whose p99 <= SLO
  attain_p1/p2_pct    the same, split at the workload change
  recovery_s          seconds after the change until every later window meets the SLO
  violation_s         total seconds in violating windows
  goodput_eps         admitted events/s that finished within the SLO
  peak_eps            highest W-second delivered rate

Windows group sampled events by scheduled arrival (receipt minus latency), as
report.py does, so a backlog is charged to the window that created it.
With --frontier, runs from several `--rate` campaigns are combined into the
highest rate at which each policy keeps each phase within the SLO.

  python3 bench/poster/slo.py logs/slo --slo-ms 500
  python3 bench/poster/slo.py logs/sweep_* --slo-ms 500 --frontier
"""
import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path

from report import measure

MIN_SAMPLES = 20


def p99(values):
    xs = sorted(values)
    return xs[math.ceil(.99 * len(xs)) - 1]


def score(rd, workload, policy, slo_ms, window_s, warmup_s=0):
    result = measure(rd, workload, policy)
    s = json.loads((rd/'master_summary.json').read_text())
    storm = result.get('storm_s')
    start = storm - 60 if storm is not None else 0.0
    rows = [(recv - ms / 1000 - start, ms) for recv, ms, *_ in s['events']['rows']]
    buckets = defaultdict(list)
    for t, ms in rows:
        if warmup_s <= t < 120:
            buckets[int(t // window_s)].append(ms)
    windows = [(i * window_s, p99(v)) for i, v in sorted(buckets.items()) if len(v) >= MIN_SAMPLES]

    def attain(sel):
        return round(100 * sum(p <= slo_ms for _, p in sel) / len(sel), 1) if sel else None

    after = [w for w in windows if w[0] >= 60]
    recovery = None
    for i, (t, _) in enumerate(after):
        if all(p <= slo_ms for _, p in after[i:]):
            recovery = round(t + window_s - 60, 1)
            break
    within = sum(ms <= slo_ms for _, ms in rows) / len(rows) if rows else 0
    rate = s['recv_per_second']
    peak = max((sum(rate[i:i + window_s]) / window_s for i in range(max(1, len(rate) - window_s + 1))), default=0)
    return dict(
        errors=';'.join(e for e in result['errors'] if e != 'missing CPU samples'),
        duration_s=result['duration_s'], actions=json.dumps(result['actions']),
        windows=len(windows), attain_pct=attain(windows),
        attain_p1_pct=attain([w for w in windows if w[0] < 60]), attain_p2_pct=attain(after),
        recovery_s=recovery, violation_s=window_s * sum(p > slo_ms for _, p in windows),
        worst_window_p99_ms=round(max((p for _, p in windows), default=0), 1),
        phase1_p99_ms=result.get('phase1_p99_ms'), phase2_p99_ms=result.get('phase2_p99_ms'),
        goodput_eps=round(result['admitted'] * within / 120), peak_eps=round(peak),
        p99_series=json.dumps([[t, round(p, 1)] for t, p in windows]),
    )


def collect(roots, slo_ms, window_s, warmup_s=0):
    out = []
    for root in roots:
        for path in sorted(root.glob('*/*/*/*/run_*/master_summary.json')):
            meta = json.loads((path.parent.parent/'meta.json').read_text())
            done = path.parents[2]/'done.json'
            if meta['workload'] not in ('fs', 'fst', 'fsb', 'reverse') or not done.exists():
                continue
            if json.loads(done.read_text())['run'] != str(path.parent.relative_to(done.parent)):
                continue
            row = dict(root=str(root), workload=meta['workload'], policy=meta['policy'],
                       rep=meta['rep'], rate=meta.get('rate', 24000))
            row.update(score(path.parent, meta['workload'], meta['policy'], slo_ms, window_s, warmup_s))
            out.append(row)
    return out


def frontier(rows, need):
    best = defaultdict(lambda: {'p1': None, 'p2': None})
    for r in rows:
        if r['errors']:
            continue
        for phase in ('p1', 'p2'):
            a = r[f'attain_{phase}_pct']
            if a is not None and a >= need:
                cur = best[r['workload'], r['policy']][phase]
                best[r['workload'], r['policy']][phase] = max(cur or 0, r['rate'])
    return best


def plot(rows, dest, slo_ms):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    groups = defaultdict(list)
    for r in rows:
        groups[r['root'], r['workload'], r['rep'], r['rate']].append(r)
    for (root, workload, rep, rate), runs in groups.items():
        fig, ax = plt.subplots(figsize=(10, 4.8))
        for r in sorted(runs, key=lambda r: r['policy']):
            xs, ys = zip(*json.loads(r['p99_series'])) if json.loads(r['p99_series']) else ([], [])
            ax.plot(xs, [y / 1000 for y in ys], marker='o', ms=3, label=f"{r['policy']} ({r['attain_pct']}%)")
        ax.axhline(slo_ms / 1000, color='#bb4b11', ls='--', label=f'SLO {slo_ms:g} ms')
        ax.axvline(60, color='#888', ls=':')
        ax.set_yscale('log')
        ax.set_xlabel('Scheduled time (s)')
        ax.set_ylabel('Window p99 (s)')
        ax.set_title(f'{workload} rate={rate} rep={rep}: p99 per window vs SLO', loc='left')
        ax.legend(fontsize=8, frameon=False)
        fig.tight_layout()
        name = dest/f'slo-{workload}-{rate}-rep{rep}.png'
        fig.savefig(name, dpi=150)
        plt.close(fig)
        print('wrote', name)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('roots', nargs='+', type=Path)
    parser.add_argument('--slo-ms', type=float, required=True)
    parser.add_argument('--window-s', type=int, default=5)
    parser.add_argument('--frontier', action='store_true')
    parser.add_argument('--warmup-s', type=float, default=0,
                        help='ignore events scheduled in the first N seconds (start-up ramp)')
    parser.add_argument('--need', type=float, default=95.0, help='attainment %% that counts as sustained')
    parser.add_argument('--plot', action='store_true')
    args = parser.parse_args()
    rows = collect(args.roots, args.slo_ms, args.window_s, args.warmup_s)
    if not rows:
        raise SystemExit('no validated fuse-split runs found')
    dest = args.roots[0]
    with (dest/'slo.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    cols = ['workload', 'rate', 'policy', 'rep', 'attain_pct', 'attain_p1_pct', 'attain_p2_pct',
            'recovery_s', 'violation_s', 'goodput_eps', 'peak_eps', 'phase2_p99_ms', 'errors']
    print(' '.join(f'{c:>13s}' for c in cols))
    for r in sorted(rows, key=lambda r: (r['workload'], r['rate'], -(r['attain_pct'] or 0))):
        print(' '.join(f'{str(r[c]):>13s}' for c in cols))
    if args.frontier:
        print(f'\nHighest rate with >= {args.need:g}% of windows within {args.slo_ms:g} ms')
        for (workload, policy), b in sorted(frontier(rows, args.need).items()):
            print(f'  {workload:8s} {policy:10s} phase1={b["p1"]}  phase2={b["p2"]}')
    if args.plot:
        plot(rows, dest, args.slo_ms)
    print('wrote', dest/'slo.csv')


if __name__ == '__main__':
    main()
