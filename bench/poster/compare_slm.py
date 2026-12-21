"""Compare complete replay directories against recorded actions, never forced commands."""
import argparse
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import statistics

from replay_slm import PILOTS, snapshots
from local_slm import TWO_STEP, prepare


def label(command):
    return ' '.join(command) if command else 'hold'


def write_table(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def latency(values):
    xs = sorted(values)
    return (round(statistics.median(xs), 2), round(xs[math.ceil(.95 * len(xs))-1], 2))


def compare(folder, samples, history=None):
    if folder.name.startswith('commands-'):
        raise ValueError('Forced-command timings are not policy decisions')
    model = (folder/'server.log').read_text().splitlines()[0].split(' -m ')[1].split(' --host ')[0]
    votes = defaultdict(Counter)
    times = defaultdict(list)
    out_toks = defaultdict(list)
    think_toks = defaultdict(list)
    truncs = Counter()
    runs = defaultdict(set)
    variant = None
    canonical = None
    think_budget = None
    for line in (folder/'decisions.jsonl').read_text().splitlines():
        row = json.loads(line)
        if row.get('forced'):
            raise ValueError('Cannot score a forced response')
        # Older replays predate the prompt selector and always used SYSTEM.
        prompt = row.get('prompt', 'baseline')
        row_canon = bool(row.get('canonical', False))
        row_think = int(row.get('think_budget', 0))
        row_topo = row.get('topo_order') or 'dfs'
        if variant is not None and (prompt != variant or row_canon != canonical or row_think != think_budget):
            raise ValueError(f'Mixed configurations in {folder}')
        variant, canonical, think_budget = prompt, row_canon, row_think
        key = row['workload'], row['t_s']
        view, expected = samples[key]
        actions = prepare(view, variant, canonical=row_canon, topo_mode=row_topo, think=row_think > 0)[1]
        command = actions[row['answer']]
        if variant == 'raw-history' and (history is None or 'previous' not in row
                                         or row['previous'] != history[key]):
            raise ValueError(f'Previous tick mismatch at {key}')
        if variant == 'raw-diagnosis':
            names = {'NONE', *(s['name'] for s in view['stages'])}
            displayed = row.get('displayed_diagnosis', row['diagnosis'])
            if (row['diagnosis'] not in names or [c['answer'] for c in row['calls']]
                    != [displayed, row['answer']]):
                raise ValueError(f'Inconsistent diagnosis at {key}')
        if variant in TWO_STEP:
            gate = ('YES' if command else 'NO') if len(actions) > 1 else 'blocked'
            answers = [] if gate == 'blocked' else [gate]
            if command:
                answers.append(row['answer'])
            if (row['gate'] != gate or row['change_options'] != len(actions) - 1
                    or [call['answer'] for call in row['calls']] != answers):
                raise ValueError(f'Inconsistent two-step decision at {key}')
        args = [*command, '--expect-gen', str(view['generation'])] if command else []
        if (row['generation'] != view['generation'] or row['command'] != args
                or row['recorded_action'] != (expected[0] if expected else 'hold')):
            raise ValueError(f'Snapshot mismatch at {key}')
        cache, rep = row['cache'], row['rep']
        if key in runs[cache, rep]:
            raise ValueError(f'Duplicate snapshot at {key}')
        runs[cache, rep].add(key)
        votes[cache, key][command] += 1
        times[cache].append(row['decision_ms'])
        out_toks[cache].append(row.get('output_tokens', 0))
        think_toks[cache].append(row.get('think_tokens', 0))
        truncs[cache] += int(row.get('think_truncated', 0)) > 0
    present_caches = [c for c in (True, False) if c in times]
    if (not present_caches or any(keys != samples.keys() for keys in runs.values())
            or (len(present_caches) == 2 and {rep for cache, rep in runs if cache} != {rep for cache, rep in runs if not cache})):
        raise ValueError(f'Incomplete replay in {folder}')
    summary, details = [], []
    for cache in present_caches:
        matches = Counter()
        detected = false_alarms = 0
        changes = 0
        for key, (_, expected) in samples.items():
            counts = votes[cache, key]
            # Count each distinct view once. Require a strict majority for a match.
            count = sum(counts.values())
            # A change can be detected even when the target is wrong.
            acted = count - counts[()] > count/2
            detected += bool(expected) and acted
            false_alarms += not expected and acted
            matched = counts[expected] > count/2
            matches[expected[0] if expected else 'hold'] += matched
            changes += len(counts) > 1
            details.append(dict(model=Path(model).name, prompt=variant, canonical=canonical,
                                think_budget=think_budget, cache=cache, workload=key[0], t_s=key[1],
                                recorded=label(expected), acted=acted, match=matched,
                                answers=json.dumps({label(cmd): n for cmd, n in counts.items()})))
        median, p95 = latency(times[cache])
        out_med, _ = latency(out_toks[cache])
        think_med, _ = latency(think_toks[cache])
        summary.append(dict(model=Path(model).name, prompt=variant, canonical=canonical,
                            think_budget=think_budget, cache=cache, views=len(samples),
                            calls=len(times[cache]), detected_changes=detected,
                            false_alarms=false_alarms, fuse_matches=matches['fuse'],
                            split_matches=matches['split'], hold_matches=matches['hold'],
                            all_matches=sum(matches.values()), varying_views=changes,
                            output_tokens_median=out_med, think_tokens_median=think_med,
                            think_truncated_calls=truncs[cache],
                            decision_median_ms=median, decision_p95_ms=p95,
                            run=folder.name))
    return summary, details


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('folders', nargs='+', type=Path)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    samples, history = {}, {}
    for name, run in PILOTS.items():
        for view, command, previous in snapshots(run, with_history=True):
            key = name, view['t_s']
            samples[key] = view, command
            history[key] = previous
    summary, details = [], []
    for folder in args.folders:
        rows, choices = compare(folder, samples, history)
        summary.extend(rows)
        details.extend(choices)
    args.out.mkdir(parents=True, exist_ok=True)
    write_table(args.out/'comparison.csv', summary)
    write_table(args.out/'by_view.csv', details)
    print((args.out/'comparison.csv').read_text())


if __name__ == '__main__':
    main()
