"""Replay each recorded fusion decision with both candidate orders, offline."""
import argparse
import csv
from pathlib import Path

from replay_slm import PILOTS, snapshots
from local_slm import PROMPTS, SERVER, TOPO_ORDERS, decide, prepare, serve


def fusion_views():
    for workload, folder in PILOTS.items():
        for view, recorded, previous in snapshots(folder, with_history=True):
            if recorded and recorded[0] == 'fuse':
                reversed_view = dict(view, fusible=list(reversed(view['fusible'])))
                yield workload, (view, reversed_view), recorded, previous


def probe(client, views, variant, reverse_first, previous=None, *,
          canonical=False, topo_mode='dfs', think_tokens=0):
    choices = [prepare(view, variant, previous, canonical=canonical,
                       topo_mode=topo_mode, think=think_tokens > 0)[1] for view in views]
    if (set(choices[0].values()) != set(choices[1].values())
            or sum(cmd[:1] == ('fuse',) for cmd in choices[0].values()) < 2):
        raise ValueError('Expected the same two or more fusion options in both orders')
    results = {}
    for i in ((1, 0) if reverse_first else (0, 1)):
        answer = decide(client, views[i], cache=False, variant=variant, previous=previous,
                        canonical=canonical, topo_mode=topo_mode, think_tokens=think_tokens)['answer']
        results[i] = answer, ' '.join(choices[i][answer]) or 'hold'
    return results[0], results[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model', type=Path, required=True)
    parser.add_argument('--server', type=Path, default=SERVER)
    parser.add_argument('--prompts', nargs='+', choices=PROMPTS, default=list(PROMPTS))
    parser.add_argument('--canonical', action='store_true')
    parser.add_argument('--topo-order', choices=TOPO_ORDERS, default='dfs')
    parser.add_argument('--think-tokens', type=int, default=0)
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    pairs = list(fusion_views())
    if not pairs:
        parser.error('No recorded fusion decisions')
    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out/'order.csv').open('x', newline='') as f, serve(args, args.out/'order-server.log') as client:
        writer = csv.writer(f)
        writer.writerow(['prompt', 'canonical', 'think_budget', 'workload', 't_s', 'reference',
                         'original_answer', 'original_target',
                         'reordered_answer', 'reordered_target', 'same_target'])
        for variant in args.prompts:
            stable = correct = 0
            for i, (workload, views, recorded, previous) in enumerate(pairs):
                original, swapped = probe(client, views, variant, i % 2, previous,
                                          canonical=args.canonical, topo_mode=args.topo_order,
                                          think_tokens=args.think_tokens)
                same = original[1] == swapped[1]
                reference = ' '.join(recorded)
                stable += same
                correct += same and original[1] == reference
                writer.writerow([variant, args.canonical, args.think_tokens, workload, views[0]['t_s'],
                                 reference, *original, *swapped, same])
            f.flush()
            print(variant, 'canonical=' + str(args.canonical), 'think=' + str(args.think_tokens),
                  'views', len(pairs), 'unchanged', stable, 'matched both orders', correct, flush=True)


if __name__ == '__main__':
    main()
