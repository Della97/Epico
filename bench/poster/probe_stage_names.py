"""Offline name and row-order probe for P4 on the reverse chain's live fusion ticks."""
import argparse
import csv
import json
from pathlib import Path

# Importing replay_slm also puts the live agent directory on the import path.
from replay_slm import prepare, serve
from local_slm import SERVER, action_question, complete, user_turn


CHAIN = ('ingest', 'maple', 'ash', 'elm', 'sink')
IDENTITY = {name: name for name in CHAIN}
LETTERS = dict(zip(CHAIN, 'ABCDE'))


def snapshots(run):
    views = {}
    for line in (run/'control.jsonl').read_text().splitlines():
        view = json.loads(line)['response']
        if 'fusible' in view:
            views[view['t_s'], view['generation']] = view
    for line in (run/'slm_decisions.jsonl').read_text().splitlines():
        tick = json.loads(line)
        if tick['answer'].startswith('FUSE '):
            view = views[tick['t_s'], tick['generation']]
            if ({s['name'] for s in view['stages']} != set(CHAIN)
                    or any(s['fused_from'] for s in view['stages'])
                    or [(e['from'], e['to']) for e in view['edges']] != list(zip(CHAIN, CHAIN[1:]))
                    or [p['state'] for p in view['fusible']] != ['unfused', 'unfused']):
                raise ValueError('Expected a standalone reverse chain with two fusion candidates')
            yield view


def conditions():
    # Powers of a five-cycle put each stage in each slot once, starting with the original.
    for scheme, mapping in [('original', IDENTITY), ('letters', LETTERS)]:
        order = list(range(5))
        for i in range(5):
            yield scheme, i, mapping, order
            order = [order[j] for j in (2, 0, 4, 1, 3)]
    for other in CHAIN[:-1]:
        yield 'swap-' + other, 0, {**IDENTITY, other: 'sink', 'sink': other}, list(range(5))


def treatment(view, mapping, order):
    stages = [dict(s, name=mapping[s['name']]) for s in view['stages']]
    edges = [dict(e, **{'from': mapping[e['from']], 'to': mapping[e['to']]}) for e in view['edges']]
    pairs = [dict(p, a=mapping[p['a']], b=mapping[p['b']],
                  fused_name=mapping[p['a']] + '_' + mapping[p['b']]) for p in view['fusible']]
    return dict(view, stages=[stages[i] for i in order], edges=edges, fusible=pairs)


def trials(views):
    for scheme, position, mapping, order in conditions():
        inverse = {alias: name for name, alias in mapping.items()}
        for view in views:
            changed = treatment(view, mapping, order)
            prompt, actions = prepare(changed, 'raw-diagnosis')
            original, legal = prepare(view, 'raw-diagnosis')
            physical = {k: (cmd[0], *(inverse[n] for n in cmd[1:])) if cmd else ()
                        for k, cmd in actions.items()}
            if physical != legal or len(legal) != 3:
                raise ValueError('Changed legal actions')
            if scheme == 'original' and position == 0 and prompt != original:
                raise ValueError('Baseline prompt changed')
            # Keep grammar ordering fixed within each vocabulary, independent of row order.
            names = ['NONE', *(s['name'] for s in view['stages'])]
            if scheme == 'letters':
                names = ['NONE', *(mapping[n] for n in names[1:])]
            row_names = [s['name'] for s in changed['stages']]
            if set(row_names) != set(names[1:]):
                raise ValueError('Changed stage options')
            yield scheme, position, view, inverse, row_names, prompt, names, physical


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-dir', required=True, type=Path)
    parser.add_argument('--model', required=True, type=Path)
    parser.add_argument('--server', type=Path, default=SERVER)
    parser.add_argument('--out', required=True, type=Path)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    views = list(snapshots(args.run_dir))
    cases = list(trials(views))
    if not cases:
        parser.error('No recorded fusion ticks')
    print(len(views), 'snapshots,', len(cases), 'trials', flush=True)
    if args.check:
        return
    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out/'trials.csv').open('x', newline='') as f, serve(args, args.out/'server.log') as client:
        writer = csv.writer(f)
        writer.writerow(['scheme', 'order', 't_s', 'generation', 'row_names', 'displayed_diagnosis',
                         'physical_diagnosis', 'diagnosed_row', 'answer', 'physical_action'])
        for scheme, position, view, inverse, rows, prompt, names, actions in cases:
            # Same two uncached completions as raw-diagnosis. No pipeline connection.
            client.close()
            name = complete(client, prompt, names, False, max_tokens=64)['answer']
            followup = prompt + name + '<|im_end|>\n' + user_turn(action_question(actions))
            answer = complete(client, followup, actions, False)['answer']
            writer.writerow([scheme, position, view['t_s'], view['generation'], ' '.join(rows),
                             name, inverse.get(name, 'NONE'), rows.index(name)+1 if name in rows else '',
                             answer, ' '.join(actions[answer]) or 'hold'])
            f.flush()
            if view is views[-1]:
                print('Completed', scheme, position, flush=True)


if __name__ == '__main__':
    main()
