"""Probe canonical topological stage IDs: renaming invariance, DAG branch orders, and reverse/M100 snapshots."""
import argparse
import csv
import json
from pathlib import Path

from replay_slm import PILOTS, ROOT, previous_tick, snapshots
from compare_slm import label, write_table
from local_slm import PROMPTS, RAW_PROMPTS, SERVER, TOPO_ORDERS, canonicalize_view, decide, prepare, serve


REVERSE_CHAIN = ('ingest', 'maple', 'ash', 'elm', 'sink')
REVERSE_RUN = ROOT/'logs/q4rev-06d73w6i/run_20261220_220727'


def rename_view(view, mapping, *, shuffle_edges_reverse=False):
    """Apply an isomorphic stage renaming and re-sort stages alphabetically like master control.rs."""
    def map_fused(name):
        for p in view['fusible']:
            if p['fused_name'] == name:
                return f"{mapping[p['a']]}_{mapping[p['b']]}"
        return mapping[name]

    stages = []
    for s in view['stages']:
        parts = s.get('fused_from')
        if parts:
            mapped_parts = [mapping[p] for p in parts]
            name = '_'.join(mapped_parts)
        else:
            mapped_parts = None
            name = mapping[s['name']]
        stages.append(dict(s, name=name, fused_from=mapped_parts))
    stages.sort(key=lambda s: s['name'])

    raw_edges = list(reversed(view['edges'])) if shuffle_edges_reverse else view['edges']
    edges = [
        dict(e, **{'from': mapping[e['from']], 'to': mapping[e['to']],
                   'inside_fused': map_fused(e['inside_fused']) if e.get('inside_fused') else None})
        for e in raw_edges
    ]
    fusible = [
        dict(p, a=mapping[p['a']], b=mapping[p['b']],
             fused_name=f"{mapping[p['a']]}_{mapping[p['b']]}")
        for p in view['fusible']
    ]
    return dict(view, stages=stages, edges=edges, fusible=fusible)


def saturated_stages(view):
    out = []
    for s in view['stages']:
        if s.get('fused_from'):
            continue
        w, snd = s['work_us'], s['send_us']
        if (s['replicas'] == s['max'] and s['queue_depth'] > s['queue_up']
                and w is not None and snd is not None and w > snd):
            out.append(s['name'])
    return out


def reverse_cases(run_dir):
    views = {
        (v['t_s'], v['generation']): v
        for r in map(json.loads, (run_dir/'control.jsonl').read_text().splitlines())
        if 'fusible' in (v := r['response'])
    }
    cases = []
    prev = None
    for r in map(json.loads, (run_dir/'slm_decisions.jsonl').read_text().splitlines()):
        v = views[r['t_s'], r['generation']]
        if r['answer'].startswith('FUSE'):
            sat = saturated_stages(v)
            if len(sat) != 1:
                raise ValueError(f'Expected 1 saturated stage at {v["t_s"]}, got {sat}')
            cases.append((v, prev, sat[0]))
        prev = previous_tick(r['command'][:-2], 'committed')
    if len(cases) != 7:
        raise ValueError(f'Expected 7 reverse fusion ticks, found {len(cases)}')
    return cases


def m100_cases():
    cases = []
    for load in ('low', 'normal', 'overload'):
        rd, = (ROOT/'log_poster'/load/'blind_chain'/'rep1').glob('run_*')
        views = {
            (v['t_s'], v['generation']): v
            for r in map(json.loads, (rd/'control.jsonl').read_text().splitlines())
            if 'fusible' in (v := r['response'])
        }
        prev = None
        for t in list(map(json.loads, (rd/'fuse_agent.jsonl').read_text().splitlines()))[:3]:
            view = views[t['t_s'], t['generation']]
            d = t['decision']
            cmd = () if d['action'] == 'hold' else (d['action'], *d['target'].replace(' ', '').split('->'))
            cases.append((load, view, prev, cmd))
            prev = previous_tick(cmd, t.get('outcome'))
    if len(cases) != 9:
        raise ValueError(f'Expected 9 M100 cases, found {len(cases)}')
    return cases


def verify_invariance(rev_cases, dag_cases):
    """Prove mathematically that canonicalization is invariant to stage renaming and row sorting."""
    checked_renamings = 0
    # 1) Chains (24 cloud + 7 reverse): invariant to ANY renaming, row order, AND edge-list reversal.
    chain_views = [v for folder in PILOTS.values() for v, _, _ in snapshots(folder, with_history=True)]
    chain_views.extend(v for v, _, _ in rev_cases)
    for view in chain_views:
        logical = []
        for e in view['edges']:
            for u in (e['from'], e['to']):
                if u not in logical:
                    logical.append(u)
        schemes = [
            {n: chr(ord('A') + i) for i, n in enumerate(logical)},
            {n: f'z{9 - i}' for i, n in enumerate(logical)},
        ]
        if 'sink' in logical:
            for other in logical:
                if other != 'sink':
                    schemes.append({**{n: n for n in logical}, other: 'sink', 'sink': other})
        base_prompt, base_actions = prepare(view, 'raw-diagnosis', canonical=True)
        for mapping in schemes:
            inv = {v: k for k, v in mapping.items()}
            for p in view['fusible']:
                inv[f"{mapping[p['a']]}_{mapping[p['b']]}"] = p['fused_name']
            renamed = rename_view(view, mapping, shuffle_edges_reverse=True)
            for mode in TOPO_ORDERS:
                p_ren, a_ren = prepare(renamed, 'raw-diagnosis', canonical=True, topo_mode=mode)
                mapped_actions = {
                    k: (cmd[0], *(inv[x] for x in cmd[1:])) if cmd else ()
                    for k, cmd in a_ren.items()
                }
                if p_ren != base_prompt or mapped_actions != base_actions:
                    raise AssertionError('Chain canonicalization changed under renaming or edge permutation')
                checked_renamings += 1

    # 2) Branching DAG (M100): invariant to ANY stage renaming + alphabetical stage-row resorting,
    #    and every TOPO_ORDERS mode produces a valid topological ordering with identical physical actions.
    for _, view, prev, _ in dag_cases:
        logical = []
        for e in view['edges']:
            for u in (e['from'], e['to']):
                if u not in logical:
                    logical.append(u)
        schemes = [
            {n: chr(ord('A') + i) for i, n in enumerate(logical)},
            {n: f'z{9 - i}' for i, n in enumerate(logical)},
            {**{n: n for n in logical}, 'ingest': 'sink', 'sink': 'ingest'},
            {**{n: n for n in logical}, 'calibrate': 'sink', 'sink': 'calibrate'},
        ]
        for mode in TOPO_ORDERS:
            c_view, _, _ = canonicalize_view(view, mode)
            ranks = {s['name']: i for i, s in enumerate(c_view['stages']) if not s.get('fused_from')}
            for s in c_view['stages']:
                if s.get('fused_from'):
                    for part in s['fused_from']:
                        ranks[part] = [i for i, x in enumerate(c_view['stages']) if x['name'] == s['name']][0]
            for e in c_view['edges']:
                if ranks[e['from']] > ranks[e['to']]:
                    raise AssertionError(f'Topological order violated on edge {e} under {mode}')
            base_prompt, base_actions = prepare(view, 'raw-history', prev, canonical=True, topo_mode=mode)
            for mapping in schemes:
                inv = {v: k for k, v in mapping.items()}
                for p in view['fusible']:
                    inv[f"{mapping[p['a']]}_{mapping[p['b']]}"] = p['fused_name']
                renamed = rename_view(view, mapping)
                ren_prev = None
                if prev and prev != 'HOLD':
                    head, sep, tail = prev.partition(' (')
                    toks = head.split()
                    ren_prev = ' '.join([toks[0], *(mapping.get(t, t) for t in toks[1:])]) + sep + tail
                elif prev == 'HOLD':
                    ren_prev = 'HOLD'
                p_ren, a_ren = prepare(renamed, 'raw-history', ren_prev, canonical=True, topo_mode=mode)
                mapped_actions = {
                    k: (cmd[0], *(inv[x] for x in cmd[1:])) if cmd else ()
                    for k, cmd in a_ren.items()
                }
                if p_ren != base_prompt or mapped_actions != base_actions:
                    raise AssertionError(f'DAG canonicalization changed under renaming ({mode})')
                checked_renamings += 1
    return checked_renamings


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--model', type=Path)
    parser.add_argument('--server', type=Path, default=SERVER)
    parser.add_argument('--prompts', nargs='+', choices=PROMPTS,
                        default=['two-step-examples', *RAW_PROMPTS])
    parser.add_argument('--canonical', action='store_true')
    parser.add_argument('--think-tokens', type=int, default=0)
    parser.add_argument('--branch-orders', nargs='+', choices=TOPO_ORDERS, default=list(TOPO_ORDERS))
    parser.add_argument('--reverse-run', type=Path, default=REVERSE_RUN)
    parser.add_argument('--out', type=Path)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()

    rev = reverse_cases(args.reverse_run)
    dag = m100_cases()
    checked = verify_invariance(rev, dag)
    print(f'Verified {checked} equivalent-renaming & topological-order invariants '
          f'({len(rev)} reverse views, {len(dag)} M100 views).', flush=True)
    if args.check:
        return
    if not args.model or not args.out:
        parser.error('--model and --out are required unless --check is set')

    args.out.mkdir(parents=True, exist_ok=True)
    rev_rows, dag_rows = [], []
    orders = args.branch_orders if args.canonical else ['dfs']

    with serve(args, args.out/'probe-server.log') as client:
        for variant in args.prompts:
            # 1) Reverse 7-snapshot saturated-stage probe
            inc_count = diag_count = 0
            for view, prev, sat in rev:
                res = decide(client, view, cache=False, variant=variant, previous=prev,
                             canonical=args.canonical, topo_mode='dfs', think_tokens=args.think_tokens)
                cmd = res['command'][:-2]
                diag = res.get('diagnosis', '')
                inc = sat in cmd[1:] if (cmd and cmd[0] == 'fuse') else False
                d_ok = (diag == sat) if variant == 'raw-diagnosis' else None
                inc_count += inc
                diag_count += bool(d_ok)
                rev_rows.append(dict(
                    prompt=variant, canonical=args.canonical, think_budget=args.think_tokens,
                    t_s=view['t_s'], generation=view['generation'], saturated_stage=sat,
                    displayed_diagnosis=res.get('displayed_diagnosis', ''),
                    diagnosis=diag, diagnosed_saturated=d_ok,
                    answer=res['answer'], command=label(cmd), included_saturated=inc,
                    think_tokens=res['think_tokens'], output_tokens=res['output_tokens'],
                    think_truncated=res['think_truncated'], decision_ms=res['decision_ms'],
                ))
            write_table(args.out/'reverse-probe.csv', rev_rows)
            print(f'[reverse] {variant} canon={args.canonical} think={args.think_tokens}: '
                  f'included_saturated={inc_count}/7'
                  + (f' diagnosed_saturated={diag_count}/7' if variant == 'raw-diagnosis' else ''),
                  flush=True)

            # 2) M100 9-snapshot probe across valid branch orders
            for mode in orders:
                holds_ok = fuses_ok = 0
                for load, view, prev, expected in dag:
                    res = decide(client, view, cache=False, variant=variant, previous=prev,
                                 canonical=args.canonical, topo_mode=mode, think_tokens=args.think_tokens)
                    cmd = tuple(res['command'][:-2])
                    matched = cmd == expected
                    holds_ok += (not expected) and matched
                    fuses_ok += bool(expected) and matched
                    dag_rows.append(dict(
                        prompt=variant, canonical=args.canonical, topo_order=mode,
                        think_budget=args.think_tokens, load=load, t_s=view['t_s'],
                        reference=label(expected),
                        displayed_diagnosis=res.get('displayed_diagnosis', ''),
                        diagnosis=res.get('diagnosis', ''),
                        answer=res['answer'], command=label(cmd), matched=matched,
                        think_tokens=res['think_tokens'], output_tokens=res['output_tokens'],
                        think_truncated=res['think_truncated'], decision_ms=res['decision_ms'],
                    ))
                write_table(args.out/'m100-branches.csv', dag_rows)
                print(f'[m100:{mode}] {variant} canon={args.canonical} think={args.think_tokens}: '
                      f'holds={holds_ok}/7 fuses={fuses_ok}/2 total={holds_ok + fuses_ok}/9',
                      flush=True)


if __name__ == '__main__':
    main()
