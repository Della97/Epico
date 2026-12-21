"""Replay saved Epico views against a local SLM. Never connects to a live pipeline."""
import argparse
from contextlib import contextmanager
import csv
from datetime import datetime
import json
import math
from pathlib import Path
import socketserver
import statistics
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'agents/fuse'))
from local_slm import (ACTION, DIAGNOSIS, GATE_QUESTION, PROMPTS, RAW_PROMPTS, SELECT,
                       TWO_STEP, decide, elapsed, prepare, previous_tick, prompt_prefix,
                       serve, server_args)
from loop import Ctl

PILOTS = {'forward': ROOT/'logs/pilot/fs/agent_mech/1',
          'reverse': ROOT/'logs/rev/reverse/agent_mech/1'}


def snapshots(folder, *, with_history=False):
    rd = folder/json.loads((folder/'done.json').read_text())['run']
    views = {}
    for line in (rd/'control.jsonl').read_text().splitlines():
        view = json.loads(line)['response']
        if 'fusible' in view:
            views[view['t_s'], view['generation']] = view
    previous = None
    for line in (rd/'fuse_agent.jsonl').read_text().splitlines():
        tick = json.loads(line)
        decision = tick['decision']
        requested = ()
        if decision['action'] in ('fuse', 'split'):
            requested = (decision['action'], *decision['target'].replace(' ', '').split('->'))
        command = requested if tick.get('outcome') == 'committed' else ()
        view = views[tick['t_s'], tick['generation']]
        yield (view, command, previous) if with_history else (view, command)
        # The next snapshot reflects the recorded controller's action.
        previous = previous_tick(requested, tick.get('outcome'))


class ReplayHandler(socketserver.StreamRequestHandler):
    """Serve the recorded read, then timestamp any local CLI submission and discard it."""
    def handle(self):
        req = json.loads(self.rfile.readline())
        now = time.perf_counter()
        view = self.server.view
        if req.get('cmd') == 'state' and req.get('view') == 'topology':
            answer = view
            self.server.snapshot_at = now
        elif req.get('cmd') == 'submit' and req.get('expect_gen') == view['generation']:
            self.server.submit_at = now
            answer = {'accepted': False, 'error': 'offline replay'}
        else:
            answer = {'error': 'unexpected replay request'}
        self.wfile.write(json.dumps(answer).encode() + b'\n')


@contextmanager
def mock_control():
    with tempfile.TemporaryDirectory(prefix='epico-replay-', dir='/tmp') as tmp:
        with socketserver.UnixStreamServer(str(Path(tmp)/'control.sock'), ReplayHandler) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                yield server, Ctl(ROOT/'target/release/epico', tmp)
            finally:
                server.shutdown()
                thread.join()


def replay(client, server, ctl, view, cache, variant, forced=None, previous=None,
           *, canonical=False, topo_mode='dfs', think_tokens=0):
    server.view, server.submit_at, server.snapshot_at = view, None, None
    start = time.perf_counter()
    snapshot = ctl('state', '--view', 'topology')
    read_ms = elapsed(start)
    if snapshot != view or server.snapshot_at is None:
        raise RuntimeError('Snapshot mismatch')
    result = decide(client, snapshot, cache, variant=variant, replay_command=forced, previous=previous,
                    canonical=canonical, topo_mode=topo_mode, think_tokens=think_tokens)
    submit_ms = None
    if result['command']:
        reply = ctl('submit', *result['command'])
        if reply.get('error') != 'offline replay' or server.submit_at is None:
            raise ValueError('Unexpected submission response')
        submit_ms = round(1000 * (server.submit_at - server.snapshot_at), 3)
    result.update(read_ms=read_ms, snapshot_to_submit_ms=submit_ms, tick_ms=elapsed(start))
    return result


def summarize(rows, dest):
    with dest.open('w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['cache', 'metric', 'n', 'median', 'p95', 'mean', 'max'])
        for cache in [True, False]:
            selected = [r for r in rows if r['cache'] == cache]
            if not selected:
                continue
            print('Cache', cache, 'responses', len(selected), flush=True)
            for key in ('new_tokens', 'cached_tokens', 'output_tokens', 'think_tokens', 'answer_tokens',
                        'think_truncated', 'first_token_ms', 'prefill_ms', 'decode_ms', 'gate_ms',
                        'diagnosis_ms', 'selection_ms', 'decision_ms', 'read_ms',
                        'snapshot_to_submit_ms', 'tick_ms'):
                values = sorted(r[key] for r in selected if r.get(key) is not None)
                if values:
                    stats = [round(n, 2) for n in (statistics.median(values), values[math.ceil(.95*len(values))-1],
                                                   statistics.mean(values), max(values))]
                    writer.writerow([cache, key, len(values), *stats])
                    print(f'  {key:24s} n={len(values):3d} median={stats[0]} p95={stats[1]}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    server_args(parser)
    parser.add_argument('--reps', type=int, default=3)
    parser.add_argument('--cache-mode', choices=('both', 'cached', 'uncached'), default='both',
                        help='run both cache settings (default) or only one')
    parser.add_argument('--commands-only', action='store_true',
                        help='force the six recorded commands through the simulated submission path')
    parser.add_argument('--check', action='store_true', help='check inputs without starting the model')
    args = parser.parse_args()
    if args.reps <= 0:
        parser.error('reps must be positive')
    if args.think_tokens < 0:
        parser.error('think-tokens cannot be negative')
    if args.commands_only and (args.prompt in TWO_STEP or args.prompt == 'raw-diagnosis'):
        parser.error('multi-call prompts require free decisions, omit --commands-only')
    inputs = {k: list(snapshots(v, with_history=True)) for k, v in PILOTS.items()}
    if args.commands_only:
        inputs = {k: [frame for frame in frames if frame[1]] for k, frames in inputs.items()}
    for name, frames in inputs.items():
        if not frames:
            raise ValueError(f'No frames in {name}')
        for view, cmd, previous in frames:
            _, choices = prepare(view, args.prompt, previous,
                                 canonical=args.canonical, topo_mode=args.topo_order,
                                 think=args.think_tokens > 0)
            if cmd not in choices.values():
                raise ValueError(f'Recorded command {cmd} unavailable at {view["t_s"]}')
        print(name, len(frames), 'snapshots', flush=True)
    if args.check:
        return
    prefix = 'commands-' if args.commands_only else 'replay-'
    root = ROOT/'logs/slm'/(prefix + datetime.now().strftime('%Y%m%d-%H%M%S-%f'))
    root.mkdir(parents=True)
    (root/'system.txt').write_text(PROMPTS[args.prompt])
    (root/'prefix.txt').write_text(prompt_prefix(args.prompt))
    (root/'config.json').write_text(json.dumps(dict(
        prompt=args.prompt, canonical=args.canonical, topo_order=args.topo_order,
        think_tokens=args.think_tokens, cache_mode=args.cache_mode, reps=args.reps,
    ), indent=2))
    if args.prompt in TWO_STEP:
        (root/'questions.txt').write_text(GATE_QUESTION + '\n\n' + SELECT + '\n')
    elif args.prompt in RAW_PROMPTS:
        (root/'questions.txt').write_text((DIAGNOSIS + '\n' if args.prompt == 'raw-diagnosis' else '') + ACTION)
    print(args.prompt, 'canonical=' + str(args.canonical), 'think=' + str(args.think_tokens), root, flush=True)
    rows = []
    start = time.perf_counter()
    with serve(args, root/'server.log') as client, mock_control() as (server, ctl):
        print('Startup ms', elapsed(start), flush=True)
        warmup = replay(client, server, ctl, inputs['reverse'][-1][0], False, args.prompt,
                        canonical=args.canonical, topo_mode=args.topo_order,
                        think_tokens=min(args.think_tokens, 16))
        (root/'warmup.json').write_text(json.dumps(warmup, indent=2))
        with (root/'decisions.jsonl').open('w') as f:
            for rep in range(1, args.reps + 1):
                if args.cache_mode == 'cached':
                    cache_seq = [True]
                elif args.cache_mode == 'uncached':
                    cache_seq = [False]
                else:
                    cache_seq = [True, False] if rep % 2 else [False, True]
                for cache in cache_seq:
                    for workload, frames in inputs.items():
                        for view, recorded, previous in frames:
                            result = replay(client, server, ctl, view, cache, args.prompt,
                                            recorded if args.commands_only else None, previous,
                                            canonical=args.canonical, topo_mode=args.topo_order,
                                            think_tokens=args.think_tokens)
                            row = dict(rep=rep, cache=cache, workload=workload, t_s=view['t_s'],
                                       forced=args.commands_only, generation=view['generation'],
                                       recorded_action=recorded[0] if recorded else 'hold', **result)
                            f.write(json.dumps(row) + '\n')
                            f.flush()
                            rows.append(row)
                        print('Completed', rep, 'cache', cache, workload, flush=True)
    summarize(rows, root/'summary.csv')


if __name__ == '__main__':
    main()
