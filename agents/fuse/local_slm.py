"""Compact Qwen3 policy. One private llama-server process per session."""
import argparse
from contextlib import contextmanager
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

SERVER = Path.home()/'.unsloth/llama.cpp/build/bin/llama-server'
CACHE = Path.home()/'.cache/huggingface/hub/models--Qwen--Qwen3-0.6B-GGUF/snapshots'
SYSTEM = """Control a streaming pipeline. Minimize latency and deliver all events. Choose one listed action.
Each stage scales up to its cap if its queue exceeds threshold. High send time indicates downstream blocking. FUSE runs two adjacent stages together with their replica caps pooled. SPLIT restores both and can unlock an overlapping pair. Either pauses processing. HOLD avoids a pause. Capacity is estimated events/s before and after fusion. ? means unknown.
Stage columns: name replicas/cap queue/threshold work_us send_us events/s."""

RULES = """
Find the bottleneck first. A standalone stage is saturated when replicas equal cap, queue exceeds threshold and work_us exceeds send_us. High send_us means waiting on another stage.
HOLD if work is unknown, traffic is zero or no standalone stage is saturated. A busy fused stage alone is no reason to split.
FUSE a separate pair containing the bottleneck if capacity improves by at least 15%. Among these pairs prefer the highest capacity after fusion.
SPLIT an existing fusion if it blocks an unavailable pair that would include the saturated standalone neighbor, upstream or downstream. Use the index of the fused pair.
Otherwise HOLD."""

EXAMPLES = """
Examples for a chain X>Y>Z with pairs 0 X>Y and 1 Y>Z:
- X and Y have unknown work and zero rate. Wait for measurements. Answer HOLD.
- Y is at cap with a deep queue and low send time. Pair 0 improves 3000->4500 and pair 1 improves 3000->6300. Both include Y. Answer FUSE 1.
- X is saturated. Pair 0 improves 4000->7000. Pair 1 improves 25000->50000 but misses X. Answer FUSE 0.
- X_Y is fused. Z has a deep queue but only 1/3 replicas. Let it scale. Answer HOLD.
- X_Y is fused. Z has 3/3 replicas, queue 900/40, work 270, send 1. Free Y for Z. Answer SPLIT 0.
- Y_Z is fused. X has 2/2 replicas, queue 800/40, work 190, send 1. Free Y for X. Answer SPLIT 1.
- Y_Z is fused. X has 2/2 replicas, queue 800/40, work 5, send 190. X is blocked. Answer HOLD."""

LABELS = """Choose one action for a streaming pipeline. Default HOLD.
Only a standalone stage with all three labels FULL BACKLOG COMPUTE needs help.
FULL means no more replicas. BACKLOG means queue above threshold. COMPUTE means work time exceeds send time. WAITING means blocked on output.
If no standalone row has FULL BACKLOG COMPUTE, answer HOLD.
Otherwise FUSE the pair containing that stage that gives the highest new capacity and improves capacity by at least 15%. If the needed pair is unavailable because of an overlapping fusion, SPLIT the fused pair.
Capacity is old->new events/s. Unknown measurements (?) mean wait."""

GATE = """Monitor standalone stages in a streaming pipeline. A stage needs intervention only when it has all three labels FULL BACKLOG COMPUTE on the same row. FULL means at replica cap, BACKLOG means queue above threshold, COMPUTE means work time exceeds send time. SCALABLE, CLEAR, WAITING or ? disqualify that row."""
GATE_QUESTION = 'Does any single row contain FULL BACKLOG COMPUTE? Reply YES or NO.'
GATE_EXAMPLES = [
    ('standalone x SCALABLE BACKLOG COMPUTE\nstandalone y FULL CLEAR COMPUTE', 'NO'),
    ('standalone x FULL BACKLOG COMPUTE\nstandalone y SCALABLE CLEAR COMPUTE', 'YES'),
    ('standalone x FULL BACKLOG WAITING\nstandalone y FULL BACKLOG COMPUTE', 'YES'),
    ('standalone x FULL BACKLOG WAITING\nstandalone y SCALABLE CLEAR COMPUTE', 'NO'),
]
TWO_STEP = ('two-step', 'two-step-examples')
SELECT = """Choose the topology change for the stage with FULL BACKLOG COMPUTE.
FUSE a pair containing that stage. Prefer the largest new capacity among such pairs. Capacity is old->new events/s.
If the needed pair is unavailable, SPLIT the overlapping fused pair to free its stage."""

RAW = """Minimize end-to-end event latency across a streaming DAG. Deliver all events.
Stages scale up to their replica cap when queued work exceeds the threshold. Send time includes waiting for downstream stages.
FUSE combines adjacent stages and pools their replica caps. SPLIT restores separate stages and can unlock an overlapping pair. Either pauses processing. HOLD keeps the topology unchanged.
Stage columns: name replicas/cap queue/threshold work_us send_us events/s. ? means unknown."""
FORMULAS = """
Estimated capacity in events/s for stages A and B with caps a,b and work times x,y in microseconds:
separate = 1000000 * min(a/x, b/y)
fused = 1000000 * (a+b)/(x+y)"""
RAW_PROMPTS = {'raw': RAW, 'raw-formulas': RAW + FORMULAS, 'raw-history': RAW, 'raw-diagnosis': RAW}
DIAGNOSIS = 'Which stage currently limits the whole pipeline? Reply with one stage name or NONE if there is no clear bottleneck.'
ACTION = 'Choose the action that best improves the whole pipeline. If no change is beneficial, HOLD.'

PROMPTS = {**RAW_PROMPTS, 'baseline': SYSTEM, 'rules': SYSTEM + RULES, 'examples': SYSTEM + RULES + EXAMPLES,
           'labels': LABELS, 'dialogue': LABELS, **dict.fromkeys(TWO_STEP, GATE)}

# Synthetic conversations use the same stage and pair syntax as the labeled view.
DEMONSTRATIONS = [
    ("""standalone x SCALABLE BACKLOG ?
standalone y SCALABLE BACKLOG ?
standalone z SCALABLE CLEAR ?
Edges x>y y>z
0 x>y separate ?->?
1 y>z separate ?->?
Reply exactly one of HOLD | FUSE 0 | FUSE 1""", "HOLD"),
    ("""standalone x FULL BACKLOG COMPUTE
standalone y SCALABLE CLEAR COMPUTE
standalone z FULL CLEAR COMPUTE
Edges x>y y>z
0 x>y separate 4000->7000
1 y>z separate 25000->50000
Reply exactly one of HOLD | FUSE 0 | FUSE 1""", "FUSE 0"),
    ("""fused x_y FULL BACKLOG COMPUTE
standalone z SCALABLE CLEAR COMPUTE
Edges x>y y>z
0 x>y fused as x_y 4000->7000
1 y>z unavailable
Reply exactly one of HOLD | SPLIT 0""", "HOLD"),
    ("""fused x_y FULL BACKLOG WAITING
standalone z FULL BACKLOG COMPUTE
Edges x>y y>z
0 x>y fused as x_y 4000->7000
1 y>z unavailable
Reply exactly one of HOLD | SPLIT 0""", "SPLIT 0"),
    ("""standalone x FULL BACKLOG WAITING
standalone y FULL BACKLOG WAITING
standalone z FULL BACKLOG COMPUTE
Edges x>y y>z
0 x>y separate 4000->7000
1 y>z separate 2000->3500
Reply exactly one of HOLD | FUSE 0 | FUSE 1""", "FUSE 1"),
    ("""standalone x FULL BACKLOG COMPUTE
fused y_z FULL CLEAR COMPUTE
Edges x>y y>z
0 x>y unavailable
1 y>z fused as y_z 2000->9000
Reply exactly one of HOLD | SPLIT 1""", "SPLIT 1"),
    ("""standalone x SCALABLE CLEAR COMPUTE
fused y_z FULL CLEAR COMPUTE
Edges x>y y>z
0 x>y unavailable
1 y>z fused as y_z 2000->9000
Reply exactly one of HOLD | SPLIT 1""", "HOLD"),
]


def prompt_prefix(variant):
    prefix = '<|im_start|>system\n' + PROMPTS[variant] + '<|im_end|>\n'
    if variant == 'dialogue':
        for example, answer in DEMONSTRATIONS:
            prefix += user_turn(example) + answer + '<|im_end|>\n'
    if variant == 'two-step-examples':
        for rows, answer in GATE_EXAMPLES:
            prefix += user_turn(rows + '\n' + GATE_QUESTION) + answer + '<|im_end|>\n'
    return prefix


def stage_labels(stage):
    """Translate individual comparisons without selecting a bottleneck or action."""
    kind = 'fused' if stage.get('fused_from') else 'standalone'
    replicas = 'FULL' if stage['replicas'] == stage['max'] else 'SCALABLE'
    queue = 'BACKLOG' if stage['queue_depth'] > stage['queue_up'] else 'CLEAR'
    work, send = stage['work_us'], stage['send_us']
    timing = '?' if work is None or send is None else ('COMPUTE' if work > send else 'WAITING')
    return f"{kind} {stage['name']} {replicas} {queue} {timing}"


def server_args(parser):
    parser.add_argument('--prompt', choices=PROMPTS, default='baseline')
    parser.add_argument('--server', type=Path, default=SERVER)
    parser.add_argument('--model', type=Path, help='local Qwen3 GGUF, defaults to cached 0.6B Q8_0')
    parser.add_argument('--endpoint', default=os.environ.get('EPICO_SLM_ENDPOINT'),
                        help='attach to an existing llama-server Unix socket or host:port '
                             '(default: EPICO_SLM_ENDPOINT if set, else spawn local server)')
    parser.add_argument('--canonical', action='store_true',
                        help='anonymize stages as s0..sN in deterministic topological order')
    parser.add_argument('--topo-order', choices=TOPO_ORDERS, default='dfs',
                        help='topological branch tie-break when --canonical is enabled')
    parser.add_argument('--think-tokens', type=int, default=0,
                        help='max thinking tokens before constrained final answer (0 disables thinking)')


TOPO_ORDERS = ('dfs', 'dfs_rev', 'fifo', 'fifo_rev')
EMPTY_THINK = '<think>\n\n</think>\n\n'
OPEN_THINK = '<think>\n'


def topo_order(view, mode='dfs'):
    """Topological stage order from logical edges, independent of stage-name sorting."""
    if mode not in TOPO_ORDERS:
        raise ValueError(f'Unknown topo order {mode!r}')
    adj, indeg, seen = {}, {}, []

    def ensure(u):
        if u not in adj:
            adj[u] = []
            indeg[u] = 0
            seen.append(u)

    for e in view['edges']:
        ensure(e['from'])
        ensure(e['to'])
        adj[e['from']].append(e['to'])
        indeg[e['to']] += 1
    for s in view['stages']:
        for u in (s.get('fused_from') or [s['name']]):
            ensure(u)
    rev = mode.endswith('_rev')
    ready = [u for u in seen if indeg[u] == 0]
    if rev:
        ready.reverse()
    ordered = []
    while ready:
        u = ready.pop(0)
        ordered.append(u)
        children = list(reversed(adj[u])) if rev else adj[u]
        newly = []
        for v in children:
            indeg[v] -= 1
            if indeg[v] == 0:
                newly.append(v)
        ready = (newly + ready) if mode.startswith('dfs') else (ready + newly)
    if len(ordered) != len(seen):
        raise ValueError('Topology edges contain a cycle')
    return ordered


def canonicalize_view(view, mode='dfs'):
    """Replace stage names with topological s0..sN IDs and sort rows and edges topologically."""
    logical = topo_order(view, mode)
    rank = {name: i for i, name in enumerate(logical)}
    to_anon = {name: f's{i}' for i, name in enumerate(logical)}
    to_phys = {anon: name for name, anon in to_anon.items()}
    to_canon = dict(to_anon)
    for p in view['fusible']:
        anon_fused = f"{to_anon[p['a']]}_{to_anon[p['b']]}"
        to_canon[p['fused_name']] = anon_fused
        to_phys[anon_fused] = p['fused_name']
    ranked_stages = []
    for s in view['stages']:
        parts = s.get('fused_from') or [s['name']]
        anon_parts = [to_anon[p] for p in parts]
        anon_name = '_'.join(anon_parts)
        to_canon[s['name']] = anon_name
        to_phys[anon_name] = s['name']
        ranked_stages.append((
            tuple(rank[p] for p in parts),
            dict(s, name=anon_name, fused_from=anon_parts if s.get('fused_from') else None),
        ))
    stages = [s for _, s in sorted(ranked_stages, key=lambda item: item[0])]
    ranked_edges = sorted(view['edges'], key=lambda e: (rank[e['from']], rank[e['to']]))
    edges = [
        dict(e, **{'from': to_anon[e['from']], 'to': to_anon[e['to']],
                   'inside_fused': to_canon[e['inside_fused']] if e.get('inside_fused') else None})
        for e in ranked_edges
    ]
    # Keep fusible pair list order intact so candidate-order probes still permute indices.
    fusible = [
        dict(p, a=to_anon[p['a']], b=to_anon[p['b']],
             fused_name=f"{to_anon[p['a']]}_{to_anon[p['b']]}")
        for p in view['fusible']
    ]
    return dict(view, stages=stages, edges=edges, fusible=fusible), to_phys, to_canon


def canonicalize_previous(previous, to_canon):
    if not previous or previous == 'HOLD':
        return previous
    head, sep, tail = previous.partition(' (')
    parts = head.split()
    if parts and parts[0] in ('fuse', 'split'):
        parts = [parts[0], *(to_canon.get(tok, tok) for tok in parts[1:])]
    return ' '.join(parts) + sep + tail


def user_turn(content, think=False):
    return '<|im_start|>user\n' + content + '<|im_end|>\n<|im_start|>assistant\n' + (OPEN_THINK if think else EMPTY_THINK)


def gate_prompt(view, variant, think=False):
    rows = [stage_labels(s) for s in view['stages'] if not s.get('fused_from')]
    return prompt_prefix(variant) + user_turn('\n'.join([*rows, GATE_QUESTION]), think=think)


def snapshot_text(view, variant):
    """Render measurements and build an allowlist from the same topology generation."""
    def value(x):
        return '?' if x is None else str(round(x, 1))

    actions = {'HOLD': ()}
    raw = variant in RAW_PROMPTS
    lines = [] if raw else [f"Free slots {view['pool']['free']}, stats age {view['stats_age_s']}s, "
                            f"last change {value(view['since_last_morph_s'])}s ago"]
    for s in view['stages']:
        if variant in TWO_STEP and not s.get('fused_from'):
            continue  # These rows are already in the first turn.
        if variant in ('labels', 'dialogue') or variant in TWO_STEP:
            lines.append(stage_labels(s))
            continue
        lines.append(f"{s['name']} {s['replicas']}/{s['max']} {s['queue_depth']}/{s['queue_up']:g} "
                     f"{value(s['work_us'])} {value(s['send_us'])} {value(s['rate_eps'])}")
    lines.append('Edges ' + ' '.join(f"{e['from']}>{e['to']}" for e in view['edges']))
    blocked = view['morph_in_flight'] or view.get('topology_owner') or view['stats_age_s'] >= 3
    for i, p in enumerate(view['fusible']):
        a, b = p['a'], p['b']
        label = f"{i} {a}>{b}"
        cap = p.get('capacity') or {}
        if p['state'] == 'fused':
            old = (cap.get('at_fuse') or {}).get('unfused_eps')
            now = (cap.get('now_fused') or {}).get('fused_eps')
            lines.append(f"{label} fused as {p['fused_name']}" + ('' if raw else f" {value(old)}->{value(now)}"))
            if not blocked:
                actions[f'SPLIT {i}'] = ('split', p['fused_name'])
        elif p['state'] == 'unfused' and not p.get('illegal_reason'):
            estimate = '' if raw else f" {value(cap.get('unfused_eps'))}->{value(cap.get('fused_eps'))}"
            lines.append(f"{label} separate" + estimate)
            if not blocked:
                actions[f'FUSE {i}'] = ('fuse', a, b)
        else:
            lines.append(label + ' unavailable')
    return lines, actions


def action_question(actions):
    return ACTION + '\nReply exactly one of ' + ' | '.join(actions)


def prepare(view, variant='baseline', previous=None, *, canonical=False, topo_mode='dfs', think=False):
    if canonical:
        active_view, to_phys, to_canon = canonicalize_view(view, topo_mode)
        active_previous = canonicalize_previous(previous, to_canon)
    else:
        active_view, to_phys, active_previous = view, None, previous
    lines, actions = snapshot_text(active_view, variant)
    if to_phys:
        actions = {k: (cmd[0], *(to_phys[n] for n in cmd[1:])) if cmd else ()
                   for k, cmd in actions.items()}
    prefix = prompt_prefix(variant)
    choices = list(actions)
    if variant == 'raw-history':
        lines.append('Previous tick: ' + (active_previous or 'none'))
    if variant in RAW_PROMPTS:
        lines.append(DIAGNOSIS if variant == 'raw-diagnosis' else action_question(actions))
        return prefix + user_turn('\n'.join(lines), think=think), actions
    if variant in TWO_STEP:
        prefix = gate_prompt(active_view, variant, think=False) + 'YES<|im_end|>\n'
        lines.insert(0, SELECT)
        choices = [label for label, cmd in actions.items() if cmd]  # HOLD is the NO branch.
    lines.append('Reply exactly one of ' + ' | '.join(choices))
    return prefix + user_turn('\n'.join(lines), think=think), actions


class LocalHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout=120):
        super().__init__('localhost', timeout=timeout)
        self.path = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.path)


def make_client(endpoint, timeout=120):
    target = str(endpoint).strip()
    if target.startswith('http://'):
        target = target[len('http://'):].rstrip('/')
    elif target.startswith('https://'):
        raise ValueError('HTTPS endpoints are not supported; use an SSH-forwarded socket or localhost:port')
    if '/' in target or target.endswith('.sock'):
        return LocalHTTP(target, timeout=timeout)
    host, sep, port = target.rpartition(':')
    if not sep or not port.isdigit():
        raise ValueError(f'Endpoint must be a Unix socket path or host:port, got {endpoint!r}')
    return http.client.HTTPConnection(host or '127.0.0.1', int(port), timeout=timeout)


def health_rtt_ms(client):
    client.close()
    t0 = time.perf_counter()
    client.request('GET', '/health')
    resp = client.getresponse()
    resp.read()
    if resp.status != 200:
        raise RuntimeError(f'llama-server /health returned HTTP {resp.status}')
    return elapsed(t0)


def remote_model_name(client):
    try:
        client.close()
        client.request('GET', '/v1/models')
        resp = client.getresponse()
        body = resp.read()
        if resp.status == 200:
            items = (json.loads(body).get('data') or [])
            if items and items[0].get('id'):
                return items[0]['id']
    except (OSError, http.client.HTTPException, ValueError):
        client.close()
    return 'remote-model'


@contextmanager
def serve(args, log):
    endpoint = getattr(args, 'endpoint', None)
    if endpoint:
        client = make_client(endpoint)
        try:
            rtt = health_rtt_ms(client)
            model_id = remote_model_name(client)
            with log.open('w') as err:
                # Keep line 1 compatible with compare_slm.py's `-m <model> --host <target>` parser.
                print(f'external-llama-server -m {model_id} --host {endpoint}', file=err)
                print(f'Connected to external llama-server at {endpoint} '
                      f'(model={model_id}, health_rtt_ms={rtt})', file=err, flush=True)
            yield client
        finally:
            client.close()
        return

    model = args.model or next(CACHE.glob('*/Qwen3-0.6B-Q8_0.gguf'), None)
    if not model or not model.is_file():
        raise FileNotFoundError('Specify a local Qwen3 GGUF with --model (or --endpoint for remote server)')
    with tempfile.TemporaryDirectory(prefix='epico-', dir='/tmp') as tmp, log.open('w') as err:
        sock = Path(tmp)/'slm.sock'
        cmd = [args.server, '-m', model, '--host', sock, '--offline', '--no-webui',
               '-np', '1', '-c', '4096', '-dev', 'MTL0', '-ngl', '99', '--cache-ram', '0']
        print(' '.join(map(str, cmd)), file=err, flush=True)
        proc = subprocess.Popen(cmd, stdout=err, stderr=err)
        client = LocalHTTP(sock)
        try:
            deadline = time.monotonic() + 90
            while proc.poll() is None and time.monotonic() < deadline:
                if sock.exists():
                    try:
                        health_rtt_ms(client)
                        break
                    except (OSError, http.client.HTTPException, RuntimeError):
                        client.close()
                time.sleep(.1)
            else:
                raise RuntimeError(f'llama-server failed to start, see {log}')
            yield client
        finally:
            client.close()
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def elapsed(start):
    return round((time.perf_counter() - start) * 1000, 3)


def _post_completion(client, payload):
    client.close()
    request = time.perf_counter()
    client.request('POST', '/completion', json.dumps(payload), {'Content-Type': 'application/json'})
    response = client.getresponse()
    if response.status != 200:
        raise RuntimeError(response.read()[:500])
    text, first, final = '', None, None
    for line in response:
        if not line.startswith(b'data:') or line[5:].strip() == b'[DONE]':
            continue
        chunk = json.loads(line[5:])
        if chunk.get('content'):
            if first is None:
                first = elapsed(request)
            text += chunk['content']
        if chunk.get('stop'):
            final = chunk
    if not final:
        raise ValueError('Incomplete stream from llama-server')
    return text, first, final


def complete(client, prompt, actions, cache, max_tokens=10, think_tokens=0):
    start = time.perf_counter()
    grammar = 'root ::= ' + ' | '.join(map(json.dumps, actions))
    if think_tokens <= 0:
        payload = dict(prompt=prompt, grammar=grammar, temperature=0,
                       n_predict=max_tokens, stream=True, cache_prompt=cache, seed=7)
        text, first, final = _post_completion(client, payload)
        if final.get('truncated') or text not in actions:
            raise ValueError(f'Invalid or incomplete response {text!r}')
        timing = final['timings']
        return dict(answer=text, elapsed_ms=elapsed(start), first_token_ms=first,
                    prefill_ms=timing['prompt_ms'], decode_ms=timing['predicted_ms'],
                    cached_tokens=timing.get('cache_n', 0), new_tokens=timing['prompt_n'],
                    output_tokens=timing['predicted_n'], think_tokens=0,
                    answer_tokens=timing['predicted_n'], think_truncated=False)

    think_start = time.perf_counter()
    think_payload = dict(prompt=prompt, stop=['</think>'], temperature=0,
                         n_predict=think_tokens, stream=True, cache_prompt=cache, seed=7)
    thought, first, think_final = _post_completion(client, think_payload)
    think_ms = elapsed(think_start)
    think_truncated = think_final.get('stopping_word') != '</think>'
    closer = ('\n</think>\n\n' if thought and not thought.endswith('\n') else '</think>\n\n') if think_truncated else '</think>\n\n'
    ans_start = time.perf_counter()
    ans_payload = dict(prompt=prompt + thought + closer, grammar=grammar, temperature=0,
                       n_predict=max_tokens, stream=True, cache_prompt=True, seed=7)
    text, ans_first, ans_final = _post_completion(client, ans_payload)
    ans_ms = elapsed(ans_start)
    if ans_final.get('truncated') or text not in actions:
        raise ValueError(f'Invalid or incomplete response {text!r}')
    t1, t2 = think_final['timings'], ans_final['timings']
    return dict(answer=text, elapsed_ms=elapsed(start),
                first_token_ms=first if first is not None else ans_first,
                prefill_ms=t1['prompt_ms'] + t2['prompt_ms'],
                decode_ms=t1['predicted_ms'] + t2['predicted_ms'],
                cached_tokens=t1.get('cache_n', 0),
                new_tokens=t1['prompt_n'] + t2['prompt_n'],
                output_tokens=t1['predicted_n'] + t2['predicted_n'],
                think_tokens=t1['predicted_n'],
                answer_tokens=t2['predicted_n'],
                think_truncated=think_truncated,
                think_ms=think_ms, answer_ms=ans_ms)


def decide(client, view, cache=True, *, variant='baseline', replay_command=None, previous=None,
           canonical=False, topo_mode='dfs', think_tokens=0):
    start = time.perf_counter()
    # llama-server can close idle keep-alives after /health or between ticks.
    # Reconnect on the next request while keeping the model and KV cache loaded.
    client.close()
    think = think_tokens > 0
    if canonical:
        active_view, to_phys, _ = canonicalize_view(view, topo_mode)
    else:
        active_view, to_phys = view, None
    prompt, actions = prepare(view, variant, previous, canonical=canonical, topo_mode=topo_mode, think=think)
    calls = []
    extra = dict(canonical=canonical, topo_order=topo_mode if canonical else None,
                 think_budget=think_tokens)
    if variant == 'raw-history':
        extra['previous'] = previous
    if variant == 'raw-diagnosis':
        if replay_command is not None:
            raise ValueError('Diagnosis requires free decisions')
        # A diagnosis is context only. Even NONE leaves every legal action available.
        names = ['NONE', *(s['name'] for s in active_view['stages'])]
        diagnosis = complete(client, prompt, names, cache, max_tokens=64, think_tokens=think_tokens)
        turn1 = (prompt[:-len(OPEN_THINK)] + EMPTY_THINK) if think else prompt
        followup = turn1 + diagnosis['answer'] + '<|im_end|>\n' + user_turn(action_question(actions), think=think)
        selection = complete(client, followup, actions, cache, think_tokens=think_tokens)
        calls = [diagnosis, selection]
        answer = selection['answer']
        displayed_diag = diagnosis['answer']
        phys_diag = to_phys.get(displayed_diag, 'NONE') if (to_phys and displayed_diag != 'NONE') else displayed_diag
        extra.update(diagnosis=phys_diag, displayed_diagnosis=displayed_diag,
                     diagnosis_ms=diagnosis['elapsed_ms'], selection_ms=selection['elapsed_ms'], calls=calls)
    elif variant in TWO_STEP:
        if replay_command is not None:
            raise ValueError('Two-step decisions require a free intervention choice')
        changes = {label: cmd for label, cmd in actions.items() if cmd}
        answer = 'HOLD'
        if changes:
            gate = complete(client, gate_prompt(active_view, variant, think=think), ('YES', 'NO'),
                            cache, think_tokens=think_tokens)
            calls.append(gate)
            if gate['answer'] == 'YES':
                selection = complete(client, prompt, changes, cache, think_tokens=think_tokens)
                calls.append(selection)
                answer = selection['answer']
        extra.update(gate=calls[0]['answer'] if calls else 'blocked', calls=calls,
                     gate_ms=calls[0]['elapsed_ms'] if calls else None,
                     selection_ms=calls[1]['elapsed_ms'] if len(calls) == 2 else None,
                     change_options=len(changes))
    else:
        if replay_command is not None:
            # Timing probe only. Keep the prompt and constrain the generated command.
            actions = {label: cmd for label, cmd in actions.items() if cmd == replay_command}
            if not actions:
                raise ValueError(f'Command unavailable on recorded view: {replay_command}')
        calls.append(complete(client, prompt, actions, cache, think_tokens=think_tokens))
        answer = calls[0]['answer']
    action = actions[answer]
    command = (*action, '--expect-gen', str(view['generation'])) if action else ()
    totals = {k: sum(c.get(k, 0) for c in calls) for k in
              ('prefill_ms', 'decode_ms', 'cached_tokens', 'new_tokens', 'output_tokens',
               'think_tokens', 'answer_tokens')}
    totals['think_truncated'] = sum(bool(c.get('think_truncated')) for c in calls)
    return dict(prompt=variant, answer=answer, command=command, decision_ms=elapsed(start),
                first_token_ms=calls[0]['first_token_ms'] if calls else None, **totals, **extra)


def previous_tick(command, outcome=None):
    if not command:
        return 'HOLD'
    return ' '.join(command) + ' (' + (outcome or 'unknown') + ')'


def run_live(client, args, server_log):
    from loop import Ctl
    run_dir = args.run_dir
    if run_dir is None:
        print(f'Model ready. Waiting for {args.log_dir}/run_*/control.sock ...', file=sys.stderr)
    while True:
        # Pin the first responsive run. Never follow a different pipeline after it ends.
        candidate = run_dir or max(args.log_dir.glob('run_*'), default=None)
        if (candidate and (candidate/'control.sock').is_socket()
                and not (candidate/'master_summary.json').exists()):
            ctl = Ctl(args.epico, candidate.resolve())
            start = time.perf_counter()
            view = ctl('state', '--view', 'topology')
            if view is not None:
                run_dir = candidate.resolve()
                break
        if args.run_dir is not None:
            raise RuntimeError(f'Run unavailable: {args.run_dir}')
        time.sleep(0.5)

    journal = run_dir/'slm_decisions.jsonl'
    write_journal = args.run_dir is None or args.journal
    if args.run_dir is None:
        server_log.replace(run_dir/'slm-server.log')
    if write_journal:
        print(f'Logging decisions to {journal}', file=sys.stderr)
    mode = 'apply' if args.apply else 'read-only'
    via = f' via {args.endpoint}' if args.endpoint else ''
    print(f'Attached to {run_dir} ({mode}, {args.prompt}{via}, every {args.period:g}s)', file=sys.stderr)
    last = None
    while view is not None:
        previous = None
        if args.prompt == 'raw-history' and last is not None:
            reply = last.get('reply') or {}
            status = 'not submitted'
            if reply.get('accepted'):
                outcome = ctl('result', str(reply['action_id']))
                if outcome is None:
                    break
                status = outcome.get('status', 'unknown')
            elif reply:
                status = 'refused'
            previous = previous_tick(last['command'][:-2], status)
        result = decide(client, view, variant=args.prompt, previous=previous,
                        canonical=args.canonical, topo_mode=args.topo_order,
                        think_tokens=args.think_tokens)
        result.update(t_s=view['t_s'], generation=view['generation'], apply=args.apply)
        if args.apply and result['command']:
            result['reply'] = ctl('submit', *result['command'])
        result['tick_ms'] = elapsed(start)
        # Measure endpoint/tunnel RTT after submission so it adds zero latency to actuation.
        if args.endpoint:
            try:
                result['health_rtt_ms'] = health_rtt_ms(client)
            except (OSError, http.client.HTTPException, RuntimeError):
                result['health_rtt_ms'] = None
        line = json.dumps(result)
        if write_journal:
            with journal.open('a') as out:
                print(line, file=out)
        print(line, flush=True)
        last = result
        time.sleep(max(0, args.period - (time.perf_counter() - start)))
        start = time.perf_counter()
        view = ctl('state', '--view', 'topology')
    print('Run ended.', file=sys.stderr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    server_args(parser)
    target = parser.add_mutually_exclusive_group()
    target.add_argument('--run-dir', type=Path, help='attach to this active run (or EPICO_RUN_DIR)')
    target.add_argument('--log-dir', type=Path, help='load first, then wait for the newest run under this directory (default: logs)')
    parser.add_argument('--epico', type=Path, default=Path(__file__).resolve().parents[2]/'target/release/epico')
    parser.add_argument('--apply', action='store_true', help='submit to this run (default is read-only)')
    parser.add_argument('--journal', action='store_true', help='also append slm_decisions.jsonl when --run-dir is set')
    parser.add_argument('--period', type=float, default=10)
    args = parser.parse_args()
    if args.period <= 0:
        parser.error('period must be positive')
    if args.think_tokens < 0:
        parser.error('think-tokens cannot be negative')
    if args.run_dir is None and args.log_dir is None and os.environ.get('EPICO_RUN_DIR'):
        args.run_dir = Path(os.environ['EPICO_RUN_DIR'])
    if args.run_dir is not None:
        if not (args.run_dir/'control.sock').is_socket():
            parser.error('specify an active --run-dir or use --log-dir to wait')
        server_log = args.run_dir/'slm-server.log'
    else:
        args.log_dir = args.log_dir or Path('logs')
        args.log_dir.mkdir(parents=True, exist_ok=True)
        # Keep the open llama-server log on the same filesystem for the move on attach.
        with tempfile.NamedTemporaryFile(dir=args.log_dir, prefix='slm-', suffix='.log', delete=False) as tmp:
            server_log = Path(tmp.name)
    if args.endpoint:
        print(f'Connecting to external llama-server at {args.endpoint} ...', file=sys.stderr)
    else:
        print(f'Loading {args.model or "cached Qwen3 0.6B"} ...', file=sys.stderr)
    try:
        with serve(args, server_log) as client:
            run_live(client, args, server_log)
    except KeyboardInterrupt:
        print('Stopped.', file=sys.stderr)


if __name__ == '__main__':
    main()
