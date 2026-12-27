"""Run one sequential, resumable policy campaign. See README.md."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import re
import signal
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
EPICO = ROOT / 'target/release/epico'
AGENTS = ROOT / 'agents/fuse'
REVERSE = ['none', 'bc_only', 'oracle', 'capacity', 'symmetric', 'agent_mech']
PROMPTS = {'agent_full': 'PROMPT.md', 'agent_mech': 'PROMPT_mechanics.md'}
M100 = {'low': 'pipeline_low.yaml', 'normal': 'pipeline.yaml', 'overload': 'pipeline_overload.yaml'}
POLICIES = ['none', 'ab_only', 'oracle', 'controller', 'capacity', *PROMPTS]
# fst: fuse-split with replica caps scaled for a many-core server (pipeline_titanic.yaml).
# Static arms: ab_only keeps parse_calibrate, bc_only keeps calibrate_seal.
FST = ['none', 'ab_only', 'bc_only', 'oracle', 'capacity', 'symmetric']
# fsb: full replica budget, best static caps (examples/fuse-split-budget, made by size.py).
# Fusing calibrate -> seal is the arm that pools the two anti-correlated peaks.
# none_warm: unfused with every stage booted at min = max (no reactive scaling).
FSB = ['none', 'none_warm', 'bc_only', 'capacity', 'symmetric']
FS_WORKLOADS = ('fs', 'fst', 'fsb', 'reverse')
ALL_POLICIES = sorted({*POLICIES, *REVERSE, *FST, *FSB, 'local_slm'})
FST_MORPHS = {
    'ab_only': [(5.0, 'fuse: parse -> calibrate')],
    'bc_only': [(5.0, 'fuse: calibrate -> seal')],
    'oracle': [(5.0, 'fuse: parse -> calibrate'), (61.0, 'split: parse_calibrate'),
               (62.0, 'fuse: calibrate -> seal')],
}


def config(workload, policy, rate=None):
    fs = workload in FS_WORKLOADS
    directory = {'reverse': 'fuse-split-reverse', 'fs': 'fuse-split', 'fst': 'fuse-split', 'fsb': 'fuse-split-budget'}.get(workload, 'm100-telemetry')
    base = ROOT / 'examples' / directory
    name = ('pipeline_' + policy if policy in ('ab_only', 'oracle') else 'pipeline') + '.yaml'
    if workload in ('reverse', 'fst', 'fsb'):
        name = 'pipeline_titanic.yaml' if workload == 'fst' else 'pipeline.yaml'
    text = (base / (name if fs else M100[workload])).read_text()
    if workload == 'fsb' and policy == 'none_warm':
        text, n = re.subn(r'min: \d+, max: (\d+)', r'min: \1, max: \1', text)
        if n != 5:
            raise ValueError('none_warm expects five scaling lines')
    if workload == 'fsb' and policy == 'bc_only':
        text += '\nmorphs:\n  - { at_s: 1.0, fuse: calibrate -> seal }\n'
    if workload == 'fst' and policy in FST_MORPHS:
        text += '\nmorphs:\n' + ''.join(f'  - {{ at_s: {t}, {m} }}\n' for t, m in FST_MORPHS[policy])
    if rate is not None:
        # Rate sweep: data generated with `gen_data.py --base RATE --out data_RATE`
        # (fsb: `size.py --cores N --rate RATE`).
        text, n = re.subn(r'^  rate: \d+$', f'  rate: {rate}', text, flags=re.M)
        if not fs or n != 1:
            raise ValueError('--rate only applies to the fuse-split workloads')
        text = text.replace(': ./data/', f': ./data_{rate}/')
    if workload == 'reverse':
        text = text.replace('src: ../fuse-split/', f'src: {base.parent}/fuse-split/')
        if policy in ('bc_only', 'oracle'):
            text += '\nmorphs:\n  - { at_s: 5.0, fuse: ash -> elm }\n'
        if policy == 'oracle':
            text += '  - { at_s: 61.0, split: ash_elm }\n  - { at_s: 62.0, fuse: maple -> ash }\n'
    # These checked-in configs use relative stage and data paths. The generated
    # config lives next to the logs, so resolve them against the original YAML.
    for folder in ('stages', 'data' if rate is None else f'data_{rate}'):
        text = text.replace(f': ./{folder}/', f': {base / folder}/')
    key = 'resource_sample_interval_ms: 0'
    if text.count(key) != 1:
        raise ValueError('check resource sampler configuration')
    text = text.replace(key, 'resource_sample_interval_ms: 1000')
    if policy == 'controller':
        text += '\ncontroller: { enabled: true, period_s: 10.0 }\n'
    if not fs and policy == 'oracle':
        text += '\nmorphs:\n  - { at_s: 1.0, fuse: calibrate -> anomaly_seal }\n'
    return text


def plan(workloads, reps, seed, policies):
    rng = random.Random(seed)
    include_slm = bool(policies and 'local_slm' in policies)
    for rep in range(1, reps + 1):
        for workload in workloads:
            arms = [p for p in POLICIES if workload == 'fs' or p != 'ab_only']
            if workload == 'reverse':
                arms = REVERSE.copy()
            if workload == 'fst':
                arms = FST.copy()
            if workload == 'fsb':
                arms = FSB.copy()
            if include_slm:
                arms.append('local_slm')
            rng.shuffle(arms)
            for policy in arms:
                if not policies or policy in policies:
                    yield workload, policy, rep


def stop(process):
    if process and process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(5)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def launch(folder, policy, args):
    cmd = [EPICO, 'run', '--config', folder/'input.yaml', '--project-root', ROOT,
           '--log-dir', folder, '--raw-logs']
    env = dict(os.environ, EPICO_FUSE_IMPL='chain')
    env.pop('CARGO_TARGET_DIR', None)
    runtime = driver = None
    with (folder/'epico.out').open('w') as log, (folder/'driver.out').open('w') as out:
        try:
            runtime = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=log,
                                       stderr=subprocess.STDOUT, start_new_session=True)
            if policy in PROMPTS or policy in ('capacity', 'symmetric', 'local_slm'):
                deadline = time.monotonic() + 180
                while runtime.poll() is None and time.monotonic() < deadline:
                    sock = next(folder.glob('run_*/control.sock'), None)
                    if sock and sock.is_socket():
                        break
                    time.sleep(.1)
                else:
                    raise RuntimeError(f'no control socket, see {log.name}')
                if policy == 'local_slm':
                    cmd = [sys.executable, AGENTS/'local_slm.py', '--epico', EPICO,
                           '--run-dir', sock.parent, '--period', '10', '--apply', '--journal',
                           '--prompt', args.slm_prompt, '--think-tokens', str(args.slm_think_tokens)]
                    if args.slm_canonical:
                        cmd.append('--canonical')
                    if args.slm_endpoint:
                        cmd += ['--endpoint', args.slm_endpoint]
                    elif args.slm_model:
                        cmd += ['--model', str(args.slm_model)]
                else:
                    cmd = [sys.executable, AGENTS/'loop.py', '--epico', EPICO,
                           '--run-dir', sock.parent, '--period', '10']
                    if policy in ('capacity', 'symmetric'):
                        cmd += ['--' + policy]
                    else:
                        cmd += ['--provider', 'openai', '--model', args.model, '--prompt', AGENTS/PROMPTS[policy]]
                driver = subprocess.Popen(cmd, cwd=ROOT, env=env, stdout=out,
                                          stderr=subprocess.STDOUT, start_new_session=True)
            if runtime.wait(timeout=600):
                raise RuntimeError(f'epico failed, see {log.name}')
            if driver and driver.wait(timeout=200):
                raise RuntimeError(f'driver failed, see {out.name}')
        finally:
            stop(driver)
            stop(runtime)
    paths = list(folder.glob('run_*/master_summary.json'))
    if len(paths) != 1:
        raise RuntimeError(f'missing or ambiguous summary in {folder}')
    return paths[0].parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', type=Path, required=True)
    parser.add_argument('--workloads', nargs='+', choices=['fs', 'fst', 'fsb', 'reverse', *M100], default=['fs'])
    parser.add_argument('--rate', type=int, help='fuse-split phase-1 rate for a capacity sweep (needs data_RATE)')
    parser.add_argument('--policies', nargs='+', choices=ALL_POLICIES)
    parser.add_argument('--reps', type=int, default=1)
    parser.add_argument('--seed', type=int, default=74)
    parser.add_argument('--model', default='gpt-6.1-terra#medium')
    parser.add_argument('--slm-endpoint', default=os.environ.get('EPICO_SLM_ENDPOINT'),
                        help='forwarded llama-server socket or host:port for local_slm policy')
    parser.add_argument('--slm-model', type=Path, help='local GGUF path when spawning llama-server directly')
    parser.add_argument('--slm-prompt', default='two-step-examples')
    parser.add_argument('--slm-canonical', action='store_true')
    parser.add_argument('--slm-think-tokens', type=int, default=0)
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    root = args.out.resolve()
    if args.reps < 1:
        parser.error('reps must be positive')
    for workload, policy, rep in plan(args.workloads, args.reps, args.seed, args.policies):
        dest = root/workload/policy/str(rep)
        print(time.strftime('%H:%M:%S'), workload, policy, rep, flush=True)
        text = config(workload, policy, args.rate)
        if args.dry_run:
            continue
        meta = dict(workload=workload, policy=policy, rep=rep, seed=args.seed,
                    model=args.model if policy in PROMPTS else None,
                    config_sha256=hashlib.sha256(text.encode()).hexdigest())
        if args.rate is not None:
            meta['rate'] = args.rate
        if policy == 'local_slm':
            meta['slm'] = dict(endpoint=args.slm_endpoint,
                               model=str(args.slm_model) if args.slm_model else None,
                               prompt=args.slm_prompt, canonical=args.slm_canonical,
                               think_tokens=args.slm_think_tokens)
        if (dest/'done.json').exists():
            if json.loads((dest/'done.json').read_text())['meta'] != meta:
                raise RuntimeError(f'campaign settings changed in {dest}')
            print('  already complete', flush=True)
            continue
        folder = dest/str(1 + len(list(dest.glob('[0-9]*'))))
        if len(os.fsencode(folder/'run_20261220_123456/control.sock')) >= 104:
            parser.error('use a shorter --out path for the Unix socket')
        folder.mkdir(parents=True)
        (folder/'input.yaml').write_text(text)
        (folder/'meta.json').write_text(json.dumps(meta, indent=2))
        rd = launch(folder, policy, args)
        from report import measure
        result = measure(rd, workload, policy)
        print(json.dumps(result), flush=True)
        if result['errors']:
            raise RuntimeError(f'validation failed for {rd}')
        temp = dest/'done.tmp'
        temp.write_text(json.dumps(dict(meta=meta, run=str(rd.relative_to(dest))), indent=2))
        temp.replace(dest/'done.json')


if __name__ == '__main__':
    main()
