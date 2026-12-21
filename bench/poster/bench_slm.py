"""Measure fixed-length prompt + generation latency with Unsloth's llama-bench."""
import argparse
import csv
from datetime import datetime
import json
import math
from pathlib import Path
import shlex
import statistics
import subprocess

# Name, tokens already in KV, fresh prompt tokens, generated tokens.
CASES = [
    ('uncached', 0, 5300, 30),
    ('cached', 3840, 1450, 30),
    ('compact', 0, 500, 10),
    ('minimal', 0, 250, 5),
]


def summarize(row, case, reps):
    name, depth, prompt, output = case
    if (row['n_depth'], row['n_prompt'], row['n_gen']) != (depth, prompt, output):
        raise ValueError(f'Unexpected benchmark dimensions for {name}')
    ms = sorted(t / 1e6 for t in row['samples_ns'])
    if len(ms) != reps or ms[0] <= 0:
        raise ValueError(f'Invalid samples for {name}')
    return dict(case=name, cached=depth, prompt=prompt, generated=output, reps=reps,
                median_ms=round(statistics.median(ms), 2),
                p95_ms=round(ms[math.ceil(.95 * reps) - 1], 2),
                mean_ms=round(statistics.mean(ms), 2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bench', type=Path, default=Path.home()/'.unsloth/llama.cpp/build/bin/llama-bench')
    parser.add_argument('--model', type=Path, help='local GGUF file, otherwise download Qwen3 0.6B Q8_0')
    parser.add_argument('--reps', type=int, default=30)
    parser.add_argument('--dry-run', action='store_true', help='print commands without downloading or running')
    args = parser.parse_args()
    if args.reps < 1:
        parser.error('--reps must be positive')
    if not args.bench.is_file():
        parser.error(f'Cannot find {args.bench}')
    if args.model and not args.model.is_file():
        parser.error(f'Cannot find {args.model}')
    model = (['-m', str(args.model.resolve())] if args.model else
             ['-hf', 'Qwen/Qwen3-0.6B-GGUF', '-hff', 'Qwen3-0.6B-Q8_0.gguf'])
    root = Path(__file__).resolve().parents[2]/'logs/slm'/datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    if not args.dry_run:
        root.mkdir(parents=True)
        print(f'Results in {root}', flush=True)
        if not args.model:
            print('Using Qwen3 0.6B Q8_0 (downloads about 639 MB on first use).', flush=True)
    for case in CASES:
        name, depth, prompt, output = case
        cmd = [str(args.bench), *model, '-dev', 'MTL0', '-ngl', '99', '-p', '0', '-n', '0',
               '-pg', f'{prompt},{output}', '-d', str(depth), '-r', str(args.reps), '-o', 'json']
        if args.dry_run:
            print(shlex.join(cmd))
            continue
        print(f'Running {name} ({args.reps} repetitions)...', flush=True)
        log = root/f'{name}.log'
        with log.open('w') as err:
            print(shlex.join(cmd), file=err, flush=True)
            result = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=err, text=True)
        (root/f'{name}.json').write_text(result.stdout)
        if result.returncode:
            raise SystemExit(f'Benchmark failed. See {log}\n{log.read_text()[-800:]}')
        row, = json.loads(result.stdout)
        metrics = summarize(row, case, args.reps)
        with (root/'summary.csv').open('a', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(metrics))
            if stream.tell() == 0:
                writer.writeheader()
            writer.writerow(metrics)
        print(f"  median {metrics['median_ms']:.2f} ms    p95 {metrics['p95_ms']:.2f} ms", flush=True)


if __name__ == '__main__':
    main()
