"""Render one fuse-split repetition from a campaign's runs.csv."""
import argparse
import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import Patch

LABELS = {'none': 'No intervention', 'ab_only': 'Scripted fuse only',
          'controller': 'Built-in controller', 'agent_full': 'LLM with rules',
          'agent_mech': 'LLM with mechanics', 'capacity': 'Capacity heuristic',
          'oracle': 'Hindsight schedule'}
REVERSE_LABELS = {'none': 'No intervention', 'bc_only': 'Scripted fuse only',
                  'capacity': 'Frozen heuristic', 'agent_mech': 'LLM with mechanics',
                  'symmetric': 'Symmetric heuristic', 'oracle': 'Hindsight schedule'}
INK, LIGHT, FIRST, SECOND = '#15333c', '#dce4e9', '#3879bc', '#087967'
COLORS = {'split parse_calibrate': LIGHT, 'fuse parse -> calibrate': FIRST,
          'fuse calibrate -> seal': SECOND}


def plot(root, rep, workload='fs'):
    reverse = workload == 'reverse'
    labels = REVERSE_LABELS if reverse else LABELS
    colors = {'split ash_elm': LIGHT, 'fuse ash -> elm': FIRST,
              'fuse maple -> ash': SECOND} if reverse else COLORS
    title_text = ('When the bottleneck moves upstream from elm to maple' if reverse
                  else 'When the bottleneck moves from calibrate to seal')
    pairs = ('ash + elm', 'maple + ash') if reverse else ('parse + calibrate', 'calibrate + seal')
    with (root/'runs.csv').open() as f:
        rows = {r['policy']: r for r in csv.DictReader(f) if r['workload'] == workload
                and r['selected'] == 'True' and r['rep'] == str(rep) and not json.loads(r['errors'])}
    if not rows:
        raise SystemExit('no validated fuse-split runs for this repetition')
    fig, (timeline, bars) = plt.subplots(1, 2, figsize=(12, 5.7), width_ratios=(1.65, 1))
    fig.subplots_adjust(left=.18, right=.965, top=.76, bottom=.22, wspace=.12)
    fig.text(.028, .91, title_text,
             color=INK, fontsize=19, weight='bold')
    fig.text(.028, .845, 'Fuse-split pilot   /   One run per policy   /   Lower latency is better',
             color='#526b77', fontsize=11)
    order = [k for k in labels if k in rows]
    for i, policy in enumerate(order):
        row = rows[policy]
        offset = float(row['storm_s']) - 60
        start, color = 0, LIGHT
        for action, t in zip(json.loads(row['actions']), json.loads(row['commit_s'])):
            end = t - offset
            timeline.barh(i, end-start, left=start, color=color, height=.54)
            color, start = colors[action], end
        timeline.barh(i, float(row['duration_s'])-offset-start, left=start, color=color, height=.54)
        p99 = float(row['phase2_p99_ms']) / 1000
        bars.barh(i, p99, height=.54, color=SECOND if color == SECOND else '#647d8b')
        bars.text(p99+.4, i, f'{p99:.2f}', va='center', color=INK, fontsize=10, weight='bold')
    timeline.set_yticks(range(len(order)), [labels[k] for k in order])
    timeline.axvline(60, color='#bb4b11', lw=1.8, ls='--')
    timeline.set_xticks([0, 30, 60, 90, 120, 150])
    timeline.set_xlim(0, max(150, max(float(r['duration_s']) for r in rows.values())))
    bars.set_yticks([])
    bars.set_xlim(0, max(25, max(float(r['phase2_p99_ms'])/1000 for r in rows.values())+4))
    for ax, title in [(timeline, 'Active topology over time (s)'), (bars, 'Phase 2 p99 latency (s)')]:
        ax.set_ylim(len(rows)-.5, -.5)
        ax.set_title(title, loc='left', fontsize=12, weight='bold', color=INK, pad=10)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, pad=7, colors=INK)
        ax.set_axisbelow(True)
        ax.grid(axis='x', color='#e7edf1')
    handles = [Patch(color=c, label=l) for c, l in [(LIGHT, 'Separate stages'),
               (FIRST, pairs[0]), (SECOND, pairs[1])]]
    handles.append(plt.Line2D([0], [0], color='#bb4b11', ls='--', label='Workload change at 60 s'))
    fig.legend(handles=handles, loc='lower left', bbox_to_anchor=(.166, .062), ncol=4, frameon=False)
    fig.text(.18, .026, 'Transitions shown at commit. Phase 2 includes events scheduled from 60 s onward.',
             color='#526b77', fontsize=9)
    prefix = 'fuse-split-reverse' if reverse else 'fuse-split'
    fig.savefig(root/f'{prefix}-rep{rep}.png', dpi=160)
    plt.close(fig)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    parser.add_argument('--rep', type=int, default=1)
    parser.add_argument('--workload', choices=['fs', 'reverse'], default='fs')
    args = parser.parse_args()
    plot(args.root, args.rep, args.workload)
