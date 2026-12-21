"""Validate completed Epico poster runs and write one CSV row per attempt."""
import argparse
import bisect
import csv
import json
import math
from pathlib import Path
import statistics


def journal(path):
    if not path.exists():
        return []
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def p99(values):
    return round(sorted(values)[math.ceil(.99 * len(values)) - 1], 3) if values else None


def phases(rows, storm):
    # The dataset source stamps scheduled wall time, so subtracting latency
    # from receipt recovers scheduled arrival in the master's time base.
    before, after, delivered = [], [], []
    for recv, ms, *_ in rows:
        (before if recv - ms / 1000 < storm else after).append(ms)
        if recv >= storm:
            delivered.append(ms)
    return dict(phase1_n=len(before), phase2_n=len(after), phase1_p99_ms=p99(before),
                phase2_p99_ms=p99(after), delivered_after_storm_p99_ms=p99(delivered))


def agent_metrics(ticks, commits):
    calls = [t for t in ticks if 'opencode_s' in t]
    steps = [step for t in calls for step in t.get('usage', [])]
    complete = calls and all(t.get('usage') and not t.get('error') for t in calls)
    tokens = [s.get('tokens') or {} for s in steps]
    costs = [s.get('cost') for s in steps]
    total = sum(costs) if complete and all(isinstance(v, (float, int)) for v in costs) else None
    metrics = dict(opencode_calls=len(calls),
                   opencode_mean_s=round(statistics.mean(t['opencode_s'] for t in calls), 4) if calls else None,
                   usage_steps=len(steps), reported_cost=total,
                   cost_per_commit=total/len(commits) if total and commits else None)
    for name in ('input', 'output', 'reasoning', 'total'):
        values = [t.get(name) for t in tokens]
        metrics[name+'_tokens'] = sum(values) if complete and all(isinstance(v, int) for v in values) else None
    for name in ('read', 'write'):
        values = [(t.get('cache') or {}).get(name) for t in tokens]
        metrics['cache_'+name+'_tokens'] = sum(values) if complete and all(isinstance(v, int) for v in values) else None
    return metrics


def slm_metrics(slm_ticks):
    if not slm_ticks:
        return {}
    decs = [t['decision_ms'] for t in slm_ticks if t.get('decision_ms') is not None]
    rtts = [t['health_rtt_ms'] for t in slm_ticks if t.get('health_rtt_ms') is not None]
    in_tok = sum(t.get('new_tokens', 0) for t in slm_ticks)
    out_tok = sum(t.get('output_tokens', 0) for t in slm_ticks)
    think_tok = sum(t.get('think_tokens', 0) for t in slm_ticks)
    cache_tok = sum(t.get('cached_tokens', 0) for t in slm_ticks)
    return dict(
        input_tokens=in_tok, output_tokens=out_tok, reasoning_tokens=think_tok,
        total_tokens=in_tok + out_tok, cache_read_tokens=cache_tok,
        slm_decision_median_ms=round(statistics.median(decs), 3) if decs else None,
        slm_health_rtt_median_ms=round(statistics.median(rtts), 3) if rtts else None,
    )


def action_metrics(rd, ticks, acts, commits):
    # ctl records the actual submit call. opencode can still be generating
    # its answer after commit. Do not equate full tick latency with actuation.
    submissions = {}
    refused = 0
    for row in journal(rd/'control.jsonl'):
        if json.loads(row['request']).get('cmd') != 'submit':
            continue
        reply = row['response']
        if reply.get('accepted'):
            submissions[reply['action_id']] = row['t_s']
        else:
            refused += 1
    started = {}
    for t in ticks:
        aid = t.get('action_id')
        if aid is None:
            aid = (t.get('reply') or {}).get('action_id')
        if aid is not None:
            started[aid] = t['t_s']
    accepted = {a['action_id']: a['t_s'] for a in acts if a['status'] == 'accepted'}
    ids = [a['action_id'] for a in commits]
    return dict(submit_s=[submissions.get(i) for i in ids], refused_submissions=refused,
                view_to_submit_s=[round(submissions[i] - started[i], 4)
                                  if i in submissions and i in started else None for i in ids],
                switch_ms=[round(1000 * (a['t_s'] - accepted[a['action_id']]), 3)
                           if a['action_id'] in accepted else None for a in commits])


def delayed_pct(summary):
    # Interpolate the sampled CDF on either side of 10 ms as in the original poster.
    xs, ys = summary['cdf_x'], summary['cdf_y']
    if not xs or not ys:
        return None
    i = bisect.bisect_right(xs, 10)
    if i == 0:
        fraction = 0
    elif i == len(xs):
        fraction = ys[-1]
    else:
        fraction = ys[i-1] + (10 - xs[i-1]) * (ys[i] - ys[i-1]) / (xs[i] - xs[i-1])
    return round(100 - fraction * (1 if max(ys) > 1.5 else 100), 3)


def measure(rd, workload, policy):
    s = json.loads((rd/'master_summary.json').read_text())
    logs = journal(rd/'master.jsonl')
    slm_ticks = journal(rd/'slm_decisions.jsonl')
    ticks = slm_ticks if (policy == 'local_slm' or (not (rd/'fuse_agent.jsonl').exists() and slm_ticks)) else journal(rd/'fuse_agent.jsonl')
    c = s['counters']
    fs = workload in ('fs', 'fst', 'fsb', 'reverse')
    if workload == 'reverse':
        chain = ['maple', 'ash', 'elm']
        sequence = ['fuse ash -> elm', 'split ash_elm', 'fuse maple -> ash']
    else:
        chain = ['parse', 'calibrate', 'seal']
        sequence = ['fuse parse -> calibrate', 'split parse_calibrate', 'fuse calibrate -> seal']
    errors = []
    sent = c['source_admitted']
    expected = sent if fs else 2 * sent
    stages = ['ingest', *chain, 'sink'] if fs else [
        'ingest', 'calibrate', 'anomaly_seal', 'check_bounds', 'tag_alert', 'join', 'format', 'sink']
    double = {'ingest', 'join', 'format', 'sink'}
    bad = [name for name in stages if c['per_stage_count'].get(name) !=
           (expected if name in double else sent)]
    if not sent or s['lifecycle']['outcome'] != 'finished' or c['failed']:
        errors.append('incomplete run')
    if any(c[k] != expected for k in ('sink_accepted', 'terminal_arrivals', 'events_received')):
        errors.append('delivery mismatch')
    if bad:
        errors.append('per-stage count mismatch')
    if fs and c['source_dropped']:
        errors.append('dropped source events')
    if not fs:
        counts = [int(l['total_sent']) for l in journal(rd/'loadgen.jsonl') if 'total_sent' in l]
        if not counts or counts[-1] != sent:
            errors.append('load generator count mismatch')
    cpu = [value for _, value in s['resources']['cpu_pct_samples']]
    if not cpu:
        errors.append('missing CPU samples')
    acts = s['actions']
    commits = [a for a in acts if a['status'] == 'committed']
    times = [round(a['t_s'], 4) for a in commits]
    if policy == 'controller' and not any(l['msg'] in ('controller holding', 'controller proposing a morph') for l in logs):
        errors.append('no controller decisions')
    if policy in ('agent_full', 'agent_mech', 'capacity', 'symmetric'):
        if not any(t.get('decision') for t in ticks):
            errors.append('no driver decisions')
        elif ticks[0]['t_s'] > 5 or ticks[-1]['t_s'] < s['duration'] - 25:
            errors.append('partial driver coverage')
    if policy == 'local_slm':
        if not any(t.get('answer') for t in slm_ticks):
            errors.append('no driver decisions')
        elif slm_ticks[0]['t_s'] > 5 or slm_ticks[-1]['t_s'] < s['duration'] - 25:
            errors.append('partial driver coverage')
    if policy in ('oracle', 'ab_only', 'bc_only', 'none'):
        script = sequence[:1] if fs else ['fuse calibrate -> anomaly_seal']
        if policy == 'bc_only' and workload != 'reverse':
            script = sequence[2:]
        if policy == 'oracle' and fs:
            script = sequence
        if [a['action'] for a in commits] != ([] if policy == 'none' else script):
            errors.append('unexpected scripted actions')
    result = dict(errors=errors, duration_s=s['duration'], admitted=sent, delivered=c['events_received'],
                  stage_mismatches=bad, cpu_pct=round(statistics.mean(cpu), 3) if cpu else None,
                  eps=s['throughput']['sustained_eps_warmup_trimmed'], p50_ms=s['p50'], p99_ms=s['p99'],
                  actions=[a['action'] for a in commits], commit_s=times,
                  accepted_s=[round(a['t_s'], 4) for a in acts if a['status'] == 'accepted'],
                  rejected=sum(a['status'] == 'rejected' for a in acts),
                  failed=sum(a['status'] == 'failed' for a in acts),
                  ticks=len(ticks), driver_errors=sum(bool(t.get('error')) for t in ticks))
    result.update(agent_metrics(ticks, commits))
    if slm_ticks:
        result.update(slm_metrics(slm_ticks))
    result.update(action_metrics(rd, ticks, acts, commits))
    result['delayed_gt10ms_pct'] = delayed_pct(s)
    result['first_fuse_s'] = next((round(a['t_s'], 4) for a in commits if a['action'].startswith('fuse ')), None)
    if fs:
        finish = next((l for l in logs if l['msg'] == 'dataset source finished'), None)
        if not finish:
            errors.append('missing source completion timestamp')
            return result
        # elapsed_s has millisecond resolution. Keep the source startup offset.
        storm = finish['ts'] - float(finish['elapsed_s']) - s['test_start_wall'] + 60
        scheduled = next((int(l['rows']) for l in logs if l['msg'].startswith('dataset source loaded')), None)
        if int(finish['sent']) != sent or scheduled != sent:
            errors.append('dataset source count mismatch')
        result.update(phases(s['events']['rows'], storm))
        result['storm_s'] = round(storm, 4)
        result['completed_sequence'] = result['actions'] == sequence and times[0] < storm <= times[1]
        if not result['phase1_n'] or not result['phase2_n']:
            errors.append('missing phase samples')
        for label, action in [('split', sequence[1]), ('second_fusion', sequence[2])]:
            result[label+'_delay_s'] = next((round(a['t_s'] - storm, 4) for a in commits
                                             if a['action'] == action and a['t_s'] >= storm), None)
    return result


def report(root):
    rows = []
    for path in sorted(root.glob('*/*/*/*/run_*/master_summary.json')):
        meta = json.loads((path.parent.parent/'meta.json').read_text())
        result = measure(path.parent, meta['workload'], meta['policy'])
        done = path.parents[2]/'done.json'
        selected = done.exists() and json.loads(done.read_text())['run'] == str(path.parent.relative_to(done.parent))
        rows.append(dict(**meta, run=str(path.parent.relative_to(root)), selected=selected, **result))
    if not rows:
        raise SystemExit('no completed runs')
    with (root/'runs.csv').open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=list(dict.fromkeys(k for row in rows for k in row)))
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v) if isinstance(v, list) else v for k, v in row.items()})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root', type=Path)
    report(parser.parse_args().root)
