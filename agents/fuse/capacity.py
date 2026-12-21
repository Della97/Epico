"""Capacity-aware baseline using only the topology JSON available to the LLM."""

MIN_GAIN = 1.15


def decide(view):
    """Return one ctl verb and arguments, or an empty tuple to hold, plus a reason."""
    since = view.get('since_last_morph_s')
    if (view.get('morph_in_flight') or view.get('stats_age_s', 3) >= 3
            or (since is not None and since <= 5)):
        return (), 'transition, cooldown or stale telemetry'

    stages = {s['name']: s for s in view['stages']}
    physical = {logical: s for s in stages.values()
                for logical in (s.get('fused_from') or [s['name']])}
    pairs = view['fusible']
    fused = {p['b']: p for p in pairs if p['state'] == 'fused'}
    candidates = []
    for pair in pairs:
        a, b = pair['a'], pair['b']
        dest = stages.get(b)
        if pair.get('illegal_reason') or not dest or not dest['max']:
            continue
        if dest['replicas'] != dest['max'] or dest['queue_depth'] <= dest['queue_up']:
            continue
        work = dest.get('work_us')
        send = dest.get('send_us')
        if not work or send is None or send >= work:
            continue
        # A blocked producer is not the bottleneck. Use logical edge names
        # even when the downstream consumer is currently part of a fusion.
        downstream = [e for e in view['edges'] if e['from'] == b]
        if any(e['to'] not in physical or e['consumer_queue_depth'] > physical[e['to']]['queue_up']
               for e in downstream):
            continue
        if pair['state'] == 'unfused' and a in stages:
            gain = (pair.get('capacity') or {}).get('gain')
            need = stages[a]['max'] + dest['max']
            action = ('fuse', a, b)
        elif pair['state'] == 'unavailable' and a in fused:
            # For (x,a) -> b, estimate the bottleneck after splitting and
            # fusing (a,b). The remaining x must also sustain that rate.
            old = fused[a]
            snap = (old.get('capacity') or {}).get('at_fuse')
            if not snap or not snap['work_a_us'] or not snap['work_b_us']:
                continue
            need = snap['max_b'] + dest['max']
            after = min(snap['max_a'] / snap['work_a_us'], need / (snap['work_b_us'] + work))
            gain = after / (dest['max'] / work)
            action = ('split', old['fused_name'])
        else:
            continue
        if gain is not None and gain >= MIN_GAIN and view['pool']['free'] >= need:
            candidates.append((gain, action, a, b))
    if not candidates:
        return (), 'no saturated downstream stage with sufficient capacity gain'
    gain, action, a, b = max(candidates)
    return action, f'{a}->{b} projected capacity gain {gain:.2f}x, queue {stages[b]["queue_depth"]}'


def submit(view, ctl, dry_run):
    action, reason = decide(view)
    decision = dict(action=action[0] if action else 'hold', target='->'.join(action[1:]) or None,
                    reason=reason, action_id=None)
    if action and not dry_run:
        reply = ctl('submit', *action, '--expect-gen', str(view['generation']))
        if not reply or not reply.get('accepted'):
            return decision, f'submission refused: {reply}'
        decision['action_id'] = reply['action_id']
    return decision, None
