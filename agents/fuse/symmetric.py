"""Extend the frozen capacity policy to also lend replicas upstream."""
import capacity


def decide(view):
    # Preserve the original choice whenever it already has a viable action.
    action, reason = capacity.decide(view)
    since = view.get('since_last_morph_s')
    if (action or view.get('morph_in_flight') or view.get('stats_age_s', 3) >= 3
            or (since is not None and since <= 5)):
        return action, reason

    stages = {s['name']: s for s in view['stages']}
    physical = {name: s for s in stages.values()
                for name in (s.get('fused_from') or [s['name']])}
    fused = {p['a']: p for p in view['fusible'] if p['state'] == 'fused'}
    candidates = []
    for pair in view['fusible']:
        a, b = pair['a'], pair['b']
        src = stages.get(a)
        if pair.get('illegal_reason') or not src or not src['max']:
            continue
        if src['replicas'] != src['max'] or src['queue_depth'] <= src['queue_up']:
            continue
        work, send = src.get('work_us'), src.get('send_us')
        if not work or send is None or send >= work:
            continue
        downstream = [e for e in view['edges'] if e['from'] == a]
        if any(e['to'] not in physical or e['consumer_queue_depth'] is None
               or e['consumer_queue_depth'] > physical[e['to']]['queue_up'] for e in downstream):
            continue

        if pair['state'] == 'unfused' and b in stages:
            need = src['max'] + stages[b]['max']
            gain = (pair.get('capacity') or {}).get('gain')
            candidate = ('fuse', a, b)
        elif pair['state'] == 'unavailable' and b in fused:
            # a -> (b,c) can become (a,b) -> c. Bound the new throughput
            # by c's standalone capacity using measurements saved at fusion.
            old = fused[b]
            snap = (old.get('capacity') or {}).get('at_fuse')
            if not snap or not snap['work_a_us'] or not snap['work_b_us']:
                continue
            need = src['max'] + snap['max_a']
            after = min(need / (work + snap['work_a_us']), snap['max_b'] / snap['work_b_us'])
            gain = after / (src['max'] / work)
            candidate = ('split', old['fused_name'])
        else:
            continue
        if gain is not None and gain >= capacity.MIN_GAIN and view['pool']['free'] >= need:
            candidates.append((gain, candidate, a, b))
    if not candidates:
        return (), 'no qualifying gain in either direction'
    gain, action, a, b = max(candidates)
    return action, f'{a}->{b} projected capacity gain {gain:.2f}x, upstream queue {stages[a]["queue_depth"]}'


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
