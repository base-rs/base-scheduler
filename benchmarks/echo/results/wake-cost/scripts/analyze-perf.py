# analyze.py OUT: per round trip, from perf.sh's lines: (B - A) / (pairs * n) for each counter; median and range over rounds.
import re, sys, statistics as st, collections
rows = collections.defaultdict(list)
for line in open(sys.argv[1]):
    head, a, b = line.split(' | ')
    f = dict(kv.split('=') for kv in head.split())
    pairs, n = int(f['pairs']), int(f['n'])
    def counters(part):
        wall = float(re.search(r'ns/trip ([\d.]+)', part)[1]); trips_part = part.split(';')[1]
        c = {k: float(v) for k, v in (kv.split('=') for kv in trips_part.split())}
        waits = float(re.search(r'waits/trip ([\d.]+)', part)[1])
        return wall, c, waits
    wa, ca, _ = counters(a); wb, cb, waits = counters(b)
    trips = pairs * n
    per = {k: (cb[k] - ca[k]) / trips for k in ca}
    per['wall_ns'] = wb; per['waits'] = waits
    rows[(f['subject'], pairs)].append(per)
keys = ['instructions:u', 'instructions:k', 'cycles:u', 'cycles:k', 'context-switches', 'waits', 'wall_ns']
print('| subject | pairs | ' + ' | '.join(keys) + ' |'); print('|---|---:|' + '---:|' * len(keys))
for (subject, pairs), rs in sorted(rows.items(), key=lambda kv: (kv[0][1], kv[0][0])):
    cell = lambda k: f"{st.median(r[k] for r in rs):,.1f} ({min(r[k] for r in rs):,.1f}–{max(r[k] for r in rs):,.1f})" if k not in ('context-switches', 'waits') else f"{st.median(r[k] for r in rs):.3f}"
    print(f'| {subject} | {pairs} | ' + ' | '.join(cell(k) for k in keys) + ' |')
