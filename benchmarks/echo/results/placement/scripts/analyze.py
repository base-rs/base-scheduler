import json, statistics as st, sys, re
def load(p): return [json.loads(l) for l in open(p)]
def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs)-1, int(len(xs)*q))] if xs else None
def summarise(r):
    s = r['seconds']; steady = [x for x in s if x['t'] >= 10]; ramp = [x for x in s if x['t'] < 10]
    hot = st.mean(sum(x['hot']) for x in steady)
    hot_min = st.mean(min(x['hot']) for x in steady); hot_max = st.mean(max(x['hot']) for x in steady)
    # per-worker light: medians over steady seconds of each worker's p50/p99; report worst worker and best
    ws = {}
    for x in steady:
        for i, w in enumerate(x['light_by_worker']):
            if w and w[0] > 0: ws.setdefault(i, []).append(w)
    lw = {i: (st.median(v[1] for v in vals), st.median(v[2] for v in vals)) for i, vals in ws.items()}
    worst = max(lw.values(), key=lambda v: v[0]) if lw else (None, None)
    best = min(lw.values(), key=lambda v: v[0]) if lw else (None, None)
    light_p50 = st.median(x['light_p50_us'] for x in steady); light_p99 = st.median(x['light_p99_us'] for x in steady)
    ramp_p99 = max(x['light_p99_us'] for x in ramp) if ramp else None
    perf = r['perf']; msgs = sum(sum(x['hot']) for x in s) + sum(x['light_n'] for x in s)
    frac = (len(s) - 2) / len(s)  # perf covered SECONDS-2
    ipm = perf.get('instructions:u', 0) / (msgs * frac) if msgs else None
    cpm = perf.get('cycles:u', 0) / (msgs * frac) if msgs else None
    kpm = perf.get('instructions:k', 0) / (msgs * frac) if msgs else None
    reh = [int(re.search(r'rehomed (\d+)', l)[1]) for l in r['rebalance']]
    busy = [list(map(float, re.search(r'busy \[([^\]]*)\]', l)[1].split())) for l in r['rebalance']]
    rehomed = reh[-1] if reh else 0
    # rehomes after the first 10 s
    reh_steady = (reh[-1] - reh[9]) / max(1, len(reh) - 10) if len(reh) > 10 else None
    first = next((i for i, x in enumerate(s) if max(x['hot']) < 1.6 * min(x['hot'])), None)
    return dict(name=r['name'], hot=hot, hot_min=hot_min, hot_max=hot_max, light_p50=light_p50, light_p99=light_p99,
                worst=worst, best=best, ramp_p99=ramp_p99, ipm=ipm, cpm=cpm, kpm=kpm, rehomed=rehomed,
                reh_steady=reh_steady, moves=r['summary']['hot_moves'], cs=perf.get('context-switches', 0)/len(s),
                busy=[round(st.mean(b[i] for b in busy[10:]), 2) for i in range(4)] if len(busy) > 10 else None,
                balanced_at=first)
if __name__ == '__main__':
    for p in sys.argv[1:]:
        print(f'## {p}')
        print('| run | hot msg/s | hot min..max per conn | light p50 / p99 µs | worst worker p50 / p99 | best worker p50 | ramp p99 | instr/msg u | cycles/msg u | instr/msg k | rehomes (total, /s steady) | hot moves (WHO?) | busy | cs/s |')
        print('|' + '---|' * 14)
        for r in load(p):
            x = summarise(r); f = lambda v, d=0: '-' if v is None else f'{v:,.{d}f}'
            print(f"| {x['name']} | {f(x['hot'])} | {f(x['hot_min'])}..{f(x['hot_max'])} | {f(x['light_p50'],1)} / {f(x['light_p99'])} | {f(x['worst'][0],1)} / {f(x['worst'][1])} | {f(x['best'][0],1)} | {f(x['ramp_p99'])} | {f(x['ipm'])} | {f(x['cpm'])} | {f(x['kpm'])} | {x['rehomed']}, {f(x['reh_steady'],2)} | {x['moves']} | {x['busy']} | {f(x['cs'])} |")
