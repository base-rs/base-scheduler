#!/usr/bin/env python3
"""analyze-rest.py RESULTS_DIR: the wake-2a tables besides tl.py's: echo (echo.jsonl), broadcast (broadcast.txt) and
system calls (sysc.txt). Medians over rounds, with the range; changes against main of the same backend and case, as the
median of the per-round changes, and the rounds that improved."""
import collections, json, os, re, statistics as st, sys

D = sys.argv[1]
ORDER = os.environ.get("ORDER", "main D W DW").split()
fmt = lambda v, d=1: "-" if v is None else f"{v:,.{d}f}"
rng = lambda vs, d=1: f"{fmt(st.median(vs), d)} ({fmt(min(vs), d)}–{fmt(max(vs), d)})"


def echo():
    path = f"{D}/echo.jsonl"
    if not os.path.exists(path):
        return
    rows = [json.loads(l) for l in open(path)]
    print("## echo (base-scheduler benchmarks/echo, 4 workers, 64 B, 3 s; server CPUs 0-3)\n")
    metrics = [("requests_per_second", "req/s", 0, +1), ("cpu_us_per_request", "CPU µs/req", 3, -1),
               ("instructions:u_per_request", "user instr/req", 0, -1), ("instructions:k_per_request", "kernel instr/req", 0, -1),
               ("rtt_p99_us", "RTT p99 µs", 0, -1)]
    for connections in sorted({r["connections"] for r in rows}):
        print(f"### {connections} connections\n")
        print("| backend | build | n | " + " | ".join(f"{m[1]} | Δ (better)" for m in metrics) + " | RTT p50 µs |")
        print("|---|---|---|" + "---|---|" * len(metrics) + "---|")
        for backend in dict.fromkeys(r["backend"] for r in rows):
            for build in ORDER:
                rs = [r for r in rows if r["connections"] == connections and r["backend"] == backend and r["build"] == build]
                if not rs:
                    continue
                base = {r["round"]: r for r in rows if r["connections"] == connections and r["backend"] == backend and r["build"] == "main"}
                cells = []
                for key, _, digits, sign in metrics:
                    values = [r[key] for r in rs if key in r]
                    if not values:
                        cells += ["-", "-"]
                        continue
                    changes = [100 * (r[key] / base[r["round"]][key] - 1) for r in rs if r["round"] in base and key in r and base[r["round"]].get(key)]
                    better = sum(1 for c in changes if c * sign > 0)
                    delta = "-" if build == "main" or not changes else f"{st.median(changes):+.1f}% ({better}/{len(changes)})"
                    cells += [rng(values, digits), delta]
                p50 = [r["rtt_p50_us"] for r in rs]
                print(f"| {backend} | {build} | {len(rs)} | " + " | ".join(cells) + f" | {fmt(st.median(p50), 0)} |")
        print()


def broadcast():
    path = f"{D}/broadcast.txt"
    if not os.path.exists(path):
        return
    runs = collections.defaultdict(dict)
    for line in open(path):
        head, out, counters = line.split(" | ")
        r = int(re.search(r"round=(\d+)", head)[1])
        variant = re.search(r"variant=(\w+)", head)[1]
        m = int(re.search(r"messages=(\d+)", head)[1])
        case = re.match(r"(\w+)\s+size\s+(\d+) recipients (\d+) workers (\d+) burst\s+(\d+)", out)
        key = (case[1], variant, int(case[2]), int(case[5]))
        c = {k: float(v) for k, v in (kv.split("=") for kv in counters.split())}
        runs[(key, r)][m] = (float(re.search(r"ns/delivery\s+([\d.]+)", out)[1]), float(re.search(r"parks/delivery ([\d.]+)", out)[1]), c, int(case[3]))
    rows = collections.defaultdict(list)
    for (key, r), d in runs.items():
        if 1024 not in d or 2048 not in d:
            continue
        ns, parks, c2, recipients = d[2048]
        _, _, c1, _ = d[1024]
        deliveries = 1024 * recipients
        rows[key].append(dict(round=r, ns=ns, parks=parks, iu=(c2["instructions:u"] - c1["instructions:u"]) / deliveries,
                              ik=(c2["instructions:k"] - c1["instructions:k"]) / deliveries,
                              cs=(c2["context-switches"] - c1["context-switches"]) / deliveries * 1000))
    print("## broadcast (the cross-worker agent's prototype, unchanged; 4 workers, CPUs 0-3, 1,024 recipients; per delivery)\n")
    print("| case | variant | size | burst | ns/delivery | Δ vs main (better) | parks/delivery | user instr | kernel instr | cs per 1k |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for key in sorted(rows, key=lambda k: (k[2], k[3], k[0] != "native", ORDER.index(k[1]) if k[1] in ORDER else 9)):
        rs = rows[key]
        base = {x["round"]: x for x in rows.get(("native", "main", key[2], key[3]), [])}
        changes = [100 * (x["ns"] / base[x["round"]]["ns"] - 1) for x in rs if x["round"] in base]
        delta = "-" if key[1] == "main" or key[0] != "native" or not changes else f"{st.median(changes):+.1f}% ({sum(c < 0 for c in changes)}/{len(changes)})"
        print(f"| {key[0]} | {key[1]} | {key[2]} | {key[3]} | {rng([x['ns'] for x in rs])} | {delta} | {rng([x['parks'] for x in rs], 3)} | "
              f"{rng([x['iu'] for x in rs], 0)} | {rng([x['ik'] for x in rs], 0)} | {rng([x['cs'] for x in rs], 2)} |")
    print()


def sysc():
    path = f"{D}/sysc.txt"
    if not os.path.exists(path):
        return
    print("## system calls per round trip (LD_PRELOAD counter; diagnostic, untimed)\n")
    print("| subject | pairs | futex wait | futex wake | blocking epoll_wait | epoll poll (timeout 0) | eventfd write | read | sched_yield |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for line in open(path):
        m = re.match(r"(\S+) pairs=(\d+) trips=(\d+) (.*)", line)
        subject, pairs, trips, rest = m.groups()
        c = {k: int(v) for k, v in (kv.split("=") for kv in rest.split())}
        f = lambda k: f"{c[k] / int(trips):.3f}"
        print(f"| {subject} | {pairs} | {f('futex_wait')} | {f('futex_wake')} | {f('epoll_wait')} | {f('epoll_poll')} | {f('write')} | {f('read')} | {f('sched_yield')} |")
    print()


sysc()
broadcast()
echo()
