#!/usr/bin/env python3
"""analyze-tl.py RUNS.jsonl...: tl.py tables for the wake-cost variants (main, D, W, DW; changes against main). Adapted from the
timer-lateness study's analyze.py.

cost: per case and variant, medians over seeds (and rounds) of user instructions, user cycles and task-clock per
request or message, throughput, driver turns (epoll_wait calls) per request, checks per request; with the change
against r1 in %. late: per case and variant, over seeds, the median of the windows' p50 and p99 and the worst max, for
the ramp (windows starting before RAMP s) and the steady state (from STEADY s), the moved and stayed p99s, the
fraction of wakes moved, rescues, checks, boundaries and turns a second, and the server's CPU utilisation. fair: the
light connection's p50, p99 and max, the busy throughput and the busy load's worst request."""
import json, os, statistics, sys, collections

args = [a for a in sys.argv[1:] if not a.startswith("--")]
ORDER = os.environ.get("ORDER", "main D W DW").split()
RAMP, STEADY = 2.5, 4.0
records = []
for path in args:
    with open(path) as f:
        records += [json.loads(line) for line in f if line.startswith("{")]


def med(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def fmt(value, digits=0):
    if value is None:
        return "-"
    return f"{value:,.{digits}f}"


def variants_of(rows):
    present = {r["variant"] for r in rows}
    return [v for v in ORDER if v in present] + sorted(present - set(ORDER))


def cost():
    rows = [r for r in records if r["part"] == "cost"]
    if not rows:
        return
    print("## cost (medians over seeds; Δ vs main)\n")
    for case in dict.fromkeys(r["case"] for r in rows):
        group = [r for r in rows if r["case"] == case]
        by = collections.defaultdict(list)
        for r in group:
            by[r["variant"]].append(r)
        base = {k: med([r.get(k) for r in by.get("main", [])]) for k in ("instructions_u_per", "instructions_k_per", "cycles_u_per", "task-clock_per", "per_second", "p99_us")}
        unit = group[0]["unit"]
        print(f"### {case} (per {unit})\n")
        print("| variant | n | user instr | Δ | kernel instr | Δ | task-clock ns | Δ | per s | Δ | p99 µs | Δ | turns/unit | passes/s | cs/unit |")
        print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        for v in variants_of(group):
            rs = by[v]
            vals = {k: med([r.get(k) for r in rs]) for k in ("instructions_u_per", "instructions_k_per", "cycles_u_per", "task-clock_per", "per_second", "turns_per", "p99_us", "context-switches_per")}
            passes = med([r["counters"].get("passes", 0) / r["counters"]["wall_s"] for r in rs if r.get("counters", {}).get("wall_s")])
            d = lambda k: (f"{100 * (vals[k] / base[k] - 1):+.1f}%" if vals[k] and base.get(k) else "-")
            print(f"| {v} | {len(rs)} | {fmt(vals['instructions_u_per'])} | {d('instructions_u_per')} | {fmt(vals['instructions_k_per'])} | {d('instructions_k_per')} | "
                  f"{fmt(vals['task-clock_per'])} | {d('task-clock_per')} | {fmt(vals['per_second'])} | {d('per_second')} | "
                  f"{fmt(vals['p99_us'])} | {d('p99_us')} | {fmt(vals['turns_per'], 4)} | {fmt(passes)} | {fmt(vals['context-switches_per'], 4)} |")
        print()


def late():
    rows = [r for r in records if r["part"] == "late"]
    if not rows:
        return
    print("## lateness of a 1 ms sleeper (µs; medians over seeds of each window's p50/p99, worst max)\n")
    for case in dict.fromkeys(r["case"] for r in rows):
        group = [r for r in rows if r["case"] == case]
        print(f"### {case} (workers {group[0]['workers']}, depth {group[0]['depth']}, spin {group[0]['spin_us']} µs, rps {group[0].get('rps', 0)})\n")
        print("| variant | n | util | ramp p50 | ramp p99 | ramp max | steady p50 | steady p99 | steady max | moved % | moved p99 | stayed p99 | rescues/s | checks/s | turns/s | req/s | busy max ms | xw p50 | xw p99 | xw max |")
        print("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
        by = collections.defaultdict(list)
        for r in group:
            by[r["variant"]].append(r)
        for v in variants_of(group):
            rs = by[v]
            ramp = [w for r in rs for w in r["windows"] if w[0] < RAMP]
            steady = [w for r in rs for w in r["windows"] if w[0] >= STEADY]
            xw = [w for r in rs for w in r.get("xw", []) if w[0] >= STEADY]
            def col(ws, i):
                return med([w[i] for w in ws if w[1] > 0])
            n = sum(w[1] for w in steady)
            moved = sum(w[5] for w in steady)
            moved_p99 = med([w[7] for w in steady if w[5] > 0])
            c = lambda k: med([r["per_second_counters"].get(k) for r in rs])
            util = med([r["counters"]["cpu_s"] / r["counters"]["wall_s"] / r["workers"] for r in rs if "cpu_s" in r["counters"] and r["counters"].get("wall_s")])
            busy = med([(r.get("requests") or {}).get("max_us") for r in rs])
            print(f"| {v} | {len(rs)} | {fmt(util, 2)} | {fmt(col(ramp, 2))} | {fmt(col(ramp, 3))} | {fmt(max([w[4] for w in ramp], default=None))} | "
                  f"{fmt(col(steady, 2))} | {fmt(col(steady, 3))} | {fmt(max([w[4] for w in steady], default=None))} | "
                  f"{fmt(100 * moved / n if n else None, 1)} | {fmt(moved_p99)} | {fmt(col(steady, 9))} | {fmt(c('rescues'))} | {fmt(c('checks'))} | "
                  f"{fmt(c('turns'))} | {fmt(med([r['per_second'] for r in rs]))} | {fmt(busy / 1e3 if busy else None, 1)} | "
                  f"{fmt(med([w[2] for w in xw if w[1] > 0]))} | {fmt(med([w[3] for w in xw if w[1] > 0]))} | {fmt(max([w[4] for w in xw], default=None))} |")
        print()


def fair():
    rows = [r for r in records if r["part"] == "fair"]
    if not rows:
        return
    print("## fairness: one light connection at 200 req/s beside 1000 busy (-m 16)\n")
    for case in dict.fromkeys(r["case"] for r in rows):
        group = [r for r in rows if r["case"] == case]
        print(f"### {case}\n")
        print("| variant | n | light n | light p50 µs | light p99 µs | light max µs | busy req/s | busy max ms | turns/s |")
        print("|---|---|---|---|---|---|---|---|---|")
        by = collections.defaultdict(list)
        for r in group:
            by[r["variant"]].append(r)
        for v in variants_of(group):
            rs = by[v]
            busy = med([(r.get("busy_requests") or {}).get("max_us") for r in rs])
            turns = med([r["counters"]["turns"] / r["counters"]["wall_s"] for r in rs if r["counters"].get("wall_s")])
            print(f"| {v} | {len(rs)} | {fmt(med([r['light_n'] for r in rs]))} | {fmt(med([r['light_p50_us'] for r in rs]))} | "
                  f"{fmt(med([r['light_p99_us'] for r in rs]))} | {fmt(max([r['light_max_us'] or 0 for r in rs]))} | "
                  f"{fmt(med([r['busy_per_second'] for r in rs]))} | {fmt(busy / 1e3 if busy else None, 1)} | {fmt(turns)} |")
        print()


cost()
late()
fair()
