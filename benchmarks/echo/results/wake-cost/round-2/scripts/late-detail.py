"""late-detail.py RUNS.jsonl: per run (link layout), the steady windows' (from 4 s) median p99 and worst max lateness of
the 1 ms sleeper, wakes moved to another worker, rescues and monitor passes; and fair's light-connection latency."""
import json, os, statistics as st, sys

ORDER = os.environ.get("ORDER", "main Wp WpDp").split()
rs = [json.loads(l) for l in open(sys.argv[1]) if l.startswith("{")]
for case in ("late-4", "long-4"):
    print(f"\n### {case}\n\n| variant | layout | steady p99 µs | steady max µs | moved | rescues | passes |\n|---|---:|---:|---:|---:|---:|---:|")
    for v in ORDER:
        for r in sorted((r for r in rs if r["part"] == "late" and r["case"] == case and r["variant"] == v), key=lambda r: r["seed"]):
            ws = [w for w in r["windows"] if w[0] >= 4.0]
            c = r["counters"]
            print(f"| {v} | s{r['seed']} | {st.median(w[3] for w in ws):,.0f} | {max(w[4] for w in ws):,} | {sum(w[5] for w in ws)} | {c['rescues']} | {c['passes']:,} |")
print("\n### fair-4\n\n| variant | layout | light n | light p50 ms | light p99 ms | busy req/s |\n|---|---:|---:|---:|---:|---:|")
for v in ORDER:
    for r in sorted((r for r in rs if r["part"] == "fair" and r["case"] == "fair-4" and r["variant"] == v), key=lambda r: r["seed"]):
        print(f"| {v} | s{r['seed']} | {r['light_n']} | {r['light_p50_us'] / 1e3:.1f} | {r['light_p99_us'] / 1e3:.1f} | {r['busy_per_second']:,.0f} |")
