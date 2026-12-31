#!/usr/bin/env python3
"""tl.py: the timer-lateness trade-offs study (base-scheduler 0.10.2 design space). Every variant is base-http c9090cf8
(the tint work-diag copy, with a counters reporter and CT_SPIN_US) on a scratch scheduler: v0 (9a9a8d5, no check
within a batch), v1 (0.10.1, a timers-only check every 16 polls), 1a (a check once polls have spent 128 budget units),
1b (B′: every 16 polls and after a poll leaving under half its budget), 1c (hybrid: each poll costs 8 units plus what
it spends, a check per 128), 2-K (a full boundary every K polls: heartbeat, timer pass, inbox, nonblocking driver turn),
2w (that boundary on 1c's trigger at 512), 4-K (a timers-only check every K polls by the cycle counter). Connections are
scoped tasks (B) throughout. Links shuffled by seed s1-s3.

    python3 -I tl.py --part cost|late|fair --round R [--variants v0,v1,...] [--only case,...] [--seeds 1,2,3]

cost: per request or message, perf stat counts (task-clock, user cycles and instructions, kernel instructions,
context switches), throughput, p50/p99, and the scheduler's counters (driver turns, i.e. epoll_wait calls; checks and
boundaries within batches; monitor passes; rescues) and /proc/PID/io read and write syscalls, over the window.
late: hello with CT_SLEEPER (a task sleeping 1 ms at a time; per ~2 s window: wakes, p50, p99, max, and the moved and
stayed split) under h2load --h1 -c 1000 for 20 s: short (-m 16, no handler work) and long (-m 1, a 50 µs handler)
polls, at 1 and 4 workers; with the counters. fair: one light connection at 200 requests/s (its p50/p99/max) beside
1000 busy connections (-m 16), at 1 and 4 workers.

CPUs: SUBJECT_CPUS (1 worker), SUBJECT4_CPUS, LOAD_CPUS, MULTI_LOAD_CPUS. Each record goes to results/runs.jsonl.
Every wait has a deadline; only processes this script starts are signalled."""
import argparse, json, os, select, socket, subprocess, sys, time

p = argparse.ArgumentParser()
p.add_argument("--part", required=True, choices=("cost", "late", "fair"))
p.add_argument("--round", type=int, required=True)
p.add_argument("--variants", default="v0,v1,1a,1b,1c,2-16,2-32,2-61,2-128,2w,4-1,4-4,2u-16,2u-61")
p.add_argument("--only", default="")
p.add_argument("--seeds", default="1,2,3")
p.add_argument("--smoke", action="store_true")
a = p.parse_args()

BIN = os.path.abspath(os.environ.get("BINS", "bins"))
DATA = os.path.abspath("data/1k")
SUBJECT = {1: os.environ.get("SUBJECT_CPUS", "3"), 4: os.environ.get("SUBJECT4_CPUS", "2,3,6,7")}
LOAD = {1: os.environ.get("LOAD_CPUS", "1,2"), 4: os.environ.get("MULTI_LOAD_CPUS", "0,1")}
THREADS = int(os.environ.get("LOAD_THREADS", "2"))
S = 0.2 if a.smoke else 1.0
EVENTS = "task-clock,cycles:u,instructions:u,instructions:k,context-switches"
COUNTERS = ("turns", "checks", "boundaries", "passes", "rescues", "rescued")
os.makedirs("results", exist_ok=True)

# case: (kind, connections, workers, requests, or (size, seconds) for echo)
COST = {}
for w in (1, 4):
    prefix = "" if w == 1 else "four-"
    COST[f"{prefix}hello-1"] = ("hello", 1, w, 60_000)
    COST[f"{prefix}hello-64"] = ("hello", 64, w, 400_000)
    COST[f"{prefix}hello-1000"] = ("hello", 1000, w, 400_000)
    COST[f"{prefix}h2-1k"] = ("h2", 16, w, 200_000)
    COST[f"{prefix}ws-100x20"] = ("ws", 100, w, 20)
    COST[f"{prefix}bc-1024"] = ("bc", 1024, w, 16)
# case: (workers, pipeline depth, handler spin µs, requests per second per connection, 0 for closed loop). The -r
# cases are open loop at roughly 40-50% of the server's capacity: unsaturated.
# hana: saturated, closed loop only.
LATE = {"late-1": (1, 16, 0, 0), "late-4": (4, 16, 0, 0), "long-1": (1, 1, 50, 0), "long-4": (4, 1, 50, 0)}
FAIR = {"fair-1": 1, "fair-4": 4}


def emit(record):
    record.update(round=a.round, load=os.getloadavg()[0], time=time.time())
    line = json.dumps(record)
    print(line, flush=True)
    with open("results/runs.jsonl", "a") as out:
        out.write(line + "\n")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def perf_values(text):
    counts = {}
    for line in text.splitlines():
        fields = line.split(",")
        if len(fields) > 2 and fields[0] not in ("", "<not counted>", "<not supported>"):
            counts[fields[2].replace(":", "_")] = float(fields[0])
    return counts


def percentile(values, q):
    values = sorted(values)
    return values[min(len(values) - 1, int(q * len(values)))] if values else None


class Server:
    def __init__(self, command, env, cpus, address=None):
        self.counters = os.path.abspath(f"results/.counters-{os.getpid()}")
        self.err = os.path.abspath(f"results/.server-{os.getpid()}.err")
        for path in (self.counters, self.err):
            if os.path.exists(path):
                os.unlink(path)
        env = dict(env, TL_COUNTERS_FILE=self.counters)
        self.process = subprocess.Popen(["taskset", "-c", cpus, *command], env=env, text=True,
                                        stdout=subprocess.PIPE, stderr=open(self.err, "w"))
        if address is None:
            ready, _, _ = select.select([self.process.stdout], [], [], 30)
            if not ready:
                self.stop()
                raise RuntimeError(f"server {command} printed no address")
            address = self.process.stdout.readline().strip().removeprefix("READY ")
        else:
            # h2_sink takes its address and prints none: wait until it accepts.
            deadline = time.monotonic() + 10
            host, port = address.rsplit(":", 1)
            while True:
                try:
                    socket.create_connection((host, int(port)), timeout=1).close()
                    break
                except OSError:
                    if time.monotonic() > deadline or self.process.poll() is not None:
                        self.stop()
                        raise RuntimeError(f"server {command} did not listen")
                    time.sleep(0.02)
        self.address = address
        deadline = time.monotonic() + 5
        while not os.path.exists(self.counters):
            if time.monotonic() > deadline:
                self.stop()
                raise RuntimeError("server wrote no counters")
            time.sleep(0.02)

    def read(self):
        """The counters, as fresh as the reporter's 100 ms period allows, and /proc/PID/io's syscall counts."""
        time.sleep(0.15)
        with open(self.counters) as f:
            values = dict(zip(COUNTERS, (int(x) for x in f.read().split())))
        with open(f"/proc/{self.process.pid}/stat") as f:
            fields = f.read().rsplit(")", 1)[1].split()
            # utime and stime, in clock ticks: the server's CPU time, for its utilisation over a window.
            values["cpu_s"] = (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")
        values["wall_s"] = time.monotonic()
        # Involuntary context switches over all the server's threads: preemption by other processes on its CPUs.
        values["nvcsw"] = 0
        for thread in os.listdir(f"/proc/{self.process.pid}/task"):
            try:
                with open(f"/proc/{self.process.pid}/task/{thread}/status") as f:
                    for line in f:
                        if line.startswith("nonvoluntary_ctxt_switches"):
                            values["nvcsw"] += int(line.split()[1])
            except FileNotFoundError:
                pass
        with open(f"/proc/{self.process.pid}/io") as f:
            for line in f:
                key, _, value = line.partition(":")
                if key in ("syscr", "syscw"):
                    values[key] = int(value)
        return values

    def stop(self):
        if self.process.poll() is None:
            self.process.terminate()
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=10)

    def stderr_lines(self, prefix):
        with open(self.err) as f:
            return [l.split() for l in f if l.startswith(prefix)]

    def cleanup(self):
        for path in (self.counters, self.err):
            if os.path.exists(path):
                os.unlink(path)


def delta(before, after):
    return {k: after[k] - before[k] for k in after}


def h2load(args, timeout, load, log=None):
    extra = ["--log-file", log] if log else []
    out = subprocess.run(["taskset", "-c", load, "h2load", *extra, *args], capture_output=True, text=True,
                         timeout=timeout)
    done = seconds = None
    for line in out.stdout.splitlines():
        if line.startswith("requests:"):
            done = int(line.split()[7])
        if line.startswith("finished in"):
            value = line.split()[2].rstrip(",")
            seconds = float(value[:-2]) / 1e3 if value.endswith("ms") else float(value[:-1])
    if done is None or seconds is None:
        raise RuntimeError(f"h2load failed: {out.stdout[-500:]} {out.stderr[-500:]}")
    return done, seconds


def request_times(stdout):
    """h2load's "time for request:" min, max, mean and sd, in µs, or None."""
    for line in stdout.splitlines():
        if line.startswith("time for request:"):
            values = []
            for field in line.split()[3:7]:
                for suffix, scale in (("us", 1), ("ms", 1e3), ("s", 1e6)):
                    if field.endswith(suffix):
                        values.append(float(field[:-len(suffix)]) * scale)
                        break
            return dict(zip(("min_us", "max_us", "mean_us", "sd_us"), values))
    return None


def log_latencies(log, status="200"):
    latencies = []
    with open(log) as f:
        for line in f:
            fields = line.split()
            if len(fields) >= 3 and fields[1] == status:
                latencies.append(int(fields[2]))
    os.unlink(log)
    return latencies


def environment(workers, **extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CT_", "SINK_", "TL_")) and k != "ECHO_BROADCAST"}
    env.update(CT_WORKERS=str(workers), **extra)
    return env


def perf_start(pid):
    perf = subprocess.Popen(["perf", "stat", "-x", ",", "-e", EVENTS, "-p", str(pid)], stderr=subprocess.PIPE, text=True)
    time.sleep(0.1)
    return perf


def perf_stop(perf):
    perf.send_signal(2)
    return perf_values(perf.communicate(timeout=10)[1])


def cost(variant, seed, case):
    kind, connections, workers, n = COST[case]
    cpus, load = SUBJECT[workers], LOAD[workers]
    if kind in ("hello", "h2"):
        if kind == "hello":
            server = Server([f"{BIN}/{variant}-s{seed}-hello", "base-native-spawned"], environment(workers), cpus)
            common = ["--h1", "-c", str(connections), "-t", str(min(THREADS, connections))]
        else:
            address = f"127.0.0.1:{free_port()}"
            server = Server([f"{BIN}/{variant}-s{seed}-h2_sink", address], environment(workers, SINK_SCOPED="1"), cpus,
                            address)
            common = ["-c", str(connections), "-m", "32", "-t", str(THREADS), "-d", DATA]
        url = f"http://{server.address}/"
        n = max(connections, int(n * S))
        log = os.path.abspath(f"results/.h2load-{os.getpid()}.log")
        perf = None
        try:
            h2load([*common, "-n", str(max(connections, n // 5)), url], 120, load)
            before = server.read()
            perf = perf_start(server.process.pid)
            done, seconds = h2load([*common, "-n", str(n), url], 300, load, log)
            counts = perf_stop(perf)
            perf = None
            counters = delta(before, server.read())
        finally:
            if perf is not None and perf.poll() is None:
                perf.kill(); perf.communicate(timeout=10)
            server.stop(); server.cleanup()
        latencies = log_latencies(log)
        unit, count, rate = "request", done, done / seconds
        extra = dict(p50_us=percentile(latencies, 0.5), p99_us=percentile(latencies, 0.99))
    else:
        size = n
        args = ["base-scoped" if kind == "ws" else "base-broadcast-scoped", "127.0.0.1:0"]
        server = Server([f"{BIN}/{variant}-s{seed}-echo-server", *args], environment(workers), cpus)
        window = 3.0 * S
        load_process = None
        try:
            load_env = environment(workers, **({"ECHO_BROADCAST": "1"} if kind == "bc" else {}))
            load_process = subprocess.Popen(["taskset", "-c", load, f"{BIN}/{variant}-s{seed}-echo-load", server.address,
                                             str(size), str(connections), str(window + 1), str(THREADS), "2"],
                                            env=load_env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            deadline = time.monotonic() + 120
            while load_process.stderr.readline().strip() != "measuring":
                if time.monotonic() > deadline or load_process.poll() is not None:
                    raise RuntimeError("echo-load ended before measuring")
            before = server.read()
            perf = subprocess.run(["perf", "stat", "-x", ",", "-e", EVENTS, "-p", str(server.process.pid), "--",
                                   "sleep", str(window)], capture_output=True, text=True, timeout=60)
            counters = delta(before, server.read())
            result = json.loads(load_process.communicate(timeout=120)[0])
        finally:
            if load_process is not None and load_process.poll() is None:
                load_process.kill(); load_process.communicate(timeout=10)
            server.stop(); server.cleanup()
        counts = perf_values(perf.stderr)
        rate = result["messages_per_second"]
        # The counters' window is the perf window plus the reads' 0.3 s; scale them to it.
        unit, count = ("message" if kind == "ws" else "delivery"), rate * window
        counters = {k: v * window / (window + 0.3) for k, v in counters.items()}
        extra = dict(p50_us=result["p50_us"], p99_us=result["p99_us"], p999_us=result["p999_us"])
    record = dict(part="cost", case=case, variant=variant, seed=seed, workers=workers, unit=unit, count=count,
                  per_second=round(rate), totals=counts, counters=counters, **extra)
    record.update({f"{k}_per": v * (1e6 if k == "task-clock" else 1) / count for k, v in counts.items()})
    record.update({f"{k}_per": v / count for k, v in counters.items()})
    return record


def late(variant, seed, case):
    workers, depth, spin, rps = LATE[case]
    env = environment(workers, CT_SLEEPER="1", **({"CT_SPIN_US": str(spin)} if spin else {}))
    server = Server([f"{BIN}/{variant}-s{seed}-hello", "base-native-spawned"], env, SUBJECT[workers])
    seconds = max(4, round(float(os.environ.get("LATE_SECONDS", "20")) * S))
    try:
        time.sleep(0.5)
        before = server.read()
        started = time.monotonic()
        rate = ["--rps", str(rps)] if rps else []
        out = subprocess.run(["taskset", "-c", LOAD[workers], "h2load", "--h1", "-c", "1000", "-m", str(depth), *rate,
                              "-t", str(THREADS), "-D", str(seconds), f"http://{server.address}/"], capture_output=True,
                             text=True, timeout=180)
        ended = time.monotonic()
        counters = delta(before, server.read())
    finally:
        server.stop()
    rate = next((float(l.split()[3]) for l in out.stdout.splitlines() if l.startswith("finished in")), None)
    lines = server.stderr_lines("LATE ")
    handoff = server.stderr_lines("XW ")
    server.cleanup()
    if rate is None:
        raise RuntimeError(f"h2load failed: {out.stdout[-300:]} {out.stderr[-300:]}")
    # Windows of about 2 s from the server's start, about 0.65 s before the load's (the sleep and the counters read);
    # those wholly under load, each with its start in seconds into the load, then n p50 p99 max moved moved_p50
    # moved_p99 stayed_p50 stayed_p99 (µs).
    offset = 0.65
    windows = [[round(2.0 * i - offset, 2)] + [int(x) for x in fields[1:10]] for i, fields in enumerate(lines)
               if 2.0 * i - offset >= 0 and 2.0 * i + 2.0 - offset <= ended - started]
    # The hand-off pinger's windows (hello builds that have it), the same way: start, n, p50, p99, max (µs).
    xw = [[round(2.0 * i - offset, 2)] + [int(x) for x in fields[1:5]] for i, fields in enumerate(handoff)
          if 2.0 * i - offset >= 0 and 2.0 * i + 2.0 - offset <= ended - started]
    return dict(part="late", case=case, variant=variant, seed=seed, workers=workers, depth=depth, spin_us=spin, rps=rps, xw=xw,
                per_second=round(rate), requests=request_times(out.stdout), seconds=ended - started, counters=counters,
                per_second_counters={k: v / (ended - started) for k, v in counters.items()}, windows=windows)


def fair(variant, seed, case):
    workers = FAIR[case]
    server = Server([f"{BIN}/{variant}-s{seed}-hello", "base-native-spawned"], environment(workers), SUBJECT[workers])
    url = f"http://{server.address}/"
    seconds = max(4, round(12 * S))
    log = os.path.abspath(f"results/.light-{os.getpid()}.log")
    busy = None
    try:
        busy = subprocess.Popen(["taskset", "-c", LOAD[workers], "h2load", "--h1", "-c", "1000", "-m", "16", "-t",
                                 str(THREADS), "-D", str(seconds + 2), url], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True)
        time.sleep(2.0)
        before = server.read()
        light = h2load(["--h1", "-c", "1", "-m", "1", "--rps", "200", "-D", str(seconds - 1), url], 120, LOAD[workers], log)
        counters = delta(before, server.read())
        out = busy.communicate(timeout=120)[0]
    finally:
        if busy is not None and busy.poll() is None:
            busy.kill(); busy.communicate(timeout=10)
        server.stop(); server.cleanup()
    latencies = log_latencies(log)
    rate = next((float(l.split()[3]) for l in out.splitlines() if l.startswith("finished in")), None)
    return dict(part="fair", case=case, variant=variant, seed=seed, workers=workers, busy_per_second=rate,
                busy_requests=request_times(out),
                light_n=len(latencies), light_p50_us=percentile(latencies, 0.5), light_p99_us=percentile(latencies, 0.99),
                light_max_us=max(latencies) if latencies else None, counters=counters)


cases = {"cost": COST, "late": LATE, "fair": FAIR}[a.part]
if a.only:
    cases = {k: v for k, v in cases.items() if k in a.only.split(",")}
variants = a.variants.split(",")
if a.round % 2:
    variants.reverse()
seeds = [int(s) for s in a.seeds.split(",")]
seeds = seeds[a.round % len(seeds):] + seeds[:a.round % len(seeds)]
run = {"cost": cost, "late": late, "fair": fair}[a.part]
for seed in seeds:
    for case in cases:
        for variant in variants:
            for attempt in range(3):
                try:
                    emit(run(variant, seed, case))
                    break
                except Exception as error:  # noqa: BLE001 - logged and retried
                    print(f"{a.part} {case} {variant} s{seed} attempt {attempt}: {error!r}", file=sys.stderr, flush=True)
