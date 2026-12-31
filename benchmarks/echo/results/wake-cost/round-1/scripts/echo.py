#!/usr/bin/env python3
"""echo.py ROUNDS OUT: base-scheduler's echo benchmark as the driver-wakes record ran it (`quick.py echo`: 4 workers,
64-byte messages, 3 s, server on CPUs 0-3, one fixed client, main's, on 4-7), for the wake-cost variants' builds
(bins/echo-VARIANT) and raw Tokio (main's build) as the control, in a random order within each round. Each sample:
requests/s, RTT p50/p99 from the client, and the server's CPU per request (rusage) and user and kernel instructions
per request (perf stat around the server). Every wait has a deadline; only processes this script starts are signalled."""
import json, os, random, select, subprocess, sys, tempfile

ROUNDS, OUT = int(sys.argv[1]), sys.argv[2]
VARIANTS = os.environ.get("VARIANTS", "main D W DW").split()
BACKENDS = os.environ.get("BACKENDS", "native-poll iouring").split()
CONNECTIONS = [int(c) for c in os.environ.get("CONNECTIONS", "1 32 256").split()]
WORKERS, SECONDS, BYTES = 4, 3, 64
BIN = os.path.abspath("bins")
random.seed(20261231)


def sample(build, backend, connections):
    server_binary, client_binary = f"{BIN}/echo-{build}", f"{BIN}/echo-main"
    counters = tempfile.NamedTemporaryFile(dir="results/tmp", delete=False).name
    server = subprocess.Popen(["perf", "stat", "-x", ",", "-e", "instructions:u,instructions:k,context-switches", "-o", counters,
                               "taskset", "-c", ",".join(map(str, range(WORKERS))), server_binary, "server", backend,
                               str(WORKERS), str(connections)], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    try:
        if not select.select([server.stdout], [], [], 30)[0]:
            raise RuntimeError("echo server did not start")
        address = server.stdout.readline().strip()
        client = subprocess.run(["taskset", "-c", "4-7", client_binary, "client", address, "4", str(connections), str(BYTES), "1",
                                 str(SECONDS)], capture_output=True, text=True, timeout=SECONDS + 40)
        if client.returncode:
            raise RuntimeError(f"client failed: {client.stderr[-300:]}")
        deadline_status = None
        for _ in range(300):
            pid, status, usage = os.wait4(server.pid, os.WNOHANG)
            if pid:
                deadline_status = status
                break
            select.select([], [], [], 0.1)
        if deadline_status is None:
            raise RuntimeError("echo server did not exit")
        server.returncode = os.waitstatus_to_exitcode(deadline_status)
        data = json.loads(client.stdout)
        values = {}
        for line in open(counters):
            fields = line.strip().split(",")
            if len(fields) > 2 and fields[0].replace(".", "").isdigit():
                values[fields[2]] = float(fields[0])
        requests = data["requests"]
        return {"requests_per_second": data["requests_per_second"], "rtt_p50_us": data["rtt_p50_us"], "rtt_p99_us": data["rtt_p99_us"],
                "cpu_us_per_request": (usage.ru_utime + usage.ru_stime) / requests * 1e6,
                **{f"{k}_per_request": v / requests for k, v in values.items()}}
    finally:
        if server.poll() is None and server.returncode is None:
            # perf's child, the echo server this script started, first, so that it is not left running.
            try:
                children = open(f"/proc/{server.pid}/task/{server.pid}/children").read().split()
            except OSError:
                children = []
            for child in children:
                try:
                    os.kill(int(child), 9)
                except OSError:
                    pass
            server.kill()
            server.wait(timeout=30)
        os.unlink(counters)


os.makedirs("results/tmp", exist_ok=True)
with open(OUT, "a") as out:
    for round_ in range(ROUNDS):
        for connections in random.sample(CONNECTIONS, len(CONNECTIONS)):
            runs = [(v, b) for v in VARIANTS for b in BACKENDS] + [("main", "tokio")]
            for build, backend in random.sample(runs, len(runs)):
                for attempt in range(2):
                    try:
                        record = sample(build, backend, connections)
                        break
                    except Exception as error:  # noqa: BLE001 - logged and retried once
                        print(f"echo {build} {backend} {connections}c attempt {attempt}: {error!r}", file=sys.stderr, flush=True)
                        record = None
                if record:
                    out.write(json.dumps({"round": round_, "connections": connections, "build": build, "backend": backend, **record}) + "\n")
                    out.flush()
        print(f"echo round {round_ + 1}/{ROUNDS}", file=sys.stderr, flush=True)
