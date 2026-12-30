#!/usr/bin/env python3
"""Compares tailbird, Kafka and Redpanda in containers, in turns, and writes the medians to bench/results.json.
Needs Docker with 6 cores and 6 GB, Go, and a Linux build of tailbird for the same processor. Takes about 6 minutes.
Usage: bench/run.py TAILBIRD [ROUNDS [SYSTEM...]]   with SYSTEMs, such as tailbird, only those run and nothing is written"""
import collections, json, os, pathlib, statistics, subprocess, sys, tempfile, time

here = pathlib.Path(__file__).resolve().parent
binary, rounds = pathlib.Path(sys.argv[1]).resolve(), int(sys.argv[2]) if len(sys.argv) > 2 else 3
only = sys.argv[3:]
KAFKA, REDPANDA, BASE = "apache/kafka:4.4.0", "redpandadata/redpanda:v26.2.2", "debian:trixie-slim"
IP, NET, SERVER, LOAD = "10.213.7.2", "tailbird-bench", "tailbird-bench-server", "tailbird-bench-load"
LIMITS = ["--cpuset-cpus", "0,1", "--memory", "4g"]
KAFKA_ENV = {
    "NODE_ID": 1, "PROCESS_ROLES": "broker,controller", "LISTENERS": "PLAINTEXT://:9092,CONTROLLER://:9093",
    "ADVERTISED_LISTENERS": f"PLAINTEXT://{IP}:9092", "CONTROLLER_LISTENER_NAMES": "CONTROLLER",
    "LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT", "CONTROLLER_QUORUM_VOTERS": "1@localhost:9093",
    "OFFSETS_TOPIC_REPLICATION_FACTOR": 1, "TRANSACTION_STATE_LOG_REPLICATION_FACTOR": 1, "TRANSACTION_STATE_LOG_MIN_ISR": 1,
}


def tailbird(*flags):
    return ["-v", f"{binary}:/tailbird:ro", "-v", "/data", BASE, "/tailbird", "start", "--host", IP, "--data-dir", "/data", *flags]


def kafka(**env):
    return [x for k, v in {**KAFKA_ENV, **env}.items() for x in ("-e", f"KAFKA_{k}={v}")] + ["-v", "/tmp/kraft-combined-logs", KAFKA]


# The image comes in developer mode, which never syncs and answers from a cache. Both are turned off here.
redpanda = [REDPANDA, "redpanda", "start", "--smp", "2", "--memory", "3G", "--reserve-memory", "0M", "--node-id", "0", "--check=false",
            "--unsafe-bypass-fsync=false", "--set", "redpanda.developer_mode=false", "--set", "redpanda.write_caching_default=false",
            "--kafka-addr", "0.0.0.0:9092", "--advertise-kafka-addr", f"{IP}:9092"]
SYSTEMS = {  # group, system: container, acks, messages in the batched load
    ("fast", "tailbird"): (tailbird(), "leader", 300_000),
    ("fast", "kafka"): (kafka(), "leader", 300_000),
    ("fast", "redpanda"): (redpanda, "leader", 300_000),
    ("synced", "tailbird"): (tailbird("--durable"), "leader", 60_000),
    ("synced", "kafka"): (kafka(LOG_FLUSH_INTERVAL_MESSAGES=1), "leader", 60_000),
    ("synced", "redpanda"): (redpanda, "all", 60_000),  # with acks=all Redpanda syncs before it answers
}


def docker(*args, **kw):
    return subprocess.run(["docker", *map(str, args)], check=True, capture_output=True, text=True, **kw).stdout


def clean():
    subprocess.run(["docker", "rm", "-fv", SERVER, LOAD], capture_output=True)
    subprocess.run(["docker", "network", "rm", NET], capture_output=True)


def load(acks, *args):
    p = subprocess.run(["docker", "exec", LOAD, "/loadgen", "-broker", f"{IP}:9092", "-acks", acks, *map(str, args)], capture_output=True, text=True)
    if p.returncode:
        sys.exit(p.stderr + subprocess.run(["docker", "logs", "--tail", "20", SERVER], capture_output=True, text=True).stderr)
    return p.stdout


def rss_mb():
    """The memory of the server's processes, without the disk cache."""
    out = docker("run", "--rm", "--pid", f"container:{SERVER}", BASE, "sh", "-c", "for p in /proc/[0-9]*; do [ $p = /proc/$$ ] || grep VmRSS $p/status; done; true")
    return sum(int(line.split()[1]) for line in out.splitlines()) * 1024 / 1e6


runs, tmp = collections.defaultdict(list), tempfile.TemporaryDirectory()
arch = docker("version", "--format", "{{.Server.Arch}}").strip()
subprocess.run(["go", "build", "-o", f"{tmp.name}/loadgen", "."], cwd=here / "loadgen", check=True,
               env={**os.environ, "GOOS": "linux", "GOARCH": arch, "CGO_ENABLED": "0"})
clean()
try:
    docker("network", "create", "--subnet", "10.213.7.0/24", NET)
    docker("run", "-d", "--name", LOAD, "--network", NET, "--ip", "10.213.7.3", "--cpuset-cpus", "2-5",
           "-v", f"{tmp.name}/loadgen:/loadgen:ro", BASE, "sleep", "infinity")
    for r in range(rounds):
        for system, (args, acks, messages) in SYSTEMS.items():
            if only and system[1] not in only:
                continue
            put = lambda key, value: runs[system, key].append(value)
            waiting = subprocess.Popen(["docker", "exec", LOAD, "/loadgen", "-broker", f"{IP}:9092", "wait"], stdout=subprocess.DEVNULL)
            time.sleep(0.3)
            docker("run", "-d", "--name", SERVER, "--network", NET, "--ip", IP, *LIMITS, *args)
            waiting.communicate(timeout=60)
            time.sleep(1)
            put("idle_mb", rss_mb())
            load(acks, "-messages", 40_000, "hold")
            put("loaded_mb", rss_mb())
            load(acks, "-messages", messages, "warm")
            for line in map(json.loads, load(acks, "-messages", messages, "run").splitlines()):
                for key in ("per_s", "p50_ms", "p99_ms"):
                    if key in line:
                        put(f"{line['load']}_{key}", line[key])
            docker("rm", "-fv", SERVER)
            print(f"round {r + 1}: {' '.join(system)}", file=sys.stderr)
finally:
    clean()

results = {"date": time.strftime("%Y-%m-%d"), "rounds": rounds, "kafka": KAFKA, "redpanda": REDPANDA, "fast": {}, "synced": {}}
for ((group, system), key), v in runs.items():
    results[group].setdefault(system, {})[key] = float(f"{statistics.median(v):.4g}")
    print(f"{group:7} {system:9} {key:18}" + "".join(f"{x:14,.2f}" for x in v))
if rounds > 1 and not only:
    (here / "results.json").write_text(json.dumps(results, indent=2) + "\n")
