#!/usr/bin/env python3
"""Measures ./tailbird in memory and with --durable, in turns, and writes the medians to bench/results.json.
Needs Go. Takes about a minute. Close other programs first.  bench/run.py [ROUNDS]"""
import collections, json, os, pathlib, platform, socket, statistics, subprocess, sys, tempfile, time

root = pathlib.Path(__file__).resolve().parent.parent
rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 3
MODES = {"memory": ([], 400_000), "durable": (["--durable"], 40_000)}  # flags, messages in the batched load
SAME = 40_000  # messages in the server when its memory is measured

tmp = tempfile.TemporaryDirectory()
loadgen = f"{tmp.name}/loadgen"
subprocess.run(["go", "build", "-o", loadgen, "."], cwd=root / "bench/loadgen", check=True)


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, flags):
        self.port = free_port()
        self.dir = tempfile.mkdtemp(dir=tmp.name)
        start = time.perf_counter()
        self.proc = subprocess.Popen([root / "tailbird", "start", "--port", str(self.port), "--http-port", str(free_port()),
                                      "--data-dir", self.dir, *flags], stdout=subprocess.DEVNULL)
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), 1).close()
                break
            except OSError:
                if self.proc.poll() is not None or time.perf_counter() - start > 10:
                    sys.exit("tailbird did not start")
                time.sleep(0.001)
        self.ready_ms = (time.perf_counter() - start) * 1000

    def __enter__(self): return self

    def __exit__(self, *_):
        self.proc.kill()
        self.proc.wait()

    def rss_mb(self):
        return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(self.proc.pid)])) * 1024 / 1e6

    def load(self, *args):
        out = subprocess.check_output([loadgen, "-broker", f"127.0.0.1:{self.port}", *args], text=True)
        return [json.loads(line) for line in out.splitlines()]


runs = collections.defaultdict(list)
for r in range(rounds):
    for mode, (flags, messages) in MODES.items():
        with Server(flags) as s:
            runs[mode, "ready_ms"].append(s.ready_ms)
            time.sleep(0.5)
            runs[mode, "idle_mb"].append(s.rss_mb())
            for line in s.load("-seconds", "2.5", "-messages", str(messages)):
                for key in ("per_s", "p50_ms", "p99_ms"):
                    if key in line:
                        runs[mode, f"{line['load']}_{key}"].append(line[key])
        with Server(flags) as s:
            s.load("-bulk", "-messages", str(SAME))
            runs[mode, "loaded_mb"].append(s.rss_mb())
        print(f"round {r + 1}, {mode}: done", file=sys.stderr)

results = {"date": time.strftime("%Y-%m-%d"), "rounds": rounds, "system": f"{platform.system()} {platform.machine()}",
           "cores": os.cpu_count(), "program_mb": round((root / "tailbird").stat().st_size / 1e6, 2)}
for mode in MODES:
    results[mode] = {key: float(f"{statistics.median(v):.4g}") for (m, key), v in runs.items() if m == mode}
    for (m, key), v in runs.items():
        if m == mode:
            print(f"{mode:8} {key:18} " + "  ".join(f"{x:12,.2f}" for x in v))
(root / "bench/results.json").write_text(json.dumps(results, indent=2) + "\n")
