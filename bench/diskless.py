#!/usr/bin/env python3
"""Measures three servers that keep everything in one bucket, on this machine. Needs Go. Takes about 4 minutes.
Usage: bench/diskless.py TAILBIRD [S0]

The store is a simulated one, in which every request takes as long as in the table below and one connection gets
only so many bytes each second. With the program S0 there is also a real s0, alone and as three
machines that each keep a copy, all of them on this computer. The clients send and read 1 KB
messages for 6 seconds, of which the first aren't counted, and the medians of 3 rounds are printed as JSON lines."""
import json, os, pathlib, shutil, statistics, subprocess, sys, tempfile, time, types

here = pathlib.Path(__file__).resolve().parent
binary, *s0 = [str(pathlib.Path(a).resolve()) for a in sys.argv[1:]]
tmp = tempfile.TemporaryDirectory()
sys.argv = [sys.argv[0], "1", "2", tmp.name, binary]
sys.path.insert(0, str(here.parent / "tests"))
from many_servers_test import Bucket, Node, folder, free_ports, wait_for

STORES = {  # name: ms for each request, MB/s for each connection, --flush-ms
    "slow store": (60, 90, 100),
    "fast store": (8, 150, 10),
}
if s0:
    STORES["s0"] = STORES["s0, three machines"] = (0, 0, 0)
LOADS = {"40 MB/s": ["-rate", "40"], "as much as possible": ["-rate", "0"]}


class S0:
    def __init__(self, machines):
        ports, inside = free_ports(machines), free_ports(machines)
        everyone = ",".join(f"m{i}=127.0.0.1:{p}" for i, p in enumerate(inside))
        self.urls, self.processes = [f"http://127.0.0.1:{p}" for p in ports], []
        self.folders = [tempfile.mkdtemp(dir=tmp.name) for _ in ports]
        for i, url in enumerate(self.urls):
            cluster = ["--internal", f"127.0.0.1:{inside[i]}", "--name", f"m{i}", "--bootstrap", everyone] if machines > 1 else []
            self.processes.append(subprocess.Popen(
                [s0[0], "server", "--data", self.folders[i], "--listen", url[7:], *cluster], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                env={**os.environ, "MINIO_ROOT_USER": "test", "MINIO_ROOT_PASSWORD": "a test key", "S0_BOOTSTRAP_SECRET": "only for this benchmark, on one computer"}))
        ask = ["curl", "-sf", "-o", "/dev/null", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "test:a test key"]
        wait_for(lambda: subprocess.run([*ask, "-X", "PUT", self.urls[0] + "/box"]).returncode == 0, "s0 doesn't start", 40)
        wait_for(lambda: all(subprocess.run([*ask, u + "/box?list-type=2"]).returncode == 0 for u in self.urls), "a machine of s0 doesn't start", 40)

    def at(self, i):
        """What server i of tailbird talks to."""
        return types.SimpleNamespace(url=self.urls[i % len(self.urls)])


subprocess.run(["go", "build", "-o", f"{tmp.name}/loadgen", "."], cwd=here / "loadgen", check=True)
runs = {}
for r in range(3):
    for name, (delay, rate, flush) in STORES.items():
        real = name.startswith("s0")
        store = S0(3 if "three" in name else 1) if real else Bucket()
        nodes = [Node(store.at(i) if real else store, f"{len(name)}-{r}-{i}", flush=flush, uploads=4096) for i in range(3)]
        if not real:
            store.delay, store.rate = delay / 1000, rate * 1e6
        for load, flags in LOADS.items():
            out = subprocess.run([f"{tmp.name}/loadgen", "-broker", ",".join(f"127.0.0.1:{n.port}" for n in nodes), "-seconds", "6", *flags, "stream"],
                                 capture_output=True, text=True, check=True).stdout
            got = json.loads(out)
            assert got["failed"] == 0 and got["read"] == got["sent"], got
            runs.setdefault((name, load), []).append(got)
        for n in nodes:
            n.process.kill()
            n.process.wait()
        # what is left behind would slow down the next round: gigabytes in memory or on the disk
        if real:
            for p in store.processes:
                p.kill()
                p.wait()
            for d in store.folders:
                shutil.rmtree(d)
        else:
            store.server.shutdown()
            store.objects.clear()
        time.sleep(2)
for (name, load), got in runs.items():
    print(json.dumps({"store": name, "load": load, **{k: round(statistics.median(g[k] for g in got), 1) for k in ("mb_s", "ack_p50", "ack_p99", "end_p50", "end_p99")}}))
