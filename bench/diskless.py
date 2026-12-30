#!/usr/bin/env python3
"""Measures three servers that keep everything in one bucket, on this machine. Needs Go. Takes about 2 minutes.
Usage: bench/diskless.py TAILBIRD [S0]

The store is a simulated one, in which every request takes as long as in the table below and one connection gets
only so many bytes each second. With the program S0 there is also a real s0. The clients send and read 1 KB
messages for 6 seconds, of which the first aren't counted, and the medians of 3 rounds are printed as JSON lines."""
import json, os, pathlib, statistics, subprocess, sys, tempfile, time

here = pathlib.Path(__file__).resolve().parent
binary, *s0 = [str(pathlib.Path(a).resolve()) for a in sys.argv[1:]]
tmp = tempfile.TemporaryDirectory()
sys.argv = [sys.argv[0], "1", "2", tmp.name, binary]
sys.path.insert(0, str(here.parent / "tests"))
from many_servers_test import Bucket, Node, folder, free_ports, wait_for, listens

STORES = {  # name: ms for each request, MB/s for each connection, --flush-ms
    "slow store": (60, 90, 100),
    "fast store": (8, 150, 10),
}
if s0:
    STORES["s0"] = (0, 0, 10)
LOADS = {"40 MB/s": ["-rate", "40"], "as much as possible": ["-rate", "0"]}


class S0:
    def __init__(self):
        self.url = f"http://127.0.0.1:{(port := free_ports(1)[0])}"
        data = tempfile.mkdtemp(dir=tmp.name)
        self.process = subprocess.Popen([s0[0], "server", "--data", data, "--listen", self.url[7:]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                        env={**os.environ, "MINIO_ROOT_USER": "test", "MINIO_ROOT_PASSWORD": "a test key"})
        wait_for(lambda: listens(port), "s0 doesn't start", 30)
        subprocess.run(["curl", "-sf", "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "test:a test key", "-X", "PUT", self.url + "/box"], check=True)


subprocess.run(["go", "build", "-o", f"{tmp.name}/loadgen", "."], cwd=here / "loadgen", check=True)
runs = {}
for r in range(3):
    for name, (delay, rate, flush) in STORES.items():
        store = S0() if name == "s0" else Bucket()
        nodes = [Node(store, f"{name[:2]}{r}-{i}", flush=flush) for i in range(3)]
        if name != "s0":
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
        if name == "s0":
            store.process.kill()
            store.process.wait()
for (name, load), got in runs.items():
    print(json.dumps({"store": name, "load": load, **{k: round(statistics.median(g[k] for g in got), 1) for k in ("mb_s", "ack_p50", "ack_p99", "end_p50", "end_p99")}}))
