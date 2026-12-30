"""Ports for servers under test. The system gives none of these to outgoing connections, and no two tests get the same."""
import os, random, socket

EACH = 700  # for every test that run.py starts
FIRST = 10_000  # Linux hands out ports from 32768 on, macOS from 49152 on
mine = int(os.environ.get("TEST_PORTS") or random.randrange(FIRST, 32_000 - EACH))
used = 0


def free_ports(n):
    global used
    ports = []
    for _ in range(EACH):
        port = mine + used % EACH
        used += 1
        with socket.socket() as s:
            try:
                s.bind(("127.0.0.1", port))
            except OSError:
                continue
        ports.append(port)
        if len(ports) == n:
            return ports
    raise OSError("there are no free ports")
