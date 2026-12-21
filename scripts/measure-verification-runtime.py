"""Informational timings for one fixed MCP request. Run once per binary on macOS or Linux."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import selectors
import subprocess
import tempfile
import time


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}": round(ordered[math.ceil(p * len(ordered) / 100) - 1], 3)
            for p in (50, 95, 99)}


class Client:
    """One outstanding call at a time, with an absolute deadline per response."""

    def __init__(self, process, selector):
        self.process = process
        self.selector = selector
        self.buffer = b""
        selector.register(process.stdout, selectors.EVENT_READ)

    def send(self, method, params, number=None):
        msg = dict(jsonrpc="2.0", method=method, params=params)
        if number is not None:
            msg["id"] = number
        self.process.stdin.write((json.dumps(msg) + "\n").encode())
        self.process.stdin.flush()
        if number is None:
            return None
        deadline = time.monotonic() + 30
        while True:
            while b"\n" not in self.buffer:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self.selector.select(remaining):
                    raise TimeoutError(method)
                chunk = os.read(self.process.stdout.fileno(), 65536)
                if not chunk:
                    raise RuntimeError(f"server closed during {method}")
                self.buffer += chunk
            line, self.buffer = self.buffer.split(b"\n", 1)
            reply = json.loads(line)
            if reply.get("id") == number:
                return reply["result"]


def session(binary, work, warm):
    cache = work / "cache"
    cache.mkdir()
    env = dict(os.environ, CBM_RUNTIME_DIR=str(work), CBM_CACHE_DIR=str(cache),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(work))
    claim = dict(action="check", language="c", symbol="f",
                 source="int f(int x,int y){if(x>y)return y;return x;}", ensures="result <= x")
    params = dict(name="verify", arguments=claim)
    start = time.perf_counter_ns()
    with subprocess.Popen([str(binary)], cwd=work, env=env, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as proc, selectors.DefaultSelector() as selector:
        try:
            client = Client(proc, selector)
            client.send("initialize", dict(protocolVersion="2025-06-18", capabilities={},
                        clientInfo=dict(name="verification-runtime", version="1")), 0)
            client.send("notifications/initialized", {})
            samples = []
            expected = None
            for number in range(1, warm + 2):
                result = client.send("tools/call", params, number)["structuredContent"]
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if (result.get("verdict") != "PROVEN" or not result.get("certificate")
                        or (expected is not None and result != expected)):
                    raise AssertionError("unexpected proof or non-repeatable response")
                expected = result
                samples.append(elapsed)
                start = time.perf_counter_ns()
            proc.stdin.close()
            if proc.wait(timeout=30):
                raise RuntimeError("server failed at shutdown")
        finally:
            if proc.poll() is None:
                proc.kill()
    return samples, len(expected["certificate"].encode())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("producer", type=Path)
    parser.add_argument("--sessions", type=int, default=10)
    parser.add_argument("--warm", type=int, default=100)
    args = parser.parse_args()
    if args.sessions < 1 or args.warm < 1:
        parser.error("sessions and warm must be positive")
    binary = args.producer.resolve()
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    cold, warm = [], []
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    for _ in range(args.sessions):
        with tempfile.TemporaryDirectory(prefix="hv-", dir="/tmp") as name:
            samples, evidence = session(binary, Path(name).resolve(), args.warm)
        cold.append(samples[0])
        warm.extend(samples[1:])
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu = after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime
    print(json.dumps(dict(timestamp=datetime.now(timezone.utc).isoformat(),
          system=platform.system(), machine=platform.machine(), release=platform.release(),
          binary_sha256=digest, binary_bytes=binary.stat().st_size, fixture="c-min-v1",
          sessions=len(cold), warm_calls=len(warm), certificate_bytes=evidence,
          startup_through_first_result_ms=percentiles(cold), warm_ms=percentiles(warm),
          waited_child_cpu_ms=round(cpu * 1000, 3),
          waited_child_peak_rss_bytes=after.ru_maxrss * (1 if platform.system() == "Darwin" else 1024)),
          indent=2))


if __name__ == "__main__":
    main()
