"""Integration checks against a running Docker pool; never touches other projects."""

import argparse
import json
import time
import urllib.error
import urllib.request

from spreadlab.cli import request
from spreadlab.config import Algorithm


def wait_idle(url, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = request(url, "/api/nodes")
        if not state["busy"]:
            return state
        time.sleep(0.2)
    raise AssertionError("Controller did not become idle")


def run(url, config):
    record = request(url, "/api/runs", config)
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        state = request(url, "/api/nodes")
        record = request(url, f"/api/runs/{record['id']}")
        if not state["busy"]:
            assert record["status"] == "completed", record
            print(
                json.dumps(
                    {
                        "algorithm": record["config"]["algorithm"],
                        "nodes": config["node_count"],
                        "coverage": record["metrics"]["coverage"],
                        "t90_ms": record["metrics"]["t90_ms"],
                        "attempted": record["metrics"]["counters"]["attempted"],
                        "failures": len(record["failed_node_ids"]),
                    },
                    ensure_ascii=False,
                ),
                flush=True,
            )
            return record
        time.sleep(0.15)
    raise AssertionError("Run timed out")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, default=10)
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--duration", type=float, default=5)
    args = parser.parse_args()
    base = {"node_count": args.nodes, "duration_s": args.duration}
    for algorithm in Algorithm:
        record = run(args.url, {**base, "algorithm": algorithm.value})
        assert record["metrics"]["coverage"] == 1, record["metrics"]
    record = run(args.url, {**base, "algorithm": "gossip_push", "loss_rate": 1, "duration_s": 0.6})
    assert record["metrics"]["coverage"] == 0
    assert record["metrics"]["t90_ms"] is None
    record = run(args.url, {**base, "algorithm": "gossip_push_pull", "failure_rate": 0.3})
    assert record["metrics"]["coverage"] == 1
    state = wait_idle(args.url)
    assert all(n["connected"] for n in state["nodes"] if n["id"] < args.nodes)
    record = request(args.url, "/api/runs", {**base, "duration_s": 30})
    # Concurrent launches must be rejected, including during preparation.
    req = urllib.request.Request(
        args.url + "/api/runs", data=json.dumps(base).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        urllib.request.urlopen(req)
        raise AssertionError("Concurrent run unexpectedly accepted")
    except urllib.error.HTTPError as error:
        assert error.code == 409
    request(args.url, f"/api/runs/{record['id']}/stop", {})
    wait_idle(args.url)
    assert request(args.url, f"/api/runs/{record['id']}")["status"] == "cancelled"
    print(f"Docker smoke checks passed on {args.nodes} nodes", flush=True)


if __name__ == "__main__":
    main()
