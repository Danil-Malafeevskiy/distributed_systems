import argparse
import json
import time
import urllib.error
import urllib.request
from pathlib import Path


def request(base: str, path: str, payload=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(base + path, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        raise SystemExit(f"HTTP {exc.code}: {exc.read().decode()}") from exc


def main():
    parser = argparse.ArgumentParser(description="Run reproducible SpreadLab experiments")
    parser.add_argument("command", choices=["experiments", "wait"])
    parser.add_argument("--url", default="http://localhost:8000")
    parser.add_argument("--profile", choices=["quick", "full"], default="quick")
    parser.add_argument("--nodes", type=int, default=200)
    parser.add_argument("--duration", type=float, default=10)
    parser.add_argument("--repeats", type=int)
    parser.add_argument("--id")
    parser.add_argument("--output", type=Path, default=Path("results/exports"))
    args = parser.parse_args()
    if args.command == "wait":
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            try:
                state = request(args.url, "/api/nodes")
                ids = {n["id"] for n in state["nodes"] if n["connected"]}
                if all(i in ids for i in range(args.nodes)):
                    print(f"Ready: {args.nodes} nodes", flush=True)
                    return
            except (OSError, SystemExit):
                pass
            time.sleep(1)
        raise SystemExit("Nodes did not become ready in 180 seconds")
    series = request(
        args.url,
        "/api/series",
        {
            "profile": args.profile,
            "repeats": args.repeats,
            "base": {"node_count": args.nodes, "duration_s": args.duration},
        },
    )
    series_id = series["id"]
    print(f"Series {series_id}: {series['total']} runs", flush=True)
    previous = None
    try:
        while series["status"] in ("queued", "running"):
            if series["done"] != previous:
                print(f"{series['done']}/{series['total']} completed", flush=True)
                previous = series["done"]
            time.sleep(1)
            series = request(args.url, f"/api/series/{series_id}")
    except KeyboardInterrupt:
        request(args.url, f"/api/series/{series_id}/stop", {})
        raise SystemExit("Stopping series; container restoration continues on the controller") from None
    args.output.mkdir(parents=True, exist_ok=True)
    for extension, endpoint in (
        ("csv", "export?format=csv"),
        ("json", "export?format=json"),
        ("html", "report"),
    ):
        with urllib.request.urlopen(f"{args.url}/api/series/{series_id}/{endpoint}", timeout=60) as response:
            (args.output / f"{series_id}.{extension}").write_bytes(response.read())
    print(f"{series['status']}: {args.output / series_id}.[csv,json,html]", flush=True)
    if series["status"] != "completed":
        raise SystemExit(series.get("error") or series["status"])


if __name__ == "__main__":
    main()
