import csv
import io
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path

from spreadlab.engine import COUNTERS


def metrics(config: dict, failed: list[int], reports: dict[int, dict], t0_ns: int | None) -> dict:
    targets = config.get("recipient_ids")
    if targets is None:
        targets = [i for i in range(config["node_count"]) if i != config["source_id"]]
    eligible = set(targets) - set(failed)
    receipts = []
    for node_id in sorted(eligible):
        receipt = reports.get(node_id, {}).get("first_receipt")
        if receipt and t0_ns is not None:
            elapsed_ms = (receipt["at_ns"] - t0_ns) / 1e6
            if 0 <= elapsed_ms <= config["duration_s"] * 1000:
                receipts.append({**receipt, "elapsed_ms": elapsed_ms})
    receipts.sort(key=lambda r: (r["elapsed_ms"], r["node_id"]))
    times = [r["elapsed_ms"] for r in receipts]
    thresholds = {}
    for percent in (90, 99, 100):
        needed = math.ceil(len(eligible) * percent / 100)
        thresholds[f"t{percent}_ms"] = times[needed - 1] if needed and len(times) >= needed else None
    counters = {
        key: sum(report.get("counters", {}).get(key, 0) for report in reports.values())
        for key in (*COUNTERS, "expired", "pending", "in_flight")
    }
    return {
        "eligible": len(eligible),
        "delivered": len(receipts),
        "coverage": len(receipts) / len(eligible) if eligible else 0,
        **thresholds,
        "counters": counters,
        "receipts": receipts,
    }


def aggregate(runs: list[dict]) -> list[dict]:
    groups = defaultdict(list)
    for run in runs:
        groups[(run.get("condition", "custom"), run["config"]["algorithm"])].append(run)
    result = []
    for (condition, algorithm), group in sorted(groups.items()):
        completed = [r for r in group if r["status"] == "completed"]
        row = {
            "condition": condition,
            "algorithm": algorithm,
            "runs": len(group),
            "completed": len(completed),
            "errors": sum(r["status"] == "error" for r in group),
            "cancelled": sum(r["status"] == "cancelled" for r in group),
        }
        for field in ("coverage", "t90_ms", "t99_ms", "t100_ms", "attempted", "sent", "duplicates"):
            values = []
            for run in completed:
                value = run["metrics"].get(field, run["metrics"]["counters"].get(field))
                if value is not None:
                    values.append(value)
            quartiles = statistics.quantiles(values, n=4, method="inclusive") if len(values) > 1 else None
            row[field] = {
                "median": statistics.median(values) if values else None,
                "q1": quartiles[0] if quartiles else (values[0] if values else None),
                "q3": quartiles[2] if quartiles else (values[0] if values else None),
                "reached": len(values),
                "total": len(completed),
            }
        result.append(row)
    return result


def runs_csv(runs: list[dict]) -> str:
    output = io.StringIO(newline="")
    fields = [
        "id",
        "series_id",
        "condition",
        "status",
        "algorithm",
        "node_count",
        "seed",
        "loss_rate",
        "failure_rate",
        "duration_s",
        "delay_min_ms",
        "delay_max_ms",
        "send_rate",
        "gossip_interval_ms",
        "fanout",
        "eligible",
        "delivered",
        "coverage",
        "t90_ms",
        "t99_ms",
        "t100_ms",
        *COUNTERS,
        "expired",
        "pending",
        "error",
    ]
    writer = csv.DictWriter(output, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for run in runs:
        m = run.get("metrics", {})
        writer.writerow({**run, **run["config"], **m, **m.get("counters", {})})
    return output.getvalue()


class ResultStore:
    def __init__(self, root: Path):
        self.root = root
        for kind in ("runs", "series"):
            (root / kind).mkdir(parents=True, exist_ok=True)

    def save(self, kind: str, record: dict):
        path = self.root / kind / f"{record['id']}.json"
        temporary = path.with_suffix(".tmp")
        temporary.write_text(json.dumps(record, ensure_ascii=False, allow_nan=False), encoding="utf-8")
        temporary.replace(path)

    def load(self, kind: str, record_id: str) -> dict | None:
        if not record_id.replace("-", "").isalnum():
            return None
        path = self.root / kind / f"{record_id}.json"
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None

    def list(self, kind: str, limit: int | None = None) -> list[dict]:
        records = []
        paths = sorted((self.root / kind).glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
        for path in paths[:limit]:
            try:
                records.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, ValueError):
                continue
        return sorted(records, key=lambda r: r.get("created_at", ""), reverse=True)

    def recover(self):
        for kind in ("runs", "series"):
            for record in self.list(kind):
                if record["status"] in ("preparing", "running", "queued", "restoring"):
                    record.update(status="error", error="Controller restarted before the job finished")
                    self.save(kind, record)
