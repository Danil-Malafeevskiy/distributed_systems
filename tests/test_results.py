import csv
import io

import pytest
from pydantic import ValidationError

from spreadlab.config import Algorithm, RunConfig, SeriesRequest, build_conditions
from spreadlab.results import ResultStore, aggregate, metrics, runs_csv


def test_unreachable_live_recipients_remain_in_denominator():
    config = RunConfig(node_count=4).model_dump(mode="json")
    reports = {
        2: {"first_receipt": {"node_id": 2, "from_id": 0, "at_ns": 6_000_000}, "counters": {"received": 1}}
    }
    result = metrics(config, [1], reports, 1_000_000)
    assert result["eligible"] == 2
    assert result["coverage"] == 0.5
    assert result["t90_ms"] is None
    assert result["receipts"][0]["elapsed_ms"] == 5


def test_thresholds_use_ceil_and_exclude_source():
    config = RunConfig(node_count=101).model_dump(mode="json")
    reports = {
        i: {"first_receipt": {"node_id": i, "from_id": 0, "at_ns": i * 1_000_000}} for i in range(1, 101)
    }
    result = metrics(config, [], reports, 0)
    assert result["t90_ms"] == 90
    assert result["t99_ms"] == 99
    assert result["t100_ms"] == 100


def test_failures_are_repeatable_and_never_include_source():
    config = RunConfig(node_count=200, failure_rate=0.3, source_id=5, seed=10)
    assert config.failed_nodes() == config.failed_nodes()
    assert len(config.failed_nodes()) == 59
    assert 5 not in config.failed_nodes()


def test_series_has_seven_unique_conditions_and_shared_baseline():
    base = RunConfig()
    conditions = build_conditions(base)
    assert len(conditions) == 7
    assert {c.node_count for _, c in conditions} == {100, 150, 200}
    assert sum(c.loss_rate == 0 and c.failure_rate == 0 and c.node_count == 200 for _, c in conditions) == 1
    assert SeriesRequest().repeat_count == 3
    assert SeriesRequest(profile="full").repeat_count == 30
    assert base == RunConfig()


def test_invalid_configurations_are_rejected():
    for fields in (
        {"delay_min_ms": 100, "delay_max_ms": 20},
        {"source_id": 200},
        {"recipient_ids": [1]},
        {"algorithm": "multicast", "recipient_ids": [0]},
        {"algorithm": "multicast", "recipient_ids": [2, 2]},
    ):
        with pytest.raises(ValidationError):
            RunConfig(**fields)


def sample_run(run_id, coverage, t90, status="completed"):
    return {
        "id": run_id,
        "condition": "baseline",
        "status": status,
        "config": RunConfig(algorithm=Algorithm.UNICAST).model_dump(mode="json"),
        "metrics": {
            "coverage": coverage,
            "t90_ms": t90,
            "t99_ms": None,
            "t100_ms": None,
            "counters": {"attempted": 199, "sent": 180, "duplicates": 0},
        },
    }


def test_censored_runs_and_infrastructure_errors_are_not_zero_latencies():
    runs = [sample_run("a", 1, 100), sample_run("b", 0.5, None), sample_run("c", 0, None, "error")]
    row = aggregate(runs)[0]
    assert row["t90_ms"] == {"median": 100, "q1": 100, "q3": 100, "reached": 1, "total": 2}
    assert row["coverage"]["median"] == 0.75
    assert row["errors"] == 1
    csv_row = list(csv.DictReader(io.StringIO(runs_csv(runs))))[1]
    assert csv_row["t90_ms"] == ""


def test_cancelled_runs_are_separate_from_infrastructure_errors():
    row = aggregate([sample_run("cancelled", 0, None, "cancelled")])[0]
    assert row["cancelled"] == 1 and row["errors"] == 0
    assert row["coverage"]["median"] is None


def test_result_store_recovers_interrupted_work_and_rejects_path_traversal(tmp_path):
    store = ResultStore(tmp_path)
    store.save("runs", {"id": "abc123", "status": "running", "created_at": "2026-01-01"})
    store.recover()
    assert store.load("runs", "abc123")["status"] == "error"
    assert store.load("runs", "../../etc/passwd") is None
    assert store.list("runs", limit=1)[0]["id"] == "abc123"
