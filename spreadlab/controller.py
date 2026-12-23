import asyncio
import contextlib
import logging
import platform
import random
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import docker
from fastapi import WebSocket

from spreadlab.config import Algorithm, RunConfig, SeriesRequest, build_conditions
from spreadlab.results import ResultStore, aggregate, metrics

log = logging.getLogger("spreadlab.controller")


def now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass
class Node:
    node_id: int
    container_id: str
    name: str
    address: tuple[str, int]
    mac: str
    socket: WebSocket | None = None
    report: dict = field(default_factory=dict)
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class DockerFleet:
    def __init__(self, project: str):
        self.project = project
        self.client = docker.from_env()

    def identify(self, hostname: str, port: int) -> Node:
        container = self.client.containers.get(hostname)
        labels = container.labels
        if labels.get("com.docker.compose.project") != self.project:
            raise ValueError("Node does not belong to this lab project")
        if labels.get("com.docker.compose.service") != "node":
            raise ValueError("Only node containers may register")
        node_id = int(labels["com.docker.compose.container-number"]) - 1
        networks = container.attrs["NetworkSettings"]["Networks"]
        network = networks.get(f"{self.project}_lab")
        if not network or not network["IPAddress"] or port != 9000:
            raise ValueError("Node has no lab network address")
        return Node(
            node_id, container.id, container.name, (network["IPAddress"], port), network["MacAddress"]
        )

    def _container(self, container_id):
        container = self.client.containers.get(container_id)
        if (
            container.labels.get("com.docker.compose.project") != self.project
            or container.labels.get("com.docker.compose.service") != "node"
        ):
            raise ValueError("Refusing to operate on a container outside this lab")
        return container

    def stop(self, container_id: str):
        self._container(container_id).stop(timeout=0)

    def start(self, container_id: str):
        self._container(container_id).start()

    def restore_all(self):
        # Also restores nodes killed by an interrupted controller before they can register again.
        containers = self.client.containers.list(
            all=True,
            sparse=True,
            filters={
                "label": [
                    f"com.docker.compose.project={self.project}",
                    "com.docker.compose.service=node",
                ]
            },
        )
        for container in containers:
            if container.status != "running":
                self._container(container.id).start()

    def environment(self) -> dict:
        info = self.client.info()
        return {
            "python": platform.python_version(),
            "docker": info.get("ServerVersion"),
            "kernel": info.get("KernelVersion"),
            "cpu_count": info.get("NCPU"),
            "memory_bytes": info.get("MemTotal"),
            "os": info.get("OperatingSystem"),
        }


class ExperimentManager:
    def __init__(self, fleet: DockerFleet, result_dir: Path):
        self.fleet = fleet
        self.store = ResultStore(result_dir)
        self.nodes: dict[int, Node] = {}
        self.pending: dict[tuple[int, str], asyncio.Future] = {}
        self.changed = asyncio.Event()
        self.cancel = asyncio.Event()
        self.task: asyncio.Task | None = None
        self.current: dict | None = None
        self.series: dict | None = None
        self.expected_offline: set[int] = set()
        self.run_reports: dict[int, dict] = {}
        self.run_error: str | None = None
        self.environment: dict = {}

    async def initialize(self):
        self.store.recover()
        self.environment = await asyncio.to_thread(self.fleet.environment)
        await asyncio.to_thread(self.fleet.restore_all)

    @property
    def busy(self):
        return self.task is not None and not self.task.done()

    async def register(self, websocket: WebSocket, hello: dict) -> Node:
        node = await asyncio.to_thread(self.fleet.identify, hello["hostname"], int(hello["port"]))
        previous = self.nodes.get(node.node_id)
        if previous and previous.socket:
            await previous.socket.close(code=1012)
        node.socket = websocket
        self.nodes[node.node_id] = node
        await websocket.send_json({"type": "welcome", "node_id": node.node_id})
        self.changed.set()
        return node

    def disconnected(self, node: Node):
        if self.nodes.get(node.node_id) is not node:
            return
        node.socket = None
        if (
            self.current
            and self.current["status"] == "running"
            and node.node_id < self.current["config"]["node_count"]
            and node.node_id not in self.expected_offline
        ):
            self.run_error = f"Unexpected control disconnect: node {node.node_id}"
        self.changed.set()

    def receive(self, node: Node, message: dict):
        if message.get("type") == "ack":
            future = self.pending.get((node.node_id, message.get("command_id")))
            if future and not future.done():
                if message.get("ok"):
                    future.set_result(True)
                else:
                    future.set_exception(RuntimeError(message.get("error", "Node command failed")))
        elif message.get("type") == "report":
            node.report = message
            if self.current and message.get("run_id") == self.current["id"]:
                self.run_reports[node.node_id] = message
                if node.node_id == self.current["config"]["source_id"] and message.get("source_started_ns"):
                    self.current["t0_ns"] = message["source_started_ns"]
        self.changed.set()

    async def command(self, node_ids: list[int], action: str, **payload):
        async def send_one(node_id):
            node = self.nodes[node_id]
            if node.socket is None:
                raise RuntimeError(f"Node {node_id} is offline")
            command_id = uuid.uuid4().hex
            future = asyncio.get_running_loop().create_future()
            self.pending[node_id, command_id] = future
            try:
                async with node.send_lock:
                    await node.socket.send_json({"command_id": command_id, "action": action, **payload})
                await asyncio.wait_for(future, timeout=15)
            finally:
                self.pending.pop((node_id, command_id), None)

        responses = await asyncio.gather(*(send_one(i) for i in node_ids), return_exceptions=True)
        errors = [r for r in responses if isinstance(r, BaseException)]
        if errors:
            raise RuntimeError(str(errors[0]))

    def validate_capacity(self, config: RunConfig):
        missing = [i for i in range(config.node_count) if i not in self.nodes]
        if missing:
            raise ValueError(
                f"Need {config.node_count} registered nodes; have {len(self.nodes)}. "
                "Start the pool with make up N=200 or reduce node_count."
            )
        if not set(config.targets()) - set(config.failed_nodes()):
            raise ValueError("No working recipients remain in this multicast group")

    def start_run(self, config: RunConfig) -> dict:
        if self.busy:
            raise RuntimeError("Another experiment or series is already active")
        self.validate_capacity(config)
        self.cancel.clear()
        self.series = None
        record = self._new_run(config)
        self.current = record
        self.task = asyncio.create_task(self._execute(config, record))
        return self.public_run(record)

    def _new_run(self, config: RunConfig, series_id=None, condition="custom") -> dict:
        record = {
            "id": uuid.uuid4().hex,
            "series_id": series_id,
            "condition": condition,
            "status": "queued",
            "created_at": now(),
            "config": config.model_dump(mode="json"),
            "failed_node_ids": config.failed_nodes(),
            "t0_ns": None,
            "timeline": [],
            "reports": {},
            "environment": self.environment,
            "error": None,
            "metrics": metrics(config.model_dump(mode="json"), config.failed_nodes(), {}, None),
        }
        self.store.save("runs", record)
        return record

    async def _wait_ready(self, node_ids: list[int]):
        deadline = time.monotonic() + 120
        while any(i not in self.nodes or self.nodes[i].socket is None for i in node_ids):
            if self.cancel.is_set():
                raise asyncio.CancelledError
            if time.monotonic() > deadline:
                raise RuntimeError("Timed out waiting for containers to register")
            self.changed.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.changed.wait(), 0.5)

    async def _fleet_action(self, node_ids: list[int], action: str):
        semaphore = asyncio.Semaphore(8)

        async def one(node_id):
            async with semaphore:
                await asyncio.to_thread(getattr(self.fleet, action), self.nodes[node_id].container_id)

        outcomes = await asyncio.gather(*(one(i) for i in node_ids), return_exceptions=True)
        errors = [o for o in outcomes if isinstance(o, BaseException)]
        if errors:
            raise RuntimeError(f"Docker {action}: {errors[0]}")

    def _update_metrics(self, record):
        record["metrics"] = metrics(
            record["config"], record["failed_node_ids"], self.run_reports, record["t0_ns"]
        )

    async def _execute(self, config: RunConfig, record: dict) -> dict:
        self.current = record
        self.run_reports = {}
        self.run_error = None
        self.expected_offline = set()
        all_ids = list(range(config.node_count))
        failed = record["failed_node_ids"]
        working = sorted(set(all_ids) - set(failed))
        record["status"] = "preparing"
        self.store.save("runs", record)
        try:
            await asyncio.to_thread(self.fleet.restore_all)
            await self._wait_ready(all_ids)
            if self.cancel.is_set():
                raise asyncio.CancelledError
            peers = {i: self.nodes[i].address for i in all_ids}
            neighbors = [{"ip": self.nodes[i].address[0], "mac": self.nodes[i].mac} for i in all_ids]
            await self.command(
                all_ids,
                "prepare",
                run_id=record["id"],
                config=config.model_dump(mode="json"),
                peers=peers,
                neighbors=neighbors,
            )
            self.expected_offline = set(failed)
            await self._fleet_action(failed, "stop")
            if self.cancel.is_set():
                raise asyncio.CancelledError
            start_ns = time.monotonic_ns() + 1_000_000_000
            await self.command(working, "start", start_ns=start_ns)
            if time.monotonic_ns() >= start_ns:
                raise RuntimeError("Start barrier missed; timing measurements would be invalid")
            record.update(status="running", started_at=now())
            deadline = start_ns / 1e9 + config.duration_s + 8
            last_sample = 0.0
            while True:
                if self.cancel.is_set():
                    raise asyncio.CancelledError
                if self.run_error:
                    raise RuntimeError(self.run_error)
                current_time = time.monotonic()
                self._update_metrics(record)
                if record["metrics"]["counters"]["queue_overflows"]:
                    raise RuntimeError(
                        "Outgoing queue overflow: increase send_rate or reduce fanout/frequency"
                    )
                if current_time - last_sample >= 0.2 and record["t0_ns"]:
                    record["timeline"].append(
                        {
                            "elapsed_ms": max(0, (time.monotonic_ns() - record["t0_ns"]) / 1e6),
                            "coverage": record["metrics"]["coverage"],
                            "counters": dict(record["metrics"]["counters"]),
                        }
                    )
                    last_sample = current_time
                if all(self.run_reports.get(i, {}).get("finished") for i in working):
                    break
                if current_time > deadline:
                    missing = [i for i in working if not self.run_reports.get(i, {}).get("finished")]
                    raise RuntimeError(f"Missing final measurements from nodes: {missing[:12]}")
                self.changed.clear()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self.changed.wait(), 0.1)
            if record["t0_ns"] is None:
                raise RuntimeError("Source did not report the start timestamp")
            if record["metrics"]["counters"]["transport_errors"]:
                raise RuntimeError("Unexpected UDP socket errors; inspect the host network before measuring")
            record["status"] = "completed"
        except asyncio.CancelledError:
            record["status"] = "cancelled"
        except Exception as exc:
            log.exception("Experiment failed")
            record.update(status="error", error=str(exc))
        finally:
            if record["status"] != "completed":
                connected = [i for i in working if i in self.nodes and self.nodes[i].socket]
                with contextlib.suppress(Exception):
                    await self.command(connected, "stop")
            self._update_metrics(record)
            record["reports"] = {str(i): report for i, report in self.run_reports.items()}
            record["ended_at"] = now()
            # Keep failures expected until every stopped container has reconnected.
            try:
                await self._fleet_action(failed, "start")
                restore_deadline = time.monotonic() + 45
                while any(self.nodes[i].socket is None for i in failed):
                    if time.monotonic() > restore_deadline:
                        raise RuntimeError("Failed nodes did not reconnect after restoration")
                    await asyncio.sleep(0.1)
            except Exception as exc:
                record.update(status="error", error=f"Container restoration failed: {exc}")
            self.expected_offline.clear()
            self.store.save("runs", record)
        return record

    def start_series(self, request: SeriesRequest) -> dict:
        if self.busy:
            raise RuntimeError("Another experiment or series is already active")
        self.validate_capacity(request.base)
        self.cancel.clear()
        jobs = []
        for repetition in range(request.repeat_count):
            for condition, base in build_conditions(request.base):
                seed = (request.base.seed + repetition) % (2**31)
                algorithms = list(Algorithm)
                random.Random(seed).shuffle(algorithms)
                for algorithm in algorithms:
                    jobs.append((condition, base.model_copy(update={"algorithm": algorithm, "seed": seed})))
        series = {
            "id": uuid.uuid4().hex,
            "status": "queued",
            "created_at": now(),
            "request": request.model_dump(mode="json"),
            "total": len(jobs),
            "done": 0,
            "run_ids": [],
            "summary": [],
            "environment": self.environment,
            "error": None,
        }
        self.series = series
        self.store.save("series", series)
        self.task = asyncio.create_task(self._execute_series(series, jobs))
        return series

    async def _execute_series(self, series, jobs):
        series["status"] = "running"
        completed = []
        try:
            for condition, config in jobs:
                if self.cancel.is_set():
                    break
                record = self._new_run(config, series["id"], condition)
                series["run_ids"].append(record["id"])
                await self._execute(config, record)
                completed.append(record)
                series["done"] += 1
                series["summary"] = aggregate(completed)
                self.store.save("series", series)
                if record["status"] == "error":
                    raise RuntimeError(record["error"])
                # Only keep the current run's detail in memory during long series.
                completed = [
                    {k: v for k, v in r.items() if k not in ("reports", "timeline")} for r in completed
                ]
            series["status"] = "cancelled" if self.cancel.is_set() else "completed"
        except Exception as exc:
            log.exception("Series failed")
            series.update(status="error", error=str(exc))
        finally:
            series["ended_at"] = now()
            self.store.save("series", series)

    def public_run(self, record):
        public = {k: v for k, v in record.items() if k not in ("reports", "t0_ns")}
        public["elapsed_ms"] = (
            min(record["config"]["duration_s"] * 1000, max(0, (time.monotonic_ns() - record["t0_ns"]) / 1e6))
            if record["t0_ns"]
            else 0
        )
        return public

    def get_run(self, run_id):
        record = (
            self.current if self.current and self.current["id"] == run_id else self.store.load("runs", run_id)
        )
        if record is self.current and self.busy:
            self._update_metrics(record)
        return self.public_run(record) if record else None

    def get_series(self, series_id):
        return (
            self.series
            if self.series and self.series["id"] == series_id
            else self.store.load("series", series_id)
        )

    def state(self):
        return {
            "busy": self.busy,
            "nodes": [
                {"id": i, "name": n.name, "connected": n.socket is not None}
                for i, n in sorted(self.nodes.items())
            ],
            "current": self.get_run(self.current["id"]) if self.current else None,
            "series": self.series,
            "environment": self.environment,
        }

    async def shutdown(self):
        self.cancel.set()
        if self.busy:
            try:
                await asyncio.wait_for(asyncio.shield(self.task), timeout=55)
            except TimeoutError:
                self.task.cancel()
                await asyncio.gather(self.task, return_exceptions=True)
