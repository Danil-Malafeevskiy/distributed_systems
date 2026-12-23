"""The data plane. This module has no Docker or web-server dependencies."""

import asyncio
import json
import random
import socket
import time
from collections.abc import Callable
from typing import Any

from spreadlab.config import Algorithm, RunConfig

COUNTERS = (
    "enqueued",
    "attempted",
    "sent",
    "dropped",
    "received",
    "duplicates",
    "send_errors",
    "transport_errors",
    "queue_overflows",
)
MAX_OUTBOUND_QUEUE = 10000
PAYLOAD = {"feature_enabled": False, "revision": 1}


class DatagramReceiver(asyncio.DatagramProtocol):
    def __init__(self, engine: "NodeEngine"):
        self.engine = engine

    def datagram_received(self, data: bytes, addr: tuple[str, int]):
        self.engine.receive(data, addr)

    def error_received(self, exc):
        if self.engine.running:
            self.engine.counters["transport_errors"] += 1


class NodeEngine:
    def __init__(self, node_id: int, changed: Callable[[], None] | None = None):
        self.node_id = node_id
        self.changed = changed or (lambda: None)
        self.transport: asyncio.DatagramTransport | None = None
        self.run_id: str | None = None
        self.config: RunConfig | None = None
        self.peers: dict[int, tuple[str, int]] = {}
        self.version = 0
        self.running = False
        self.finished = False
        self.first_receipt: dict[str, Any] | None = None
        self.source_started_ns: int | None = None
        self.counters = dict.fromkeys(COUNTERS, 0)
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=MAX_OUTBOUND_QUEUE)
        self.tasks: set[asyncio.Task] = set()
        self.lifecycle: asyncio.Task | None = None
        self.deadline_ns = 0
        self.children: list[int] = []

    async def open(self, host: str = "0.0.0.0", port: int = 9000):
        udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
        udp_socket.setblocking(False)
        udp_socket.bind((host, port))
        transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: DatagramReceiver(self), sock=udp_socket
        )
        self.transport = transport
        return transport.get_extra_info("sockname")

    async def prepare(self, run_id: str, config: RunConfig, peers: dict[int, tuple[str, int]]):
        await self.stop()
        self.run_id, self.config, self.peers = run_id, config, peers
        self.version = 0
        self.running = self.finished = False
        self.first_receipt = self.source_started_ns = None
        self.counters = dict.fromkeys(COUNTERS, 0)
        self.queue = asyncio.Queue(maxsize=MAX_OUTBOUND_QUEUE)
        # Separate streams prevent gossip choices from consuming loss/delay draws.
        node_seed = config.seed * 1000003 + self.node_id * 997
        self.loss_rng = random.Random(node_seed + 11)
        self.delay_rng = random.Random(node_seed + 23)
        self.gossip_rng = random.Random(node_seed + 37)
        tree = [config.source_id, *config.targets()]
        self.children = []
        if self.node_id in tree:
            index = tree.index(self.node_id)
            offset = config.tree_fanout * index + 1
            self.children = tree[offset : offset + config.tree_fanout]
        self.changed()

    def start(self, start_ns: int):
        if self.config is None or self.lifecycle is not None:
            raise RuntimeError("Node must be prepared before start")
        self.lifecycle = asyncio.create_task(self._lifecycle(start_ns))

    def _spawn(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def _lifecycle(self, start_ns: int):
        try:
            await asyncio.sleep(max(0, (start_ns - time.monotonic_ns()) / 1e9))
            self.deadline_ns = start_ns + int(self.config.duration_s * 1e9)
            self.running = True
            self._spawn(self._transmit())
            if self.node_id == self.config.source_id:
                self.version = 1
                self.source_started_ns = time.monotonic_ns()
                self._forward(None)
                self.changed()
            if self.config.algorithm in (Algorithm.GOSSIP_PUSH, Algorithm.GOSSIP_PUSH_PULL):
                self._spawn(self._gossip())
            await asyncio.sleep(max(0, (self.deadline_ns - time.monotonic_ns()) / 1e9))
        finally:
            self.running = False
            await self._cancel_children()
            self.finished = True
            self.changed()

    async def _cancel_children(self):
        children = list(self.tasks)
        for task in children:
            task.cancel()
        if children:
            await asyncio.gather(*children, return_exceptions=True)
        self.tasks.clear()

    async def stop(self):
        self.running = False
        if self.lifecycle is not None:
            self.lifecycle.cancel()
            await asyncio.gather(self.lifecycle, return_exceptions=True)
            self.lifecycle = None
        await self._cancel_children()
        if self.run_id is not None:
            self.finished = True
            self.changed()

    async def close(self):
        await self.stop()
        if self.transport:
            self.transport.close()

    def send(self, recipient: int, kind: str = "data"):
        if not self.running or recipient == self.node_id:
            return
        if self.queue.full():
            self.counters["queue_overflows"] += 1
            return
        packet = {
            "run_id": self.run_id,
            "kind": kind,
            "sender": self.node_id,
            "version": self.version,
            "payload": PAYLOAD if self.version else None,
        }
        self.queue.put_nowait((json.dumps(packet, separators=(",", ":")).encode(), self.peers[recipient]))
        self.counters["enqueued"] += 1

    async def _transmit(self):
        next_slot = 0.0
        loop = asyncio.get_running_loop()
        while self.running:
            data, address = await self.queue.get()
            await asyncio.sleep(max(0, next_slot - loop.time()))
            if time.monotonic_ns() >= self.deadline_ns:
                break
            next_slot = loop.time() + 1 / self.config.send_rate
            self.counters["attempted"] += 1
            if self.loss_rng.random() < self.config.loss_rate:
                self.counters["dropped"] += 1
                continue
            delay = self.delay_rng.uniform(self.config.delay_min_ms, self.config.delay_max_ms) / 1000
            self._spawn(self._deliver(data, address, delay))

    async def _deliver(self, data: bytes, address: tuple[str, int], delay: float):
        await asyncio.sleep(delay)
        if self.running and time.monotonic_ns() < self.deadline_ns:
            try:
                self.transport.sendto(data, address)
                self.counters["sent"] += 1
            except OSError:
                self.counters["send_errors"] += 1

    def _forward(self, sender: int | None):
        algorithm = self.config.algorithm
        if algorithm == Algorithm.UNICAST and self.node_id == self.config.source_id:
            recipients = self.config.targets()
        elif algorithm == Algorithm.MULTICAST:
            recipients = self.children
        elif algorithm == Algorithm.FLOODING:
            recipients = [i for i in self.peers if i != self.node_id and i != sender]
        else:
            recipients = []
        for recipient in recipients:
            self.send(recipient)

    async def _gossip(self):
        candidates = sorted(i for i in self.peers if i != self.node_id)
        while self.running:
            if self.config.algorithm == Algorithm.GOSSIP_PUSH_PULL or self.version:
                for recipient in self.gossip_rng.sample(candidates, min(self.config.fanout, len(candidates))):
                    kind = (
                        "exchange_request" if self.config.algorithm == Algorithm.GOSSIP_PUSH_PULL else "data"
                    )
                    self.send(recipient, kind)
            await asyncio.sleep(self.config.gossip_interval_ms / 1000)

    def receive(self, data: bytes, address: tuple[str, int]):
        if not self.running or time.monotonic_ns() >= self.deadline_ns or len(data) > 4096:
            return
        try:
            packet = json.loads(data)
            if not isinstance(packet, dict) or packet.get("run_id") != self.run_id:
                return
            sender, version, kind = packet["sender"], packet["version"], packet["kind"]
            if (
                sender not in self.peers
                or sender == self.node_id
                or address != self.peers[sender]
                or type(version) is not int
                or version not in (0, 1)
                or kind not in ("data", "exchange_request", "exchange_response")
                or (version == 1 and packet.get("payload") != PAYLOAD)
            ):
                return
        except (ValueError, KeyError, TypeError):
            return
        self.counters["received"] += 1
        if version > self.version:
            self.version = version
            self.first_receipt = {"node_id": self.node_id, "from_id": sender, "at_ns": time.monotonic_ns()}
            self._forward(sender)
            self.changed()
        elif version:
            self.counters["duplicates"] += 1
        if kind == "exchange_request" and self.config.algorithm == Algorithm.GOSSIP_PUSH_PULL:
            self.send(sender, "exchange_response")

    def snapshot(self) -> dict:
        counters = dict(self.counters)
        outstanding = max(
            0, counters["attempted"] - counters["sent"] - counters["dropped"] - counters["send_errors"]
        )
        counters["pending"] = counters["enqueued"] - counters["attempted"]
        counters["expired"] = outstanding if self.finished else 0
        counters["in_flight"] = outstanding if not self.finished else 0
        return {
            "run_id": self.run_id,
            "version": self.version,
            "running": self.running,
            "finished": self.finished,
            "first_receipt": self.first_receipt,
            "source_started_ns": self.source_started_ns,
            "counters": counters,
        }
