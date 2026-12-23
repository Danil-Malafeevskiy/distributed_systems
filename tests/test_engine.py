import asyncio
import json
import math
import time
from contextlib import asynccontextmanager

import pytest

from spreadlab.config import Algorithm, RunConfig
from spreadlab.engine import PAYLOAD, NodeEngine


@asynccontextmanager
async def cluster(config: RunConfig, absent=(), quiet_gossip=()):
    engines = [NodeEngine(i) for i in range(config.node_count)]
    try:
        peers = {i: await engine.open("127.0.0.1", 0) for i, engine in enumerate(engines)}
        for engine in engines:
            await engine.prepare("test-run", config, peers)
            if engine.node_id in quiet_gossip:
                # Exercise a single direction: only one participant initiates exchanges.
                engine._gossip = lambda: asyncio.sleep(config.duration_s + 1)
        start = time.monotonic_ns() + 30_000_000
        for i, engine in enumerate(engines):
            if i not in absent:
                engine.start(start)
        yield engines
    finally:
        await asyncio.gather(*(engine.close() for engine in engines))


def small_config(**values):
    return RunConfig(
        node_count=7,
        duration_s=0.4,
        delay_min_ms=0,
        delay_max_ms=0,
        send_rate=1000,
        gossip_interval_ms=20,
        **values,
    )


@pytest.mark.parametrize("algorithm", list(Algorithm))
async def test_every_algorithm_delivers_over_real_udp(algorithm):
    config = small_config(algorithm=algorithm)
    async with cluster(config) as engines:
        await asyncio.sleep(config.duration_s + 0.1)
        assert all(engine.version == 1 for engine in engines)
        assert all(engine.finished for engine in engines)
        assert all(engine.first_receipt for engine in engines[1:])
        if algorithm == Algorithm.FLOODING:
            assert sum(e.counters["enqueued"] for e in engines) <= config.node_count * (config.node_count - 1)


async def test_total_loss_prevents_any_delivery():
    config = small_config(algorithm=Algorithm.GOSSIP_PUSH_PULL, loss_rate=1)
    async with cluster(config) as engines:
        await asyncio.sleep(config.duration_s + 0.1)
        assert [e.version for e in engines] == [1, 0, 0, 0, 0, 0, 0]
        assert sum(e.counters["received"] for e in engines) == 0
        assert all(e.counters["attempted"] == e.counters["dropped"] for e in engines)


@pytest.mark.parametrize("quiet_gossip", [{0}, {1}])
async def test_push_pull_updates_both_when_only_old_or_only_new_node_initiates(quiet_gossip):
    config = RunConfig(
        algorithm=Algorithm.GOSSIP_PUSH_PULL,
        node_count=2,
        duration_s=0.25,
        delay_min_ms=0,
        delay_max_ms=0,
        gossip_interval_ms=30,
    )
    async with cluster(config, quiet_gossip=quiet_gossip) as engines:
        await asyncio.sleep(0.35)
        assert engines[1].version == 1
        assert engines[1].first_receipt["from_id"] == 0


async def test_broken_tree_parent_leaves_live_descendants_unreached():
    config = small_config(algorithm=Algorithm.MULTICAST, tree_fanout=2)
    async with cluster(config, absent={1}) as engines:
        await asyncio.sleep(config.duration_s + 0.1)
        assert {e.node_id for e in engines if e.version} == {0, 2, 5, 6}
        assert engines[3].finished and engines[4].finished


async def test_multicast_only_delivers_to_its_group():
    config = small_config(algorithm=Algorithm.MULTICAST, recipient_ids=[2, 4, 6])
    async with cluster(config) as engines:
        await asyncio.sleep(config.duration_s + 0.1)
        assert {e.node_id for e in engines if e.version} == {0, 2, 4, 6}


async def test_rate_limit_and_cutoff_leave_a_queue_without_extra_attempts():
    config = RunConfig(
        algorithm=Algorithm.UNICAST,
        node_count=7,
        send_rate=5,
        delay_min_ms=0,
        delay_max_ms=0,
        duration_s=0.25,
    )
    async with cluster(config) as engines:
        await asyncio.sleep(0.4)
        counters = engines[0].snapshot()["counters"]
        assert 1 <= counters["attempted"] <= math.ceil(config.send_rate * config.duration_s)
        assert counters["pending"] > 0
        assert counters["attempted"] == counters["sent"] + counters["dropped"] + counters["expired"]


async def test_stale_malformed_and_duplicate_datagrams_are_handled():
    config = small_config(algorithm=Algorithm.UNICAST)
    async with cluster(config, absent={0}) as engines:
        await asyncio.sleep(0.06)
        source, recipient = engines[:2]
        packet = {"run_id": "old-run", "sender": 0, "version": 1, "kind": "data", "payload": PAYLOAD}
        source.transport.sendto(json.dumps(packet).encode(), recipient.peers[1])
        source.transport.sendto(b"not json", recipient.peers[1])
        source.transport.sendto(b"[]", recipient.peers[1])
        await asyncio.sleep(0.02)
        assert recipient.version == 0
        packet["run_id"] = "test-run"
        source.transport.sendto(json.dumps(packet).encode(), recipient.peers[1])
        await asyncio.sleep(0.02)
        first = dict(recipient.first_receipt)
        source.transport.sendto(json.dumps(packet).encode(), recipient.peers[1])
        await asyncio.sleep(0.02)
        assert recipient.first_receipt == first
        assert recipient.counters["duplicates"] == 1


async def test_prepare_cancels_pending_deliveries_from_previous_run():
    config = RunConfig(
        algorithm=Algorithm.UNICAST, node_count=2, duration_s=1, delay_min_ms=200, delay_max_ms=200
    )
    async with cluster(config) as engines:
        await asyncio.sleep(0.07)
        for engine in engines:
            await engine.prepare("next-run", config, engine.peers)
        await asyncio.sleep(0.3)
        assert all(e.version == 0 and not e.first_receipt for e in engines)
        assert all(not e.tasks and e.lifecycle is None for e in engines)


async def test_overload_is_bounded_and_reported_instead_of_growing_without_limit(monkeypatch):
    monkeypatch.setattr("spreadlab.engine.MAX_OUTBOUND_QUEUE", 2)
    config = small_config(algorithm=Algorithm.UNICAST)
    async with cluster(config) as engines:
        await asyncio.sleep(config.duration_s + 0.1)
        source = engines[0]
        assert source.counters["queue_overflows"] > 0
        assert source.counters["enqueued"] <= 2
        assert source.queue.qsize() <= 2
