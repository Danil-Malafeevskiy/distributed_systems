"""A single lightweight node: UDP data plane + reliable WebSocket control plane."""

import asyncio
import json
import logging
import os
import socket

from websockets.asyncio.client import connect

from spreadlab.config import RunConfig
from spreadlab.engine import NodeEngine
from spreadlab.neighbors import install

log = logging.getLogger("spreadlab.node")


async def report_state(engine: NodeEngine, changed: asyncio.Event, send):
    while True:
        try:
            await asyncio.wait_for(changed.wait(), timeout=0.2)
        except TimeoutError:
            pass
        # Completion can set the event in the same loop tick as the timeout.
        # Check the actual flag before clearing it, even when running is already false.
        if not changed.is_set() and not engine.running:
            continue
        changed.clear()
        if engine.run_id:
            await send({"type": "report", **engine.snapshot()})


async def main():
    url = os.getenv("CONTROLLER_URL", "ws://controller:8000/internal/nodes")
    changed = asyncio.Event()
    engine: NodeEngine | None = None
    installed_neighbors = None
    while True:
        try:
            async with connect(url, max_size=2**20, ping_interval=20, proxy=None) as websocket:
                await websocket.send(json.dumps({"hostname": socket.gethostname(), "port": 9000}))
                welcome = json.loads(await websocket.recv())
                if welcome.get("type") != "welcome":
                    raise RuntimeError("Controller rejected registration")
                if engine is None:
                    engine = NodeEngine(welcome["node_id"], changed.set)
                    await engine.open()
                engine.node_id = welcome["node_id"]
                send_lock = asyncio.Lock()

                async def send(message):
                    async with send_lock:
                        await websocket.send(json.dumps(message))

                reporter = asyncio.create_task(report_state(engine, changed, send))
                log.info("Registered node %s", engine.node_id)
                try:
                    async for raw in websocket:
                        command = json.loads(raw)
                        try:
                            match command["action"]:
                                case "prepare":
                                    neighbors = command["neighbors"]
                                    if neighbors != installed_neighbors:
                                        await asyncio.to_thread(install, neighbors)
                                        installed_neighbors = neighbors
                                    peers = {int(i): (p[0], int(p[1])) for i, p in command["peers"].items()}
                                    await engine.prepare(
                                        command["run_id"], RunConfig.model_validate(command["config"]), peers
                                    )
                                case "start":
                                    engine.start(command["start_ns"])
                                case "stop":
                                    await engine.stop()
                                case _:
                                    raise ValueError("Unknown command")
                            await send({"type": "ack", "command_id": command["command_id"], "ok": True})
                        except Exception as exc:
                            await send(
                                {
                                    "type": "ack",
                                    "command_id": command["command_id"],
                                    "ok": False,
                                    "error": str(exc),
                                }
                            )
                finally:
                    reporter.cancel()
                    await asyncio.gather(reporter, return_exceptions=True)
        except Exception as exc:
            log.warning("Control connection lost: %s", exc)
        finally:
            if engine:
                await engine.stop()
        await asyncio.sleep(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
