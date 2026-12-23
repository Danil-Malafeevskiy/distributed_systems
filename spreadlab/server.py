import asyncio
import contextlib
import json
import logging
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, HTMLResponse, Response
from fastapi.staticfiles import StaticFiles

from spreadlab.config import RunConfig, SeriesRequest
from spreadlab.controller import DockerFleet, ExperimentManager
from spreadlab.report import render_report
from spreadlab.results import runs_csv

ROOT = Path(__file__).resolve().parent.parent
WEB = ROOT / "web"
log = logging.getLogger("spreadlab.server")


@asynccontextmanager
async def lifespan(app: FastAPI):
    fleet = DockerFleet(os.getenv("LAB_PROJECT", "distributed-lab"))
    manager = ExperimentManager(fleet, Path(os.getenv("RESULTS_DIR", str(ROOT / "results"))))
    await manager.initialize()
    app.state.manager = manager
    yield
    await manager.shutdown()
    fleet.client.close()


app = FastAPI(title="SpreadLab", version="0.1.0", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=WEB), name="static")


def manager() -> ExperimentManager:
    return app.state.manager


@app.get("/")
async def index():
    return FileResponse(WEB / "index.html")


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/api/nodes")
async def nodes():
    return manager().state()


@app.post("/api/runs", status_code=202)
async def start_run(config: RunConfig):
    try:
        return manager().start_run(config)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.get("/api/runs")
async def runs():
    records = manager().store.list("runs", limit=100)
    return [{k: v for k, v in r.items() if k not in ("reports", "timeline", "t0_ns")} for r in records]


@app.get("/api/runs/{run_id}")
async def get_run(run_id: str):
    record = manager().get_run(run_id)
    if not record:
        raise HTTPException(404, "Run not found")
    return record


@app.post("/api/runs/{run_id}/stop", status_code=202)
async def stop_run(run_id: str):
    m = manager()
    if not m.current or m.current["id"] != run_id or not m.busy:
        raise HTTPException(409, "Run is not active")
    m.cancel.set()
    return {"status": "stopping"}


@app.post("/api/series", status_code=202)
async def start_series(request: SeriesRequest):
    try:
        return manager().start_series(request)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(409, str(exc)) from exc


@app.get("/api/series")
async def series():
    return manager().store.list("series", limit=100)


@app.get("/api/series/{series_id}")
async def get_series(series_id: str):
    record = manager().get_series(series_id)
    if not record:
        raise HTTPException(404, "Series not found")
    return record


@app.post("/api/series/{series_id}/stop", status_code=202)
async def stop_series(series_id: str):
    m = manager()
    if not m.series or m.series["id"] != series_id or not m.busy:
        raise HTTPException(409, "Series is not active")
    m.cancel.set()
    return {"status": "stopping"}


@app.get("/api/series/{series_id}/export")
async def export(series_id: str, format: str = Query(default="csv", pattern="^(csv|json)$")):
    m = manager()
    record = m.get_series(series_id)
    if not record:
        raise HTTPException(404, "Series not found")
    records = [r for run_id in record["run_ids"] if (r := m.store.load("runs", run_id))]
    content = (
        runs_csv(records)
        if format == "csv"
        else json.dumps({"series": record, "runs": records}, ensure_ascii=False)
    )
    return Response(
        content,
        media_type="text/csv" if format == "csv" else "application/json",
        headers={"Content-Disposition": f'attachment; filename="spreadlab-{series_id}.{format}"'},
    )


@app.get("/api/series/{series_id}/report", response_class=HTMLResponse)
async def report(series_id: str):
    record = manager().get_series(series_id)
    if not record:
        raise HTTPException(404, "Series not found")
    content = await asyncio.to_thread(render_report, record, WEB / "vendor" / "plotly.min.js")
    return HTMLResponse(
        content,
        headers={
            "Content-Disposition": f'attachment; filename="spreadlab-{series_id}.html"',
        },
    )


@app.websocket("/internal/nodes")
async def node_socket(websocket: WebSocket):
    await websocket.accept()
    node = None
    try:
        hello = await asyncio.wait_for(websocket.receive_json(), timeout=10)
        node = await manager().register(websocket, hello)
        while True:
            message = await websocket.receive_json()
            manager().receive(node, message)
    except (WebSocketDisconnect, OSError):
        pass
    except Exception:
        log.exception("Node connection failed")
        with contextlib.suppress(Exception):
            await websocket.close(code=1008)
    finally:
        if node:
            manager().disconnected(node)


@app.websocket("/api/events")
async def browser_socket(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            await websocket.send_json(manager().state())
            await asyncio.sleep(0.25)
    except (WebSocketDisconnect, OSError, RuntimeError):
        pass
