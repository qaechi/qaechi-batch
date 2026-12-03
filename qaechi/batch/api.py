"""The coordinator's HTTP API (extra `server`). Port 3200 by default.

Every route except /health needs the header `X-Internal-Token: $QAECHI_INTERNAL_TOKEN`, the same
token as the parser's. Keep the API on an internal network: it starts work on your documents.

    POST /runs                          {manifest, spec?, runId?, name?} -> 202 Run (200: the run existed)
    GET  /runs?status&limit&offset      newest first
    GET  /runs/{runId}                  status, counts, progress
    GET  /runs/{runId}/items?status&limit&offset
    GET  /runs/{runId}/report?format=json|csv|html
    POST /runs/{runId}/pause | resume | cancel | retry-failed
    GET  /health
"""

from __future__ import annotations

import hmac
from collections.abc import Callable
from typing import Any, Literal

from fastapi import BackgroundTasks, Depends, FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

from . import __version__, report, results
from .ingest import RunConflict, open_run
from .manifest import ManifestError
from .models import ItemStatus, Run, RunItem, RunRequest, RunStatus
from .store import Store


class RetryResult(BaseModel):
    retried: int
    run: Run


def create_app(store: Store, *, token: str, health: Callable[[], dict[str, Any]] | None = None) -> FastAPI:
    """`health` adds the state of the background loops to GET /health."""
    if not token:
        raise ValueError("an internal token is required")
    expected = token.encode()

    def verify(x_internal_token: str | None = Header(default=None)) -> None:
        if x_internal_token is None or not hmac.compare_digest(x_internal_token.encode(), expected):
            raise HTTPException(401, "missing or wrong X-Internal-Token")

    app = FastAPI(title="qaechi-batch", version=__version__, docs_url=None, redoc_url=None)
    auth = [Depends(verify)]

    def get(run_id: str) -> Run:
        run = store.get_run(run_id)
        if run is None:
            raise HTTPException(404, f"no run {run_id}")
        return run

    @app.post("/runs", response_model=Run, response_model_by_alias=True, status_code=202, dependencies=auth)
    def create(req: RunRequest, background: BackgroundTasks, response: Response) -> Run:
        try:
            run, created, work = open_run(store, req)
        except RunConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        except ManifestError as exc:
            raise HTTPException(400, str(exc)) from exc
        if work is not None:
            background.add_task(work)  # the manifest is stored after the response; status `ingesting`
        if not created:
            response.status_code = 200
        return run

    @app.get("/runs", response_model=list[Run], response_model_by_alias=True, dependencies=auth)
    def list_runs(status: RunStatus | None = None, limit: int = Query(50, ge=1, le=500),
                  offset: int = Query(0, ge=0)) -> list[Run]:
        return store.list_runs(status=status, limit=limit, offset=offset)

    @app.get("/runs/{run_id}", response_model=Run, response_model_by_alias=True, dependencies=auth)
    def show(run_id: str) -> Run:
        return get(run_id)

    @app.get("/runs/{run_id}/items", response_model=list[RunItem], response_model_by_alias=True,
             dependencies=auth)
    def items(run_id: str, status: ItemStatus | None = None, limit: int = Query(100, ge=1, le=1000),
              offset: int = Query(0, ge=0)) -> list[RunItem]:
        get(run_id)
        return store.list_items(run_id, status=status, limit=limit, offset=offset)

    @app.get("/runs/{run_id}/report", dependencies=auth)
    def run_report(run_id: str, format: Literal["json", "csv", "html"] = "json") -> Response:  # noqa: A002
        """Built from the database now: a running run gives a report so far."""
        if format == "csv":
            get(run_id)
            return StreamingResponse(report.csv_chunks(store, run_id), media_type=report.MEDIA_TYPES["csv"],
                                     headers={"Content-Disposition": f'attachment; filename="{run_id}-items.csv"'})
        body = report.summary(store, run_id)
        if body is None:
            raise HTTPException(404, f"no run {run_id}")
        if format == "html":
            return HTMLResponse(report.render_html(body))
        return JSONResponse(body)

    def control(action: Callable[[Store, str], Any], run_id: str) -> Any:
        try:
            return action(store, run_id)
        except results.NotFound as exc:
            raise HTTPException(404, f"no run {run_id}") from exc
        except results.InvalidState as exc:
            raise HTTPException(409, str(exc)) from exc

    @app.post("/runs/{run_id}/pause", response_model=Run, response_model_by_alias=True, dependencies=auth)
    def pause(run_id: str) -> Run:
        control(results.pause, run_id)
        return get(run_id)

    @app.post("/runs/{run_id}/resume", response_model=Run, response_model_by_alias=True, dependencies=auth)
    def resume(run_id: str) -> Run:
        control(results.resume, run_id)
        return get(run_id)

    @app.post("/runs/{run_id}/cancel", response_model=Run, response_model_by_alias=True, dependencies=auth)
    def cancel(run_id: str) -> Run:
        control(results.cancel, run_id)
        return get(run_id)

    @app.post("/runs/{run_id}/retry-failed", response_model=RetryResult, response_model_by_alias=True,
              dependencies=auth)
    def retry_failed(run_id: str) -> RetryResult:
        n = control(results.retry_failed, run_id)
        return RetryResult(retried=n, run=get(run_id))

    @app.get("/health")
    def health_check(response: Response) -> dict[str, Any]:
        body: dict[str, Any] = {"version": __version__, "database": store.ping()}
        if health is not None:
            body.update(health())
        ok = body["database"] and all(v for k, v in body.items() if k.startswith("loop."))
        body["status"] = "ok" if ok else "degraded"
        if not ok:
            response.status_code = 503
        return body

    return app
