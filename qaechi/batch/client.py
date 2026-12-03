"""BatchClient: start and follow runs from Python (an Airflow task, a script). Default install.

    from qaechi.batch.client import BatchClient

    with BatchClient() as batch:                      # QAECHI_BATCH_URL, QAECHI_INTERNAL_TOKEN
        run = batch.submit("s3://docs/runs/2019.jsonl.gz", spec={"defaults": {"docType": "contract"}})
        run = batch.wait(run.run_id)
        if not batch.ok(run):
            raise SystemExit(f"{run.run_id}: {run.status}")

The manifest URI is read by the coordinator, not here: give a path or s3:// URI it can reach.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any, BinaryIO

import httpx

from . import config
from .models import FINAL_RUN_STATUSES, Run, RunItem, RunRequest, RunSpec


class BatchError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(f"HTTP {status}: {detail}")
        self.status, self.detail = status, detail


def _check(resp: httpx.Response) -> None:
    if resp.status_code < 400:
        return
    try:
        detail = resp.json().get("detail", resp.text)
    except ValueError:
        detail = resp.text
    raise BatchError(resp.status_code, str(detail))


class BatchClient:
    def __init__(self, url: str | None = None, token: str | None = None, *, timeout: float = 30.0,
                 http: httpx.Client | None = None) -> None:
        """`http`: an httpx.Client to use instead (tests, proxies, custom TLS)."""
        token = token if token is not None else config.client_token()
        headers = {"X-Internal-Token": token} if token else {}
        if http is None:
            self.http = httpx.Client(base_url=url or config.batch_url(), headers=headers, timeout=timeout)
            self._own = True
        else:
            self.http, self._own = http, False
            self.http.headers.update(headers)

    def __enter__(self) -> BatchClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        if self._own:
            self.http.close()

    def _call(self, method: str, path: str, **kwargs: Any) -> Any:
        resp = self.http.request(method, path, **kwargs)
        _check(resp)
        return resp.json()

    # -- runs
    def submit(self, manifest: str, spec: RunSpec | dict[str, Any] | None = None, *, run_id: str | None = None,
               name: str | None = None) -> Run:
        """Start a run, or get the existing one with the same runId (idempotent)."""
        spec = spec if isinstance(spec, RunSpec) else RunSpec.model_validate(spec or {})
        req = RunRequest(manifest=manifest, spec=spec, run_id=run_id, name=name)
        body = req.model_dump(mode="json", by_alias=True, exclude_none=True)
        return Run.model_validate(self._call("POST", "/runs", json=body))

    def get(self, run_id: str) -> Run:
        return Run.model_validate(self._call("GET", f"/runs/{run_id}"))

    def runs(self, *, status: str | None = None, limit: int = 50, offset: int = 0) -> list[Run]:
        params = {"limit": limit, "offset": offset, **({"status": status} if status else {})}
        return [Run.model_validate(r) for r in self._call("GET", "/runs", params=params)]

    def items(self, run_id: str, *, status: str | None = None, limit: int = 100, offset: int = 0) -> list[RunItem]:
        params = {"limit": limit, "offset": offset, **({"status": status} if status else {})}
        return [RunItem.model_validate(r) for r in self._call("GET", f"/runs/{run_id}/items", params=params)]

    def pause(self, run_id: str) -> Run:
        return Run.model_validate(self._call("POST", f"/runs/{run_id}/pause"))

    def resume(self, run_id: str) -> Run:
        return Run.model_validate(self._call("POST", f"/runs/{run_id}/resume"))

    def cancel(self, run_id: str) -> Run:
        return Run.model_validate(self._call("POST", f"/runs/{run_id}/cancel"))

    def retry_failed(self, run_id: str) -> tuple[int, Run]:
        body = self._call("POST", f"/runs/{run_id}/retry-failed")
        return body["retried"], Run.model_validate(body["run"])

    def report(self, run_id: str) -> dict[str, Any]:
        """The run's report summary (report.json): counts, failures by errorCode, failed documents."""
        return self._call("GET", f"/runs/{run_id}/report", params={"format": "json"})

    def download_report(self, run_id: str, target: str | BinaryIO, *, format: str = "html") -> None:  # noqa: A002
        """Save the report as `format` (json, csv: every document, html) to a path or binary file."""
        with self.http.stream("GET", f"/runs/{run_id}/report", params={"format": format}) as resp:
            if resp.status_code >= 400:
                resp.read()
                _check(resp)
            if isinstance(target, str):
                with open(target, "wb") as f:
                    for block in resp.iter_bytes():
                        f.write(block)
            else:
                for block in resp.iter_bytes():
                    target.write(block)

    def wait(self, run_id: str, *, poll: float = 10.0, timeout: float | None = None,
             on_progress: Callable[[Run], None] | None = None,
             sleep: Callable[[float], None] = time.sleep) -> Run:
        """Poll until the run has finished. Raises TimeoutError after `timeout` seconds."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            run = self.get(run_id)
            if on_progress is not None:
                on_progress(run)
            if run.status in FINAL_RUN_STATUSES:
                return run
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"run {run_id} is still {run.status}")
            sleep(poll)

    @staticmethod
    def ok(run: Run) -> bool:
        """Finished with failures within the run's failThreshold."""
        return run.status == "succeeded"
