"""Run limits with real HTTP transfers and a deterministic cooldown clock."""

from collections import Counter
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread

import numpy as np
import pytest
import xarray as xr
from researchdatahub.core.models import AcquisitionTask

from era5grits.transfer import BudgetExceeded, RunBudget, TransferScheduler
from test_rdh_transport import make_asset, make_transport


@pytest.fixture
def budget_server(tmp_path):
    path = tmp_path / "source.nc"
    xr.Dataset({"T": ("time", np.arange(131072, dtype="float32"))}).to_netcdf(
        path, format="NETCDF3_64BIT")
    body = path.read_bytes()
    requests = Counter()
    cut = 131072

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests[self.path] += 1
            status = 429 if self.path == "/cooldown" else 404 if self.path.startswith("/missing") else 200
            self.send_response(status)
            self.send_header("Content-Length", str(len(body) if status == 200 else 0))
            self.send_header("Content-Type", "application/x-netcdf")
            if status == 429:
                self.send_header("Retry-After", "3600")
            self.end_headers()
            if status == 200:
                result = body[:cut] if self.path == "/retry" and requests[self.path] == 1 else body
                try:
                    self.wfile.write(result)
                except (BrokenPipeError, ConnectionResetError):
                    pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", body, requests, cut
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


class Clock:
    def __init__(self):
        self.now = 0
        self.sleeps = []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def run_http(base, names, tmp_path, budget, **scheduler_options):
    assets = [make_asset(base + "/" + name, 0, dynamic=True).model_copy(update={
        "asset_id": name, "file_name": name + ".nc",
    }) for name in names]
    with make_transport(on_progress=budget.on_progress) as transport:
        def fetch(asset):
            task = AcquisitionTask(task_id=asset.asset_id, plan_id="test", request_id="test", asset=asset)
            result = transport.transfer(asset, tmp_path / asset.file_name,
                                        task=task, cancel_event=budget.cancel_event)
            return {"bytes": result.actual_size}
        return TransferScheduler(1, budget=budget, **scheduler_options).run(assets, fetch)


def test_byte_accounting_includes_failed_attempt_before_restart(budget_server, tmp_path):
    base, body, requests, cut = budget_server
    budget = RunBudget()
    receipts, failures = run_http(base, ["retry"], tmp_path, budget, backoff_seconds=0)
    assert failures == []
    assert receipts["retry"]["bytes"] == len(body)
    assert requests["/retry"] == 2
    assert budget.snapshot()["data_chunk_bytes"] == cut + len(body)
    assert budget.snapshot()["successful_assets"] == 1


def test_byte_limit_cancels_and_never_submits_next_asset(budget_server, tmp_path):
    base, _, requests, _ = budget_server
    budget = RunBudget(max_data_bytes=65536)
    with pytest.raises(BudgetExceeded, match="data_chunk_budget"):
        run_http(base, ["large", "next"], tmp_path, budget)
    assert budget.cancel_event.is_set()
    assert requests == {"/large": 1}
    assert budget.snapshot()["data_chunk_bytes"] == 65536
    assert not (tmp_path / "large.nc").exists()


@pytest.mark.parametrize("limits,reason,elapsed", [
    ({"wall_seconds": 50, "no_success_seconds": 5}, "no_success_during_cooldown", 5),
    ({"wall_seconds": 2, "no_success_seconds": 50}, "wall_clock_budget", 2),
])
def test_long_retry_after_is_reported_without_early_retry(budget_server, tmp_path, limits, reason, elapsed):
    base, _, requests, _ = budget_server
    clock = Clock()
    budget = RunBudget(clock=clock, **limits)
    with pytest.raises(BudgetExceeded, match=reason):
        run_http(base, ["cooldown", "next"], tmp_path, budget,
                 clock=clock, sleep=clock.sleep, backoff_seconds=0)
    assert requests == {"/cooldown": 1}
    assert clock.now == elapsed
    assert all(seconds <= 1 for seconds in clock.sleeps)
    assert budget.snapshot()["remaining_cooldown_seconds"] == 3600 - elapsed
    assert budget.snapshot()["stop_reason"] == reason


def test_final_failure_threshold_stops_before_fourth_asset(budget_server, tmp_path):
    base, _, requests, _ = budget_server
    budget = RunBudget(max_consecutive_failures=3)
    with pytest.raises(BudgetExceeded, match="consecutive_asset_failures"):
        run_http(base, ["missing1", "missing2", "missing3", "next"], tmp_path, budget)
    assert requests == {"/missing1": 1, "/missing2": 1, "/missing3": 1}
    assert budget.snapshot()["consecutive_failed_assets"] == 3


def test_success_resets_failure_count_and_external_stop_is_preserved(budget_server, tmp_path):
    base, _, requests, _ = budget_server
    budget = RunBudget(max_consecutive_failures=2)
    receipts, failures = run_http(base, ["missing1", "good", "missing2"], tmp_path, budget)
    assert set(receipts) == {"good"}
    assert len(failures) == 2
    assert budget.snapshot()["consecutive_failed_assets"] == 1
    budget.stop("rss_budget")
    budget.stop("later_reason")
    with pytest.raises(BudgetExceeded, match="rss_budget"):
        run_http(base, ["next"], tmp_path, budget)
    assert "/next" not in requests


def test_rate_limit_attempt_stops_batch_and_persists_quiet_window(budget_server, tmp_path):
    base, _, requests, _ = budget_server
    clock = Clock()
    budget = RunBudget(clock=clock)
    cooldown_path = tmp_path / "ncss-cooldown.json"

    receipts, failures = run_http(
        base, ["cooldown", "next"], tmp_path, budget,
        clock=clock, sleep=clock.sleep, max_attempts=1,
        stop_on_rate_limit=True, rate_limit_cooldown_seconds=7200,
        cooldown_path=cooldown_path,
    )

    assert receipts == {}
    assert len(failures) == 1 and failures[0]["attempts"] == 1
    assert requests == {"/cooldown": 1}
    state = json.loads(cooldown_path.read_text(encoding="utf-8"))
    assert state["error_code"] == "http_rate_limited"
    assert state["retry_after_seconds"] == 3600
    remaining = (datetime.fromisoformat(state["not_before_utc"]) - datetime.now(UTC)).total_seconds()
    assert remaining >= 7199


def test_success_interval_is_observed_and_persisted_between_assets(budget_server, tmp_path):
    base, _, _, _ = budget_server
    clock = Clock()
    assets = [make_asset(base + f"/{name}", 0, dynamic=True).model_copy(update={
        "asset_id": name, "file_name": f"{name}.nc",
    }) for name in ("large", "next")]
    started = []
    cooldown_path = tmp_path / "ncss-cooldown.json"
    with make_transport() as transport:
        def fetch(asset):
            started.append(clock.now)
            task = AcquisitionTask(task_id=asset.asset_id, plan_id="test",
                                   request_id="test", asset=asset)
            result = transport.transfer(asset, tmp_path / asset.file_name, task=task)
            return {"bytes": result.actual_size}

        scheduler = TransferScheduler(
            1, max_attempts=1, success_interval_seconds=10,
            clock=clock, sleep=clock.sleep, cooldown_path=cooldown_path,
        )
        receipts, failures = scheduler.run(assets, fetch)

    assert set(receipts) == {"large", "next"}
    assert failures == []
    assert started == [0, 10]
    state = json.loads(cooldown_path.read_text(encoding="utf-8"))
    assert state["error_code"] == "success_interval"
