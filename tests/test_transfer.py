"""Shared cooling and bounded retries through real local HTTP and RDH transfers."""

from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
import time

import numpy as np
import pytest
import xarray as xr

from era5grits.transfer import TransferScheduler
from test_rdh_transport import make_asset, make_task, make_transport


@pytest.fixture
def scheduled_server(tmp_path):
    path = tmp_path / "source.nc"
    xr.Dataset({"T": ("time", np.arange(4, dtype="float32"))}).to_netcdf(path)
    body = path.read_bytes()
    requests, counts = [], Counter()
    state = {"active": 0, "peak": 0}
    lock = Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            with lock:
                counts[self.path] += 1
                attempt = counts[self.path]
                requests.append((self.path, time.monotonic()))
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
            try:
                limited = self.path == "/always429" or (self.path == "/once429" and attempt == 1)
                status = 429 if limited else 404 if self.path == "/missing" else 200
                if self.path.startswith("/hold"):
                    time.sleep(0.1)
                if self.path == "/slow":
                    time.sleep(0.25)
                payload = body if status == 200 else b"test failure"
                self.send_response(status)
                self.send_header("Content-Length", str(len(payload)))
                self.send_header("Content-Type", "application/x-netcdf")
                if self.path == "/once429" and limited:
                    self.send_header("Retry-After", "1")
                self.end_headers()
                self.wfile.write(payload)
            finally:
                with lock:
                    state["active"] -= 1

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", body, requests, counts, state
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def assets_for(base, names):
    return [make_asset(base + "/" + name, 0, dynamic=True).model_copy(update={
        "asset_id": name, "file_name": name + ".nc",
    }) for name in names]


def fetch_with(transport, root):
    def fetch(asset):
        destination = root / asset.file_name
        result = transport.transfer(asset, destination, task=make_task(asset))
        return {"bytes": result.actual_size, "path": str(destination)}
    return fetch


def test_429_cools_whole_source_and_is_not_capped(scheduled_server, tmp_path):
    base, body, requests, counts, state = scheduled_server
    scheduler = TransferScheduler(2, backoff_seconds=0.01, backoff_max_seconds=0.02)
    assets = assets_for(base, ["slow", "once429", "later"])
    with make_transport() as transport:
        receipts, failures = scheduler.run(assets, fetch_with(transport, tmp_path))
    assert not failures
    assert set(receipts) == {"slow", "once429", "later"}
    assert counts == {"/slow": 1, "/once429": 2, "/later": 1}
    first_limited = next(t for path, t in requests if path == "/once429")
    later = [t for path, t in requests if path == "/later"]
    repeated = [t for path, t in requests if path == "/once429"][1:]
    assert min(later + repeated) - first_limited >= 0.95
    assert scheduler.current_workers == 1
    assert scheduler.events[0]["retry_after_seconds"] == 1
    assert scheduler.events[0]["delay_seconds"] >= 1
    assert state["peak"] <= 2
    for asset in assets:
        assert (tmp_path / asset.file_name).read_bytes() == body


def test_exhausted_retry_and_permanent_failure_do_not_block_other_assets(scheduled_server, tmp_path):
    base, _, _, counts, _ = scheduled_server
    scheduler = TransferScheduler(2, max_attempts=3, backoff_seconds=0.001, jitter=lambda: 0.5)
    with make_transport() as transport:
        receipts, failures = scheduler.run(
            assets_for(base, ["always429", "missing", "good"]), fetch_with(transport, tmp_path),
        )
    assert set(receipts) == {"good"}
    assert counts == {"/always429": 3, "/missing": 1, "/good": 1}
    failed = {failure["asset_id"]: failure for failure in failures}
    assert failed["always429"]["attempts"] == 3
    assert failed["always429"]["retryable"] is True
    assert failed["missing"]["error_code"] == "http_not_found"
    assert failed["missing"]["retryable"] is False


def test_cooldown_survives_between_units_even_after_final_attempt(scheduled_server, tmp_path):
    base, _, requests, _, _ = scheduled_server
    scheduler = TransferScheduler(2, max_attempts=1, backoff_seconds=0.01, backoff_max_seconds=0.02)
    with make_transport() as transport:
        _, failures = scheduler.run(assets_for(base, ["once429"]), fetch_with(transport, tmp_path))
        assert len(failures) == 1
        receipts, failures = scheduler.run(assets_for(base, ["next-month"]), fetch_with(transport, tmp_path))
    assert set(receipts) == {"next-month"}
    assert not failures
    assert requests[1][1] - requests[0][1] >= 0.95
    assert scheduler.current_workers == 1


def test_in_flight_requests_are_bounded(scheduled_server, tmp_path):
    base, _, _, counts, state = scheduled_server
    scheduler = TransferScheduler(3)
    with make_transport() as transport:
        receipts, failures = scheduler.run(
            assets_for(base, [f"hold-{index}" for index in range(12)]),
            fetch_with(transport, tmp_path),
        )
    assert len(receipts) == 12
    assert not failures
    assert sum(counts.values()) == 12
    assert 1 < state["peak"] <= 3


def test_scientific_or_cache_errors_propagate():
    def invalid_cache(asset):
        raise ValueError("Cached file does not match")

    with pytest.raises(ValueError, match="Cached file does not match"):
        TransferScheduler(1).run(assets_for("http://127.0.0.1", ["bad"]), invalid_cache)
