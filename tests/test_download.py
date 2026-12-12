"""Automatic cooldown uses local state; HTTP integration stays on localhost."""

from datetime import UTC, datetime
from functools import partial
import json
from types import SimpleNamespace

import pytest

from era5grits import download as operation, pipeline
from era5grits.cli import main as cli_main
from era5grits.local_status import status
from test_config_pipeline import make_config, hourly_asset
from test_transfer_budget import budget_server, Clock  # noqa: F401
from test_streaming_pipeline import monthly_server, unit_asset  # noqa: F401


def test_saved_cooldown_and_escalating_resume(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    state = tmp_path / "metadata/ncar/ncss-cooldown.json"
    state.parent.mkdir(parents=True)
    clock = [0.0]
    sleeps, calls = [], []

    def save(deadline):
        state.write_text(json.dumps({
            "not_before_utc": datetime.fromtimestamp(deadline, UTC).isoformat(),
        }))

    def sleep(seconds):
        assert seconds <= 60
        sleeps.append(seconds)
        clock[0] += seconds

    def process(config, **controls):
        calls.append((clock[0], controls))
        if len(calls) == 3:
            return {"status": "complete"}
        save(clock[0] + controls["rate_limit_cooldown_seconds"])
        return {"status": "paused", "pause_reason": "http_rate_limited"}

    save(7200)
    monkeypatch.setattr(operation, "time", SimpleNamespace(time=lambda: clock[0], sleep=sleep))
    monkeypatch.setattr(operation, "process", process)
    assert operation.download(config)["status"] == "complete"
    assert [stamp for stamp, _ in calls] == [7200, 14400, 28800]
    assert [c["rate_limit_cooldown_seconds"] for _, c in calls] == [7200, 14400, 28800]
    assert all(c["max_attempts"] == 1 and c["stop_on_failure"] for _, c in calls)
    assert sum(sleeps) == 28800


def test_pause_limit_stops_and_keeps_deadline(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    state = tmp_path / "metadata/ncar/ncss-cooldown.json"
    state.parent.mkdir(parents=True)
    clock = [0.0]
    calls = []

    def sleep(seconds):
        clock[0] += seconds

    def process(config, **controls):
        calls.append(clock[0])
        state.write_text(json.dumps({"not_before_utc": datetime.fromtimestamp(
            clock[0] + controls["rate_limit_cooldown_seconds"], UTC).isoformat()}))
        return {"status": "paused", "pause_reason": "http_rate_limited"}

    monkeypatch.setattr(operation, "time", SimpleNamespace(time=lambda: clock[0], sleep=sleep))
    monkeypatch.setattr(operation, "process", process)
    assert operation.download(config, max_rate_limit_pauses=1)["status"] == "paused"
    assert calls == [0, 7200]
    assert datetime.fromisoformat(json.loads(state.read_text())["not_before_utc"]).timestamp() == 21600


def test_other_failures_are_not_restarted(tmp_path, monkeypatch):
    calls = []
    def process(*args, **kwargs):
        calls.append(1)
        return {"status": "paused", "pause_reason": "http_not_found"}
    monkeypatch.setattr(operation, "process", process)
    assert operation.download(make_config(tmp_path))["pause_reason"] == "http_not_found"
    assert len(calls) == 1


def test_wait_can_be_interrupted_without_starting_process(tmp_path, monkeypatch):
    state = tmp_path / "metadata/ncar/ncss-cooldown.json"
    state.parent.mkdir(parents=True)
    state.write_text('{"not_before_utc":"2099-01-01T00:00:00+00:00"}')
    def interrupt(seconds):
        raise KeyboardInterrupt
    monkeypatch.setattr(operation, "time", SimpleNamespace(time=lambda: 0, sleep=interrupt))
    with pytest.raises(KeyboardInterrupt):
        operation.download(make_config(tmp_path))


def test_real_429_has_one_transport_attempt(budget_server, tmp_path, monkeypatch):
    base, _, requests, _ = budget_server
    config = make_config(tmp_path)
    monkeypatch.setattr(pipeline, "discover", lambda c: [hourly_asset(base + "/cooldown")])
    result = operation.download(config, max_rate_limit_pauses=0)
    assert result["pause_reason"] == "http_rate_limited"
    assert requests == {"/cooldown": 1}


def test_cli_resumes_after_retry_after_and_reuses_product(monthly_server, tmp_path, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T00:00:00Z")
    path = tmp_path / "config.yaml"
    path.write_text(config.model_dump_json(), encoding="utf-8")
    asset = hourly_asset(base + "/jan/once429.nc", start=config.start, end=config.end)
    monkeypatch.setattr(pipeline, "discover", lambda c: [asset])
    clock = Clock()
    waits = []

    def wait(seconds):
        assert requests == ["/jan/once429.nc"]
        state = json.loads((root / "metadata/ncar/ncss-cooldown.json").read_text(encoding="utf-8"))
        assert state["error_code"] == "http_rate_limited"
        waits.append(seconds)
        clock.sleep(seconds)

    monkeypatch.setattr(operation, "time", SimpleNamespace(time=clock, sleep=wait))
    monkeypatch.setattr(pipeline, "TransferScheduler", partial(
        pipeline.TransferScheduler, clock=clock, wall_clock=clock, sleep=clock.sleep))
    args = ["download", "--config", str(path), "--rate-limit-cooldown-seconds", "60",
            "--success-interval-seconds", "1", "--max-rate-limit-pauses", "1"]
    assert cli_main(args) == 0
    assert sum(waits) == 90
    published = status(config)
    assert published["counts"] == {"registered": 1}
    assert cli_main(args) == 0
    assert status(config)["units"] == published["units"]
    assert requests == ["/jan/once429.nc"] * 2


def test_real_publication_and_offline_reuse(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start="2020-01-31T23:00:00Z", end="2020-02-01T00:00:00Z")
    monkeypatch.setattr(pipeline, "discover", lambda c: [unit_asset(base, "jan", "t2m", c.start, c.end)])
    first = operation.download(config, success_interval_seconds=0.01)
    assert first["status"] == "complete"
    assert operation.download(config, success_interval_seconds=0.01)["products"] == first["products"]
    assert requests == ["/jan/t2m.nc"]


@pytest.mark.parametrize("options", [{"success_interval_seconds": 0},
    {"rate_limit_cooldown_seconds": float("nan")}, {"max_rate_limit_pauses": -1}])
def test_invalid_controls(tmp_path, options):
    with pytest.raises(ValueError):
        operation.download(make_config(tmp_path), **options)
