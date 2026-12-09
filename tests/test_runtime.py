"""Runtime cancellation and restart without discarding scientific products."""
import json
import subprocess
import sys
from threading import Event
from types import SimpleNamespace

from dask.callbacks import Callback
import pytest
import json

from era5grits import pipeline, transfer
from era5grits.transfer import RunBudget, ResourceMonitor, BudgetExceeded
from test_transfer_budget import budget_server, Clock, run_http  # noqa: F401
from test_streaming_pipeline import monthly_server, unit_asset  # noqa: F401
from test_config_pipeline import make_config
from test_config_pipeline import hourly_asset


@pytest.mark.parametrize('rss,free,reason', [(300, 1000, 'rss_budget'), (10, 99, 'disk_free_budget')])
def test_resource_sample_cancels_before_work(tmp_path, monkeypatch, rss, free, reason):
    budget = RunBudget()
    monitor = ResourceMonitor(tmp_path, budget, max_rss_bytes=200, min_free_bytes=100)
    monitor.process = SimpleNamespace(memory_info=lambda: SimpleNamespace(rss=rss))
    monkeypatch.setattr(transfer.shutil, 'disk_usage', lambda path: SimpleNamespace(free=free))
    with pytest.raises(BudgetExceeded, match=reason):
        with monitor:
            pytest.fail('Work must not start')
    assert budget.cancel_event.is_set()
    assert monitor.latest['rss_bytes'] == rss


def test_resource_monitor_checks_time_and_preserves_cooldown(tmp_path):
    clock = Clock()
    budget = RunBudget(clock=clock, no_success_seconds=2)
    budget.check(remaining_cooldown=50)
    clock.now = 2
    monitor = ResourceMonitor(tmp_path, budget, min_free_bytes=1)
    with pytest.raises(BudgetExceeded, match='no_success_during_cooldown'):
        monitor.sample()
    assert budget.snapshot()['remaining_cooldown_seconds'] == 48


def test_active_chunk_progress_resets_no_success_budget():
    clock = Clock()
    budget = RunBudget(clock=clock, no_success_seconds=2)
    budget.begin_attempt('asset')
    budget.on_progress(SimpleNamespace(task_id='asset', bytes_written=1024))
    clock.now = 1.5
    budget.check()
    budget.on_progress(SimpleNamespace(task_id='asset', bytes_written=2048))
    clock.now = 3.4
    budget.check()
    clock.now = 3.6
    with pytest.raises(BudgetExceeded, match='no_success'):
        budget.check()


def test_process_pauses_on_first_429_and_does_not_resume_before_saved_cooldown(
    budget_server, tmp_path,
):
    base, _, requests, _ = budget_server
    config = make_config(tmp_path / "archive")
    first = hourly_asset(base + "/cooldown").model_copy(update={"asset_id": "first"})
    second = hourly_asset(base + "/next").model_copy(update={"asset_id": "second"})
    plan_path = config.output_root / "plans" / f"{config.request_id}.json"
    plan_path.parent.mkdir(parents=True)
    plan_path.write_text(json.dumps({
        "schema_version": "era5grits-plan-1",
        "request_id": config.request_id,
        "assets": [first.model_dump(mode="json"), second.model_dump(mode="json")],
    }), encoding="utf-8")

    result = pipeline.process(config, max_attempts=1, stop_on_rate_limit=True,
                              stop_on_failure=True,
                              rate_limit_cooldown_seconds=7200)

    assert result["status"] == "paused"
    assert result["pause_reason"] == "http_rate_limited"
    assert requests == {"/cooldown": 1}
    immediate_resume = pipeline.process(config, max_attempts=1, stop_on_rate_limit=True,
                                        stop_on_failure=True,
                                        rate_limit_cooldown_seconds=7200)
    assert immediate_resume["status"] == "paused"
    assert immediate_resume["pause_reason"] == "shared_cooldown_active"
    assert requests == {"/cooldown": 1}


def test_process_pauses_on_non_rate_failure_without_starting_next_asset(budget_server, tmp_path):
    base, _, requests, _ = budget_server
    config = make_config(tmp_path / "archive")
    first = hourly_asset(base + "/missing-first").model_copy(update={"asset_id": "first"})
    second = hourly_asset(base + "/next").model_copy(update={"asset_id": "second"})
    plan_path = config.output_root / "plans" / f"{config.request_id}.json"
    plan_path.parent.mkdir(parents=True)
    plan_path.write_text(json.dumps({
        "schema_version": "era5grits-plan-1",
        "request_id": config.request_id,
        "assets": [first.model_dump(mode="json"), second.model_dump(mode="json")],
    }), encoding="utf-8")

    result = pipeline.process(config, max_attempts=1, stop_on_failure=True)

    assert result["status"] == "paused"
    assert result["pause_reason"] == result["failures"][0]["assets"][0]["error_code"]
    assert requests == {"/missing-first": 1}


def test_watchdog_cancels_during_active_work(tmp_path, monkeypatch):
    budget = RunBudget()
    monitor = ResourceMonitor(tmp_path, budget, max_rss_bytes=200, min_free_bytes=1, interval=0.01)
    active = Event()
    monitor.process = SimpleNamespace(memory_info=lambda: SimpleNamespace(rss=300 if active.is_set() else 10))
    monkeypatch.setattr(transfer.shutil, 'disk_usage', lambda path: SimpleNamespace(free=1000))
    with monitor:
        active.set()
        assert budget.cancel_event.wait(2)
    assert budget.snapshot()['stop_reason'] == 'rss_budget'
    assert not monitor.thread.is_alive()


def test_retry_after_persists_across_restarts(budget_server, tmp_path):
    base, _, requests, _ = budget_server
    path = tmp_path / 'cooldown.json'
    clock = Clock()
    budget = RunBudget(clock=clock, wall_seconds=2)
    with pytest.raises(BudgetExceeded, match='wall_clock_budget'):
        run_http(base, ['cooldown'], tmp_path, budget, clock=clock, sleep=clock.sleep,
                 cooldown_path=path, wall_clock=lambda: 1800000000 + clock.now)
    assert path.exists()
    restarted = Clock()
    second = RunBudget(clock=restarted, wall_seconds=3)
    with pytest.raises(BudgetExceeded, match='wall_clock_budget'):
        run_http(base, ['good'], tmp_path, second, clock=restarted, sleep=restarted.sleep,
                 cooldown_path=path, wall_clock=lambda: 1800000002 + restarted.now)
    assert requests == {'/cooldown': 1}
    child = subprocess.run([sys.executable, '-c', '''
import sys
from pathlib import Path
from era5grits.transfer import RunBudget, TransferScheduler, BudgetExceeded
now = [0.0]
clock = lambda: now[0]
budget = RunBudget(clock=clock, wall_seconds=3)
def forbidden(asset):
    raise AssertionError('Request submitted before persisted cooldown expired')
scheduler = TransferScheduler(1, budget=budget, clock=clock,
    sleep=lambda seconds: now.__setitem__(0, now[0] + seconds),
    cooldown_path=Path(sys.argv[1]), wall_clock=lambda: 1800000002 + now[0])
try:
    scheduler.run([object()], forbidden)
except BudgetExceeded:
    assert budget.snapshot()['remaining_cooldown_seconds'] > 3500
    print('persisted cooldown honored in child process')
else:
    raise AssertionError('Expected budget stop during cooldown')
''', str(path)], capture_output=True, text=True, timeout=30)
    assert child.returncode == 0, child.stdout + child.stderr
    assert 'honored in child process' in child.stdout
    third = RunBudget()
    receipts, failures = run_http(base, ['good'], tmp_path, third,
                                 cooldown_path=path, wall_clock=lambda: 1800003601)
    assert set(receipts) == {'good'} and not failures


def test_cancel_during_real_zarr_tasks_then_resume(monthly_server, monkeypatch):
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start='2020-01-31T23:00:00Z', end='2020-02-01T00:00:00Z')
    asset = unit_asset(base, 'jan', 't2m', config.start, config.end)
    monkeypatch.setattr(pipeline, 'discover', lambda c: [asset])
    budget = RunBudget()
    with Callback(posttask=lambda *args: budget.stop('controlled_dask_stop')):
        with pytest.raises(BudgetExceeded, match='controlled_dask_stop'):
            pipeline.process(config, budget=budget)
    assert not list((root / 'products').glob('*.json'))
    assert not list(root.rglob('*.zarr/.complete.json'))
    first = next((root / 'runs').glob('*/run.json'))
    assert json.loads(first.read_text())['budget']['stop_reason'] == 'controlled_dask_stop'
    progress = [json.loads(line) for line in (first.parent / 'progress.jsonl').read_text().splitlines()]
    assert progress and all(entry['chunk_bytes'] > 0 for entry in progress)
    assert sum(entry['chunk_bytes'] for entry in progress) == progress[-1]['bytes_written']
    count = len(requests)
    assert pipeline.process(config)['status'] == 'complete'
    assert len(requests) == count
    assert len(list((root / 'runs').glob('*/run.json'))) == 2
    assert json.loads(first.read_text())['status'] == 'interrupted'


def test_cancel_after_zarr_write_before_verification(monthly_server, monkeypatch):
    import xarray as xr
    base, root, requests, _, _ = monthly_server
    config = make_config(root, start='2020-01-31T23:00:00Z', end='2020-02-01T00:00:00Z')
    monkeypatch.setattr(pipeline, 'discover', lambda c: [unit_asset(base, 'jan', 't2m', c.start, c.end)])
    budget = RunBudget()
    real_write = xr.Dataset.to_zarr

    def write_and_stop(*args, **kwargs):
        result = real_write(*args, **kwargs)
        budget.stop('controlled_before_verify')
        return result

    monkeypatch.setattr(xr.Dataset, 'to_zarr', write_and_stop)
    with pytest.raises(BudgetExceeded, match='controlled_before_verify'):
        pipeline.process(config, budget=budget)
    assert not list(root.rglob('.complete.json'))
    assert not (root / 'catalog.parquet').exists()
