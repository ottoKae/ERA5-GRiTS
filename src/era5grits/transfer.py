"""Bounded, single-source scheduling around RDH single-attempt transfers."""

from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import replace
import heapq
from itertools import count
from datetime import UTC, datetime
import json
import random
import re
import shutil
from threading import Event, Lock, Thread, local
import time

import httpx
import psutil
from pydantic import Field
from researchdatahub.config.models import TransferConfig
from researchdatahub.core.errors import RetryableTransportError
from researchdatahub.transfer import (
    HttpTransportAdapter,
    RemoteStream,
    RetryableTransferError,
    TransferEventType,
    part_path_for,
    sidecar_path_for,
)
from researchdatahub.core.errors import PermanentTransportError

from researchdatahub.core.models import SourceAsset
from researchdatahub.transfer import (
    PermanentTransferError,
    RetryableTransferError,
    StorageTransferError,
    TransferCancelledError,
)


class BudgetExceeded(RuntimeError):
    """A batch stopped at its recorded resource or progress boundary."""


_RANGE_SEGMENT_BYTES = 64 * 1024**2


class WholeFileTransferConfig(TransferConfig):
    """Explicit bounded large-object policy; the upstream NCSS policy stays intact."""

    max_response_bytes: int = Field(default=8 * 1024**3, ge=1, le=64 * 1024**3)


class WholeFileTransport(HttpTransportAdapter):
    def __init__(self, *, staging_root=None, **kwargs):
        self.staging_root = staging_root
        self._transfer_context = local()
        super().__init__(**kwargs)

    def transfer(self, asset, destination, *, task, cancel_event=None):
        self._transfer_context.task_id = task.task_id
        self._transfer_context.remote_metadata = None
        try:
            return super().transfer(asset, destination, task=task, cancel_event=cancel_event)
        except RetryableTransferError as error:
            if error.error_code in {"connection_failed", "timeout_connect"}:
                self._discard_unbound_connections(asset.origin_uri)
            raise
        finally:
            self._transfer_context.__dict__.clear()

    def _discard_unbound_connections(self, origin_uri):
        pool = self._client._transport_for_url(httpx.URL(origin_uri))._pool
        with pool._optional_thread_lock:
            bound_ids = {
                id(request.connection)
                for request in pool._requests
                if request.connection is not None
            }
            orphaned = [
                connection
                for connection in pool._connections
                if id(connection) not in bound_ids
                and not connection.is_idle()
                and not connection.is_available()
                and not connection.is_closed()
            ]
            for connection in orphaned:
                pool._connections.remove(connection)
            closing = pool._assign_requests_to_connections()
        for connection in (*orphaned, *closing):
            connection.close()

    def get_remote_metadata(self, asset):
        try:
            metadata = super().get_remote_metadata(asset)
        except RetryableTransportError as error:
            if self.staging_root is not None:
                destination = self.staging_root / asset.asset_id / asset.file_name
                part = part_path_for(destination)
                sidecar = sidecar_path_for(destination)
                if part.is_file() and part.stat().st_size > 0 and sidecar.is_file():
                    error.detail["era5grits_preserve_previous_partial"] = True
            raise
        if metadata.size_bytes is None or metadata.size_bytes > self.config.max_response_bytes:
            raise PermanentTransportError("Whole file has unknown size or exceeds max_file_mb",
                detail={"error_code": "response_too_large", "size_bytes": metadata.size_bytes})
        if metadata.size_bytes != asset.size_bytes:
            raise PermanentTransportError("Whole-file size differs from frozen catalogue; refresh explicitly",
                detail={"error_code": "size_mismatch", "size_bytes": metadata.size_bytes})
        self._transfer_context.remote_metadata = metadata
        return metadata

    @contextmanager
    def _open_stream(self, asset, *, offset, expected_total, cancel_event) -> Iterator[RemoteStream]:
        metadata = getattr(self._transfer_context, "remote_metadata", None)
        etag = metadata.etag if metadata is not None else None
        total = metadata.size_bytes if metadata is not None else None
        if (
            metadata is None
            or metadata.accepts_ranges is not True
            or total is None
            or total <= 0
            or offset >= total
            or etag is None
            or etag.strip().lower().startswith("w/")
        ):
            with super()._open_stream(
                asset, offset=offset, expected_total=expected_total, cancel_event=cancel_event
            ) as stream:
                yield stream
            return

        url = self._url(asset)
        task_id = self._transfer_context.task_id
        end = min(offset + _RANGE_SEGMENT_BYTES - 1, total - 1)
        response = self._send_bounded_range(
            url, start=offset, end=end, total=total, etag=etag,
            task_id=task_id, segment_index=0,
        )
        if response.status_code == 200 or (response.status_code == 416 and offset > 0):
            response.close()
            with super()._open_stream(
                asset, offset=offset, expected_total=expected_total, cancel_event=cancel_event
            ) as stream:
                yield stream
            return
        if response.status_code != 206:
            try:
                self._raise_for_status(response, url=url)
            finally:
                response.close()
        self._validate_bounded_range(
            response, start=offset, end=end, total=total, etag=etag, url=url
        )

        def chunks():
            current = response
            start = offset
            current_end = end
            segment_index = 0
            try:
                while True:
                    try:
                        yield from current.iter_bytes(self._config.chunk_size_bytes)
                    finally:
                        current.close()
                    if current_end == total - 1:
                        return
                    start = current_end + 1
                    current_end = min(start + _RANGE_SEGMENT_BYTES - 1, total - 1)
                    segment_index += 1
                    current = self._send_bounded_range(
                        url, start=start, end=current_end, total=total, etag=etag,
                        task_id=task_id, segment_index=segment_index,
                    )
                    if current.status_code != 206:
                        if current.status_code == 200:
                            raise RetryableTransportError(
                                f"server ignored bounded Range bytes={start}-{current_end} for {url}",
                                detail={
                                    "error_code": "protocol_error",
                                    "condition": "connection_reset",
                                    "status_code": current.status_code,
                                    "url": url,
                                },
                            )
                        self._raise_for_status(current, url=url)
                    self._validate_bounded_range(
                        current, start=start, end=current_end, total=total, etag=etag, url=url
                    )
            finally:
                current.close()

        stream_chunks = chunks()
        try:
            yield RemoteStream(
                chunks=stream_chunks,
                start_offset=offset,
                expected_total_size=total,
                resumed=offset > 0,
                http_status=None,
                resume_rejection_reason=None,
            )
        finally:
            stream_chunks.close()
            response.close()

    def _send_bounded_range(self, url, *, start, end, total, etag, task_id, segment_index):
        headers = {
            "Range": f"bytes={start}-{end}",
            "If-Range": etag,
            "Accept-Encoding": "identity",
        }
        try:
            request = self._client.build_request("GET", url, headers=headers)
            response = self._client.send(request, stream=True)
        except httpx.HTTPError as exc:
            self._raise_http_error(exc)
        self._emit(
            task_id,
            TransferEventType.HTTP_STATUS,
            f"GET range bytes={start}-{end}/{total} status={response.status_code}",
            metadata={
                "method": "GET",
                "status_code": response.status_code,
                "url": url,
                "range_offset": start,
                "range_end_inclusive": end,
                "range_total": total,
                "segment_index": segment_index,
            },
        )
        return response

    def _validate_bounded_range(self, response, *, start, end, total, etag, url):
        content_range = re.fullmatch(
            r"bytes (\d+)-(\d+)/(\d+)", response.headers.get("content-range", "").strip()
        )
        content_length = response.headers.get("content-length", "")
        content_encoding = response.headers.get("content-encoding", "identity").strip().lower()
        valid = (
            content_range is not None
            and tuple(map(int, content_range.groups())) == (start, end, total)
            and content_length.isdigit()
            and int(content_length) == end - start + 1
            and response.headers.get("etag") == etag
            and content_encoding in {"", "identity"}
        )
        if not valid:
            response.close()
            raise RetryableTransportError(
                f"invalid bounded Range response for bytes={start}-{end} from {url}",
                detail={
                    "error_code": "protocol_error",
                    "condition": "connection_reset",
                    "status_code": response.status_code,
                    "url": url,
                },
            )

    def _failure_from_transport(self, error, state):
        failure = super()._failure_from_transport(error, state)
        if error.detail.get("era5grits_preserve_previous_partial") and failure.retryable:
            failure = replace(failure, keep_part=True)
        return failure


class RunBudget:
    """Limits one NCSS run; byte counts cover chunks delivered to RDH's writer."""

    def __init__(self, *, wall_seconds=6 * 3600, no_success_seconds=1800,
                 max_data_bytes=2 * 1024**3, max_consecutive_failures=3,
                 clock=time.monotonic):
        if min(wall_seconds, no_success_seconds, max_data_bytes, max_consecutive_failures) <= 0:
            raise ValueError("Run budget limits must be positive")
        self.clock = clock
        self.started_at = self.last_success_at = self.last_progress_at = clock()
        self.wall_seconds, self.no_success_seconds = wall_seconds, no_success_seconds
        self.max_data_bytes = max_data_bytes
        self.max_consecutive_failures = max_consecutive_failures
        self.cancel_event = Event()
        self.lock = Lock()
        self.reason = None
        self.cooldown_until = self.started_at
        self.data_bytes = self.successes = self.consecutive_failures = 0
        self.attempt_bytes = {}

    def begin_attempt(self, asset_id):
        with self.lock:
            self.attempt_bytes[asset_id] = 0

    def on_progress(self, update):
        with self.lock:
            previous = self.attempt_bytes.get(update.task_id, 0)
            new_bytes = update.bytes_written - previous
            self.data_bytes += new_bytes
            self.attempt_bytes[update.task_id] = update.bytes_written
            if new_bytes > 0:
                self.last_progress_at = self.clock()
            reached = self.data_bytes >= self.max_data_bytes
        if reached:
            self.stop("data_chunk_budget")

    def on_transfer_event(self, event):
        # RDH emits the verified Range offset before progress. A rejected Range
        # restarts from zero and its replacement response must be counted in full.
        if event.event_type in {"started", "resumed", "resume_rejected"}:
            with self.lock:
                self.attempt_bytes[event.task_id] = (
                    event.metadata["offset"] if event.event_type == "resumed" else 0)

    def succeeded(self, asset_id):
        with self.lock:
            self.last_success_at = self.clock()
            self.last_progress_at = self.last_success_at
            self.successes += 1
            self.consecutive_failures = 0
            self.attempt_bytes.pop(asset_id, None)

    def failed(self, asset_id):
        with self.lock:
            self.consecutive_failures += 1
            self.attempt_bytes.pop(asset_id, None)
            reached = self.consecutive_failures >= self.max_consecutive_failures
        if reached:
            self.stop("consecutive_asset_failures")

    def stop(self, reason):
        with self.lock:
            if self.reason is None:
                self.reason = reason
            self.cancel_event.set()

    def check(self, *, remaining_cooldown=None):
        now = self.clock()
        with self.lock:
            if remaining_cooldown is not None:
                self.cooldown_until = now + max(0, remaining_cooldown)
            remaining_cooldown = max(0, self.cooldown_until - now)
            reason = self.reason
            if reason is None and now - self.started_at >= self.wall_seconds:
                reason = "wall_clock_budget"
            if reason is None and now - self.last_progress_at >= self.no_success_seconds:
                reason = "no_success_during_cooldown" if remaining_cooldown > 0 else "no_success"
        if reason is not None:
            self.stop(reason)
            raise BudgetExceeded(f"{reason}; remaining_cooldown_seconds={max(0, remaining_cooldown):.3f}")

    def check_crop(self):
        try:
            self.check()
        except BudgetExceeded:
            if self.reason in {"wall_clock_budget", "data_chunk_budget", "no_success",
                               "no_success_during_cooldown"}:
                return
            raise

    def snapshot(self):
        now = self.clock()
        with self.lock:
            return {
                "stop_reason": self.reason, "elapsed_seconds": now - self.started_at,
                "seconds_since_success": now - self.last_success_at,
                "seconds_since_progress": now - self.last_progress_at,
                "remaining_cooldown_seconds": max(0, self.cooldown_until - now),
                "data_chunk_bytes": self.data_bytes, "successful_assets": self.successes,
                "consecutive_failed_assets": self.consecutive_failures,
                "limits": {"wall_seconds": self.wall_seconds,
                           "no_success_seconds": self.no_success_seconds,
                           "data_chunk_bytes": self.max_data_bytes,
                           "consecutive_failed_assets": self.max_consecutive_failures},
                "byte_scope": "Payload chunks written by RDH, including failed attempts and excluding verified resume offsets; "
                              "excludes headers, error pages and undelivered transport fragments. "
                              "Cancellation is observed at chunk boundaries, not an exact wire-byte cap.",
            }


class TransferScheduler:
    """One instance owns a source's quota and cooldown across monthly units."""

    def __init__(
        self, workers: int, *, max_attempts: int = 5,
        backoff_seconds: float = 30, backoff_max_seconds: float = 300,
        stop_on_rate_limit: bool = False, stop_on_failure: bool = False,
        rate_limit_cooldown_seconds: float = 0,
        success_interval_seconds: float = 0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        jitter: Callable[[], float] = random.random,
        budget: RunBudget | None = None,
        cooldown_path=None, wall_clock=time.time,
    ):
        if (workers < 1 or max_attempts < 1
                or min(backoff_seconds, backoff_max_seconds,
                       rate_limit_cooldown_seconds, success_interval_seconds) < 0):
            raise ValueError("workers/attempts must be positive and backoff nonnegative")
        if (stop_on_rate_limit or stop_on_failure) and workers != 1:
            raise ValueError("stop-on-failure controls require a single worker")
        if (stop_on_rate_limit or stop_on_failure) and max_attempts != 1:
            raise ValueError("stop-on-failure controls require one attempt")
        self.current_workers = workers
        self.max_attempts = max_attempts
        self.stop_on_rate_limit = stop_on_rate_limit
        self.stop_on_failure = stop_on_failure
        self.rate_limit_cooldown_seconds = rate_limit_cooldown_seconds
        self.success_interval_seconds = success_interval_seconds
        self.stopped_on_rate_limit = False
        self.stopped_on_failure = False
        self.stop_reason = None
        self.backoff_seconds = backoff_seconds
        self.backoff_max_seconds = backoff_max_seconds
        self.clock, self.sleep, self.jitter = clock, sleep, jitter
        self.next_allowed_at = 0.0
        self.events: list[dict] = []
        self.budget = budget
        self.cooldown_path, self.wall_clock = cooldown_path, wall_clock
        self.cooldown_error_code = None
        if cooldown_path is not None and cooldown_path.exists():
            state = json.loads(cooldown_path.read_text(encoding="utf-8"))
            deadline = datetime.fromisoformat(state["not_before_utc"]).timestamp()
            self.next_allowed_at = self.clock() + max(0, deadline - wall_clock())
            self.cooldown_error_code = state.get("error_code")

    def remaining_cooldown_seconds(self) -> float:
        return max(0, self.next_allowed_at - self.clock())

    def next_allowed_utc(self) -> str | None:
        remaining = self.remaining_cooldown_seconds()
        if not remaining:
            return None
        return datetime.fromtimestamp(self.wall_clock() + remaining, UTC).isoformat()

    def run(
        self, assets: Iterable[SourceAsset], fetch: Callable[[SourceAsset], dict], *,
        on_success: Callable[[SourceAsset, dict], None] | None = None,
    ) -> tuple[dict, list[dict]]:
        receipts, failures = {}, []
        remaining = iter(assets)
        exhausted = False
        retries, active = [], {}
        sequence = count()
        with ThreadPoolExecutor(max_workers=self.current_workers) as pool:
            while active or retries or not exhausted:
                now = self.clock()
                if self.budget:
                    self.budget.check(remaining_cooldown=max(0, self.next_allowed_at - now))
                if now >= self.next_allowed_at:
                    while len(active) < self.current_workers:
                        if retries and retries[0][0] <= now:
                            _, _, asset, attempt = heapq.heappop(retries)
                        elif not exhausted and len(retries) < self.current_workers:
                            try:
                                asset, attempt = next(remaining), 1
                            except StopIteration:
                                exhausted = True
                                continue
                        else:
                            break
                        if self.budget:
                            self.budget.check()
                            self.budget.begin_attempt(asset.asset_id)
                        active[pool.submit(fetch, asset)] = (asset, attempt)

                # Sleeping retries occupy no executor slot; their bounded queue
                # also prevents a fast failing source from consuming the archive.
                wake_at = max(self.next_allowed_at, retries[0][0] if retries else now)
                timeout = max(0.0, wake_at - self.clock())
                if not active:
                    if retries or not exhausted:
                        self.sleep(min(timeout, 1) if self.budget else timeout)
                    continue
                if len(active) >= self.current_workers or (exhausted and not retries):
                    timeout = None
                if self.budget:
                    timeout = 1 if timeout is None else min(timeout, 1)
                completed, _ = wait(active, timeout=timeout, return_when=FIRST_COMPLETED)
                for future in completed:
                    asset, attempt = active.pop(future)
                    try:
                        receipt = future.result()
                        receipts[asset.asset_id] = receipt
                        if self.budget:
                            self.budget.succeeded(asset.asset_id)
                        if self.success_interval_seconds:
                            self.next_allowed_at = max(
                                self.next_allowed_at,
                                self.clock() + self.success_interval_seconds,
                            )
                            self.cooldown_error_code = "success_interval"
                            self._save_cooldown_state()
                            self.events.append({
                                "event": "success_interval_applied",
                                "asset_id": asset.asset_id,
                                "seconds": self.success_interval_seconds,
                                "not_before_utc": self.next_allowed_utc(),
                            })
                        if on_success is not None:
                            on_success(asset, receipt)
                    except TransferCancelledError:
                        if self.budget:
                            self.budget.check(remaining_cooldown=max(0, self.next_allowed_at - self.clock()))
                        raise
                    except RetryableTransferError as error:
                        delay = min(
                            self.backoff_max_seconds,
                            self.backoff_seconds * 2 ** (attempt - 1) * (0.75 + self.jitter() / 2),
                        )
                        is_rate_limited = error.error_code == "http_rate_limited"
                        delay = max(
                            delay,
                            error.retry_after_seconds or 0,
                            self.rate_limit_cooldown_seconds if is_rate_limited else 0,
                        )
                        ready_at = self.clock() + delay
                        if is_rate_limited or error.retry_after_seconds is not None:
                            self.next_allowed_at = max(self.next_allowed_at, ready_at)
                            self.cooldown_error_code = error.error_code
                            self._save_cooldown_state(error.retry_after_seconds)
                        if is_rate_limited:
                            self.current_workers = max(1, self.current_workers // 2)
                        event = {
                            "asset_id": asset.asset_id, "attempt": attempt,
                            "error_code": error.error_code,
                            "retry_after_seconds": error.retry_after_seconds,
                            "delay_seconds": delay, "workers": self.current_workers,
                        }
                        if self.stop_on_failure or (self.stop_on_rate_limit and is_rate_limited):
                            failures.append(self._failure(asset, attempt, error, retryable=True))
                            self.events.append({"event": "failed", **event})
                            self.stop_reason = error.error_code
                            self.stopped_on_failure = True
                            self.stopped_on_rate_limit = is_rate_limited
                            exhausted = True
                            retries.clear()
                            if self.budget:
                                self.budget.failed(asset.asset_id)
                        elif attempt < self.max_attempts:
                            heapq.heappush(retries, (ready_at, next(sequence), asset, attempt + 1))
                            self.events.append({"event": "retry_scheduled", **event})
                        else:
                            failures.append(self._failure(asset, attempt, error, retryable=True))
                            self.events.append({"event": "failed", **event})
                            if self.budget:
                                self.budget.failed(asset.asset_id)
                    except (PermanentTransferError, StorageTransferError) as error:
                        failure = self._failure(asset, attempt, error, retryable=False)
                        failures.append(failure)
                        self.events.append({"event": "failed", **failure})
                        if self.stop_on_failure:
                            self.stop_reason = error.error_code
                            self.stopped_on_failure = True
                            exhausted = True
                            retries.clear()
                        if self.budget:
                            self.budget.failed(asset.asset_id)
                if self.budget:
                    self.budget.check(remaining_cooldown=max(0, self.next_allowed_at - self.clock()))
        return receipts, failures

    def _save_cooldown_state(self, retry_after_seconds=None):
        if self.cooldown_path is None:
            return
        deadline = self.wall_clock() + max(0, self.next_allowed_at - self.clock())
        state = {"source": "NCAR GDEX NCSS",
                 "not_before_utc": datetime.fromtimestamp(deadline, UTC).isoformat(),
                 "error_code": self.cooldown_error_code,
                 "retry_after_seconds": retry_after_seconds}
        self.cooldown_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.cooldown_path.with_suffix(".partial")
        temporary.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
        temporary.replace(self.cooldown_path)

    @staticmethod
    def _failure(asset: SourceAsset, attempt: int, error: Exception, *, retryable: bool) -> dict:
        return {
            "asset_id": asset.asset_id, "url": asset.origin_uri, "attempts": attempt,
            "error_code": error.error_code, "error": str(error), "retryable": retryable,
        }


class ResourceMonitor:
    """Sample the current process and output disk; cancel at cooperative boundaries."""

    def __init__(self, root, budget, *, max_rss_bytes=2 * 1024**3,
                 min_free_bytes=20 * 1024**3, interval=1):
        self.root, self.budget = root, budget
        self.max_rss_bytes, self.min_free_bytes, self.interval = max_rss_bytes, min_free_bytes, interval
        self.process = psutil.Process()
        self.peak = 0
        self.output_reserve_bytes = 0
        self.latest = {}
        self.finished = Event()
        self.thread = Thread(target=self._watch, daemon=True)

    def sample(self):
        rss = self.process.memory_info().rss
        free = shutil.disk_usage(self.root).free
        self.peak = max(self.peak, rss)
        self.latest = {"sampled_at": datetime.now(UTC).isoformat(), "rss_bytes": rss,
                       "peak_rss_bytes": self.peak, "disk_free_bytes": free,
                       "rss_limit_bytes": self.max_rss_bytes, "disk_reserve_bytes": self.min_free_bytes,
                       "output_reserve_bytes": self.output_reserve_bytes}
        if rss >= self.max_rss_bytes:
            self.budget.stop("rss_budget")
        if free < self.min_free_bytes + self.output_reserve_bytes:
            self.budget.stop("disk_free_budget")
        self.budget.check()

    def _watch(self):
        while not self.finished.wait(self.interval):
            try:
                self.sample()
            except BudgetExceeded:
                return
            except Exception as error:
                self.latest = {**self.latest, "monitor_error": f"{type(error).__name__}: {error}"}
                self.budget.stop("resource_monitor_error")
                return

    def __enter__(self):
        self.sample()
        self.thread.start()
        return self

    def __exit__(self, *args):
        self.finished.set()
        self.thread.join()
