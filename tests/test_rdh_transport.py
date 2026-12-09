"""Exercise the upstream transport with real HTTP and NetCDF files."""

from datetime import UTC, datetime
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import socket
import socketserver
from threading import Event, Thread
from time import sleep

import httpx
import numpy as np
import pytest
import xarray as xr

from researchdatahub.config.models import TransferConfig
from researchdatahub.core.errors import RetryableTransportError
from researchdatahub.core.models import AcquisitionTask, SourceAsset, SourceMetadata, TransferStatus
from researchdatahub.transfer import (
    HttpTransportAdapter,
    RetryableTransferError,
    RetryPolicy,
    TransferEventSink,
    TransferCancelledError,
    part_path_for,
    sidecar_path_for,
)
from era5grits.transfer import WholeFileTransport, WholeFileTransferConfig


@pytest.fixture
def netcdf_server(tmp_path):
    values = np.arange(24 * 64 * 64, dtype="float32").reshape(24, 64, 64)
    source = tmp_path / "source.nc"
    xr.Dataset(
        {"VAR_2T": (("time", "latitude", "longitude"), values)},
        coords={
            "time": np.arange("2020-01-01", "2020-01-02", dtype="datetime64[h]"),
            "latitude": 30 + np.arange(64) * 0.25,
            "longitude": 100 + np.arange(64) * 0.25,
        },
    ).to_netcdf(source, engine="netcdf4", format="NETCDF3_64BIT")
    body = source.read_bytes()
    requests = []
    range_truncations = {}

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.respond(False)

        def do_GET(self):
            self.respond(True)

        def respond(self, send_body):
            range_header = self.headers.get("Range")
            requests.append((self.command, self.path, range_header))
            if range_header:
                range_start, range_end = range_header.split("=", 1)[1].split("-", 1)
                start = int(range_start)
                end = int(range_end) if range_end else len(body) - 1
            else:
                start, end = 0, len(body) - 1
            range_body = body[start:end + 1]
            self.send_response(206 if range_header else 200)
            self.send_header("Content-Type", "application/x-netcdf")
            self.send_header("Content-Length", str(len(range_body)))
            self.send_header("ETag", '"fixture-v1"')
            self.send_header("Accept-Ranges", "bytes")
            if range_header:
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(body)}")
            self.end_headers()
            if send_body:
                try:
                    if self.path == "/slow.nc":
                        self.wfile.write(range_body[:1024])
                        self.wfile.flush()
                        sleep(0.2)
                        self.wfile.write(range_body[1024:])
                    elif self.path == "/range-truncated.nc":
                        count = range_truncations.get(self.path, 0)
                        range_truncations[self.path] = count + 1
                        self.wfile.write(range_body[:len(range_body) // 2] if count == 0 else range_body)
                    else:
                        payload = body[:len(body) // 2] if self.path == "/truncated.nc" else range_body
                        self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    pass  # The cancellation test deliberately closes the client connection.

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", body, values, requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def make_asset(url, size, *, dynamic=False):
    now = datetime.now(UTC)
    metadata = SourceMetadata(
        source_id="ncar",
        display_name="Local transport fixture",
        provider="test",
        access_route="https",
        dataset_id="d633000",
        origin_uri=url,
        retrieved_at=now,
        extensions=(
            {"transfer.head_probe": "skip", "transfer.dynamic_size": True} if dynamic else {}
        ),
    )
    return SourceAsset(
        asset_id="fixture-asset",
        source_id="ncar",
        dataset_id="d633000",
        access_route="https",
        origin_uri=url,
        file_name="fixture.nc",
        size_bytes=size,
        metadata=metadata,
        discovered_at=now,
    )


def make_task(asset):
    return AcquisitionTask(
        task_id="fixture-task", plan_id="fixture-plan", request_id="fixture-request", asset=asset
    )


def make_transport(*, read_timeout_seconds=2, pool_timeout_seconds=5, max_connections=8, **kwargs):
    return HttpTransportAdapter(
        config=TransferConfig(
            connect_timeout_seconds=2, read_timeout_seconds=read_timeout_seconds,
            pool_timeout_seconds=pool_timeout_seconds, max_connections=max_connections,
            chunk_size_bytes=65536,
        ),
        retry=RetryPolicy(max_attempts=1),
        trust_env=False,
        **kwargs,
    )


def make_whole_file_transport(*, event_sink=None, read_timeout_seconds=2):
    return WholeFileTransport(
        config=WholeFileTransferConfig(
            connect_timeout_seconds=2, read_timeout_seconds=read_timeout_seconds,
            pool_timeout_seconds=5, max_connections=4, chunk_size_bytes=65536,
        ),
        retry=RetryPolicy(max_attempts=1),
        event_sink=event_sink,
        trust_env=False,
    )


def active_pool_connections(transport):
    pool = transport._client._transport._pool
    return sum(not connection.is_idle() for connection in pool.connections)


def test_pool_connections_are_released_after_body_errors(netcdf_server, tmp_path):
    base, body, _, _ = netcdf_server
    cases = [
        ("/truncated.nc", 2, "protocol_error"),
        ("/slow.nc", 0.05, "timeout_read"),
    ]

    for path, read_timeout, expected_code in cases:
        asset = make_asset(base + path, len(body))
        recovery_asset = make_asset(base + "/recovery.nc", len(body))
        destination = tmp_path / f"{expected_code}.nc"
        with make_transport(read_timeout_seconds=read_timeout, max_connections=1) as transport:
            pool = transport._client._transport._pool
            with pytest.raises(RetryableTransferError) as error:
                transport.transfer(asset, destination, task=make_task(asset))

            assert error.value.error_code == expected_code
            assert active_pool_connections(transport) == 0
            assert not pool._requests

            result = transport.transfer(recovery_asset, destination, task=make_task(recovery_asset))
            assert result.status == TransferStatus.SUCCEEDED

            assert active_pool_connections(transport) == 0
            assert not pool._requests


def test_http_transport_pool_tracks_active_stream(netcdf_server):
    base, _, _, _ = netcdf_server
    with make_transport() as transport, transport._client.stream("GET", base + "/slow.nc") as response:
        assert response.status_code == 200
        client_transport = transport._client._transport_for_url(httpx.URL(base + "/slow.nc"))
        pool = client_transport._pool
        with pool._optional_thread_lock:
            connections = list(pool.connections)
            requests = list(pool._requests)
            active_connections = sum(not connection.is_idle() for connection in connections)
            active_requests = sum(not request.is_queued() for request in requests)

    assert type(client_transport).__name__ == "HTTPTransport"
    assert len(connections) == 1
    assert active_connections == 1
    assert active_requests == 1


def test_connect_timeout_does_not_leave_a_pool_lease(netcdf_server, tmp_path, monkeypatch):
    base, body, _, _ = netcdf_server
    asset = make_asset(base + "/connect-timeout.nc", len(body))
    destination = tmp_path / "connect-timeout.nc"
    with make_transport(max_connections=1) as transport:
        pool = transport._client._transport._pool
        original_head = transport._client.head

        def fail_once(url, *args, **kwargs):
            monkeypatch.setattr(transport._client, "head", original_head)
            request = httpx.Request("HEAD", url)
            raise httpx.ConnectTimeout("injected before a socket was established", request=request)

        monkeypatch.setattr(transport._client, "head", fail_once)
        with pytest.raises(RetryableTransferError) as error:
            transport.transfer(asset, destination, task=make_task(asset))
        assert error.value.error_code == "timeout_connect"
        assert active_pool_connections(transport) == 0
        assert not pool._requests

        result = transport.transfer(asset, destination, task=make_task(asset))
        assert result.status == TransferStatus.SUCCEEDED
        assert active_pool_connections(transport) == 0
        assert not pool._requests


def test_proxy_tls_eof_does_not_exhaust_the_transport_pool(tmp_path):
    class CloseAfterConnect(socketserver.BaseRequestHandler):
        def handle(self):
            request = bytearray()
            while b"\r\n\r\n" not in request:
                chunk = self.request.recv(4096)
                if not chunk:
                    return
                request.extend(chunk)
            assert request.startswith(b"CONNECT ")
            self.request.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            self.request.shutdown(socket.SHUT_WR)

    class LocalProxy(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = LocalProxy(("127.0.0.1", 0), CloseAfterConnect)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    proxy = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        config = WholeFileTransferConfig(
            connect_timeout_seconds=2, read_timeout_seconds=2,
            pool_timeout_seconds=0.05, max_connections=2, chunk_size_bytes=65536,
        )
        with WholeFileTransport(
            config=config, retry=RetryPolicy(max_attempts=1), trust_env=False, proxy=proxy
        ) as transport:
            for index in range(3):
                url = f"https://era5grits-pool-replay.invalid/object-{index}"
                asset = make_asset(url, 1024)
                with pytest.raises(RetryableTransferError) as error:
                    transport.transfer(
                        asset, tmp_path / f"object-{index}.nc", task=make_task(asset)
                    )
                assert error.value.error_code == "connection_failed"

                pool = transport._client._transport_for_url(httpx.URL(url))._pool
                assert pool.connections == []
                assert not pool._requests
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_proxy_tls_eof_keeps_a_different_active_transfer_open(tmp_path):
    body = b"active-transfer"
    response_started = Event()
    release_response = Event()

    class MixedProxy(socketserver.StreamRequestHandler):
        def handle(self):
            request_line = self.rfile.readline()
            if request_line.startswith(b"CONNECT "):
                while self.rfile.readline() not in {b"\r\n", b"\n"}:
                    pass
                self.request.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                self.request.shutdown(socket.SHUT_WR)
                return

            while request_line:
                method = request_line.split(b" ", 1)[0]
                while self.rfile.readline() not in {b"\r\n", b"\n"}:
                    pass
                headers = (
                    b"HTTP/1.1 200 OK\r\n"
                    + f"Content-Length: {len(body)}\r\n".encode()
                    + b'ETag: "active-v1"\r\nAccept-Ranges: bytes\r\n\r\n'
                )
                self.request.sendall(headers)
                if method == b"HEAD":
                    request_line = self.rfile.readline()
                    continue
                response_started.set()
                if release_response.wait(2):
                    self.request.sendall(body)
                return

    class LocalProxy(socketserver.ThreadingTCPServer):
        allow_reuse_address = True
        daemon_threads = True

    server = LocalProxy(("127.0.0.1", 0), MixedProxy)
    server_thread = Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    proxy = f"http://127.0.0.1:{server.server_address[1]}"
    result, failures = [], []
    try:
        config = WholeFileTransferConfig(
            connect_timeout_seconds=2, read_timeout_seconds=2,
            pool_timeout_seconds=0.5, max_connections=2, chunk_size_bytes=65536,
        )
        with WholeFileTransport(
            config=config, retry=RetryPolicy(max_attempts=1), trust_env=False, proxy=proxy
        ) as transport:
            active_url = "http://era5grits-active.invalid/active.nc"
            active_asset = make_asset(active_url, len(body))

            def fetch_active():
                try:
                    result.append(transport.transfer(
                        active_asset, tmp_path / "active.nc", task=make_task(active_asset)
                    ))
                except Exception as error:
                    failures.append(error)

            worker = Thread(target=fetch_active)
            worker.start()
            assert response_started.wait(1)

            failed_url = "https://era5grits-pool-replay.invalid/fail.nc"
            failed_asset = make_asset(failed_url, 1024)
            with pytest.raises(RetryableTransferError) as error:
                transport.transfer(
                    failed_asset, tmp_path / "failed.nc", task=make_task(failed_asset)
                )
            assert error.value.error_code == "connection_failed"

            pool = transport._client._transport_for_url(httpx.URL(active_url))._pool
            assert pool is transport._client._transport_for_url(httpx.URL(failed_url))._pool
            assert len(pool.connections) == 1
            assert sum(not connection.is_idle() for connection in pool.connections) == 1
            assert len(pool._requests) == 1
            assert not pool._requests[0].is_queued()

            release_response.set()
            worker.join(2)
            assert not worker.is_alive()
            assert not failures
            assert result[0].status == TransferStatus.SUCCEEDED
            assert (tmp_path / "active.nc").read_bytes() == body
    finally:
        release_response.set()
        server.shutdown()
        server.server_close()
        server_thread.join()


def test_pool_timeout_waits_for_held_response_then_recovers(tmp_path):
    body = b"pool-test"
    response_started = Event()
    release_response = Event()

    class Handler(BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"pool-test-v1"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", '"pool-test-v1"')
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()
            if self.path == "/held":
                response_started.set()
                release_response.wait(2)
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    asset = make_asset(base + "/complete", len(body))
    destination = tmp_path / "complete.bin"
    try:
        with make_transport(read_timeout_seconds=2, pool_timeout_seconds=0.05,
                            max_connections=1) as transport:
            pool = transport._client._transport._pool
            with transport._client.stream("GET", base + "/held"):
                assert response_started.wait(1)
                assert active_pool_connections(transport) == 1
                with pytest.raises(RetryableTransportError) as error:
                    transport.get_remote_metadata(asset)
                assert error.value.detail["error_code"] == "timeout_pool"
                assert active_pool_connections(transport) == 1
                assert len(pool._requests) == 1
            release_response.set()
            assert active_pool_connections(transport) == 0
            assert not pool._requests

            result = transport.transfer(asset, destination, task=make_task(asset))
            assert result.status == TransferStatus.SUCCEEDED
            assert destination.read_bytes() == body
            assert active_pool_connections(transport) == 0
            assert not pool._requests
    finally:
        release_response.set()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize("dynamic", [False, True])
def test_complete_netcdf_and_ncss_head_behavior(netcdf_server, tmp_path, dynamic):
    base, body, values, requests = netcdf_server
    asset = make_asset(base + "/complete.nc", 0 if dynamic else len(body), dynamic=dynamic)
    destination = tmp_path / "download.nc"
    with make_transport() as transport:
        result = transport.transfer(asset, destination, task=make_task(asset))
        assert result.status == TransferStatus.SUCCEEDED
        assert result.actual_size == result.expected_size == len(body)
        assert sha256(destination.read_bytes()).digest() == sha256(body).digest()
        with xr.open_dataset(destination) as dataset:
            np.testing.assert_array_equal(dataset.VAR_2T.values, values)
        assert not part_path_for(destination).exists()
        assert not sidecar_path_for(destination).exists()
        assert any(method == "HEAD" for method, _, _ in requests) is not dynamic
        if not dynamic:
            count = len(requests)
            repeated = transport.transfer(asset, destination, task=make_task(asset))
            assert repeated.status == TransferStatus.SKIPPED
            assert len(requests) == count
            assert destination.read_bytes() == body


def test_whole_file_transport_uses_contiguous_finite_ranges(
    netcdf_server, tmp_path, monkeypatch
):
    base, body, values, requests = netcdf_server
    monkeypatch.setattr("era5grits.transfer._RANGE_SEGMENT_BYTES", 65536)
    events = TransferEventSink()
    asset = make_asset(base + "/finite-ranges.nc", len(body))
    destination = tmp_path / "finite-ranges.nc"

    with make_whole_file_transport(event_sink=events) as transport:
        result = transport.transfer(asset, destination, task=make_task(asset))

    expected_ranges = [
        f"bytes={start}-{min(start + 65535, len(body) - 1)}"
        for start in range(0, len(body), 65536)
    ]
    actual_ranges = [
        header for method, path, header in requests
        if method == "GET" and path == "/finite-ranges.nc"
    ]
    assert result.status == TransferStatus.SUCCEEDED
    assert actual_ranges == expected_ranges
    assert sha256(destination.read_bytes()).digest() == sha256(body).digest()
    with xr.open_dataset(destination) as dataset:
        np.testing.assert_array_equal(dataset.VAR_2T.values, values)

    range_events = [
        event for event in events.snapshot()
        if event.event_type == "http_status" and event.metadata.get("method") == "GET"
    ]
    assert [event.metadata["range_offset"] for event in range_events] == list(
        range(0, len(body), 65536)
    )
    assert all(event.metadata["status_code"] == 206 for event in range_events)


def test_whole_file_transport_resumes_after_a_truncated_finite_range(
    netcdf_server, tmp_path, monkeypatch
):
    base, body, values, requests = netcdf_server
    segment_size = 131072
    monkeypatch.setattr("era5grits.transfer._RANGE_SEGMENT_BYTES", segment_size)
    asset = make_asset(base + "/range-truncated.nc", len(body))
    destination = tmp_path / "range-truncated.nc"

    with make_whole_file_transport() as transport:
        with pytest.raises(RetryableTransferError) as failure:
            transport.transfer(asset, destination, task=make_task(asset))
        assert failure.value.error_code == "protocol_error"
        partial_size = part_path_for(destination).stat().st_size
        assert partial_size == segment_size // 2
        assert sidecar_path_for(destination).exists()

        result = transport.transfer(asset, destination, task=make_task(asset))

    starts = [0, partial_size, partial_size + segment_size,
              partial_size + 2 * segment_size]
    expected_ranges = [
        f"bytes={start}-{min(start + segment_size - 1, len(body) - 1)}"
        for start in starts
    ]
    actual_ranges = [
        header for method, path, header in requests
        if method == "GET" and path == "/range-truncated.nc"
    ]
    assert result.status == TransferStatus.SUCCEEDED
    assert result.resumed
    assert actual_ranges == expected_ranges
    assert sha256(destination.read_bytes()).digest() == sha256(body).digest()
    with xr.open_dataset(destination) as dataset:
        np.testing.assert_array_equal(dataset.VAR_2T.values, values)


def test_truncated_response_never_commits_destination(netcdf_server, tmp_path):
    base, body, _, _ = netcdf_server
    asset = make_asset(base + "/truncated.nc", 0, dynamic=True)
    destination = tmp_path / "download.nc"
    with make_transport() as transport, pytest.raises(RetryableTransferError) as failure:
        transport.transfer(asset, destination, task=make_task(asset))
    assert failure.value.result.status == TransferStatus.FAILED
    assert not destination.exists()


def test_cancelled_static_file_resumes_with_range(netcdf_server, tmp_path):
    base, body, _, requests = netcdf_server
    asset = make_asset(base + "/resume.nc", len(body))
    destination = tmp_path / "download.nc"
    cancel = Event()

    def cancel_after_first_chunk(update):
        if update.bytes_written >= 65536:
            cancel.set()

    with make_transport(on_progress=cancel_after_first_chunk) as transport:
        with pytest.raises(TransferCancelledError):
            transport.transfer(asset, destination, task=make_task(asset), cancel_event=cancel)
    assert not destination.exists()
    partial_size = part_path_for(destination).stat().st_size
    assert 0 < partial_size < len(body)
    assert sidecar_path_for(destination).exists()

    with make_transport() as transport:
        result = transport.transfer(asset, destination, task=make_task(asset))
    assert result.status == TransferStatus.SUCCEEDED
    assert result.resumed
    assert ("GET", "/resume.nc", f"bytes={partial_size}-") in requests
    assert sha256(destination.read_bytes()).digest() == sha256(body).digest()
    assert not part_path_for(destination).exists()
    assert not sidecar_path_for(destination).exists()
