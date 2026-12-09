import os

import pytest


@pytest.fixture(autouse=True)
def loopback_servers_bypass_system_proxy(monkeypatch):
    for name in ("NO_PROXY", "no_proxy"):
        entries = [entry.strip() for entry in os.environ.get(name, "").split(",") if entry.strip()]
        normalized = {entry.lower() for entry in entries}
        for host in ("127.0.0.1", "localhost"):
            if host not in normalized:
                entries.append(host)
        monkeypatch.setenv(name, ",".join(entries))
