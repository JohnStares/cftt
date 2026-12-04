import os

import pytest

from sock import DiscoveryChannel
from src.main import (
    ReceiveDiscoveryChannel,
    ReceiveSession,
    merge_selected_paths,
    run_receive_loop,
    validate_directory_access,
)


def test_merge_selected_paths_normalizes_and_deduplicates():
    existing = ["/tmp/already-selected"]

    added = merge_selected_paths(
        existing,
        ["new-file.txt", "/tmp/already-selected", None, "new-file.txt"],
    )

    assert added == [os.path.abspath("new-file.txt")]
    assert existing == ["/tmp/already-selected"]


def test_validate_directory_access_finds_unreadable_nested_folder(tmp_path, monkeypatch):
    root = tmp_path / "mobland"
    nested = root / "private"
    nested.mkdir(parents=True)
    original_scandir = os.scandir

    def deny_nested(path):
        if os.fspath(path) == str(nested):
            raise PermissionError("storage access denied")
        return original_scandir(path)

    monkeypatch.setattr(os, "scandir", deny_nested)

    with pytest.raises(PermissionError, match="storage access denied"):
        validate_directory_access(str(root))


def test_receive_broadcast_reports_oserror(monkeypatch):
    session = ReceiveSession()
    discovery = ReceiveDiscoveryChannel(session)

    def fail_broadcast(*args):
        assert len(args) == 2
        raise OSError("network unavailable")

    monkeypatch.setattr(DiscoveryChannel, "_broadcast", fail_broadcast)
    discovery.broadcast()
    thread = discovery._thread
    assert thread is not None
    thread.join(timeout=1)

    assert not thread.is_alive()
    assert isinstance(session.broadcast_error, OSError)


def test_receive_discovery_broadcasts_only_once(monkeypatch):
    session = ReceiveSession()
    discovery = ReceiveDiscoveryChannel(session)
    calls = []

    def record_broadcast(self, pin=None):
        calls.append(pin)

    monkeypatch.setattr(DiscoveryChannel, "broadcast", record_broadcast)

    discovery.broadcast(pin="1234")
    discovery.broadcast()

    assert calls == ["1234"]


def test_receive_loop_accepts_another_transfer_until_cancelled():
    session = ReceiveSession()
    calls = []
    starts = []
    progress = []
    idle = []

    class Receiver:
        def receive(self, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                kwargs["on_start"]()
                kwargs["on_progress"](1, 1)
            else:
                session.cancel_event.set()

    run_receive_loop(
        Receiver(),
        session,
        "/tmp",
        lambda: starts.append(True),
        lambda received, total: progress.append((received, total)),
        lambda: idle.append(True),
    )

    assert len(calls) == 2
    assert starts == [True]
    assert progress == [(1, 1)]
    assert idle == [True]
    assert session.receive_done.is_set()
