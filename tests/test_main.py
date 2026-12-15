import os
import threading

import pytest

from sock import DiscoveryChannel
from src.main import (
    ReceiveDiscoveryChannel,
    ReceiveSession,
    calculate_transfer_progress,
    merge_selected_paths,
    run_receive_loop,
    validate_directory_access,
    validate_directory_writable,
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


def test_validate_directory_access_does_not_follow_symlink_loops(tmp_path):
    loop = tmp_path / "loop"
    loop.symlink_to(loop)

    validate_directory_access(str(tmp_path))


def test_validate_directory_writable_accepts_writable_folder(tmp_path):
    validate_directory_writable(str(tmp_path))


def test_calculate_transfer_progress_advances_within_each_file():
    assert calculate_transfer_progress(0, 100, 1000) == 0.1
    assert calculate_transfer_progress(0, 200, 1000) == 0.2
    assert calculate_transfer_progress(1, 100, 1000) == 1.1


@pytest.mark.parametrize("error_type", [OSError, RuntimeError])
def test_receive_broadcast_reports_errors(monkeypatch, error_type):
    session = ReceiveSession()
    discovery = ReceiveDiscoveryChannel(session)

    def fail_broadcast(*args):
        assert len(args) == 2
        raise error_type("network unavailable")

    monkeypatch.setattr(DiscoveryChannel, "_broadcast", fail_broadcast)
    discovery.broadcast()
    thread = discovery._thread
    assert thread is not None
    thread.join(timeout=1)

    assert not thread.is_alive()
    assert isinstance(session.broadcast_error, error_type)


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
    session.peer_connected.set()
    calls = []
    starts = []
    progress = []
    byte_progress = []
    idle = []

    class Receiver:
        def receive(self, **kwargs):
            calls.append(kwargs)
            if len(calls) == 1:
                kwargs["on_start"]()
                kwargs["on_progress"](0, 1, "example.txt")
                kwargs["byte_on_progress"](128, 1024)
                kwargs["on_progress"](1, 1, "example.txt")
            else:
                session.cancel_event.set()

    run_receive_loop(
        Receiver(),
        session,
        "/tmp",
        lambda: starts.append(True),
        lambda received, total, filename: progress.append((received, total, filename)),
        lambda amount, total: byte_progress.append((amount, total)),
        lambda: idle.append(True),
    )

    assert len(calls) == 2
    assert starts == [True]
    assert progress == [(0, 1, "example.txt"), (1, 1, "example.txt")]
    assert byte_progress == [(128, 1024)]
    assert idle == [True]
    assert session.receive_done.is_set()


def test_receive_loop_waits_for_peer_discovery():
    session = ReceiveSession()
    receive_called = threading.Event()

    class Receiver:
        def receive(self, **kwargs):
            receive_called.set()
            session.cancel_event.set()

    worker = threading.Thread(
        target=run_receive_loop,
        args=(
            Receiver(),
            session,
            "/tmp",
            lambda: None,
            lambda *_: None,
            lambda *_: None,
            lambda: None,
        ),
        daemon=True,
    )
    worker.start()

    assert not receive_called.wait(timeout=0.05)
    session.peer_connected.set()
    worker.join(timeout=1)

    assert not worker.is_alive()
    assert receive_called.is_set()


def test_receive_loop_does_not_receive_after_broadcast_error():
    session = ReceiveSession(broadcast_error=RuntimeError("broadcast failed"))
    calls = []

    class Receiver:
        def receive(self, **kwargs):
            calls.append(kwargs)

    run_receive_loop(
        Receiver(),
        session,
        "/tmp",
        lambda: None,
        lambda *_: None,
        lambda *_: None,
        lambda: None,
    )

    assert calls == []
    assert session.receive_done.is_set()
