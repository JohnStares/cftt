import asyncio
import logging
import math
import os
import random
import tempfile
import threading
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

import flet as ft

try:
    # This import is for when it is packaged for
    # either mobile or iOS
    from sock import DiscoveryChannel, CFTT
except ModuleNotFoundError as ex:
    if ex.name != "sock":
        raise
    # This import is used for development
    # when called from the main.py file in
    # the root dir
    from src.sock import DiscoveryChannel, CFTT


channel = DiscoveryChannel()
sock = CFTT()
sender_scan_lock = threading.Lock()

BLUE = ft.Colors.BLUE_600
DESKTOP = {ft.PagePlatform.WINDOWS, ft.PagePlatform.MACOS, ft.PagePlatform.LINUX}
ANDROID_DOWNLOADS = "/storage/emulated/0/Download"


def merge_selected_paths(existing: list[str], selected: list[str | None]) -> list[str]:
    known = set(existing)
    added = []
    for path in selected:
        if not path:
            continue
        absolute_path = os.path.abspath(path)
        if absolute_path not in known:
            known.add(absolute_path)
            added.append(absolute_path)
    return added


def validate_directory_access(directory: str) -> None:
    with os.scandir(directory) as entries:
        for entry in entries:
            if entry.is_dir(follow_symlinks=False):
                validate_directory_access(entry.path)
            elif entry.is_file(follow_symlinks=False) and not os.access(entry.path, os.R_OK):
                raise PermissionError(f"Cannot read file: {entry.path}")


def validate_directory_writable(directory: str) -> None:
    with tempfile.NamedTemporaryFile(dir=directory, prefix=".cftt-write-test-", delete=True):
        pass


async def run_in_daemon_thread(function: Callable[[], Any]) -> Any:
    loop = asyncio.get_running_loop()
    result: asyncio.Future[Any] = loop.create_future()

    def run():
        try:
            value = function()
        except Exception as ex:
            loop.call_soon_threadsafe(set_exception, ex)
        else:
            loop.call_soon_threadsafe(set_result, value)

    def set_result(value):
        if not result.done():
            result.set_result(value)

    def set_exception(error):
        if not result.done():
            result.set_exception(error)

    threading.Thread(target=run, daemon=True).start()
    return await result


async def wait_for_thread_event(event: threading.Event, timeout: float) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout
    while not event.is_set() and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.05)
    return event.is_set()


# ----------------------------------------------------------------- backend glue
def stop_channel(target: DiscoveryChannel | None = None):
    try:
        (target or channel).stop()
    except Exception:
        logging.warning("Could not stop discovery channel", exc_info=True)


def log_task_failure(task: asyncio.Task) -> None:
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        logging.error(
            "Background send task failed",
            exc_info=(type(error), error, error.__traceback__),
        )


# ----------------------------------------------------------------- state
@dataclass
class ReceiveSession:
    receive_done: threading.Event = field(default_factory=threading.Event)
    cancel_event: threading.Event = field(default_factory=threading.Event)
    peer_connected: threading.Event = field(default_factory=threading.Event)
    broadcast_error: Exception | None = None
    receive_error: Exception | None = None
    discovery: DiscoveryChannel | None = None
    received_files: int = 0
    total_files: int = 0


class ReceiveDiscoveryChannel(DiscoveryChannel):
    def __init__(self, session: ReceiveSession):
        super().__init__()
        self.session = session
        self._broadcast_lock = threading.Lock()
        self._broadcast_started = False

    def broadcast(self, pin: str | None = None):
        with self._broadcast_lock:
            if self._broadcast_started:
                return
            self._broadcast_started = True
        super().broadcast(pin)

    def _broadcast(self, pin: str | None):
        try:
            super()._broadcast(pin)
        except Exception as ex:
            logging.exception("Receiver broadcast failed")
            self.session.broadcast_error = ex


class ReceiveHandler(Protocol):
    def receive(
        self,
        *,
        dest: str,
        on_start: Callable[[], None],
        on_progress: Callable[[int, int, str], None],
        byte_on_progress: Callable[[int, int], None],
    ) -> None: ...


def calculate_transfer_progress(
    completed_files: int,
    current_file_bytes: int,
    current_file_total: int,
) -> float:
    if current_file_total <= 0:
        return float(completed_files)
    fraction = min(max(current_file_bytes / current_file_total, 0.0), 1.0)
    return completed_files + fraction


def run_receive_loop(
    receiver: ReceiveHandler,
    session: ReceiveSession,
    dest: str,
    on_start: Callable[[], None],
    on_progress: Callable[[int, int, str], None],
    byte_on_progress: Callable[[int, int], None],
    on_idle: Callable[[], None],
) -> None:
    try:
        while not session.cancel_event.is_set() and session.broadcast_error is None:
            if not session.peer_connected.wait(timeout=0.25):
                continue
            if session.cancel_event.is_set() or session.broadcast_error is not None:
                break

            transfer_started = threading.Event()

            def mark_transfer_started():
                transfer_started.set()
                on_start()

            receiver.receive(
                dest=dest,
                on_start=mark_transfer_started,
                on_progress=on_progress,
                byte_on_progress=byte_on_progress,
            )
            if session.cancel_event.is_set():
                break
            if transfer_started.is_set():
                on_idle()
            else:
                session.cancel_event.wait(0.25)
    except Exception as ex:
        session.receive_error = ex
        logging.exception("Receive listener failed")
    finally:
        session.receive_done.set()


@dataclass
class AppState:
    files: list[str] = field(default_factory=list)  # kept in memory for retries
    failed_files: list[str] = field(default_factory=list)
    send_pin: str | None = None
    recv_pin: str | None = None
    dest: str = ""
    default_dest: str = ""
    route: str = "/"
    task: asyncio.Task | None = None
    on_enter: object = None
    receive: ReceiveSession | None = None
    connected_device: tuple[str, int, str] | None = None
    send_task: asyncio.Task | None = None
    sending: bool = False
    sent_files: int = 0
    send_total: int = 0
    send_filename: str = ""
    send_progress: float = 0.0
    send_file_bytes: int = 0
    send_file_total: int = 0
    receiving: bool = False
    received_files: int = 0
    receive_total: int = 0
    receive_filename: str = ""
    receive_progress: float = 0.0
    receive_file_bytes: int = 0
    receive_file_total: int = 0
    progress_expanded: bool = False
    monitor_task: asyncio.Task | None = None
    receive_generation: int = 0


# ----------------------------------------------------------------- UI helpers
def big_button(text, on_click, *, icon=None, width=150, height=70, disabled=False):
    return ft.Button(
        text,
        icon=icon,
        on_click=on_click,
        width=width,
        height=height,
        disabled=disabled,
        style=ft.ButtonStyle(
            bgcolor={
                ft.ControlState.DISABLED: ft.Colors.GREY_400,
                ft.ControlState.DEFAULT: BLUE,
            },
            color=ft.Colors.WHITE,
            shape=ft.RoundedRectangleBorder(radius=14),
            text_style=ft.TextStyle(size=20, weight=ft.FontWeight.BOLD),
        ),
    )


async def main(page: ft.Page):
    page.title = "CFTT"
    page.theme_mode = ft.ThemeMode.LIGHT
    page.window.width = 480  # ignored on mobile
    page.window.height = 780

    state = AppState()

    # ---- persistent settings + default destination ----
    try:
        prefs = ft.SharedPreferences()
    except Exception:
        logging.warning("Could not initialize shared preferences", exc_info=True)
        prefs = None
    used_documents_fallback = False
    try:
        downloads = await ft.StoragePaths().get_downloads_directory()
        if downloads is None:
            used_documents_fallback = True
            downloads = await ft.StoragePaths().get_application_documents_directory()
    except Exception:
        logging.warning("Could not resolve downloads directory", exc_info=True)
        used_documents_fallback = True
        try:
            downloads = await ft.StoragePaths().get_application_documents_directory()
        except Exception:
            logging.warning("Could not resolve application documents directory", exc_info=True)
            downloads = os.getcwd()
    if downloads is None:
        logging.warning("Application documents directory is unavailable; using current directory")
        downloads = os.getcwd()

    default_downloads = (
        ANDROID_DOWNLOADS
        if page.platform == ft.PagePlatform.ANDROID and not used_documents_fallback
        else downloads
    )
    state.default_dest = os.path.join(default_downloads, "cftt")
    saved = None
    if prefs:
        try:
            saved = await prefs.get("dest")
        except Exception:
            logging.warning("Could not load saved destination folder", exc_info=True)
    if isinstance(saved, str) and saved:
        state.dest = saved
    else:
        state.dest = state.default_dest

    async def save_dest():
        if prefs:
            try:
                await prefs.set("dest", state.dest)
            except Exception:
                logging.warning("Could not save destination folder", exc_info=True)

    # ---- navigation ----
    PARENT = {
        "/send": "/",
        "/send/pin": "/send",
        "/send/search": "/send",
        "/receive": "/",
        "/receive/session": "/",
        "/settings": "/",
    }

    def nav(route):
        async def handler(e):
            await page.push_route(route)
        return handler

    transfer_buttons: list[ft.IconButton] = []
    send_progress_text = ft.Text()
    send_progress_bar = ft.ProgressBar(value=0)
    receive_progress_text = ft.Text()
    receive_progress_bar = ft.ProgressBar(value=0)

    async def toggle_transfer_panel(e=None):
        state.progress_expanded = not state.progress_expanded
        await refresh_transfer_ui()

    transfer_panel = ft.Card(
        visible=False,
        content=ft.Container(
            padding=12,
            content=ft.Column(
                tight=True,
                controls=[
                    ft.Row(
                        alignment=ft.MainAxisAlignment.SPACE_BETWEEN,
                        controls=[
                            ft.Text("Transfers", weight=ft.FontWeight.BOLD),
                            ft.TextButton(
                                "Minimize",
                                on_click=toggle_transfer_panel,
                            ),
                        ],
                    ),
                    send_progress_text,
                    send_progress_bar,
                    receive_progress_text,
                    receive_progress_bar,
                ],
            ),
        ),
    )

    async def refresh_transfer_ui():
        active = state.sending or state.receiving
        if not active:
            state.progress_expanded = False
        for button in transfer_buttons:
            button.visible = active
            button.icon = ft.Icons.EXPAND_LESS if state.progress_expanded else ft.Icons.SYNC
        transfer_panel.visible = active and state.progress_expanded
        send_progress_text.visible = state.sending
        send_progress_bar.visible = state.sending
        send_progress_text.value = (
            f"Sending: {state.sent_files}/{state.send_total} - {state.send_filename}"
        )
        send_progress_bar.value = (
            min(state.send_progress / state.send_total, 1.0)
            if state.send_total
            else None
        )
        receive_progress_text.visible = state.receiving
        receive_progress_bar.visible = state.receiving
        receive_progress_text.value = (
            f"Receiving: {state.received_files}/{state.receive_total} - "
            f"{state.receive_filename}"
        )
        receive_progress_bar.value = (
            min(state.receive_progress / state.receive_total, 1.0)
            if state.receive_total
            else None
        )
        page.update()

    def transfer_button():
        button = ft.IconButton(
            ft.Icons.SYNC,
            tooltip="Transfer progress",
            visible=state.sending or state.receiving,
            on_click=toggle_transfer_panel,
        )
        transfer_buttons.append(button)
        return button

    def appbar(title, route):
        return ft.AppBar(
            leading=ft.IconButton(ft.Icons.ARROW_BACK, on_click=nav(PARENT[route])),
            title=ft.Text(title),
            bgcolor=BLUE,
            color=ft.Colors.WHITE,
            actions=[transfer_button()],
        )

    C = ft.CrossAxisAlignment.CENTER
    M = ft.MainAxisAlignment.CENTER

    async def cancel_peer_connection(route: str = "/"):
        if state.sending:
            page.show_dialog(
                ft.SnackBar(
                    content=ft.Text(
                        "A transfer is in progress and cannot be cancelled yet. "
                        "Wait for it to finish."
                    )
                )
            )
            return
        state.connected_device = None
        session = state.receive
        if session:
            session.cancel_event.set()
            await run_in_daemon_thread(lambda: stop_channel(session.discovery))
            if not session.receive_done.is_set():
                if not await wait_for_thread_event(session.receive_done, 5):
                    logging.warning(
                        "Receive session did not stop within five seconds; "
                        "keeping its socket-owning session registered"
                    )
            if state.monitor_task:
                state.monitor_task.cancel()
                state.monitor_task = None
            if session.receive_done.is_set():
                state.receive = None
        state.receiving = False
        state.recv_pin = None
        await refresh_transfer_ui()
        if route:
            if route == state.route:
                await route_change()
                return
            await page.push_route(route)

    def start_peer_receiver(
        on_peer: Callable[[tuple[str, int, str]], Awaitable[None]] | None = None,
        on_error: Callable[[Exception], Awaitable[None]] | None = None,
    ) -> ReceiveSession:
        current = state.receive
        if current and not current.receive_done.is_set():
            return current

        session = ReceiveSession()
        discovery = ReceiveDiscoveryChannel(session)
        receiver = CFTT()
        receiver.channel = discovery
        session.discovery = discovery
        state.receive = session

        def on_start():
            state.receive_generation += 1
            state.receiving = True
            state.received_files = 0
            state.receive_total = 0
            state.receive_filename = ""
            state.receive_progress = 0.0
            state.receive_file_bytes = 0
            state.receive_file_total = 0
            state.progress_expanded = True
            page.run_task(refresh_transfer_ui)

        def on_progress(received: int, total: int, filename: str):
            state.receiving = True
            state.received_files = received
            state.receive_total = total
            state.receive_filename = filename
            state.receive_progress = float(received)
            state.receive_file_bytes = 0
            state.receive_file_total = 0
            page.run_task(refresh_transfer_ui)

        def byte_on_progress(bytes_received: int, total_bytes: int):
            if state.receive_file_total != total_bytes:
                state.receive_file_bytes = 0
                state.receive_file_total = total_bytes
            state.receive_file_bytes += bytes_received
            state.receive_progress = calculate_transfer_progress(
                state.received_files,
                state.receive_file_bytes,
                state.receive_file_total,
            )
            page.run_task(refresh_transfer_ui)

        async def finish_receive_ui(generation: int):
            await asyncio.sleep(1)
            if (
                state.receive is session
                and state.receive_generation == generation
            ):
                state.receiving = False
                await refresh_transfer_ui()

        def on_idle():
            page.run_task(finish_receive_ui, state.receive_generation)

        try:
            discovery.broadcast(pin=state.recv_pin)
        except Exception as ex:
            session.broadcast_error = ex
            session.receive_done.set()
            logging.exception("Could not start receiver broadcast")
            return session

        threading.Thread(
            target=run_receive_loop,
            args=(
                receiver,
                session,
                state.dest,
                on_start,
                on_progress,
                byte_on_progress,
                on_idle,
            ),
            daemon=True,
        ).start()

        async def monitor_peer():
            observed_addr = None
            while state.receive is session and not session.cancel_event.is_set():
                error = session.broadcast_error or session.receive_error
                if error is not None or session.receive_done.is_set():
                    if error is None:
                        error = RuntimeError("The receive listener stopped unexpectedly")
                    logging.error("Receive session failed: %s", error)
                    session.cancel_event.set()
                    await run_in_daemon_thread(lambda: stop_channel(session.discovery))
                    state.connected_device = None
                    state.receiving = False
                    if state.receive is session:
                        state.receive = None
                    if on_error:
                        await on_error(error)
                    else:
                        page.show_dialog(
                            ft.SnackBar(
                                content=ft.Text(
                                    f"Receive connection failed: {error}"
                                )
                            )
                        )
                    await refresh_transfer_ui()
                    break
                peer_addr = discovery.listner_addr
                if peer_addr is not None and peer_addr != observed_addr:
                    observed_addr = peer_addr
                    state.connected_device = peer_addr
                    session.peer_connected.set()
                    if on_peer:
                        await on_peer(peer_addr)
                    await refresh_transfer_ui()
                await asyncio.sleep(0.25)

        state.monitor_task = asyncio.create_task(monitor_peer())
        return session

    # ================================================================= HOME
    def home_view():
        home_controls = [
            ft.Text("CFTT", size=72, weight=ft.FontWeight.BOLD, color=ft.Colors.BLUE_700),
            ft.Container(height=40),
        ]
        if state.connected_device:
            _, _, peer_name = state.connected_device

            async def cancel_home_connection(e):
                await cancel_peer_connection("/")

            home_controls.append(
                ft.Row(
                    alignment=M,
                    controls=[
                        ft.Icon(ft.Icons.CHECK_CIRCLE, color=ft.Colors.GREEN_600),
                        ft.Text(f"Connected to {peer_name}"),
                        ft.TextButton("Cancel connection", on_click=cancel_home_connection),
                    ],
                    wrap=True,
                )
            )
        home_buttons = [big_button("Send", nav("/send"))]
        if not state.connected_device:
            home_buttons.append(big_button("Receive", nav("/receive")))
        home_controls.append(
            ft.Row(alignment=M, spacing=20, wrap=True, controls=home_buttons) #pyright: ignore
        )
        return ft.View(
            route="/",
            appbar=ft.AppBar(
                bgcolor=ft.Colors.TRANSPARENT,
                actions=[
                    transfer_button(),
                    ft.IconButton(ft.Icons.SETTINGS, tooltip="Settings", on_click=nav("/settings")),
                ],
            ),
            vertical_alignment=M,
            horizontal_alignment=C,
            controls=home_controls,
        )

    # ================================================================= SEND: pick files
    def files_view():
        file_list = ft.Column(expand=True, scroll=ft.ScrollMode.AUTO, spacing=0)
        folder_error = ft.Text(color=ft.Colors.RED_600, visible=False)

        async def start_sending(e):
            route = "/send/search" if state.connected_device else "/send/pin"
            await page.push_route(route)

        async def cancel_connection(e):
            await cancel_peer_connection("/")

        send_btn = big_button("Send", start_sending, icon=ft.Icons.SEND, width=300, height=60)

        def remover(path):
            def _remove(e):
                state.files.remove(path)
                state.failed_files = [
                    failed_path
                    for failed_path in state.failed_files
                    if failed_path != path
                ]
                refresh()
                page.update()
            return _remove

        def refresh():
            if state.files:
                file_list.controls = [
                    ft.ListTile(
                        leading=ft.Icon(
                            ft.Icons.FOLDER
                            if os.path.isdir(p)
                            else ft.Icons.INSERT_DRIVE_FILE
                        ),
                        title=ft.Text(
                            os.path.basename(os.path.normpath(p)) or p,
                            max_lines=1,
                            overflow=ft.TextOverflow.ELLIPSIS,
                        ),
                        subtitle=ft.Text(p, size=11, max_lines=1, overflow=ft.TextOverflow.ELLIPSIS),
                        trailing=ft.IconButton(ft.Icons.DELETE, on_click=remover(p)),
                    )
                    for p in state.files
                ]
            else:
                file_list.controls = [
                    ft.Container(ft.Text("No files selected yet", italic=True), padding=30, alignment=ft.Alignment.CENTER)
                ]
            send_btn.disabled = not state.files

        async def add_files(e):
            picked = await ft.FilePicker().pick_files(allow_multiple=True)
            if not picked:
                return
            if state.failed_files:
                state.files = list(state.failed_files)
                state.failed_files.clear()
            paths = await run_in_daemon_thread(
                lambda: merge_selected_paths(
                    state.files,
                    [file.path for file in picked],
                )
            )
            state.files.extend(paths)
            refresh()
            page.update()

        async def add_directory(e):
            directory = await ft.FilePicker().get_directory_path()
            if not directory:
                return

            root = os.path.abspath(directory)
            try:
                await run_in_daemon_thread(
                    lambda: validate_directory_access(root)
                )
            except (OSError, RecursionError) as ex:
                folder_error.value = f"Cannot read this folder: {ex}."
                folder_error.visible = True
                page.update()
                return

            folder_error.visible = False
            if state.failed_files:
                state.files = list(state.failed_files)
                state.failed_files.clear()

            if root not in state.files:
                state.files.append(root)
            refresh()
            page.update()

        refresh()
        connection_controls = []
        if state.connected_device:
            _, _, device_name = state.connected_device
            connection_controls = [
                ft.Row(
                    alignment=M,
                    controls=[
                        ft.Icon(ft.Icons.CHECK_CIRCLE, color=ft.Colors.GREEN_600),
                        ft.Text(f"Remembered device: {device_name}"),
                        ft.TextButton("Cancel connection", on_click=cancel_connection),
                    ],
                    wrap=True,
                )
            ]
        return ft.View(
            route="/send",
            appbar=appbar("Select files", "/send"),
            horizontal_alignment=C,
            controls=[
                ft.Row(
                    alignment=M,
                    wrap=True,
                    controls=[
                        ft.Button("Add files", icon=ft.Icons.ADD, on_click=add_files),
                        ft.Button(
                            "Add folder",
                            icon=ft.Icons.FOLDER_OPEN,
                            on_click=add_directory,
                            visible=page.platform
                            not in {ft.PagePlatform.ANDROID, ft.PagePlatform.IOS},
                        ),
                    ],
                ),
                *connection_controls,
                folder_error,
                file_list,
                send_btn,
            ],
        )

    # ================================================================= PIN page (shared)
    def pin_view(route, title, on_pin, on_skip):
        pin_field = ft.TextField(
            label="PIN", password=True, can_reveal_password=True,
            width=280, text_align=ft.TextAlign.CENTER,
        )
        use_btn = big_button("Use PIN", None, width=280, height=56, disabled=True)

        def changed(e):
            use_btn.disabled = not pin_field.value.strip()
            use_btn.update()

        async def use_pin(e):
            value = pin_field.value.strip()
            if value:
                await on_pin(value)

        async def skip(e):
            await on_skip()

        pin_field.on_change = changed
        use_btn.on_click = use_pin
        return ft.View(
            route=route,
            appbar=appbar(title, route),
            vertical_alignment=M,
            horizontal_alignment=C,
            controls=[
                ft.Icon(ft.Icons.LOCK_OUTLINE, size=56, color=BLUE),
                ft.Text("Use a PIN to connect directly?", size=20, text_align=ft.TextAlign.CENTER),
                ft.Container(height=10),
                pin_field,
                use_btn,
                ft.TextButton("Skip", on_click=skip),
            ],
        )

    def send_pin_view():
        async def on_pin(v):
            state.send_pin = v
            await page.push_route("/send/search")

        async def on_skip():
            state.send_pin = None
            await page.push_route("/send/search")

        return pin_view("/send/pin", "Send", on_pin, on_skip)

    def receive_pin_view():
        async def on_pin(v):
            state.recv_pin = v
            await page.push_route("/receive/session")

        async def on_skip():
            state.recv_pin = None
            await page.push_route("/receive/session")

        return pin_view("/receive", "Receive", on_pin, on_skip)

    # ================================================================= SEND: radar / search
    def search_view():
        size = 260
        status = ft.Text(size=20, weight=ft.FontWeight.BOLD, text_align=ft.TextAlign.CENTER)
        body = ft.Column(horizontal_alignment=C, alignment=M, spacing=20, expand=True)

        # --- radar widget ---
        sweep = ft.Container(
            width=size, height=size,
            alignment=ft.Alignment.TOP_CENTER,
            rotate=ft.Rotate(angle=0, alignment=ft.Alignment.CENTER),
            animate_rotation=ft.Animation(4000, ft.AnimationCurve.LINEAR),
            content=ft.Container(width=3, height=size / 2, bgcolor=ft.Colors.GREEN_ACCENT_400),
        )

        def ring(d):
            return ft.Container(
                width=size, height=size, alignment=ft.Alignment.CENTER,
                content=ft.Container(
                    width=d, height=d, border_radius=d / 2,
                    border=ft.Border.all(1, ft.Colors.GREEN_700),
                ),
            )

        radar = ft.Stack(
            width=size, height=size,
            controls=[
                ft.Container(width=size, height=size, bgcolor="#0b1f14", border_radius=size / 2),
                ring(size * 0.33), ring(size * 0.66), ring(size - 2),
                sweep,
            ],
        )
        sweep_angle = {"value": 0.0}

        def add_blip():
            a = random.uniform(0, math.tau)
            r = random.uniform(0.25, 0.8) * size / 2
            radar.controls.append(
                ft.Container(
                    width=12, height=12, border_radius=6, bgcolor=ft.Colors.GREEN_ACCENT_400,
                    left=size / 2 + r * math.cos(a) - 6,
                    top=size / 2 + r * math.sin(a) - 6,
                )
            )

        async def spin():
            while state.route == "/send/search":
                sweep_angle["value"] += math.tau
                sweep.rotate = ft.Rotate(
                    angle=sweep_angle["value"],
                    alignment=ft.Alignment.CENTER,
                )
                sweep.update()
                await asyncio.sleep(4)

        def render(*controls, text=""):
            if state.route != "/send/search":
                return
            status.value = text
            body.controls = list(controls)
            page.update()

        scan = {"token": None, "done": None, "devices": {}}

        async def retry(e=None):
            scan["token"] = None
            done = scan["done"]
            if done and not await wait_for_thread_event(done, 21):
                logging.warning("Previous sender scan did not stop in time")
                render(
                    ft.Text("The previous scan is still stopping."),
                    scan_again_btn,
                    text="Scan still stopping",
                )
                return
            state.task = asyncio.create_task(run())

        retry_btn = ft.Button("Retry", icon=ft.Icons.REFRESH, on_click=retry)
        scan_again_btn = ft.Button(
            "Scan again",
            icon=ft.Icons.REFRESH,
            on_click=retry,
        )
        send_more_btn = ft.Button("Send more", icon=ft.Icons.SEND, on_click=nav("/send"))

        async def cancel_connection(e):
            await cancel_peer_connection("/send")

        cancel_connection_btn = ft.TextButton(
            "Cancel connection",
            on_click=cancel_connection,
        )

        async def choose_another_device(e=None):
            state.connected_device = None
            state.send_pin = None
            state.task = asyncio.create_task(run())

        async def send_to(ip, port, files, device_name=None):
            sent_count = 0
            reported_failed_files = []
            progress_active = True
            start_peer_receiver()
            state.sending = True
            state.sent_files = 0
            state.send_total = len(files)
            state.send_filename = ""
            state.send_progress = 0.0
            state.send_file_bytes = 0
            state.send_file_total = 0
            await refresh_transfer_ui()

            async def update_progress(sent, total, filename):
                if not progress_active or state.route != "/send/search":
                    return
                status.value = f"Sending {filename}... ({sent}/{total})"
                body.controls = [
                    ft.ProgressBar(
                        value=min(state.send_progress / total, 1.0)
                        if total
                        else 0
                    ),
                    cancel_connection_btn,
                ]
                page.update()
                await refresh_transfer_ui()

            async def update_byte_progress():
                if not progress_active or state.route != "/send/search":
                    return
                body.controls = [
                    ft.ProgressBar(
                        value=min(state.send_progress / state.send_total, 1.0)
                        if state.send_total
                        else 0
                    ),
                    cancel_connection_btn,
                ]
                page.update()
                await refresh_transfer_ui()

            async def update_started():
                if not progress_active or state.route != "/send/search":
                    return
                state.sending = True
                status.value = "Sending files..."
                body.controls = [ft.ProgressRing(), cancel_connection_btn]
                page.update()
                await refresh_transfer_ui()

            def on_start():
                page.run_task(update_started)

            def on_progress(sent, total, filename):
                nonlocal sent_count
                sent_count = sent
                state.sent_files = sent
                state.send_total = total
                state.send_filename = filename
                state.send_progress = float(sent)
                state.send_file_bytes = 0
                state.send_file_total = 0
                page.run_task(update_progress, sent, total, filename)

            def byte_on_progress(bytes_sent: int, total_bytes: int):
                if state.send_file_total != total_bytes:
                    state.send_file_bytes = 0
                    state.send_file_total = total_bytes
                state.send_file_bytes += bytes_sent
                state.send_progress = calculate_transfer_progress(
                    state.sent_files,
                    state.send_file_bytes,
                    state.send_file_total,
                )
                page.run_task(update_byte_progress)

            def on_failed_files(failed_files):
                reported_failed_files[:] = failed_files

            target = device_name or ip
            render(
                ft.ProgressRing(),
                cancel_connection_btn,
                text=f"Connecting to {target}...",
            )
            try:
                await run_in_daemon_thread(
                    lambda: sock.send(
                        ip=ip,
                        port=port,
                        files=files,
                        on_start=on_start,
                        on_progress=on_progress,
                        byte_on_progress=byte_on_progress,
                        on_failed_files=on_failed_files,
                    )
                )
            except Exception as ex:
                progress_active = False
                state.sending = False
                await refresh_transfer_ui()
                state.failed_files = (
                    reported_failed_files or list(files)
                )
                render(
                    ft.Text(str(ex), color=ft.Colors.RED_600),
                    retry_btn,
                    ft.TextButton("Choose another device", on_click=choose_another_device),
                    cancel_connection_btn,
                    text="Transfer failed",
                )
                return
            progress_active = False
            state.sending = False
            await refresh_transfer_ui()
            state.failed_files = list(reported_failed_files)
            if state.failed_files:
                render(
                    ft.Text(f"{len(state.failed_files)} file(s) could not be sent."),
                    retry_btn,
                    ft.TextButton(
                        "Choose another device",
                        on_click=choose_another_device,
                    ),
                    cancel_connection_btn,
                    text="Transfer incomplete",
                )
                return
            state.files.clear()
            render(
                ft.Icon(ft.Icons.CHECK_CIRCLE, color=ft.Colors.GREEN_600, size=72),
                ft.Text(f"Saved receiver for repeat transfers: {target}"),
                send_more_btn,
                cancel_connection_btn,
                text="Sent!",
            )

        async def run():
            pin = state.send_pin
            files = list(state.failed_files or state.files)
            token = object()
            scan["token"] = token
            scan["devices"] = {}
            if state.connected_device:
                ip, port, name = state.connected_device
                scan["token"] = None
                send_task = asyncio.create_task(send_to(ip, port, files, name))
                state.send_task = send_task
                send_task.add_done_callback(log_task_failure)
                return
            scan_done = threading.Event()
            scan["done"] = scan_done
            spinner = None
            if pin:
                render(ft.ProgressRing(), text="Looking for the device with that PIN...")
            else:
                render(radar, text="Scanning for nearby devices...")
                spinner = asyncio.create_task(spin())
                current_task = asyncio.current_task()
                if current_task is not None:
                    def stop_spinner_when_run_finishes(completed_task):
                        if completed_task.done():
                            spinner.cancel()

                    current_task.add_done_callback(stop_spinner_when_run_finishes)

            def choose_device(device, announce_listener):
                async def chosen(e):
                    if scan["token"] is not token:
                        return
                    try:
                        announce_listener()
                    except OSError as ex:
                        render(
                            ft.Text(str(ex), color=ft.Colors.RED_600),
                            retry_btn,
                            text="Could not announce this device",
                        )
                        return
                    scan["token"] = None
                    if spinner:
                        spinner.cancel()
                    ip, port, name = device
                    state.connected_device = device
                    await send_to(ip, port, files, name)

                return chosen

            async def render_devices(include_retry):
                found_devices = list(scan["devices"].values())
                name_counts: dict[str, int] = {}
                for device, _ in found_devices:
                    name_counts[device[2]] = name_counts.get(device[2], 0) + 1
                controls: list[ft.Control] = [radar]
                for device, announce_listener in found_devices:
                    ip, port, name = device
                    display_name = (
                        f"{name} ({ip}:{port})"
                        if name_counts[name] > 1
                        else name
                    )
                    controls.append(
                        ft.Card(
                            content=ft.ListTile(
                                leading=ft.Icon(ft.Icons.LAPTOP),
                                title=ft.Text(display_name),
                                subtitle=ft.Text("Tap to send"),
                                on_click=choose_device(device, announce_listener),
                            ),
                        )
                    )
                if include_retry:
                    controls.append(ft.TextButton("Scan again", on_click=retry))
                render(
                    *controls,
                    text="Select a device" if found_devices else "Scanning for nearby devices...",
                )

            async def show_device(device, announce_listener):
                if scan["token"] is not token or state.route != "/send/search":
                    return
                key = (device[0], device[1])
                if key in scan["devices"]:
                    return
                scan["devices"][key] = device, announce_listener
                add_blip()
                await render_devices(include_retry=scan_done.is_set())

            def on_device_found(device, announce_listener):
                page.run_task(show_device, device, announce_listener)

            def listen():
                with sender_scan_lock:
                    try:
                        if pin:
                            return channel.listen(pin=pin)
                        return channel.listen(ldevices=on_device_found)
                    finally:
                        scan_done.set()

            try:
                result = await run_in_daemon_thread(listen)
            except Exception as ex:
                if spinner:
                    spinner.cancel()
                if scan["token"] is token:
                    render(
                        ft.Text(str(ex), color=ft.Colors.RED_600),
                        retry_btn,
                        text="Search failed",
                    )
                return
            if scan["token"] is not token:
                if spinner:
                    spinner.cancel()
                return
            if pin:
                if not isinstance(result, tuple):
                    if spinner:
                        spinner.cancel()
                    render(
                        ft.Icon(ft.Icons.SEARCH_OFF, size=64),
                        retry_btn,
                        text="No device found",
                    )
                    return
                ip, port, name = result
                state.connected_device = result
                scan["token"] = None
                if spinner:
                    spinner.cancel()
                send_task = asyncio.create_task(send_to(ip, port, files, name))
                state.send_task = send_task
                send_task.add_done_callback(log_task_failure)
                return

            scan["token"] = None
            if spinner:
                spinner.cancel()
            render(
                scan_again_btn,
                text="",
            )

        state.on_enter = run
        return ft.View(
            route="/send/search",
            appbar=appbar("Find device", "/send/search"),
            horizontal_alignment=C,
            controls=[ft.Container(status, padding=ft.Padding.only(top=20)), body],
        )

    # ================================================================= RECEIVE session
    def receive_view():
        status = ft.Text(size=20, weight=ft.FontWeight.BOLD, text_align=ft.TextAlign.CENTER)
        body = ft.Column(horizontal_alignment=C, alignment=M, spacing=20, expand=True)

        def render(*controls, text=""):
            status.value = text
            body.controls = list(controls)
            page.update()

        async def retry(e=None):
            pin = state.recv_pin
            await cancel_peer_connection(route="")
            state.recv_pin = pin
            state.task = asyncio.create_task(run())

        retry_btn = ft.Button("Try again", icon=ft.Icons.REFRESH, on_click=retry)
        send_files_btn = ft.Button(
            "Send files to this device",
            icon=ft.Icons.SEND,
            disabled=True,
            on_click=nav("/send"),
        )

        async def cancel_receive_connection(e):
            await cancel_peer_connection("/")

        cancel_connection_btn = ft.TextButton(
            "Cancel connection",
            on_click=cancel_receive_connection,
        )

        async def on_peer_found(peer: tuple[str, int, str]):
            if state.route != "/receive/session":
                return
            _, _, name = peer
            status.value = f"Connected to {name} — ready to send or receive"
            send_files_btn.disabled = False
            body.controls = [
                ft.Icon(ft.Icons.CHECK_CIRCLE, color=ft.Colors.GREEN_600, size=48),
                send_files_btn,
                cancel_connection_btn,
            ]
            page.update()

        async def on_receive_error(error: Exception):
            state.connected_device = None
            state.receiving = False
            if state.route == "/receive/session":
                render(
                    ft.Text(str(error), color=ft.Colors.RED_600),
                    retry_btn,
                    text="Receive connection failed",
                )
            else:
                page.show_dialog(
                    ft.SnackBar(
                        content=ft.Text(f"Receive connection failed: {error}")
                    )
                )

        async def run():
            try:
                os.makedirs(state.dest, exist_ok=True)
                await run_in_daemon_thread(
                    lambda: validate_directory_writable(state.dest)
                )
            except OSError as ex:
                message = f"Cannot access destination folder {state.dest}: {ex}"
                if page.platform == ft.PagePlatform.ANDROID:
                    message += (
                        "\nEnable All files access for CFTT in Android Settings "
                        "and try again."
                    )
                render(
                    ft.Text(message, color=ft.Colors.RED_600),
                    retry_btn,
                    text="Cannot access destination folder",
                )
                return
            session = start_peer_receiver(on_peer_found, on_receive_error)
            if session.broadcast_error:
                render(
                    ft.Text(str(session.broadcast_error), color=ft.Colors.RED_600),
                    retry_btn,
                    text="Could not start connection",
                )
                return
            render(
                ft.ProgressRing(),
                ft.Text(f"Saving to: {state.dest}", size=12),
                cancel_connection_btn,
                text="Broadcasting — waiting for a sender",
            )

            deadline = asyncio.get_running_loop().time() + 20
            while (
                state.receive is session
                and not session.cancel_event.is_set()
                and not session.peer_connected.is_set()
                and not session.broadcast_error
                and asyncio.get_running_loop().time() < deadline
            ):
                await asyncio.sleep(0.1)

            discovery = session.discovery
            if (
                not session.broadcast_error
                and discovery is not None
                and discovery.listner_addr is not None
            ):
                session.peer_connected.set()
            if session.peer_connected.is_set():
                return
            if session.broadcast_error:
                session.cancel_event.set()
                render(
                    ft.Text(str(session.broadcast_error), color=ft.Colors.RED_600),
                    retry_btn,
                    text="Could not start connection",
                )
                await run_in_daemon_thread(lambda: stop_channel(session.discovery))
                if not await wait_for_thread_event(session.receive_done, 5):
                    logging.warning("Receive worker did not stop after broadcast failure")
                return
            if session.cancel_event.is_set():
                return
            session.cancel_event.set()
            render(
                ft.Icon(ft.Icons.SEARCH_OFF, size=64),
                retry_btn,
                text="No sender found — try again",
            )
            await run_in_daemon_thread(lambda: stop_channel(session.discovery))
            if not await wait_for_thread_event(session.receive_done, 5):
                logging.warning("Receive worker did not stop after discovery timeout")
            elif state.receive is session:
                state.receive = None

        state.on_enter = run
        return ft.View(
            route="/receive/session",
            appbar=appbar("Receive", "/receive/session"),
            horizontal_alignment=C,
            controls=[ft.Container(status, padding=ft.Padding.only(top=20)), body],
        )

    # ================================================================= SETTINGS
    def settings_view():
        path_text = ft.Text(state.dest, selectable=True)
        destination_notice = ft.Text(
            "The active receive session continues using its current folder. "
            "This change applies to the next receive session.",
            visible=bool(state.receive and not state.receive.receive_done.is_set()),
            color=ft.Colors.AMBER_900,
        )

        async def change(e):
            p = await ft.FilePicker().get_directory_path()
            if p:
                try:
                    await asyncio.to_thread(validate_directory_writable, p)
                except OSError as ex:
                    page.show_dialog(
                        ft.SnackBar(
                            content=ft.Text(f"Cannot write to this folder: {ex}")
                        )
                    )
                    return
                state.dest = p
                path_text.value = p
                destination_notice.visible = bool(
                    state.receive and not state.receive.receive_done.is_set()
                )
                await save_dest()
                page.update()

        async def reset(e):
            try:
                os.makedirs(state.default_dest, exist_ok=True)
                await asyncio.to_thread(validate_directory_writable, state.default_dest)
            except OSError as ex:
                page.show_dialog(
                    ft.SnackBar(
                        content=ft.Text(f"Cannot write to the default folder: {ex}")
                    )
                )
                return
            state.dest = state.default_dest
            path_text.value = state.dest
            destination_notice.visible = bool(
                state.receive and not state.receive.receive_done.is_set()
            )
            await save_dest()
            page.update()

        return ft.View(
            route="/settings",
            appbar=appbar("Settings", "/settings"),
            padding=20,
            controls=[
                ft.Text("Destination folder", size=18, weight=ft.FontWeight.BOLD),
                path_text,
                destination_notice,
                ft.Row([
                    ft.Button("Change", icon=ft.Icons.FOLDER_OPEN, on_click=change),
                    ft.TextButton("Reset to default", on_click=reset),
                ]),
            ],
        )

    # ================================================================= ROUTER
    BUILDERS = {
        "/": home_view,
        "/send": files_view,
        "/send/pin": send_pin_view,
        "/send/search": search_view,
        "/receive": receive_pin_view,
        "/receive/session": receive_view,
        "/settings": settings_view,
    }

    async def route_change(e=None):
        route = page.route if page.route in BUILDERS else "/"

        if state.task:
            state.task.cancel()
            state.task = None
        state.route = route

        chain, r = [], route
        while r:
            chain.append(r)
            r = PARENT.get(r)

        state.on_enter = None
        transfer_buttons.clear()
        page.views.clear()
        for r in reversed(chain):
            page.views.append(BUILDERS[r]())
        page.views[-1].controls.insert(0, transfer_panel)
        page.update()
        await refresh_transfer_ui()

        if state.on_enter:
            state.task = asyncio.create_task(state.on_enter())

    async def view_pop(e):  # Android back button / swipe-back on iOS
        parent = PARENT.get(state.route)
        if parent:
            await page.push_route(parent)

    # ---- make sure channel.stop() runs when a desktop window is closed ----
    if page.platform in DESKTOP:
        page.window.prevent_close = True

        async def on_window_event(e):
            if e.type == ft.WindowEventType.CLOSE:
                session = state.receive
                if session:
                    session.cancel_event.set()
                    await run_in_daemon_thread(
                        lambda: stop_channel(session.discovery)
                    )
                if state.monitor_task:
                    state.monitor_task.cancel()
                state.connected_device = None
                await run_in_daemon_thread(stop_channel)
                await page.window.destroy()

        page.window.on_event = on_window_event

    page.on_route_change = route_change
    page.on_view_pop = view_pop
    await route_change()

if __name__ == "__main__":
    ft.run(main)