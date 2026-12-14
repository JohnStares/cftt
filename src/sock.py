import json
import os
import shutil
import socket
import threading
import time
from collections.abc import Callable
from functools import partial
from typing import Any


class DiscoveryChannel:
    """
    A class that aids the two machines willing to exchange data discover themselves
    with the use of UDP
    """

    def __init__(
        self, broadcast_ip: str | None = None, broadcast_port: int | None = None
    ) -> None:
        """
        An instance of the `DiscoveryChannel` class

        Args:
                broadcast_ip (str | None): The IPv4 broadcast address used to send
                        discovery packets. Defaults to "255.255.255.255" (limited broadcast,
                        reaches all hosts on the local subnet).
                broadcast_port (str | None): The UDP port used for broadcast discovery messages.
                        Defaults to 5001
        """

        self.BROADCAST_IP = broadcast_ip or "255.255.255.255"
        self.BROADCAST_PORT = broadcast_port or 5001
        self.BROADCAST_ADDR = (self.BROADCAST_IP, self.BROADCAST_PORT)

        self.DISCOVERY_UNIQ_ID = "DCFTTX"
        self.PORT = 5000
        self._event = threading.Event()
        self._thread = None

        self.listner_addr = None

    def broadcast(self, pin: str | None = None):
        """
        The receiving device needs a way to shoutout its IP and PORT
        over the network so whoever requires it can get it.

        It spins up its own thread for this operation. Remeber to call
        stop() method to clean the thread after broadcast is done
        """
        self._thread = threading.Thread(
            target=self._broadcast, args=(pin,), daemon=True
        )

        self._thread.start()

    def listen(
        self,
        pin: str | None = None,
        ldevices: Callable[[tuple[str, int, str], Callable[[]]], Any] | None = None,
    ):
        """
        The sending device needs a way to get the IP and PORT of the device it
        needs to send data to over the network. The receiving device needs to
        be broadcasting its signature for connection to be made.

        Returns:
                ADDR (tuple[str, int] | None): The IP and Port of the broadcasting device
                        or None if it didn't find any.
        """
        if pin is None and ldevices is None:
            raise RuntimeError("Either pin or a ldevices should be provided")

        HOST = self._get_local_ip()
        HOST_NAME = socket.gethostname()

        msg = f"{HOST}|{self.PORT}|{HOST_NAME}|{self.DISCOVERY_UNIQ_ID}|ACK".encode()

        # Holds the list of devices found
        devices_found = set()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("", self.BROADCAST_PORT))

            deadline = time.monotonic() + 20.0

            while True:
                remaining = deadline - time.monotonic()

                try:
                    _data = self._recv(sock, remaining)

                    if _data is None:
                        return None

                    data, addr = _data
                except TimeoutError:
                    continue

                try:
                    data = data.decode("utf-8")

                    if self.DISCOVERY_UNIQ_ID not in data:
                        continue

                    if pin is not None:
                        pin = self._clean_pin(pin)
                        addr_info = self._validate_pin(data, pin)

                        if not addr_info:
                            continue

                        self._send(sock, msg, addr)
                        return addr_info

                    if ldevices:
                        func = partial(self._send, sock, msg, addr)
                        self._add_device(data, devices_found, ldevices, func)

                except (UnicodeDecodeError, ValueError):
                    continue

    def stop(self):
        """
        This cleans the thread spawned by the broacasting device.
        """
        self._stop_broadcasting()

    def _broadcast(self, pin: str | None):
        """
        A helper method that handles the actual broadcasting.
        """
        HOST = self._get_local_ip()
        HOST_NAME = socket.gethostname()

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

            msg = (
                f"{self.DISCOVERY_UNIQ_ID}|{self._clean_pin(pin)}|{HOST}|{self.PORT}|{HOST_NAME}"
                if pin is not None
                else f"{self.DISCOVERY_UNIQ_ID}|{HOST}|{self.PORT}|{HOST_NAME}"
            )

            for i in range(10):
                if self._event.is_set():
                    return

                self._send(sock, msg, self.BROADCAST_ADDR)

                if i == 9:
                    self._event.set()  # On the 9 iteration call set to free the thread for cleaning

                addr = self._get_listner_addr_info(sock)

                if addr is None:
                    continue

                self.listner_addr = addr

    def _stop_broadcasting(self):
        """
        The helper method that stops the broadcasting and cleans its
        thread
        """
        self._event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=5)

    def _get_local_ip(self):
        """
        It returns the IP of the receiving device by asking the OS. If the
        device is connected to a WIFI, it returns IP that can be used to
        access the internet else it returns the localhost IP
        """
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            try:
                sock.connect(("8.8.8.8", 80))

                return sock.getsockname()[0]
            except OSError:
                return "127.0.0.1"

    def _validate_pin(self, data: str, pin: str) -> tuple[str, int, str] | bool:
        """
        Validates the pin sent by the broadcaster.
        If the pin matched, it returns the ip, port and broadcaster name
        else it returns False

        Returns:
                tuple[str, int, str] | bool: A tuple of ip, port and dname that the pin matches or False
        """
        id, _pin, ip, port, name = data.split("|")

        if id != self.DISCOVERY_UNIQ_ID:
            return False

        if pin is not None and _pin is not None and pin != _pin:
            return False

        return (ip, int(port), name)

    def _add_device(
        self,
        data: str,
        devices_found: set[str],
        ldevices: Callable[[tuple[str, int, str], Callable[[]]], Any],
        func: Callable[[]],
    ) -> None:
        """
        Adds found devices to a set and also sends the found
        device to the UI. This enables the UI to choose which device to connect to based on the name
        """
        id, ip, port, name = data.split("|")

        if id != self.DISCOVERY_UNIQ_ID:
            return

        if name not in devices_found:
            devices_found.add(name)

            device = (ip, int(port), name)
            ldevices(device, func)

    def _get_listner_addr_info(
        self, sock: socket.socket
    ) -> tuple[str, int, str] | None:
        ack_deadline = time.monotonic() + 2.0

        while time.monotonic() < ack_deadline:
            remaining = ack_deadline - time.monotonic()

            try:
                _data = self._recv(sock, remaining)

                if _data is None:
                    break

                data, _ = _data

                data = data.decode()

                if self.DISCOVERY_UNIQ_ID in data:
                    parts = data.split("|")

                    if self.DISCOVERY_UNIQ_ID != parts[3] or "ACK" != parts[4]:
                        raise RuntimeError("Wrong Ack")

                    self._event.set()
                    addr = (parts[0], int(parts[1]), parts[2])
                    return addr
            except TimeoutError:
                break

    def _clean_pin(self, pin: str) -> str:
        """Removes | from pin if it's present"""
        if "|" in pin:
            pin = pin.replace("|", "")

        return pin

    def _recv(
        self, sock: socket.socket, time: float
    ) -> tuple[bytes, socket._RetAddress] | None:
        """Helper method for receiving data from socket"""

        if time <= 0:
            return None

        sock.settimeout(time)

        data, addr = sock.recvfrom(1024)

        return (data, addr)

    def _send(self, sock: socket.socket, msg: str | bytes, addr: socket._RetAddress):
        """Sends data to an address"""

        if isinstance(msg, str):
            msg = msg.encode()

        sock.sendto(msg, addr)

class CFTT:
    """
    Stands for Custom File Transfer Tool.

    This class creates a TCP connection used for
    transferring data over the network.
    """

    CHUNK_SIZE = 128 * 1024
    MAX_HEADER = 64 * 1024
    OK_STATUS = b"\x00"
    ERROR_STATUS = b"\x01"
    DIR = b"\x10"
    FILE = b"\x11"

    def __init__(self, **kwargs) -> None:
        self.kwargs = kwargs
        self.channel = DiscoveryChannel()

    def send(self, **kwargs):
        """
        Handles sending data over the network

        Args:
                kwargs(dict): Contains neccessary informations required to
                        data such as, the addr, the file(s) and more
        """

        addr = (kwargs["ip"], kwargs["port"])

        files_path: list[str] = kwargs["files"]
        # Updates the UI on the progress of the sent files
        on_progress: Callable[[int, int], Any] | None = kwargs.get("on_progress")
        # Keeps updating the progress bar with almost every byte progress
        byte_on_progress: Callable[[int, int], Any] = kwargs["byte_on_progress"]
        # Returns failed files to the UI so retry can only send files that failed
        on_failed_files: Callable[[list[str]], Any] | None = kwargs.get(
            "on_failed_files"
        )
        # Notifies the UI that it has started sending out files
        on_start: Callable[[]] = kwargs["on_start"]

        failed_files: list[str] = []

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(10.0)
            try:
                sock.connect(addr)
            except TimeoutError:
                raise ConnectionError("Unable to connect")

            total_files = len(files_path)
            sent = 0
            on_start()

            con_byte = json.dumps(files_path).encode()

            sock.sendall(total_files.to_bytes(4, "big"))
            sock.sendall(len(con_byte).to_bytes(4, "big"))
            sock.sendall(con_byte)

            for idx, file_path in enumerate(files_path):
                try:
                    if on_progress:
                        on_progress(
                            sent,
                            total_files,
                            os.path.normpath(os.path.basename(files_path[idx])), # noqa: PLR1736
                        )

                    if self._is_dir(file_path):
                        self.entry_dir = file_path
                        self._send_dir(sock, file_path, failed_files, byte_on_progress)
                    else:
                        sock.sendall(self.FILE)
                        self._send(file_path, sock, failed_files, byte_on_progress)

                    sent += 1

                    if on_progress:
                        on_progress(
                            sent,
                            total_files,
                            os.path.normpath(os.path.basename(files_path[idx])), # noqa: PLR1736
                        )

                except Exception:
                    failed_files.extend(files_path[idx:])

                    if on_failed_files is not None:
                        # Convert the failed_files to a list to remove duplicate
                        # file paths and convert back to a list before passing it
                        # to on_failed_files callback
                        on_failed_files(list(set(failed_files)))

                    raise

        if on_failed_files is not None and len(failed_files) > 0:
            on_failed_files(failed_files)

    def receive(self, **kwargs):
        """
        Handles receiving data over the network

        Args:
                kwargs (dict): More information required to receive data such as
                        the destination
        """

        dest: str = os.path.realpath(kwargs["dest"])
        # Updates the UI on the progress of files that are received
        on_progress: Callable[[int, int], Any] | None = kwargs.get("on_progress")
        # Keeps updating the progress bar with almost every byte progress
        byte_on_progress: Callable[[int, int], Any] = kwargs["byte_on_progress"]
        # Notifies the UI that it has started receiving files
        on_start: Callable[[]] = kwargs["on_start"]

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("", self.channel.PORT))
            sock.listen(1)
            sock.settimeout(5.0)

            received = 0

            try:
                conn, _ = sock.accept()  # Blocking

                with conn:
                    conn.settimeout(5.0)

                    on_start()
                    files_len = int.from_bytes(self._recv_exact(conn, 4), "big")
                    len_files_byte = int.from_bytes(self._recv_exact(conn, 4), "big")
                    files_path = json.loads(
                        self._recv_exact(conn, len_files_byte).decode("utf-8")
                    )

                    try:
                        for i in range(files_len):
                            if on_progress:
                                on_progress(
                                    received,
                                    files_len,
                                    os.path.normpath(os.path.basename(files_path[i])),
                                )

                            dir_or_file = self._recv_exact(conn, 1)

                            if dir_or_file == self.DIR:
                                self._dir_recv(conn, dest, byte_on_progress)
                            else:
                                self._receive(conn, dest, byte_on_progress)

                            # conn.sendall(self.OK_STATUS)

                            received += 1

                            if on_progress:
                                on_progress(
                                    received,
                                    files_len,
                                    os.path.normpath(os.path.basename(files_path[i])),
                                )

                    except (OSError, PermissionError, ConnectionError, Exception):
                        # Notify the sender that a file failed so they keep
                        # record of it and maybe try resending the failed file(s) again
                        conn.sendall(self.ERROR_STATUS)
                        raise

            except TimeoutError:
                # This closes the socket if sock.accept() stays longer than 20s
                # Notice it does not affect the new socket (conn) returned by sock.accept()
                return
            except OSError:
                # This will be logged
                raise

    def stop(self):
        """A shortcut on DiscoveryChannel().stop() method"""
        self.channel.stop()

    def _send_dir(
        self,
        sock: socket.socket,
        path: str,
        failed_files: list[str],
        byte_on_progress: Callable[[int, int], Any],
    ):
        """Recursively loop through directories to send only files"""
        item_len, dirs_path, files_path = self._dir_info(path)

        sock.sendall(self.DIR)
        sock.sendall(item_len.to_bytes(4, "big"))

        for fp in files_path:
            sock.sendall(self.FILE)
            self._send(fp, sock, failed_files, byte_on_progress, os.path.dirname(fp))

        for dp in dirs_path:
            self._send_dir(sock, dp, failed_files, byte_on_progress)

    def _send(
        self,
        file_path: str,
        sock: socket.socket,
        failed_files: list[str],
        byte_on_progress: Callable[[int, int], Any],
        full_path: str | None = None,
    ):
        """
        The actual method for sending files

        Args:
                file_path (str): The path to the file that needs to be sent.
                sock (socket.socket): A socket connection
                failed_files (list[str]): A list that holds file paths that weren't sent
                        successfully
                byte_on_progress (Callable[[int], Any]): A callable that updates the UI with little
                        progress of the data being sent
                full_path (str | None): If the file to be sent is to be in its own dir,
                        The dir path is attached here. Helps to create the dir first before
                        writing the file to the dir. Defaults to None.
        """
        f_size = os.path.getsize(file_path)
        filename = self._safe_filename(file_path)

        if full_path is not None:
            header = self._prep_header(filename, f_size, full_path)
        else:
            header = self._prep_header(filename, f_size)

        if len(header) > self.MAX_HEADER:
            raise ValueError("Header too large")

        sock.sendall(len(header).to_bytes(4, "big"))
        sock.sendall(header)

        # Number of times to call the UI on_progress func
        on_progress_call = 10
        # Total bytes to accumulate before calling on_progress
        bytes2acc = (f_size / self.CHUNK_SIZE) / on_progress_call
        # Total bytes accumulated
        bytes_acc = 0

        try:
            with open(file_path, "rb") as f:
                while chunk := f.read(self.CHUNK_SIZE):
                    sock.sendall(chunk)

                    if bytes_acc >= bytes2acc:
                        byte_on_progress(bytes_acc, f_size)

                        bytes_acc = 0
                    else:
                        bytes_acc += self.CHUNK_SIZE

            data = self._recv_exact(sock, 1)

            if data != self.OK_STATUS:
                raise ValueError("Failed File")

        except Exception:
            failed_files.append(file_path)
            raise

    def _is_dir(self, path: str) -> bool:
        """
        Checks if a path is a dir or a file

        Args:
                path (str): The path

        Returns:
                bool: True if it is a dir else False
        """
        return os.path.isdir(path)

    def _dir_info(self, path: str) -> tuple[int, list[str], list[str]]:
        """Return the total lenght of item in the dir, the sub dirs path and files path"""
        total = 0
        dirs_path = []
        files_path = []

        with os.scandir(path) as sc:
            for entry in sc:
                if entry.is_dir(follow_symlinks=False):
                    dirs_path.append(entry.path)
                    total += 1

                if entry.is_file(follow_symlinks=False):
                    files_path.append(entry.path)
                    total += 1

            return (total, dirs_path, files_path)

    def _prep_header(
        self, filename: str, size: int, full_path: str | None = None
    ) -> bytes:
        """
        Prepares the header by combining the filename and
        size of the data to be sent. It also replaces \n
        characters fromt the filename with an empty string

        Args:
                filename (str): The name of the data or file being sent
                size (int): The size of the file in bytes
                full_path (str): The full path of the file. Used mostly
                        to get the base dir on where to save the file

        Returns:
                bytes: A header byte comprising of the filename and the
                        size of the file separated by a newline character.
        """
        if "\n" in filename:
            filename = filename.replace("\n", "")

        if full_path is not None:
            full_path = os.path.relpath(full_path, self.entry_dir)

            if full_path.startswith("."):
                full_path = os.path.basename(os.path.normpath(self.entry_dir))
            else:
                full_path = os.path.join(
                    os.path.basename(os.path.normpath(self.entry_dir)), full_path
                )

            base_dir = os.path.normpath(full_path)

            header = f"{filename}\n{size}\n{base_dir}".encode()

        else:
            header = f"{filename}\n{size}".encode()

        return header

    def _recv_exact(self, sock: socket.socket, n: int):
        """Receives the exact amount of bytes from a socket"""
        buf = bytearray()

        while len(buf) < n:
            chunk = sock.recv(n - len(buf))

            if not chunk:
                raise ConnectionError("Connection Lost")

            buf.extend(chunk)

        return bytes(buf)

    def _dir_recv(
        self,
        conn: socket.socket,
        dest: str,
        byte_on_progress: Callable[[int, int], Any],
    ):
        """Recursively save files to a dir"""
        dir_item_len = int.from_bytes(self._recv_exact(conn, 4), "big")

        for _ in range(dir_item_len):
            dir_or_file = self._recv_exact(conn, 1)
            if dir_or_file == self.DIR:
                self._dir_recv(conn, dest, byte_on_progress)
            else:
                self._receive(conn, dest, byte_on_progress)

    def _receive(
        self,
        conn: socket.socket,
        dest: str,
        byte_on_progress: Callable[[int, int], Any],
    ):
        """The actual method that saves files to disk"""
        header_len = int.from_bytes(self._recv_exact(conn, 4), "big")

        header = self._recv_exact(conn, header_len).decode("utf-8")

        _header = self._parse_header(header)

        base_dir = None

        if len(_header) == 3:
            filename, size, base_dir = _header
        else:
            filename, size = _header

        dest_path = dest

        if base_dir is not None:
            base_dir = self._safe_base_dir(base_dir)
            dest_path = os.path.realpath(os.path.join(dest, base_dir))

            if not dest_path.startswith(dest + os.sep):
                raise ValueError("Wrong destination path")

            os.makedirs(dest_path, exist_ok=True)

        self._recv_file(conn, size, filename, dest_path, byte_on_progress)

    def _parse_header(
        self, header: str, delimiter: str = "\n"
    ) -> tuple[str, int] | tuple[str, int, str]:
        """
        Returns a tuple of filename and size from a header by delimeter sepratation
        """
        _header = header.split(delimiter)

        if len(_header) == 3:
            return _header[0], int(_header[1]), _header[2]

        return _header[0], int(_header[1])

    def _recv_file(
        self,
        conn: socket.socket,
        size: int,
        filename: str,
        dest,
        byte_on_progress: Callable[[int, int], Any],
    ):
        """
        Similar to _recv_exact method but this time writes bytes to disk directly.

        Args:
                conn (socket.socket): The socket obj
                size (int): The total size of the of bytes to read from the socket
                filename (str): The name of the file. Data writing to disk will be saved
                        against this name
                dest (_type_): The destination path to where the data will be saved.
                byte_on_progress (Callable[[int], Any]): A callable that updates the UI with little
                    progress of the data being received

        """

        # The filename is rechecked to ensure that the sender didn't tamper with
        # it from its side.
        _dest = os.path.realpath(os.path.join(dest, self._safe_filename(filename)))

        # Checks if the system has enough disk space
        # to write data
        fds = shutil.disk_usage(dest).free

        if size > fds:
            raise ValueError("Not enough space on disk.")

        exists = True

        while exists:
            if os.path.exists(_dest) and os.path.getsize(_dest) == size:
                # The file exists and its complete don't override
                filename = self._add_suffix_to_filename(filename)
                _dest = os.path.realpath(
                    os.path.join(dest, self._safe_filename(filename))
                )
                continue

            exists = False

        buf = bytearray(self.CHUNK_SIZE)
        mv = memoryview(buf)

        # Number of times to call the UI on_progress func
        on_progress_call = 10
        # Total bytes to accumulate before calling on_progress
        bytes2acc = (size / self.CHUNK_SIZE) / on_progress_call
        # Total bytes accumulated
        bytes_acc = 0

        with open(_dest, "wb", buffering=0) as f:
            remaining = size

            while remaining > 0:
                n = conn.recv_into(mv, min(self.CHUNK_SIZE, remaining))

                if n == 0:
                    raise ConnectionError("Connection Lost")

                f.write(mv[:n])

                remaining -= n

                if bytes_acc >= bytes2acc:
                    byte_on_progress(bytes_acc, size)

                    bytes_acc = 0
                else:
                    bytes_acc += n

            conn.sendall(self.OK_STATUS)

    def _safe_filename(self, filename: str):
        """
        This validates the filename provided by the
        sender to ensure no malicious name is provided

        Args:
                filename (str): The name of the file

        Returns:
                filename (str): The safe destination path
        """

        name = filename.replace("\\", "/")
        name = name.rstrip("/")
        name = os.path.basename(name)

        for v in ("..", ","):
            if v in name:
                raise ValueError(f"Invalid filename: {name!r}")

        return name

    def _safe_base_dir(self, base_dir: str) -> str:
        """Validates the base dir"""
        null_byte = "\x00"

        if not base_dir or null_byte in base_dir:
            raise ValueError("Invalid base_dir")

        if os.path.isabs(base_dir) or base_dir.startswith(("/", "\\")):
            raise ValueError("Absolute base_dir not allowed")

        if os.path.splitdrive(base_dir)[0]:
            raise ValueError("Windows drive letter not allowed")

        dir_segment = base_dir.replace("\\", "/").split("/")
        safe_segment = []

        for seg in dir_segment:
            if seg in ("", ".", ".."):
                raise ValueError(f"Invalid dir segment: {seg!r}")

            safe_segment.append(seg)

        return os.path.join(*safe_segment)

    def _add_suffix_to_filename(self, filename: str) -> str:
        """Adds int suffix to already existing filename"""
        parts = self._separate_ext(filename)

        if len(parts) == 1:
            name, ext = parts[0], None
        else:
            name, ext = parts

        if name[-1] == ")":
            digits = ""
            nc = -1

            while True:
                n = name[nc]

                if n == "(":
                    break

                if n.isdigit():
                    digits += n

                nc += -1

            name = name.rsplit("(", 1)[0]

            name = f"{name}({int(digits[::-1]) + 1})"
        else:
            name = f"{name}(1)"

        if ext is not None:
            filename = f"{name}.{ext}"
        else:
            filename = name

        return filename

    def _separate_ext(self, filename: str) -> tuple[str, ...]:
        """Separates the filename from the extension"""
        if "." in filename:
            parts = tuple(filename.rsplit(".", 1))

            return parts

        return (filename,)
