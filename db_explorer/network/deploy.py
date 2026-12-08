"""Process entry points for the Explorer Compose deployment."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import runpy
from select import select
import signal
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer
import stat
import sys
from threading import Event

from .policy import PolicyError, relay_sockets, start_user_egress


INGRESS_SOCKET = Path("/ingress/explorer.sock")
INGRESS_PORT = 8443
EGRESS_DIRECTORY = Path("/egress/routes")
INSTALL_FILE = Path("/config/install.json")
PINS_FILE = Path("/config/pins.json")
CONFIG_LIMIT = 65_536
IDLE_TIMEOUT = 30


def _unique_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise PolicyError("Duplicate key in installer JSON.")
        result[key] = value
    return result


def _read_object(path):
    try:
        with path.open("rb") as handle:
            content = handle.read(CONFIG_LIMIT + 1)
    except OSError:
        raise PolicyError("Could not read installer JSON.") from None
    if len(content) > CONFIG_LIMIT:
        raise PolicyError("Installer JSON exceeds the size limit.")
    try:
        value = json.loads(content, object_pairs_hook=_unique_keys)
    except (UnicodeError, json.JSONDecodeError):
        raise PolicyError("Could not read installer JSON.") from None
    if not isinstance(value, dict):
        raise PolicyError("Installer JSON must contain an object.")
    return value


@contextmanager
def _socket_lock(directory):
    fd = os.open(directory / ".socket-owner.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _remove_socket(path):
    try:
        mode = path.lstat().st_mode
    except FileNotFoundError:
        return
    if not stat.S_ISSOCK(mode):
        raise PolicyError("Unexpected file at a deployment socket path.")
    path.unlink()


def _clear_egress_directory():
    try:
        mode = EGRESS_DIRECTORY.lstat().st_mode
    except FileNotFoundError:
        return
    if not stat.S_ISDIR(mode):
        raise PolicyError("Unexpected file at the egress routes directory.")
    for path in EGRESS_DIRECTORY.iterdir():
        _remove_socket(path)
    EGRESS_DIRECTORY.rmdir()


def serve_app():
    if os.environ.get("DB_EXPLORER_INGRESS_SOCKET") != str(INGRESS_SOCKET):
        raise PolicyError("Explorer ingress socket does not match the deployment.")
    if os.environ.get("DB_EXPLORER_EGRESS_DIR") != str(EGRESS_DIRECTORY):
        raise PolicyError("Explorer egress directory does not match the deployment.")
    with _socket_lock(INGRESS_SOCKET.parent):
        _remove_socket(INGRESS_SOCKET)
        try:
            runpy.run_module("db_explorer.bootstrap", run_name="__main__")
        finally:
            _remove_socket(INGRESS_SOCKET)


class _IngressProxy(BaseRequestHandler):
    def handle(self):
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as explorer:
                explorer.settimeout(IDLE_TIMEOUT)
                explorer.connect(str(INGRESS_SOCKET))
                # Prefix the TLS stream with the kernel-observed TCP peer.
                explorer.sendall(self.client_address[0].encode('ascii') + b'\n')
                self.request.settimeout(IDLE_TIMEOUT)
                peers = {self.request: explorer, explorer: self.request}
                while peers:
                    readable, _, _ = select(peers, [], [], IDLE_TIMEOUT)
                    if not readable:
                        return
                    for source in readable:
                        data = source.recv(65_536)
                        if data:
                            peers[source].sendall(data)
                        else:
                            peers.pop(source).shutdown(socket.SHUT_WR)
        except OSError:
            # The app owns TLS and HTTP. A failed socket closes the TCP stream.
            return


class _IngressServer(ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    timeout = 0.25


def _stop_event():
    stopped = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stopped.set())
    return stopped


def serve_ingress():
    stopped = _stop_event()
    with _IngressServer(("0.0.0.0", INGRESS_PORT), _IngressProxy) as server:
        while not stopped.is_set():
            server.handle_request()


def serve_egress():
    stopped = _stop_event()
    install = _read_object(INSTALL_FILE)
    pins = _read_object(PINS_FILE)
    with _socket_lock(EGRESS_DIRECTORY.parent):
        _clear_egress_directory()
        with (
            relay_sockets(EGRESS_DIRECTORY, install, pins, timeout=IDLE_TIMEOUT),
            start_user_egress(EGRESS_DIRECTORY, install.get("user_egress"),
                              protected_addresses=pins.values()),
        ):
            stopped.wait()


def main():
    roles = {"app": serve_app, "ingress": serve_ingress, "egress": serve_egress}
    if len(sys.argv) != 2 or sys.argv[1] not in roles:
        raise SystemExit("Expected deployment role app, ingress or egress.")
    os.umask(0o077)
    try:
        roles[sys.argv[1]]()
    except PolicyError as error:
        raise SystemExit(str(error)) from None


if __name__ == "__main__":
    main()
