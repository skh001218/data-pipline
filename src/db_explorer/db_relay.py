"""Local transports for installation-owned database relay sockets."""

from collections.abc import Iterator
from contextlib import contextmanager
import os
import socket
from threading import Event, Thread


_POLL_INTERVAL = 0.2
_CONNECT_TIMEOUT = 2
_CHUNK_SIZE = 64 * 1024


def _socket_path(path: str | os.PathLike[str]) -> str:
    path = os.fspath(path)
    if not isinstance(path, str) or not os.path.isabs(path) or "\x00" in path:
        raise ValueError("An absolute DB relay socket path is required.")
    os.fsencode(path)
    return path


def _copy(source: socket.socket, destination: socket.socket, stop: Event) -> None:
    try:
        while not stop.is_set():
            try:
                chunk = source.recv(_CHUNK_SIZE)
            except TimeoutError:
                continue
            if not chunk:
                destination.shutdown(socket.SHUT_WR)
                return
            pending = memoryview(chunk)
            while pending and not stop.is_set():
                try:
                    sent = destination.send(pending)
                except TimeoutError:
                    continue
                if sent == 0:
                    stop.set()
                    return
                pending = pending[sent:]
    except OSError:
        stop.set()


def _serve(listener: socket.socket, path: str, stop: Event) -> None:
    try:
        while not stop.is_set():
            try:
                client, _ = listener.accept()
                break
            except TimeoutError:
                continue
        else:
            return

        with client, socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as upstream:
            listener.close()
            if stop.is_set():
                return
            upstream.settimeout(_CONNECT_TIMEOUT)
            upstream.connect(path)
            upstream.settimeout(_POLL_INTERVAL)
            client.settimeout(_POLL_INTERVAL)
            reverse = Thread(target=_copy, args=(upstream, client, stop), daemon=True,
                             name="db-relay-reverse")
            reverse.start()
            try:
                _copy(client, upstream, stop)
            finally:
                reverse.join()
    except (OSError, RuntimeError):
        # Closing the stream reports the failure to the database driver.
        stop.set()


@contextmanager
def loopback_bridge(unix_path: str | os.PathLike[str]) -> Iterator[tuple[str, int]]:
    """Bridge one PostgreSQL connection to the given Unix socket.

    Pass the yielded address unchanged as ``relay_address``. Keep this context
    open while the admitted handle is in use and close the handle before exit.
    """
    path = _socket_path(unix_path)
    stop = Event()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(_POLL_INTERVAL)
        address = listener.getsockname()
        worker = Thread(target=_serve, args=(listener, path, stop), daemon=True,
                        name="db-relay")
        worker.start()
        try:
            yield address
        finally:
            stop.set()
            worker.join()
