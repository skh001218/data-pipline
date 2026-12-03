"""Run the F-29 relay fixture with only synthetic loopback TCP sinks."""

from contextlib import ExitStack
from pathlib import Path
from select import select
import socket
from tempfile import TemporaryDirectory

from .policy import relay_sockets


def _listen(stack, address="127.0.0.1", port=0):
    listener = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_STREAM))
    listener.settimeout(3)
    listener.bind((address, port))
    listener.listen()
    return listener


def _expect_exchange(path, listener, payload):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(3)
        client.connect(str(path))
        client.sendall(payload)
        client.shutdown(socket.SHUT_WR)
        upstream, _ = listener.accept()
        with upstream:
            upstream.settimeout(3)
            with upstream.makefile("rb") as incoming:
                if incoming.read() != payload:
                    raise AssertionError("Unexpected bytes at registered sink.")
            upstream.sendall(b"fixture reply")
        with client.makefile("rb") as response:
            if response.read() != b"fixture reply":
                raise AssertionError("Registered sink reply did not reach client.")


def _expect_denied(path):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(3)
        try:
            client.connect(str(path))
        except FileNotFoundError:
            return
    raise AssertionError("An unregistered route has a listener.")


def verify():
    with ExitStack() as stack:
        directory = Path(stack.enter_context(TemporaryDirectory(prefix="dbx-"))) / "relay"
        source = _listen(stack)
        mart = _listen(stack)
        realtime = _listen(stack)
        mail = _listen(stack)
        source_port = source.getsockname()[1]
        wrong_address = _listen(stack, "127.0.0.2", source_port)
        wrong_port = _listen(stack)
        install = {
            "connections": [
                {"id": identifier, "host": host, "port": listener.getsockname()[1]}
                for identifier, host, listener in (
                    ("source", "source.test", source),
                    ("mart", "mart.test", mart),
                    ("realtime", "realtime.test", realtime),
                )
            ],
            "mail": {
                "provider": "smtp",
                "smtp_security": "starttls",
                "smtp_host": "mail.test",
                "smtp_port": mail.getsockname()[1],
            },
        }
        listeners = {"db-source": source, "db-mart": mart, "db-realtime": realtime, "mail": mail}
        pins = dict.fromkeys(listeners, "127.0.0.1")
        with relay_sockets(directory, install, pins, allow_loopback=True):
            for route, listener in listeners.items():
                # Even bytes resembling a proxy request travel to the fixed sink.
                payload = f"CONNECT 127.0.0.2:{source_port}\r\n\r\n".encode("ascii")
                _expect_exchange(directory / f"{route}.sock", listener, payload)
            for route in ("db-unknown", f"127.0.0.2:{source_port}", f"127.0.0.1:{wrong_port.getsockname()[1]}"):
                _expect_denied(directory / f"{route}.sock")
            if select([wrong_address, wrong_port], [], [], 0)[0]:
                raise AssertionError("An unregistered TCP sink received a connection.")
        _expect_denied(directory / "db-source.sock")


if __name__ == "__main__":
    verify()
    print("PASS F-29 relay fixture: registered DB and mail routes, unknown routes denied, no trap connections.")
