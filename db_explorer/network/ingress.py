"""Fixture ingress for the real Explorer HTTP handler over a dedicated Unix socket."""

from pathlib import Path
from select import select
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer, ThreadingUnixStreamServer
from sys import argv


INGRESS_SOCKET = Path("/ingress/explorer.sock")
INGRESS_PORT = 8443
TIMEOUT = 3


class ExplorerUnixServer(ThreadingUnixStreamServer):
    def get_request(self):
        client, _ = super().get_request()
        client.settimeout(TIMEOUT)
        # The fixture has no forwarded client identity or configured authentication.
        return client, ("127.0.0.1", 0)


class UnixProxy(BaseRequestHandler):
    def handle(self):
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as explorer:
                explorer.settimeout(TIMEOUT)
                explorer.connect(str(INGRESS_SOCKET))
                self.request.settimeout(TIMEOUT)
                peers = {self.request: explorer, explorer: self.request}
                while peers:
                    readable, _, _ = select(peers, [], [], TIMEOUT)
                    if not readable:
                        return
                    for source in readable:
                        data = source.recv(65536)
                        if data:
                            peers[source].sendall(data)
                        else:
                            peers.pop(source).shutdown(socket.SHUT_WR)
        except OSError:
            return


def serve_explorer():
    from db_explorer.bootstrap import handler_for

    with ExplorerUnixServer(str(INGRESS_SOCKET), handler_for(Path("/web"))) as server:
        INGRESS_SOCKET.chmod(0o600)
        server.serve_forever()


if __name__ == "__main__":
    if argv[1:] == ["explorer"]:
        serve_explorer()
    elif argv[1:] == ["proxy"]:
        with ThreadingTCPServer(("0.0.0.0", INGRESS_PORT), UnixProxy) as server:
            server.serve_forever()
    else:
        raise SystemExit("Expected fixture role explorer or proxy.")
