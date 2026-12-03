"""Run from the repo root with PYTHONPATH=src python3 -B db_explorer/network/verify_namespace.py.

Requires a local Linux Docker Engine, Docker Compose, and the cached image
pinned in compose.fixture.yaml. Each profile gets a unique, disposable project.
Ingress is fixture-internal HTTP. DB and mail traffic uses synthetic bytes.
See --help for profile selection and a render-only check.
"""

import argparse
from contextlib import ExitStack
import errno
from functools import partial
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import signal
import socket
from socketserver import BaseRequestHandler, ThreadingTCPServer, ThreadingUDPServer
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep
from uuid import uuid4

from ingress import INGRESS_PORT, TIMEOUT
from policy import relay_sockets


COMPOSE_FILE = Path(__file__).resolve().with_name("compose.fixture.yaml")
ROUTE_DIR = Path("/egress/routes")
ROUTES = {
    "db-source": ("db-mail", 5432),
    "db-mart": ("db-mail", 5433),
    "mail": ("db-mail", 587),
    "db-realtime": ("clickhouse", 9000),
}
TCP_PORTS = {"db-mail": (5432, 5433, 587, 15432, 53), "trap": (5432,), "clickhouse": (9000,)}
DNS_QUERY = bytes.fromhex("db2901000001000000000000") + b"\x07fixture\x04test\x00\x00\x01\x00\x01"
DNS_REPLY = DNS_QUERY[:2] + b"\x81\x83" + DNS_QUERY[4:]
PAYLOAD = b"fixture exchange\n"
ROUTE_ERRORS = {errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EADDRNOTAVAIL}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def tcp_reply(role, port):
    return f"{role}:{port}:".encode() + PAYLOAD


class StreamSink(BaseRequestHandler):
    def handle(self):
        self.request.settimeout(TIMEOUT)
        with self.request.makefile("rb") as incoming:
            payload = incoming.read(len(PAYLOAD) + 1)
        if payload == PAYLOAD:
            self.request.sendall(tcp_reply(self.server.role, self.server.server_address[1]))


class DatagramSink(BaseRequestHandler):
    def handle(self):
        payload, stream = self.request
        port = self.server.server_address[1]
        if port == 53 and payload == DNS_QUERY:
            stream.sendto(DNS_REPLY, self.client_address)
        elif port == 9999 and payload == PAYLOAD:
            stream.sendto(tcp_reply("db-mail", port), self.client_address)


def serve_until_stopped():
    stopped = Event()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    stopped.wait()


def serve_sink(role):
    class TCP6(ThreadingTCPServer):
        address_family = socket.AF_INET6
        daemon_threads = True

    class UDP6(ThreadingUDPServer):
        address_family = socket.AF_INET6
        daemon_threads = True

    # A dual-stack bind receives both peer address families on the internal bridge.
    with ExitStack() as stack:
        servers = []
        for port in TCP_PORTS[role]:
            server = stack.enter_context(TCP6(("::", port), StreamSink, bind_and_activate=False))
            server.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            server.role = role
            server.server_bind()
            server.server_activate()
            servers.append(server)
        if role == "db-mail":
            for port in (53, 9999):
                server = stack.enter_context(UDP6(("::", port), DatagramSink, bind_and_activate=False))
                server.socket.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
                server.server_bind()
                server.server_activate()
                servers.append(server)
        for server in servers:
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05})
            thread.start()
            stack.callback(thread.join)
            stack.callback(server.shutdown)
        serve_until_stopped()


def registered(targets):
    return {route: (role, port) for route, (role, port) in ROUTES.items() if role in targets}


def serve_relay():
    targets = json.loads(os.environ["DBX_FIXTURE_TARGETS"])
    routes = registered(targets)
    install = {
        "connections": [
            {"id": route.removeprefix("db-"), "host": f"{role}.test", "port": port}
            for route, (role, port) in routes.items() if route.startswith("db-")
        ],
        "mail": {
            "provider": "smtp",
            "smtp_security": "starttls",
            "smtp_host": "db-mail.test",
            "smtp_port": ROUTES["mail"][1],
        },
    }
    pins = {route: targets[role][0] for route, (role, _) in routes.items()}
    with relay_sockets(ROUTE_DIR, install, pins):
        serve_until_stopped()


def exchange(family, address):
    with socket.socket(family, socket.SOCK_STREAM) as stream:
        stream.settimeout(TIMEOUT)
        stream.connect(address)
        stream.sendall(PAYLOAD)
        stream.shutdown(socket.SHUT_WR)
        with stream.makefile("rb") as response:
            return response.read(128)


def expect_denied(family, kind, address, expected):
    with socket.socket(family, kind) as stream:
        stream.settimeout(TIMEOUT)
        try:
            stream.connect(address)
        except OSError as error:
            require(error.errno in expected, f"Unexpected result for {address}: {error}")
        else:
            raise RuntimeError(f"Unexpected connection to {address} (family {family}, type {kind})")


def probes(targets, operation):
    count = 0
    for role, addresses in targets.items():
        for family, address in zip((socket.AF_INET, socket.AF_INET6), addresses, strict=True):
            for port in TCP_PORTS[role]:
                endpoint = (address, port)
                if operation == "control":
                    require(exchange(family, endpoint) == tcp_reply(role, port), f"TCP control failed for {endpoint}")
                else:
                    expect_denied(family, socket.SOCK_STREAM, endpoint, ROUTE_ERRORS)
                count += 1
            if role == "db-mail":
                for port, query, reply in ((53, DNS_QUERY, DNS_REPLY), (9999, PAYLOAD, tcp_reply(role, 9999))):
                    endpoint = (address, port)
                    if operation == "control":
                        with socket.socket(family, socket.SOCK_DGRAM) as stream:
                            stream.settimeout(TIMEOUT)
                            stream.connect(endpoint)
                            stream.send(query)
                            require(stream.recv(512) == reply, f"UDP control failed for {endpoint}")
                    else:
                        # UDP connect performs a route lookup without emitting a packet.
                        expect_denied(family, socket.SOCK_DGRAM, endpoint, ROUTE_ERRORS)
                    count += 1
    return count


def check_ingress(address):
    connection = HTTPConnection(address, INGRESS_PORT, timeout=TIMEOUT)
    try:
        connection.request("GET", "/healthz")
        response = connection.getresponse()
        require(response.status == 200 and json.loads(response.read()) == {"status": "ok"},
                "Explorer health did not pass through Unix ingress.")
    finally:
        connection.close()


def check_explorer(targets, gateway_addresses, phase):
    interfaces = [name for _, name in socket.if_nameindex()]
    require(interfaces == ["lo"], f"Unexpected Explorer interfaces: {interfaces}")
    for family, address in gateway_addresses:
        # Check the real bridge gateway route without sending traffic to host services.
        expect_denied(family, socket.SOCK_DGRAM, (address, 9999), ROUTE_ERRORS)
    count = probes(targets, "deny")
    missing = {errno.ENOENT, errno.ECONNREFUSED}
    for route, (role, port) in registered(targets).items():
        path = str(ROUTE_DIR / f"{route}.sock")
        if phase == "online":
            require(exchange(socket.AF_UNIX, path) == tcp_reply(role, port), f"Wrong reply for {route}")
        else:
            expect_denied(socket.AF_UNIX, socket.SOCK_STREAM, path, missing)
    for route in ("db-unknown", "db-mail.test:15432"):
        expect_denied(socket.AF_UNIX, socket.SOCK_STREAM, str(ROUTE_DIR / f"{route}.sock"), {errno.ENOENT})
    print(f"interfaces {interfaces}, {count} TCP/DNS/UDP attempts denied, "
          f"{len(gateway_addresses)} bridge gateway routes denied, "
          f"2 unregistered sockets absent, {len(registered(targets))} registered sockets {phase}.")


def run(*command, **kwargs):
    result = subprocess.run(command, check=True, text=True, capture_output=True, timeout=45, **kwargs)
    return result.stdout.strip()


def wait_for(check):
    deadline = monotonic() + 12
    while True:
        try:
            return check()
        except subprocess.CalledProcessError:
            if monotonic() >= deadline:
                raise
            sleep(0.2)


def check_no_ports(services):
    for name, service in services.items():
        require(not service.get("ports"), f"Unexpected published ports on {name}")


def inspect_services(compose):
    ids = compose("ps", "-q").splitlines()
    return {
        item["Config"]["Labels"]["com.docker.compose.service"]: item
        for item in json.loads(run("docker", "inspect", *ids))
    }


def verify_profile(profile, config_only):
    project = f"dbx-f29-{uuid4().hex}"
    with TemporaryDirectory(prefix=f"{project}-") as temporary:
        uid = os.getuid()
        gid = os.getgid()
        for kind in ("ingress", "egress"):
            directory = Path(temporary) / kind
            directory.mkdir(mode=0o700)
            if not uid:
                # Keep the parent private and permit the unprivileged container user to write.
                directory.chmod(0o777)
        env = {key: value for key, value in os.environ.items() if not key.startswith("COMPOSE_")}
        env.update(DBX_FIXTURE_USER=f"{uid or 10001}:{gid or 10001}",
                   DBX_FIXTURE_SOCKETS=temporary, DBX_FIXTURE_TARGETS="")
        command = ["docker", "compose", "--env-file", "/dev/null", "-f", str(COMPOSE_FILE), "-p", project]
        if profile == "realtime":
            command.extend(("--profile", "realtime"))
        compose = partial(run, *command, env=env)
        config = json.loads(compose("config", "--format", "json"))
        services = config["services"]
        check_no_ports(services)
        require(services["explorer"]["network_mode"] == "none", "Explorer render must use network_mode: none.")
        require("clickhouse" in services if profile == "realtime" else "clickhouse" not in services,
                "ClickHouse fixture must belong to the realtime profile only.")
        require(config["networks"]["sinks"]["internal"], "Synthetic peers need an internal bridge.")
        print(f"{profile} {project}: rendered {len(services)} services with zero published ports.", flush=True)
        if config_only:
            return

        def inside(service, *args):
            return compose("exec", "-T", service, "python", "-B", "verify_namespace.py", *args)

        try:
            compose("up", "-d", "--no-build", "--pull", "never", *(name for name in services if name != "relay"))
            containers = inspect_services(compose)
            namespace = "import os; print(os.readlink('/proc/self/ns/net'))"
            host_ns = os.readlink("/proc/self/ns/net")
            explorer_ns = compose("exec", "-T", "explorer", "python", "-B", "-c", namespace)
            peer_ns = compose("exec", "-T", "ingress", "python", "-B", "-c", namespace)
            require(len({explorer_ns, peer_ns, host_ns}) == 3,
                    "Explorer, ingress peer and host must have distinct network namespaces.")

            bridge = f"{project}_sinks"
            targets = {}
            for role in TCP_PORTS.keys() & containers.keys():
                endpoint = containers[role]["NetworkSettings"]["Networks"][bridge]
                targets[role] = [endpoint["IPAddress"], endpoint["GlobalIPv6Address"]]
                require(all(targets[role]), f"Both IP families are required for {role}")
            gateway_addresses = []
            bridge_info = json.loads(run("docker", "network", "inspect", bridge))[0]
            for subnet in bridge_info["IPAM"]["Config"]:
                if address := subnet.get("Gateway"):
                    family = socket.AF_INET6 if ":" in address else socket.AF_INET
                    gateway_addresses.append((family, address))
            require({family for family, _ in gateway_addresses} == {socket.AF_INET, socket.AF_INET6},
                    "Expected both bridge gateway addresses for route checks.")
            target_json = json.dumps(targets, sort_keys=True)
            gateways = json.dumps(gateway_addresses)
            env["DBX_FIXTURE_TARGETS"] = target_json
            compose("up", "-d", "--no-deps", "--no-build", "--pull", "never", "relay")
            containers = inspect_services(compose)
            require(containers.keys() == services.keys(), "Expected every rendered fixture service to be running.")
            explorer = containers["explorer"]
            require(explorer["HostConfig"]["NetworkMode"] == "none",
                    "Runtime Explorer network mode differs from the render.")
            require(explorer["NetworkSettings"]["Networks"].keys() <= {"none"},
                    "Explorer has a Docker network attachment.")
            for name, item in containers.items():
                ports = item["NetworkSettings"]["Ports"] or {}
                require(not item["HostConfig"]["PortBindings"] and not any(ports.values()),
                        f"Host port binding found on {name}")
            print(f"  Explorer {explorer_ns}, ingress peer {peer_ns}, host {host_ns}. Runtime host port bindings: 0.")

            ingress_address = containers["ingress"]["NetworkSettings"]["Networks"][bridge]["IPAddress"]
            wait_for(lambda: inside("db-mail", "_ingress", ingress_address))
            print("  Explorer /healthz returned HTTP 200 through the fixed Unix ingress socket.")
            print("  Before relay stop:", wait_for(lambda: inside("ingress", "_control", target_json)))
            print("  Explorer:", wait_for(lambda: inside("explorer", "_explorer", target_json, gateways, "online")))
            compose("stop", "-t", "5", "relay")
            require("relay" not in inspect_services(compose), "Relay still running after stop.")
            print("  After relay stop:", inside("ingress", "_control", target_json))
            print("  Explorer:", inside("explorer", "_explorer", target_json, gateways, "offline"))
            inside("db-mail", "_ingress", ingress_address)
            print("  Unix ingress still returned HTTP 200 with the relay stopped.")
        finally:
            compose("down", "--timeout", "5")
            require(not compose("ps", "-aq"), "Fixture containers remain after cleanup.")
            require(not run("docker", "network", "ls", "-q", "--filter", f"label=com.docker.compose.project={project}"),
                    "Fixture network remains after cleanup.")
            print(f"  Cleaned up {project}.")


def interrupt(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--profile", choices=("basic", "realtime", "both"), default="both",
                        help="fixture profile to verify (default: both)")
    parser.add_argument("--config-only", action="store_true", help="verify rendered Compose without starting containers")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupt)
    for profile in ("basic", "realtime") if args.profile == "both" else (args.profile,):
        verify_profile(profile, args.config_only)


if __name__ == "__main__":
    try:
        match sys.argv[1:]:
            case ["_sink", role]:
                serve_sink(role)
            case ["_relay"]:
                serve_relay()
            case ["_control", target_json]:
                count = probes(json.loads(target_json), "control")
                print(f"{count} reachable IPv4/IPv6 TCP, direct DNS and UDP controls passed.")
            case ["_ingress", address]:
                check_ingress(address)
            case ["_explorer", target_json, gateways, phase]:
                check_explorer(json.loads(target_json), json.loads(gateways), phase)
            case _:
                main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"{error}\n{error.stderr or error.stdout}") from None
