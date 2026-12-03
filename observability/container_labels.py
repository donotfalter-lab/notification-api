"""Tells Prometheus which compose service each container's cgroup belongs to.

Why: this machine's Docker uses the containerd image store, which cAdvisor can't read.
So cAdvisor runs without the Docker socket and measures CPU and memory per cgroup,
labelled only `id="/system.slice/docker-<container id>.scope"`. This exporter reads
the Docker socket (read-only) and publishes, for every running container,

    container_service_info{id="/system.slice/docker-<id>.scope", service="worker",
                           name="notification-api-worker-3", project="notification-api"} 1

so dashboards can join on `id`:

    sum by (service) (
      rate(container_cpu_usage_seconds_total{cpu="total"}[30s])
      * on (id) group_left (service, name) container_service_info)

Standard library only. Settings from the environment:
    DOCKER_SOCKET          default /var/run/docker.sock
    CGROUP_PATH_TEMPLATE   default /system.slice/docker-{id}.scope (systemd cgroup driver)
    LISTEN_PORT            default 9101
"""

import http.client
import json
import os
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DOCKER_SOCKET = os.environ.get("DOCKER_SOCKET", "/var/run/docker.sock")
CGROUP_PATH_TEMPLATE = os.environ.get("CGROUP_PATH_TEMPLATE", "/system.slice/docker-{id}.scope")
LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "9101"))


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path: str):
        super().__init__("localhost", timeout=5)
        self._path = path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(5)
        self.sock.connect(self._path)


def running_containers() -> list[dict]:
    conn = _UnixConnection(DOCKER_SOCKET)
    try:
        conn.request("GET", "/containers/json")
        response = conn.getresponse()
        if response.status != 200:
            raise RuntimeError(f"Docker API answered {response.status}")
        return json.loads(response.read())
    finally:
        conn.close()


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def render() -> str:
    lines = [
        "# HELP container_service_info Maps a container's cgroup id to its compose service. Always 1.",
        "# TYPE container_service_info gauge",
    ]
    for c in running_containers():
        labels = c.get("Labels") or {}
        name = (c.get("Names") or ["/?"])[0].lstrip("/")
        values = {
            "id": CGROUP_PATH_TEMPLATE.format(id=c["Id"]),
            "service": labels.get("com.docker.compose.service", name),
            "name": name,
            "project": labels.get("com.docker.compose.project", ""),
        }
        body = ",".join(f'{k}="{_escape(v)}"' for k, v in values.items())
        lines.append(f"container_service_info{{{body}}} 1")
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 (http.server's naming)
        if self.path != "/metrics":
            self.send_error(404)
            return
        try:
            payload, status = render().encode(), 200
        except Exception as exc:  # Docker unreachable: say so, Prometheus marks the target down
            payload, status = f"error: {exc}\n".encode(), 503
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args) -> None:  # quiet: Prometheus scrapes every 5 s
        pass


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), Handler).serve_forever()
