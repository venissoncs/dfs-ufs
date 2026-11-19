"""Ações fixas para o Compose local de demonstração, habilitadas explicitamente."""
import os
import re
import json
import time

import httpx
from fastapi import HTTPException


def enabled():
    return os.getenv("DFS_DEMO_DOCKER") == "1"


def action(node_id, operation, chunk_id=None, disk_id=None):
    if not enabled():
        raise HTTPException(409, "Ações Docker desabilitadas. Inicie com docker-compose.demo.yml.")
    if node_id not in {f"node{i}" for i in range(1, 6)}:
        raise HTTPException(400, "Nó inválido.")
    if operation not in {"stop", "start", "corrupt"}:
        raise HTTPException(400, "Ação inválida.")
    if operation == "corrupt" and (
        disk_id not in {"disk1", "disk2"} or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", chunk_id or "")
    ):
        raise HTTPException(400, "Disco ou bloco inválido.")
    try:
        with httpx.Client(transport=httpx.HTTPTransport(uds="/var/run/docker.sock"),
                          base_url="http://docker", timeout=20) as client:
            def call(method, path, **kwargs):
                response = client.request(method, path, **kwargs)
                if response.status_code == 304 and method == "POST":
                    return None
                response.raise_for_status()
                return response.json() if response.content else None

            own = call("GET", f"/containers/{os.environ['HOSTNAME']}/json")
            project = own["Config"]["Labels"].get("com.docker.compose.project")
            # Descobre pelo projeto/serviço, inclusive em clusters de teste isolados.
            matches = call("GET", "/containers/json", params={"all": "true", "filters": json.dumps({
                "label": [f"com.docker.compose.project={project}", f"com.docker.compose.service={node_id}"]})})
            if not project or len(matches) != 1:
                raise HTTPException(409, "Não foi possível identificar o nó deste projeto Compose.")
            container_id = matches[0]["Id"]
            if operation in {"stop", "start"}:
                call("POST", f"/containers/{container_id}/{operation}", params={"t": 1} if operation == "stop" else {})
            else:
                script = ("from pathlib import Path; import sys; "
                          "p=Path('/data',sys.argv[1],sys.argv[2]+'.chunk'); "
                          "assert p.is_file(), 'Bloco ausente'; "
                          "p.write_bytes(b'DCOMP_DEMO_CORRUPTED')")
                execution = call("POST", f"/containers/{container_id}/exec", json={
                    "Cmd": ["python", "-c", script, disk_id, chunk_id],
                    "AttachStdout": False, "AttachStderr": False})
                call("POST", f"/exec/{execution['Id']}/start", json={"Detach": False, "Tty": False})
                result = call("GET", f"/exec/{execution['Id']}/json")
                deadline = time.monotonic() + 5
                while result.get("Running") and time.monotonic() < deadline:
                    time.sleep(0.05)
                    result = call("GET", f"/exec/{execution['Id']}/json")
                if result.get("ExitCode") != 0:
                    raise HTTPException(409, "Não foi possível alterar a réplica física no nó.")
    except (httpx.HTTPError, KeyError) as exc:
        raise HTTPException(503, "Docker indisponível para a ação de demonstração.") from exc
    return {"status": operation, "node_id": node_id}


def recent_events(limit):
    """Lê stdout do Compose, onde os eventos realmente ficam em contêineres."""
    events = []
    try:
        with httpx.Client(transport=httpx.HTTPTransport(uds="/var/run/docker.sock"),
                          base_url="http://docker", timeout=5) as client:
            own = client.get(f"/containers/{os.environ['HOSTNAME']}/json")
            own.raise_for_status()
            project = own.json()["Config"]["Labels"]["com.docker.compose.project"]
            containers = client.get("/containers/json", params={"all": "true", "filters": json.dumps({
                "label": [f"com.docker.compose.project={project}"]})})
            containers.raise_for_status()
            for container in containers.json():
                if container["Labels"].get("com.docker.compose.service") not in {"controller", "node1", "node2", "node3", "node4", "node5"}:
                    continue
                response = client.get(f"/containers/{container['Id']}/logs", params={
                    "stdout": "true", "stderr": "true", "tail": limit})
                response.raise_for_status()
                data = response.content
                parts = []
                while len(data) >= 8 and data[0] in (1, 2) and data[1:4] == b'\0\0\0':
                    size = int.from_bytes(data[4:8], "big")
                    parts.append(data[8:8 + size])
                    data = data[8 + size:]
                for line in b''.join(parts or [data]).decode("utf-8", errors="replace").splitlines():
                    try:
                        item = json.loads(line)
                        if "event" in item and "timestamp" in item:
                            events.append(item)
                    except ValueError:
                        pass
    except (httpx.HTTPError, KeyError):
        pass
    return sorted(events, key=lambda item: item["timestamp"], reverse=True)[:limit]
