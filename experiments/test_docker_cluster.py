"""Valida o Compose em portas/volumes isolados. Requer Docker e dependências Python.

Uso: python experiments/test_docker_cluster.py [--skip-build]
O ambiente de teste é removido ao terminar; o cluster local não é alterado.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import httpx
import yaml

REPO = Path(__file__).resolve().parent.parent
IMAGE = "dfs-ufs-part1-validation:local"
REMOTE = "/equipe4/testes/dados.bin"


def run(args, **kwargs):
    result = subprocess.run(args, cwd=REPO, capture_output=True, text=True, encoding="utf-8", errors="replace", **kwargs)
    if result.returncode:
        raise RuntimeError(f"Falha em {args}:\n{result.stdout}\n{result.stderr}")
    return result.stdout


def wait_until(check, description, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (httpx.HTTPError, KeyError, ValueError):
            pass
        time.sleep(0.5)
    raise AssertionError(f"Tempo esgotado: {description}")


def free_base():
    for base in range(28000, 29000, 10):
        sockets = []
        try:
            for port in range(base, base + 6):
                listener = socket.socket()
                sockets.append(listener)
                listener.bind(("127.0.0.1", port))
            return base
        except OSError:
            pass
        finally:
            for listener in sockets:
                listener.close()
    raise RuntimeError("Não há seis portas livres na faixa de teste.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--skip-build", action="store_true")
    args = parser.parse_args()
    run(["docker", "info", "--format", "{{.ServerVersion}}"], timeout=30)
    if not args.skip_build:
        print("Construindo imagem...", flush=True)
        run(["docker", "build", "-t", IMAGE, "."], timeout=600)

    project = "dfs-part1-test-" + uuid.uuid4().hex[:10]
    base = free_base()
    url = f"http://127.0.0.1:{base}"
    with tempfile.TemporaryDirectory(prefix="dfs_docker_") as temporary:
        root = Path(temporary)
        config = yaml.safe_load((REPO / "config.yaml").read_text(encoding="utf-8"))
        config.update(replication_factor=3, write_quorum=2, chunk_size_bytes=1024)
        config["encryption"] = {"enabled": True, "algorithm": "AES-256-GCM", "key_hex": "0123456789abcdef" * 4}
        config["heartbeat"] = {"interval_sec": 1, "suspect_timeout_sec": 3, "dead_timeout_sec": 5}
        config["storage"].update(scrubbing_interval_sec=4, repair_scan_interval_sec=1)
        cfg_path = root / "config.yaml"
        cfg_path.write_text(yaml.safe_dump(config), encoding="utf-8")
        compose = yaml.safe_load((REPO / "docker-compose.yml").read_text(encoding="utf-8"))
        for name, service in compose["services"].items():
            service.pop("build", None)
            service.pop("container_name", None)
            service["image"] = IMAGE
            offset = 0 if name == "controller" else int(name[4:])
            service["ports"] = [f"127.0.0.1:{base + offset}:{8000 if offset == 0 else 8001}"]
            service["volumes"][0] = {"type": "bind", "source": str(cfg_path), "target": "/app/config.yaml", "read_only": True}
            if offset:
                service["environment"] = [e for e in service["environment"] if not e.startswith("NODE_PUBLIC_URL=")]
                service["environment"].append(f"NODE_PUBLIC_URL=http://127.0.0.1:{base + offset}")
        compose_file = root / "compose.json"
        compose_file.write_text(json.dumps(compose), encoding="utf-8")
        cmd = ["docker", "compose", "--project-name", project, "-f", str(compose_file)]
        env = dict(os.environ, DFS_CONFIG_PATH=str(cfg_path), CONTROLLER_URL=url, PYTHONIOENCODING="utf-8")

        def cli(*items):
            return run([sys.executable, "-m", "client.cli", *map(str, items)], env=env, timeout=90)

        def metadata():
            r = httpx.get(f"{url}/files/metadata", params={"path": REMOTE}, timeout=5)
            r.raise_for_status()
            return r.json()

        def healthy(exclude=None):
            data = metadata()
            return data if data["state"] == "INTEGRO" and all(
                c["live_replicas_count"] == 3 and all(r["node_id"] != exclude for r in c["replicas"])
                for c in data["chunks"]
            ) else None

        try:
            run(cmd + ["up", "-d", "--no-build"], timeout=120)
            wait_until(lambda: httpx.get(f"{url}/cluster/status", timeout=5).json()["nodes_by_state"].get("VIVO") == 5, "cinco nós vivos")
            print(f"[OK] Docker: 1 controlador + 5 nós, portas {base}–{base + 5}.", flush=True)
            raw = bytes(i % 256 for i in range(3500))
            source = root / "original.bin"
            source.write_bytes(raw)
            cli("put", source, REMOTE, "-n", "3")
            meta = wait_until(healthy, "replicação N=3")
            assert all(len({r["host_id"] for r in c["replicas"]}) == 3 for c in meta["chunks"])
            copy = root / "download.bin"
            cli("get", REMOTE, copy)
            assert copy.read_bytes() == raw
            print("[OK] CLI no host: transferência direta, AES-GCM, SHA-256 e três máquinas distintas.", flush=True)

            node = shutil.which("node")
            if node:
                print(run([node, str(REPO / "experiments/test_browser_transfers.cjs"), url], timeout=90).strip(), flush=True)

            rep = meta["chunks"][0]["replicas"][0]
            cid = meta["chunks"][0]["chunk_id"]
            run(cmd + ["exec", "-T", rep["node_id"], "python", "-c",
                       "from pathlib import Path; import sys; Path('/data',sys.argv[1],sys.argv[2]+'.chunk').write_bytes(b'CORRUPTED')", rep["disk_id"], cid], timeout=30)
            cli("get", REMOTE, copy)
            assert copy.read_bytes() == raw
            wait_until(healthy, "reparo de corrupção")
            print("[OK] Corrupção real no volume: leitura íntegra e re-replicação automática.", flush=True)

            failed = healthy()["chunks"][0]["replicas"][0]["node_id"]
            run(cmd + ["stop", "-t", "1", failed], timeout=30)
            wait_until(lambda: healthy(exclude=failed), "recuperação após parada de nó")
            cli("get", REMOTE, copy)
            assert copy.read_bytes() == raw
            run(cmd + ["start", failed], timeout=30)
            wait_until(lambda: httpx.get(f"{url}/cluster/status").json()["nodes_by_state"].get("VIVO") == 5, "retorno do nó")
            print("[OK] Nó parado, falha detectada, N=3 restaurado e nó reintegrado.", flush=True)

            run(cmd + ["restart", "controller"], timeout=30)
            wait_until(healthy, "persistência após reinício do controlador")
            cli("get", REMOTE, copy)
            assert copy.read_bytes() == raw
            print("[OK] Reinício do controlador preservou metadados e conteúdo.", flush=True)

            draining = healthy()["chunks"][0]["replicas"][0]["node_id"]
            r = httpx.post(f"{url}/cluster/drain/{draining}", timeout=10)
            r.raise_for_status()
            wait_until(lambda: healthy(exclude=draining), "migração por drain")
            cli("get", REMOTE, copy)
            assert copy.read_bytes() == raw
            print("[OK] Drain migrou réplicas sem perda de dados.", flush=True)
            print("VALIDAÇÃO DOCKER PASSOU.", flush=True)
        except Exception:
            print(run(cmd + ["logs", "--no-color", "--tail", "20"], timeout=30), flush=True)
            raise
        finally:
            # Projeto aleatório criado acima: remove somente contêineres e volumes deste teste.
            run(cmd + ["down", "--volumes", "--remove-orphans"], timeout=120)
            print("Ambiente isolado de teste removido.", flush=True)


if __name__ == "__main__":
    main()
