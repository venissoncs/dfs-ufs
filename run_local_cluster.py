"""
Script utilitário para subir e manter o cluster DFS completo rodando localmente
(1 Controlador na porta 8000 + 5 Storage Nodes nas portas 8001 a 8005, cada um com 2 discos).
"""
import os
import subprocess
import sys
import time
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent
DATA_DIR = REPO_DIR / "runtime_data"


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    db_path = DATA_DIR / "metadata.db"
    cfg_path = REPO_DIR / "config.yaml"

    base_env = dict(
        os.environ,
        PYTHONPATH=str(REPO_DIR),
        DFS_CONFIG_PATH=str(cfg_path),
        CONTROLLER_DB_PATH=str(db_path),
        PYTHONIOENCODING="utf-8",
    )

    procs = []
    try:
        print("Iniciando Controlador em http://localhost:8000 ...")
        ctl_log = open(DATA_DIR / "controller.log", "a", encoding="utf-8")
        procs.append(
            subprocess.Popen(
                [sys.executable, "-m", "uvicorn", "controller.main:app", "--host", "0.0.0.0", "--port", "8000"],
                cwd=str(REPO_DIR),
                env=base_env,
                stdout=ctl_log,
                stderr=ctl_log,
            )
        )
        time.sleep(2.0)

        for i in range(1, 6):
            port = 8000 + i
            d1 = DATA_DIR / f"node{i}_disk1"
            d2 = DATA_DIR / f"node{i}_disk2"
            d1.mkdir(parents=True, exist_ok=True)
            d2.mkdir(parents=True, exist_ok=True)
            node_log = open(DATA_DIR / f"node{i}.log", "a", encoding="utf-8")
            node_env = dict(
                base_env,
                NODE_ID=f"node{i}",
                HOST_ID=f"machine-{i}",
                NODE_URL=f"http://127.0.0.1:{port}",
                CONTROLLER_URL="http://127.0.0.1:8000",
                DISKS=f"disk1:{d1},disk2:{d2}",
            )
            print(f"Iniciando Storage Node {i} em http://localhost:{port} (disk1, disk2)...")
            procs.append(
                subprocess.Popen(
                    [sys.executable, "-m", "uvicorn", "storage_node.main:app", "--host", "0.0.0.0", "--port", str(port)],
                    cwd=str(REPO_DIR),
                    env=node_env,
                    stdout=node_log,
                    stderr=node_log,
                )
            )

        print("\n=== CLUSTER DFS ONLINE ===")
        print("- Swagger UI (Controlador): http://localhost:8000/docs")
        print("- Status do Cluster:        http://localhost:8000/cluster/status")
        print("- Storage Nodes:            http://localhost:8001 .. http://localhost:8005")
        print("\nPressione Ctrl+C para encerrar todos os nós.")

        while True:
            time.sleep(2.0)
    except KeyboardInterrupt:
        print("\nEncerrando cluster...")
    finally:
        for p in procs:
            try:
                p.terminate()
            except Exception:
                pass


if __name__ == "__main__":
    main()
