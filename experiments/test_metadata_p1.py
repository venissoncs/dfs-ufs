"""
PESSOA 1: Guia de Testes Funcionais Automatizados (RF1 a RF10).
Valida todas as operações de Metadados, Diretórios, Regra de Não Repetição (disco/máquina),
Limite de 90% de disco, Controle de Concorrência (Locks/Leitura parcial bloqueada) e
Persistência/Recuperação do Controlador no SQLite.
"""
import hashlib
import os
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from fastapi.testclient import TestClient

# Configura banco temporário isolado antes de importar o app
TMP_DIR = tempfile.mkdtemp(prefix="dfs_p1_test_")
os.environ["CONTROLLER_DB_PATH"] = os.path.join(TMP_DIR, "test_metadata.db")

from controller.database import init_db, get_connection  # noqa: E402
from controller.main import app  # noqa: E402


def run_functional_tests() -> None:
    init_db()
    client = TestClient(app)
    results = []

    def check(test_id: str, objective: str, condition: bool, evidence: str = ""):
        status = "PASSOU" if condition else "FALHOU"
        results.append((test_id, objective, status, evidence))
        print(f"[{status}] {test_id} - {objective} | {evidence}")
        assert condition, f"Falha em {test_id}: {objective} ({evidence})"

    # 1. Registra 5 nós de armazenamento (cada um com 2 discos de 1 GB)
    for i in range(1, 6):
        r = client.post(
            "/cluster/register",
            json={
                "node_id": f"node{i}",
                "host_id": f"machine-{i}",
                "url": f"http://node{i}:8001",
                "disks": [
                    {"disk_id": "disk1", "total_bytes": 1_000_000_000, "used_bytes": 100_000_000 * i},
                    {"disk_id": "disk2", "total_bytes": 1_000_000_000, "used_bytes": 50_000_000 * i},
                ],
                "existing_chunks": [],
            },
        )
        assert r.status_code == 200

    # TF1 - Criação e listagem de diretórios (RF1)
    r_mkdir = client.post("/dirs", json={"path": "/projetos/ufs/2026"})
    r_ls = client.get("/dirs", params={"path": "/projetos/ufs"})
    check(
        "TF01",
        "Criar e listar árvore de diretórios (mkdir / ls)",
        r_mkdir.status_code == 200
        and r_ls.status_code == 200
        and any(d["name"] == "2026" for d in r_ls.json()["directories"]),
        f"dirs={r_ls.json().get('directories')}",
    )

    # TF2 - Alocação de arquivo com N=3 respeitando regra de não repetição de disco e máquina (RF1, RF3)
    h0 = hashlib.sha256(b"bloco-0").hexdigest()
    h1 = hashlib.sha256(b"bloco-1").hexdigest()
    alloc_resp = client.post(
        "/files/allocate",
        json={
            "path": "/projetos/ufs/2026/relatorio.pdf",
            "size": 2048,
            "file_hash": hashlib.sha256(b"bloco-0bloco-1").hexdigest(),
            "encrypted": False,
            "replication_factor": 3,
            "chunks": [
                {"index": 0, "chunk_id": "c-0", "size": 1024, "hash": h0},
                {"index": 1, "chunk_id": "c-1", "size": 1024, "hash": h1},
            ],
        },
    )
    assert alloc_resp.status_code == 200, alloc_resp.text
    alloc_data = alloc_resp.json()
    c0_targets = alloc_data["allocations"]["c-0"]
    c0_hosts = {t["host_id"] for t in c0_targets}
    c0_disks = {(t["node_id"], t["disk_id"]) for t in c0_targets}
    check(
        "TF02",
        "Alocação N=3 sem repetir disco nem máquina (RF3)",
        len(c0_targets) == 3 and len(c0_hosts) == 3 and len(c0_disks) == 3,
        f"hosts={sorted(c0_hosts)}, disks={sorted(c0_disks)}",
    )

    # TF3 - Concorrência (RF8): escrita simultânea no mesmo arquivo deve ser bloqueada (409)
    conflict_resp = client.post(
        "/files/allocate",
        json={
            "path": "/projetos/ufs/2026/relatorio.pdf",
            "size": 1024,
            "file_hash": h0,
            "chunks": [{"index": 0, "chunk_id": "c-conflict", "size": 1024, "hash": h0}],
        },
    )
    check(
        "TF03",
        "Bloqueio de escrita concorrente no mesmo arquivo (RF8 Lock)",
        conflict_resp.status_code == 409,
        f"status={conflict_resp.status_code}",
    )

    # TF4 - Isolamento de leitura (RF8): leitura de arquivo EM_ESCRITA é negada (409)
    partial_read = client.get(
        "/files/metadata", params={"path": "/projetos/ufs/2026/relatorio.pdf"}
    )
    check(
        "TF04",
        "Impedir leitura de arquivo parcialmente escrito (RF8)",
        partial_read.status_code == 409,
        f"status={partial_read.status_code}",
    )

    # TF5 - Confirmação de blocos e quórum de escrita W=2 -> SUB_REPLICADO e N=3 -> INTEGRO
    for cid, chash in [("c-0", h0), ("c-1", h1)]:
        for idx, t in enumerate(alloc_data["allocations"][cid]):
            c_resp = client.post(
                "/files/confirm-chunk",
                json={
                    "chunk_id": cid,
                    "node_id": t["node_id"],
                    "disk_id": t["disk_id"],
                    "hash": chash,
                },
            )
            assert c_resp.status_code == 200

    meta_resp = client.get(
        "/files/metadata", params={"path": "/projetos/ufs/2026/relatorio.pdf"}
    )
    meta = meta_resp.json()
    check(
        "TF05",
        "Promoção para INTEGRO após confirmação das réplicas e liberação de leitura",
        meta_resp.status_code == 200 and meta["state"] == "INTEGRO",
        f"state={meta['state']}, chunks={meta['chunks_count']}",
    )

    # TF6 - Limite de uso de disco de 90% (RF7)
    # Deixa todos os discos de node1..node4 com 95% de ocupação; apenas node5 tem espaço (<90%)
    for i in range(1, 5):
        client.post(
            "/cluster/heartbeat",
            json={
                "node_id": f"node{i}",
                "disks": [
                    {"disk_id": "disk1", "total_bytes": 1_000_000_000, "used_bytes": 950_000_000},
                    {"disk_id": "disk2", "total_bytes": 1_000_000_000, "used_bytes": 950_000_000},
                ],
            },
        )
    sub_alloc = client.post(
        "/files/allocate",
        json={
            "path": "/projetos/ufs/2026/sub.bin",
            "size": 512,
            "file_hash": h0,
            "replication_factor": 3,
            "chunks": [{"index": 0, "chunk_id": "c-sub", "size": 512, "hash": h0}],
        },
    ).json()
    chosen_nodes = {t["node_id"] for t in sub_alloc["allocations"]["c-sub"]}
    check(
        "TF06",
        "Respeitar limite de 90% de uso do disco e aceitar sub-replicado quando faltam nós (RF3/RF7)",
        chosen_nodes == {"node5"} and len(sub_alloc["allocations"]["c-sub"]) == 2,
        f"chosen_nodes={chosen_nodes}, replicas_allocated={len(sub_alloc['allocations']['c-sub'])}",
    )

    # Encerra o upload usado só para testar alocação antes de remover sua pasta.
    assert client.delete(f"/files/uploads/{sub_alloc['file_id']}").status_code == 200

    # TF7 - Renomear/mover arquivo e remover arquivo/diretório (RF1)
    mv_resp = client.post(
        "/files/rename",
        json={
            "old_path": "/projetos/ufs/2026/relatorio.pdf",
            "new_path": "/projetos/ufs/relatorio_final.pdf",
        },
    )
    rm_dir = client.delete(
        "/dirs", params={"path": "/projetos/ufs/2026", "recursive": True}
    )
    meta_moved = client.get(
        "/files/metadata", params={"path": "/projetos/ufs/relatorio_final.pdf"}
    )
    check(
        "TF07",
        "Renomear/mover arquivo (mv) e remover diretório recursivamente (rmdir)",
        mv_resp.status_code == 200
        and rm_dir.status_code == 200
        and meta_moved.status_code == 200,
        f"new_path={meta_moved.json().get('path')}",
    )

    # TF8 - Persistência e recuperação de metadados após reinicialização do controlador (RF10)
    init_db()  # Simula reboot do controlador recarregando o banco SQLite
    after_reboot = client.get(
        "/files/metadata", params={"path": "/projetos/ufs/relatorio_final.pdf"}
    )
    check(
        "TF08",
        "Persistência e reconstrução de metadados após reinício do controlador (RF10)",
        after_reboot.status_code == 200
        and after_reboot.json()["file_hash"] == hashlib.sha256(b"bloco-0bloco-1").hexdigest(),
        f"state_after_reboot={after_reboot.json().get('state')}",
    )

    shutil.rmtree(TMP_DIR, ignore_errors=True)
    print("\n=== TODOS OS 8 TESTES FUNCIONAIS DA PESSOA 1 PASSARAM COM SUCESSO! ===")


if __name__ == "__main__":
    run_functional_tests()
