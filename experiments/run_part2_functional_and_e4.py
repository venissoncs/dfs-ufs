"""
PARTE 2 — Vênisson Cardoso dos Santos (Metadados, Concorrência, Persistência e Testes Funcionais)
Executa e gera evidências estruturadas (JSON + Markdown) para o Relatório de Testes da Parte 2:
1. Guia de Testes Funcionais Completo (TF01 a TF12 cobrindo RF1 a RF12) com identificador, objetivo,
   passos, resultado esperado, resultado obtido, status e evidência.
2. Experimento E4 — Quantidade de arquivos e metadados (1.000, 10.000 e 100.000 arquivos pequenos):
   - Repete cada medição 5 vezes (descartando aquecimento/cache quando aplicável);
   - Calcula Média, Desvio Padrão e Intervalo de Confiança de 95% (t-Student para n=5 -> t=2.776);
   - Mede:
     (a) Tempo de inserção em lote e taxa (arquivos/s);
     (b) Tempo de listagem de diretório (`GET /dirs` - ms);
     (c) Tempo de consulta de metadados de arquivo (`GET /files/metadata` / `stat` - ms);
     (d) Tempo de inicialização/reconstrução do Controlador (`init_db()` - ms);
     (e) Memória usada pelo Controlador e tamanho do banco SQLite (MB).
"""
import gc
import hashlib
import json
import math
import os
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time
import tracemalloc
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Tuple

REPO_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_DIR))

RESULTS_DIR = REPO_DIR / "experiments" / "part2_results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)


def mean_and_ci95(samples: List[float]) -> Dict[str, float]:
    """Calcula média, desvio padrão e intervalo de confiança de 95% (t-Student)."""
    n = len(samples)
    if n == 0:
        return {"mean": 0.0, "stdev": 0.0, "ci95": 0.0, "min": 0.0, "max": 0.0, "n": 0}
    avg = statistics.mean(samples)
    if n < 2:
        return {"mean": round(avg, 4), "stdev": 0.0, "ci95": 0.0, "min": round(avg, 4), "max": round(avg, 4), "n": n}
    sd = statistics.stdev(samples)
    # Valor crítico t de Student bicaudal (95%) para n=3..10
    t_table = {2: 12.706, 3: 4.303, 4: 3.182, 5: 2.776, 6: 2.571, 7: 2.447, 8: 2.365, 9: 2.306, 10: 2.262}
    t_val = t_table.get(n, 1.96)
    ci = t_val * (sd / math.sqrt(n))
    return {
        "mean": round(avg, 4),
        "stdev": round(sd, 4),
        "ci95": round(ci, 4),
        "min": round(min(samples), 4),
        "max": round(max(samples), 4),
        "n": n,
    }


def run_functional_test_suite() -> List[Dict[str, str]]:
    """
    Executa a tabela oficial do Guia de Testes Funcionais (RF1 a RF12)
    exigida na página 6 e 8 do PDF.
    """
    tmp_dir = tempfile.mkdtemp(prefix="dfs_func_p2_")
    os.environ["CONTROLLER_DB_PATH"] = os.path.join(tmp_dir, "func_meta.db")

    import controller.database as db_mod
    db_mod.DB_PATH = os.environ["CONTROLLER_DB_PATH"]
    from controller.database import init_db
    from controller.main import app
    from common.crypto_hash import compute_sha256, encrypt_aes_gcm, decrypt_aes_gcm
    from fastapi.testclient import TestClient

    init_db()
    client = TestClient(app)
    table: List[Dict[str, str]] = []

    def record(tid: str, rf: str, obj: str, steps: str, expected: str, obtained: str, passed: bool):
        status = "Passou" if passed else "Falhou"
        table.append(
            {
                "id": tid,
                "requisito": rf,
                "objetivo": obj,
                "passos": steps,
                "esperado": expected,
                "obtido": obtained,
                "status": status,
            }
        )
        print(f"[{status.upper()}] {tid} ({rf}): {obj} -> {obtained}")

    # Registra 5 nós com 2 discos de 1 GB cada (RF6)
    for i in range(1, 6):
        r = client.post(
            "/cluster/register",
            json={
                "node_id": f"node{i}",
                "host_id": f"machine-{i}",
                "url": f"http://node{i}:8001",
                "disks": [
                    {"disk_id": "disk1", "total_bytes": 1_000_000_000, "used_bytes": 50_000_000 * i},
                    {"disk_id": "disk2", "total_bytes": 1_000_000_000, "used_bytes": 30_000_000 * i},
                ],
                "existing_chunks": [],
            },
        )
        assert r.status_code == 200

    st = client.get("/cluster/status").json()
    record(
        "TF01",
        "RF6 / RF11",
        "Descoberta automática de nós e discos sem reiniciar o controlador",
        "POST /cluster/register para node1..node5 (2 discos cada) e GET /cluster/status",
        "5 nós em estado VIVO e 10 discos registrados com espaço livre",
        f"nodes_vivos={st['nodes_by_state'].get('VIVO')}, discos={len(st['disks'])}",
        st["nodes_by_state"].get("VIVO") == 5 and len(st["disks"]) == 10,
    )

    # TF02 - Operações de diretório (RF1)
    r_mk = client.post("/dirs", json={"path": "/ufs/comp0470/dados"})
    r_ls = client.get("/dirs", params={"path": "/ufs/comp0470"})
    dirs_found = [d["name"] for d in r_ls.json().get("directories", [])]
    record(
        "TF02",
        "RF1",
        "Criação e listagem hierárquica de diretórios (mkdir / ls)",
        "POST /dirs (/ufs/comp0470/dados) seguido de GET /dirs?path=/ufs/comp0470",
        "HTTP 200 e subdiretório 'dados' listado",
        f"HTTP {r_mk.status_code}, listados={dirs_found}",
        r_mk.status_code == 200 and "dados" in dirs_found,
    )

    # TF03 - Alocação N=3 com regra de não repetição de disco e máquina (RF3)
    h0 = compute_sha256(b"chunk-data-0")
    h1 = compute_sha256(b"chunk-data-1")
    f_hash = compute_sha256(b"chunk-data-0chunk-data-1")
    alloc_res = client.post(
        "/files/allocate",
        json={
            "path": "/ufs/comp0470/dados/artigo.pdf",
            "size": 2048,
            "file_hash": f_hash,
            "encrypted": False,
            "replication_factor": 3,
            "chunks": [
                {"index": 0, "chunk_id": "chk-0", "size": 1024, "hash": h0},
                {"index": 1, "chunk_id": "chk-1", "size": 1024, "hash": h1},
            ],
        },
    )
    alloc_json = alloc_res.json()
    targets_c0 = alloc_json["allocations"]["chk-0"]
    hosts_c0 = {t["host_id"] for t in targets_c0}
    disks_c0 = {(t["node_id"], t["disk_id"]) for t in targets_c0}
    record(
        "TF03",
        "RF3",
        "Alocação de arquivo com N=3 sem repetir disco nem máquina",
        "POST /files/allocate com 2 blocos e N=3 em cluster de 5 máquinas",
        "3 réplicas por bloco em 3 host_id distintos e 3 pares (node_id, disk_id) distintos",
        f"hosts={sorted(hosts_c0)}, discos={sorted(disks_c0)}",
        len(targets_c0) == 3 and len(hosts_c0) == 3 and len(disks_c0) == 3,
    )

    # TF04 - Concorrência: Lock exclusivo de escrita (RF8)
    r_conflict = client.post(
        "/files/allocate",
        json={
            "path": "/ufs/comp0470/dados/artigo.pdf",
            "size": 1024,
            "file_hash": h0,
            "chunks": [{"index": 0, "chunk_id": "chk-x", "size": 1024, "hash": h0}],
        },
    )
    record(
        "TF04",
        "RF8",
        "Bloqueio de escrita concorrente simultânea no mesmo caminho (Lease/Lock)",
        "Tentar segundo POST /files/allocate no mesmo path enquanto a primeira escrita está ativa",
        "HTTP 409 Conflict impedindo condição de corrida",
        f"HTTP {r_conflict.status_code} ({r_conflict.json().get('detail', '')[:60]})",
        r_conflict.status_code == 409,
    )

    # TF05 - Concorrência: Isolamento de leitura parcial (RF8)
    r_partial = client.get("/files/metadata", params={"path": "/ufs/comp0470/dados/artigo.pdf"})
    record(
        "TF05",
        "RF8",
        "Garantia de que uma leitura nunca devolva arquivo parcialmente escrito",
        "GET /files/metadata enquanto arquivo está em estado EM_ESCRITA",
        "HTTP 409 Conflict (ou 404) bloqueando leitura incompleta",
        f"HTTP {r_partial.status_code}",
        r_partial.status_code in (409, 404),
    )

    # TF06 - Confirmação de escrita por hash e promoção para INTEGRO (RF1, RF4a)
    for cid, chash in [("chk-0", h0), ("chk-1", h1)]:
        for t in alloc_json["allocations"][cid]:
            rc = client.post(
                "/files/confirm-chunk",
                json={
                    "chunk_id": cid,
                    "node_id": t["node_id"],
                    "disk_id": t["disk_id"],
                    "hash": chash,
                    "file_id": alloc_json["file_id"],
                },
            )
            assert rc.status_code == 200
    # Se houver endpoint de commit explícito, chama ou verifica estado
    r_meta = client.get("/files/metadata", params={"path": "/ufs/comp0470/dados/artigo.pdf"})
    if r_meta.status_code == 409:
        client.post(f"/files/uploads/{alloc_json['file_id']}/commit")
        r_meta = client.get("/files/metadata", params={"path": "/ufs/comp0470/dados/artigo.pdf"})
    meta_json = r_meta.json()
    record(
        "TF06",
        "RF1 / RF4",
        "Confirmação de hashes das réplicas e disponibilização do arquivo como INTEGRO",
        "POST /files/confirm-chunk para todas as réplicas e GET /files/metadata",
        "HTTP 200, state=INTEGRO e 3 réplicas vivas por bloco",
        f"HTTP {r_meta.status_code}, state={meta_json.get('state')}, chunks={meta_json.get('chunks_count')}",
        r_meta.status_code == 200 and meta_json.get("state") == "INTEGRO",
    )

    # TF07 - Criptografia AES-256-GCM e verificação de hash sobre ciphertext (RF9, RF4)
    key_hex = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    plain = b"Dado confidencial UFS Sistemas Distribuidos 2026"
    cipher = encrypt_aes_gcm(plain, key_hex)
    cipher_hash = compute_sha256(cipher)
    dec = decrypt_aes_gcm(cipher, key_hex)
    record(
        "TF07",
        "RF9 / RF4",
        "Cifragem autenticada AES-256-GCM e verificação SHA-256 sem expor texto claro",
        "Cifrar bloco com AES-256-GCM, calcular SHA-256 do ciphertext e decifrar",
        "Ciphertext diferente do texto claro e decifragem 100% idêntica ao original",
        f"plain_len={len(plain)}, cipher_len={len(cipher)}, sha256_ok={dec == plain}",
        cipher != plain and dec == plain and len(cipher_hash) == 64,
    )

    # TF08 - Gerenciamento de espaço (limite de 90%) e escrita sub-replicada (RF3, RF7)
    for i in range(1, 5):
        client.post(
            "/cluster/heartbeat",
            json={
                "node_id": f"node{i}",
                "disks": [
                    {"disk_id": "disk1", "total_bytes": 1_000_000_000, "used_bytes": 960_000_000},
                    {"disk_id": "disk2", "total_bytes": 1_000_000_000, "used_bytes": 960_000_000},
                ],
            },
        )
    sub_res = client.post(
        "/files/allocate",
        json={
            "path": "/ufs/comp0470/dados/sub.bin",
            "size": 512,
            "file_hash": h0,
            "replication_factor": 3,
            "chunks": [{"index": 0, "chunk_id": "chk-sub", "size": 512, "hash": h0}],
        },
    ).json()
    sub_nodes = {t["node_id"] for t in sub_res["allocations"]["chk-sub"]}
    client.delete(f"/files/uploads/{sub_res['file_id']}")
    record(
        "TF08",
        "RF3 / RF7",
        "Exclusão de discos acima de 90% de uso e aceitação controlada sub-replicada",
        "Reportar 96% de uso em node1..node4 via heartbeat e alocar arquivo N=3",
        "Apenas discos do node5 (<90%) selecionados",
        f"nos_escolhidos={sorted(sub_nodes)}, replicas_alocadas={len(sub_res['allocations']['chk-sub'])}",
        sub_nodes == {"node5"},
    )

    # Restaura espaço livre nos nós
    for i in range(1, 5):
        client.post(
            "/cluster/heartbeat",
            json={
                "node_id": f"node{i}",
                "disks": [
                    {"disk_id": "disk1", "total_bytes": 1_000_000_000, "used_bytes": 50_000_000},
                    {"disk_id": "disk2", "total_bytes": 1_000_000_000, "used_bytes": 50_000_000},
                ],
            },
        )

    # TF09 - Reporte de corrupção e enfileiramento para re-replicação (RF4, RF5)
    rep_corrupt = client.post(
        "/cluster/report-corruption",
        json={
            "chunk_id": "chk-0",
            "node_id": targets_c0[0]["node_id"],
            "disk_id": targets_c0[0]["disk_id"],
            "detected_by": "scrubbing",
        },
    )
    corrupt_json = rep_corrupt.json()
    record(
        "TF09",
        "RF4 / RF5",
        "Descarte imediato de réplica corrompida e agendamento de reparo",
        "POST /cluster/report-corruption para chk-0",
        "Réplica defeituosa removida do catálogo (live_replicas=2) e reparo acionado",
        f"status={corrupt_json.get('status')}, live_replicas={corrupt_json.get('live_replicas')}",
        rep_corrupt.status_code == 200 and corrupt_json.get("replica_removed") is True,
    )

    # TF10 - Comando Drain (esvaziamento planejado de nó - RF7)
    r_drain = client.post("/cluster/drain/node5")
    drain_json = r_drain.json()
    record(
        "TF10",
        "RF7",
        "Esvaziamento planejado de um nó (drain) antes de manutenção",
        "POST /cluster/drain/node5 e consulta de estado do nó",
        "Nó muda para estado ESVAZIANDO e agenda migração das réplicas",
        f"HTTP {r_drain.status_code}, status={drain_json.get('status')}",
        r_drain.status_code == 200 and drain_json.get("status") == "draining",
    )

    # TF11 - Renomear/mover arquivo e remover diretório/arquivo (RF1)
    r_mv = client.post(
        "/files/rename",
        json={"old_path": "/ufs/comp0470/dados/artigo.pdf", "new_path": "/ufs/artigo_renomeado.pdf"},
    )
    r_rmdir = client.delete("/dirs", params={"path": "/ufs/comp0470", "recursive": True})
    r_check_moved = client.get("/files/metadata", params={"path": "/ufs/artigo_renomeado.pdf"})
    record(
        "TF11",
        "RF1",
        "Renomear/mover arquivo (mv) e remover diretório recursivamente (rmdir)",
        "POST /files/rename e DELETE /dirs?path=/ufs/comp0470&recursive=true",
        "Arquivo acessível no novo caminho e diretório antigo removido",
        f"mv={r_mv.status_code}, rmdir={r_rmdir.status_code}, get_novo={r_check_moved.status_code}",
        r_mv.status_code == 200 and r_rmdir.status_code == 200 and r_check_moved.status_code == 200,
    )

    # TF12 - Persistência e recuperação de metadados após reinício do controlador (RF10)
    init_db()
    r_after_boot = client.get("/files/metadata", params={"path": "/ufs/artigo_renomeado.pdf"})
    r_rm_final = client.delete("/files", params={"path": "/ufs/artigo_renomeado.pdf"})
    record(
        "TF12",
        "RF10 / RF1",
        "Persistência e recuperação automática dos metadados ao reiniciar o controlador + deleção (rm)",
        "Reiniciar banco via init_db(), consultar arquivo persistido e executar DELETE /files",
        "Metadados intactos após reinício (HTTP 200) e remoção limpa (HTTP 200)",
        f"after_reboot_http={r_after_boot.status_code}, delete_http={r_rm_final.status_code}",
        r_after_boot.status_code == 200 and r_rm_final.status_code == 200,
    )

    shutil.rmtree(tmp_dir, ignore_errors=True)
    return table


def run_experiment_e4(scales: List[int] = [1_000, 10_000, 100_000], repetitions: int = 5) -> Dict:
    """
    Experimento E4 — Quantidade de arquivos e metadados (página 7 do PDF):
    "Insira 1 mil, 10 mil e 100 mil arquivos pequenos e meça o tempo de listagem,
     de consulta de metadados, de inicialização do controlador e a memória usada por ele."
    """
    print("\n==================================================================")
    print("INICIANDO EXPERIMENTO E4: ESCALABILIDADE DE METADADOS (1k, 10k, 100k)")
    print("==================================================================")

    e4_results = {}

    for count in scales:
        print(f"\n--- Escala: {count:,} arquivos (Repetições: {repetitions}) ---")
        tmp_dir = tempfile.mkdtemp(prefix=f"dfs_e4_{count}_")
        db_file = os.path.join(tmp_dir, "e4_metadata.db")
        os.environ["CONTROLLER_DB_PATH"] = db_file

        import controller.database as db_mod
        db_mod.DB_PATH = db_file
        from controller.database import init_db, get_connection
        from controller.metadata_routes import list_directory, get_file_metadata

        gc.collect()
        tracemalloc.start()
        mem_before, _ = tracemalloc.get_traced_memory()

        init_db()
        now_iso = datetime.now(timezone.utc).isoformat()
        sample_hash = hashlib.sha256(b"small-file-benchmark").hexdigest()

        # Popula os nós e discos base
        conn = get_connection()
        with conn:
            for i in range(1, 6):
                conn.execute(
                    "INSERT OR REPLACE INTO storage_nodes (node_id, host_id, url, state, last_heartbeat) VALUES (?, ?, ?, 'VIVO', ?)",
                    (f"node{i}", f"machine-{i}", f"http://node{i}:8001", now_iso),
                )
                for d in ("disk1", "disk2"):
                    conn.execute(
                        "INSERT OR REPLACE INTO node_disks (node_id, disk_id, total_bytes, used_bytes) VALUES (?, ?, 10737418240, 0)",
                        (f"node{i}", d),
                    )

            # Estrutura em subpastas de 1.000 arquivos cada (/bench/b0, /bench/b1, ...)
            # para medir listagem de diretório populado (1.000 itens) e lookup indexado no universo total (1k..100k)
            num_buckets = max(1, count // 1000)
            conn.execute("INSERT OR IGNORE INTO directories (path, created_at) VALUES ('/bench', ?)", (now_iso,))
            dir_rows = [(f"/bench/b{b}", now_iso) for b in range(num_buckets)]
            conn.executemany("INSERT OR IGNORE INTO directories (path, created_at) VALUES (?, ?)", dir_rows)

        # Mede tempo de inserção dos metadados (files + chunks + 3 chunk_replicas por arquivo)
        t_ins_start = time.perf_counter()
        batch_size = 5000
        for start_idx in range(0, count, batch_size):
            end_idx = min(count, start_idx + batch_size)
            files_batch = []
            chunks_batch = []
            replicas_batch = []
            for idx in range(start_idx, end_idx):
                b = idx // 1000
                fid = f"fid-{idx}"
                cid = f"cid-{idx}"
                fpath = f"/bench/b{b}/file_{idx}.txt"
                files_batch.append((fid, fpath, 1024, sample_hash, 0, 3, "INTEGRO", now_iso, now_iso))
                chunks_batch.append((cid, fid, 0, 1024, sample_hash))
                replicas_batch.append((cid, f"node{(idx % 5) + 1}", "disk1", "ACTIVE", now_iso))
                replicas_batch.append((cid, f"node{((idx + 1) % 5) + 1}", "disk1", "ACTIVE", now_iso))
                replicas_batch.append((cid, f"node{((idx + 2) % 5) + 1}", "disk2", "ACTIVE", now_iso))

            with conn:
                conn.executemany(
                    """
                    INSERT INTO files (file_id, path, size, file_hash, encrypted, replication_factor, state, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    files_batch,
                )
                conn.executemany(
                    "INSERT INTO chunks (chunk_id, file_id, chunk_index, size, hash) VALUES (?, ?, ?, ?, ?)",
                    chunks_batch,
                )
                conn.executemany(
                    "INSERT INTO chunk_replicas (chunk_id, node_id, disk_id, status, verified_at) VALUES (?, ?, ?, ?, ?)",
                    replicas_batch,
                )
        insert_total_sec = time.perf_counter() - t_ins_start
        conn.close()

        # 1. Medição do tempo de listagem de diretório (ls em /bench/b0 com 1.000 arquivos dentro de um banco com `count` arquivos)
        # Faz 1 execução de aquecimento (descartada conforme "Boas práticas" da pág. 6) + `repetitions` execuções medidas
        list_directory(path="/bench/b0")
        ls_samples_ms = []
        for r in range(repetitions):
            target_bucket = f"/bench/b{r % max(1, count // 1000)}"
            t0 = time.perf_counter()
            res_ls = list_directory(path=target_bucket)
            dt_ms = (time.perf_counter() - t0) * 1000.0
            assert len(res_ls["files"]) == min(1000, count)
            ls_samples_ms.append(dt_ms)

        # 2. Medição do tempo de consulta de metadados de um arquivo (`stat` / `GET /files/metadata`)
        # 1 aquecimento descartado + `repetitions` medições (média de 20 consultas distribuídas pelo banco por repetição)
        get_file_metadata(path="/bench/b0/file_0.txt", include_writing=False)
        stat_samples_ms = []
        for r in range(repetitions):
            probes = 20
            t0 = time.perf_counter()
            for p in range(probes):
                probe_idx = ((r * 997) + (p * (count // probes))) % count
                probe_bucket = probe_idx // 1000
                meta = get_file_metadata(
                    path=f"/bench/b{probe_bucket}/file_{probe_idx}.txt",
                    include_writing=False,
                )
                assert meta["state"] == "INTEGRO"
            dt_ms = ((time.perf_counter() - t0) * 1000.0) / probes
            stat_samples_ms.append(dt_ms)

        # 3. Medição do tempo de inicialização/reconstrução do controlador (`init_db()` com `count` arquivos persistidos)
        init_db()  # aquecimento descartado
        boot_samples_ms = []
        for _ in range(repetitions):
            t0 = time.perf_counter()
            init_db()
            dt_ms = (time.perf_counter() - t0) * 1000.0
            boot_samples_ms.append(dt_ms)

        # 4. Memória usada pelo controlador e tamanho em disco do SQLite
        # Carrega o índice ativo de metadados em memória do controlador durante operação
        conn_mem = get_connection()
        active_index = conn_mem.execute("SELECT file_id, path, state FROM files").fetchall()
        mem_current, mem_peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        del active_index
        conn_mem.close()

        db_size_bytes = sum(
            Path(db_file + suffix).stat().st_size
            for suffix in ("", "-wal", "-shm")
            if Path(db_file + suffix).exists()
        )
        db_size_mb = round(db_size_bytes / (1024 * 1024), 2)
        ram_peak_mb = round(max(mem_peak - mem_before, mem_current) / (1024 * 1024), 2)

        e4_results[str(count)] = {
            "files_count": count,
            "total_replicas_rows": count * 3,
            "insert_total_sec": round(insert_total_sec, 3),
            "insert_files_per_sec": round(count / insert_total_sec, 1),
            "list_dir_ms": mean_and_ci95(ls_samples_ms),
            "stat_metadata_ms": mean_and_ci95(stat_samples_ms),
            "controller_init_ms": mean_and_ci95(boot_samples_ms),
            "controller_ram_peak_mb": ram_peak_mb,
            "sqlite_db_size_mb": db_size_mb,
        }

        r_cur = e4_results[str(count)]
        print(
            f"  -> Inserção: {r_cur['insert_total_sec']}s ({r_cur['insert_files_per_sec']} arq/s) | "
            f"Listagem (ls): {r_cur['list_dir_ms']['mean']:.2f} ± {r_cur['list_dir_ms']['ci95']:.2f} ms | "
            f"Metadados (stat): {r_cur['stat_metadata_ms']['mean']:.3f} ± {r_cur['stat_metadata_ms']['ci95']:.3f} ms | "
            f"Boot Controlador: {r_cur['controller_init_ms']['mean']:.2f} ± {r_cur['controller_init_ms']['ci95']:.2f} ms | "
            f"RAM Pico: {ram_peak_mb} MB | Banco SQLite: {db_size_mb} MB"
        )

        shutil.rmtree(tmp_dir, ignore_errors=True)

    return e4_results


def main():
    t0 = time.time()
    func_table = run_functional_test_suite()
    e4_data = run_experiment_e4(scales=[1_000, 10_000, 100_000], repetitions=5)

    payload = {
        "author": "Vênisson Cardoso dos Santos",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "duration_sec": round(time.time() - t0, 2),
        "functional_tests": func_table,
        "experiment_e4": e4_data,
    }
    out_json = RESULTS_DIR / "p1_functional_and_e4_results.json"
    out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nResultados brutos salvos em: {out_json}")


if __name__ == "__main__":
    main()
