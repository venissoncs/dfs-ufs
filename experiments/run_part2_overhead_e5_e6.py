"""
PARTE 2 — Yasmim de Andrade Lima Sales (Pessoa 4: Sobrecarga E5 e E6 + Gráficos Estatísticos)
Etapa 1: Estrutura base, instrumentação de disco/CPU e Experimento E5 (custo da replicação).
"""
import argparse
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Dict

import httpx
import yaml

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from common.crypto_hash import compute_sha256, decrypt_aes_gcm, encrypt_aes_gcm
from experiments.p2_cluster import (
    LocalCluster,
    environment_info,
    fmt_ci,
    mean_ci95,
    write_csv,
    write_json,
)

RESULTS_DIR = REPO / "experiments" / "part2_results" / "p4_overhead"
CHARTS_DIR = RESULTS_DIR / "charts"
LOGS_DIR = RESULTS_DIR / "logs"

TEST_AES_KEY_HEX = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"


def _disk_used_bytes(cluster: LocalCluster) -> int:
    """Mede o total de bytes efetivamente gravados nos discos simulados dos Storage Nodes."""
    total = 0
    for i in range(1, cluster.n_nodes + 1):
        for d in ("disk1", "disk2"):
            p = cluster.disk_path(i, d)
            if p.is_dir():
                for f in p.iterdir():
                    if f.is_file():
                        total += f.stat().st_size
    return total


def _transfer_once(
    http: httpx.Client,
    cluster: LocalCluster,
    raw_bytes: bytes,
    remote_path: str,
    replication_n: int,
    hash_mode: str = "full",
    encrypt: bool = False,
) -> Dict[str, float]:
    """Executa 1 PUT e 1 GET completos medindo tempo, vazão, CPU e sobrecarga em disco."""
    chunk_size = int(cluster.cfg.get("chunk_size_bytes", 4 * 1024 * 1024))
    disk_before = _disk_used_bytes(cluster)

    # ---------------- ESCRITA (PUT) ----------------
    cpu_w0 = time.process_time()
    t_w0 = time.perf_counter()

    file_hash = compute_sha256(raw_bytes) if hash_mode == "full" else ("0" * 64)
    chunks_payload = []
    chunks_spec = []

    for idx, off in enumerate(range(0, len(raw_bytes), chunk_size)):
        part = raw_bytes[off : off + chunk_size]
        if encrypt:
            part = encrypt_aes_gcm(part, TEST_AES_KEY_HEX)
        cid = str(uuid.uuid4())
        c_hash = compute_sha256(part) if hash_mode in ("chunk_only", "full") else ("0" * 64)
        chunks_payload.append((cid, c_hash, part))
        chunks_spec.append({"index": idx, "chunk_id": cid, "size": len(part), "hash": c_hash})

    alloc_resp = http.post(
        f"{cluster.url}/files/allocate",
        json={
            "path": remote_path,
            "size": len(raw_bytes),
            "file_hash": file_hash,
            "encrypted": encrypt,
            "replication_factor": replication_n,
            "chunks": chunks_spec,
        },
    )
    alloc_resp.raise_for_status()
    alloc = alloc_resp.json()
    file_id = alloc["file_id"]

    for cid, c_hash, part in chunks_payload:
        http.post(f"{cluster.url}/files/uploads/{file_id}/renew").raise_for_status()
        for target in alloc["allocations"].get(cid, []):
            resp = http.put(
                f"{target['url']}/chunks/{cid}",
                content=part,
                headers={"X-Disk-Id": target["disk_id"], "X-Expected-Hash": c_hash},
            )
            resp.raise_for_status()

    done_resp = http.post(f"{cluster.url}/files/uploads/{file_id}/complete")
    done_resp.raise_for_status()

    write_sec = time.perf_counter() - t_w0
    write_cpu_sec = time.process_time() - cpu_w0

    disk_after = _disk_used_bytes(cluster)
    stored_bytes = max(0, disk_after - disk_before)
    storage_ratio = stored_bytes / len(raw_bytes)

    # ---------------- LEITURA (GET) ----------------
    cpu_r0 = time.process_time()
    t_r0 = time.perf_counter()

    meta_resp = http.get(f"{cluster.url}/files/metadata", params={"path": remote_path})
    meta_resp.raise_for_status()
    meta = meta_resp.json()

    assembled = bytearray()
    for ch in sorted(meta["chunks"], key=lambda c: c["index"]):
        rep = ch["replicas"][0]
        r = http.get(f"{rep['url']}/chunks/{ch['chunk_id']}", params={"disk_id": rep["disk_id"]})
        r.raise_for_status()
        data = r.content
        if hash_mode in ("chunk_only", "full"):
            if compute_sha256(data) != ch["hash"]:
                raise RuntimeError(f"Hash divergente no chunk {ch['chunk_id']}")
        if encrypt:
            data = decrypt_aes_gcm(data, TEST_AES_KEY_HEX)
        assembled.extend(data)

    final_bytes = bytes(assembled)
    if hash_mode == "full":
        if compute_sha256(final_bytes) != meta["file_hash"]:
            raise RuntimeError("Hash final do arquivo divergente")

    read_sec = time.perf_counter() - t_r0
    read_cpu_sec = time.process_time() - cpu_r0

    http.delete(f"{cluster.url}/files", params={"path": remote_path}).raise_for_status()

    size_mb = len(raw_bytes) / 1e6
    return {
        "write_time_sec": round(write_sec, 4),
        "write_throughput_MBps": round(size_mb / write_sec, 3),
        "read_time_sec": round(read_sec, 4),
        "read_throughput_MBps": round(size_mb / read_sec, 3),
        "storage_consumed_bytes": stored_bytes,
        "storage_overhead_ratio": round(storage_ratio, 4),
        "write_cpu_pct": round((write_cpu_sec / write_sec) * 100.0, 2) if write_sec > 0 else 0.0,
        "read_cpu_pct": round((read_cpu_sec / read_sec) * 100.0, 2) if read_sec > 0 else 0.0,
    }


def run_e5(file_size_mb: int, valid_reps: int) -> Dict:
    """E5 — Custo da replicação: N = 1, 2, 3, 4 (com descarte de warm-up e IC 95%)."""
    raw_bytes = os.urandom(file_size_mb * 1024 * 1024)
    all_runs = []
    summary_by_n = {}

    with LocalCluster(LOGS_DIR / "E5", n_nodes=5, cfg_overrides={"write_quorum": 4}) as cluster:
        cluster.start()
        with httpx.Client(timeout=60.0) as http:
            for n in [1, 2, 3, 4]:
                cluster.cfg["write_quorum"] = n
                cluster.cfg_path.write_text(yaml.safe_dump(cluster.cfg, allow_unicode=True), encoding="utf-8")
                valid_samples = []
                for rep_idx in range(valid_reps + 1):
                    metrics = _transfer_once(
                        http=http,
                        cluster=cluster,
                        raw_bytes=raw_bytes,
                        remote_path=f"/bench/e5_n{n}_r{rep_idx}.bin",
                        replication_n=n,
                        hash_mode="full",
                        encrypt=False,
                    )
                    row = {"experiment": "E5", "N": n, "run": rep_idx, "warmup": rep_idx == 0, **metrics}
                    all_runs.append(row)
                    if rep_idx > 0:
                        valid_samples.append(metrics)
                    print(
                        f"  [E5 | N={n} | run {rep_idx}{'(warmup)' if rep_idx == 0 else ''}] "
                        f"write={metrics['write_throughput_MBps']:.2f} MB/s ({metrics['write_time_sec']:.3f}s) | "
                        f"read={metrics['read_throughput_MBps']:.2f} MB/s | "
                        f"overhead={metrics['storage_overhead_ratio']:.2f}x"
                    )

                summary_by_n[f"N={n}"] = {
                    "N": n,
                    "write_time_sec": mean_ci95([s["write_time_sec"] for s in valid_samples]),
                    "write_throughput_MBps": mean_ci95([s["write_throughput_MBps"] for s in valid_samples]),
                    "read_time_sec": mean_ci95([s["read_time_sec"] for s in valid_samples]),
                    "read_throughput_MBps": mean_ci95([s["read_throughput_MBps"] for s in valid_samples]),
                    "storage_overhead_ratio": mean_ci95([s["storage_overhead_ratio"] for s in valid_samples]),
                }

    write_csv(RESULTS_DIR / "e5_runs.csv", all_runs)
    return {
        "file_size_mb": file_size_mb,
        "valid_repetitions": valid_reps,
        "warmup_discarded": True,
        "by_replication_factor": summary_by_n,
    }


def main():
    parser = argparse.ArgumentParser(description="Executa experimentos E5 e E6 (Pessoa 4)")
    parser.add_argument("--size-mb", type=int, default=20, help="Tamanho do arquivo de teste em MB")
    parser.add_argument("--reps", type=int, default=5, help="Repetições válidas após warm-up")
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    e5_summary = run_e5(file_size_mb=args.size_mb, valid_reps=args.reps)
    write_json(RESULTS_DIR / "e5_e6_results.json", {"environment": environment_info(), "E5": e5_summary})


if __name__ == "__main__":
    main()