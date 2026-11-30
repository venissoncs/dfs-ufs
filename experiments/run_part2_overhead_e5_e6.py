"""
PARTE 2 — Yasmim de Andrade Lima Sales (Pessoa 4: Sobrecarga E5 e E6 + Gráficos Estatísticos)
Executa:
- Experimento E5: Custo da replicação para N = 1, 2, 3 e 4 (tempo de escrita, vazão de escrita/leitura,
  e sobrecarga de armazenamento = espaço consumido / dado original).
- Experimento E6: Custo do hash (SHA-256) e da criptografia (AES-256-GCM) na escrita e leitura
  (perda percentual de vazão e uso de CPU).
- Repetições com descarte de warm-up, média e Intervalo de Confiança de 95% (t-Student),
  salvando dados brutos, sumários e gráficos em experiments/part2_results/p4_overhead/.
"""
import argparse
import csv
import os
import sys
import time
import uuid
from pathlib import Path
from typing import Dict, Optional

import httpx
import matplotlib.pyplot as plt
import numpy as np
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

# Chave AES-256 de 32 bytes (64 hex chars) para o experimento E6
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
    """
    Executa 1 operação completa de escrita (PUT) e 1 de leitura (GET), medindo:
    - tempo e vazão (MB/s) de escrita e leitura
    - uso de CPU do cliente (process_time / wall_time)
    - sobrecarga real de armazenamento nos discos (razão bytes_em_disco / bytes_originais)
    """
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
        # O Storage Node valida X-Expected-Hash em trânsito no PUT;
        # a variação entre os modos de E6 mede o custo das verificações de integridade no cliente (file_hash + GET).
        c_hash = compute_sha256(part)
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
    """
    E5 — Custo da replicação: N = 1, 2, 3, 4.
    Descarta a 1ª execução (warm-up) e coleta `valid_reps` medições válidas por nível N.
    """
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


def run_e6(file_size_mb: int, valid_reps: int) -> Dict:
    """
    E6 — Custo do hash e da criptografia (N=3 fixo):
    1. Sem verificação de hash no cliente e sem criptografia
    2. Hash apenas por chunk (SHA-256 por bloco), sem criptografia
    3. Hash completo (SHA-256 por bloco + arquivo completo), sem criptografia
    4. Hash completo (SHA-256) + Criptografia AES-256-GCM no cliente
    """
    raw_bytes = os.urandom(file_size_mb * 1024 * 1024)
    all_runs = []
    summary_by_mode = {}

    modes = [
        ("sem_hash_sem_cripto", "Sem Hash Cliente / Sem Cripto", "none", False),
        ("hash_chunk_sem_cripto", "Hash por Chunk (SHA-256)", "chunk_only", False),
        ("hash_completo_sem_cripto", "Hash Completo (SHA-256)", "full", False),
        ("hash_completo_aes256gcm", "SHA-256 + AES-256-GCM", "full", True),
    ]

    with LocalCluster(LOGS_DIR / "E6", n_nodes=5, cfg_overrides={"replication_factor": 3, "write_quorum": 3}) as cluster:
        cluster.start()
        with httpx.Client(timeout=60.0) as http:
            for key, label, hash_mode, enc in modes:
                valid_samples = []
                for rep_idx in range(valid_reps + 1):
                    metrics = _transfer_once(
                        http=http,
                        cluster=cluster,
                        raw_bytes=raw_bytes,
                        remote_path=f"/bench/e6_{key}_r{rep_idx}.bin",
                        replication_n=3,
                        hash_mode=hash_mode,
                        encrypt=enc,
                    )
                    row = {"experiment": "E6", "mode": key, "label": label, "run": rep_idx, "warmup": rep_idx == 0, **metrics}
                    all_runs.append(row)
                    if rep_idx > 0:
                        valid_samples.append(metrics)
                    print(
                        f"  [E6 | {label} | run {rep_idx}{'(warmup)' if rep_idx == 0 else ''}] "
                        f"write={metrics['write_throughput_MBps']:.2f} MB/s | "
                        f"read={metrics['read_throughput_MBps']:.2f} MB/s | "
                        f"CPU_w={metrics['write_cpu_pct']:.1f}% CPU_r={metrics['read_cpu_pct']:.1f}%"
                    )

                summary_by_mode[key] = {
                    "label": label,
                    "hash_mode": hash_mode,
                    "encrypted": enc,
                    "write_throughput_MBps": mean_ci95([s["write_throughput_MBps"] for s in valid_samples]),
                    "read_throughput_MBps": mean_ci95([s["read_throughput_MBps"] for s in valid_samples]),
                    "write_cpu_pct": mean_ci95([s["write_cpu_pct"] for s in valid_samples]),
                    "read_cpu_pct": mean_ci95([s["read_cpu_pct"] for s in valid_samples]),
                    "storage_overhead_ratio": mean_ci95([s["storage_overhead_ratio"] for s in valid_samples]),
                }

    no_sec_w = summary_by_mode["sem_hash_sem_cripto"]["write_throughput_MBps"]["mean"]
    hash_w = summary_by_mode["hash_completo_sem_cripto"]["write_throughput_MBps"]["mean"]
    aes_w = summary_by_mode["hash_completo_aes256gcm"]["write_throughput_MBps"]["mean"]

    no_sec_r = summary_by_mode["sem_hash_sem_cripto"]["read_throughput_MBps"]["mean"]
    hash_r = summary_by_mode["hash_completo_sem_cripto"]["read_throughput_MBps"]["mean"]
    aes_r = summary_by_mode["hash_completo_aes256gcm"]["read_throughput_MBps"]["mean"]

    def pct_loss(base: float, target: float) -> float:
        return round(((base - target) / base) * 100.0, 2) if base else 0.0

    write_csv(RESULTS_DIR / "e6_runs.csv", all_runs)
    return {
        "file_size_mb": file_size_mb,
        "replication_factor": 3,
        "valid_repetitions": valid_reps,
        "warmup_discarded": True,
        "by_mode": summary_by_mode,
        "throughput_loss_pct": {
            "hash_vs_none_write_pct": pct_loss(no_sec_w, hash_w),
            "hash_vs_none_read_pct": pct_loss(no_sec_r, hash_r),
            "aes_vs_hash_only_write_pct": pct_loss(hash_w, aes_w),
            "aes_vs_hash_only_read_pct": pct_loss(hash_r, aes_r),
            "total_aes_hash_vs_none_write_pct": pct_loss(no_sec_w, aes_w),
            "total_aes_hash_vs_none_read_pct": pct_loss(no_sec_r, aes_r),
        },
    }


def plot_charts(e5: Dict, e6: Dict) -> None:
    CHARTS_DIR.mkdir(parents=True, exist_ok=True)

    # --- Gráfico E5: Vazão Escrita/Leitura + Sobrecarga de Armazenamento ---
    e5_items = list(e5["by_replication_factor"].values())
    labels_e5 = [f"N={it['N']}" for it in e5_items]
    w_means = [it["write_throughput_MBps"]["mean"] for it in e5_items]
    w_cis = [it["write_throughput_MBps"]["ci95"] for it in e5_items]
    r_means = [it["read_throughput_MBps"]["mean"] for it in e5_items]
    r_cis = [it["read_throughput_MBps"]["ci95"] for it in e5_items]
    ov_means = [it["storage_overhead_ratio"]["mean"] for it in e5_items]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.8))
    x = np.arange(len(labels_e5))
    width = 0.35

    ax1.bar(x - width / 2, w_means, width, yerr=w_cis, capsize=5, label="Escrita (PUT)", color="#1f77b4")
    ax1.bar(x + width / 2, r_means, width, yerr=r_cis, capsize=5, label="Leitura (GET)", color="#2ca02c")
    ax1.set_title(f"E5: Vazão vs. Replicação N ({e5['file_size_mb']} MB, IC 95%)")
    ax1.set_ylabel("Vazão (MB/s)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels_e5)
    ax1.grid(axis="y", linestyle="--", alpha=0.5)
    ax1.legend()

    bars = ax2.bar(labels_e5, ov_means, width=0.5, color="#ff7f0e")
    ax2.set_title("E5: Sobrecarga de Armazenamento (Espaço / Dado Original)")
    ax2.set_ylabel("Fator de Consumo (x)")
    ax2.set_ylim(0, max(ov_means) * 1.25)
    ax2.grid(axis="y", linestyle="--", alpha=0.5)
    for b, val in zip(bars, ov_means):
        ax2.text(b.get_x() + b.get_width() / 2, val + 0.08, f"{val:.2f}x", ha="center", va="bottom", fontweight="bold")

    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "e5_replication_overhead.png", dpi=160)
    plt.close()

    # --- Gráfico E6: Impacto de Hash e AES-256-GCM na Vazão e CPU ---
    e6_items = list(e6["by_mode"].values())
    labels_e6 = [it["label"] for it in e6_items]
    w6_means = [it["write_throughput_MBps"]["mean"] for it in e6_items]
    w6_cis = [it["write_throughput_MBps"]["ci95"] for it in e6_items]
    r6_means = [it["read_throughput_MBps"]["mean"] for it in e6_items]
    r6_cis = [it["read_throughput_MBps"]["ci95"] for it in e6_items]
    cpu_w = [it["write_cpu_pct"]["mean"] for it in e6_items]
    cpu_r = [it["read_cpu_pct"]["mean"] for it in e6_items]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13, 5.0))
    x6 = np.arange(len(labels_e6))

    ax1.bar(x6 - width / 2, w6_means, width, yerr=w6_cis, capsize=5, label="Escrita (PUT)", color="#d95f02")
    ax1.bar(x6 + width / 2, r6_means, width, yerr=r6_cis, capsize=5, label="Leitura (GET)", color="#7570b3")
    ax1.set_title(f"E6: Vazão por Configuração de Segurança (N=3, {e6['file_size_mb']} MB, IC 95%)")
    ax1.set_ylabel("Vazão (MB/s)")
    ax1.set_xticks(x6)
    ax1.set_xticklabels(labels_e6, rotation=15, ha="right")
    ax1.grid(axis="y", linestyle="--", alpha=0.5)
    ax1.legend()

    ax2.bar(x6 - width / 2, cpu_w, width, label="CPU Cliente — Escrita (%)", color="#e7298a")
    ax2.bar(x6 + width / 2, cpu_r, width, label="CPU Cliente — Leitura (%)", color="#66a61e")
    ax2.set_title("E6: Uso Médio de CPU do Cliente (%)")
    ax2.set_ylabel("Uso de CPU (%)")
    ax2.set_xticks(x6)
    ax2.set_xticklabels(labels_e6, rotation=15, ha="right")
    ax2.grid(axis="y", linestyle="--", alpha=0.5)
    ax2.legend()

    plt.tight_layout()
    plt.savefig(CHARTS_DIR / "e6_crypto_hash_overhead.png", dpi=160)
    plt.close()


def _load_e5_from_csv(file_size_mb: int, valid_reps: int) -> Optional[Dict]:
    csv_path = RESULTS_DIR / "e5_runs.csv"
    if not csv_path.exists():
        return None
    rows = list(csv.DictReader(csv_path.open(encoding="utf-8")))
    if not rows:
        return None
    summary_by_n = {}
    for n in [1, 2, 3, 4]:
        valid = [r for r in rows if int(r["N"]) == n and r["warmup"] == "False"]
        if len(valid) < valid_reps:
            return None
        summary_by_n[f"N={n}"] = {
            "N": n,
            "write_time_sec": mean_ci95([float(s["write_time_sec"]) for s in valid]),
            "write_throughput_MBps": mean_ci95([float(s["write_throughput_MBps"]) for s in valid]),
            "read_time_sec": mean_ci95([float(s["read_time_sec"]) for s in valid]),
            "read_throughput_MBps": mean_ci95([float(s["read_throughput_MBps"]) for s in valid]),
            "storage_overhead_ratio": mean_ci95([float(s["storage_overhead_ratio"]) for s in valid]),
        }
    return {
        "file_size_mb": file_size_mb,
        "valid_repetitions": valid_reps,
        "warmup_discarded": True,
        "by_replication_factor": summary_by_n,
    }


def main():
    parser = argparse.ArgumentParser(description="Executa experimentos E5 e E6 (Pessoa 4)")
    parser.add_argument("--size-mb", type=int, default=20, help="Tamanho do arquivo de teste em MB (padrão: 20)")
    parser.add_argument("--reps", type=int, default=5, help="Número de repetições válidas após warm-up (padrão: 5)")
    parser.add_argument("--reuse-e5", action="store_true", help="Reaproveita e5_runs.csv já coletado")
    args = parser.parse_args()

    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    print(f"=== Iniciando Experimentos E5 e E6 ({args.size_mb} MB, {args.reps} repetições válidas + 1 warm-up) ===")

    e5_summary = _load_e5_from_csv(args.size_mb, args.reps) if args.reuse_e5 else None
    if e5_summary is None:
        e5_summary = run_e5(file_size_mb=args.size_mb, valid_reps=args.reps)
    else:
        print("  [E5] Reaproveitando medições válidas salvas em e5_runs.csv!")

    e6_summary = run_e6(file_size_mb=args.size_mb, valid_reps=args.reps)

    full_report = {
        "environment": environment_info(),
        "E5": e5_summary,
        "E6": e6_summary,
    }
    write_json(RESULTS_DIR / "e5_e6_results.json", full_report)
    plot_charts(e5_summary, e6_summary)

    print("\n=== Resumo Final E5 ===")
    for k, v in e5_summary["by_replication_factor"].items():
        print(
            f"  {k}: write={fmt_ci(v['write_throughput_MBps'], ' MB/s')} | "
            f"read={fmt_ci(v['read_throughput_MBps'], ' MB/s')} | "
            f"overhead={fmt_ci(v['storage_overhead_ratio'], 'x')}"
        )

    print("\n=== Resumo Final E6 ===")
    for k, v in e6_summary["by_mode"].items():
        print(
            f"  {v['label']}: write={fmt_ci(v['write_throughput_MBps'], ' MB/s')} | "
            f"read={fmt_ci(v['read_throughput_MBps'], ' MB/s')} | "
            f"CPU_w={fmt_ci(v['write_cpu_pct'], '%')} | "
            f"CPU_r={fmt_ci(v['read_cpu_pct'], '%')}"
        )
    print("  Perdas percentuais:", e6_summary["throughput_loss_pct"])
    print(f"\nArquivos salvos em: {RESULTS_DIR}")


if __name__ == "__main__":
    main()