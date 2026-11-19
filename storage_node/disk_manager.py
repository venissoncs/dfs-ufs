"""
PESSOA 3: Gerenciador de Discos Locais (pastas simulando discos).
Calcula espaço usado, grava/lê blocos e mantém arquivo `.sha256` lateral para scrubbing (RF4).
"""
import os
import tempfile
from pathlib import Path
from typing import Dict, List, Tuple
from common.schemas import DiskStatus
from common.crypto_hash import compute_sha256
from common.logger import log_event


def parse_configured_disks(create: bool = False) -> Dict[str, Path]:
    """Lê a env DISKS (ex: 'disk1:/data/disk1,disk2:/data/disk2')."""
    raw = os.getenv("DISKS", "disk1:./data_disk1,disk2:./data_disk2")
    disks: Dict[str, Path] = {}
    for item in raw.split(","):
        if ":" in item:
            disk_id, folder = item.split(":", 1)
            p = Path(folder.strip())
            if create:
                p.mkdir(parents=True, exist_ok=True)
            disks[disk_id.strip()] = p
    return disks


def get_disks_status() -> List[DiskStatus]:
    """Retorna ocupação de cada disco simulado."""
    disks = parse_configured_disks()
    simulated_cap = int(os.getenv("SIMULATED_DISK_CAPACITY_BYTES", str(1024 * 1024 * 1024)))
    statuses: List[DiskStatus] = []
    for disk_id, path in disks.items():
        try:
            if not path.is_dir():
                continue
            used = sum(f.stat().st_size for f in path.glob("*.chunk") if f.is_file())
            # Confirma acesso ao disco; uma pasta configurada não significa disco saudável.
            with tempfile.TemporaryFile(dir=path) as probe:
                probe.write(b"dfs")
                probe.flush()
                os.fsync(probe.fileno())
        except OSError as exc:
            log_event("storage", "DISK_UNAVAILABLE", target_id=disk_id, level="ERROR", error=str(exc))
            continue
        statuses.append(
            DiskStatus(
                disk_id=disk_id,
                path=str(path),
                total_bytes=simulated_cap,
                used_bytes=used,
            )
        )
    return statuses


def list_all_existing_chunks() -> List[str]:
    """Lista todos os chunk_ids armazenados nos discos locais (usado no registro/reconciliação RF6)."""
    return sorted({r["chunk_id"] for r in list_verified_replicas()})


def list_verified_replicas() -> List[dict]:
    """Inventário por disco com hash recalculado; controlador compara com seu hash."""
    disks = parse_configured_disks()
    found = []
    for disk_id, path in disks.items():
        for f in path.glob("*.chunk"):
            try:
                expected = f.with_suffix(".sha256").read_text(encoding="utf-8", errors="replace").strip()
                if expected and compute_sha256(f.read_bytes()) == expected:
                    found.append({"chunk_id": f.stem, "disk_id": disk_id, "hash": expected})
                else:
                    log_event("storage", "RECONCILIATION_CORRUPTION", target_id=f.stem, level="ERROR")
            except OSError:
                continue
    return found


def write_chunk_to_disk(disk_id: str, chunk_id: str, data: bytes, expected_hash: str) -> None:
    """Grava os bytes do bloco e seu hash esperado em arquivo lateral para o scrubbing."""
    disks = parse_configured_disks()
    if disk_id not in disks:
        raise ValueError(f"Disco '{disk_id}' não existe neste nó.")
    base = disks[disk_id]
    if not base.is_dir():
        raise OSError(f"Disco indisponível: {disk_id}")
    if compute_sha256(data) != expected_hash:
        raise ValueError("Hash do bloco inválido.")
    temporary = []
    try:
        for suffix, content in ((".chunk", data), (".sha256", expected_hash.encode("ascii"))):
            with tempfile.NamedTemporaryFile(dir=base, suffix=".pending", delete=False) as out:
                tmp_path = Path(out.name)
                temporary.append(tmp_path)
                out.write(content)
                out.flush()
                os.fsync(out.fileno())
            if suffix == ".chunk" and compute_sha256(tmp_path.read_bytes()) != expected_hash:
                raise OSError("Hash após persistência não confere.")
        os.replace(temporary[1], base / f"{chunk_id}.sha256")
        os.replace(temporary[0], base / f"{chunk_id}.chunk")
    finally:
        for tmp_path in temporary:
            tmp_path.unlink(missing_ok=True)


def read_chunk_from_disk(disk_id: str, chunk_id: str) -> Tuple[bytes, str]:
    """Lê os bytes do bloco e o hash esperado salvo no disco."""
    disks = parse_configured_disks()
    if disk_id not in disks:
        raise FileNotFoundError(f"Disco '{disk_id}' não encontrado.")
    base = disks[disk_id]
    chunk_file = base / f"{chunk_id}.chunk"
    hash_file = base / f"{chunk_id}.sha256"
    if not chunk_file.exists():
        raise FileNotFoundError(f"Bloco '{chunk_id}' não encontrado no disco '{disk_id}'.")
    expected_hash = hash_file.read_text(encoding="utf-8", errors="replace").strip()
    if not expected_hash:
        raise OSError("Hash persistido ausente.")
    return chunk_file.read_bytes(), expected_hash


def delete_chunk_from_disk(disk_id: str, chunk_id: str) -> None:
    disks = parse_configured_disks()
    if disk_id in disks:
        base = disks[disk_id]
        (base / f"{chunk_id}.chunk").unlink(missing_ok=True)
        (base / f"{chunk_id}.sha256").unlink(missing_ok=True)
