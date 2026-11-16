"""
PESSOA 3: Gerenciador de Discos Locais (pastas simulando discos).
Calcula espaço usado, grava/lê blocos e mantém arquivo `.sha256` lateral para scrubbing (RF4).
"""
import os
from pathlib import Path
from typing import Dict, List, Tuple
from common.schemas import DiskStatus


def parse_configured_disks() -> Dict[str, Path]:
    """Lê a env DISKS (ex: 'disk1:/data/disk1,disk2:/data/disk2')."""
    raw = os.getenv("DISKS", "disk1:./data_disk1,disk2:./data_disk2")
    disks: Dict[str, Path] = {}
    for item in raw.split(","):
        if ":" in item:
            disk_id, folder = item.split(":", 1)
            p = Path(folder.strip())
            p.mkdir(parents=True, exist_ok=True)
            disks[disk_id.strip()] = p
    return disks


def get_disks_status() -> List[DiskStatus]:
    """Retorna ocupação de cada disco simulado."""
    disks = parse_configured_disks()
    simulated_cap = int(os.getenv("SIMULATED_DISK_CAPACITY_BYTES", str(1024 * 1024 * 1024)))
    statuses: List[DiskStatus] = []
    for disk_id, path in disks.items():
        used = sum(f.stat().st_size for f in path.glob("*.chunk") if f.is_file())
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
    disks = parse_configured_disks()
    found: List[str] = []
    for path in disks.values():
        for f in path.glob("*.chunk"):
            found.append(f.stem)
    return list(set(found))


def write_chunk_to_disk(disk_id: str, chunk_id: str, data: bytes, expected_hash: str) -> None:
    """Grava os bytes do bloco e seu hash esperado em arquivo lateral para o scrubbing."""
    disks = parse_configured_disks()
    if disk_id not in disks:
        raise ValueError(f"Disco '{disk_id}' não existe neste nó.")
    base = disks[disk_id]
    (base / f"{chunk_id}.chunk").write_bytes(data)
    (base / f"{chunk_id}.sha256").write_text(expected_hash, encoding="utf-8")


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
    expected_hash = hash_file.read_text(encoding="utf-8").strip() if hash_file.exists() else ""
    return chunk_file.read_bytes(), expected_hash


def delete_chunk_from_disk(disk_id: str, chunk_id: str) -> None:
    disks = parse_configured_disks()
    if disk_id in disks:
        base = disks[disk_id]
        (base / f"{chunk_id}.chunk").unlink(missing_ok=True)
        (base / f"{chunk_id}.sha256").unlink(missing_ok=True)
