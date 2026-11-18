"""
PESSOA 1: Rotas de Metadados, Árvore de Diretórios, Alocação de Blocos e Concorrência.
Implementa:
- RF1: Operações sobre arquivos e diretórios (put/allocate, get/metadata, rm, mv, ls, mkdir, rmdir, stat).
- RF3: Replicação com regra de não repetição (nunca 2 réplicas no mesmo disco nem na mesma máquina quando houver máquinas suficientes) e política de escrita sub-replicada.
- RF7: Gerenciamento de espaço (respeita limite de ocupação do disco, ex.: 90%, e política most_free_space / random).
- RF8: Concorrência por Lease/Lock exclusivo de escrita com expiração automática e garantia de isolamento de leitura (leituras nunca devolvem arquivo parcialmente escrito).
- RF10: Persistência transacional completa no SQLite (WAL) + recuperação de arquivos interrompidos no boot.
"""
import posixpath
import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple

import httpx
from fastapi import APIRouter, HTTPException, Query

from common.config import load_config
from common.logger import log_event
from common.schemas import (
    AllocateFileRequest,
    AllocateFileResponse,
    ConfirmChunkRequest,
    DirectoryRequest,
    FileState,
    NodeState,
    RenameRequest,
    ReplicaTarget,
)
from controller.database import get_connection
from controller.failure_manager import (
    COUNTED_NODE_STATES,
    count_live_replicas,
    request_repair_scan,
)

router = APIRouter(tags=["Metadata & Files (Pessoa 1)"])

LOCK_TTL_SECONDS = 120


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _now_iso() -> str:
    return _now().isoformat()


def _normalize_path(path: str) -> str:
    """Padroniza caminhos no formato POSIX iniciando com '/' e sem barra final (exceto '/')."""
    if not path:
        return "/"
    cleaned = posixpath.normpath("/" + path.strip().replace("\\", "/"))
    if cleaned.startswith("//"):
        cleaned = "/" + cleaned.lstrip("/")
    return cleaned


def _parent_dir(path: str) -> str:
    norm = _normalize_path(path)
    if norm == "/":
        return "/"
    parent = posixpath.dirname(norm)
    return parent if parent else "/"


def _ensure_parent_dirs(conn, file_path: str, now_iso: str) -> None:
    """Garante que todos os diretórios ancestrais existam na tabela `directories`."""
    parent = _parent_dir(file_path)
    parts = [p for p in parent.split("/") if p]
    curr = ""
    conn.execute(
        "INSERT OR IGNORE INTO directories (path, created_at) VALUES ('/', ?)",
        (now_iso,),
    )
    for part in parts:
        curr = f"{curr}/{part}"
        conn.execute(
            "INSERT OR IGNORE INTO directories (path, created_at) VALUES (?, ?)",
            (curr, now_iso),
        )


def _acquire_write_lock(conn, path: str, owner_id: str) -> None:
    """
    RF8 - Controle de Concorrência via Lease/Lock de escrita no SQLite.
    Se já houver um lock ativo (não expirado) para o mesmo caminho, rejeita com 409 Conflict.
    """
    now = _now()
    now_str = now.isoformat()
    expires_str = (now + timedelta(seconds=LOCK_TTL_SECONDS)).isoformat()

    # Limpa locks vencidos
    conn.execute("DELETE FROM file_locks WHERE expires_at <= ?", (now_str,))

    existing = conn.execute(
        "SELECT owner_id, expires_at FROM file_locks WHERE path = ?", (path,)
    ).fetchone()
    if existing and existing["owner_id"] != owner_id:
        log_event(
            "controller",
            "WRITE_LOCK_CONFLICT",
            target_id=path,
            level="WARNING",
            current_owner=existing["owner_id"],
            expires_at=existing["expires_at"],
        )
        raise HTTPException(
            status_code=409,
            detail=f"Conflito de concorrência (RF8): o arquivo '{path}' está bloqueado para escrita por outra operação.",
        )

    conn.execute(
        """
        INSERT INTO file_locks (path, owner_id, expires_at)
        VALUES (?, ?, ?)
        ON CONFLICT(path) DO UPDATE SET
            owner_id = excluded.owner_id,
            expires_at = excluded.expires_at
        """,
        (path, owner_id, expires_str),
    )


def _release_write_lock(conn, path: str, owner_id: Optional[str] = None) -> None:
    if owner_id:
        conn.execute(
            "DELETE FROM file_locks WHERE path = ? AND owner_id = ?", (path, owner_id)
        )
    else:
        conn.execute("DELETE FROM file_locks WHERE path = ?", (path,))


def _select_replicas_for_chunk(
    conn,
    chunk_size: int,
    desired_n: int,
    reserved_bytes: Dict[Tuple[str, str], int],
    disk_limit_pct: float,
    policy: str,
) -> List[ReplicaTarget]:
    """
    RF3 & RF7 - Seleciona até `desired_n` destinos para um bloco:
    1. Considera apenas nós em estado VIVO e discos cujo uso projetado fique abaixo de `disk_limit_pct`.
    2. Regra estrita de disco: NUNCA coloca duas réplicas do mesmo bloco no mesmo disco.
    3. Regra de máquina (`host_id`): prioriza máquinas distintas; só repete máquina se houver
       menos máquinas físicas disponíveis do que o número de réplicas e ainda houver discos distintos.
    """
    rows = conn.execute(
        """
        SELECT n.node_id, n.host_id, n.url, d.disk_id, d.total_bytes, d.used_bytes
        FROM storage_nodes n
        JOIN node_disks d ON d.node_id = n.node_id
        WHERE n.state = ?
        """,
        (NodeState.ALIVE.value,),
    ).fetchall()

    candidates = []
    for r in rows:
        total = int(r["total_bytes"])
        if total <= 0:
            continue
        key = (r["node_id"], r["disk_id"])
        projected_used = int(r["used_bytes"]) + reserved_bytes.get(key, 0) + chunk_size
        usage_pct = (projected_used * 100.0) / total
        if usage_pct >= disk_limit_pct:
            continue
        free_after = total - projected_used
        candidates.append(
            {
                "node_id": r["node_id"],
                "host_id": r["host_id"],
                "url": r["url"],
                "disk_id": r["disk_id"],
                "free_after": free_after,
            }
        )

    selected: List[ReplicaTarget] = []
    used_disks = set()
    used_hosts = set()

    for _ in range(desired_n):
        valid = [
            c for c in candidates if (c["node_id"], c["disk_id"]) not in used_disks
        ]
        if not valid:
            break

        # Ordena priorizando:
        # 1º: host_id ainda não utilizado neste chunk (0 = máquina inédita, 1 = máquina já usada)
        # 2º: política de posicionamento (maior espaço livre ou aleatório)
        def sort_key(c):
            same_host_penalty = 1 if c["host_id"] in used_hosts else 0
            tie = -c["free_after"] if policy == "most_free_space" else random.random()
            return (same_host_penalty, tie)

        valid.sort(key=sort_key)
        chosen = valid[0]
        used_disks.add((chosen["node_id"], chosen["disk_id"]))
        used_hosts.add(chosen["host_id"])
        reserved_bytes[(chosen["node_id"], chosen["disk_id"])] = (
            reserved_bytes.get((chosen["node_id"], chosen["disk_id"]), 0) + chunk_size
        )
        selected.append(
            ReplicaTarget(
                node_id=chosen["node_id"],
                host_id=chosen["host_id"],
                url=chosen["url"],
                disk_id=chosen["disk_id"],
            )
        )

    return selected


def _collect_old_chunks_to_delete(conn, file_id: str) -> List[Tuple[str, str, str]]:
    """Retorna lista de (node_url, chunk_id, disk_id) das réplicas de um arquivo que será removido/sobrescrito."""
    rows = conn.execute(
        """
        SELECT n.url, r.chunk_id, r.disk_id
        FROM chunks c
        JOIN chunk_replicas r ON r.chunk_id = c.chunk_id
        JOIN storage_nodes n ON n.node_id = r.node_id
        WHERE c.file_id = ? AND n.state IN ('VIVO', 'SUSPEITO', 'ESVAZIANDO')
        """,
        (file_id,),
    ).fetchall()
    return [(r["url"], r["chunk_id"], r["disk_id"]) for r in rows]


def _delete_remote_chunks_best_effort(targets: List[Tuple[str, str, str]]) -> None:
    if not targets:
        return
    with httpx.Client(timeout=5.0) as client:
        for url, chunk_id, disk_id in targets:
            try:
                client.delete(f"{url}/chunks/{chunk_id}", params={"disk_id": disk_id})
            except Exception:
                pass


@router.post("/files/allocate", response_model=AllocateFileResponse)
def allocate_file(req: AllocateFileRequest):
    """
    RF1, RF3, RF7, RF8, RF10:
    1. Adquire lock de escrita para `req.path` (RF8).
    2. Seleciona N destinos por bloco respeitando espaço máximo (90%) e não repetição de disco/máquina.
    3. Se houver menos destinos que N, aplica política `allow_under_replicated_writes`.
    4. Registra arquivo (`EM_ESCRITA`), blocos e réplicas (`PENDING`) no SQLite.
    """
    cfg = load_config()
    path = _normalize_path(req.path)
    if path == "/":
        raise HTTPException(status_code=400, detail="Caminho de arquivo inválido.")

    desired_n = int(req.replication_factor or cfg.get("replication_factor", 3))
    configured_w = int(cfg.get("write_quorum", 2))
    allow_under = bool(cfg.get("allow_under_replicated_writes", True))
    storage_cfg = cfg.get("storage", {})
    disk_limit_pct = float(storage_cfg.get("disk_usage_limit_percent", 90.0))
    policy = str(storage_cfg.get("placement_policy", "most_free_space"))

    file_id = str(uuid.uuid4())
    now_iso = _now_iso()
    old_replicas_to_clean: List[Tuple[str, str, str]] = []

    conn = get_connection()
    try:
        with conn:
            # Verifica se existe diretório com o mesmo nome
            dir_clash = conn.execute(
                "SELECT 1 FROM directories WHERE path = ?", (path,)
            ).fetchone()
            if dir_clash:
                raise HTTPException(
                    status_code=409,
                    detail=f"Já existe um diretório no caminho '{path}'.",
                )

            # Adquire lock exclusivo de escrita para este caminho (RF8)
            _acquire_write_lock(conn, path, owner_id=file_id)

            reserved_bytes: Dict[Tuple[str, str], int] = {}
            allocations: Dict[str, List[ReplicaTarget]] = {}
            min_allocated = desired_n

            for ch in req.chunks:
                targets = _select_replicas_for_chunk(
                    conn=conn,
                    chunk_size=ch.size,
                    desired_n=desired_n,
                    reserved_bytes=reserved_bytes,
                    disk_limit_pct=disk_limit_pct,
                    policy=policy,
                )
                if len(targets) == 0:
                    raise HTTPException(
                        status_code=503,
                        detail="Nenhum disco/nó disponível com espaço suficiente para gravar o arquivo.",
                    )
                if len(targets) < desired_n and not allow_under:
                    raise HTTPException(
                        status_code=503,
                        detail=(
                            f"Nós/discos insuficientes para o nível de replicação N={desired_n} "
                            f"(encontrados: {len(targets)}) e política sub-replicada está desabilitada."
                        ),
                    )
                min_allocated = min(min_allocated, len(targets))
                allocations[ch.chunk_id] = targets

            effective_w = max(1, min(configured_w, min_allocated, desired_n))

            # Se já existia arquivo nesse path (sobrescrita), remove registro anterior e coleta chunks antigos
            prev_file = conn.execute(
                "SELECT file_id FROM files WHERE path = ?", (path,)
            ).fetchone()
            if prev_file:
                old_replicas_to_clean = _collect_old_chunks_to_delete(
                    conn, prev_file["file_id"]
                )
                conn.execute(
                    "DELETE FROM files WHERE file_id = ?", (prev_file["file_id"],)
                )

            _ensure_parent_dirs(conn, path, now_iso)

            conn.execute(
                """
                INSERT INTO files (
                    file_id, path, size, file_hash, encrypted,
                    replication_factor, state, created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    file_id,
                    path,
                    req.size,
                    req.file_hash,
                    1 if req.encrypted else 0,
                    desired_n,
                    FileState.WRITING.value,
                    now_iso,
                    now_iso,
                ),
            )

            for ch in req.chunks:
                conn.execute(
                    """
                    INSERT INTO chunks (chunk_id, file_id, chunk_index, size, hash)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (ch.chunk_id, file_id, ch.index, ch.size, ch.hash),
                )
                for t in allocations[ch.chunk_id]:
                    conn.execute(
                        """
                        INSERT INTO chunk_replicas (chunk_id, node_id, disk_id, status)
                        VALUES (?, ?, ?, 'PENDING')
                        """,
                        (ch.chunk_id, t.node_id, t.disk_id),
                    )
    finally:
        conn.close()

    if old_replicas_to_clean:
        _delete_remote_chunks_best_effort(old_replicas_to_clean)

    log_event(
        "controller",
        "FILE_ALLOCATED",
        target_id=path,
        file_id=file_id,
        size=req.size,
        chunks=len(req.chunks),
        desired_n=desired_n,
        write_quorum_w=effective_w,
        under_replicated=min_allocated < desired_n,
    )

    return AllocateFileResponse(
        file_id=file_id,
        state=FileState.WRITING,
        write_quorum_w=effective_w,
        allocations=allocations,
    )


@router.post("/files/confirm-chunk")
def confirm_chunk(req: ConfirmChunkRequest):
    """
    RF3, RF4, RF8:
    1. Registra a réplica `(chunk_id, node_id, disk_id)` como `ACTIVE`.
    2. Verifica se todos os blocos do arquivo atingiram o quórum de escrita `W`.
    3. Quando todos os blocos têm >= W réplicas ativas, promove o arquivo de `EM_ESCRITA`
       para `INTEGRO` (se todos os blocos têm >= N réplicas) ou `SUB_REPLICADO` e libera o lock.
    """
    cfg = load_config()
    configured_w = int(cfg.get("write_quorum", 2))
    now_iso = _now_iso()
    trigger_repair = False

    conn = get_connection()
    try:
        with conn:
            ch = conn.execute(
                "SELECT file_id, hash FROM chunks WHERE chunk_id = ?", (req.chunk_id,)
            ).fetchone()
            if not ch:
                raise HTTPException(
                    status_code=404, detail=f"Chunk '{req.chunk_id}' não encontrado."
                )

            if req.hash and req.hash != ch["hash"]:
                raise HTTPException(
                    status_code=400,
                    detail="Hash confirmado pelo nó diverge do registrado nos metadados.",
                )

            conn.execute(
                """
                INSERT INTO chunk_replicas (chunk_id, node_id, disk_id, status, verified_at)
                VALUES (?, ?, ?, 'ACTIVE', ?)
                ON CONFLICT(chunk_id, node_id, disk_id) DO UPDATE SET
                    status = 'ACTIVE',
                    verified_at = excluded.verified_at
                """,
                (req.chunk_id, req.node_id, req.disk_id, now_iso),
            )

            file_row = conn.execute(
                "SELECT file_id, path, replication_factor, state FROM files WHERE file_id = ?",
                (ch["file_id"],),
            ).fetchone()

            if file_row:
                desired_n = int(file_row["replication_factor"])
                chunk_rows = conn.execute(
                    "SELECT chunk_id FROM chunks WHERE file_id = ?",
                    (file_row["file_id"],),
                ).fetchall()

                live_counts = []
                total_allocated_counts = []
                for c_row in chunk_rows:
                    cid = c_row["chunk_id"]
                    live_counts.append(count_live_replicas(conn, cid))
                    tot = conn.execute(
                        "SELECT COUNT(*) FROM chunk_replicas WHERE chunk_id = ?",
                        (cid,),
                    ).fetchone()[0]
                    total_allocated_counts.append(tot)

                min_allocated = min(total_allocated_counts) if total_allocated_counts else desired_n
                effective_w = max(1, min(configured_w, min_allocated, desired_n))

                if all(c >= desired_n for c in live_counts):
                    new_state = FileState.HEALTHY.value
                elif (
                    file_row["state"] != FileState.WRITING.value
                    and all(c >= effective_w for c in live_counts)
                ):
                    new_state = FileState.UNDER_REPLICATED.value
                    trigger_repair = True
                elif (
                    file_row["state"] == FileState.WRITING.value
                    and min_allocated < desired_n
                    and all(c >= effective_w for c in live_counts)
                ):
                    # Só sai de EM_ESCRITA como SUB_REPLICADO se não havia N nós disponíveis na alocação
                    new_state = FileState.UNDER_REPLICATED.value
                    trigger_repair = True
                else:
                    new_state = file_row["state"]

                if new_state != file_row["state"]:
                    conn.execute(
                        "UPDATE files SET state = ?, updated_at = ? WHERE file_id = ?",
                        (new_state, now_iso, file_row["file_id"]),
                    )
                    if file_row["state"] == FileState.WRITING.value:
                        _release_write_lock(
                            conn, file_row["path"], owner_id=file_row["file_id"]
                        )
                    log_event(
                        "controller",
                        "FILE_WRITE_COMMITTED",
                        target_id=file_row["path"],
                        file_id=file_row["file_id"],
                        state=new_state,
                        min_live_replicas=min(live_counts) if live_counts else 0,
                        desired_n=desired_n,
                    )
    finally:
        conn.close()

    log_event(
        "controller",
        "CHUNK_CONFIRMED",
        target_id=req.chunk_id,
        node_id=req.node_id,
        disk_id=req.disk_id,
    )
    if trigger_repair:
        request_repair_scan()
    return {"status": "ok"}


@router.get("/files/metadata")
def get_file_metadata(
    path: str = Query(..., description="Caminho completo do arquivo no DFS"),
    include_writing: bool = Query(False, description="Se true, exibe mesmo em escrita (para stat)"),
):
    """
    RF1 & RF8:
    Retorna tamanho, datas, hash, fator de replicação, estado atual (INTEGRO, SUB_REPLICADO,
    EM_RECUPERACAO) e a lista ordenada de blocos com as URLs e discos das réplicas ativas em nós vivos.
    Por padrão (`include_writing=False`), bloqueia leitura de arquivos ainda `EM_ESCRITA` (RF8).
    """
    norm_path = _normalize_path(path)
    conn = get_connection()
    try:
        f = conn.execute(
            "SELECT * FROM files WHERE path = ?", (norm_path,)
        ).fetchone()
        if not f:
            raise HTTPException(
                status_code=404, detail=f"Arquivo '{norm_path}' não encontrado."
            )

        if f["state"] == FileState.WRITING.value and not include_writing:
            raise HTTPException(
                status_code=409,
                detail=f"Arquivo '{norm_path}' ainda está em escrita (RF8: leitura parcial bloqueada).",
            )

        chunks_rows = conn.execute(
            "SELECT * FROM chunks WHERE file_id = ? ORDER BY chunk_index ASC",
            (f["file_id"],),
        ).fetchall()

        chunks_out = []
        for ch in chunks_rows:
            rep_rows = conn.execute(
                """
                SELECT r.node_id, r.disk_id, r.status, r.verified_at,
                       n.host_id, n.url, n.state AS node_state
                FROM chunk_replicas r
                JOIN storage_nodes n ON n.node_id = r.node_id
                WHERE r.chunk_id = ? AND r.status = 'ACTIVE' AND n.state IN (?, ?)
                ORDER BY CASE WHEN n.state = 'VIVO' THEN 0 ELSE 1 END, r.node_id
                """,
                (ch["chunk_id"], *COUNTED_NODE_STATES),
            ).fetchall()

            chunks_out.append(
                {
                    "index": ch["chunk_index"],
                    "chunk_id": ch["chunk_id"],
                    "size": ch["size"],
                    "hash": ch["hash"],
                    "live_replicas_count": len(rep_rows),
                    "replicas": [
                        {
                            "node_id": r["node_id"],
                            "host_id": r["host_id"],
                            "url": r["url"],
                            "disk_id": r["disk_id"],
                            "node_state": r["node_state"],
                            "verified_at": r["verified_at"],
                        }
                        for r in rep_rows
                    ],
                }
            )

        return {
            "file_id": f["file_id"],
            "path": f["path"],
            "size": f["size"],
            "file_hash": f["file_hash"],
            "encrypted": bool(f["encrypted"]),
            "replication_factor": f["replication_factor"],
            "state": f["state"],
            "created_at": f["created_at"],
            "updated_at": f["updated_at"],
            "chunks_count": len(chunks_out),
            "chunks": chunks_out,
        }
    finally:
        conn.close()


@router.delete("/files")
def delete_file(path: str = Query(..., description="Caminho do arquivo a remover")):
    """RF1 - Remove metadados do arquivo e instrui os Storage Nodes a apagarem os blocos."""
    norm_path = _normalize_path(path)
    conn = get_connection()
    targets: List[Tuple[str, str, str]] = []
    try:
        with conn:
            f = conn.execute(
                "SELECT file_id FROM files WHERE path = ?", (norm_path,)
            ).fetchone()
            if not f:
                raise HTTPException(
                    status_code=404, detail=f"Arquivo '{norm_path}' não encontrado."
                )
            targets = _collect_old_chunks_to_delete(conn, f["file_id"])
            conn.execute("DELETE FROM files WHERE file_id = ?", (f["file_id"],))
            _release_write_lock(conn, norm_path)
    finally:
        conn.close()

    _delete_remote_chunks_best_effort(targets)
    log_event(
        "controller",
        "FILE_DELETED",
        target_id=norm_path,
        deleted_replicas=len(targets),
    )
    return {"status": "deleted", "path": norm_path, "deleted_replicas": len(targets)}


@router.post("/files/rename")
def rename_file(req: RenameRequest):
    """RF1 - Renomeia ou move um arquivo ou diretório."""
    old_path = _normalize_path(req.old_path)
    new_path = _normalize_path(req.new_path)
    if old_path == "/" or new_path == "/":
        raise HTTPException(
            status_code=400, detail="Não é permitido renomear o diretório raiz '/'."
        )
    if old_path == new_path:
        return {"status": "unchanged", "path": new_path}

    now_iso = _now_iso()
    conn = get_connection()
    try:
        with conn:
            _acquire_write_lock(conn, old_path, owner_id="rename")
            _acquire_write_lock(conn, new_path, owner_id="rename")
            try:
                file_row = conn.execute(
                    "SELECT file_id FROM files WHERE path = ?", (old_path,)
                ).fetchone()
                if file_row:
                    # Verifica colisão no destino
                    if conn.execute(
                        "SELECT 1 FROM files WHERE path = ?", (new_path,)
                    ).fetchone() or conn.execute(
                        "SELECT 1 FROM directories WHERE path = ?", (new_path,)
                    ).fetchone():
                        raise HTTPException(
                            status_code=409,
                            detail=f"O destino '{new_path}' já existe.",
                        )
                    _ensure_parent_dirs(conn, new_path, now_iso)
                    conn.execute(
                        "UPDATE files SET path = ?, updated_at = ? WHERE file_id = ?",
                        (new_path, now_iso, file_row["file_id"]),
                    )
                    log_event(
                        "controller",
                        "FILE_RENAMED",
                        target_id=old_path,
                        new_path=new_path,
                    )
                    return {
                        "status": "renamed",
                        "type": "file",
                        "old_path": old_path,
                        "new_path": new_path,
                    }

                dir_row = conn.execute(
                    "SELECT path FROM directories WHERE path = ?", (old_path,)
                ).fetchone()
                if dir_row:
                    if conn.execute(
                        "SELECT 1 FROM directories WHERE path = ?", (new_path,)
                    ).fetchone() or conn.execute(
                        "SELECT 1 FROM files WHERE path = ?", (new_path,)
                    ).fetchone():
                        raise HTTPException(
                            status_code=409,
                            detail=f"O destino '{new_path}' já existe.",
                        )
                    _ensure_parent_dirs(conn, new_path, now_iso)
                    prefix = old_path + "/"
                    # Move o próprio diretório e subdiretórios
                    sub_dirs = conn.execute(
                        "SELECT path FROM directories WHERE path = ? OR path LIKE ?",
                        (old_path, prefix + "%"),
                    ).fetchall()
                    for d in sub_dirs:
                        updated_d = new_path + d["path"][len(old_path) :]
                        conn.execute(
                            "UPDATE directories SET path = ? WHERE path = ?",
                            (updated_d, d["path"]),
                        )
                    # Move arquivos contidos no diretório
                    sub_files = conn.execute(
                        "SELECT file_id, path FROM files WHERE path LIKE ?",
                        (prefix + "%",),
                    ).fetchall()
                    for sf in sub_files:
                        updated_f = new_path + sf["path"][len(old_path) :]
                        conn.execute(
                            "UPDATE files SET path = ?, updated_at = ? WHERE file_id = ?",
                            (updated_f, now_iso, sf["file_id"]),
                        )
                    log_event(
                        "controller",
                        "DIRECTORY_RENAMED",
                        target_id=old_path,
                        new_path=new_path,
                    )
                    return {
                        "status": "renamed",
                        "type": "directory",
                        "old_path": old_path,
                        "new_path": new_path,
                    }

                raise HTTPException(
                    status_code=404,
                    detail=f"Caminho '{old_path}' não encontrado.",
                )
            finally:
                _release_write_lock(conn, old_path, owner_id="rename")
                _release_write_lock(conn, new_path, owner_id="rename")
    finally:
        conn.close()


@router.post("/dirs")
def create_directory(req: DirectoryRequest):
    """RF1 - Cria um diretório (e seus diretórios pais, se necessário)."""
    norm_path = _normalize_path(req.path)
    now_iso = _now_iso()
    conn = get_connection()
    try:
        with conn:
            if conn.execute(
                "SELECT 1 FROM files WHERE path = ?", (norm_path,)
            ).fetchone():
                raise HTTPException(
                    status_code=409,
                    detail=f"Já existe um arquivo com o caminho '{norm_path}'.",
                )
            _ensure_parent_dirs(conn, norm_path + "/placeholder", now_iso)
    finally:
        conn.close()

    log_event("controller", "DIRECTORY_CREATED", target_id=norm_path)
    return {"status": "created", "path": norm_path}


@router.delete("/dirs")
def remove_directory(
    path: str = Query(..., description="Caminho do diretório a remover"),
    recursive: bool = Query(False, description="Se true, remove conteúdo recursivamente"),
):
    """RF1 - Remove um diretório (verifica se está vazio, a menos que `recursive=True`)."""
    norm_path = _normalize_path(path)
    if norm_path == "/":
        raise HTTPException(
            status_code=400, detail="Não é permitido remover o diretório raiz '/'."
        )

    prefix = norm_path + "/"
    targets_to_clean: List[Tuple[str, str, str]] = []
    conn = get_connection()
    try:
        with conn:
            d = conn.execute(
                "SELECT path FROM directories WHERE path = ?", (norm_path,)
            ).fetchone()
            if not d:
                raise HTTPException(
                    status_code=404, detail=f"Diretório '{norm_path}' não encontrado."
                )

            sub_dirs = conn.execute(
                "SELECT path FROM directories WHERE path LIKE ?", (prefix + "%",)
            ).fetchall()
            sub_files = conn.execute(
                "SELECT file_id FROM files WHERE path LIKE ?", (prefix + "%",)
            ).fetchall()

            if (sub_dirs or sub_files) and not recursive:
                raise HTTPException(
                    status_code=409,
                    detail=f"Diretório '{norm_path}' não está vazio.",
                )

            for sf in sub_files:
                targets_to_clean.extend(
                    _collect_old_chunks_to_delete(conn, sf["file_id"])
                )
                conn.execute("DELETE FROM files WHERE file_id = ?", (sf["file_id"],))

            conn.execute(
                "DELETE FROM directories WHERE path = ? OR path LIKE ?",
                (norm_path, prefix + "%"),
            )
    finally:
        conn.close()

    if targets_to_clean:
        _delete_remote_chunks_best_effort(targets_to_clean)

    log_event("controller", "DIRECTORY_REMOVED", target_id=norm_path, recursive=recursive)
    return {"status": "removed", "path": norm_path}


@router.get("/dirs")
def list_directory(path: str = Query("/", description="Diretório a listar")):
    """RF1 - Lista subdiretórios imediatos e arquivos contidos em `path`."""
    norm_path = _normalize_path(path)
    prefix = "/" if norm_path == "/" else norm_path + "/"

    conn = get_connection()
    try:
        dir_exists = conn.execute(
            "SELECT 1 FROM directories WHERE path = ?", (norm_path,)
        ).fetchone()
        if not dir_exists:
            raise HTTPException(
                status_code=404, detail=f"Diretório '{norm_path}' não encontrado."
            )

        all_dirs = conn.execute(
            "SELECT path, created_at FROM directories WHERE path LIKE ? AND path != ?",
            (prefix + "%", norm_path),
        ).fetchall()

        immediate_dirs = []
        for d in all_dirs:
            rel = d["path"][len(prefix) :]
            if "/" not in rel and rel:
                immediate_dirs.append(
                    {
                        "name": rel,
                        "path": d["path"],
                        "type": "directory",
                        "created_at": d["created_at"],
                    }
                )

        all_files = conn.execute(
            """
            SELECT file_id, path, size, file_hash, encrypted,
                   replication_factor, state, created_at, updated_at
            FROM files
            WHERE path LIKE ? AND state != 'EM_ESCRITA'
            """,
            (prefix + "%",),
        ).fetchall()

        immediate_files = []
        for f in all_files:
            rel = f["path"][len(prefix) :]
            if "/" not in rel and rel:
                immediate_files.append(
                    {
                        "name": rel,
                        "path": f["path"],
                        "type": "file",
                        "file_id": f["file_id"],
                        "size": f["size"],
                        "file_hash": f["file_hash"],
                        "encrypted": bool(f["encrypted"]),
                        "replication_factor": f["replication_factor"],
                        "state": f["state"],
                        "created_at": f["created_at"],
                        "updated_at": f["updated_at"],
                    }
                )

        return {
            "path": norm_path,
            "directories": sorted(immediate_dirs, key=lambda x: x["name"]),
            "files": sorted(immediate_files, key=lambda x: x["name"]),
        }
    finally:
        conn.close()
