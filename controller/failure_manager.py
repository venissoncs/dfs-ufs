"""
PESSOA 2: Loop em background no Controlador para detectar falhas por timeout de heartbeat
e orquestrar a re-replicação com prioridade para arquivos com menos réplicas vivas (RF5).

Visão geral
-----------
1. `failure_detector_loop` (1 s): VIVO -> SUSPEITO -> MORTO por timeout de heartbeat.
   Ao declarar um nó MORTO, acorda o agendador de reparo.

2. `repair_scheduler_loop` (acordado por evento ou a cada `repair_scan_interval_sec`):
   - Calcula, a partir do SQLite, todos os chunks com menos réplicas vivas que N
     (arquivos fora de EM_ESCRITA), ordenados pelo MENOR número de réplicas vivas (prioridade).
   - Para cada chunk escolhe um nó de origem com cópia íntegra e um disco de destino
     respeitando RF3 (nunca o mesmo disco; máquina diferente sempre que possível)
     e RF7 (disco abaixo do limite de ocupação), e chama
     POST {origem}/chunks/{id}/replicate.
   - Limita a concorrência em `storage.max_concurrent_replications` (controle de banda).
   - Conclui drains (RF7): réplicas de nós ESVAZIANDO não contam como "vivas" para N,
     então o próprio reparo as copia para outros nós; quando o chunk já tem N cópias fora
     do nó em drain, a réplica antiga é removida do metadado e apagada do nó.
   - Atualiza o estado dos arquivos: INTEGRO / EM_RECUPERACAO / SUB_REPLICADO.

Como o estado é sempre derivado do banco, o reparo é idempotente e sobrevive a reinícios
do controlador (RF10): ao subir, a primeira varredura retoma o que estava pendente.

As rotas (síncronas, rodando em threadpool) apenas alteram o banco e chamam
`request_repair_scan()`, que é thread-safe.
"""
import asyncio
import random
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set

import httpx

from common.config import load_config
from common.logger import log_event
from controller.database import get_connection, accounted_disk_usage

# Estados de nó (strings iguais às de common.schemas.NodeState)
ALIVE, SUSPECT, DEAD, DRAINING = "VIVO", "SUSPEITO", "MORTO", "ESVAZIANDO"

# Réplicas que contam para o fator N: nós VIVO ou SUSPEITO (suspeito ainda não foi
# declarado morto; não disparamos reparo prematuro). ESVAZIANDO NÃO conta (vai sair).
COUNTED_NODE_STATES = (ALIVE, SUSPECT)
# Nós que podem servir de ORIGEM numa cópia (ordem de preferência).
SOURCE_STATE_PRIORITY = {ALIVE: 0, DRAINING: 1, SUSPECT: 2}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _storage_cfg() -> dict:
    return load_config().get("storage", {})


# ---------------------------------------------------------------------------
# Estado em memória (apenas observabilidade/controle; a verdade está no SQLite)
# ---------------------------------------------------------------------------
class ReplicationState:
    def __init__(self) -> None:
        self.in_progress: Dict[str, int] = {}  # chunk_id -> cópias em andamento
        self.completed = 0
        self.failed = 0
        self.bytes_copied = 0
        self.queued = 0  # chunks abaixo de N na última varredura
        self.lost_chunks: Set[str] = set()  # chunks sem nenhuma cópia íntegra
        self.no_target_chunks: Set[str] = set()  # sem destino válido (log 1x)
        self.drain_completed: Set[str] = set()
        # Episódio de recuperação (para E7/E9: tempo de recuperação)
        self.episode_started: Optional[float] = None
        self.episode_started_iso: Optional[str] = None
        self.episode_chunks = 0
        self.episode_bytes = 0
        self.last_recovery: Optional[dict] = None

    @property
    def ongoing(self) -> int:
        return sum(self.in_progress.values())

    def snapshot(self) -> dict:
        return {
            "ongoing_replications": self.ongoing,
            "under_replicated_chunks": self.queued,
            "completed_replications": self.completed,
            "failed_replications": self.failed,
            "bytes_copied": self.bytes_copied,
            "lost_chunks": sorted(self.lost_chunks),
            "chunks_without_target": sorted(self.no_target_chunks),
            "current_recovery_started_at": self.episode_started_iso,
            "last_recovery": self.last_recovery,
        }


STATE = ReplicationState()

_loop: Optional[asyncio.AbstractEventLoop] = None
_wake: Optional[asyncio.Event] = None


def request_repair_scan() -> None:
    """Acorda o agendador de reparo. Pode ser chamado de qualquer thread (rotas sync)."""
    if _loop is not None and _wake is not None:
        try:
            _loop.call_soon_threadsafe(_wake.set)
        except RuntimeError:
            pass  # loop encerrado


def get_replication_stats() -> dict:
    return STATE.snapshot()


# ---------------------------------------------------------------------------
# Consultas de apoio (síncronas, conexões curtas)
# ---------------------------------------------------------------------------
def count_live_replicas(conn, chunk_id: str, exclude_node: Optional[str] = None) -> int:
    q = """
        SELECT COUNT(*) FROM chunk_replicas r
        JOIN storage_nodes n ON n.node_id = r.node_id
        WHERE r.chunk_id = ? AND r.status = 'ACTIVE' AND n.state IN (?, ?)
    """
    params: list = [chunk_id, *COUNTED_NODE_STATES]
    if exclude_node:
        q += " AND r.node_id != ?"
        params.append(exclude_node)
    return conn.execute(q, params).fetchone()[0]


def _under_replicated_chunks(conn) -> List[dict]:
    """Chunks com réplicas vivas < N, do mais crítico (menos réplicas) para o menos."""
    rows = conn.execute(
        """
        SELECT c.chunk_id, c.file_id, c.chunk_index, c.size, c.hash,
               f.replication_factor AS n,
               COALESCE(SUM(CASE WHEN r.status = 'ACTIVE' AND s.state IN (?, ?)
                                 THEN 1 ELSE 0 END), 0) AS live
        FROM chunks c
        JOIN files f ON f.file_id = c.file_id
        LEFT JOIN chunk_replicas r ON r.chunk_id = c.chunk_id
        LEFT JOIN storage_nodes s ON s.node_id = r.node_id
        WHERE f.state != 'EM_ESCRITA'
        GROUP BY c.chunk_id
        HAVING live < f.replication_factor
        ORDER BY live ASC, c.file_id, c.chunk_index
        """,
        COUNTED_NODE_STATES,
    ).fetchall()
    return [dict(r) for r in rows]


def _pick_sources(conn, chunk_id: str) -> List[dict]:
    rows = conn.execute(
        """
        SELECT r.node_id, r.disk_id, n.url, n.state
        FROM chunk_replicas r JOIN storage_nodes n ON n.node_id = r.node_id
        WHERE r.chunk_id = ? AND r.status = 'ACTIVE' AND n.state IN (?, ?, ?)
        """,
        (chunk_id, ALIVE, DRAINING, SUSPECT),
    ).fetchall()
    srcs = [dict(r) for r in rows]
    random.shuffle(srcs)  # espalha a carga de leitura entre as origens
    srcs.sort(key=lambda s: SOURCE_STATE_PRIORITY.get(s["state"], 9))
    return srcs


def _pick_target(conn, chunk_id: str, size: int, reserved: Dict[tuple, int]) -> Optional[dict]:
    """
    RF3 + RF7: escolhe (nó, disco) de destino.
    - nó VIVO; disco sem nenhuma réplica (ativa ou pendente) deste chunk;
    - disco com ocupação (+ reservas + tamanho do bloco) abaixo do limite;
    - prefere máquina (host_id) que ainda não tenha cópia do chunk; só cai para
      máquina repetida se não houver alternativa.
    """
    cfg = _storage_cfg()
    limit = float(cfg.get("disk_usage_limit_percent", 90.0))
    policy = cfg.get("placement_policy", "most_free_space")

    holder_rows = conn.execute(
        """
        SELECT r.node_id, r.disk_id, r.status, n.host_id, n.state
        FROM chunk_replicas r JOIN storage_nodes n ON n.node_id = r.node_id
        WHERE r.chunk_id = ?
        """,
        (chunk_id,),
    ).fetchall()
    used_disks = {(h["node_id"], h["disk_id"]) for h in holder_rows}
    used_hosts = {
        h["host_id"]
        for h in holder_rows
        if h["status"] == "PENDING"
        or (h["status"] == "ACTIVE" and h["state"] in COUNTED_NODE_STATES)
    }

    cands = conn.execute(
        """
        SELECT n.node_id, n.host_id, n.url, d.disk_id, d.total_bytes, d.used_bytes
        FROM storage_nodes n JOIN node_disks d ON d.node_id = n.node_id
        WHERE n.state = ?
        """,
        (ALIVE,),
    ).fetchall()

    options = []
    for c in cands:
        key = (c["node_id"], c["disk_id"])
        if key in used_disks or c["total_bytes"] <= 0:
            continue
        projected = accounted_disk_usage(conn, *key, c["used_bytes"]) + reserved.get(key, 0) + size
        if projected * 100.0 / c["total_bytes"] >= limit:
            continue
        free = c["total_bytes"] - projected
        same_host = 1 if c["host_id"] in used_hosts else 0
        tiebreak = -free if policy == "most_free_space" else random.random()
        options.append((same_host, tiebreak, dict(c)))

    if not options:
        return None
    options.sort(key=lambda o: (o[0], o[1]))
    return options[0][2]


def refresh_file_states(conn, file_ids: Optional[List[str]] = None) -> None:
    """Recalcula INTEGRO / EM_RECUPERACAO / SUB_REPLICADO (nunca mexe em EM_ESCRITA)."""
    if file_ids is None:
        file_ids = [
            r[0]
            for r in conn.execute(
                "SELECT file_id FROM files WHERE state IN ('SUB_REPLICADO','EM_RECUPERACAO')"
            ).fetchall()
        ]
    for fid in set(file_ids):
        f = conn.execute(
            "SELECT path, state, replication_factor FROM files WHERE file_id = ?", (fid,)
        ).fetchone()
        if not f or f["state"] == "EM_ESCRITA":
            continue
        chunks = [r[0] for r in conn.execute("SELECT chunk_id FROM chunks WHERE file_id = ?", (fid,))]
        lacking = [c for c in chunks if count_live_replicas(conn, c) < f["replication_factor"]]
        if not lacking:
            new_state = "INTEGRO"
        elif any(STATE.in_progress.get(c) for c in lacking):
            new_state = "EM_RECUPERACAO"
        else:
            new_state = "SUB_REPLICADO"
        if new_state != f["state"]:
            with conn:
                conn.execute(
                    "UPDATE files SET state = ?, updated_at = ? WHERE file_id = ?",
                    (new_state, _now_iso(), fid),
                )
            log_event(
                "controller",
                "FILE_STATE_CHANGED",
                target_id=f["path"],
                file_id=fid,
                old_state=f["state"],
                new_state=new_state,
            )


# ---------------------------------------------------------------------------
# Execução de uma cópia
# ---------------------------------------------------------------------------
async def _replicate_one(chunk: dict, sources: List[dict], target: dict, sem: asyncio.Semaphore) -> None:
    chunk_id = chunk["chunk_id"]
    ok = False
    try:
        async with sem:
            log_event(
                "controller",
                "REPLICATION_STARTED",
                target_id=chunk_id,
                live_replicas=chunk["live"],
                desired=chunk["n"],
                target_node=target["node_id"],
                target_disk=target["disk_id"],
            )
            t0 = time.monotonic()
            async with httpx.AsyncClient(timeout=60.0) as client:
                for src in sources:
                    try:
                        resp = await client.post(
                            f"{src['url']}/chunks/{chunk_id}/replicate",
                            json={
                                "source_disk_id": src["disk_id"],
                                "target_node_id": target["node_id"],
                                "target_node_url": target["url"],
                                "target_disk_id": target["disk_id"],
                                "expected_hash": chunk["hash"],
                            },
                        )
                        if resp.status_code == 200:
                            ok = True
                            log_event(
                                "controller",
                                "REPLICATION_COMPLETED",
                                target_id=chunk_id,
                                source_node=src["node_id"],
                                target_node=target["node_id"],
                                target_disk=target["disk_id"],
                                size=chunk["size"],
                                duration_ms=round((time.monotonic() - t0) * 1000, 1),
                            )
                            break
                        log_event(
                            "controller",
                            "REPLICATION_SOURCE_FAILED",
                            target_id=chunk_id,
                            level="WARNING",
                            source_node=src["node_id"],
                            status_code=resp.status_code,
                        )
                    except httpx.HTTPError as exc:
                        log_event(
                            "controller",
                            "REPLICATION_SOURCE_FAILED",
                            target_id=chunk_id,
                            level="WARNING",
                            source_node=src["node_id"],
                            error=str(exc),
                        )
    finally:
        conn = get_connection()
        try:
            with conn:
                if ok:
                    # Idempotente: o nó destino também avisa via /files/confirm-chunk.
                    conn.execute(
                        """
                        INSERT INTO chunk_replicas (chunk_id, node_id, disk_id, status, verified_at)
                        VALUES (?, ?, ?, 'ACTIVE', ?)
                        ON CONFLICT(chunk_id, node_id, disk_id)
                        DO UPDATE SET status = 'ACTIVE', verified_at = excluded.verified_at
                        """,
                        (chunk_id, target["node_id"], target["disk_id"], _now_iso()),
                    )
                else:
                    conn.execute(
                        "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ? AND disk_id = ? AND status = 'PENDING'",
                        (chunk_id, target["node_id"], target["disk_id"]),
                    )
            if ok:
                STATE.completed += 1
                STATE.bytes_copied += chunk["size"]
                STATE.episode_chunks += 1
                STATE.episode_bytes += chunk["size"]
            else:
                STATE.failed += 1
                log_event("controller", "REPLICATION_FAILED", target_id=chunk_id, level="ERROR",
                          target_node=target["node_id"])
            left = STATE.in_progress.get(chunk_id, 1) - 1
            if left <= 0:
                STATE.in_progress.pop(chunk_id, None)
            else:
                STATE.in_progress[chunk_id] = left
            refresh_file_states(conn, [chunk["file_id"]])
        except Exception as exc:  # pragma: no cover
            log_event("controller", "REPLICATION_BOOKKEEPING_ERROR", level="ERROR",
                      target_id=chunk_id, error=str(exc))
        finally:
            conn.close()
        request_repair_scan()


# ---------------------------------------------------------------------------
# Drain (RF7)
# ---------------------------------------------------------------------------
async def _progress_drains(conn) -> None:
    draining = conn.execute(
        "SELECT node_id, url FROM storage_nodes WHERE state = ?", (DRAINING,)
    ).fetchall()
    for node in draining:
        node_id = node["node_id"]
        reps = conn.execute(
            """
            SELECT r.chunk_id, r.disk_id, f.replication_factor AS n, f.state AS fstate
            FROM chunk_replicas r
            JOIN chunks c ON c.chunk_id = r.chunk_id
            JOIN files f ON f.file_id = c.file_id
            WHERE r.node_id = ?
            """,
            (node_id,),
        ).fetchall()
        to_delete = []
        for r in reps:
            if r["fstate"] == "EM_ESCRITA":
                continue
            if count_live_replicas(conn, r["chunk_id"], exclude_node=node_id) >= r["n"]:
                to_delete.append((r["chunk_id"], r["disk_id"]))
        if to_delete:
            with conn:
                conn.executemany(
                    "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ? AND disk_id = ?",
                    [(c, node_id, d) for c, d in to_delete],
                )
            async with httpx.AsyncClient(timeout=10.0) as client:
                for chunk_id, disk_id in to_delete:
                    try:
                        await client.delete(f"{node['url']}/chunks/{chunk_id}", params={"disk_id": disk_id})
                    except httpx.HTTPError:
                        pass  # o nó vai ser retirado; lixo local não afeta o metadado
            log_event("controller", "DRAIN_REPLICAS_RELEASED", target_id=node_id, count=len(to_delete))

        remaining = len(reps) - len(to_delete)
        if remaining == 0 and node_id not in STATE.drain_completed:
            STATE.drain_completed.add(node_id)
            log_event("controller", "NODE_DRAIN_COMPLETED", target_id=node_id)
        elif remaining > 0:
            STATE.drain_completed.discard(node_id)


def replica_distribution(conn) -> dict:
    """
    Métrica para a Parte 2 (janela de vulnerabilidade): quantos chunks têm k réplicas vivas
    e o mínimo atual. Fazendo polling deste dado no tempo obtém-se a série temporal.
    """
    rows = conn.execute(
        """
        SELECT live, COUNT(*) AS chunks FROM (
            SELECT c.chunk_id,
                   COALESCE(SUM(CASE WHEN r.status = 'ACTIVE' AND s.state IN (?, ?)
                                     THEN 1 ELSE 0 END), 0) AS live
            FROM chunks c
            JOIN files f ON f.file_id = c.file_id
            LEFT JOIN chunk_replicas r ON r.chunk_id = c.chunk_id
            LEFT JOIN storage_nodes s ON s.node_id = r.node_id
            WHERE f.state != 'EM_ESCRITA'
            GROUP BY c.chunk_id
        ) GROUP BY live ORDER BY live
        """,
        COUNTED_NODE_STATES,
    ).fetchall()
    hist = {str(r["live"]): r["chunks"] for r in rows}
    return {
        "chunks_by_live_replicas": hist,
        "min_live_replicas": min((r["live"] for r in rows), default=None),
    }


def drain_progress(conn, node_id: str) -> dict:
    remaining = conn.execute(
        "SELECT COUNT(*) FROM chunk_replicas WHERE node_id = ?", (node_id,)
    ).fetchone()[0]
    return {"node_id": node_id, "replicas_remaining": remaining, "completed": remaining == 0}


# ---------------------------------------------------------------------------
# Agendador de reparo
# ---------------------------------------------------------------------------
async def _repair_scan(sem: asyncio.Semaphore, max_conc: int) -> None:
    conn = get_connection()
    try:
        await _progress_drains(conn)

        under = _under_replicated_chunks(conn)
        STATE.queued = len(under)
        reserved: Dict[tuple, int] = {}
        touched_files: List[str] = []

        for ch in under:
            if STATE.ongoing >= max_conc:
                break  # o resto fica para a próxima varredura, mantendo a prioridade
            missing = ch["n"] - ch["live"] - STATE.in_progress.get(ch["chunk_id"], 0)
            if missing <= 0:
                continue
            sources = _pick_sources(conn, ch["chunk_id"])
            if not sources:
                if ch["chunk_id"] not in STATE.lost_chunks:
                    STATE.lost_chunks.add(ch["chunk_id"])
                    log_event("controller", "CHUNK_LOST", target_id=ch["chunk_id"], level="CRITICAL",
                              file_id=ch["file_id"])
                touched_files.append(ch["file_id"])
                continue
            STATE.lost_chunks.discard(ch["chunk_id"])

            for _ in range(missing):
                if STATE.ongoing >= max_conc:
                    break
                target = _pick_target(conn, ch["chunk_id"], ch["size"], reserved)
                if target is None:
                    if ch["chunk_id"] not in STATE.no_target_chunks:
                        STATE.no_target_chunks.add(ch["chunk_id"])
                        log_event("controller", "REPLICATION_NO_TARGET", target_id=ch["chunk_id"],
                                  level="WARNING", live_replicas=ch["live"], desired=ch["n"])
                    break
                STATE.no_target_chunks.discard(ch["chunk_id"])
                key = (target["node_id"], target["disk_id"])
                reserved[key] = reserved.get(key, 0) + ch["size"]
                with conn:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO chunk_replicas (chunk_id, node_id, disk_id, status)
                        VALUES (?, ?, ?, 'PENDING')
                        """,
                        (ch["chunk_id"], target["node_id"], target["disk_id"]),
                    )
                STATE.in_progress[ch["chunk_id"]] = STATE.in_progress.get(ch["chunk_id"], 0) + 1
                if STATE.episode_started is None:
                    STATE.episode_started = time.monotonic()
                    STATE.episode_started_iso = _now_iso()
                    STATE.episode_chunks = STATE.episode_bytes = 0
                    log_event("controller", "RECOVERY_STARTED", under_replicated_chunks=len(under))
                asyncio.create_task(_replicate_one(ch, sources, target, sem))
            touched_files.append(ch["file_id"])

        refresh_file_states(conn, touched_files)
        refresh_file_states(conn)  # arquivos que voltaram a ficar íntegros (ex.: nó retornou)

        # Fim de episódio: nada em andamento e nada mais que possa ser reparado agora.
        if STATE.episode_started is not None and STATE.ongoing == 0:
            repairable = [
                c for c in under
                if c["chunk_id"] not in STATE.lost_chunks and c["chunk_id"] not in STATE.no_target_chunks
            ]
            if not repairable:
                duration = time.monotonic() - STATE.episode_started
                STATE.last_recovery = {
                    "started_at": STATE.episode_started_iso,
                    "finished_at": _now_iso(),
                    "duration_sec": round(duration, 3),
                    "chunks_copied": STATE.episode_chunks,
                    "bytes_copied": STATE.episode_bytes,
                    "still_under_replicated": len(under),
                }
                log_event("controller", "RECOVERY_COMPLETED", **STATE.last_recovery)
                STATE.episode_started = None
                STATE.episode_started_iso = None
    finally:
        conn.close()


async def repair_scheduler_loop() -> None:
    global _loop, _wake
    _loop = asyncio.get_running_loop()
    _wake = asyncio.Event()
    cfg = _storage_cfg()
    max_conc = int(cfg.get("max_concurrent_replications", 3))
    interval = float(cfg.get("repair_scan_interval_sec", 5))
    sem = asyncio.Semaphore(max_conc)

    while True:
        try:
            from controller.write_manager import expire_writes
            maintenance = get_connection()
            try:
                with maintenance:
                    maintenance.execute("BEGIN IMMEDIATE")
                    expire_writes(maintenance)
            finally:
                maintenance.close()
            await _repair_scan(sem, max_conc)
        except Exception as exc:
            log_event("controller", "REPAIR_SCAN_ERROR", level="ERROR", error=str(exc))
        try:
            await asyncio.wait_for(_wake.wait(), timeout=interval)
        except asyncio.TimeoutError:
            pass
        _wake.clear()


# ---------------------------------------------------------------------------
# Detector de falhas
# ---------------------------------------------------------------------------
async def failure_detector_loop():
    """
    Verifica periodicamente `last_heartbeat` dos nós:
    - > suspect_timeout_sec -> SUSPEITO
    - > dead_timeout_sec -> MORTO (e dispara re-replicação dos chunks afetados)
    Também inicia o agendador de re-replicação (`repair_scheduler_loop`).
    """
    cfg = load_config()
    hb_cfg = cfg.get("heartbeat", {})
    suspect_sec = hb_cfg.get("suspect_timeout_sec", 7)
    dead_sec = hb_cfg.get("dead_timeout_sec", 12)

    repair_task = asyncio.create_task(repair_scheduler_loop())
    try:
        while True:
            try:
                now = datetime.now(timezone.utc)
                conn = get_connection()
                rows = conn.execute("SELECT node_id, state, last_heartbeat FROM storage_nodes").fetchall()
                for row in rows:
                    if row["state"] == DEAD:
                        continue
                    last_hb = datetime.fromisoformat(row["last_heartbeat"])
                    elapsed = (now - last_hb).total_seconds()

                    if elapsed >= dead_sec:
                        with conn:
                            conn.execute(
                                "UPDATE storage_nodes SET state = 'MORTO' WHERE node_id = ?",
                                (row["node_id"],),
                            )
                        affected = conn.execute(
                            "SELECT COUNT(DISTINCT chunk_id) FROM chunk_replicas WHERE node_id = ?",
                            (row["node_id"],),
                        ).fetchone()[0]
                        log_event(
                            "controller",
                            "NODE_DECLARED_DEAD",
                            target_id=row["node_id"],
                            level="ERROR",
                            elapsed_sec=round(elapsed, 2),
                            previous_state=row["state"],
                            affected_chunks=affected,
                        )
                        request_repair_scan()

                    elif elapsed >= suspect_sec and row["state"] == ALIVE:
                        with conn:
                            conn.execute(
                                "UPDATE storage_nodes SET state = 'SUSPEITO' WHERE node_id = ?",
                                (row["node_id"],),
                            )
                        log_event(
                            "controller",
                            "NODE_SUSPECT",
                            target_id=row["node_id"],
                            level="WARNING",
                            elapsed_sec=round(elapsed, 2),
                        )
                conn.close()
            except Exception as exc:
                log_event("controller", "FAILURE_DETECTOR_ERROR", level="ERROR", error=str(exc))

            await asyncio.sleep(1.0)
    finally:
        repair_task.cancel()
        await asyncio.gather(repair_task, return_exceptions=True)
