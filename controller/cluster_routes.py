"""
PESSOA 2: Descoberta Automática, Heartbeats, Re-replicação, Drain e Visibilidade.
Implementa: RF5, RF6, RF7 (drain) e RF11 (status e métricas).

A re-replicação em si roda em background (controller/failure_manager.py). Estas rotas
apenas atualizam o SQLite e acordam o agendador via `request_repair_scan()`.
"""
from datetime import datetime, timezone
from typing import List
from fastapi import APIRouter, HTTPException
from common.schemas import (
    NodeRegisterRequest,
    HeartbeatRequest,
    CorruptionReportRequest,
    NodeState,
)
from common.logger import log_event
from controller.database import get_connection
from controller.failure_manager import (
    request_repair_scan,
    get_replication_stats,
    count_live_replicas,
    refresh_file_states,
    drain_progress,
    replica_distribution,
)

router = APIRouter(tags=["Cluster & Fault Tolerance (Pessoa 2)"])


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _reconcile_existing_chunks(conn, node_id: str, existing_chunks: List[str], inventory=None) -> dict:
    """
    RF6 - Reconciliação de um nó que (re)entra no cluster.

    Para cada bloco que o nó diz ter:
      - chunk não existe mais no metadado (arquivo apagado/sobrescrito)  -> obsoleto;
      - controlador não sabe em que disco do nó ele está                 -> obsoleto
        (o reparo recria a cópia em local conhecido, se faltar);
      - o chunk já tem >= N réplicas vivas em OUTROS nós (foi re-replicado
        enquanto o nó estava fora)                                        -> obsoleto;
      - caso contrário a cópia é aproveitada (réplica volta a ACTIVE).
    Réplicas que o metadado atribui ao nó mas que o nó não reportou são removidas.
    """
    existing = set(existing_chunks)
    known = {}
    for r in conn.execute(
        "SELECT chunk_id, disk_id FROM chunk_replicas WHERE node_id = ?", (node_id,)
    ).fetchall():
        known.setdefault(r["chunk_id"], []).append(r["disk_id"])

    obsolete, reused, lost, touched_files = [], 0, 0, set()
    now = _now_iso()

    for chunk_id in existing:
        meta = conn.execute(
            """
            SELECT c.file_id, c.hash, f.replication_factor AS n, f.state
            FROM chunks c JOIN files f ON f.file_id = c.file_id
            WHERE c.chunk_id = ?
            """,
            (chunk_id,),
        ).fetchone()
        if meta is None or chunk_id not in known:
            obsolete.append(chunk_id)
            if meta is None:
                continue
            touched_files.add(meta["file_id"])
            continue
        touched_files.add(meta["file_id"])
        if inventory is not None:
            verified_disks = {r.disk_id for r in inventory if r.chunk_id == chunk_id and r.hash == meta["hash"]}
            for disk_id in known[chunk_id]:
                if disk_id not in verified_disks:
                    conn.execute("DELETE FROM chunk_replicas WHERE chunk_id=? AND node_id=? AND disk_id=?", (chunk_id, node_id, disk_id))
            if not verified_disks.intersection(known[chunk_id]):
                obsolete.append(chunk_id)
                continue
        if meta["state"] != "EM_ESCRITA" and count_live_replicas(conn, chunk_id, exclude_node=node_id) >= meta["n"]:
            conn.execute(
                "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ?", (chunk_id, node_id)
            )
            obsolete.append(chunk_id)
        elif inventory is not None:
            conn.execute(
                "UPDATE chunk_replicas SET status = 'ACTIVE', verified_at = ? WHERE chunk_id = ? AND node_id = ?",
                (now, chunk_id, node_id),
            )
            reused += 1

    for chunk_id in set(known) - existing:
        conn.execute(
            "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ?", (chunk_id, node_id)
        )
        lost += 1
        f = conn.execute("SELECT file_id FROM chunks WHERE chunk_id = ?", (chunk_id,)).fetchone()
        if f:
            touched_files.add(f["file_id"])

    return {
        "obsolete": obsolete,
        "reused": reused,
        "lost": lost,
        "touched_files": list(touched_files),
    }


@router.post("/cluster/register")
def register_node(req: NodeRegisterRequest):
    """
    RF6 - Descoberta automática e reconciliação de nós que retornam após falha.
    """
    now = _now_iso()
    conn = get_connection()
    try:
        with conn:
            prev = conn.execute(
                "SELECT state FROM storage_nodes WHERE node_id = ?", (req.node_id,)
            ).fetchone()
            conn.execute(
                """
                INSERT INTO storage_nodes (node_id, host_id, url, state, last_heartbeat)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(node_id) DO UPDATE SET
                    host_id=excluded.host_id,
                    url=excluded.url,
                    state=CASE WHEN storage_nodes.state = 'ESVAZIANDO'
                               THEN 'ESVAZIANDO' ELSE excluded.state END,
                    last_heartbeat=excluded.last_heartbeat
                """,
                (req.node_id, req.host_id, req.url, NodeState.ALIVE.value, now),
            )
            conn.execute("UPDATE storage_nodes SET public_url=? WHERE node_id=?", (req.public_url or req.url, req.node_id))
            for d in req.disks:
                conn.execute(
                    """
                    INSERT INTO node_disks (node_id, disk_id, total_bytes, used_bytes)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(node_id, disk_id) DO UPDATE SET
                        total_bytes=excluded.total_bytes,
                        used_bytes=excluded.used_bytes
                    """,
                    (req.node_id, d.disk_id, d.total_bytes, d.used_bytes),
                )
            result = _reconcile_existing_chunks(conn, req.node_id, req.existing_chunks, req.existing_replicas)
        refresh_file_states(conn, result["touched_files"])
    finally:
        conn.close()

    log_event(
        "controller",
        "NODE_REGISTERED",
        target_id=req.node_id,
        host_id=req.host_id,
        url=req.url,
        previous_state=prev["state"] if prev else None,
        existing_chunks_count=len(req.existing_chunks),
    )
    if req.existing_chunks or result["lost"]:
        log_event(
            "controller",
            "NODE_RECONCILED",
            target_id=req.node_id,
            reused_chunks=result["reused"],
            obsolete_chunks=len(result["obsolete"]),
            missing_chunks=result["lost"],
        )
    request_repair_scan()
    return {"status": "registered", "obsolete_chunks_to_delete": result["obsolete"]}


@router.post("/cluster/heartbeat")
def receive_heartbeat(req: HeartbeatRequest):
    """RF5 & RF7 - Atualiza sinal de vida do nó e espaço usado/disponível de cada disco."""
    now = _now_iso()
    conn = get_connection()
    try:
        row = conn.execute(
            "SELECT state FROM storage_nodes WHERE node_id = ?", (req.node_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Nó não registrado. Chame /cluster/register primeiro.")
        if row["state"] == NodeState.DEAD.value:
            # Nó declarado MORTO voltou sem reiniciar (ex.: partição de rede). Forçamos novo
            # /cluster/register (o nó trata 404 assim) para passar pela reconciliação (RF6).
            raise HTTPException(status_code=404, detail="Nó declarado MORTO. Registre-se novamente para reconciliação.")
        reported = {d.disk_id for d in req.disks}
        known_disks = {
            r["disk_id"]
            for r in conn.execute("SELECT disk_id FROM node_disks WHERE node_id = ?", (req.node_id,))
        }
        failed_disks = sorted(known_disks - reported)
        with conn:
            conn.execute(
                "UPDATE storage_nodes SET last_heartbeat = ?, state = CASE WHEN state = 'ESVAZIANDO' THEN 'ESVAZIANDO' ELSE 'VIVO' END WHERE node_id = ?",
                (now, req.node_id),
            )
            # RF5 - Falha de DISCO: um disco conhecido que some do heartbeat é considerado
            # perdido; suas réplicas saem do metadado e o reparo as recria em outro lugar.
            failed_info = []
            for disk_id in failed_disks:
                cur = conn.execute(
                    "DELETE FROM chunk_replicas WHERE node_id = ? AND disk_id = ?", (req.node_id, disk_id)
                )
                conn.execute(
                    "DELETE FROM node_disks WHERE node_id = ? AND disk_id = ?", (req.node_id, disk_id)
                )
                failed_info.append((disk_id, cur.rowcount))
            for d in req.disks:
                # upsert: um disco novo (ou que voltou) é descoberto sem reiniciar nada (RF6)
                conn.execute(
                    """
                    INSERT INTO node_disks (node_id, disk_id, total_bytes, used_bytes)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(node_id, disk_id) DO UPDATE SET
                        total_bytes=excluded.total_bytes,
                        used_bytes=excluded.used_bytes
                    """,
                    (req.node_id, d.disk_id, d.total_bytes, d.used_bytes),
                )
        if failed_info:
            refresh_file_states(conn)
    finally:
        conn.close()
    for disk_id, lost in failed_info:
        log_event("controller", "DISK_FAILED", target_id=f"{req.node_id}/{disk_id}", level="ERROR",
                  node_id=req.node_id, disk_id=disk_id, affected_replicas=lost)
    if failed_info:
        request_repair_scan()
    if row["state"] == NodeState.SUSPECT.value:
        log_event("controller", "NODE_RECOVERED_FROM_SUSPECT", target_id=req.node_id)
    return {"status": "ok"}


@router.post("/cluster/report-corruption")
def report_corruption(req: CorruptionReportRequest):
    """
    RF4 - Recebe aviso de réplica corrompida (do Cliente ou do Scrubbing do Storage Node),
    remove a réplica defeituosa e agenda re-replicação imediata a partir de cópia íntegra.
    """
    log_event(
        "controller",
        "CORRUPTION_REPORTED",
        target_id=req.chunk_id,
        level="WARNING",
        node_id=req.node_id,
        disk_id=req.disk_id,
        detected_by=req.detected_by,
    )
    conn = get_connection()
    try:
        with conn:
            cur = conn.execute(
                "DELETE FROM chunk_replicas WHERE chunk_id = ? AND node_id = ? AND disk_id = ?",
                (req.chunk_id, req.node_id, req.disk_id),
            )
        removed = cur.rowcount
        f = conn.execute("SELECT file_id FROM chunks WHERE chunk_id = ?", (req.chunk_id,)).fetchone()
        live = count_live_replicas(conn, req.chunk_id)
        if f:
            refresh_file_states(conn, [f["file_id"]])
    finally:
        conn.close()
    request_repair_scan()
    return {"status": "queued_for_repair", "replica_removed": bool(removed), "live_replicas": live}


@router.post("/cluster/drain/{node_id}")
def drain_node(node_id: str):
    """RF7 - Esvazia um nó de forma planejada antes de retirá-lo."""
    conn = get_connection()
    try:
        row = conn.execute("SELECT state FROM storage_nodes WHERE node_id = ?", (node_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"Nó '{node_id}' não encontrado.")
        if row["state"] == NodeState.DEAD.value:
            raise HTTPException(
                status_code=409,
                detail="Nó está MORTO; suas réplicas já são recriadas automaticamente pela re-replicação.",
            )
        if row["state"] != NodeState.DRAINING.value:
            with conn:
                conn.execute(
                    "UPDATE storage_nodes SET state = 'ESVAZIANDO' WHERE node_id = ?", (node_id,)
                )
            log_event("controller", "NODE_DRAIN_STARTED", target_id=node_id, previous_state=row["state"])
        progress = drain_progress(conn, node_id)
    finally:
        conn.close()
    request_repair_scan()
    return {"status": "draining", **progress}


@router.get("/cluster/drain/{node_id}")
def drain_status(node_id: str):
    """RF7 - Progresso do drain (réplicas que ainda faltam migrar)."""
    conn = get_connection()
    try:
        row = conn.execute("SELECT state FROM storage_nodes WHERE node_id = ?", (node_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"Nó '{node_id}' não encontrado.")
        return {"state": row["state"], **drain_progress(conn, node_id)}
    finally:
        conn.close()


@router.get("/cluster/status")
@router.get("/metrics")
def cluster_status():
    """
    RF11 & Observabilidade - Mostra nós (vivos, suspeitos, mortos), espaço de cada disco,
    arquivos por estado de replicação e re-replicações em andamento.
    """
    conn = get_connection()
    try:
        nodes = [dict(r) for r in conn.execute("SELECT * FROM storage_nodes ORDER BY node_id").fetchall()]
        disks = []
        for r in conn.execute("SELECT * FROM node_disks ORDER BY node_id, disk_id").fetchall():
            d = dict(r)
            d["free_bytes"] = max(0, d["total_bytes"] - d["used_bytes"])
            d["usage_percent"] = round(d["used_bytes"] * 100.0 / d["total_bytes"], 2) if d["total_bytes"] else 100.0
            disks.append(d)
        replicas_per_node = {
            r["node_id"]: r["cnt"]
            for r in conn.execute(
                "SELECT node_id, COUNT(*) AS cnt FROM chunk_replicas WHERE status = 'ACTIVE' GROUP BY node_id"
            ).fetchall()
        }
        for n in nodes:
            n["active_replicas"] = replicas_per_node.get(n["node_id"], 0)
        file_stats = [
            dict(r)
            for r in conn.execute(
                "SELECT state, COUNT(*) as count FROM files GROUP BY state"
            ).fetchall()
        ]
        nodes_by_state = {}
        for n in nodes:
            nodes_by_state[n["state"]] = nodes_by_state.get(n["state"], 0) + 1
        drains = [drain_progress(conn, n["node_id"]) for n in nodes if n["state"] == NodeState.DRAINING.value]
        distribution = replica_distribution(conn)
    finally:
        conn.close()
    stats = get_replication_stats()
    return {
        "nodes": nodes,
        "nodes_by_state": nodes_by_state,
        "disks": disks,
        "files_by_state": file_stats,
        "ongoing_replications": stats["ongoing_replications"],
        "replication": stats,
        "replicas": distribution,
        "drains": drains,
    }
