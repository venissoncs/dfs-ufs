"""
PESSOA 2: Descoberta Automática, Heartbeats, Re-replicação, Drain e Visibilidade.
Implementa: RF5, RF6, RF7 (drain) e RF11 (status e métricas).
"""
from datetime import datetime, timezone
from fastapi import APIRouter, HTTPException
from common.schemas import (
    NodeRegisterRequest,
    HeartbeatRequest,
    CorruptionReportRequest,
    NodeState,
)
from common.logger import log_event
from controller.database import get_connection

router = APIRouter(tags=["Cluster & Fault Tolerance (Pessoa 2)"])


@router.post("/cluster/register")
def register_node(req: NodeRegisterRequest):
    """
    RF6 - Descoberta automática e reconciliação de nós que retornam após falha.
    """
    now = datetime.now(timezone.utc).isoformat()
    conn = get_connection()
    with conn:
        conn.execute(
            """
            INSERT INTO storage_nodes (node_id, host_id, url, state, last_heartbeat)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(node_id) DO UPDATE SET
                host_id=excluded.host_id,
                url=excluded.url,
                state=excluded.state,
                last_heartbeat=excluded.last_heartbeat
            """,
            (req.node_id, req.host_id, req.url, NodeState.ALIVE.value, now),
        )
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
    conn.close()
    log_event(
        "controller",
        "NODE_REGISTERED",
        target_id=req.node_id,
        host_id=req.host_id,
        url=req.url,
        existing_chunks_count=len(req.existing_chunks),
    )
    # TODO (Pessoa 2): Reconciliar `req.existing_chunks` (descartar blocos obsoletos e aproveitar íntegros)
    return {"status": "registered", "obsolete_chunks_to_delete": []}


@router.post("/cluster/heartbeat")
def receive_heartbeat(req: HeartbeatRequest):
    """RF5 & RF7 - Atualiza sinal de vida do nó e espaço usado/disponível de cada disco."""
    now = datetime.now(timezone.utc).isoformat()
    conn = get_connection()
    with conn:
        cur = conn.execute(
            "UPDATE storage_nodes SET last_heartbeat = ?, state = CASE WHEN state = 'ESVAZIANDO' THEN 'ESVAZIANDO' ELSE 'VIVO' END WHERE node_id = ?",
            (now, req.node_id),
        )
        if cur.rowcount == 0:
            conn.close()
            raise HTTPException(status_code=404, detail="Nó não registrado. Chame /cluster/register primeiro.")
        for d in req.disks:
            conn.execute(
                "UPDATE node_disks SET total_bytes = ?, used_bytes = ? WHERE node_id = ? AND disk_id = ?",
                (d.total_bytes, d.used_bytes, req.node_id, d.disk_id),
            )
    conn.close()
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
    # TODO (Pessoa 2): Remover (chunk_id, node_id, disk_id) de `chunk_replicas` e enfileirar re-replicação
    return {"status": "queued_for_repair"}


@router.post("/cluster/drain/{node_id}")
def drain_node(node_id: str):
    """RF7 - Esvazia um nó de forma planejada antes de retirá-lo."""
    log_event("controller", "NODE_DRAIN_STARTED", target_id=node_id)
    # TODO (Pessoa 2): Marcar nó como ESVAZIANDO e migrar todas as suas réplicas para outros nós
    raise HTTPException(status_code=501, detail="TODO Pessoa 2: Implementar /cluster/drain")


@router.get("/cluster/status")
@router.get("/metrics")
def cluster_status():
    """
    RF11 & Observabilidade - Mostra nós (vivos, suspeitos, mortos), espaço de cada disco,
    arquivos por estado de replicação e re-replicações em andamento.
    """
    conn = get_connection()
    nodes = [dict(r) for r in conn.execute("SELECT * FROM storage_nodes").fetchall()]
    disks = [dict(r) for r in conn.execute("SELECT * FROM node_disks").fetchall()]
    file_stats = [
        dict(r)
        for r in conn.execute(
            "SELECT state, COUNT(*) as count FROM files GROUP BY state"
        ).fetchall()
    ]
    conn.close()
    return {
        "nodes": nodes,
        "disks": disks,
        "files_by_state": file_stats,
        "ongoing_replications": 0,  # TODO (Pessoa 2): Conectar com contador do failure_manager
    }
