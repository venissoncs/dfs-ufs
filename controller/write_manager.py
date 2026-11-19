"""Sessões persistentes de escrita e publicação atômica de novas versões."""
from datetime import datetime, timedelta, timezone
import asyncio

import httpx

from fastapi import HTTPException

from common.logger import log_event

LEASE_SECONDS = 120
READ_GRACE_SECONDS = 300


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def queue_file_cleanup(conn, file_id, delay=0):
    due = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
    conn.execute(
        """INSERT OR IGNORE INTO chunk_garbage (chunk_id, node_url, disk_id, not_before)
           SELECT r.chunk_id, n.url, r.disk_id, ? FROM chunk_replicas r
           JOIN chunks c ON c.chunk_id=r.chunk_id
           JOIN storage_nodes n ON n.node_id=r.node_id WHERE c.file_id=?""",
        (due, file_id),
    )


def abort_write(conn, file_id):
    session = conn.execute("SELECT * FROM write_sessions WHERE file_id=?", (file_id,)).fetchone()
    if not session:
        return False
    queue_file_cleanup(conn, file_id)
    conn.execute("DELETE FROM files WHERE file_id=?", (file_id,))
    conn.execute("DELETE FROM file_locks WHERE owner_id=?", (file_id,))
    log_event("controller", "FILE_WRITE_ABORTED", target_id=session["target_path"], file_id=file_id)
    return True


def expire_writes(conn):
    """Desfaz apenas sessões vencidas; reiniciar não cancela clientes ainda ativos."""
    expired = conn.execute(
        """SELECT s.file_id FROM write_sessions s LEFT JOIN file_locks l
           ON l.owner_id=s.file_id AND l.path=s.target_path
           WHERE l.owner_id IS NULL OR l.expires_at<=?""", (now_iso(),)
    ).fetchall()
    for row in expired:
        abort_write(conn, row["file_id"])


def renew_write(conn, file_id):
    session = conn.execute("SELECT * FROM write_sessions WHERE file_id=?", (file_id,)).fetchone()
    if not session:
        raise HTTPException(409, "Sessão de escrita encerrada ou inexistente.")
    lock = conn.execute("SELECT * FROM file_locks WHERE owner_id=?", (file_id,)).fetchone()
    if not lock or lock["expires_at"] <= now_iso():
        raise HTTPException(409, "Sessão de escrita expirada.")
    expires = (datetime.now(timezone.utc) + timedelta(seconds=LEASE_SECONDS)).isoformat()
    conn.execute("UPDATE file_locks SET expires_at=? WHERE owner_id=?", (expires, file_id))
    return session


def commit_write(conn, file_id):
    session = conn.execute("SELECT * FROM write_sessions WHERE file_id=?", (file_id,)).fetchone()
    if not session:
        published = conn.execute("SELECT path, state FROM files WHERE file_id=?", (file_id,)).fetchone()
        if published and published["state"] != "EM_ESCRITA":
            return dict(published)
        raise HTTPException(404, "Sessão de escrita não encontrada.")
    renew_write(conn, file_id)
    counts = conn.execute(
        """SELECT c.chunk_id, COUNT(n.node_id) AS live FROM chunks c
           LEFT JOIN chunk_replicas r ON r.chunk_id=c.chunk_id AND r.status='ACTIVE'
           LEFT JOIN storage_nodes n ON n.node_id=r.node_id AND n.state IN ('VIVO','SUSPEITO')
           WHERE c.file_id=? GROUP BY c.chunk_id""", (file_id,)
    ).fetchall()
    if not counts or any(c["live"] < session["write_quorum"] for c in counts):
        raise HTTPException(409, "Quórum de escrita ainda não atingido em todos os blocos.")
    f = conn.execute("SELECT replication_factor FROM files WHERE file_id=?", (file_id,)).fetchone()
    previous = conn.execute(
        "SELECT file_id FROM files WHERE path=? AND file_id!=?", (session["target_path"], file_id)
    ).fetchone()
    if previous:
        # Dá às leituras que já receberam o mapa antigo uma janela para terminar.
        queue_file_cleanup(conn, previous["file_id"], READ_GRACE_SECONDS)
        conn.execute("DELETE FROM files WHERE file_id=?", (previous["file_id"],))
    state = "INTEGRO" if all(c["live"] >= f["replication_factor"] for c in counts) else "SUB_REPLICADO"
    conn.execute("UPDATE files SET path=?, state=?, updated_at=? WHERE file_id=?",
                 (session["target_path"], state, now_iso(), file_id))
    conn.execute("DELETE FROM chunk_replicas WHERE status='PENDING' AND chunk_id IN (SELECT chunk_id FROM chunks WHERE file_id=?)", (file_id,))
    conn.execute("DELETE FROM write_sessions WHERE file_id=?", (file_id,))
    conn.execute("DELETE FROM file_locks WHERE owner_id=?", (file_id,))
    log_event("controller", "FILE_WRITE_COMMITTED", target_id=session["target_path"], file_id=file_id, state=state)
    return {"path": session["target_path"], "state": state}


async def garbage_collector_loop():
    """Limpeza independente: destinos indisponíveis não atrasam o reparo."""
    from controller.database import get_connection
    sem = asyncio.Semaphore(5)
    async with httpx.AsyncClient(timeout=3.0) as client:
        async def remove(item):
            async with sem:
                try:
                    response = await client.delete(f"{item['node_url']}/chunks/{item['chunk_id']}", params={"disk_id": item["disk_id"]})
                    return item if response.status_code in (200, 404) else None
                except httpx.HTTPError:
                    return None
        while True:
            try:
                conn = get_connection()
                try:
                    items = [dict(r) for r in conn.execute("SELECT * FROM chunk_garbage WHERE not_before<=? ORDER BY not_before LIMIT 20", (now_iso(),))]
                finally:
                    conn.close()
                removed = await asyncio.gather(*(remove(item) for item in items))
                conn = get_connection()
                try:
                    with conn:
                        for item in removed:
                            if item:
                                conn.execute("DELETE FROM chunk_garbage WHERE chunk_id=? AND node_url=? AND disk_id=?", (item["chunk_id"], item["node_url"], item["disk_id"]))
                            # Adia falhas para não impedir o processamento de outros itens.
                        retry_at = (datetime.now(timezone.utc) + timedelta(seconds=30)).isoformat()
                        for item, result in zip(items, removed):
                            if result is None:
                                conn.execute("UPDATE chunk_garbage SET not_before=? WHERE chunk_id=? AND node_url=? AND disk_id=?", (retry_at, item["chunk_id"], item["node_url"], item["disk_id"]))
                finally:
                    conn.close()
            except Exception as exc:
                log_event("controller", "GARBAGE_COLLECTION_ERROR", level="ERROR", error=str(exc))
            await asyncio.sleep(5)
