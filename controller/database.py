import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from common.logger import log_event

DB_PATH = os.getenv("CONTROLLER_DB_PATH", "metadata.db")


def get_connection() -> sqlite3.Connection:
    """Retorna conexão SQLite com modo WAL ativado para suportar concorrência (RF8/RF10)."""
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=15.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def accounted_disk_usage(conn, node_id, disk_id, reported_used):
    """Inclui reservas e gravações confirmadas antes do próximo heartbeat."""
    row = conn.execute(
        """SELECT COALESCE(SUM(CASE WHEN r.status='ACTIVE' THEN c.size ELSE 0 END),0) AS active,
                  COALESCE(SUM(CASE WHEN r.status='PENDING' THEN c.size ELSE 0 END),0) AS pending
           FROM chunk_replicas r JOIN chunks c ON c.chunk_id=r.chunk_id
           WHERE r.node_id=? AND r.disk_id=?""", (node_id, disk_id)
    ).fetchone()
    return max(reported_used, row["active"]) + row["pending"]


def init_db() -> None:
    """
    RF10 - Persistência e recuperação de metadados.
    Cria as tabelas caso não existam, cria índices para consultas rápidas (E4) e,
    quando o controlador reinicia, limpa locks órfãos e recupera arquivos que
    estavam `EM_ESCRITA` no momento de uma eventual queda.
    """
    conn = get_connection()
    now_iso = datetime.now(timezone.utc).isoformat()
    with conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS directories (
                path TEXT PRIMARY KEY,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS files (
                file_id TEXT PRIMARY KEY,
                path TEXT UNIQUE NOT NULL,
                size INTEGER NOT NULL,
                file_hash TEXT NOT NULL,
                encrypted INTEGER NOT NULL DEFAULT 0,
                replication_factor INTEGER NOT NULL,
                state TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS chunks (
                chunk_id TEXT PRIMARY KEY,
                file_id TEXT NOT NULL,
                chunk_index INTEGER NOT NULL,
                size INTEGER NOT NULL,
                hash TEXT NOT NULL,
                FOREIGN KEY(file_id) REFERENCES files(file_id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS chunk_replicas (
                chunk_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                disk_id TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING', -- PENDING, ACTIVE
                verified_at TEXT,
                PRIMARY KEY (chunk_id, node_id, disk_id),
                FOREIGN KEY(chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS storage_nodes (
                node_id TEXT PRIMARY KEY,
                host_id TEXT NOT NULL,
                url TEXT NOT NULL,
                state TEXT NOT NULL,
                last_heartbeat TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS node_disks (
                node_id TEXT NOT NULL,
                disk_id TEXT NOT NULL,
                total_bytes INTEGER NOT NULL,
                used_bytes INTEGER NOT NULL,
                PRIMARY KEY (node_id, disk_id),
                FOREIGN KEY(node_id) REFERENCES storage_nodes(node_id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS file_locks (
                path TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                expires_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS write_sessions (
                file_id TEXT PRIMARY KEY REFERENCES files(file_id) ON DELETE CASCADE,
                target_path TEXT UNIQUE NOT NULL,
                write_quorum INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS chunk_garbage (
                chunk_id TEXT NOT NULL,
                node_url TEXT NOT NULL,
                disk_id TEXT NOT NULL,
                not_before TEXT NOT NULL,
                PRIMARY KEY(chunk_id, node_url, disk_id)
            );
            CREATE INDEX IF NOT EXISTS idx_chunks_file_id ON chunks(file_id);
            CREATE INDEX IF NOT EXISTS idx_replicas_chunk_id ON chunk_replicas(chunk_id);
            CREATE INDEX IF NOT EXISTS idx_replicas_node_id ON chunk_replicas(node_id);
            CREATE INDEX IF NOT EXISTS idx_files_state ON files(state);
            """
        )
        if "public_url" not in {r[1] for r in conn.execute("PRAGMA table_info(storage_nodes)")}:
            conn.execute("ALTER TABLE storage_nodes ADD COLUMN public_url TEXT")
        # Garante que o diretório raiz exista
        conn.execute(
            "INSERT OR IGNORE INTO directories (path, created_at) VALUES ('/', ?)",
            (now_iso,),
        )

        # Migra escritas de versões anteriores sem destruir sessões ativas.
        from common.config import load_config
        from controller.write_manager import expire_writes
        configured_w = max(1, int(load_config().get("write_quorum", 2)))
        for f in conn.execute("SELECT file_id, path, replication_factor FROM files WHERE state='EM_ESCRITA'").fetchall():
            allocated = conn.execute("SELECT MIN(n) FROM (SELECT COUNT(*) n FROM chunk_replicas r JOIN chunks c ON c.chunk_id=r.chunk_id WHERE c.file_id=? GROUP BY c.chunk_id)", (f["file_id"],)).fetchone()[0]
            conn.execute("INSERT OR IGNORE INTO write_sessions VALUES (?, ?, ?)",
                         (f["file_id"], f["path"], max(1, min(configured_w, f["replication_factor"], allocated or 1))))
        expire_writes(conn)
        # Uma cópia em trânsito não é prova de persistência após reinício.
        conn.execute("DELETE FROM chunk_replicas WHERE status='PENDING' AND chunk_id IN (SELECT c.chunk_id FROM chunks c JOIN files f ON f.file_id=c.file_id WHERE f.state!='EM_ESCRITA')")
        conn.execute("DELETE FROM file_locks WHERE expires_at<=?", (now_iso,))

    conn.close()
    log_event("controller", "DB_INITIALIZED", target_id=DB_PATH)
