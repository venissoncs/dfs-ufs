import os
import sqlite3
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


def init_db() -> None:
    """
    RF10 - Persistência e recuperação de metadados.
    Cria as tabelas caso não existam. Quando o controlador reinicia, todo o estado
    é recuperado automaticamente deste banco.
    """
    conn = get_connection()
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
            """
        )
        # Garante que o diretório raiz exista
        conn.execute(
            "INSERT OR IGNORE INTO directories (path, created_at) VALUES ('/', datetime('now'))"
        )
    conn.close()
    log_event("controller", "DB_INITIALIZED", target_id=DB_PATH)
