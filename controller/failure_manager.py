"""
PESSOA 2: Loop em background no Controlador para detectar falhas por timeout de heartbeat
e orquestrar a re-replicação com prioridade para arquivos com menos réplicas vivas (RF5).
"""
import asyncio
from datetime import datetime, timezone
from common.config import load_config
from common.logger import log_event
from controller.database import get_connection


async def failure_detector_loop():
    """
    Verifica periodicamente `last_heartbeat` dos nós:
    - > suspect_timeout_sec -> SUSPEITO
    - > dead_timeout_sec -> MORTO (e dispara re-replicação dos chunks afetados)
    """
    cfg = load_config()
    hb_cfg = cfg.get("heartbeat", {})
    suspect_sec = hb_cfg.get("suspect_timeout_sec", 7)
    dead_sec = hb_cfg.get("dead_timeout_sec", 12)

    while True:
        try:
            now = datetime.now(timezone.utc)
            conn = get_connection()
            rows = conn.execute("SELECT node_id, state, last_heartbeat FROM storage_nodes").fetchall()
            for row in rows:
                if row["state"] == "MORTO":
                    continue
                last_hb = datetime.fromisoformat(row["last_heartbeat"])
                elapsed = (now - last_hb).total_seconds()

                if elapsed >= dead_sec and row["state"] != "MORTO":
                    with conn:
                        conn.execute(
                            "UPDATE storage_nodes SET state = 'MORTO' WHERE node_id = ?",
                            (row["node_id"],),
                        )
                    log_event(
                        "controller",
                        "NODE_DECLARED_DEAD",
                        target_id=row["node_id"],
                        level="ERROR",
                        elapsed_sec=round(elapsed, 2),
                    )
                    # TODO (Pessoa 2): Identificar chunks que estavam neste nó, ordenar por menor
                    # número de réplicas vivas e enviar comando POST /chunks/{id}/replicate para um nó vivo.

                elif elapsed >= suspect_sec and row["state"] == "VIVO":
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
