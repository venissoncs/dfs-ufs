"""
PESSOA 3: Workers de Background do Storage Node:
1. Registro automático ao subir (RF6) + Envio periódico de Heartbeats (RF5).
2. Rotina periódica de Scrubbing (RF4c) que varre todos os discos, recalcula o SHA-256
   e reporta corrupção silenciosa ao controlador.
"""
import asyncio
import os
import httpx
from common.config import load_config
from common.crypto_hash import compute_sha256
from common.logger import log_event
from storage_node.disk_manager import (
    parse_configured_disks,
    get_disks_status,
    list_all_existing_chunks,
    delete_chunk_from_disk,
)

NODE_ID = os.getenv("NODE_ID", "node1")
HOST_ID = os.getenv("HOST_ID", "machine-1")
NODE_URL = os.getenv("NODE_URL", "http://localhost:8001")
CONTROLLER_URL = os.getenv("CONTROLLER_URL", "http://localhost:8000")


async def register_and_heartbeat_loop():
    cfg = load_config()
    interval = cfg.get("heartbeat", {}).get("interval_sec", 3)
    registered = False

    async with httpx.AsyncClient(timeout=5.0) as client:
        while True:
            try:
                if not registered:
                    payload = {
                        "node_id": NODE_ID,
                        "host_id": HOST_ID,
                        "url": NODE_URL,
                        "disks": [d.model_dump() for d in get_disks_status()],
                        "existing_chunks": list_all_existing_chunks(),
                    }
                    resp = await client.post(f"{CONTROLLER_URL}/cluster/register", json=payload)
                    
                    if resp.status_code == 200:
                        registered = True
                        log_event(NODE_ID, "REGISTERED_WITH_CONTROLLER", target_id=CONTROLLER_URL)
                        
                        # --- INÍCIO DA RECONCILIAÇÃO (RF6) ---
                        # Lê a resposta do controlador para ver se há blocos obsoletos
                        try:
                            resp_data = resp.json()
                            obsolete_chunks = resp_data.get("obsolete_chunks_to_delete", [])
                            
                            if obsolete_chunks:
                                # Pega a lista de discos locais para varrer
                                discos_locais = parse_configured_disks()
                                
                                for disk_id in discos_locais.keys():
                                    for chunk_id in obsolete_chunks:
                                        # A função delete_chunk_from_disk já tem missing_ok=True,
                                        # então não quebra se o arquivo não existir naquele disco.
                                        delete_chunk_from_disk(disk_id, chunk_id)
                                
                                log_event(
                                    NODE_ID, 
                                    "OBSOLETE_CHUNKS_DELETED", 
                                    level="WARNING", 
                                    count=len(obsolete_chunks),
                                    chunks=obsolete_chunks
                                )
                        except Exception as parse_exc:
                            # Se o controlador não mandar JSON ou não tiver o campo, não travamos o nó
                            log_event(NODE_ID, "PARSE_REGISTER_RESPONSE_ERROR", level="WARNING", error=str(parse_exc))
                        # --- FIM DA RECONCILIAÇÃO ---
                        
                else:
                    hb_payload = {
                        "node_id": NODE_ID,
                        "disks": [d.model_dump() for d in get_disks_status()],
                    }
                    resp = await client.post(f"{CONTROLLER_URL}/cluster/heartbeat", json=hb_payload)
                    if resp.status_code == 404:
                        registered = False
            except Exception as exc:
                log_event(NODE_ID, "HEARTBEAT_ERROR", level="WARNING", error=str(exc))

            await asyncio.sleep(interval)


async def scrubbing_loop():
    """
    RF4(c) - Rotina periódica em segundo plano (scrubbing).
    Verifica integridade de todos os blocos locais; se algum estiver corrompido,
    descarta a réplica local e notifica o controlador para re-replicar.
    """
    cfg = load_config()
    interval = cfg.get("storage", {}).get("scrubbing_interval_sec", 30)

    async with httpx.AsyncClient(timeout=5.0) as client:
        while True:
            await asyncio.sleep(interval)
            disks = parse_configured_disks()
            for disk_id, path in disks.items():
                for chunk_file in list(path.glob("*.chunk")):
                    chunk_id = chunk_file.stem
                    hash_file = path / f"{chunk_id}.sha256"
                    if not hash_file.exists():
                        continue
                    expected_hash = hash_file.read_text(encoding="utf-8").strip()
                    
                    # Recalcula o hash para ver se o arquivo foi corrompido
                    actual_hash = compute_sha256(chunk_file.read_bytes())
                    
                    if actual_hash != expected_hash:
                        log_event(
                            NODE_ID,
                            "SCRUBBING_CORRUPTION_DETECTED",
                            target_id=chunk_id,
                            level="ERROR",
                            disk_id=disk_id,
                            expected_hash=expected_hash,
                            actual_hash=actual_hash,
                        )
                        # Apaga o bloco corrompido do disco
                        delete_chunk_from_disk(disk_id, chunk_id)
                        
                        # Avisa o controlador para ele disparar a re-replicação
                        try:
                            await client.post(
                                f"{CONTROLLER_URL}/cluster/report-corruption",
                                json={
                                    "chunk_id": chunk_id,
                                    "node_id": NODE_ID,
                                    "disk_id": disk_id,
                                    "detected_by": "scrubbing",
                                },
                            )
                        except Exception as exc:
                            log_event(NODE_ID, "REPORT_CORRUPTION_FAILED", level="ERROR", error=str(exc))