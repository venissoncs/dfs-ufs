"""
PESSOA 3: Servidor FastAPI do Nó de Armazenamento (Plano de Dados).
Recebe e entrega blocos diretamente ao Cliente, verifica hashes (RF4a, RF4b)
e copia blocos para outros nós quando solicitado pelo Controlador (RF5).
"""
import asyncio
import os
from contextlib import asynccontextmanager
import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from common.crypto_hash import compute_sha256
from common.logger import log_event
from common.schemas import ReplicateChunkCommand
from storage_node.disk_manager import (
    write_chunk_to_disk,
    read_chunk_from_disk,
    delete_chunk_from_disk,
    parse_configured_disks,
)
from storage_node.node_workers import (
    register_and_heartbeat_loop,
    scrubbing_loop,
    NODE_ID,
    CONTROLLER_URL,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    parse_configured_disks(create=True)
    hb_task = asyncio.create_task(register_and_heartbeat_loop())
    scrub_task = asyncio.create_task(scrubbing_loop())
    yield
    hb_task.cancel()
    scrub_task.cancel()


app = FastAPI(title=f"DFS Storage Node ({NODE_ID})", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=os.getenv("DFS_CORS_ORIGINS", "http://localhost:8000,http://127.0.0.1:8000").split(","),
    allow_methods=["GET", "PUT"],
    allow_headers=["X-Disk-Id", "X-Expected-Hash", "Content-Type"],
    expose_headers=["X-Chunk-Hash"],
)


@app.put("/chunks/{chunk_id}")
async def put_chunk(
    chunk_id: str,
    request: Request,
    x_disk_id: str = Header(..., alias="X-Disk-Id"),
    x_expected_hash: str = Header(..., alias="X-Expected-Hash"),
):
    """
    RF4(a) - Recebe bytes do bloco, calcula SHA-256 antes de confirmar, grava no disco
    indicado e avisa o controlador (/files/confirm-chunk).
    """
    data = await request.body()
    actual_hash = compute_sha256(data)
    if actual_hash != x_expected_hash:
        log_event(
            NODE_ID,
            "CHUNK_WRITE_HASH_MISMATCH",
            target_id=chunk_id,
            level="ERROR",
            expected=x_expected_hash,
            actual=actual_hash,
        )
        raise HTTPException(status_code=400, detail="Hash SHA-256 inválido no envio do bloco.")

    try:
        write_chunk_to_disk(x_disk_id, chunk_id, data, x_expected_hash)
    except (OSError, ValueError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    log_event(NODE_ID, "CHUNK_STORED", target_id=chunk_id, disk_id=x_disk_id, size=len(data))

    # Notifica o controlador sobre a réplica gravada
    async with httpx.AsyncClient(timeout=5.0) as client:
        confirmation = await client.post(
            f"{CONTROLLER_URL}/files/confirm-chunk",
            json={
                "chunk_id": chunk_id,
                "node_id": NODE_ID,
                "disk_id": x_disk_id,
                "hash": actual_hash,
            },
        )
        if confirmation.status_code != 200:
            if confirmation.status_code in (404, 409):
                delete_chunk_from_disk(x_disk_id, chunk_id)
            raise HTTPException(status_code=503, detail="Controlador não confirmou a réplica.")
    return {"status": "stored", "chunk_id": chunk_id, "node_id": NODE_ID, "disk_id": x_disk_id}


@app.get("/chunks/{chunk_id}")
async def get_chunk(chunk_id: str, disk_id: str):
    """
    RF4(b) - Lê o bloco do disco e verifica o hash antes de devolver ao cliente.
    Se detectar corrupção local, apaga o bloco, avisa o controlador e retorna 410 Gone.
    """
    try:
        data, expected_hash = read_chunk_from_disk(disk_id, chunk_id)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    actual_hash = compute_sha256(data)
    if expected_hash and actual_hash != expected_hash:
        log_event(
            NODE_ID,
            "CHUNK_READ_CORRUPTION_DETECTED",
            target_id=chunk_id,
            level="ERROR",
            disk_id=disk_id,
        )
        async with httpx.AsyncClient(timeout=5.0) as client:
            reported = await client.post(
                f"{CONTROLLER_URL}/cluster/report-corruption",
                json={
                    "chunk_id": chunk_id,
                    "node_id": NODE_ID,
                    "disk_id": disk_id,
                    "detected_by": "node_read",
                },
            )
            reported.raise_for_status()
        # Mantém o artefato até o controlador reconhecer o problema, para o
        # scrubbing poder repetir a notificação se a rede estiver indisponível.
        delete_chunk_from_disk(disk_id, chunk_id)
        raise HTTPException(status_code=410, detail="Réplica corrompida detectada e descartada.")

    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={"X-Chunk-Hash": actual_hash},
    )


@app.post("/chunks/{chunk_id}/replicate")
async def replicate_chunk_to_peer(chunk_id: str, cmd: ReplicateChunkCommand):
    """
    RF5 - Acionado pelo Controlador para copiar um bloco íntegro deste nó
    diretamente para outro Storage Node durante uma re-replicação.
    """
    data, expected_hash = read_chunk_from_disk(cmd.source_disk_id, chunk_id)
    hash_to_use = cmd.expected_hash or expected_hash

    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.put(
            f"{cmd.target_node_url}/chunks/{chunk_id}",
            content=data,
            headers={
                "X-Disk-Id": cmd.target_disk_id,
                "X-Expected-Hash": hash_to_use,
            },
        )
        resp.raise_for_status()

    log_event(
        NODE_ID,
        "CHUNK_REPLICATED_TO_PEER",
        target_id=chunk_id,
        target_node=cmd.target_node_id,
        target_disk=cmd.target_disk_id,
    )
    return {"status": "replicated", "chunk_id": chunk_id, "target_node": cmd.target_node_id}


@app.delete("/chunks/{chunk_id}")
def delete_chunk(chunk_id: str, disk_id: str):
    delete_chunk_from_disk(disk_id, chunk_id)
    log_event(NODE_ID, "CHUNK_DELETED", target_id=chunk_id, disk_id=disk_id)
    return {"status": "deleted"}
