"""
PESSOA 4: Interface de Linha de Comando (CLI) do Usuário.
Implementa: RF1, RF2, RF4 (divisão em chunks e verificação no cliente) e RF9 (criptografia AES-256-GCM).
"""
import json
import os
import uuid
from pathlib import Path
import httpx
import typer
from common.config import load_config
from common.crypto_hash import compute_sha256, encrypt_aes_gcm, decrypt_aes_gcm
from common.logger import log_event

app = typer.Typer(help="CLI do Sistema Distribuído de Armazenamento de Arquivos (UFS)")
CONTROLLER_URL = os.getenv("CONTROLLER_URL", "http://localhost:8000")


@app.command("put")
def put_file(local_path: str, remote_path: str, replication: int = typer.Option(None, "-n")):
    """
    RF1, RF3, RF4, RF9:
    1. Lê o arquivo local, calcula hash total, divide em blocos (chunks).
    2. Se criptografia estiver ativa no config.yaml, cifra cada bloco com AES-256-GCM.
    3. Pede alocação de nós ao Controlador (`POST /files/allocate`).
    4. Transfere cada bloco diretamente para os Storage Nodes indicados (`PUT /chunks/{id}`).
    """
    cfg = load_config()
    chunk_size = cfg.get("chunk_size_bytes", 4 * 1024 * 1024)
    enc_cfg = cfg.get("encryption", {})
    enc_enabled = bool(enc_cfg.get("enabled", False))
    key_hex = enc_cfg.get("key_hex", "")

    src = Path(local_path)
    if not src.exists():
        typer.secho(f"Arquivo local não encontrado: {local_path}", fg=typer.colors.RED)
        raise typer.Exit(1)

    raw_bytes = src.read_bytes()
    file_hash = compute_sha256(raw_bytes)

    chunks_payload = []
    chunks_spec = []
    for idx, offset in enumerate(range(0, max(1, len(raw_bytes)), chunk_size)):
        part = raw_bytes[offset : offset + chunk_size]
        if enc_enabled:
            part = encrypt_aes_gcm(part, key_hex)
        chunk_id = str(uuid.uuid4())
        c_hash = compute_sha256(part)
        chunks_payload.append((chunk_id, c_hash, part))
        chunks_spec.append(
            {
                "index": idx,
                "chunk_id": chunk_id,
                "size": len(part),
                "hash": c_hash,
            }
        )

    with httpx.Client(timeout=30.0) as client:
        alloc_resp = client.post(
            f"{CONTROLLER_URL}/files/allocate",
            json={
                "path": remote_path,
                "size": len(raw_bytes),
                "file_hash": file_hash,
                "encrypted": enc_enabled,
                "replication_factor": replication,
                "chunks": chunks_spec,
            },
        )
        if alloc_resp.status_code != 200:
            typer.secho(f"Erro ao alocar no controlador: {alloc_resp.text}", fg=typer.colors.RED)
            raise typer.Exit(1)

        alloc_data = alloc_resp.json()
        allocations = alloc_data["allocations"]

        for chunk_id, c_hash, data in chunks_payload:
            targets = allocations.get(chunk_id, [])
            for target in targets:
                resp = client.put(
                    f"{target['url']}/chunks/{chunk_id}",
                    content=data,
                    headers={
                        "X-Disk-Id": target["disk_id"],
                        "X-Expected-Hash": c_hash,
                    },
                )
                resp.raise_for_status()

    log_event("client", "FILE_UPLOADED", target_id=remote_path, chunks=len(chunks_payload))
    typer.secho(f"Arquivo '{remote_path}' enviado com sucesso ({len(chunks_payload)} blocos).", fg=typer.colors.GREEN)


@app.command("get")
def get_file(remote_path: str, local_output: str):
    """
    RF1, RF4, RF9:
    Consulta metadados no controlador, baixa cada bloco de uma réplica viva,
    verifica o SHA-256 (tenta outra réplica e reporta corrupção se falhar),
    decifra se necessário e reconstrói o arquivo.
    """
    cfg = load_config()
    key_hex = cfg.get("encryption", {}).get("key_hex", "")

    with httpx.Client(timeout=30.0) as client:
        meta_resp = client.get(f"{CONTROLLER_URL}/files/metadata", params={"path": remote_path})
        if meta_resp.status_code != 200:
            typer.secho(f"Erro ao obter metadados: {meta_resp.text}", fg=typer.colors.RED)
            raise typer.Exit(1)

        meta = meta_resp.json()
        encrypted = bool(meta.get("encrypted", False))
        assembled = bytearray()

        for chunk in sorted(meta.get("chunks", []), key=lambda c: c["index"]):
            chunk_id = chunk["chunk_id"]
            expected_hash = chunk["hash"]
            downloaded = None

            for rep in chunk.get("replicas", []):
                try:
                    r = client.get(
                        f"{rep['url']}/chunks/{chunk_id}",
                        params={"disk_id": rep["disk_id"]},
                    )
                    if r.status_code != 200:
                        continue
                    actual_hash = compute_sha256(r.content)
                    if actual_hash != expected_hash:
                        # Reporta corrupção ao controlador e tenta próxima réplica
                        client.post(
                            f"{CONTROLLER_URL}/cluster/report-corruption",
                            json={
                                "chunk_id": chunk_id,
                                "node_id": rep["node_id"],
                                "disk_id": rep["disk_id"],
                                "detected_by": "client_read",
                            },
                        )
                        continue
                    downloaded = r.content
                    break
                except Exception:
                    continue

            if downloaded is None:
                typer.secho(f"Falha crítica: nenhuma réplica íntegra disponível para o bloco {chunk_id}", fg=typer.colors.RED)
                raise typer.Exit(1)

            if encrypted:
                downloaded = decrypt_aes_gcm(downloaded, key_hex)
            assembled.extend(downloaded)

    Path(local_output).write_bytes(bytes(assembled))
    typer.secho(f"Arquivo baixado e verificado em '{local_output}'.", fg=typer.colors.GREEN)


@app.command("status")
def cluster_status():
    """RF11: Exibe o estado atual dos nós, discos e arquivos."""
    with httpx.Client(timeout=10.0) as client:
        r = client.get(f"{CONTROLLER_URL}/cluster/status")
        typer.echo(json.dumps(r.json(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    app()
