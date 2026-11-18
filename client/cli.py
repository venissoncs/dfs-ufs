"""
PESSOA 4: Interface de Linha de Comando (CLI) do Usuário.
Implementa: RF1, RF2, RF4 (divisão em chunks e verificação no cliente) e RF9 (criptografia AES-256-GCM).
"""
import json
import os
import time
import uuid
from pathlib import Path
from typing import Optional

import httpx
import typer

from common.config import load_config
from common.crypto_hash import compute_sha256, decrypt_aes_gcm, encrypt_aes_gcm
from common.logger import log_event

app = typer.Typer(help="CLI do Sistema Distribuído de Armazenamento de Arquivos (DComp Drive - UFS)")
CONTROLLER_URL = os.getenv("CONTROLLER_URL", "http://localhost:8000").rstrip("/")


def _handle_http_error(resp: httpx.Response, context: str) -> None:
    try:
        detail = resp.json().get("detail", resp.text)
    except Exception:
        detail = resp.text
    typer.secho(f"Erro ({context}) [HTTP {resp.status_code}]: {detail}", fg=typer.colors.RED)
    raise typer.Exit(1)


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


@app.command("ls")
def list_dir(
    path: str = typer.Argument("/", help="Diretório a listar (padrão: '/')"),
    json_output: bool = typer.Option(False, "--json", help="Exibe saída bruta em JSON"),
):
    """RF1: Lista diretórios e arquivos contidos em `path`."""
    with httpx.Client(timeout=10.0) as client:
        r = client.get(f"{CONTROLLER_URL}/dirs", params={"path": path})
        if r.status_code != 200:
            _handle_http_error(r, "listar diretório")

        data = r.json()
        if json_output:
            typer.echo(json.dumps(data, indent=2, ensure_ascii=False))
            return

        typer.secho(f"Conteúdo de {data['path']}:", bold=True)
        dirs = data.get("directories", [])
        files = data.get("files", [])

        if not dirs and not files:
            typer.echo("  (vazio)")
            return

        for d in dirs:
            typer.secho(f"  [DIR]  {d['name']}/", fg=typer.colors.CYAN)
        for f in files:
            enc_tag = " [ENC]" if f.get("encrypted") else ""
            typer.echo(
                f"  [FILE] {f['name']}  ({f['size']} B | N={f['replication_factor']} | {f['state']}{enc_tag})"
            )


@app.command("mkdir")
def make_dir(path: str = typer.Argument(..., help="Caminho do diretório a criar")):
    """RF1: Cria um diretório (e diretórios intermediários, se necessário)."""
    with httpx.Client(timeout=10.0) as client:
        r = client.post(f"{CONTROLLER_URL}/dirs", json={"path": path})
        if r.status_code != 200:
            _handle_http_error(r, "criar diretório")

        created_path = r.json().get("path", path)
        log_event("client", "DIRECTORY_CREATED", target_id=created_path)
        typer.secho(f"Diretório '{created_path}' criado.", fg=typer.colors.GREEN)


@app.command("rmdir")
def remove_dir(
    path: str = typer.Argument(..., help="Caminho do diretório a remover"),
    recursive: bool = typer.Option(False, "-r", "--recursive", help="Remove subdiretórios e arquivos recursivamente"),
):
    """RF1: Remove um diretório."""
    with httpx.Client(timeout=15.0) as client:
        r = client.delete(
            f"{CONTROLLER_URL}/dirs",
            params={"path": path, "recursive": recursive},
        )
        if r.status_code != 200:
            _handle_http_error(r, "remover diretório")

        removed_path = r.json().get("path", path)
        log_event("client", "DIRECTORY_REMOVED", target_id=removed_path, recursive=recursive)
        typer.secho(f"Diretório '{removed_path}' removido.", fg=typer.colors.GREEN)


@app.command("stat")
def file_stat(
    path: str = typer.Argument(..., help="Caminho do arquivo no DFS"),
    json_output: bool = typer.Option(False, "--json", help="Exibe saída completa em JSON"),
):
    """RF1: Consulta metadados completos, estado de replicação e localização das réplicas."""
    with httpx.Client(timeout=10.0) as client:
        r = client.get(
            f"{CONTROLLER_URL}/files/metadata",
            params={"path": path, "include_writing": True},
        )
        if r.status_code != 200:
            _handle_http_error(r, "consultar metadados (stat)")

        meta = r.json()
        if json_output:
            typer.echo(json.dumps(meta, indent=2, ensure_ascii=False))
            return

        typer.secho(f"Arquivo:     {meta['path']}", bold=True)
        typer.echo(f"ID:          {meta['file_id']}")
        typer.echo(f"Estado:      {meta['state']}")
        typer.echo(f"Tamanho:     {meta['size']} bytes")
        typer.echo(f"SHA-256:     {meta['file_hash']}")
        typer.echo(f"Criptografia:{'Sim (AES-256-GCM)' if meta['encrypted'] else 'Não'}")
        typer.echo(f"Replicação:  N={meta['replication_factor']} | Blocos: {meta['chunks_count']}")
        typer.echo(f"Criado em:   {meta['created_at']}")
        typer.echo(f"Atualizado:  {meta['updated_at']}")
        typer.echo("Blocos e Réplicas:")
        for ch in meta.get("chunks", []):
            locs = [
                f"{rep['node_id']}:{rep['disk_id']} ({rep['node_state']})"
                for rep in ch.get("replicas", [])
            ]
            typer.echo(
                f"  - Bloco #{ch['index']} [{ch['chunk_id'][:8]}...] ({ch['size']} B, {ch['live_replicas_count']} réplicas): "
                + (", ".join(locs) if locs else "NENHUMA RÉPLICA ATIVA")
            )

@app.command("rm")
def remove_file(path: str = typer.Argument(..., help="Caminho do arquivo a remover")):
    """RF1: Remove um arquivo e suas réplicas nos Storage Nodes."""
    with httpx.Client(timeout=15.0) as client:
        r = client.delete(f"{CONTROLLER_URL}/files", params={"path": path})
        if r.status_code != 200:
            _handle_http_error(r, "remover arquivo")

        data = r.json()
        log_event("client", "FILE_DELETED", target_id=data.get("path", path))
        typer.secho(
            f"Arquivo '{data.get('path', path)}' removido ({data.get('deleted_replicas', 0)} réplicas limpas).",
            fg=typer.colors.GREEN,
        )


@app.command("mv")
def move_or_rename(
    old_path: str = typer.Argument(..., help="Caminho atual do arquivo ou diretório"),
    new_path: str = typer.Argument(..., help="Novo caminho de destino"),
):
    """RF1: Renomeia ou move um arquivo ou diretório."""
    with httpx.Client(timeout=10.0) as client:
        r = client.post(
            f"{CONTROLLER_URL}/files/rename",
            json={"old_path": old_path, "new_path": new_path},
        )
        if r.status_code != 200:
            _handle_http_error(r, "mover/renomear")

        data = r.json()
        log_event("client", "PATH_RENAMED", target_id=old_path, new_path=new_path)
        typer.secho(
            f"Movido com sucesso: '{data.get('old_path', old_path)}' -> '{data.get('new_path', new_path)}'.",
            fg=typer.colors.GREEN,
        )


@app.command("drain")
def drain_node(
    node_id: str = typer.Argument(..., help="ID do Storage Node a esvaziar (ex: node-1)"),
    watch: bool = typer.Option(False, "--watch", "-w", help="Aguarda e exibe o progresso até zerar as réplicas do nó"),
):
    """RF7: Inicia o esvaziamento (drain) planejado de um nó antes de retirá-lo do cluster."""
    with httpx.Client(timeout=10.0) as client:
        r = client.post(f"{CONTROLLER_URL}/cluster/drain/{node_id}")
        if r.status_code != 200:
            _handle_http_error(r, f"drain do nó {node_id}")

        data = r.json()
        log_event("client", "NODE_DRAIN_REQUESTED", target_id=node_id)
        typer.secho(f"Drain iniciado para '{node_id}': {json.dumps(data, ensure_ascii=False)}", fg=typer.colors.YELLOW)

        if watch:
            while True:
                time.sleep(2.0)
                st = client.get(f"{CONTROLLER_URL}/cluster/drain/{node_id}")
                if st.status_code != 200:
                    _handle_http_error(st, f"status do drain de {node_id}")
                info = st.json()
                remaining = info.get("remaining_replicas", info.get("active_replicas", 0))
                typer.echo(f"  [{node_id}] estado={info.get('state')} | réplicas restantes={remaining}")
                if remaining == 0:
                    typer.secho(f"Nó '{node_id}' completamente esvaziado e pronto para remoção.", fg=typer.colors.GREEN)
                    break

@app.command("status")
def cluster_status():
    """RF11: Exibe o estado atual dos nós, discos e arquivos."""
    with httpx.Client(timeout=10.0) as client:
        r = client.get(f"{CONTROLLER_URL}/cluster/status")
        if r.status_code != 200:
            _handle_http_error(r, "status do cluster")
        typer.echo(json.dumps(r.json(), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    app()