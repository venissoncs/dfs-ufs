"""
Painel Web Visual do Sistema Distribuído de Armazenamento de Arquivos.
Inclui os 5 diferenciais de demonstração em tela única (100vh zero-scroll):
1. Chave Liga/Desliga de Criptografia AES-256-GCM;
2. Seletor de Política de Alocação (Mais Espaço Livre vs. Aleatória);
3. Botão "Verificar Integridade Agora (Scrubbing)" que varre todos os discos imediatamente;
4. Simulação de Falha de 1 Disco Isolado (sem derrubar a máquina inteira);
5. Botão "Restaurar Demonstração" no cabeçalho para resetar o ambiente com 1 clique.
"""
from datetime import datetime, timezone
import json
from pathlib import Path
import urllib.parse
import uuid
import yaml

from fastapi import APIRouter, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, Response
import httpx
from pydantic import BaseModel

from common.config import load_config, set_runtime_override
from common.crypto_hash import compute_sha256, decrypt_aes_gcm, encrypt_aes_gcm
from common.logger import log_event
from common.schemas import AllocateFileRequest, ChunkSpec
from controller.database import get_connection
from controller.failure_manager import refresh_file_states, request_repair_scan
from controller.metadata_routes import allocate_file, get_file_metadata

router = APIRouter(tags=["Web Dashboard"])


class RuntimeSettingsUpdate(BaseModel):
    encryption_enabled: bool
    placement_policy: str  # "most_free_space" ou "random"


@router.get("/dashboard/settings")
def dashboard_get_settings():
    cfg = load_config()
    return {
        "encryption_enabled": bool(cfg.get("encryption", {}).get("enabled", False)),
        "placement_policy": str(cfg.get("storage", {}).get("placement_policy", "most_free_space")),
        "replication_factor": int(cfg.get("replication_factor", 3)),
        "write_quorum": int(cfg.get("write_quorum", 2)),
    }


@router.post("/dashboard/settings")
def dashboard_update_settings(
    req: RuntimeSettingsUpdate = None,
    encryption_enabled: bool = Query(None),
    placement_policy: str = Query(None),
):
    """Atualiza em memória e no config.yaml para ligar/desligar AES-256-GCM ou mudar a política de alocação."""
    import os
    curr = load_config()
    enc_val = (
        bool(encryption_enabled)
        if encryption_enabled is not None
        else bool(req.encryption_enabled)
        if req is not None
        else bool(curr.get("encryption", {}).get("enabled", False))
    )
    raw_pol = (
        placement_policy
        if placement_policy is not None
        else req.placement_policy
        if req is not None
        else str(curr.get("storage", {}).get("placement_policy", "most_free_space"))
    )
    policy = raw_pol if raw_pol in ("most_free_space", "random") else "most_free_space"
    set_runtime_override(encryption_enabled=enc_val, placement_policy=policy)

    try:
        config_path = Path(os.getenv("DFS_CONFIG_PATH", str(Path(__file__).resolve().parent.parent / "config.yaml")))
        cfg = load_config()
        cfg.setdefault("encryption", {})["enabled"] = enc_val
        cfg.setdefault("storage", {})["placement_policy"] = policy
        config_path.write_text(yaml.safe_dump(cfg, sort_keys=False, allow_unicode=True), encoding="utf-8")
    except Exception:
        pass

    log_event(
        "controller",
        "SETTINGS_UPDATED",
        encryption_enabled=enc_val,
        placement_policy=policy,
    )
    return {"status": "updated", "encryption_enabled": enc_val, "placement_policy": policy}


@router.post("/dashboard/scrub-now")
async def dashboard_scrub_now():
    """
    Dispara uma verificação imediata de integridade (Scrubbing) em todos os blocos ativos
    de todos os nós vivos, detectando corrupções e acionando o reparo na hora.
    """
    conn = get_connection()
    try:
        rows = conn.execute(
            """
            SELECT r.chunk_id, r.node_id, r.disk_id, n.url, c.hash
            FROM chunk_replicas r
            JOIN storage_nodes n ON n.node_id = r.node_id
            JOIN chunks c ON c.chunk_id = r.chunk_id
            WHERE r.status = 'ACTIVE' AND n.state = 'VIVO'
            """
        ).fetchall()
        replicas = [dict(r) for r in rows]
    finally:
        conn.close()

    checked = 0
    corrupted = []
    async with httpx.AsyncClient(timeout=10.0) as client:
        for rep in replicas:
            checked += 1
            try:
                r = await client.get(
                    f"{rep['url']}/chunks/{rep['chunk_id']}",
                    params={"disk_id": rep["disk_id"]},
                )
                if r.status_code == 410:
                    corrupted.append(f"{rep['node_id']}/{rep['disk_id']} ({rep['chunk_id'][:8]})")
                elif r.status_code == 200:
                    if compute_sha256(r.content) != rep["hash"]:
                        corrupted.append(f"{rep['node_id']}/{rep['disk_id']} ({rep['chunk_id'][:8]})")
            except Exception:
                pass

    log_event(
        "controller",
        "MANUAL_SCRUBBING_FINISHED",
        checked_replicas=checked,
        corrupted_found=len(corrupted),
    )
    request_repair_scan()
    return {
        "status": "scrubbed",
        "checked_replicas": checked,
        "corrupted_found": len(corrupted),
        "corrupted_details": corrupted,
    }


@router.post("/dashboard/simulate-disk-failure")
def dashboard_simulate_disk_failure(
    node_id: str = Query(...),
    disk_id: str = Query(...),
):
    """
    Simula a falha isolada de 1 disco específico (`disk1` ou `disk2`) sem derrubar a máquina:
    remove as réplicas daquele disco do catálogo, registra `DISK_FAILED` e acorda a re-replicação.
    """
    conn = get_connection()
    try:
        with conn:
            cur = conn.execute(
                "DELETE FROM chunk_replicas WHERE node_id = ? AND disk_id = ?",
                (node_id, disk_id),
            )
            lost_count = cur.rowcount
            conn.execute(
                "DELETE FROM node_disks WHERE node_id = ? AND disk_id = ?",
                (node_id, disk_id),
            )
        refresh_file_states(conn)
    finally:
        conn.close()

    # Apaga os arquivos físicos daquele disco local para simular perda do disco
    repo_dir = Path(__file__).resolve().parent.parent
    disk_folder = repo_dir / "runtime_data" / f"{node_id}_{disk_id}"
    if disk_folder.exists():
        for f in disk_folder.glob("*.chunk"):
            f.unlink(missing_ok=True)
        for f in disk_folder.glob("*.sha256"):
            f.unlink(missing_ok=True)

    log_event(
        "controller",
        "DISK_FAILED",
        target_id=f"{node_id}/{disk_id}",
        level="ERROR",
        node_id=node_id,
        disk_id=disk_id,
        affected_replicas=lost_count,
    )
    request_repair_scan()
    return {
        "status": "disk_failed",
        "node_id": node_id,
        "disk_id": disk_id,
        "affected_replicas": lost_count,
    }


@router.post("/dashboard/reset-demo")
def dashboard_reset_demo():
    """
    Restaura o cenário inicial de demonstração com 1 clique chamando prepare_presentation.main().
    """
    from prepare_presentation import main as run_prepare
    run_prepare()
    log_event("controller", "DEMO_ENVIRONMENT_RESET", target_id="/apresentacao")
    return {"status": "reset_complete"}


@router.get("/dashboard/logs")
def dashboard_recent_logs(limit: int = Query(35, ge=5, le=200)):
    """Retorna os últimos eventos estruturados (JSON) do controlador e dos nós."""
    repo_dir = Path(__file__).resolve().parent.parent
    data_dir = repo_dir / "runtime_data"
    events = []
    if data_dir.exists():
        for log_file in sorted(data_dir.glob("*.log")):
            try:
                lines = log_file.read_text(encoding="utf-8", errors="ignore").splitlines()[-limit:]
                for line in lines:
                    line = line.strip()
                    if line.startswith("{") and line.endswith("}"):
                        try:
                            obj = json.loads(line)
                            if "timestamp" in obj and "event" in obj:
                                events.append(obj)
                        except Exception:
                            pass
            except Exception:
                pass
    events.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
    return {"events": events[:limit]}


@router.post("/dashboard/upload")
async def dashboard_upload_file(
    request: Request,
    x_filename: str = Header(..., alias="X-Filename"),
    x_remote_dir: str = Header("/", alias="X-Remote-Dir"),
    x_replication: int = Header(3, alias="X-Replication"),
):
    """Envia um arquivo diretamente pela Interface Web."""
    cfg = load_config()
    chunk_size = int(cfg.get("chunk_size_bytes", 4 * 1024 * 1024))
    enc_cfg = cfg.get("encryption", {})
    enc_enabled = bool(enc_cfg.get("enabled", False))
    key_hex = enc_cfg.get("key_hex", "")

    raw_bytes = await request.body()
    file_hash = compute_sha256(raw_bytes)
    decoded_name = urllib.parse.unquote(x_filename)
    clean_dir = "/" if x_remote_dir.strip() == "/" else "/" + x_remote_dir.strip().strip("/")
    remote_path = f"{'' if clean_dir == '/' else clean_dir}/{decoded_name}"

    chunks_payload = []
    chunks_spec = []
    for idx, offset in enumerate(range(0, max(1, len(raw_bytes)), chunk_size)):
        part = raw_bytes[offset : offset + chunk_size]
        if enc_enabled:
            part = encrypt_aes_gcm(part, key_hex)
        cid = str(uuid.uuid4())
        chash = compute_sha256(part)
        chunks_payload.append((cid, chash, part))
        chunks_spec.append(ChunkSpec(index=idx, chunk_id=cid, size=len(part), hash=chash))

    alloc_res = allocate_file(
        AllocateFileRequest(
            path=remote_path,
            size=len(raw_bytes),
            file_hash=file_hash,
            encrypted=enc_enabled,
            replication_factor=x_replication,
            chunks=chunks_spec,
        )
    )

    async with httpx.AsyncClient(timeout=30.0) as client:
        for cid, chash, data in chunks_payload:
            targets = alloc_res.allocations.get(cid, [])
            for t in targets:
                resp = await client.put(
                    f"{t.url}/chunks/{cid}",
                    content=data,
                    headers={"X-Disk-Id": t.disk_id, "X-Expected-Hash": chash},
                )
                resp.raise_for_status()

    return {"status": "uploaded", "path": remote_path, "chunks": len(chunks_payload), "encrypted": enc_enabled}


@router.get("/dashboard/download")
async def dashboard_download_file(path: str = Query(..., description="Caminho do arquivo no DFS")):
    """Baixa um arquivo pelo navegador validando o SHA-256 de cada bloco e fazendo fallback automático."""
    cfg = load_config()
    key_hex = cfg.get("encryption", {}).get("key_hex", "")
    meta = get_file_metadata(path=path, include_writing=False)
    encrypted = bool(meta.get("encrypted", False))
    assembled = bytearray()

    async with httpx.AsyncClient(timeout=30.0) as client:
        for chunk in sorted(meta.get("chunks", []), key=lambda c: c["index"]):
            chunk_id = chunk["chunk_id"]
            expected_hash = chunk["hash"]
            downloaded = None

            for rep in chunk.get("replicas", []):
                try:
                    r = await client.get(
                        f"{rep['url']}/chunks/{chunk_id}",
                        params={"disk_id": rep["disk_id"]},
                    )
                    if r.status_code != 200:
                        continue
                    actual_hash = compute_sha256(r.content)
                    if actual_hash != expected_hash:
                        await client.post(
                            "http://127.0.0.1:8000/cluster/report-corruption",
                            json={
                                "chunk_id": chunk_id,
                                "node_id": rep["node_id"],
                                "disk_id": rep["disk_id"],
                                "detected_by": "web_download",
                            },
                        )
                        continue
                    downloaded = r.content
                    break
                except Exception:
                    continue

            if downloaded is None:
                raise HTTPException(
                    status_code=503,
                    detail=f"Nenhuma réplica íntegra disponível para o bloco {chunk_id}.",
                )

            if encrypted:
                downloaded = decrypt_aes_gcm(downloaded, key_hex)
            assembled.extend(downloaded)

    filename = path.rstrip("/").split("/")[-1] or "arquivo.bin"
    return Response(
        content=bytes(assembled),
        media_type="application/octet-stream",
        headers={
            "Content-Disposition": f"attachment; filename*=UTF-8''{urllib.parse.quote(filename)}"
        },
    )


@router.post("/dashboard/undrain/{node_id}")
def dashboard_undrain_node(node_id: str):
    """Reativa um nó que estava em estado ESVAZIANDO ou MORTO de volta para VIVO."""
    now = datetime.now(timezone.utc).isoformat()
    conn = get_connection()
    try:
        row = conn.execute(
            "SELECT state FROM storage_nodes WHERE node_id = ?", (node_id,)
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Nó '{node_id}' não encontrado.")
        with conn:
            conn.execute(
                "UPDATE storage_nodes SET state = 'VIVO', last_heartbeat = ? WHERE node_id = ?",
                (now, node_id),
            )
    finally:
        conn.close()

    log_event("controller", "NODE_REACTIVATED", target_id=node_id)
    request_repair_scan()
    return {"status": "reactivated", "node_id": node_id, "state": "VIVO"}


@router.post("/dashboard/simulate-node-failure/{node_id}")
def dashboard_simulate_node_failure(node_id: str):
    """Declara o nó como MORTO imediatamente e acorda o agendador de re-replicação."""
    conn = get_connection()
    try:
        row = conn.execute(
            "SELECT state FROM storage_nodes WHERE node_id = ?", (node_id,)
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Nó '{node_id}' não encontrado.")
        with conn:
            conn.execute(
                "UPDATE storage_nodes SET state = 'MORTO' WHERE node_id = ?",
                (node_id,),
            )
    finally:
        conn.close()

    log_event("controller", "NODE_DECLARED_DEAD", target_id=node_id, level="ERROR", reason="demo_simulation")
    request_repair_scan()
    return {"status": "dead", "node_id": node_id}


@router.post("/dashboard/simulate-corruption")
def dashboard_simulate_corruption(
    chunk_id: str = Query(...),
    node_id: str = Query(...),
    disk_id: str = Query(...),
):
    """Adultera os bytes do arquivo `.chunk` diretamente no disco local para demonstração."""
    repo_dir = Path(__file__).resolve().parent.parent
    candidate_paths = [
        repo_dir / "runtime_data" / f"{node_id}_{disk_id}" / f"{chunk_id}.chunk",
        Path("/data") / disk_id / f"{chunk_id}.chunk",
    ]
    for p in candidate_paths:
        if p.exists():
            p.write_bytes(b"DADOS_CORROMPIDOS_PARA_DEMONSTRACAO_NO_PAINEL")
            log_event(
                "controller",
                "DEMO_CORRUPTION_INJECTED",
                target_id=chunk_id,
                level="WARNING",
                node_id=node_id,
                disk_id=disk_id,
            )
            return {
                "status": "corrupted",
                "chunk_id": chunk_id,
                "node_id": node_id,
                "disk_id": disk_id,
                "message": f"Disco {disk_id} da Máquina {node_id} foi corrompido! Clique em 'Verificar Integridade Agora' no topo ou em 'Baixar' para ver o reparo imediato.",
            }
    raise HTTPException(
        status_code=404,
        detail=f"Arquivo físico do bloco {chunk_id} em {node_id}/{disk_id} não localizado neste host.",
    )


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>DFS-UFS • Central de Armazenamento Distribuído</title>
  <style>
    :root {
      --bg-0: #070d19;
      --bg-1: #0f172a;
      --card: #162033;
      --card-inner: #0b1322;
      --border: #2a3958;
      --border-hi: #38bdf8;
      --text: #f8fafc;
      --muted: #94a3b8;
      --blue: #38bdf8;
      --indigo: #818cf8;
      --green: #34d399;
      --amber: #fbbf24;
      --red: #f87171;
      --purple: #c084fc;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body {
      min-height: 100vh;
      width: 100%;
      background:
        radial-gradient(circle at 12% 0%, rgba(56, 189, 248, 0.11), transparent 40%),
        radial-gradient(circle at 88% 8%, rgba(129, 140, 248, 0.10), transparent 42%),
        linear-gradient(160deg, var(--bg-0) 0%, var(--bg-1) 100%);
      color: var(--text);
      font-family: 'Segoe UI', Inter, system-ui, -apple-system, sans-serif;
      font-size: clamp(14px, 0.85vw + 4px, 18px);
      line-height: 1.5;
    }
    .viewport {
      width: 100%;
      max-width: 100%;
      margin: 0;
      padding: clamp(14px, 1.4vw, 28px) clamp(16px, 2vw, 40px) 42px;
      display: flex;
      flex-direction: column;
      gap: clamp(14px, 1.3vw, 24px);
    }

    /* Cabeçalho + Controles Globais */
    .topbar {
      display: flex; justify-content: space-between; align-items: center; gap: 16px; flex-wrap: wrap;
      padding: 18px 22px; border-radius: 14px;
      background: #131c31; border: 1px solid var(--border);
      box-shadow: 0 10px 28px rgba(0,0,0,0.3);
    }
    .brand { display: flex; align-items: center; gap: 14px; }
    .brand-icon {
      width: 46px; height: 46px; border-radius: 12px;
      background: linear-gradient(135deg, #0284c7, #6366f1);
      display: flex; align-items: center; justify-content: center; font-size: 1.45rem;
      box-shadow: 0 4px 14px rgba(56, 189, 248, 0.3);
    }
    .brand h1 { font-size: 1.35rem; font-weight: 800; color: #fff; }
    .brand p { font-size: 0.9rem; color: var(--muted); margin-top: 2px; }

    .controls-bar {
      display: flex; gap: 10px; align-items: center; flex-wrap: wrap;
    }
    .ctrl-pill {
      background: var(--card-inner); border: 1px solid var(--border); border-radius: 10px;
      padding: 7px 14px; font-size: 0.88rem; font-weight: 600; display: inline-flex; align-items: center; gap: 8px;
    }
    .ctrl-select {
      background: #1e293b; color: #fff; border: 1px solid var(--border); border-radius: 7px;
      padding: 5px 10px; font-size: 0.86rem; font-weight: 600; cursor: pointer;
    }

    /* 4 Resumos Responsivos */
    .kpi-grid {
      display: grid;
      grid-template-columns: repeat(4, minmax(0, 1fr));
      gap: clamp(12px, 1.2vw, 22px);
    }
    @media (max-width: 1100px) { .kpi-grid { grid-template-columns: repeat(2, 1fr); } }
    @media (max-width: 640px) { .kpi-grid { grid-template-columns: 1fr; } }

    .kpi-card {
      background: var(--card); border: 1px solid var(--border); border-radius: 14px;
      padding: clamp(14px, 1.1vw, 22px) clamp(16px, 1.3vw, 24px);
      display: flex; align-items: center; gap: 16px;
      box-shadow: 0 6px 20px rgba(0,0,0,0.22);
    }
    .kpi-icon {
      width: 48px; height: 48px; border-radius: 12px; background: var(--card-inner);
      border: 1px solid var(--border); display: flex; align-items: center; justify-content: center; font-size: 1.45rem; flex-shrink: 0;
    }
    .kpi-title { font-size: 0.82rem; color: var(--muted); font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; }
    .kpi-val { font-size: clamp(1.25rem, 1.35vw, 1.7rem); font-weight: 800; color: #fff; margin-top: 2px; }
    .kpi-sub { font-size: 0.83rem; color: var(--muted); margin-top: 3px; }

    /* Cards Principais */
    .card {
      background: var(--card); border: 1px solid var(--border); border-radius: 14px;
      padding: clamp(16px, 1.3vw, 26px); display: flex; flex-direction: column;
      box-shadow: 0 8px 24px rgba(0,0,0,0.24);
      min-width: 0;
    }
    .section-header {
      display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 10px; margin-bottom: 14px;
    }
    .section-title { font-size: 1.12rem; font-weight: 800; color: #fff; display: flex; align-items: center; gap: 8px; }
    .section-hint { font-size: 0.85rem; color: var(--muted); }

    /* 5 Máquinas Responsivas */
    .nodes-grid {
      display: grid;
      grid-template-columns: repeat(5, minmax(0, 1fr));
      gap: clamp(12px, 1.1vw, 20px);
    }
    @media (max-width: 1400px) { .nodes-grid { grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); } }
    .node-box {
      background: var(--card-inner); border: 1px solid var(--border); border-radius: 12px;
      padding: 15px 16px; display: flex; flex-direction: column; justify-content: space-between; gap: 12px;
      transition: all 0.2s ease;
    }
    .node-box.highlight-node {
      border-color: var(--blue);
      background: rgba(14, 32, 62, 0.96);
      box-shadow: 0 0 0 2px var(--blue), 0 8px 22px rgba(56, 189, 248, 0.25);
    }

    /* Status Badges amigáveis */
    .badge {
      display: inline-flex; align-items: center; gap: 6px;
      padding: 4px 11px; border-radius: 999px; font-size: 0.78rem; font-weight: 700;
    }
    .dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; }
    .badge-VIVO, .badge-INTEGRO { background: rgba(52,211,153,0.16); color: var(--green); border: 1px solid rgba(52,211,153,0.45); }
    .badge-VIVO .dot, .badge-INTEGRO .dot { background: var(--green); box-shadow: 0 0 6px var(--green); }
    .badge-SUSPEITO, .badge-SUB_REPLICADO { background: rgba(251,191,36,0.16); color: var(--amber); border: 1px solid rgba(251,191,36,0.45); }
    .badge-SUSPEITO .dot, .badge-SUB_REPLICADO .dot { background: var(--amber); }
    .badge-EM_RECUPERACAO { background: rgba(56,189,248,0.16); color: var(--blue); border: 1px solid rgba(56,189,248,0.45); }
    .badge-EM_RECUPERACAO .dot { background: var(--blue); }
    .badge-ESVAZIANDO { background: rgba(192,132,252,0.16); color: var(--purple); border: 1px solid rgba(192,132,252,0.45); }
    .badge-ESVAZIANDO .dot { background: var(--purple); }
    .badge-MORTO { background: rgba(248,113,113,0.16); color: var(--red); border: 1px solid rgba(248,113,113,0.45); }
    .badge-MORTO .dot { background: var(--red); }

    .bar-bg { width: 100%; height: 8px; background: #1e293b; border-radius: 99px; overflow: hidden; margin-top: 5px; }
    .bar-fill { height: 100%; background: linear-gradient(90deg, #0284c7, #38bdf8); border-radius: 99px; transition: width 0.3s; }

    /* Botões claros e legíveis */
    .btn {
      cursor: pointer; border: 1px solid var(--border); border-radius: 8px;
      padding: 7px 14px; font-size: 0.85rem; font-weight: 600; color: var(--text);
      background: #24324d; text-decoration: none;
      display: inline-flex; align-items: center; gap: 6px; justify-content: center;
      transition: filter 0.15s, transform 0.1s;
    }
    .btn:hover { filter: brightness(1.15); transform: translateY(-1px); }
    .btn-drain { background: #5b21b6; border-color: #7c3aed; color: #f3e8ff; }
    .btn-undrain { width: 100%; background: #059669; border-color: #34d399; color: #fff; padding: 8px 12px; }
    .btn-primary { background: #0284c7; border-color: #38bdf8; color: #fff; }
    .btn-success { background: rgba(16,185,129,0.22); border-color: rgba(52,211,153,0.5); color: #6ee7b7; }
    .btn-warn { background: rgba(245,158,11,0.2); border-color: rgba(251,191,36,0.5); color: #fcd34d; }
    .btn-danger { background: rgba(239,68,68,0.2); border-color: rgba(239,68,68,0.5); color: #fca5a5; }
    .btn-disk-fail {
      background: rgba(248,113,113,0.15); border: 1px solid rgba(248,113,113,0.4);
      color: #fca5a5; border-radius: 6px; padding: 2px 8px; font-size: 0.75rem; font-weight: 600; cursor: pointer;
    }
    .btn-disk-fail:hover { background: rgba(248,113,113,0.32); }

    /* Seções Retráteis (Collapsible Cards) e Gaveta Fixa de Atividades */
    .card.collapsed > .card-body {
      display: none !important;
    }
    .card.collapsed > .section-header {
      margin-bottom: 0 !important;
    }
    .collapse-btn {
      background: rgba(56, 189, 248, 0.12);
      border: 1px solid rgba(56, 189, 248, 0.35);
      color: var(--blue);
      border-radius: 7px;
      padding: 4px 10px;
      font-size: 0.78rem;
      font-weight: 700;
      cursor: pointer;
      display: inline-flex;
      align-items: center;
      gap: 5px;
    }
    .collapse-btn:hover { background: rgba(56, 189, 248, 0.24); }

    /* Gaveta Retrátil Fixa no Rodapé para o Registro de Atividades */
    .viewport {
      padding-bottom: 90px; /* espaço para a barra retrátil fixa */
    }
    .events-drawer {
      position: fixed;
      bottom: 0;
      left: 0;
      right: 0;
      z-index: 900;
      background: rgba(13, 21, 38, 0.97);
      border-top: 2px solid var(--blue);
      box-shadow: 0 -10px 30px rgba(0, 0, 0, 0.65);
      backdrop-filter: blur(12px);
      transition: all 0.25s ease;
    }
    .events-drawer-bar {
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 10px clamp(16px, 2vw, 40px);
      cursor: pointer;
      gap: 14px;
    }
    .events-drawer-bar:hover {
      background: rgba(30, 41, 59, 0.55);
    }
    .events-preview {
      flex: 1;
      font-size: 0.88rem;
      color: #e2e8f0;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
      background: rgba(7, 13, 25, 0.8);
      border: 1px solid var(--border);
      padding: 5px 12px;
      border-radius: 8px;
    }
    .events-drawer-body {
      max-height: 320px;
      overflow-y: auto;
      padding: 12px clamp(16px, 2vw, 40px) 18px;
      border-top: 1px solid var(--border);
    }
    .events-drawer.collapsed .events-drawer-body {
      display: none;
    }

    /* Seção Principal em 2 Colunas Amplas */
    .workspace-grid {
      display: grid;
      grid-template-columns: minmax(0, 1.25fr) minmax(0, 1fr);
      gap: clamp(14px, 1.3vw, 24px);
      align-items: start;
    }
    @media (max-width: 1100px) {
      .workspace-grid {
        grid-template-columns: 1fr;
      }
    }

    .breadcrumb {
      display: inline-flex; align-items: center; gap: 6px; flex-wrap: wrap;
      background: var(--card-inner); border: 1px solid var(--border); border-radius: 8px; padding: 5px 12px;
    }
    .crumb { color: var(--blue); cursor: pointer; font-size: 0.9rem; font-weight: 700; }
    .crumb:hover { text-decoration: underline; }

    table { width: 100%; border-collapse: collapse; font-size: 0.92rem; margin-top: 6px; }
    th, td { padding: 12px 10px; text-align: left; border-bottom: 1px solid rgba(51, 65, 85, 0.5); }
    th { font-size: 0.78rem; text-transform: uppercase; color: var(--muted); letter-spacing: 0.04em; background: #131c30; }
    tbody tr { cursor: pointer; transition: background 0.12s; }
    tbody tr:hover { background: rgba(56, 189, 248, 0.08); }
    tbody tr.selected-row { background: rgba(56, 189, 248, 0.18); border-left: 4px solid var(--blue); }

    code { background: #070d19; padding: 2px 7px; border-radius: 5px; color: var(--blue); font-size: 0.84rem; font-family: ui-monospace, SFMono-Regular, Consolas, monospace; }
    .chunk-box { background: var(--card-inner); border: 1px solid var(--border); border-radius: 10px; padding: 14px 16px; margin-bottom: 12px; }
    .rep-row {
      display: flex; justify-content: space-between; align-items: center;
      background: #162238; border: 1px solid #2d3f5e; border-radius: 8px;
      padding: 8px 12px; font-size: 0.86rem; margin-top: 8px;
    }

    /* Matriz 5x2 ampla e bem legível */
    .matrix-grid { display: grid; grid-template-columns: repeat(5, 1fr); gap: 8px; margin-top: 10px; }
    .matrix-cell { background: #0d1627; border: 1px solid var(--border); border-radius: 9px; padding: 8px 6px; text-align: center; font-size: 0.8rem; }
    .matrix-disk { margin-top: 6px; padding: 6px 4px; border-radius: 6px; background: #162038; color: var(--muted); font-size: 0.76rem; }
    .matrix-disk.active { background: rgba(52, 211, 153, 0.25); border: 1px solid var(--green); color: #fff; font-weight: 700; }

    /* Feed de Atividades Humanizado em 2 Colunas no Rodapé */
    .feed-grid {
      display: grid; grid-template-columns: repeat(auto-fit, minmax(420px, 1fr)); gap: 10px;
      max-height: 320px; overflow-y: auto; padding-right: 6px;
    }
    .feed-item {
      background: var(--card-inner); border: 1px solid var(--border); border-radius: 9px;
      padding: 10px 14px; font-size: 0.86rem; display: flex; gap: 10px; align-items: flex-start;
    }
    .feed-time { color: var(--muted); font-size: 0.78rem; font-family: monospace; white-space: nowrap; margin-top: 2px; }

    /* Modal amigável */
    .modal-backdrop {
      position: fixed; inset: 0; background: rgba(6, 11, 22, 0.78); backdrop-filter: blur(5px);
      display: none; align-items: center; justify-content: center; z-index: 1000;
    }
    .modal-box {
      background: #162033; border: 1px solid var(--blue); border-radius: 16px;
      padding: 24px 26px; width: 100%; max-width: 480px; box-shadow: 0 20px 45px rgba(0,0,0,0.65);
    }
    .modal-title { font-size: 1.15rem; font-weight: 800; color: #fff; margin-bottom: 8px; }
    .modal-desc { font-size: 0.92rem; color: var(--muted); margin-bottom: 16px; line-height: 1.5; }
    .modal-input {
      width: 100%; padding: 10px 12px; border-radius: 9px; border: 1px solid var(--border);
      background: var(--card-inner); color: #fff; font-size: 0.95rem; margin-bottom: 16px;
    }

    .toast {
      position: fixed; bottom: 22px; right: 22px; background: #0f172a;
      border: 2px solid var(--green); color: var(--text); padding: 14px 20px; border-radius: 12px;
      box-shadow: 0 12px 30px rgba(0,0,0,0.7); font-size: 0.92rem; font-weight: 600; display: none; z-index: 999; max-width: 480px;
    }
  </style>
</head>
<body>
  <div class="viewport">
    <!-- Linha 1: Cabeçalho + Controles de Criptografia, Política, Scrubbing e Reset -->
    <div class="topbar">
      <div class="brand">
        <div class="brand-icon">🗄️</div>
        <div>
          <h1>DFS-UFS • Central de Armazenamento Distribuído</h1>
          <p>Clique em qualquer arquivo para inspecionar suas cópias nos discos e simular falhas ao vivo</p>
        </div>
      </div>

      <div class="controls-bar">
        <div class="ctrl-pill" title="Quando ativada, novos arquivos enviados são cifrados com AES-256-GCM antes de irem para os discos">
          <span>🔒 Criptografia AES-256:</span>
          <button id="enc-toggle-btn" class="btn" onclick="toggleEncryption()">Desligada</button>
        </div>

        <div class="ctrl-pill" title="Critério usado pelo Controlador para escolher quais discos recebem novas réplicas">
          <span>⚙️ Alocação:</span>
          <select id="policy-select" class="ctrl-select" onchange="changePolicy(this.value)">
            <option value="most_free_space">Mais Espaço Livre</option>
            <option value="random">Aleatória</option>
          </select>
        </div>

        <button class="btn btn-warn" onclick="runScrubNow()" title="Recalcula o hash SHA-256 de todos os blocos nos discos agora mesmo para detectar corrupção">
          🛡️ Verificar Integridade Agora
        </button>

        <button class="btn btn-primary" onclick="resetDemo()" title="Religa todas as 5 máquinas e restaura os arquivos de apresentação">
          🔄 Restaurar Demo
        </button>

        <a href="/docs" target="_blank" class="btn">API Docs</a>
      </div>
    </div>

    <!-- Linha 2: 4 Cards Explicativos (Retrátil) -->
    <div id="section-kpis" class="card" style="padding:12px 18px;">
      <div class="section-header" style="margin-bottom:10px;">
        <div class="section-title">📊 Resumo Geral do Cluster</div>
        <button class="collapse-btn" onclick="toggleSection('section-kpis', this)">🔼 Recolher Resumo</button>
      </div>
      <div class="card-body">
        <div class="kpi-grid">
          <div class="kpi-card">
            <div class="kpi-icon">🖥️</div>
            <div>
              <div class="kpi-title">Máquinas de Armazenamento</div>
              <div id="kpi-nodes" class="kpi-val">-</div>
              <div id="kpi-nodes-sub" class="kpi-sub">Carregando...</div>
            </div>
          </div>
          <div class="kpi-card">
            <div class="kpi-icon">💿</div>
            <div>
              <div class="kpi-title">Espaço nos Discos Ativos</div>
              <div id="kpi-cap" class="kpi-val" style="color:var(--indigo);">-</div>
              <div id="kpi-cap-sub" class="kpi-sub">Carregando...</div>
            </div>
          </div>
          <div class="kpi-card">
            <div class="kpi-icon">📄</div>
            <div>
              <div class="kpi-title">Arquivos Protegidos</div>
              <div id="kpi-files" class="kpi-val" style="color:var(--green);">-</div>
              <div id="kpi-files-sub" class="kpi-sub">Carregando...</div>
            </div>
          </div>
          <div class="kpi-card">
            <div class="kpi-icon">🛡️</div>
            <div>
              <div class="kpi-title">Auto-Recuperação de Falhas</div>
              <div id="kpi-rec" class="kpi-val" style="color:var(--amber);">Tudo Protegido</div>
              <div id="kpi-rec-sub" class="kpi-sub">Nenhuma falha recente</div>
            </div>
          </div>
        </div>
      </div>
    </div>

    <!-- Linha 3: As 5 Máquinas (Retrátil) -->
    <div id="section-nodes" class="card">
      <div class="section-header">
        <div>
          <div class="section-title">🖥️ Máquinas do Cluster (5 Nós com 2 Discos cada)</div>
          <div class="section-hint">💡 Borda azul = guarda cópia do arquivo selecionado • Botão <b>"⚠️ Falhar Disco"</b> simula que apenas aquele disco queimou</div>
        </div>
        <button class="collapse-btn" onclick="toggleSection('section-nodes', this)">🔼 Recolher Máquinas</button>
      </div>
      <div class="card-body">
        <div id="nodes-grid" class="nodes-grid"></div>
      </div>
    </div>

    <!-- Área de Trabalho Principal (Pastas/Arquivos + Inspetor) -->
    <div class="workspace-grid">
      <!-- Coluna 1: Pastas e Arquivos -->
      <div class="card">
        <div class="section-header">
          <div style="display:flex; align-items:center; gap:10px; flex-wrap:wrap;">
            <span class="section-title">📂 Pastas e Arquivos</span>
            <div id="breadcrumb" class="breadcrumb"></div>
          </div>
          <div style="display:flex; gap:8px;">
            <button class="btn" onclick="goUpDir()">⬅ Subir Pasta</button>
            <button class="btn btn-primary" onclick="openMkdirModal()">+ Nova Pasta</button>
          </div>
        </div>

        <!-- Barra de Upload Ampla -->
        <form onsubmit="uploadFile(event)" style="margin-bottom:14px; padding:12px 16px; background:var(--card-inner); border:1px dashed rgba(56,189,248,0.5); border-radius:10px; display:flex; flex-wrap:wrap; gap:12px; align-items:center; justify-content:space-between;">
          <div style="display:flex; align-items:center; gap:10px; flex-wrap:wrap;">
            <span style="font-size:0.9rem; font-weight:700; color:var(--blue);">📤 Guardar Novo Arquivo:</span>
            <input type="file" id="upload-input" required style="font-size:0.86rem; color:var(--text);" />
          </div>
          <div style="display:flex; align-items:center; gap:10px;">
            <label style="font-size:0.86rem; color:var(--muted);" title="Em quantas máquinas diferentes o arquivo será copiado">Cópias (N):
              <input type="number" id="upload-n" value="3" min="1" max="5" style="width:52px; background:#1e293b; color:#fff; border:1px solid var(--border); border-radius:6px; padding:5px 8px; font-weight:700; font-size:0.88rem;" />
            </label>
            <button type="submit" id="upload-btn" class="btn btn-primary">Enviar Arquivo</button>
          </div>
        </form>

        <table>
          <thead>
            <tr>
              <th>Arquivo / Pasta (clique na linha para ver as cópias)</th>
              <th>Tamanho</th>
              <th>Cópias</th>
              <th>Saúde</th>
              <th style="text-align:right;">Ações</th>
            </tr>
          </thead>
          <tbody id="dir-table-body"></tbody>
        </table>
      </div>

      <!-- Coluna 2: Onde estão as cópias do arquivo -->
      <div class="card">
        <div class="section-header">
          <div class="section-title">🔬 Onde estão as cópias deste arquivo?</div>
          <span class="section-hint">Regra: nunca repetir disco nem máquina</span>
        </div>
        <div id="file-inspector" style="font-size:0.9rem; color:var(--muted);">
          👈 Clique em qualquer arquivo na tabela ao lado para ver em quais máquinas e discos ele foi dividido e gravado.
        </div>
      </div>
    </div>
  </div>

  <!-- Gaveta Retrátil Fixa no Rodapé: Registro de Atividades sem precisar rolar a página -->
  <div id="events-drawer" class="events-drawer collapsed">
    <div class="events-drawer-bar" onclick="toggleEventsDrawer()">
      <div style="display:flex; align-items:center; gap:10px; flex-shrink:0;">
        <span class="badge badge-VIVO"><span class="dot"></span> AO VIVO</span>
        <strong style="font-size:0.95rem; color:#fff;">📡 Atividades do Cluster</strong>
      </div>
      <div id="latest-event-preview" class="events-preview">Aguardando eventos do sistema...</div>
      <div style="display:flex; align-items:center; gap:8px; flex-shrink:0;" onclick="event.stopPropagation();">
        <button class="btn" onclick="toggleRawLogs()" id="toggle-log-btn">Ver JSON Técnico</button>
        <button class="collapse-btn" id="drawer-toggle-btn" onclick="toggleEventsDrawer()">🔼 Expandir Histórico</button>
      </div>
    </div>
    <div class="events-drawer-body">
      <div id="console-logs" class="feed-grid"></div>
    </div>
  </div>

  <!-- Modal Amigável -->
  <div id="modal" class="modal-backdrop">
    <div class="modal-box">
      <div id="modal-title" class="modal-title">Título</div>
      <div id="modal-desc" class="modal-desc">Descrição</div>
      <input id="modal-input" class="modal-input" type="text" style="display:none;" />
      <div style="display:flex; justify-content:flex-end; gap:10px;">
        <button class="btn" onclick="closeModal()">Cancelar</button>
        <button id="modal-confirm-btn" class="btn btn-primary">Confirmar</button>
      </div>
    </div>
  </div>

  <div id="toast" class="toast"></div>

  <script>
    let currentDir = "/apresentacao";
    let inspectedFile = null;
    let highlightedNodes = new Set();
    let clusterNodesCache = [];
    let showRawLogs = false;
    let currentSettings = { encryption_enabled: false, placement_policy: "most_free_space" };

    const FRIENDLY_STATE = {
      "VIVO": "Online",
      "SUSPEITO": "Suspeito",
      "MORTO": "Offline (Caído)",
      "ESVAZIANDO": "Esvaziando",
      "INTEGRO": "Protegido (Íntegro)",
      "SUB_REPLICADO": "Atenção (Sub-replicado)",
      "EM_RECUPERACAO": "Recuperando...",
      "EM_ESCRITA": "Gravando..."
    };

    function showToast(msg) {
      const t = document.getElementById("toast");
      t.innerHTML = "✅ " + msg;
      t.style.display = "block";
      setTimeout(() => { t.style.display = "none"; }, 4800);
    }

    function openModal({ title, desc, inputValue, confirmText, confirmClass, onConfirm }) {
      document.getElementById("modal-title").textContent = title;
      document.getElementById("modal-desc").textContent = desc;
      const inp = document.getElementById("modal-input");
      if (inputValue !== undefined) {
        inp.style.display = "block";
        inp.value = inputValue;
        setTimeout(() => inp.focus(), 50);
      } else {
        inp.style.display = "none";
      }
      const btn = document.getElementById("modal-confirm-btn");
      btn.textContent = confirmText || "Confirmar";
      btn.className = "btn " + (confirmClass || "btn-primary");
      btn.onclick = async () => {
        const val = inp.value;
        closeModal();
        await onConfirm(val);
      };
      document.getElementById("modal").style.display = "flex";
    }

    function closeModal() {
      document.getElementById("modal").style.display = "none";
    }

    function badgeState(state) {
      const label = FRIENDLY_STATE[state] || state;
      return `<span class="badge badge-${state}"><span class="dot"></span>${label}</span>`;
    }

    function formatBytes(b) {
      if (!b || b === 0) return "0 B";
      const k = 1024, sizes = ["B", "KB", "MB", "GB"];
      const i = Math.floor(Math.log(b) / Math.log(k));
      return parseFloat((b / Math.pow(k, i)).toFixed(2)) + " " + sizes[i];
    }

    async function fetchSettings() {
      try {
        const res = await fetch("/dashboard/settings");
        if (!res.ok) return;
        currentSettings = await res.json();
        const btn = document.getElementById("enc-toggle-btn");
        if (currentSettings.encryption_enabled) {
          btn.textContent = "Ligada (AES-GCM)";
          btn.className = "btn btn-success";
        } else {
          btn.textContent = "Desligada";
          btn.className = "btn";
        }
        document.getElementById("policy-select").value = currentSettings.placement_policy;
      } catch (e) {}
    }

    async function toggleEncryption() {
      const nextVal = !currentSettings.encryption_enabled;
      const pol = currentSettings.placement_policy || "most_free_space";
      const res = await fetch(`/dashboard/settings?encryption_enabled=${nextVal}&placement_policy=${encodeURIComponent(pol)}`, {
        method: "POST"
      });
      if (res.ok) {
        currentSettings = await res.json();
      }
      await fetchSettings();
      showToast(nextVal
        ? "🔒 Criptografia AES-256-GCM ATIVADA! Os próximos arquivos enviados serão cifrados."
        : "🔓 Criptografia desativada para novos envios.");
      fetchLogs();
    }

    async function changePolicy(newPolicy) {
      const enc = Boolean(currentSettings.encryption_enabled);
      const res = await fetch(`/dashboard/settings?encryption_enabled=${enc}&placement_policy=${encodeURIComponent(newPolicy)}`, {
        method: "POST"
      });
      if (res.ok) {
        currentSettings = await res.json();
      }
      await fetchSettings();
      const nome = newPolicy === "most_free_space" ? "Mais Espaço Livre" : "Aleatória";
      showToast(`⚙️ Política de alocação alterada para: ${nome}`);
      fetchLogs();
    }

    async function runScrubNow() {
      const res = await fetch("/dashboard/scrub-now", { method: "POST" });
      const data = await res.json();
      if (data.corrupted_found > 0) {
        showToast(`🛡️ Scrubbing concluiu: ${data.corrupted_found} cópia(s) corrompida(s) detectada(s) em [${data.corrupted_details.join(', ')}] e substituída(s) automaticamente!`);
      } else {
        showToast(`🛡️ Verificação concluída: todas as ${data.checked_replicas} cópias nos discos estão 100% íntegras (SHA-256 OK)!`);
      }
      fetchStatus();
      fetchLogs();
      if (inspectedFile) inspectFile(inspectedFile);
    }

    function resetDemo() {
      openModal({
        title: "🔄 Restaurar Cenário Inicial da Apresentação",
        desc: "Isso vai religar todas as 5 máquinas como Online e recriar os arquivos de demonstração em /apresentacao. Deseja continuar?",
        confirmText: "Sim, Restaurar Agora",
        onConfirm: async () => {
          showToast("Restaurando ambiente de demonstração...");
          await fetch("/dashboard/reset-demo", { method: "POST" });
          inspectedFile = null;
          await fetchStatus();
          await loadDirectory("/apresentacao");
          await fetchLogs();
          showToast("Ambiente de apresentação restaurado e pronto!");
        }
      });
    }

    function renderBreadcrumb() {
      const parts = currentDir.split("/").filter(Boolean);
      let html = `<span class="crumb" onclick="loadDirectory('/')">🏠 Início</span>`;
      let acc = "";
      parts.forEach(p => {
        acc += "/" + p;
        html += ` <span style="color:var(--muted);">›</span> <span class="crumb" onclick="loadDirectory('${acc}')">${p}</span>`;
      });
      document.getElementById("breadcrumb").innerHTML = html;
    }

    async function fetchStatus() {
      try {
        const res = await fetch("/cluster/status");
        const data = await res.json();
        clusterNodesCache = data.nodes || [];

        const nbs = data.nodes_by_state || {};
        const totalNodes = clusterNodesCache.length;
        document.getElementById("kpi-nodes").textContent = `${nbs["VIVO"] || 0} de ${totalNodes} Online`;
        document.getElementById("kpi-nodes-sub").textContent =
          `Caídas: ${nbs["MORTO"] || 0} • Manutenção: ${nbs["ESVAZIANDO"] || 0}`;

        let totBytes = 0, usedBytes = 0;
        (data.disks || []).forEach(d => { totBytes += d.total_bytes; usedBytes += d.used_bytes; });
        document.getElementById("kpi-cap").textContent = `${formatBytes(usedBytes)} usados`;
        document.getElementById("kpi-cap-sub").textContent =
          `Total de ${formatBytes(totBytes)} em ${(data.disks || []).length} discos ativos`;

        const fbs = {};
        let totalFiles = 0;
        (data.files_by_state || []).forEach(f => { fbs[f.state] = f.count; totalFiles += f.count; });
        document.getElementById("kpi-files").textContent = `${totalFiles} Arquivo(s)`;
        document.getElementById("kpi-files-sub").textContent =
          `${fbs["INTEGRO"] || 0} protegidos • ${fbs["SUB_REPLICADO"] || 0} atenção`;

        const rep = data.replication || {};
        if (rep.ongoing_replications > 0) {
          document.getElementById("kpi-rec").textContent = `Restaurando (${rep.ongoing_replications})...`;
        } else if (rep.last_recovery) {
          document.getElementById("kpi-rec").textContent = `Restaurado em ${rep.last_recovery.duration_sec}s`;
        } else {
          document.getElementById("kpi-rec").textContent = "Tudo Protegido";
        }
        document.getElementById("kpi-rec-sub").textContent =
          `${rep.completed_replications || 0} cópias recriadas (${formatBytes(rep.bytes_copied || 0)})`;

        const disksByNode = {};
        (data.disks || []).forEach(d => {
          disksByNode[d.node_id] = disksByNode[d.node_id] || [];
          disksByNode[d.node_id].push(d);
        });

        const nodesHtml = clusterNodesCache.map((n, idx) => {
          const disks = disksByNode[n.node_id] || [];
          const isHi = highlightedNodes.has(n.node_id) ? "highlight-node" : "";
          const dHtml = disks.map(d => {
            const pct = Math.min(100, d.usage_percent || 0);
            const color = pct >= 90 ? "var(--red)" : pct >= 70 ? "var(--amber)" : "linear-gradient(90deg,#0284c7,#38bdf8)";
            const friendlyDisk = d.disk_id.replace("disk", "Disco ");
            return `
              <div style="margin-top:10px;">
                <div style="display:flex; justify-content:space-between; align-items:center; font-size:0.84rem; color:var(--muted);">
                  <span>💿 <b style="color:#f1f5f9;">${friendlyDisk}</b> (${formatBytes(d.used_bytes)})</span>
                  <button class="btn-disk-fail" title="Simular falha isolada apenas do ${friendlyDisk} mantendo a máquina ligada" onclick="triggerDiskFail('${n.node_id}', '${d.disk_id}')">⚠️ Falhar Disco</button>
                </div>
                <div class="bar-bg"><div class="bar-fill" style="width:${Math.max(4, pct)}%; background:${color};"></div></div>
              </div>
            `;
          }).join("");

          let actionBtn = "";
          if (n.state === "VIVO") {
            actionBtn = `
              <div style="display:flex; gap:8px; margin-top:8px;">
                <button class="btn btn-drain" style="flex:1;" title="Move todas as cópias desta máquina para outras antes de desligá-la" onclick="triggerDrain('${n.node_id}')">🔄 Esvaziar</button>
                <button class="btn btn-danger" style="flex:1;" title="Simula que esta máquina inteira caiu de repente" onclick="triggerKillNode('${n.node_id}')">💥 Derrubar</button>
              </div>
            `;
          } else {
            actionBtn = `<button class="btn btn-undrain" onclick="triggerUndrain('${n.node_id}')">⚡ Religar Máquina</button>`;
          }

          return `
            <div class="node-box ${isHi}">
              <div>
                <div style="display:flex; justify-content:space-between; align-items:center;">
                  <strong style="font-size:1.05rem; color:#fff;">🖥️ Máquina ${idx + 1} (${n.node_id})</strong>
                  ${badgeState(n.state)}
                </div>
                <div style="font-size:0.84rem; color:var(--muted); margin-top:4px;">
                  Blocos guardados aqui: <b style="color:#fff;">${n.active_replicas}</b>
                </div>
                ${dHtml}
              </div>
              <div>${actionBtn}</div>
            </div>
          `;
        }).join("");
        document.getElementById("nodes-grid").innerHTML = nodesHtml;
      } catch (e) {
        console.error(e);
      }
    }

    async function loadDirectory(path) {
      currentDir = path;
      renderBreadcrumb();
      let res = await fetch(`/dirs?path=${encodeURIComponent(currentDir)}`);
      if (!res.ok && currentDir !== "/") {
        currentDir = "/";
        renderBreadcrumb();
        res = await fetch(`/dirs?path=%2F`);
      }
      if (!res.ok) return;
      const data = await res.json();
      const rows = [];

      (data.directories || []).forEach(d => {
        rows.push(`
          <tr onclick="loadDirectory('${d.path}')">
            <td><span style="color:var(--blue); font-weight:700;">📁 ${d.name}/</span></td>
            <td style="color:var(--muted);">-</td>
            <td style="color:var(--muted);">-</td>
            <td><span style="font-size:0.71rem; color:var(--muted);">Pasta</span></td>
            <td style="text-align:right;" onclick="event.stopPropagation();">
              <button class="btn" onclick="openRenameModal('${d.path}')">✏️</button>
              <button class="btn btn-danger" onclick="openDeleteDirModal('${d.path}')">🗑️</button>
            </td>
          </tr>
        `);
      });

      const files = data.files || [];
      files.forEach(f => {
        const dlUrl = `/dashboard/download?path=${encodeURIComponent(f.path)}`;
        const isSel = inspectedFile === f.path ? "selected-row" : "";
        const encBadge = f.encrypted ? `<span title="Cifrado com AES-256-GCM" style="color:var(--amber); font-size:0.7rem;">🔒 AES</span>` : "";
        rows.push(`
          <tr class="${isSel}" onclick="inspectFile('${f.path}')">
            <td><strong>📄 ${f.name}</strong> ${encBadge}</td>
            <td>${formatBytes(f.size)}</td>
            <td><code>${f.replication_factor}x</code></td>
            <td>${badgeState(f.state)}</td>
            <td style="text-align:right; display:flex; gap:5px; justify-content:flex-end;" onclick="event.stopPropagation();">
              <a class="btn btn-success" href="${dlUrl}" title="Baixar arquivo validando integridade SHA-256">⬇️ Baixar</a>
              <button class="btn" onclick="openRenameModal('${f.path}')" title="Renomear ou mover arquivo">✏️</button>
              <button class="btn btn-danger" onclick="openDeleteFileModal('${f.path}')" title="Excluir arquivo">🗑️</button>
            </td>
          </tr>
        `);
      });

      if (rows.length === 0) {
        rows.push(`<tr><td colspan="5" style="text-align:center; color:var(--muted); padding:22px;">Esta pasta está vazia. Envie um arquivo acima!</td></tr>`);
      }
      document.getElementById("dir-table-body").innerHTML = rows.join("");

      if (!inspectedFile && files.length > 0) {
        inspectFile(files[0].path);
      }
    }

    async function inspectFile(path) {
      inspectedFile = path;
      const res = await fetch(`/files/metadata?path=${encodeURIComponent(path)}&include_writing=true`);
      if (!res.ok) return;
      const f = await res.json();

      highlightedNodes = new Set();
      const activeDiskMap = {};
      (f.chunks || []).forEach(c => {
        (c.replicas || []).forEach(r => {
          highlightedNodes.add(r.node_id);
          const k = `${r.node_id}:${r.disk_id}`;
          activeDiskMap[k] = activeDiskMap[k] || [];
          activeDiskMap[k].push(`P${c.index + 1}`);
        });
      });

      const nodeIds = ["node1", "node2", "node3", "node4", "node5"];
      const matrixCells = nodeIds.map((nid, idx) => {
        const d1 = activeDiskMap[`${nid}:disk1`];
        const d2 = activeDiskMap[`${nid}:disk2`];
        return `
          <div class="matrix-cell">
            <div style="font-weight:700; color:#e2e8f0;">Máq. ${idx + 1}</div>
            <div class="matrix-disk ${d1 ? 'active' : ''}">Disco 1 ${d1 ? '<br>✓ ' + d1.join(',') : ''}</div>
            <div class="matrix-disk ${d2 ? 'active' : ''}">Disco 2 ${d2 ? '<br>✓ ' + d2.join(',') : ''}</div>
          </div>
        `;
      }).join("");

      const chunksHtml = (f.chunks || []).map(c => {
        const reps = (c.replicas || []).map(r => `
          <div class="rep-row">
            <span>✅ Cópia íntegra em <b>${r.node_id}</b> (${r.disk_id.replace('disk', 'Disco ')})</span>
            <button class="btn btn-warn" style="padding:4px 10px; font-size:0.78rem;" title="Estraga propositalmente esta cópia no disco para testar a recuperação" onclick="corruptReplica('${c.chunk_id}', '${r.node_id}', '${r.disk_id}')">
              ⚡ Corromper Disco
            </button>
          </div>
        `).join("");
        return `
          <div class="chunk-box">
            <div style="display:flex; justify-content:space-between; color:var(--blue); font-weight:700; font-size:0.95rem;">
              <span>📦 Parte ${c.index + 1} do arquivo (${formatBytes(c.size)})</span>
              <span>${c.live_replicas_count} de ${f.replication_factor} cópias ativas</span>
            </div>
            <div style="font-size:0.78rem; color:var(--muted); margin-top:4px; word-break:break-all;">Assinatura SHA-256: <code>${c.hash.slice(0, 32)}...</code></div>
            <div style="margin-top:8px;">${reps}</div>
          </div>
        `;
      }).join("");

      const encInfo = f.encrypted ? `<span class="badge badge-SUSPEITO">🔒 Cifrado (AES-256-GCM)</span>` : `<span style="font-size:0.82rem; color:var(--muted);">Texto Claro</span>`;

      document.getElementById("file-inspector").innerHTML = `
        <div class="chunk-box" style="border-color:var(--border-hi);">
          <div style="display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap;">
            <div style="font-weight:800; color:#fff; font-size:1.05rem; word-break:break-all;">📄 ${f.path}</div>
            <div style="display:flex; gap:8px; align-items:center;">${encInfo} ${badgeState(f.state)}</div>
          </div>
          <div style="margin-top:8px; font-size:0.86rem; color:var(--muted);">
            Tamanho: <b style="color:#fff;">${formatBytes(f.size)}</b> • Dividido em <b style="color:#fff;">${f.chunks_count} parte(s)</b> • Fator de Replicação <b style="color:#fff;">N=${f.replication_factor}</b>
          </div>
          <div style="margin-top:10px; font-size:0.82rem; color:#cbd5e1; font-weight:600;">Mapa Físico dos 10 Discos (em verde = onde estão as cópias deste arquivo):</div>
          <div class="matrix-grid">${matrixCells}</div>
        </div>
        ${chunksHtml}
      `;
      fetchStatus();
    }

    function humanizeEvent(ev) {
      const e = ev.event;
      const t = ev.target_id || "";
      if (e === "FILE_ALLOCATED") return `📤 Gravando <b>${t}</b> (${ev.chunks} parte(s), N=${ev.desired_n})`;
      if (e === "FILE_WRITE_COMMITTED") return `✅ Arquivo <b>${t}</b> salvo e protegido (${ev.state})`;
      if (e === "CHUNK_STORED") return `💿 Bloco gravado em <b>${ev.component}</b> (${ev.disk_id})`;
      if (e === "NODE_DECLARED_DEAD") return `🚨 <b>Máquina ${t} caiu!</b> Iniciando auto-recuperação...`;
      if (e === "DISK_FAILED") return `💥 <b>Falha isolada no disco ${t}!</b> Recriando ${ev.affected_replicas} cópia(s) em outros discos...`;
      if (e === "RECOVERY_STARTED") return `🔧 Reparando automaticamente <b>${ev.under_replicated_chunks} bloco(s)</b>...`;
      if (e === "REPLICATION_COMPLETED") return `🔄 Nova cópia criada: <b>${ev.source_node}</b> → <b>${ev.target_node}/${ev.target_disk}</b> (${ev.duration_ms}ms)`;
      if (e === "RECOVERY_COMPLETED") return `🎉 <b>Recuperação concluída em ${ev.duration_sec}s!</b> Todas as cópias restauradas.`;
      if (e === "DEMO_CORRUPTION_INJECTED") return `⚠️ Corrupção injetada no disco <b>${ev.node_id}/${ev.disk_id}</b>!`;
      if (e === "SCRUBBING_CORRUPTION_DETECTED" || e === "CHUNK_READ_CORRUPTION_DETECTED") return `🛡️ <b>Corrupção detectada em ${ev.component}/${ev.disk_id}!</b> Cópia defeituosa descartada.`;
      if (e === "MANUAL_SCRUBBING_FINISHED") return `🔍 Verificação de integridade: <b>${ev.checked_replicas} cópias checadas</b> (${ev.corrupted_found} corrompidas).`;
      if (e === "CORRUPTION_REPORTED") return `🔄 Recriando cópia íntegra para substituir bloco corrompido de <b>${ev.node_id}</b>`;
      if (e === "SETTINGS_UPDATED") return `⚙️ Config atualizada: Criptografia=${ev.encryption_enabled ? 'ON' : 'OFF'}, Alocação=${ev.placement_policy}`;
      if (e === "DEMO_ENVIRONMENT_RESET") return `🔄 Ambiente de demonstração restaurado!`;
      if (e === "NODE_DRAIN_STARTED") return `🔄 Esvaziando planejadamente a máquina <b>${t}</b>...`;
      if (e === "NODE_DRAIN_COMPLETED") return `✅ Máquina <b>${t}</b> esvaziada com segurança.`;
      if (e === "NODE_REACTIVATED" || e === "NODE_REGISTERED") return `🟢 Máquina <b>${t}</b> online e sincronizada.`;
      if (e === "FILE_DELETED") return `🗑️ Arquivo <b>${t}</b> removido.`;
      if (e === "FILE_RENAMED" || e === "DIRECTORY_RENAMED") return `✏️ Movido: <b>${t}</b> → <b>${ev.new_path}</b>`;
      return `ℹ️ <b>${e}</b> ${t}`;
    }

    function toggleSection(sectionId, btn) {
      const el = document.getElementById(sectionId);
      if (!el) return;
      el.classList.toggle("collapsed");
      const isCol = el.classList.contains("collapsed");
      if (sectionId === "section-kpis") {
        btn.innerHTML = isCol ? "🔽 Expandir Resumo" : "🔼 Recolher Resumo";
      } else if (sectionId === "section-nodes") {
        btn.innerHTML = isCol ? "🔽 Expandir Máquinas" : "🔼 Recolher Máquinas";
      }
    }

    function toggleEventsDrawer() {
      const dr = document.getElementById("events-drawer");
      const btn = document.getElementById("drawer-toggle-btn");
      dr.classList.toggle("collapsed");
      const isCol = dr.classList.contains("collapsed");
      btn.innerHTML = isCol ? "🔼 Expandir Histórico" : "🔽 Recolher Histórico";
    }

    function toggleRawLogs() {
      showRawLogs = !showRawLogs;
      document.getElementById("toggle-log-btn").textContent = showRawLogs ? "Ver Modo Amigável" : "Ver JSON Técnico";
      fetchLogs();
    }

    async function fetchLogs() {
      try {
        const res = await fetch("/dashboard/logs?limit=25");
        if (!res.ok) return;
        const data = await res.json();
        const events = (data.events || []).filter(ev => ev.event !== "CHUNK_CONFIRMED");
        if (events.length > 0) {
          const latest = events[0];
          const lt = (latest.timestamp || "").split("T")[1]?.slice(0, 8) || "";
          document.getElementById("latest-event-preview").innerHTML = `<span style="color:var(--muted); font-family:monospace;">[${lt}]</span> ${humanizeEvent(latest)}`;
        }
        const html = events.map(ev => {
          const t = (ev.timestamp || "").split("T")[1]?.slice(0, 8) || "";
          if (showRawLogs) {
            return `<div class="feed-item" style="font-family:monospace; font-size:0.65rem; word-break:break-all;"><span class="feed-time">[${t}]</span> <span>${JSON.stringify(ev)}</span></div>`;
          }
          return `
            <div class="feed-item">
              <span class="feed-time">${t}</span>
              <div>${humanizeEvent(ev)}</div>
            </div>
          `;
        }).join("");
        document.getElementById("console-logs").innerHTML = html || "<span style='color:var(--muted);'>Nenhuma atividade registrada ainda.</span>";
      } catch (e) {}
    }

    function corruptReplica(chunkId, nodeId, diskId) {
      openModal({
        title: "⚡ Simular Corrupção Física no Disco",
        desc: `Isso vai adulterar os bytes gravados no ${diskId.replace('disk','Disco ')} da máquina ${nodeId}. Depois clique no botão '🛡️ Verificar Integridade Agora' lá no topo (ou em 'Baixar') para ver o sistema detectar o erro por SHA-256 e recriar a cópia saudável imediatamente!`,
        confirmText: "Sim, Corromper Disco",
        confirmClass: "btn-warn",
        onConfirm: async () => {
          const res = await fetch(`/dashboard/simulate-corruption?chunk_id=${encodeURIComponent(chunkId)}&node_id=${encodeURIComponent(nodeId)}&disk_id=${encodeURIComponent(diskId)}`, { method: "POST" });
          const data = await res.json();
          if (res.ok) {
            showToast(data.message);
            fetchLogs();
          }
        }
      });
    }

    function triggerDiskFail(nodeId, diskId) {
      openModal({
        title: `💿 Simular Falha Isolada de Disco (${nodeId} / ${diskId})`,
        desc: `A máquina '${nodeId}' continuará Online, mas o '${diskId.replace('disk','Disco ')}' será dado como queimado/perdido. Todas as réplicas que estavam nesse disco serão recriadas automaticamente em outros discos!`,
        confirmText: "Simular Queima do Disco",
        confirmClass: "btn-danger",
        onConfirm: async () => {
          const res = await fetch(`/dashboard/simulate-disk-failure?node_id=${encodeURIComponent(nodeId)}&disk_id=${encodeURIComponent(diskId)}`, { method: "POST" });
          const data = await res.json();
          if (res.ok) {
            showToast(`💥 ${diskId.replace('disk','Disco ')} de ${nodeId} falhou! Re-replicando ${data.affected_replicas} bloco(s)...`);
            fetchStatus();
            fetchLogs();
            if (inspectedFile) inspectFile(inspectedFile);
          }
        }
      });
    }

    async function uploadFile(ev) {
      ev.preventDefault();
      const fileInput = document.getElementById("upload-input");
      const nInput = document.getElementById("upload-n");
      const btn = document.getElementById("upload-btn");
      if (!fileInput.files.length) return;

      const f = fileInput.files[0];
      btn.disabled = true;
      btn.textContent = "Salvando...";
      try {
        const res = await fetch("/dashboard/upload", {
          method: "POST",
          headers: {
            "X-Filename": encodeURIComponent(f.name),
            "X-Remote-Dir": currentDir,
            "X-Replication": String(nInput.value || 3),
          },
          body: await f.arrayBuffer(),
        });
        const data = await res.json();
        if (res.ok) {
          fileInput.value = "";
          showToast(`Arquivo '${data.path}' salvo (${data.encrypted ? '🔒 Cifrado AES-256' : 'Texto claro'})!`);
          await loadDirectory(currentDir);
          await inspectFile(data.path);
          await fetchLogs();
        }
      } finally {
        btn.disabled = false;
        btn.textContent = "Enviar";
      }
    }

    function openRenameModal(oldPath) {
      openModal({
        title: "✏️ Renomear ou Mover",
        desc: `Digite o novo caminho para '${oldPath}':`,
        inputValue: oldPath,
        confirmText: "Salvar",
        onConfirm: async (newPath) => {
          if (!newPath || newPath === oldPath) return;
          const res = await fetch("/files/rename", {
            method: "POST",
            headers: {"Content-Type": "application/json"},
            body: JSON.stringify({old_path: oldPath, new_path: newPath}),
          });
          if (res.ok) {
            showToast(`Movido para '${newPath}'`);
            if (inspectedFile === oldPath) inspectedFile = newPath;
            loadDirectory(currentDir);
            fetchLogs();
          }
        }
      });
    }

    function openMkdirModal() {
      openModal({
        title: "📁 Criar Nova Pasta",
        desc: `Digite o nome da nova pasta dentro de '${currentDir}':`,
        inputValue: "",
        confirmText: "Criar Pasta",
        onConfirm: async (name) => {
          if (!name) return;
          const target = (currentDir === "/" ? "" : currentDir) + "/" + name.replace(/^\\/+/, "");
          await fetch("/dirs", { method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({path: target}) });
          showToast(`Pasta '${target}' criada!`);
          loadDirectory(currentDir);
          fetchLogs();
        }
      });
    }

    function openDeleteFileModal(path) {
      openModal({
        title: "🗑️ Excluir Arquivo",
        desc: `Tem certeza que deseja apagar '${path}' e todas as suas cópias nos discos?`,
        confirmText: "Excluir",
        confirmClass: "btn-danger",
        onConfirm: async () => {
          await fetch(`/files?path=${encodeURIComponent(path)}`, { method: "DELETE" });
          if (inspectedFile === path) {
            inspectedFile = null;
            highlightedNodes = new Set();
            document.getElementById("file-inspector").innerHTML = "Selecione outro arquivo ao lado.";
          }
          showToast(`Arquivo '${path}' excluído.`);
          loadDirectory(currentDir);
          fetchStatus();
          fetchLogs();
        }
      });
    }

    function openDeleteDirModal(path) {
      openModal({
        title: "🗑️ Excluir Pasta",
        desc: `Deseja remover a pasta '${path}' e todo o seu conteúdo?`,
        confirmText: "Excluir Pasta",
        confirmClass: "btn-danger",
        onConfirm: async () => {
          await fetch(`/dirs?path=${encodeURIComponent(path)}&recursive=true`, { method: "DELETE" });
          showToast(`Pasta '${path}' removida.`);
          loadDirectory(currentDir);
          fetchLogs();
        }
      });
    }

    function goUpDir() {
      if (currentDir === "/") return;
      const parts = currentDir.split("/").filter(Boolean);
      parts.pop();
      loadDirectory("/" + parts.join("/"));
    }

    function triggerDrain(nodeId) {
      openModal({
        title: `🔄 Esvaziar Máquina (${nodeId})`,
        desc: `O sistema vai copiar automaticamente todos os blocos guardados em '${nodeId}' para outras máquinas online antes de liberá-la para manutenção.`,
        confirmText: "Iniciar Esvaziamento",
        onConfirm: async () => {
          await fetch(`/cluster/drain/${nodeId}`, { method: "POST" });
          showToast(`Esvaziando ${nodeId}... Veja as cópias migrando no mapa!`);
          fetchStatus();
          fetchLogs();
        }
      });
    }

    async function triggerUndrain(nodeId) {
      await fetch(`/dashboard/undrain/${nodeId}`, { method: "POST" });
      showToast(`Máquina ${nodeId} religada e pronta para receber dados!`);
      fetchStatus();
      fetchLogs();
    }

    function triggerKillNode(nodeId) {
      openModal({
        title: `💥 Simular Queda da Máquina (${nodeId})`,
        desc: `A máquina '${nodeId}' ficará Offline imediatamente. Observe o mapa de discos e o painel de atividades: o sistema vai detectar a falha e criar novas cópias nas máquinas restantes automaticamente!`,
        confirmText: "Derrubar Máquina Agora",
        confirmClass: "btn-danger",
        onConfirm: async () => {
          await fetch(`/dashboard/simulate-node-failure/${nodeId}`, { method: "POST" });
          showToast(`Máquina ${nodeId} caiu! Auto-recuperação em andamento...`);
          fetchStatus();
          fetchLogs();
        }
      });
    }

    fetchSettings();
    fetchStatus();
    loadDirectory("/apresentacao");
    fetchLogs();
    setInterval(() => {
      fetchStatus();
      loadDirectory(currentDir);
      fetchLogs();
      if (inspectedFile) inspectFile(inspectedFile);
    }, 2000);
  </script>
</body>
</html>
"""


@router.get("/", response_class=HTMLResponse)
@router.get("/dashboard", response_class=HTMLResponse)
def web_dashboard():
    """Interface Web visual para acompanhamento em tempo real do cluster e dos arquivos."""
    return HTMLResponse(content=DASHBOARD_HTML)
