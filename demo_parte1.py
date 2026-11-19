"""Demonstração guiada da Parte 1. Execute --help para consultar as etapas."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

import httpx


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("acao", choices=["preparar", "enviar", "estado", "baixar", "falhar", "aguardar", "religar", "corromper", "eventos", "limpar"])
    parser.add_argument("--repo", default=r"C:\Users\Vênisson Cardoso\OneDrive\Documentos\GitHub\dfs-ufs")
    parser.add_argument("--controlador", default="http://localhost:8000")
    args = parser.parse_args()
    repo = Path(args.repo).resolve()
    if not (repo / "docker-compose.yml").is_file():
        parser.error("--repo deve apontar para a pasta dfs-ufs.")
    folder = repo / "runtime_data" / "demonstracao_parte1"
    state_file = folder / "sessao.json"
    url = args.controlador.rstrip("/")
    env = dict(os.environ, CONTROLLER_URL=url, DFS_CONFIG_PATH=str(repo / "config.yaml"), PYTHONIOENCODING="utf-8")

    def http(method, route, **kwargs):
        r = httpx.request(method, url + route, timeout=15, **kwargs)
        r.raise_for_status()
        return r.json()

    def cli(*items):
        subprocess.run([sys.executable, "-m", "client.cli", *map(str, items)], cwd=repo, env=env, check=True)

    def compose(*items):
        subprocess.run(["docker", "compose", *items], cwd=repo, check=True)

    def save(state):
        state_file.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")

    if args.acao == "preparar":
        status = http("GET", "/cluster/status")
        if status.get("nodes_by_state", {}).get("VIVO") != 5:
            raise RuntimeError("Antes do ensaio, confirme os cinco nós VIVO no painel.")
        folder.mkdir(parents=True, exist_ok=True)
        if state_file.exists():
            print("Sessão de demonstração já existente. Use estado ou limpar antes de preparar outra.")
            return
        token = uuid.uuid4().hex[:10]
        original = folder / f"original_{token}.bin"
        line = b"DCOMP DRIVE UFS | demonstracao de replicacao integridade e recuperacao\n"
        payload = (line * ((5 * 1024 * 1024 // len(line)) + 1))[:5 * 1024 * 1024]
        original.write_bytes(payload)
        state = {"controlador": url, "remoto": f"/demonstracao-parte1/{token}/demo.bin", "original": str(original),
                 "sha256": hashlib.sha256(payload).hexdigest(), "no_parado": None, "parado": False}
        save(state)
        print("Preparado arquivo exclusivo de 5 MiB para a demonstração.")
        print("Destino:", state["remoto"])
        print("SHA-256:", state["sha256"])
        return

    if not state_file.exists():
        raise RuntimeError("Execute preparar primeiro.")
    state = json.loads(state_file.read_text(encoding="utf-8"))
    if state["controlador"] != url:
        raise RuntimeError("Use o mesmo --controlador informado em preparar.")
    remote = state["remoto"]
    if not remote.startswith("/demonstracao-parte1/"):
        raise RuntimeError("Caminho fora do namespace exclusivo da demonstração.")

    def metadata():
        return http("GET", "/files/metadata", params={"path": remote})

    def healthy(meta):
        return meta["state"] == "INTEGRO" and all(
            c["live_replicas_count"] == 3 and len({r["host_id"] for r in c["replicas"]}) == 3
            for c in meta["chunks"]
        )

    def wait_healthy():
        deadline = time.monotonic() + 90
        last = None
        while time.monotonic() < deadline:
            meta = metadata()
            counts = tuple(c["live_replicas_count"] for c in meta["chunks"])
            snapshot = (meta["state"], counts)
            if snapshot != last:
                print(f"Estado={meta['state']} | réplicas por bloco={counts}", flush=True)
                last = snapshot
            excludes_failed = not state["parado"] or all(r["node_id"] != state["no_parado"] for c in meta["chunks"] for r in c["replicas"])
            if healthy(meta) and excludes_failed:
                return meta
            time.sleep(1)
        raise RuntimeError("Não recuperou três réplicas por bloco em 90 s. Consulte os logs.")

    def show():
        meta = metadata()
        print(f"Arquivo: {remote}\nEstado: {meta['state']}\nCifra: {meta['encrypted']}\nBlocos: {meta['chunks_count']}")
        print("SHA-256:", meta["file_hash"])
        for c in meta["chunks"]:
            print(f"Bloco {c['index']}: " + ", ".join(f"{r['node_id']}/{r['disk_id']}" for r in c["replicas"]))
        return meta

    def download():
        target = Path(state["original"]).with_name("baixado_" + Path(state["original"]).name)
        cli("get", remote, target)
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        if digest != state["sha256"]:
            raise RuntimeError("O conteúdo baixado diverge do original.")
        print("SHA-256 confere: SIM\nHash:", digest, flush=True)

    if args.acao == "enviar":
        cli("put", state["original"], remote, "-n", "3", "--encrypt")
        wait_healthy()
        show()
    elif args.acao == "estado":
        show()
    elif args.acao == "baixar":
        download()
    elif args.acao == "falhar":
        if state["parado"]:
            raise RuntimeError("Já existe um nó parado por esta sessão. Use aguardar e religar.")
        meta = metadata()
        if not healthy(meta):
            raise RuntimeError("Aguarde INTEGRO com três máquinas distintas por bloco antes da falha.")
        node = meta["chunks"][0]["replicas"][0]["node_id"]
        if node not in {f"node{i}" for i in range(1, 6)}:
            raise RuntimeError("Nó fora do Compose de demonstração.")
        state.update(no_parado=node, parado=True)
        save(state)
        compose("stop", "--timeout", "1", node)
        print(f"Parada real de {node}; observe SUSPEITO, MORTO e a recuperação no painel.")
    elif args.acao == "aguardar":
        wait_healthy()
        show()
    elif args.acao == "religar":
        if state["parado"]:
            compose("start", state["no_parado"])
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                nodes = http("GET", "/cluster/status")["nodes"]
                if any(n["node_id"] == state["no_parado"] and n["state"] == "VIVO" for n in nodes):
                    state["parado"] = False
                    save(state)
                    print("Nó reintegrado:", state["no_parado"])
                    return
                time.sleep(1)
            raise RuntimeError("O nó iniciou, mas ainda não voltou a VIVO. Consulte os logs.")
        print("Nenhum nó permanece parado por esta sessão.")
    elif args.acao == "corromper":
        meta = wait_healthy()
        c = meta["chunks"][0]
        rep = c["replicas"][0]
        print(f"Alterando uma réplica do arquivo de demonstração em {rep['node_id']}/{rep['disk_id']}.", flush=True)
        compose("exec", "-T", rep["node_id"], "python", "-c",
                "from pathlib import Path; import sys; Path('/data',sys.argv[1],sys.argv[2]+'.chunk').write_bytes(b'DCOMP_DEMO_CORRUPTED')",
                rep["disk_id"], c["chunk_id"])
        download()
        wait_healthy()
        print("Download íntegro e replicação restaurada após corrupção.")
    elif args.acao == "eventos":
        meta = metadata()
        ids = {c["chunk_id"] for c in meta["chunks"]} | {remote, state.get("no_parado")}
        result = subprocess.run(["docker", "compose", "logs", "--no-color", "--since", "10m"], cwd=repo, capture_output=True, text=True, encoding="utf-8", errors="replace", check=True)
        for line in result.stdout.splitlines():
            start = line.find('{')
            if start < 0:
                continue
            try:
                item = json.loads(line[start:])
            except ValueError:
                continue
            if item.get("target_id") in ids and item.get("event") in {"CHUNK_READ_CORRUPTION_DETECTED", "SCRUBBING_CORRUPTION_DETECTED", "NODE_SUSPECT", "NODE_DECLARED_DEAD", "REPLICATION_COMPLETED", "FILE_STATE_CHANGED"}:
                print(json.dumps(item, ensure_ascii=False))
    elif args.acao == "limpar":
        if state["parado"]:
            raise RuntimeError("Execute religar antes da limpeza.")
        r = httpx.delete(url + "/files", params={"path": remote}, timeout=20)
        if r.status_code not in (200, 404):
            r.raise_for_status()
        r = httpx.delete(url + "/dirs", params={"path": remote.rsplit('/', 1)[0]}, timeout=15)
        if r.status_code not in (200, 404):
            r.raise_for_status()
        for local in (Path(state["original"]), Path(state["original"]).with_name("baixado_" + Path(state["original"]).name)):
            if not local.resolve().is_relative_to(folder.resolve()):
                raise RuntimeError("Arquivo fora da pasta de demonstração.")
            local.unlink(missing_ok=True)
        state_file.unlink()
        print("Removidos somente o arquivo, a pasta remota e a sessão desta demonstração.")


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, httpx.HTTPError, subprocess.CalledProcessError) as exc:
        print(f"ERRO: {exc}", file=sys.stderr)
        raise SystemExit(1)
