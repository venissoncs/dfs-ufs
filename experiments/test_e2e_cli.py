"""
Teste Integrado de Ponta a Ponta (E2E) das 4 Pessoas:
Sobe 1 Controlador (Pessoas 1 e 2) + 5 Storage Nodes reais com 2 discos cada (Pessoa 3)
e executa todos os comandos da CLI (Pessoa 4):
1. status (5 nós vivos, 10 discos)
2. mkdir e ls
3. put de arquivo real (dividido em múltiplos blocos + criptografia AES-256-GCM)
4. stat (verificando N=3 sem repetição de disco/máquina e estado INTEGRO)
5. get (baixando e comparando SHA-256 byte a byte)
6. Injeção de corrupção em disco + leitura via CLI com fallback automático e auto-reparo
7. Queda de um nó (node1) + re-replicação automática para outro nó vivo
8. mv, rm e rmdir via CLI
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

REPO_DIR = Path(__file__).resolve().parent.parent
TMP_DIR = Path(tempfile.mkdtemp(prefix="dfs_e2e_full_"))


def run_cli(*args: str, env: dict) -> subprocess.CompletedProcess:
    cmd = [sys.executable, "-m", "client.cli", *args]
    res = subprocess.run(cmd, cwd=str(REPO_DIR), env=env, capture_output=True, text=True)
    if res.returncode != 0:
        print("CLI STDERR:", res.stderr)
        print("CLI STDOUT:", res.stdout)
    assert res.returncode == 0, f"Comando CLI falhou: {args}"
    return res


def main():
    # Prepara config.yaml de teste rápido (chunks de 1 KB, criptografia ON, heartbeat 1s)
    cfg_text = """
replication_factor: 3
write_quorum: 2
allow_under_replicated_writes: true
chunk_size_bytes: 1024
hash_algorithm: "sha256"
encryption:
  enabled: true
  algorithm: "AES-256-GCM"
  key_hex: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
heartbeat:
  interval_sec: 1
  suspect_timeout_sec: 3
  dead_timeout_sec: 5
storage:
  disk_usage_limit_percent: 90.0
  scrubbing_interval_sec: 4
  max_concurrent_replications: 3
  repair_scan_interval_sec: 1
  placement_policy: "most_free_space"
"""
    cfg_path = TMP_DIR / "config.yaml"
    cfg_path.write_text(cfg_text.strip(), encoding="utf-8")
    db_path = TMP_DIR / "controller.db"

    base_env = dict(
        os.environ,
        PYTHONPATH=str(REPO_DIR),
        DFS_CONFIG_PATH=str(cfg_path),
        CONTROLLER_DB_PATH=str(db_path),
        CONTROLLER_URL="http://127.0.0.1:18000",
        PYTHONIOENCODING="utf-8",
    )

    procs = {}
    logs = {}

    def start_proc(name: str, module: str, port: int, extra_env: dict):
        f = open(TMP_DIR / f"{name}.log", "a", encoding="utf-8")
        logs[name] = f
        procs[name] = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
            cwd=str(REPO_DIR),
            env=dict(base_env, **extra_env),
            stdout=f,
            stderr=f,
        )

    try:
        print("1. Subindo Controlador (porta 18000) e 5 Storage Nodes (18001..18005)...")
        start_proc("controller", "controller.main:app", 18000, {})
        time.sleep(2.0)

        for i in range(1, 6):
            d1 = TMP_DIR / f"node{i}_disk1"
            d2 = TMP_DIR / f"node{i}_disk2"
            start_proc(
                f"node{i}",
                "storage_node.main:app",
                18000 + i,
                {
                    "NODE_ID": f"node{i}",
                    "HOST_ID": f"machine-{i}",
                    "NODE_URL": f"http://127.0.0.1:{18000 + i}",
                    "DISKS": f"disk1:{d1},disk2:{d2}",
                },
            )
        time.sleep(3.5)

        # Verifica status via CLI
        st_out = run_cli("status", env=base_env).stdout
        st_data = json.loads(st_out)
        assert st_data["nodes_by_state"].get("VIVO") == 5, f"Esperava 5 nós vivos: {st_data}"
        print("   [OK] 5 Storage Nodes registrados e VIVOS (10 discos ativos).")

        # 2. Testa mkdir e ls via CLI
        run_cli("mkdir", "/equipe4/testes", env=base_env)
        ls_out = run_cli("ls", "/equipe4", env=base_env).stdout
        assert "testes/" in ls_out
        print("   [OK] CLI mkdir e ls funcionando.")

        # 3. Testa put de arquivo de 3.5 KB (4 chunks de <=1 KB cifrados com AES-256-GCM)
        src_file = TMP_DIR / "original.bin"
        original_bytes = os.urandom(3500)
        src_file.write_bytes(original_bytes)
        run_cli("put", str(src_file), "/equipe4/testes/dados.bin", "-n", "3", env=base_env)
        print("   [OK] CLI put concluiu upload de 4 chunks cifrados com N=3.")

        # 4. Testa stat via CLI (--json)
        stat_json = json.loads(run_cli("stat", "/equipe4/testes/dados.bin", "--json", env=base_env).stdout)
        # W=2 confirma a escrita; a terceira cópia é concluída em background.
        deadline = time.monotonic() + 30
        while stat_json["state"] != "INTEGRO" and time.monotonic() < deadline:
            time.sleep(0.5)
            stat_json = httpx.get("http://127.0.0.1:18000/files/metadata", params={"path": "/equipe4/testes/dados.bin"}).json()
        assert stat_json["state"] == "INTEGRO"
        assert stat_json["chunks_count"] == 4
        assert stat_json["encrypted"] is True
        for ch in stat_json["chunks"]:
            hosts = {r["host_id"] for r in ch["replicas"]}
            assert len(hosts) == 3, f"Esperava 3 máquinas distintas: {hosts}"
        print("   [OK] CLI stat confirmou estado INTEGRO e 3 máquinas distintas por bloco.")

        # 5. Testa get via CLI e compara SHA-256
        dst_file = TMP_DIR / "baixado.bin"
        run_cli("get", "/equipe4/testes/dados.bin", str(dst_file), env=base_env)
        assert dst_file.read_bytes() == original_bytes
        print("   [OK] CLI get baixou, validou SHA-256 e decifrou AES-256-GCM com 100% de fidelidade.")

        # Exercita o JavaScript real do painel com WebCrypto/fetch e um DOM mínimo.
        node_binary = os.getenv("NODE_BINARY") or shutil.which("node")
        if node_binary:
            browser = subprocess.run([node_binary, str(REPO_DIR / "experiments/test_browser_transfers.cjs"), "http://127.0.0.1:18000"],
                                     cwd=REPO_DIR, capture_output=True, text=True, encoding="utf-8", timeout=90)
            assert browser.returncode == 0, browser.stdout + browser.stderr
            print(browser.stdout.strip())
            browser_copy = TMP_DIR / "browser_copy.bin"
            run_cli("get", "/browser/direct.bin", str(browser_copy), env=base_env)
            assert browser_copy.read_bytes() == bytes(i % 256 for i in range(8192))
            print("   [OK] CLI decifrou o arquivo produzido pelo WebCrypto do painel.")
        else:
            print("   [SKIP] Node.js ausente: teste do JavaScript do painel não executado.")

        # 6. Corrompe 1 réplica no disco e lê via CLI (deve fazer fallback transparente e reparar)
        first_chunk = stat_json["chunks"][0]
        rep0 = first_chunk["replicas"][0]
        corrupt_path = TMP_DIR / f"{rep0['node_id']}_{rep0['disk_id']}" / f"{first_chunk['chunk_id']}.chunk"
        corrupt_path.write_bytes(b"CORROMPIDO_PROPOSITALMENTE")

        dst_file2 = TMP_DIR / "baixado_apos_corrupcao.bin"
        run_cli("get", "/equipe4/testes/dados.bin", str(dst_file2), env=base_env)
        assert dst_file2.read_bytes() == original_bytes
        time.sleep(2.5)
        stat_after_corrupt = json.loads(run_cli("stat", "/equipe4/testes/dados.bin", "--json", env=base_env).stdout)
        assert stat_after_corrupt["state"] == "INTEGRO"
        print("   [OK] Corrupção detectada na leitura, fallback executado e bloco re-replicado automaticamente.")

        # 7. Derruba node1 e aguarda auto-recuperação (RF5)
        procs["node1"].kill()
        procs["node1"].wait()
        recovered = False
        for _ in range(25):
            time.sleep(0.5)
            cur_stat = json.loads(run_cli("stat", "/equipe4/testes/dados.bin", "--json", env=base_env).stdout)
            if cur_stat["state"] == "INTEGRO" and all(c["live_replicas_count"] == 3 for c in cur_stat["chunks"]):
                if not any(r["node_id"] == "node1" for c in cur_stat["chunks"] for r in c["replicas"]):
                    recovered = True
                    break
        assert recovered, "Arquivo não restaurou 3 réplicas fora do node1 a tempo"
        print("   [OK] Falha do node1 detectada e todas as réplicas restauradas em nós vivos.")

        # Falha de disco isolado: a pasta some, mas o processo e o outro disco continuam vivos.
        disk_rep = cur_stat["chunks"][0]["replicas"][0]
        disk_dir = TMP_DIR / f"{disk_rep['node_id']}_{disk_rep['disk_id']}"
        offline_dir = disk_dir.with_name(disk_dir.name + "_offline")
        assert disk_dir.resolve().is_relative_to(TMP_DIR.resolve())
        assert offline_dir.resolve().is_relative_to(TMP_DIR.resolve())
        disk_dir.rename(offline_dir)
        deadline = time.monotonic() + 30
        disk_recovered = False
        while time.monotonic() < deadline:
            time.sleep(0.5)
            disk_meta = httpx.get("http://127.0.0.1:18000/files/metadata", params={"path": "/equipe4/testes/dados.bin"}).json()
            has_failed_disk = any(r["node_id"] == disk_rep["node_id"] and r["disk_id"] == disk_rep["disk_id"]
                                  for c in disk_meta["chunks"] for r in c["replicas"])
            if disk_meta["state"] == "INTEGRO" and not has_failed_disk:
                disk_recovered = True
                break
        assert disk_recovered, "Falha isolada de disco não foi reparada"
        assert not disk_dir.exists(), "O storage recriou indevidamente o disco perdido"
        disk_download = TMP_DIR / "after_disk_failure.bin"
        run_cli("get", "/equipe4/testes/dados.bin", str(disk_download), env=base_env)
        assert disk_download.read_bytes() == original_bytes
        offline_dir.rename(disk_dir)
        print("   [OK] Disco perdido detectado sem recriar pasta; réplicas restauradas e conteúdo preservado.")

        # 8. Testa mv, rm e rmdir via CLI
        run_cli("mv", "/equipe4/testes/dados.bin", "/equipe4/dados_movidos.bin", env=base_env)
        run_cli("rmdir", "/equipe4/testes", env=base_env)
        run_cli("rm", "/equipe4/dados_movidos.bin", env=base_env)
        ls_after = run_cli("ls", "/equipe4", env=base_env).stdout
        assert "dados_movidos.bin" not in ls_after
        print("   [OK] CLI mv, rmdir e rm funcionando perfeitamente.")

        print("\n=== TESTE E2E COMPLETO (PESSOAS 1, 2, 3 E 4) PASSOU 100%! ===")
    finally:
        for p in procs.values():
            try:
                p.kill()
            except Exception:
                pass
        for f in logs.values():
            try:
                f.close()
            except Exception:
                pass
        shutil.rmtree(TMP_DIR, ignore_errors=True)


if __name__ == "__main__":
    main()
