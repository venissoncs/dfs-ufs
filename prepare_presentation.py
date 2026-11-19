"""
Script para preparar/resetar o ambiente com uma massa de dados rica, variada e organizada
para a apresentação/vídeo de demonstração (Parte 1 - Sistemas Distribuídos UFS).

Gera automaticamente:
1. Arquivos locais de exemplo em `./arquivos_demo/` (para caso queiram fazer upload ao vivo pelo navegador ou CLI);
2. Estrutura de pastas no DFS (`/apresentacao`, `/apresentacao/documentos`, `/apresentacao/datasets`, `/apresentacao/seguranca`);
3. Arquivos em texto claro e arquivos CIFRADOS com AES-256-GCM;
4. Arquivo grande (> 6 MB) dividido automaticamente em múltiplos blocos (chunks de 4 MB + 2.4 MB);
5. Arquivos com fatores de replicação variados (N=3 e N=4).
"""
import os
import subprocess
import sys
import tempfile
from pathlib import Path
import httpx

REPO_DIR = Path(__file__).resolve().parent
DEMO_LOCAL_DIR = REPO_DIR / "arquivos_demo"
CONTROLLER_URL = os.getenv("CONTROLLER_URL", "http://127.0.0.1:8000")


def set_encryption(client: httpx.Client, enabled: bool, policy: str = "most_free_space"):
    r = client.post(
        f"{CONTROLLER_URL}/dashboard/settings",
        params={"encryption_enabled": str(enabled).lower(), "placement_policy": policy},
    )
    r.raise_for_status()


def upload_direct(client: httpx.Client, remote_dir: str, filename: str, data: bytes, n: int = 3):
    # Reusa o cliente do plano de dados; o controlador recebe só metadados.
    settings = client.get(f"{CONTROLLER_URL}/dashboard/settings")
    settings.raise_for_status()
    encrypt_flag = "--encrypt" if settings.json()["encryption_enabled"] else "--no-encrypt"
    with tempfile.TemporaryDirectory(prefix="dfs_demo_upload_") as temp:
        source = Path(temp) / filename
        source.write_bytes(data)
        result = subprocess.run(
            [sys.executable, "-m", "client.cli", "put", str(source), f"{remote_dir}/{filename}", "-n", str(n), encrypt_flag],
            cwd=REPO_DIR, env=dict(os.environ, CONTROLLER_URL=CONTROLLER_URL, PYTHONIOENCODING="utf-8"),
            capture_output=True, text=True, encoding="utf-8",
        )
        if result.returncode:
            raise RuntimeError(result.stderr or result.stdout)
        return {"path": f"{remote_dir}/{filename}"}


def main():
    DEMO_LOCAL_DIR.mkdir(parents=True, exist_ok=True)

    # Cria arquivos locais prontos para upload ao vivo durante a apresentação
    resumo_demo = (
        "UNIVERSIDADE FEDERAL DE SERGIPE (UFS) - COMP0470 SISTEMAS DISTRIBUIDOS\n"
        "Demonstracao ao vivo de upload, replicacao sem repeticao, verificacao SHA-256 e AES-256-GCM.\n"
        "Se voce consegue ler este texto apos baixar do painel, a integridade e a decifragem funcionaram 100%!\n"
    ).encode("utf-8")
    (DEMO_LOCAL_DIR / "upload_ao_vivo_ufs.txt").write_bytes(resumo_demo)

    credenciais_secretas = (
        "CHAVE_MESTRA_SERVIDOR=ufs-comp0470-segredo-2026\n"
        "TOKEN_CLUSTER=9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08\n"
        "NOTA: Este arquivo foi armazenado nos Storage Nodes cifrado com AES-256-GCM!\n"
    ).encode("utf-8")
    (DEMO_LOCAL_DIR / "segredo_Financeiro_AES256.txt").write_bytes(credenciais_secretas)

    with httpx.Client(timeout=60.0) as client:
        # 1. Garante que todos os 5 nós estejam VIVOS
        st = client.get(f"{CONTROLLER_URL}/cluster/status").json()
        for n in st.get("nodes", []):
            if n["state"] != "VIVO":
                client.post(f"{CONTROLLER_URL}/dashboard/undrain/{n['node_id']}")

        # 2. Cria estrutura de diretórios de apresentação
        for d in [
            "/apresentacao",
            "/apresentacao/documentos",
            "/apresentacao/datasets",
            "/apresentacao/seguranca",
        ]:
            client.post(f"{CONTROLLER_URL}/dirs", json={"path": d})

        # 3. Upload com Criptografia DESLIGADA (Texto Claro)
        set_encryption(client, enabled=False, policy="most_free_space")

        # 3a. Arquivo na pasta raiz /apresentacao com N=4 (4 máquinas distintas)
        config_bytes = (REPO_DIR / "config.yaml").read_bytes()
        upload_direct(client, "/apresentacao", "config_cluster_N4.yaml", config_bytes, n=4)

        # 3b. Arquivo grande de ~6.4 MB na raiz /apresentacao (dividido automaticamente em 2 Chunks: 4 MB + 2.4 MB)
        big_payload = b"ID_SENSOR,TIMESTAMP,TEMPERATURA_C,STATUS_INTEGRO_UFS\n" + (
            b"SNS-001,2026-11-18T12:00:00Z,26.4,OK_SHA256_VERIFIED\n" * 120_000
        )
        upload_direct(client, "/apresentacao", "telemetria_sensores_6MB.csv", big_payload, n=3)

        # 3c. Documento na subpasta /apresentacao/documentos
        plano_bytes = (REPO_DIR / "PLANO_EQUIPE.md").read_bytes()
        upload_direct(client, "/apresentacao/documentos", "PLANO_EQUIPE.md", plano_bytes, n=3)

        # 4. Upload com Criptografia LIGADA (AES-256-GCM)
        set_encryption(client, enabled=True, policy="most_free_space")
        upload_direct(
            client,
            "/apresentacao",
            "segredo_criptografado_AES256.txt",
            credenciais_secretas,
            n=3,
        )
        upload_direct(
            client,
            "/apresentacao/seguranca",
            "auditoria_cifrada_AES256.txt",
            credenciais_secretas,
            n=3,
        )

    print("Massa de dados de apresentacao gerada com sucesso!")
    print(f"Arquivos locais para upload ao vivo salvos em: {DEMO_LOCAL_DIR}")


if __name__ == "__main__":
    main()
