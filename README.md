# Sistema Distribuído de Armazenamento de Arquivos — DComp Drive (UFS - COMP0470)

Projeto da disciplina de **Sistemas Distribuídos** (Prof. Rafael Oliveira Vasconcelos — Universidade Federal de Sergipe).

Sistema distribuído inspirado no HDFS/GFS com separação estrita entre **Plano de Controle** (metadados, alocação, detecção de falhas e re-replicação) e **Plano de Dados** (transferência direta de blocos entre cliente e nós de armazenamento), verificação de integridade com **SHA-256** e criptografia opcional **AES-256-GCM**.

---

## 1. Instalação e Configuração do Ambiente

### Pré-requisitos
- **Docker** e **Docker Compose** (v2+) ou **Python 3.11+**

### Preparando o ambiente Python local

```bash
# 1. Criar e ativar o ambiente virtual
python -m venv .venv

# Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# Linux / macOS / WSL:
source .venv/bin/activate

# 2. Instalar dependências
pip install -r requirements.txt
```

---

## 2. Como Subir o Cluster (1 Controlador + 5 Nós de Armazenamento)

### Opção A: Via Docker Compose (Recomendado para Contêineres)
```bash
docker compose up --build -d
```

### Opção B: Execução Local Multi-Processo (Desenvolvimento e Apresentação)
```bash
python run_local_cluster.py
```

### Popular Dados de Demonstração (Opcional)
```bash
python prepare_presentation.py
```

### Endereços e Interfaces
- **Painel Web Interativo (RF2 Bônus / RF11):** http://localhost:8000 (ou http://localhost:8000/dashboard)
- **Swagger UI / Documentação OpenAPI:** http://localhost:8000/docs
- **Status e Métricas JSON (RF11):** http://localhost:8000/cluster/status (e http://localhost:8000/metrics)
- **Storage Nodes (5 nós com 2 discos cada):** `http://localhost:8001` até `http://localhost:8005`

---

## 3. Exemplos de Uso da CLI (`client.cli`)

```bash
# 1. Verificar estado geral do cluster, nós e discos
python -m client.cli status

# 2. Criar e listar diretórios
python -m client.cli mkdir /projetos/ufs
python -m client.cli ls /projetos

# 3. Enviar arquivo (put) com fator de replicação N=3 e criptografia AES-256-GCM opcional
python -m client.cli put ./README.md /projetos/ufs/README.md -n 3
python -m client.cli put ./README.md /projetos/ufs/secreto.md -n 3 --encrypt

# 4. Consultar metadados detalhados e localização das réplicas (stat)
python -m client.cli stat /projetos/ufs/README.md
python -m client.cli stat /projetos/ufs/README.md --json

# 5. Baixar arquivo (get) validando SHA-256 e decifrando automaticamente
python -m client.cli get /projetos/ufs/README.md ./README_baixado.md

# 6. Renomear ou mover arquivo/diretório (mv)
python -m client.cli mv /projetos/ufs/README.md /projetos/ufs/README_v2.md

# 7. Esvaziar planejadamente um nó antes de manutenção (drain) acompanhando progresso
python -m client.cli drain node1 --watch

# 8. Remover arquivo (rm) e diretório (rmdir)
python -m client.cli rm /projetos/ufs/README_v2.md
python -m client.cli rmdir /projetos/ufs --recursive
```

---

## 4. Executando os Testes Automatizados

```bash
# Testes funcionais de Metadados, Alocação sem repetição, Locks e Persistência (Pessoa 1)
python experiments/test_metadata_p1.py

# Teste Integrado E2E completo (1 Controlador + 5 Storage Nodes + CLI completa)
python experiments/test_e2e_cli.py
```

---

## 5. Divisão de Tarefas da Equipe (4 Integrantes)

| Integrante | Papel Principal | Arquivos no Repositório |
| :--- | :--- | :--- |
| **Pessoa 1** | Metadados, Árvore de Diretórios, Regra de Não Repetição (RF3/RF7), Concorrência (RF8), Persistência SQLite (RF10) e Painel Web (RF2 Bônus) | `controller/database.py`, `controller/metadata_routes.py`, `controller/dashboard_routes.py`, `experiments/test_metadata_p1.py` |
| **Pessoa 2** | Descoberta Automática (RF6), Heartbeats, Detecção de Falhas e Re-replicação (RF5), Drain (RF7) e Status/Métricas (RF11) | `controller/cluster_routes.py`, `controller/failure_manager.py`, `experiments/test_fault_tolerance.py` |
| **Pessoa 3** | Nó de Armazenamento: Plano de Dados, Gravação/Leitura de Blocos, Verificação SHA-256, Scrubbing em Background (RF4) e Replicação entre Nós | `storage_node/main.py`, `storage_node/disk_manager.py`, `storage_node/node_workers.py`, `experiments/baseline.py` |
| **Pessoa 4** | Cliente CLI Completo (RF2), Divisão em Chunks, Criptografia AES-256-GCM (RF9), Logs Estruturados (RF12) e Docker Compose | `client/cli.py`, `common/*`, `docker-compose.yml`, `Dockerfile`, `README.md` |
