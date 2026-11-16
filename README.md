# Sistema Distribuído de Armazenamento de Arquivos (UFS - COMP0470)

Projeto da disciplina de **Sistemas Distribuídos** (Prof. Rafael Oliveira Vasconcelos).

## Como subir o ambiente (1 Controlador + 5 Nós de Armazenamento)

```bash
docker compose up --build -d
```

- **Controlador (Swagger UI / Docs):** http://localhost:8000/docs
- **Status e Métricas do Cluster (RF11):** http://localhost:8000/cluster/status
- **Storage Nodes:** portas `8001` a `8005` (cada nó possui 2 discos simulados: `disk1` e `disk2`).

## Uso da CLI

```bash
# Verificar nós registrados e espaço livre nos discos
python -m client.cli status

# Enviar arquivo (put)
python -m client.cli put ./meu_arquivo.bin /dados/meu_arquivo.bin

# Baixar arquivo (get)
python -m client.cli get /dados/meu_arquivo.bin ./baixado.bin
```

## Divisão de Tarefas da Equipe (4 Integrantes)

| Integrante | Papel Principal | Arquivos no Repositório |
| :--- | :--- | :--- |
| **Pessoa 1** | Metadados, Árvore de Diretórios, Regra de Não Repetição (RF3/RF7), Concorrência (RF8) e Persistência SQLite (RF10) | `controller/database.py`, `controller/metadata_routes.py` |
| **Pessoa 2** | Descoberta Automática (RF6), Heartbeats, Detecção de Falhas e Re-replicação (RF5), Drain (RF7) e Status/Métricas (RF11) | `controller/cluster_routes.py`, `controller/failure_manager.py` |
| **Pessoa 3** | Nó de Armazenamento: Plano de Dados, Gravação/Leitura de Blocos, Verificação SHA-256, Scrubbing em Background (RF4) e Replicação entre Nós | `storage_node/main.py`, `storage_node/disk_manager.py`, `storage_node/node_workers.py` |
| **Pessoa 4** | Cliente CLI (RF2), Divisão em Chunks, Criptografia AES-256-GCM (RF9), Logs Estruturados (RF12) e Docker Compose | `client/cli.py`, `common/*`, `docker-compose.yml`, `Dockerfile` |
