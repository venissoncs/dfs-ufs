# Plano de Execução em Equipe (4 Integrantes)
**Disciplina:** Sistemas Distribuídos (COMP0470) — UFS (Prof. Rafael Oliveira Vasconcelos)  
**Projeto:** Sistema Distribuído de Armazenamento de Arquivos — DComp Drive  
**Prazos:** Parte 1 em **18/11** (Desenvolvimento) | Parte 2 em **30/11** (Testes e Avaliação)

---

## 1. Visão Geral da Arquitetura e Stack Escolhida

Adotamos uma arquitetura inspirada no **HDFS/GFS** com separação estrita entre **Plano de Controle** (Metadados) e **Plano de Dados** (Tráfego de Blocos).

- **Linguagem:** Python 3.11+
- **Comunicação:** API REST com `FastAPI` + `uvicorn` (servidor) e `httpx` (cliente)
- **Persistência de Metadados (RF10):** `SQLite` com `journal_mode=WAL` (persistido em volume Docker)
- **Integridade e Criptografia (RF4, RF9):** `hashlib.sha256` + `cryptography` (`AES-256-GCM`)
- **Orquestração:** `Docker` e `Docker Compose` (1 Controlador + 5 Storage Nodes, cada nó com 2 pastas simulando discos independentes)

---

## 2. Divisão de Trabalho e Arquivos por Integrante

| Integrante | Papel e Escopo | Arquivos sob sua Responsabilidade | Requisitos Atendidos |
| :--- | :--- | :--- | :--- |
| **Vênisson Cardoso dos Santos** | **Plano de Controle: Metadados, Alocação, Concorrência e Painel Web** | `controller/database.py`<br>`controller/metadata_routes.py`<br>`controller/dashboard_routes.py` | **RF1** (arquivos/diretórios), **RF2 Bônus** (Dashboard Web), **RF3** (alocação sem repetição), **RF7** (limite de 90%), **RF8** (locks/concorrência), **RF10** (persistência SQLite) |
| **Filipe de Carvalho Godoy** | **Plano de Controle: Cluster, Heartbeats e Auto-Recuperação** | `controller/cluster_routes.py`<br>`controller/failure_manager.py` | **RF5** (detecção por timeout e fila de re-replicação prioritária), **RF6** (descoberta automática e reconciliação), **RF7** (drain de nó), **RF11** (status/métricas) |
| **Augusto Cesar Honorato dos Santos** | **Plano de Dados: Storage Node, Discos e Scrubbing** | `storage_node/main.py`<br>`storage_node/disk_manager.py`<br>`storage_node/node_workers.py` | **RF3** (armazenar réplicas), **RF4** (verificar hash na escrita, leitura e *scrubbing* periódico), **RF5** (copiar bloco para outro nó), envio de heartbeats |
| **Yasmim de Andrade Lima** | **Cliente CLI, Criptografia, Logs e Infra Docker** | `client/cli.py`<br>`common/*`<br>`docker-compose.yml` | **RF1/RF2** (CLI completa), **RF4** (retry em outra réplica se corrompido), **RF9** (AES-256-GCM no cliente), **RF12** (logs JSON), **Entregável 4** (Docker 1+5 nós) |

---

## 3. Divisão da Parte 2 — Testes e Avaliação (Entrega 30/11 — 40% da Nota)

| Integrante | Experimentos e Seções do Relatório de Testes |
| :--- | :--- |
| **Vênisson Cardoso dos Santos** | **Guia de Testes Funcionais + Experimento E4 (Metadados):** Script validando RF1 a RF12 com tabela de evidências (`experiments/run_part2_functional_and_e4.py`) + **E4** (1k, 10k e 100k arquivos pequenos medindo tempo de `ls`, `stat`, boot do controlador e RAM com média e IC 95%). |
| **Filipe de Carvalho Godoy** | **Testes de Tolerância a Falhas + Experimentos E7, E8 e E9:** Injeção de falhas, tempo de detecção/recuperação, janela de vulnerabilidade, **E7** (recuperação de 1, 5 e 10 GB), **E8** (entrada de nó sob carga) e **E9** (gráfico temporal sob falha). |
| **Augusto Cesar Honorato dos Santos** | **Capacidade Bruta (Baseline) + Escalabilidade E1, E2 e E3:** Baseline (`dd`, `iperf3`, `ping`) + **E1** (3, 5, 8 e 12 nós), **E2** (1 a 32 clientes simultâneos) e **E3** (arquivos pequenos vs. grandes). |
| **Yasmim de Andrade Lima** | **Sobrecarga E5 e E6 + Gráficos Estatísticos:** **E5** (`N = 1, 2, 3, 4`) + **E6** (impacto de hash e AES-256-GCM) + Geração de gráficos com **média e intervalo de confiança de 95%** (3 a 5 repetições). |
