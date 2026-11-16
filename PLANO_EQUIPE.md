# Plano de Execução em Equipe (4 Integrantes)
**Disciplina:** Sistemas Distribuídos (COMP0470) — UFS (Prof. Rafael Oliveira Vasconcelos)  
**Projeto:** Sistema Distribuído de Armazenamento de Arquivos  
**Prazos:** Parte 1 em **18/11** (Desenvolvimento) | Parte 2 em **30/11** (Testes e Avaliação)

---

## 1. Visão Geral da Arquitetura e Stack Escolhida

Adotamos uma arquitetura inspirada no **HDFS/GFS** com separação estrita entre **Plano de Controle** (Metadados) e **Plano de Dados** (Tráfego de Blocos).

- **Linguagem:** Python 3.11
- **Comunicação:** API REST com `FastAPI` + `uvicorn` (servidor) e `httpx` (cliente)
- **Persistência de Metadados (RF10):** `SQLite` com `journal_mode=WAL` (persistido em volume Docker)
- **Integridade e Criptografia (RF4, RF9):** `hashlib.sha256` + `cryptography` (`AES-256-GCM`)
- **Orquestração:** `Docker` e `Docker Compose` (1 Controlador + 5 Storage Nodes, cada nó com 2 pastas simulando discos independentes)

---

## 2. Divisão de Trabalho e Arquivos por Integrante

Cada integrante é dono de arquivos específicos para evitar conflitos de `git merge`. O contrato de dados já está fixado em `common/schemas.py`.

| Integrante | Papel e Escopo | Arquivos sob sua Responsabilidade | Requisitos Atendidos |
| :--- | :--- | :--- | :--- |
| **Pessoa 1** | **Plano de Controle: Metadados, Alocação e Concorrência** | `controller/database.py`<br>`controller/metadata_routes.py` | **RF1** (arquivos/diretórios), **RF3** (alocação sem repetição de disco/máquina), **RF7** (limite de 90% do disco), **RF8** (locks/concorrência), **RF10** (persistência SQLite) |
| **Pessoa 2** | **Plano de Controle: Cluster, Heartbeats e Auto-Recuperação** | `controller/cluster_routes.py`<br>`controller/failure_manager.py` | **RF5** (detecção por timeout e fila de re-replicação prioritária), **RF6** (descoberta automática e reconciliação), **RF7** (drain de nó), **RF11** (status/métricas) |
| **Pessoa 3** | **Plano de Dados: Storage Node, Discos e Scrubbing** | `storage_node/main.py`<br>`storage_node/disk_manager.py`<br>`storage_node/node_workers.py` | **RF3** (armazenar réplicas), **RF4** (verificar hash na escrita, leitura e *scrubbing* periódico), **RF5** (copiar bloco para outro nó), envio de heartbeats |
| **Pessoa 4** | **Cliente CLI, Criptografia, Logs e Infra Docker** | `client/cli.py`<br>`common/*`<br>`docker-compose.yml` | **RF1/RF2** (CLI completa), **RF4** (retry em outra réplica se corrompido), **RF9** (AES-256-GCM no cliente), **RF12** (logs JSON), **Entregável 4** (Docker 1+5 nós) |

---

## 3. O que cada integrante deve fazer na Parte 1 (Até 18/11)

### 👤 Pessoa 1 — Metadados e Alocação (`controller/metadata_routes.py`)
- **Já pronto no esqueleto:** Modelagem completa do banco SQLite com 7 tabelas em `controller/database.py`.
- **A implementar:**
  1. `POST /files/allocate`: Selecionar `N` discos para cada chunk consultando `storage_nodes` (`state = 'VIVO'`) e `node_disks` (uso < 90%), garantindo **nunca repetir o mesmo `disk_id` nem o mesmo `host_id`**.
  2. `POST /files/confirm-chunk`: Marcar réplica como `ACTIVE` e, ao atingir o quórum `W` em todos os blocos, mudar o arquivo de `EM_ESCRITA` para `INTEGRO` (ou `SUB_REPLICADO`) e liberar o lock.
  3. Rotas de leitura e diretórios: `GET /files/metadata`, `DELETE /files`, `POST /files/rename` (`mv`) e rotas `/dirs` (`mkdir`, `rmdir`, `ls`).

### 👤 Pessoa 2 — Cluster e Re-replicação (`controller/cluster_routes.py` e `failure_manager.py`)
- **Já pronto no esqueleto:** Registro automático (`POST /cluster/register`), recepção de heartbeats (`POST /cluster/heartbeat`), endpoint `/cluster/status` e detecção automática de mudança de estado (`VIVO` -> `SUSPEITO` -> `MORTO`).
- **A implementar:**
  1. **Disparo de Re-replicação (`failure_manager.py`):** Quando um nó for marcado como `MORTO` (ou em `/cluster/report-corruption`), buscar os `chunk_id` afetados, ordenar pelos que têm **menos réplicas vivas**, escolher novo nó/disco destino e chamar `POST /chunks/{id}/replicate` em um nó vivo que possua cópia íntegra.
  2. **Reconciliação no Registro (`register_node`):** Quando um nó retorna após falha enviando `existing_chunks`, descartar blocos obsoletos e aproveitar os íntegros.
  3. **Comando Drain (`POST /cluster/drain/{node_id}`):** Marcar o nó como `ESVAZIANDO` e migrar suas réplicas para outros nós.

### 👤 Pessoa 3 — Storage Node (`storage_node/`)
- **Já pronto no esqueleto:** Gravação e leitura de chunks com validação de SHA-256 (`PUT /chunks/{id}` e `GET /chunks/{id}`), cópia entre nós (`POST /chunks/{id}/replicate`), loop de heartbeat e loop de *scrubbing* periódico em background.
- **A implementar/refinar:**
  1. Apagar blocos listados em `obsolete_chunks_to_delete` na resposta do `/cluster/register`.
  2. Validar os testes de corrupção de arquivo no disco e confirmar a recuperação automática junto com a Pessoa 2.

### 👤 Pessoa 4 — Cliente CLI, Criptografia e Infra (`client/cli.py` e `common/`)
- **Já pronto no esqueleto:** `docker-compose.yml` (1 controlador + 5 nós com 2 discos cada), criptografia AES-256-GCM, logger estruturado JSON e comandos `put`, `get` e `status` na CLI.
- **A implementar:**
  1. Adicionar na CLI (`client/cli.py`) os comandos restantes: `ls`, `mkdir`, `rmdir`, `rm`, `mv`, `stat` e `drain`.
  2. Roteiro e gravação do vídeo de demonstração (até 5 min).

---

## 4. Divisão da Parte 2 — Testes e Avaliação (19/11 a 30/11)

| Integrante | Experimentos e Seções do Relatório de Testes |
| :--- | :--- |
| **Pessoa 1** | **Testes Funcionais + Experimento E4 (Metadados):** Script validando RF1 a RF12 + **E4** (1k, 10k e 100k arquivos pequenos medindo tempo de `ls`, `stat`, boot do controlador e RAM). |
| **Pessoa 2** | **Testes de Tolerância a Falhas + Experimentos E7, E8 e E9:** Injeção de falhas, tempo de detecção/recuperação, janela de vulnerabilidade, **E7** (recuperação de 1, 5 e 10 GB), **E8** (entrada de nó sob carga) e **E9** (gráfico temporal sob falha). |
| **Pessoa 3** | **Capacidade Bruta (Baseline) + Escalabilidade E1, E2 e E3:** Baseline (`dd`, `iperf3`, `ping`) + **E1** (3, 5, 8 e 12 nós), **E2** (1 a 32 clientes simultâneos) e **E3** (arquivos pequenos vs. grandes). |
| **Pessoa 4** | **Sobrecarga E5 e E6 + Gráficos Estatísticos:** **E5** (`N = 1, 2, 3, 4`) + **E6** (impacto de hash e AES-256-GCM) + Script de geração de gráficos com **média e intervalo de confiança de 95%** (3 a 5 repetições). |
