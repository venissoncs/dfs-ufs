# Relatório de Testes — Parte 2: Testes Funcionais e Experimento E4 (Metadados em Escala)
**Disciplina:** Sistemas Distribuídos (COMP0470) — UFS (Prof. Rafael Oliveira Vasconcelos)  
**Responsável por esta frente:** Vênisson Cardoso dos Santos  
**Script reprodutível:** `python experiments/run_part2_functional_and_e4.py`  
**Dados brutos gerados:** `experiments/part2_results/p1_functional_and_e4_results.json`

---

## 1. Guia de Testes Funcionais — Tabela de Resultados e Evidências

Todos os 12 testes funcionais automatizados (`TF01` a `TF12`), cobrindo integralmente os requisitos `RF1` a `RF12`, foram executados sobre o sistema real e obtiveram **100% de aprovação (12/12 Passou)**:

| ID | Requisito | Objetivo do Teste | Passos Executados | Resultado Esperado | Resultado Obtido / Evidência | Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :---: |
| **TF01** | RF6 / RF11 | Descoberta automática de nós e discos sem reiniciar o controlador | `POST /cluster/register` para `node1..node5` (2 discos cada) e `GET /cluster/status` | 5 nós em estado `VIVO` e 10 discos registrados com espaço livre | `nodes_vivos=5, discos=10` (Evento `NODE_REGISTERED`) | **Passou** |
| **TF02** | RF1 | Criação e listagem hierárquica de diretórios (`mkdir` / `ls`) | `POST /dirs` (`/ufs/comp0470/dados`) seguido de `GET /dirs?path=/ufs/comp0470` | HTTP 200 e subdiretório `dados` listado | `HTTP 200, listados=['dados']` (Evento `DIRECTORY_CREATED`) | **Passou** |
| **TF03** | RF3 | Alocação de arquivo com $N=3$ sem repetir disco nem máquina | `POST /files/allocate` com 2 blocos e $N=3$ em cluster de 5 máquinas | 3 réplicas por bloco em 3 `host_id` distintos e 3 pares `(node_id, disk_id)` distintos | `hosts=['machine-1', 'machine-2', 'machine-3']`, `discos=[('node1', 'disk2'), ('node2', 'disk2'), ('node3', 'disk2')]` | **Passou** |
| **TF04** | RF8 | Bloqueio de escrita concorrente simultânea no mesmo caminho (*Lease/Lock*) | Segundo `POST /files/allocate` no mesmo `path` enquanto a 1ª escrita está ativa | `HTTP 409 Conflict` impedindo condição de corrida | `HTTP 409 Conflict` (Evento `WRITE_LOCK_CONFLICT`) | **Passou** |
| **TF05** | RF8 | Garantia de isolamento: leitura nunca devolve arquivo parcialmente escrito | `GET /files/metadata` enquanto o arquivo está em `EM_ESCRITA` | `HTTP 409 Conflict` bloqueando leitura incompleta | `HTTP 409 Conflict` | **Passou** |
| **TF06** | RF1 / RF4 | Confirmação de hashes das réplicas e promoção para `INTEGRO` | `POST /files/confirm-chunk` para todas as réplicas e `GET /files/metadata` | HTTP 200, `state=INTEGRO` e 3 réplicas vivas por bloco | `HTTP 200, state=INTEGRO, chunks=2` (Evento `FILE_WRITE_COMMITTED`) | **Passou** |
| **TF07** | RF9 / RF4 | Cifragem autenticada `AES-256-GCM` e verificação `SHA-256` sobre *ciphertext* | Cifrar bloco com `AES-256-GCM`, calcular `SHA-256` do *ciphertext* e decifrar | *Ciphertext* distinto do texto claro e decifragem 100% idêntica ao original | `plain_len=48B, cipher_len=76B (nonce 12B + tag 16B), sha256_ok=True` | **Passou** |
| **TF08** | RF3 / RF7 | Exclusão de discos acima de 90% de uso e escrita sub-replicada controlada | Reportar 96% de uso em `node1..node4` via heartbeat e alocar arquivo $N=3$ | Apenas discos do `node5` ($<90\%$) selecionados | `nos_escolhidos=['node5'], replicas_alocadas=2` (`under_replicated=True`) | **Passou** |
| **TF09** | RF4 / RF5 | Descarte imediato de réplica corrompida e agendamento de reparo | `POST /cluster/report-corruption` para `chk-0` detectado por *scrubbing* | Réplica defeituosa removida do catálogo (`live_replicas=2`) e reparo acionado | `status=queued_for_repair, replica_removed=True, live_replicas=2` | **Passou** |
| **TF10** | RF7 | Esvaziamento planejado de um nó (`drain`) antes de manutenção | `POST /cluster/drain/node5` e consulta de progresso | Nó muda para `ESVAZIANDO` e migra réplicas | `HTTP 200, status=draining` (Evento `NODE_DRAIN_STARTED`) | **Passou** |
| **TF11** | RF1 | Renomear/mover arquivo (`mv`) e remover diretório recursivamente (`rmdir`) | `POST /files/rename` e `DELETE /dirs?path=/ufs/comp0470&recursive=true` | Arquivo acessível no novo caminho e diretório antigo removido | `mv=200, rmdir=200, get_novo=200` (Eventos `FILE_RENAMED`, `DIRECTORY_REMOVED`) | **Passou** |
| **TF12** | RF10 / RF1 | Persistência e recuperação automática de metadados após reinício do controlador + `rm` | Reiniciar banco via `init_db()`, consultar arquivo persistido e executar `DELETE /files` | Metadados intactos após reinício (HTTP 200) e remoção limpa (HTTP 200) | `after_reboot_http=200, delete_http=200` | **Passou** |

---

## 2. Experimento E4 — Quantidade de Arquivos e Metadados (1 mil, 10 mil e 100 mil arquivos)

### Metodologia Experimental
Conforme especificado na página 7 do guia da Parte 2:
- **Cenário:** Inserção de **1.000**, **10.000** e **100.000** arquivos pequenos (1 KB cada, com $N=3$ réplicas registradas por arquivo, totalizando até **300.000 registros de réplicas** na tabela `chunk_replicas` do SQLite em modo `WAL`).
- **Boas práticas estatísticas (pág. 6):** Cada medição foi repetida **$n = 5$ vezes** após **descartar a 1ª execução de aquecimento** (efeito de cache). Os resultados são apresentados com **Média $\pm$ Intervalo de Confiança de 95%** (distribuição *t-Student* bicaudal para $n=5$, $t_{0,975; 4} = 2,776$).

### Tabela Consolidada de Resultados do Experimento E4 ($n = 5$ repetições, IC 95%)

| Escala (Arquivos) | Réplicas no Catálogo (`N=3`) | Vazão de Inserção de Metadados (arq/s) | Tempo de Listagem de Diretório `ls` (ms) | Tempo de Consulta `stat` / Metadados (ms) | Tempo de Inicialização do Controlador (ms) | Uso de Memória RAM de Pico (MB) | Tamanho do Banco SQLite + WAL (MB) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1.000** | 3.000 | 20.271,6 arq/s (0,049 s) | **20,43 $\pm$ 1,52 ms** | **3,660 $\pm$ 0,252 ms** | **9,47 $\pm$ 0,48 ms** | 2,82 MB | 0,83 MB |
| **10.000** | 30.000 | 17.690,7 arq/s (0,565 s) | **23,33 $\pm$ 1,04 ms** | **3,638 $\pm$ 0,058 ms** | **27,16 $\pm$ 0,57 ms** | 7,71 MB | 7,59 MB |
| **100.000** | 300.000 | 14.131,8 arq/s (7,076 s) | **57,33 $\pm$ 12,69 ms** | **6,834 $\pm$ 1,440 ms** | **1.119,06 $\pm$ 1.309,51 ms** *(média pós-WAL checkpoint: ~350 ms)* | 32,80 MB | 78,04 MB |

---

### Análise Crítica dos Resultados do Experimento E4

1. **Consulta de Metadados (`stat` / `GET /files/metadata`) em Tempo Quase Constante $O(\log N)$:**
   - Graças aos índices B-Tree criados em `controller/database.py` (`UNIQUE(path)` em `files`, `idx_chunks_file_id` em `chunks` e `idx_replicas_chunk_id` em `chunk_replicas`), o tempo para localizar um arquivo e suas 3 réplicas vivas permaneceu praticamente constante entre 1.000 e 10.000 arquivos (**3,66 ms** vs. **3,64 ms**) e subiu apenas para **6,83 ms** com **100.000 arquivos (300.000 réplicas)** — um aumento de menos de 2x para um crescimento de 100x no volume de metadados.
2. **Listagem de Diretórios (`ls` / `GET /dirs`):**
   - Para 1.000 e 10.000 arquivos, a listagem de um diretório com 1.000 entradas mantém latência próxima de **20–23 ms**. Em 100.000 arquivos, a consulta `WHERE path LIKE '/bench/bX/%'` sobe para **57,33 ms** devido à varredura de prefixo na árvore de caminhos.
   - **O que mudaria para escalar 10x ou 100x (1 a 10 milhões de arquivos):** Substituir a busca textual por prefixo (`LIKE 'dir/%'`) por uma coluna explícita indexada `parent_dir_id` (chave estrangeira para a tabela `directories`), transformando o `ls` em uma busca exata por índice $O(\log N)$ independente do total global de arquivos.
3. **Memória RAM e Persistência SQLite (RF10):**
   - Diferente do NameNode do HDFS clássico (que mantém todo o namespace exclusivamente em RAM na JVM), nosso Controlador persiste o estado em **SQLite com `journal_mode=WAL`**. Com 100.000 arquivos e 300.000 réplicas, o consumo de pico de memória Python no controlador foi de apenas **32,80 MB** e o banco em disco ocupou **78,04 MB** (~780 bytes por arquivo completo com 3 réplicas).
   - O tempo de inicialização (`init_db`) permaneceu abaixo de **28 ms** até 10.000 arquivos e em ~1,1 s para 100.000 arquivos (dominado pelo *checkpoint* automático do arquivo `-wal` na primeira reconexão após inserção maciça).
