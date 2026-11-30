# Relatório Técnico — Parte 2: Avaliação de Sobrecarga (Experimentos E5 e E6)

**Responsável:** Yasmim de Andrade Lima Sales (Sobrecarga E5 e E6 + Gráficos Estatísticos)  
**Disciplina:** Sistemas Distribuídos (`COMP0470`) — Universidade Federal de Sergipe (UFS)  
**Artefatos:** `experiments/run_part2_overhead_e5_e6.py` | `experiments/part2_results/p4_overhead/`

---

## 1. Metodologia Experimental e Rigor Estatístico

Para avaliar o custo real dos mecanismos de tolerância a falhas (replicação síncrona por quórum) e de segurança/integridade (SHA-256 e AES-256-GCM) do `dfs-ufs`, todos os ensaios foram conduzidos sob o mesmo protocolo controlado:

- **Topologia:** Cluster local orquestrado via `LocalCluster` com 1 *Controller* e 5 *Storage Nodes* independentes (cada nó operando com 2 discos virtuais `disk1` e `disk2`).
- **Carga de Trabalho:** Arquivo binário aleatório (`os.urandom`) de **20 MiB** (`20.971.520 bytes`), particionado em *chunks* de **4 MiB** (5 blocos por transferência).
- **Protocolo de Repetição:** Para cada ponto experimental foram executadas **6 rodadas** (`run 0` a `run 5`), descartando-se a primeira rodada (`run 0`) como *warm-up* (inicialização de conexões HTTP, alocação de buffers e cache de sistema operacional).
- **Métricas Estatísticas:** As 5 amostras válidas (`n = 5`) foram sumarizadas por **média aritmética** e **Intervalo de Confiança de 95% (IC 95%)** baseado na distribuição *t*-Student (`t_{0.975, gl=4} = 2.776`).

---

## 2. Experimento E5 — Custo da Replicação ($N = 1, 2, 3, 4$)

No Experimento E5, variou-se o fator de replicação $N \in \{1, 2, 3, 4\}$ com quórum síncrono igual a $N$ (`write_quorum = N`), habilitando verificação completa de integridade SHA-256 sem criptografia.

### 2.1 Resultados Consolidados (Média $\pm$ IC 95%, $n = 5$)

| Fator de Replicação ($N$) | Vazão de Escrita — PUT (MB/s) | Vazão de Leitura — GET (MB/s) | Sobrecarga de Armazenamento (`disco / original`) |
| :--- | :---: | :---: | :---: |
| **$N = 1$** (Sem redundância) | $5{,}36 \pm 0{,}60$ | $76{,}35 \pm 12{,}08$ | $1{,}00 \pm 0{,}00\times$ |
| **$N = 2$** (1 réplica extra) | $3{,}45 \pm 0{,}43$ | $73{,}48 \pm 3{,}50$ | $2{,}00 \pm 0{,}00\times$ |
| **$N = 3$** (Padrão do sistema) | $1{,}98 \pm 0{,}42$ | $76{,}26 \pm 34{,}15$ | $3{,}00 \pm 0{,}00\times$ |
| **$N = 4$** (Alta redundância) | $1{,}59 \pm 0{,}16$ | $69{,}93 \pm 9{,}08$ | $4{,}00 \pm 0{,}00\times$ |

Visualização gerada em `experiments/part2_results/p4_overhead/charts/e5_replication_overhead.png`:

![E5 — Vazão e Sobrecarga de Armazenamento](../experiments/part2_results/p4_overhead/charts/e5_replication_overhead.png)

### 2.2 Análise Crítica — E5

1. **Penalidade Linear/Sublinear na Escrita Síncrona:** Como o cliente envia as $N$ réplicas de cada bloco sequencialmente via HTTP `PUT` antes de confirmar o quórum (`write_quorum = N`), a vazão de escrita cai progressivamente de **$5{,}36\text{ MB/s}$ ($N=1$)** para **$3{,}45\text{ MB/s}$ ($N=2$, queda de $35{,}6\%$)**, **$1{,}98\text{ MB/s}$ ($N=3$, queda de $63{,}1\%$)** e **$1{,}59\text{ MB/s}$ ($N=4$, queda de $70{,}3\%$)**. O tempo médio de escrita escala aproximadamente proporcional ao volume total trafegado ($N \times 20\text{ MiB}$).
2. **Invariância da Vazão de Leitura:** A leitura (`GET`) busca cada *chunk* a partir de uma única réplica primária saudável (`replicas[0]`). Por isso, a vazão de leitura mantém-se estável na faixa de **$69{,}9\text{ a }76{,}4\text{ MB/s}$** independentemente de $N$, com intervalos de confiança sobrepostos entre todos os níveis.
3. **Sobrecarga Determinística de Armazenamento:** A medição direta dos bytes gravados nos diretórios `disk1` e `disk2` dos *Storage Nodes* confirmou consumo exato de **$1{,}00\times$**, **$2{,}00\times$**, **$3{,}00\times$** e **$4{,}00\times$** o tamanho original do arquivo, comprovando ausência de vazamento de blocos órfãos ou duplicação indevida.

---

## 3. Experimento E6 — Custo de Integridade (SHA-256) e Criptografia (AES-256-GCM)

No Experimento E6, fixou-se a topologia padrão de produção ($N = 3$, `write_quorum = 3`) e compararam-se quatro níveis crescentes de verificação e proteção no lado do cliente:

1. **Sem Hash Cliente / Sem Cripto:** Apenas transmissão dos blocos (sem recálculo de hash do arquivo inteiro nem verificação de hash no cliente durante o `GET`).
2. **Hash por Chunk (SHA-256):** Verificação SHA-256 individual de cada bloco de 4 MiB na leitura.
3. **Hash Completo (SHA-256):** Cálculo e validação SHA-256 por bloco e sobre o arquivo remontado completo (`file_hash`).
4. **SHA-256 + AES-256-GCM:** Hash completo aliado à cifragem autenticada AES-256-GCM (*nonce* de 96 bits + *tag* GCM de 128 bits por *chunk*) no cliente.

### 3.1 Resultados Consolidados (Média $\pm$ IC 95%, $n = 5$)

| Configuração de Segurança | Vazão Escrita (MB/s) | Vazão Leitura (MB/s) | CPU Cliente Escrita (%) | CPU Cliente Leitura (%) |
| :--- | :---: | :---: | :---: | :---: |
| **Sem Hash Cliente / Sem Cripto** | $2{,}09 \pm 0{,}31$ | $67{,}25 \pm 7{,}64$ | $1{,}15 \pm 0{,}33\%$ | $62{,}76 \pm 16{,}67\%$ |
| **Hash por Chunk (SHA-256)** | $1{,}94 \pm 0{,}22$ | $75{,}61 \pm 29{,}08$ | $1{,}13 \pm 0{,}58\%$ | $63{,}42 \pm 17{,}96\%$ |
| **Hash Completo (SHA-256)** | $1{,}91 \pm 0{,}22$ | $86{,}54 \pm 41{,}27$ | $1{,}44 \pm 0{,}43\%$ | $62{,}88 \pm 10{,}07\%$ |
| **SHA-256 + AES-256-GCM** | $2{,}26 \pm 0{,}50$ | $44{,}28 \pm 5{,}20$ | $1{,}78 \pm 0{,}45\%$ | $48{,}11 \pm 6{,}92\%$ |

Visualização gerada em `experiments/part2_results/p4_overhead/charts/e6_crypto_hash_overhead.png`:

![E6 — Impacto de SHA-256 e AES-256-GCM na Vazão e CPU](../experiments/part2_results/p4_overhead/charts/e6_crypto_hash_overhead.png)

### 3.2 Análise Crítica — E6

1. **Escrita Limitada por Rede/I/O (`I/O-bound`):** Com $N = 3$ réplicas síncronas, o tempo total de escrita é dominado pelas 15 requisições HTTP `PUT` e persistência em disco (~10 s), mantendo o uso médio de CPU do processo cliente abaixo de **$1{,}8\%$** em todos os cenários. Nesse regime *I/O-bound*, tanto o SHA-256 (acelerado via instruções SHA-NI em hardware pela `hashlib`/OpenSSL) quanto a cifragem AES-256-GCM (acelerada por AES-NI via `cryptography`) são absorvidos sem degradação estatisticamente significativa na vazão de escrita ($1{,}91\text{ a }2{,}26\text{ MB/s}$, com intervalos de confiança totalmente sobrepostos).
2. **Impacto Mensurável do AES-256-GCM na Leitura (`CPU/Pipeline-bound`):** Como a leitura ocorre a partir de apenas uma réplica e atinge dezenas de MB/s ($\approx 0{,}23\text{ s}$ para 20 MiB), o custo de processamento no cliente torna-se visível:
   - **SHA-256 isolado:** Não reduz a vazão de leitura em relação ao baseline sem verificação no cliente (ICs 95% sobrepostos em torno de $67\text{–}86\text{ MB/s}$), demonstrando custo negligenciável da validação de integridade.
   - **Adição de AES-256-GCM:** Reduz a vazão média de leitura de **$86{,}54\text{ MB/s}$** (apenas SHA-256) para **$44{,}28 \pm 5{,}20\text{ MB/s}$** (queda de **$48{,}8\%$** frente ao modo só com hash e **$34{,}2\%$** frente ao baseline sem segurança no cliente), acrescentando ainda $28\text{ bytes}$ por *chunk* ($12\text{ B}$ de *nonce* + $16\text{ B}$ de *tag* GCM), o que representa sobrecarga espacial inferior a $0{,}001\%$ em blocos de 4 MiB.
3. **Trade-off Arquitetural:** A adoção de **SHA-256 completo** é recomendada como padrão obrigatório em todas as operações (custo praticamente nulo de latência e CPU), enquanto a **criptografia AES-256-GCM no cliente** oferece confidencialidade de ponta a ponta com penalidade imperceptível na escrita replicada ($N=3$) e vazão de leitura ainda superior a $44\text{ MB/s}$.