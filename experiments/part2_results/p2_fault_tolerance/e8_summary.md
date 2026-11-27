# E8 — Entrada de novo nó sob carga

4 clientes, 30% escrita, operações de 1 MB; média ± IC 95% (3 repetições).

| Métrica | Valor |
|---|---|
| Tempo até ser descoberto (s, inclui iniciar o processo) | 1.30 ± 0.17 (n=3) |
| Tempo até receber o 1º bloco (s) | 1.70 ± 0.21 (n=3) |
| Fração das réplicas novas no nó novo | 0.335 ± 0.002 (n=3) |
| Latência média antes (ms) | 212.66 ± 46.88 (n=3) |
| Latência média depois (ms) | 221.88 ± 68.98 (n=3) |
| Latência p95 antes (ms) | 603.63 ± 28.40 (n=3) |
| Latência p95 depois (ms) | 661.40 ± 235.63 (n=3) |
| Vazão agregada antes (MB/s) | 19.78 ± 4.06 (n=3) |
| Vazão agregada depois (MB/s) | 19.00 ± 6.17 (n=3) |

Fatia justa esperada por nó com 6 nós: 0.167. O sistema não faz rebalanceamento de dados antigos: o nó novo só recebe blocos novos (ver análise).