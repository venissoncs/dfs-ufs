# E9 — Desempenho sob falha

4 clientes, 30% escrita, operações de 1 MB, 400 MB pré-carregados; média ± IC 95% (3 repetições).

| Fase | Vazão (MB/s) | Ops/s | Latência média (ms) | Latência p95 (ms) | Disponibilidade |
|---|---|---|---|---|---|
| Operação normal | 46.86 ± 16.54 (n=3) | 18.29 ± 4.66 (n=3) | 231.1 ± 48.2 (n=3) | 654.0 ± 137.9 (n=3) | 1.0000 ± 0.0000 (n=3) |
| Nó fora do ar (não detectado) | 14.49 ± 5.46 (n=3) | 7.41 ± 2.66 (n=3) | 501.6 ± 196.5 (n=3) | 2326.0 ± 268.7 (n=3) | 1.0000 ± 0.0000 (n=3) |
| Durante a re-replicação | 21.49 ± 6.70 (n=3) | 12.12 ± 3.19 (n=3) | 333.9 ± 86.9 (n=3) | 1083.7 ± 284.6 (n=3) | 1.0000 ± 0.0000 (n=3) |
| Após a recuperação | 23.53 ± 11.49 (n=3) | 15.01 ± 6.09 (n=3) | 263.8 ± 104.0 (n=3) | 717.7 ± 154.8 (n=3) | 1.0000 ± 0.0000 (n=3) |

Detecção: 10.68 ± 1.61 (n=3) s · Recuperação total: 65.24 ± 15.70 (n=3) s · Disponibilidade na janela de falha: 1.0000 ± 0.0000 (n=3) · Leituras com hash errado: 0