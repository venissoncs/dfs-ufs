# E7 — Recuperação em escala

Média ± IC 95% (3 repetições por configuração). Uma variável por vez: volume (limite e nós fixos), limite de cópias simultâneas (volume e nós fixos), número de nós (volume e limite fixos).

| Série | Volume (MB) | Limite | Nós | Perdido no nó (MB) | Detecção (s) | Reparo (s) | Recuperação total (s) | Vazão re-replicação (MB/s) | Latência leitura cliente (+%) | Integridade |
|---|---|---|---|---|---|---|---|---|---|---|
| volume | 250 | 3 | 5 | 159.4 ± 0.0 (n=3) | 10.88 ± 1.51 (n=3) | 5.30 ± 4.27 (n=3) | 16.18 ± 3.97 (n=3) | 32.2 ± 25.1 (n=3) | 65.5 ± 63.2 (n=3) | 1.0 |
| volume, limit, nodes | 500 | 3 | 5 | 314.6 ± 0.0 (n=3) | 11.94 ± 2.63 (n=3) | 10.99 ± 0.86 (n=3) | 22.93 ± 2.81 (n=3) | 28.6 ± 2.2 (n=3) | 51.8 ± 57.3 (n=3) | 1.0 |
| volume | 1000 | 3 | 5 | 633.3 ± 0.0 (n=3) | 10.07 ± 3.54 (n=3) | 28.25 ± 11.53 (n=3) | 38.32 ± 14.91 (n=3) | 22.8 ± 9.3 (n=3) | 110.2 ± 100.8 (n=3) | 1.0 |
| limit | 500 | 1 | 5 | 317.4 ± 6.0 (n=3) | 10.58 ± 0.42 (n=3) | 20.17 ± 4.40 (n=3) | 30.74 ± 4.13 (n=3) | 15.8 ± 3.3 (n=3) | 31.9 ± 52.8 (n=3) | 1.0 |
| limit | 500 | 6 | 5 | 318.8 ± 0.0 (n=3) | 11.37 ± 2.92 (n=3) | 10.58 ± 3.25 (n=3) | 21.95 ± 5.39 (n=3) | 30.4 ± 8.7 (n=3) | 174.4 ± 46.1 (n=3) | 1.0 |
| nodes | 500 | 3 | 8 | 201.3 ± 0.0 (n=3) | 10.86 ± 2.77 (n=3) | 5.80 ± 2.18 (n=3) | 16.66 ± 4.77 (n=3) | 35.3 ± 14.3 (n=3) | 52.7 ± 27.1 (n=3) | 1.0 |