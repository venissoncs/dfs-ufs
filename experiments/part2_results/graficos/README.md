# Resultados dos Experimentos (Parte 2 - Pessoa 3)

Este diretório contém os gráficos gerados a partir dos testes de escalabilidade e desempenho do Sistema Distribuído de Armazenamento.

## E1 - Escalabilidade Horizontal
Avaliação da vazão com 1, 3 e 5 nós de armazenamento (carga fixa de 8 clientes).
![Gráfico E1](grafico_e1_nos.png)

## E2 - Escalabilidade de Carga
Comportamento da vazão e latência conforme o número de clientes simultâneos aumenta (1, 2, 4 e 8 clientes).
![Gráfico E2](grafico_e2_clientes.png)

## E3 - Impacto do Tamanho do Arquivo
Comparação de latência para arquivos de 10 KiB, 1 MiB e 10 MiB, demonstrando o limite de timeout do controlador.
![Gráfico E3](grafico_e3_tamanho.png)
