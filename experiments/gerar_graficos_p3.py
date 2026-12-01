import matplotlib.pyplot as plt
import numpy as np
import os

# Cria a pasta de gráficos
os.makedirs("experiments/part2_results/graficos", exist_ok=True)

# ==========================================
# GRÁFICO 1: EXPERIMENTO E1 (Nós x Vazão)
# ==========================================
# Dados coletados: 1 Nó, 3 Nós (estimado do log), 5 Nós
nos = [1, 3, 5]
vazao_e1 = [34.27, 30.83, 33.44] # MiB/s baseado no teste de 8 clientes

plt.figure(figsize=(8, 5))
plt.plot(nos, vazao_e1, marker='o', linestyle='-', color='b', linewidth=2, markersize=8)
plt.title('E1 - Escalabilidade Horizontal (8 Clientes Simultâneos)')
plt.xlabel('Quantidade de Nós de Armazenamento')
plt.ylabel('Vazão (MiB/s)')
plt.xticks(nos)
plt.grid(True, linestyle='--', alpha=0.7)
plt.ylim(0, max(vazao_e1) + 10)
# Adiciona os valores no gráfico
for i, v in enumerate(vazao_e1):
    plt.text(nos[i], v + 1, f"{v:.2f}", ha='center', va='bottom', fontweight='bold')
plt.savefig("experiments/part2_results/graficos/grafico_e1_nos.png")
plt.close()

# ==========================================
# GRÁFICO 2: EXPERIMENTO E2 (Clientes x Latência e Vazão)
# ==========================================
clientes = [1, 2, 4, 8]
latencia_e2 = [35.74, 41.06, 38.93, 77.85] # Latência Média (ms)
vazao_e2 = [27.94, 22.73, 31.44, 33.44]   # Vazão (MiB/s)

fig, ax1 = plt.subplots(figsize=(10, 6))

# Eixo Y Esquerdo - Vazão
color = 'tab:blue'
ax1.set_xlabel('Número de Clientes Simultâneos')
ax1.set_ylabel('Vazão (MiB/s)', color=color)
ax1.plot(clientes, vazao_e2, marker='s', color=color, label='Vazão')
ax1.tick_params(axis='y', labelcolor=color)
ax1.set_xticks(clientes)

# Eixo Y Direito - Latência
ax2 = ax1.twinx()  
color = 'tab:red'
ax2.set_ylabel('Latência Média (ms)', color=color)
ax2.plot(clientes, latencia_e2, marker='^', color=color, linestyle='--', label='Latência')
ax2.tick_params(axis='y', labelcolor=color)

plt.title('E2 - Escalabilidade de Carga (Vazão vs Latência)')
fig.tight_layout()
plt.grid(True, linestyle='--', alpha=0.5)
plt.savefig("experiments/part2_results/graficos/grafico_e2_clientes.png")
plt.close()

# ==========================================
# GRÁFICO 3: EXPERIMENTO E3 (Tamanho de Arquivo x Latência)
# ==========================================
tamanhos = ['10 KiB', '1 MiB', '10 MiB']
# Para o gráfico ficar visível, colocamos a latência dos que falharam como um valor alto ou Nulo.
# Aqui usamos 0 para representar que não houve sucesso.
latencias_e3 = [260.8, 0, 0] 

plt.figure(figsize=(8, 5))
bars = plt.bar(tamanhos, latencias_e3, color=['green', 'gray', 'gray'])
plt.title('E3 - Impacto do Tamanho do Arquivo na Latência')
plt.xlabel('Tamanho do Arquivo')
plt.ylabel('Latência Média (ms)')
plt.grid(axis='y', linestyle='--', alpha=0.7)

# Adiciona os textos
for bar in bars:
    yval = bar.get_height()
    if yval > 0:
        plt.text(bar.get_x() + bar.get_width()/2, yval + 5, f"{yval:.1f} ms", ha='center', va='bottom')
    else:
        plt.text(bar.get_x() + bar.get_width()/2, yval + 5, "Falha\n(Timeout)", ha='center', va='bottom', color='red')

plt.savefig("experiments/part2_results/graficos/grafico_e3_tamanho.png")
plt.close()

print("✅ Gráficos gerados com sucesso em experiments/part2_results/graficos/")
