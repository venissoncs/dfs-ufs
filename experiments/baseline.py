"""
PESSOA 3 - Parte 2: Script de Baseline (Capacidade Bruta).
Mede a velocidade de escrita em disco e a latência/qualidade da rede (ping).
Serve como teto teórico para os testes de escalabilidade (E1, E2, E3).
"""
import subprocess
import os
import json
import time
import platform

def medir_disco():
    print("⏳ Medindo velocidade de escrita em disco...")
    arquivo_teste = "teste_disco_1gb.tmp"
    sistema = platform.system()

    try:
        start_time = time.time()
        
        if sistema == "Windows":
            # Comando nativo do PowerShell para criar um arquivo de 1GB (1024 MB)
            cmd = f'powershell -Command "fsutil file createnew {arquivo_teste} 1073741824"'
            subprocess.check_output(cmd, shell=True)
        else:
            # Comando dd para Linux/WSL/Mac
            cmd = f"dd if=/dev/zero of={arquivo_teste} bs=1M count=1024 conv=fdatasync"
            subprocess.check_output(cmd, shell=True, stderr=subprocess.STDOUT)
            
        end_time = time.time()
        tempo_total = end_time - start_time
        
        # Calcula a velocidade em MB/s (Tamanho é 1024 MB)
        velocidade_mbs = 1024 / tempo_total
        
        print(f"Arquivo de 1GB escrito em {tempo_total:.2f} segundos.")
        print(f"Velocidade média de escrita: {velocidade_mbs:.2f} MB/s")
        
        return {
            "tempo_segundos": round(tempo_total, 2), 
            "velocidade_mbs": round(velocidade_mbs, 2)
        }
    except Exception as e:
        print(f"Erro no teste de disco: {e}")
        return None
    finally:
        if os.path.exists(arquivo_teste):
            os.remove(arquivo_teste)

def medir_rede():
    print("\n⏳ Medindo latência da rede local (ping)...")
    cmd = "ping -n 10 127.0.0.1" if platform.system() == "Windows" else "ping -c 10 127.0.0.1"
    try:
        # Mudança aqui: adicionamos errors='ignore' ou usamos 'cp850' / 'latin-1' para Windows
        output = subprocess.check_output(cmd, shell=True)
        
        # Tenta decodificar de forma segura dependendo do sistema
        if platform.system() == "Windows":
            output_str = output.decode('cp850', errors='ignore') 
        else:
            output_str = output.decode('utf-8', errors='ignore')
            
        print(output_str)
        return {"output": output_str}
    except Exception as e:
        print(f"Erro no teste de rede: {e}")
        return None

if __name__ == "__main__":
    print("=== INICIANDO TESTES DE BASELINE ===")
    resultado_disco = medir_disco()
    resultado_rede = medir_rede()
    
    # Salva os resultados em JSON
    resultados = {
        "ambiente": platform.platform(),
        "cpu": platform.processor(),
        "disco": resultado_disco,
        "rede": resultado_rede,
        "data": time.strftime("%Y-%m-%d %H:%M:%S")
    }
    
    with open("experiments/baseline_results.json", "w") as f:
        json.dump(resultados, f, indent=4)
    
    print("\n✅ Testes concluídos! Resultados salvos em experiments/baseline_results.json")