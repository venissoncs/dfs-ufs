import asyncio
import httpx
import time
import statistics
import json
import os
import hashlib
import uuid

TARGET_URL = "http://127.0.0.1:8000" 

async def simular_cliente(client: httpx.AsyncClient, client_id: int, file_size: int, num_requests: int):
    latencias = []
    payload = b"x" * file_size 
    file_hash = hashlib.sha256(payload).hexdigest()
    
    for i in range(num_requests):
        file_path = f"teste_e3/c_{client_id}_arq_{i}.bin"
        req_body = {
            "path": file_path,
            "size": file_size,
            "file_hash": file_hash,
            "encrypted": False,
            "chunks": [{"index": 0, "chunk_id": str(uuid.uuid4()), "size": file_size, "hash": file_hash}]
        }
        start = time.time()
        try:
            # Aumentei o timeout para 120 segundos para dar tempo de gravar arquivos grandes
            resp = await client.post(f"{TARGET_URL}/files/allocate", json=req_body, timeout=120.0)
            if resp.status_code == 200:
                latencias.append(time.time() - start)
        except Exception:
            pass
    return latencias

async def rodar_experimento(num_clientes: int, file_size: int, req_por_cliente: int = 10):
    size_str = f"{file_size/1024:.0f} KB" if file_size < 1024*1024 else f"{file_size/(1024*1024):.0f} MB"
    print(f"\n🚀 Testando arquivos de {size_str} com {num_clientes} clientes simultâneos...")
    
    limits = httpx.Limits(max_connections=num_clientes * 2, max_keepalive_connections=num_clientes)
    
    async with httpx.AsyncClient(limits=limits, timeout=120.0) as client:
        start_time = time.time()
        tarefas = [simular_cliente(client, i, file_size, req_por_cliente) for i in range(num_clientes)]
        resultados = await asyncio.gather(*tarefas)
        end_time = time.time()
        
    todas_latencias = [lat for sublista in resultados for lat in sublista]
    total_req = len(todas_latencias)
    tempo_total = end_time - start_time
    
    if total_req == 0:
        print("❌ Nenhuma requisição bem-sucedida.")
        return None

    vazao = (total_req * file_size) / (1024 * 1024 * tempo_total)
    lat_media = statistics.mean(todas_latencias) * 1000
    # Proteção caso só haja 1 requisição bem-sucedida (evita erro no quantiles)
    lat_95 = statistics.quantiles(todas_latencias, n=20)[18] * 1000 if total_req > 1 else lat_media

    print(f"✅ Vazão: {vazao:.2f} MB/s | Lat. Média: {lat_media:.2f} ms | Lat. P95: {lat_95:.2f} ms")

    return {"tamanho_arquivo_bytes": file_size, "num_clientes": num_clientes, "vazao_mbs": round(vazao, 2), "latencia_media_ms": round(lat_media, 2), "latencia_p95_ms": round(lat_95, 2)}

async def main():
    tamanhos = [10 * 1024, 1 * 1024 * 1024, 10 * 1024 * 1024] # 10 KB, 1 MB, 10 MB
    resultados_finais = []

    for t in tamanhos:
        # AQUI ESTÁ A ALTERAÇÃO: 2 clientes e 3 requisições por cliente
        res = await rodar_experimento(num_clientes=2, file_size=t, req_por_cliente=3)
        if res:
            resultados_finais.append(res)
        await asyncio.sleep(2)

    os.makedirs("experiments/part2_results", exist_ok=True)
    with open("experiments/part2_results/e3_file_size_results.json", "w") as f:
        json.dump(resultados_finais, f, indent=4)
    print("\n📁 Resultados salvos em experiments/part2_results/e3_file_size_results.json")

if __name__ == "__main__":
    asyncio.run(main())
