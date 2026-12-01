import asyncio
import httpx
import time
import statistics
import json
import os
import hashlib
import uuid

TARGET_URL = "http://127.0.0.1:8000" 
FILE_SIZE = 1024 * 1024 # 1 MB
PAYLOAD = b"x" * FILE_SIZE 
FILE_HASH = hashlib.sha256(PAYLOAD).hexdigest()

async def simular_cliente(client: httpx.AsyncClient, client_id: int, num_requests: int):
    latencias = []
    for i in range(num_requests):
        file_path = f"teste_carga/c_{client_id}_arq_{i}.bin"
        req_body = {
            "path": file_path,
            "size": FILE_SIZE,
            "file_hash": FILE_HASH,
            "encrypted": False,
            "chunks": [{"index": 0, "chunk_id": str(uuid.uuid4()), "size": FILE_SIZE, "hash": FILE_HASH}]
        }
        start = time.time()
        try:
            resp = await client.post(f"{TARGET_URL}/files/allocate", json=req_body)
            if resp.status_code == 200:
                latencias.append(time.time() - start)
        except Exception:
            pass
    return latencias

async def rodar_experimento(num_clientes: int, req_por_cliente: int = 10):
    print(f"\n🚀 Iniciando teste com {num_clientes} clientes simultâneos...")
    limits = httpx.Limits(max_connections=num_clientes * 2, max_keepalive_connections=num_clientes)
    
    async with httpx.AsyncClient(limits=limits, timeout=30.0) as client:
        start_time = time.time()
        tarefas = [simular_cliente(client, i, req_por_cliente) for i in range(num_clientes)]
        resultados = await asyncio.gather(*tarefas)
        end_time = time.time()
        
    todas_latencias = [lat for sublista in resultados for lat in sublista]
    total_req = len(todas_latencias)
    tempo_total = end_time - start_time
    
    if total_req == 0:
        print("❌ Nenhuma requisição bem-sucedida.")
        return None

    vazao = (total_req * FILE_SIZE) / (1024 * 1024 * tempo_total)
    lat_media = statistics.mean(todas_latencias) * 1000
    lat_95 = statistics.quantiles(todas_latencias, n=20)[18] * 1000

    print(f"✅ Concluído em {tempo_total:.2f}s | Vazão: {vazao:.2f} MB/s | Lat. Média: {lat_media:.2f} ms | Lat. P95: {lat_95:.2f} ms")

    return {"num_clientes": num_clientes, "vazao_mbs": round(vazao, 2), "latencia_media_ms": round(lat_media, 2), "latencia_p95_ms": round(lat_95, 2), "total_requisicoes": total_req}

async def main():
    cenarios = [1, 2, 4, 8] 
    resultados_finais = []

    for c in cenarios:
        res = await rodar_experimento(num_clientes=c, req_por_cliente=10)
        if res:
            resultados_finais.append(res)
        await asyncio.sleep(2)

    os.makedirs("experiments/part2_results", exist_ok=True)
    with open("experiments/part2_results/e2_load_results.json", "w") as f:
        json.dump(resultados_finais, f, indent=4)
    print("\n📁 Resultados salvos em experiments/part2_results/e2_load_results.json")

if __name__ == "__main__":
    asyncio.run(main())
