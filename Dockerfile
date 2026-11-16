FROM python:3.11-slim

WORKDIR /app

# Instala utilitários básicos de rede para testes (ping/iperf3/curl)
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    iputils-ping \
    iperf3 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PYTHONPATH=/app
