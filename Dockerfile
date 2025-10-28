# ----------------------------------------------------------------------
# Stage 1: BASE BUILD (Instala dependências e copia o código)
# ----------------------------------------------------------------------
FROM python:3.11-slim AS base_stage

WORKDIR /app

# 1. Copia e instala as dependências
# O requirements.txt DEVE estar na raiz do contexto (ao lado do Dockerfile)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 2. Copia o código da aplicação (a pasta 'app' deve conter main.py e consumer.py)
COPY app .

# ----------------------------------------------------------------------
# Stage 2: PRODUCER (API FastAPI) - Target: producer_stage
# ----------------------------------------------------------------------
FROM base_stage AS producer_stage

# Comando para iniciar o servidor Uvicorn/FastAPI
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

# ----------------------------------------------------------------------
# Stage 3: CONSUMER (Worker Python) - Target: consumer_stage
# ----------------------------------------------------------------------
FROM base_stage AS consumer_stage

# Comando para iniciar o script consumidor
CMD ["python", "consumer.py"]
