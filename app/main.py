from fastapi import FastAPI
from pydantic import BaseModel
from aiokafka import AIOkafkaProducer

import asyncio
import json


KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "topico_menssagens"

app = FastAPI(title = "FASTAPI Producer")

producer = None


class Mensagem(BaseModel):
    nome: str
    texto: str


@app.on_event("startup0")
async def startup_event():
    """incializa o produtor kafka"""
    global producer
    producer = AIOkafkaProducer(
        bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS,
        value_serializer = lambda v: json.dumps(v).encode("utf-8")
    )
    await producer.start()
    print("produtor KAFKA iniciado com sucesso")

@app.on_event("shutdown")
async def shutdown_event():
    """Fecha a conexão do produtor Kafka"""
    if producer:
        await producer.stop()
        print("Produtor Kafka desconectado")

@app.post("/enviar")
async def envia_mensagem(mensagem: Mensagem):
    """endpoint rest para enviar a mensagem em um tópico kafka"""
    try:
        await producer.send_and_await(
            topic=KAFKA_TOPIC,
            value=mensagem.model_dump()
        )
        print(f"mensagem enviada: {mensagem.nome} - {mensagem.texto}")
        return{"status": "mensagem enviada", "mensagem": mensagem.model_dump()}
    except Exception as e:
        print(f'Erro ao enviar a mensagem ao Kafka:{e}')
        return {"status": "Erro", "detalhes":str(e)}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)




