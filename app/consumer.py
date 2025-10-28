from aiokafka import AIOkafkaConsumer
import asyncio
import json

# Usando a porta interna 29092 (kafka:29092) conforme a configuração do Docker Compose
KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
# Corrigido para corresponder ao tópico do produtor ('topico_menssagens' com 'ss')
KAFKA_TOPIC = "topico_menssagens" 
KAFKA_GROUP_ID = 'consumer-group-1'

async def consume():
    """função principal q inicia e executa o consumidor kafka"""
    consumer = AIOkafkaConsumer(
        KAFKA_TOPIC ,
        bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS,
        group_id = KAFKA_GROUP_ID,
        auto_offset_reset = "earliest",
        value_deserializer = lambda m: json.loads(m.decode("utf-8"))
    )

    await consumer.start()
    print(f"Consumidor iniciado no topico '{KAFKA_TOPIC}'...")

    try:
        async for msg in consumer:
            data = msg.value
            print(f"\n✨ NOVA MENSAGEM RECEBIDA ✨")
            print(f"  Tópico: {msg.topic}")
            print(f"  Partição: {msg.partition}")
            print(f"  Offset: {msg.offset}")
            print(f"  Conteúdo: {data}")
            # Corrigi a indentação do bloco 'if' para ser executado para cada mensagem
            if isinstance(data, dict) and "nome" in data and "texto" in data:
                print(f" -> De: {data['nome']} | Texto: {data['texto']}")
            print("-" * 30)

    except asyncio.CancelledError:
        print("Consumidor cancelado. Encerrando.")

    finally:
        await consumer.stop()
        print("Consumidor desconectado")


if __name__ == "__main__":
    try:
        asyncio.run(consume())
    except KeyboardInterrupt:
        print("Execução interrompida pelo usuário")
