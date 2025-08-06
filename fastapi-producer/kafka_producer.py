import json
from kafka import KafkaProducer
from fastapi import HTTPException
from produce_schema import ProduceMessage

KAFKA_BROKER_URL = ['localhost:29092']
KAFKA_TOPIC = 'fastapi-topic'
PRODUCER_CLIENT_ID = 'fastapi_producer'


def serializer(message):
    return json.dumps(message).encode()

producer = KafkaProducer(
    bootstrap_servers = KAFKA_BROKER_URL,    
    api_version=(2, 5, 0),
    value_serializer = serializer,
    client_id = PRODUCER_CLIENT_ID
)

def produce_kafka_message(messageRequest: ProduceMessage):
    try:
        producer.send(KAFKA_TOPIC, json.dumps({'message': messageRequest.message}))
        producer.flush()
    except Exception as error:
        print(error)
        raise HTTPException(status_code=500, detail="Failed to send message")