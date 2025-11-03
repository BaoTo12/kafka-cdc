#!/usr/bin/env python3
import os, json
from kafka import KafkaConsumer, KafkaProducer
BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP_SERVERS','localhost:9092')
DLQ_TOPIC = os.getenv('DLQ_TOPIC','dlq.orders')
ORDERS_TOPIC = os.getenv('ORDERS_TOPIC','orders')
consumer = KafkaConsumer(DLQ_TOPIC, bootstrap_servers=BOOTSTRAP, value_deserializer=lambda v: json.loads(v.decode()), auto_offset_reset='earliest', enable_auto_commit=False)
producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda k: k.encode())
for msg in consumer:
    print('OFFSET', msg.offset)
    print(json.dumps(msg.value, indent=2))
    payload = msg.value.get('payload') or msg.value.get('after') or msg.value.get('value')
    if payload:
        key = payload.get('id') or payload.get('order_id') or ''
        print('Re-publishing to orders topic with key', key)
        producer.send(ORDERS_TOPIC, key=key, value=payload)
        producer.flush()
        break
print('done')