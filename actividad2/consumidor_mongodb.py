from kafka import KafkaConsumer
from pymongo import MongoClient
import json

cliente = MongoClient("mongodb://localhost:27017/")
coleccion = cliente["iot"]["alertas_temperatura"]

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-mongodb',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("💾 Consumidor de alertas iniciado. Guardando en MongoDB...")

try:
    for mensaje in consumer:
        alerta = mensaje.value
        coleccion.insert_one(alerta)
        print(f"Guardada alerta: {alerta}")
except KeyboardInterrupt:
    print("\n🛑 Consumidor detenido.")
finally:
    consumer.close()
    cliente.close()