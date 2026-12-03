from kafka import KafkaProducer
import json
import time
import random

# Productor conectado al broker expuesto en el puerto 9092 de tu máquina
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    # Kafka solo transporta bytes: convertimos el dict -> JSON (texto) -> bytes
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]
topic = 'telemetria-iot'

print("🌡️ Productor IoT iniciado. Enviando lecturas cada 2 segundos...")

try:
    while True:
        # El sensor envía el mínimo de datos posible: solo su ID y la temperatura
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15, 38), 1)
        }
        producer.send(topic, value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\n🛑 Productor detenido.")
finally:
    producer.flush()   # asegura que se envíen los mensajes pendientes
    producer.close()