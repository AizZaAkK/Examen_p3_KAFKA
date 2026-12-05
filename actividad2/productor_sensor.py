from kafka import KafkaProducer
from datetime import datetime
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

sensores = ["S-01", "S-02", "S-03", "S-04"]

print("📡 Productor de sensores iniciado (1 lectura/segundo)...")

try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensores),
            "temperatura": round(random.uniform(15, 38), 1),
            # Formato 'YYYY-MM-DD HH:MM:SS': Spark lo convierte sin problema en la Actividad 3
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        producer.send('telemetria-bruta', value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\n🛑 Productor detenido.")
finally:
    producer.flush()
    producer.close()