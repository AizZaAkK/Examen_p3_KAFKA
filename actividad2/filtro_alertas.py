from kafka import KafkaConsumer, KafkaProducer
import json

UMBRAL = 30

consumer = KafkaConsumer(
    'telemetria-bruta',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-filtro',
    auto_offset_reset='latest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"🔍 Filtro iniciado. Reenviando lecturas con temperatura > {UMBRAL}°C...")

try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > UMBRAL:
            producer.send('alertas-criticas', value=dato)
            print(f"🚨 ALERTA reenviada: {dato}")
        else:
            print(f"   descartado: {dato['sensor_id']} {dato['temperatura']}°C")
except KeyboardInterrupt:
    print("\n🛑 Filtro detenido.")
finally:
    producer.flush()
    producer.close()
    consumer.close()