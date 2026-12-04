from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

# --- Metadatos de los sensores (la "otra base de datos" del escenario) ---
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte",  "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur",    "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas",   "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

# --- Conexión a MongoDB (contenedor 'mongodb', puerto 27017) ---
cliente = MongoClient("mongodb://localhost:27017/")
db = cliente["iot"]
coleccion = db["telemetria_enriquecida"]

# --- Consumidor de Kafka ---
consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    group_id='grupo-enriquecimiento',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

print("🔄 Consumidor IoT iniciado. Enriqueciendo y guardando en MongoDB...")

try:
    for mensaje in consumer:
        dato = mensaje.value                      # {'sensor_id': ..., 'temperatura': ...}
        info = sensores_info.get(dato["sensor_id"], {
            "ubicacion": "Desconocida", "responsable": "Sin asignar"
        })

        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }

        coleccion.insert_one(documento)
        print(f"Guardado: {documento}")
except KeyboardInterrupt:
    print("\n🛑 Consumidor detenido.")
finally:
    consumer.close()
    cliente.close()