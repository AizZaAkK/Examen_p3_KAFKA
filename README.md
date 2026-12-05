# Examen P3 — Apache Kafka

Pipeline de streaming con **Apache Kafka (modo KRaft)**, **MongoDB** y **Spark Structured Streaming**, todo levantado con Docker Compose.

## Infraestructura

`docker-compose.yml` levanta tres contenedores:

| Servicio | Imagen | Uso |
|---|---|---|
| `kafka-broker-1` | `confluentinc/cp-kafka` | Broker Kafka en modo KRaft (sin Zookeeper). Puerto `9092` para los scripts de Python en el host y listener interno `29092` para otros contenedores. |
| `mongodb` | `mongo:7` | Persistencia de los datos procesados (base `iot`). |
| `spark` | `apache/spark:3.5.0-python3` | Ejecución de los scripts de Spark Structured Streaming. La carpeta `actividad3/` se monta en `/opt/scripts`. |

```bash
docker-compose up -d
```

Topics utilizados:

```bash
docker exec -it kafka-broker-1 bash
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas
```

Dependencias de Python:

```bash
pip install -r requirements.txt
```

## Actividad 1 — Enriquecimiento de datos en vuelo

| Script | Descripción |
|---|---|
| `actividad1/productor_iot.py` | Simula 4 sensores (S-01 a S-04). Cada 2 s publica en `telemetria-iot` un JSON mínimo con `sensor_id` y `temperatura` (15–38 °C). |
| `actividad1/consumidor_iot.py` | Lee `telemetria-iot`, añade `ubicacion` y `responsable` desde un diccionario de metadatos y el `timestamp` de recepción, y guarda el documento en MongoDB (`iot.telemetria_enriquecida`). |

## Actividad 2 — Pipeline de dos topics

```
productor_sensor.py → telemetria-bruta → filtro_alertas.py → alertas-criticas → consumidor_mongodb.py → MongoDB
```

| Script | Descripción |
|---|---|
| `actividad2/productor_sensor.py` | Publica cada segundo en `telemetria-bruta` un JSON con `sensor_id`, `temperatura` y `timestamp` (tiempo del evento). |
| `actividad2/filtro_alertas.py` | Consumidor y productor a la vez: lee `telemetria-bruta` y reenvía a `alertas-criticas` solo las lecturas con temperatura > 30 °C; el resto se descarta. |
| `actividad2/consumidor_mongodb.py` | Lee exclusivamente `alertas-criticas` e inserta cada alerta en MongoDB (`iot.alertas_temperatura`). |

Orden de arranque (una terminal por script): `consumidor_mongodb.py` → `filtro_alertas.py` → `productor_sensor.py`.

## Actividad 3 — Spark Structured Streaming

Requiere el pipeline de la Actividad 2 en marcha (`filtro_alertas.py` + `productor_sensor.py`).

| Script | Descripción |
|---|---|
| `actividad3/spark_conteo.py` | Lee `alertas-criticas` y muestra en consola, cada 5 s, el número acumulado de alertas por sensor (`outputMode("complete")`). |
| `actividad3/spark_ventana.py` | Calcula la temperatura media por sensor en una ventana deslizante de 30 s que avanza cada 10 s, usando el `timestamp` del mensaje como tiempo del evento y un watermark de 30 s (`outputMode("update")`). |

Ejecución:

```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/scripts/spark_conteo.py

docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  /opt/scripts/spark_ventana.py
```
