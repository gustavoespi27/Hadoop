# Evaluación Final Práctica – Apache Kafka y Spark Structured Streaming (Forma C)

| | |
|---|---|
| **Estudiante** | Gustavo Espinoza |
| **Usuario GitHub** | gustavoespi27 |
| **Asignatura** | Big Data – INACAP |
| **Fecha** | 03-12-2026 |
| **Tópico Kafka** | `bicing_saturacion_gustavoespi27` (3 particiones, replicación 1) |
| **Dashboard Looker Studio** | https://datastudio.google.com/reporting/e84cd82d-46b5-40f9-8605-14a61a4b92cf |

## Objetivo

Identificar la saturación de las estaciones de Bicing (Barcelona) con un flujo Near Real-Time:

```text
API Citybikes (GBFS station_status) -> productor Python -> Kafka (3 particiones)
  -> Spark Structured Streaming (readStream, esquema explícito, checkpoint propio)
  -> cálculo analítico con Spark (última observación por estación)
  -> resultados/indicadores.json -> Google Sheets -> Looker Studio
```

## Archivos

| Archivo | Descripción |
|---|---|
| `productor_citybikes.py` | Consulta periódicamente `https://api.citybik.es/gbfs/2/bicing/station_status.json` y publica cada estación como mensaje JSON, con `station_id` como clave. Imprime confirmaciones de partición y offset. |
| `procesamiento_spark.py` | Modo `streaming`: `readStream` desde Kafka, `from_json` con esquema explícito, checkpoint propio y micro-lotes con indicadores acumulados. Modo `indicadores`: cálculo analítico y generación del JSON. |
| `resultados/indicadores.json` | JSON original generado por Spark. |
| `evidencias/kafka.png` | Tópico con 3 particiones y replicación 1, publicación con particiones y offsets. |
| `evidencias/spark.png` | Ejecución streaming (micro-lotes) y cálculo analítico de los indicadores. |

## Regla de deduplicación

Una estación aparece en varias consultas. Para los indicadores se conserva **solo su observación más reciente según `last_reported`**, con `row_number()` sobre una ventana por `station_id`. Si dos reportes tienen la misma marca temporal, se conserva el publicado después en Kafka (mayor offset). La misma estación siempre cae en la misma partición, porque `station_id` es la clave. Así cada estación se cuenta **una sola vez**.

## Indicadores (calculados con Spark)

- **Estaciones sin espacios libres:** estaciones cuya última observación tiene `num_docks_available = 0`.
- **Porcentaje de estaciones sin espacios libres:** `(sin espacios / total de estaciones analizadas) × 100`. Si no hay estaciones analizadas, el porcentaje no se informa (queda nulo y `estado` lo indica).

## Cómo ejecutar

Requisitos: infraestructura Docker del repositorio (contenedores `kafka` y `spark-master`), y Python 3 con `kafka-python` y `requests` en EC2.

```bash
# 1. Crear el tópico (contenedor kafka)
sudo docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create \
  --topic bicing_saturacion_gustavoespi27 --partitions 3 --replication-factor 1

# 2. Streaming (ventana 1, queda corriendo)
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
sudo docker exec -it spark-master bash -lc 'export PYSPARK_PYTHON=python3; /spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming'

# 3. Productor (ventana 2): 3 consultas, una cada 60 segundos
python3 productor_citybikes.py 3 60

# 4. Cálculo analítico y JSON (después de detener el streaming con Ctrl+C)
sudo docker exec -it spark-master bash -lc 'export PYSPARK_PYTHON=python3; /spark/bin/spark-submit /tmp/procesamiento_spark.py indicadores'
sudo docker cp spark-master:/tmp/resultados_bicing/indicadores.json resultados/indicadores.json
```

> **Nota de entorno:** el contenedor usa Kafka 4.x (KRaft), por lo que los comandos usan `--bootstrap-server` en lugar de `--zookeeper`.

## Resultados del corte analítico

Valores tomados de `resultados/indicadores.json`, el archivo generado por Spark:

| Campo | Valor |
|---|---|
| fecha_calculo | 2026-12-03 19:17:12 (hora Chile) |
| total_estaciones | 547 |
| estaciones_sin_espacios_libres | 19 |
| estaciones_con_espacios_libres | 528 |
| porcentaje_estaciones_sin_espacios_libres | 3.47 |

Ejecución: 4 consultas a la API (547 estaciones cada una) → 2188 observaciones capturadas por Spark Structured Streaming → 547 estaciones tras conservar la observación más reciente de cada una.

Los valores publicados en Google Sheets y Looker Studio corresponden exactamente a `resultados/indicadores.json` (mismo `fecha_calculo`).