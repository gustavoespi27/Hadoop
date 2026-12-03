# -*- coding: utf-8 -*-
"""
procesamiento_spark.py - Evaluacion Kafka Forma C (INACAP Big Data)

Dos modos de ejecucion:

1) streaming   (Spark Structured Streaming, readStream desde Kafka)
   - Consume el topico bicing_saturacion_<usuario>, interpreta el JSON con un
     esquema explicito y guarda cada micro-lote de observaciones (append).
   - En cada micro-lote muestra cuantos eventos proceso y los indicadores
     acumulados de la Forma C (ultima observacion por estacion).
   - Usa un checkpoint propio: /tmp/checkpoint_bicing_<usuario>

2) indicadores (calculo analitico por lotes sobre lo capturado en streaming)
   - Lee todas las observaciones guardadas, conserva SOLO la observacion mas
     reciente de cada estacion segun last_reported (empates: la publicada
     despues en Kafka, mayor offset) y calcula los indicadores.
   - Genera el JSON /tmp/resultados_bicing/indicadores.json (y un CSV para Sheets).

Ejecucion (contenedor spark-master):
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 procesamiento_spark.py streaming
  spark-submit procesamiento_spark.py indicadores
"""
import glob
import os
import shutil
import sys

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, IntegerType, LongType, StringType,
                               StructField, StructType)

USUARIO = "gustavoespi27"
BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = "bicing_saturacion_" + USUARIO
OBSERVACIONES = "file:///tmp/bicing_observaciones_" + USUARIO     # salida del streaming
CHECKPOINT = "file:///tmp/checkpoint_bicing_" + USUARIO           # checkpoint propio
RESULTADOS = "/tmp/resultados_bicing"                              # carpeta local del contenedor
MODO = sys.argv[1] if len(sys.argv) > 1 else "streaming"

# Esquema explicito del mensaje JSON publicado por productor_citybikes.py
ESQUEMA = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("is_installed", BooleanType()),
    StructField("is_renting", BooleanType()),
    StructField("is_returning", BooleanType()),
    StructField("last_updated_api", LongType()),
    StructField("consulta", IntegerType()),
    StructField("hora_consulta", StringType()),
])
# Esquema de las observaciones guardadas por el streaming (mensaje + metadatos de Kafka)
ESQUEMA_OBS = StructType(ESQUEMA.fields + [
    StructField("kafka_particion", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("kafka_timestamp", StringType()),
])

spark = (SparkSession.builder.master("local[*]")
         .appName("Bicing_FormaC_" + USUARIO)
         .config("spark.sql.session.timeZone", "America/Santiago")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def ultima_observacion(observaciones):
    """Una sola fila por estacion: la de mayor last_reported.
    Empate en last_reported -> se conserva la publicada despues en Kafka
    (misma estacion = misma clave = misma particion, por lo que el offset es comparable)."""
    ventana = Window.partitionBy("station_id").orderBy(
        F.col("last_reported").desc(), F.col("kafka_particion").desc(), F.col("kafka_offset").desc())
    return (observaciones
            .filter(F.col("station_id").isNotNull() & F.col("num_docks_available").isNotNull()
                    & F.col("last_reported").isNotNull())
            .withColumn("orden", F.row_number().over(ventana))
            .filter(F.col("orden") == 1).drop("orden"))


def indicadores(ultimas):
    """Indicadores de la Forma C calculados con Spark."""
    agregado = ultimas.agg(
        F.count(F.lit(1)).alias("total_estaciones"),
        F.coalesce(F.sum(F.when(F.col("num_docks_available") == 0, 1).otherwise(0)), F.lit(0))
         .alias("estaciones_sin_espacios_libres"),
        F.max("last_reported").alias("max_last_reported"))
    return agregado.select(
        F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss").alias("fecha_calculo"),
        F.col("total_estaciones").cast("int").alias("total_estaciones"),
        F.col("estaciones_sin_espacios_libres").cast("int").alias("estaciones_sin_espacios_libres"),
        (F.col("total_estaciones") - F.col("estaciones_sin_espacios_libres")).cast("int")
         .alias("estaciones_con_espacios_libres"),
        # Si no hay estaciones analizadas, el porcentaje queda nulo (no se informa un numero)
        F.when(F.col("total_estaciones") > 0,
               F.round(F.col("estaciones_sin_espacios_libres") * 100.0 / F.col("total_estaciones"), 2))
         .alias("porcentaje_estaciones_sin_espacios_libres"),
        F.date_format(F.from_unixtime(F.col("max_last_reported")), "yyyy-MM-dd HH:mm:ss")
         .alias("fecha_corte_datos"),
        F.when(F.col("total_estaciones") > 0, F.lit("OK"))
         .otherwise(F.lit("SIN ESTACIONES ANALIZADAS: porcentaje no informado")).alias("estado"))


def leer_observaciones():
    archivos = glob.glob(OBSERVACIONES.replace("file://", "") + "/*.json")
    if not archivos:
        return None
    return spark.read.schema(ESQUEMA_OBS).json(OBSERVACIONES)


# ---------------------------------------------------------------- MODO STREAMING
def procesar_lote(lote, id_lote):
    lote.persist()
    eventos = lote.count()
    if eventos > 0:
        lote.write.mode("append").json(OBSERVACIONES)
    print("\n================ STREAMING | micro-lote %d ================" % id_lote)
    print("Eventos recibidos desde Kafka en este micro-lote:", eventos)
    if eventos > 0:
        (lote.groupBy("kafka_particion")
             .agg(F.count(F.lit(1)).alias("mensajes"), F.min("kafka_offset").alias("offset_desde"),
                  F.max("kafka_offset").alias("offset_hasta"))
             .orderBy("kafka_particion").show(truncate=False))
    acumulado = leer_observaciones()
    if acumulado is not None:
        print("Indicadores acumulados (ultima observacion por estacion):")
        indicadores(ultima_observacion(acumulado)).show(truncate=False)
    lote.unpersist()


def modo_streaming():
    print("Leyendo topico %s en %s | checkpoint %s" % (TOPICO, BROKER, CHECKPOINT))
    entrada = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", BROKER)
               .option("subscribe", TOPICO)
               .option("startingOffsets", "earliest")
               .load())
    eventos = (entrada.select(
                   F.from_json(F.col("value").cast("string"), ESQUEMA).alias("e"),
                   F.col("partition").alias("kafka_particion"),
                   F.col("offset").alias("kafka_offset"),
                   F.col("timestamp").cast("string").alias("kafka_timestamp"))
               .select("e.*", "kafka_particion", "kafka_offset", "kafka_timestamp"))
    consulta = (eventos.writeStream
                .foreachBatch(procesar_lote)
                .option("checkpointLocation", CHECKPOINT)
                .trigger(processingTime="15 seconds")
                .start())
    try:
        consulta.awaitTermination()
    except KeyboardInterrupt:
        print("\nStreaming detenido por el usuario.")
    finally:
        if consulta.isActive:
            consulta.stop()


# ---------------------------------------------------------------- MODO INDICADORES
def guardar_unico(df, nombre, formato):
    temporal = "%s/_tmp_%s" % (RESULTADOS, formato)
    escritor = df.coalesce(1).write.mode("overwrite")
    if formato == "csv":
        escritor.option("header", "true").csv("file://" + temporal)
    else:
        escritor.json("file://" + temporal)
    parte = glob.glob(temporal + "/part-*")[0]
    shutil.copy(parte, "%s/%s" % (RESULTADOS, nombre))
    shutil.rmtree(temporal)


def modo_indicadores():
    print("\n================ CALCULO ANALITICO (batch) - FORMA C ================")
    observaciones = leer_observaciones()
    if observaciones is None:
        print("No hay observaciones en %s. Ejecuta primero el modo streaming." % OBSERVACIONES)
        spark.stop()
        sys.exit(1)
    ultimas = ultima_observacion(observaciones).cache()
    total_obs = observaciones.count()
    total_est = ultimas.count()
    print("Observaciones capturadas por streaming :", total_obs)
    print("Estaciones distintas (ultima observacion):", total_est)
    print("Observaciones antiguas descartadas      :", total_obs - total_est)
    resultado = indicadores(ultimas).cache()
    print("\n=== INDICADORES FORMA C ===")
    resultado.show(truncate=False)

    if os.path.exists(RESULTADOS):
        shutil.rmtree(RESULTADOS)
    os.makedirs(RESULTADOS)
    guardar_unico(resultado, "indicadores.json", "json")
    guardar_unico(resultado, "indicadores.csv", "csv")
    print("JSON generado por Spark (%s/indicadores.json):" % RESULTADOS)
    with open(RESULTADOS + "/indicadores.json", encoding="utf-8") as archivo:
        print(archivo.read())


if MODO == "indicadores":
    modo_indicadores()
else:
    modo_streaming()
spark.stop()
