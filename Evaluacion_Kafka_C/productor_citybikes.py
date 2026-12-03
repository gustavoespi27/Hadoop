# -*- coding: utf-8 -*-
"""
productor_citybikes.py - Evaluacion Kafka Forma C (INACAP Big Data)

Consulta periodicamente la API Citybikes (Bicing Barcelona, GBFS station_status)
y publica CADA estacion como un mensaje JSON independiente en Kafka,
usando station_id como clave. Cada consulta agrega nuevas observaciones.

Uso (desde EC2, con el entorno Python activado):
    python3 productor_citybikes.py [consultas] [segundos_entre_consultas]
    python3 productor_citybikes.py 3 60     -> 3 consultas, una por minuto (por defecto)
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_gustavoespi27")
CONSULTAS = int(sys.argv[1]) if len(sys.argv) > 1 else 3
ESPERA = int(sys.argv[2]) if len(sys.argv) > 2 else 60
MOSTRAR_DETALLE = 5   # confirmaciones individuales que se imprimen por consulta


def obtener_estaciones():
    respuesta = requests.get(URL, timeout=30, headers={"User-Agent": "INACAP-BigData-Evaluacion"})
    respuesta.raise_for_status()
    cuerpo = respuesta.json()
    return cuerpo.get("last_updated"), (cuerpo.get("data") or {}).get("stations", [])


def a_entero(valor):
    try:
        return int(valor)
    except (TypeError, ValueError):
        return None


def publicar(productor, numero):
    last_updated, estaciones = obtener_estaciones()
    hora_consulta = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print("\n=== Consulta %d/%d | %s | estaciones recibidas desde Citybikes: %d ==="
          % (numero, CONSULTAS, hora_consulta, len(estaciones)))
    envios = []
    for estacion in estaciones:
        station_id = estacion.get("station_id")
        if station_id is None:
            continue
        registro = {
            "station_id": str(station_id),
            "num_bikes_available": a_entero(estacion.get("num_bikes_available")),
            "num_docks_available": a_entero(estacion.get("num_docks_available")),
            "last_reported": a_entero(estacion.get("last_reported")),
            "is_installed": estacion.get("is_installed"),
            "is_renting": estacion.get("is_renting"),
            "is_returning": estacion.get("is_returning"),
            "last_updated_api": a_entero(last_updated),
            "consulta": numero,
            "hora_consulta": hora_consulta,
        }
        futuro = productor.send(TOPICO, key=registro["station_id"], value=registro)
        envios.append((registro, futuro))

    rangos = {}   # particion -> [offset_min, offset_max, cantidad]
    for i, (registro, futuro) in enumerate(envios):
        confirmacion = futuro.get(timeout=30)      # confirmacion del broker (acks=all)
        p, o = confirmacion.partition, confirmacion.offset
        r = rangos.setdefault(p, [o, o, 0])
        r[0], r[1], r[2] = min(r[0], o), max(r[1], o), r[2] + 1
        if i < MOSTRAR_DETALLE:
            print("Publicado | station_id=%s | docks=%s | last_reported=%s | particion=%d | offset=%d"
                  % (registro["station_id"], registro["num_docks_available"],
                     registro["last_reported"], p, o))
    print("... (se muestran %d de %d confirmaciones)" % (min(MOSTRAR_DETALLE, len(envios)), len(envios)))
    for p in sorted(rangos):
        print("Particion %d -> %d mensajes | offsets %d a %d" % (p, rangos[p][2], rangos[p][0], rangos[p][1]))
    print("Consulta %d finalizada. Mensajes confirmados: %d" % (numero, len(envios)))


def main():
    print("Topico:", TOPICO, "| Broker:", BROKER, "| Consultas:", CONSULTAS, "| Espera:", ESPERA, "s")
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda clave: clave.encode("utf-8"),
        value_serializer=lambda valor: json.dumps(valor, ensure_ascii=False).encode("utf-8"),
        acks="all",
    )
    try:
        for numero in range(1, CONSULTAS + 1):
            publicar(productor, numero)
            if numero < CONSULTAS:
                print("Esperando %d segundos para la siguiente consulta..." % ESPERA)
                time.sleep(ESPERA)
    finally:
        productor.flush()
        productor.close()
    print("\nPublicacion finalizada.")


if __name__ == "__main__":
    main()
