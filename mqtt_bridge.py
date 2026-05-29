"""
mqtt_bridge.py
--------------
Bridge MQTT: recoge datos de los tres sensores del broker local,
los combina en un solo JSON con worker_id, y publica UN solo
mensaje cada 5 segundos al broker remoto (EC2 AWS).

Incluye detección de sensores desconectados: si un sensor no
envía datos en 15 segundos, su valor se pone a null.

Topic de salida: estres_termico/trabajador_001

Uso:
    python3 mqtt_bridge.py
    python3 mqtt_bridge.py --remoto 3.217.244.39
"""

import argparse
import json
import sys
import time
import signal
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

# CONFIGURACIÓN
LOCAL_BROKER = "localhost"
LOCAL_PORT = 1883

REMOTE_BROKER = "3.217.244.39"
REMOTE_PORT = 1883

WORKER_ID = "trabajador_001"
TOPIC_SALIDA = f"estres_termico/{WORKER_ID}"
INTERVALO = 5.0
TIMEOUT_SENSOR = 15.0  # segundos sin datos = sensor desconectado

TOPICS = [
    "sensortile/temperatura",
    "esp32/humedad",
    "esp32/biometrico"
]

# Datos compartidos con timestamps de última recepción
datos_actuales = {
    "temperatura": None,
    "humedad": None,
    "bpm": None,
    "dedo": None
}

ultimo_recibido = {
    "temperatura": 0,
    "humedad": 0,
    "biometrico": 0
}

ejecutando = True


def signal_handler(sig, frame):
    global ejecutando
    print("\n[INFO] Ctrl+C detectado, cerrando...")
    ejecutando = False


def parsear_args():
    parser = argparse.ArgumentParser(
        description="Bridge MQTT: Raspberry local → EC2"
    )
    parser.add_argument(
        "--remoto",
        default=REMOTE_BROKER,
        help=f"IP del broker remoto (default: {REMOTE_BROKER})"
    )
    return parser.parse_args()


def on_message_local(client, userdata, msg):
    """Procesa cada mensaje que llega del broker local."""
    try:
        payload = json.loads(msg.payload.decode())
        topic = msg.topic
        ahora = time.time()

        if topic == "sensortile/temperatura":
            if datos_actuales["temperatura"] is None:
                print("[CONECTADO] SensorTile temperatura reconectado")
            datos_actuales["temperatura"] = payload.get("temperatura")
            ultimo_recibido["temperatura"] = ahora
        elif topic == "esp32/humedad":
            if datos_actuales["humedad"] is None:
                print("[CONECTADO] ESP32 humedad reconectado")
            datos_actuales["humedad"] = payload.get("humedad")
            ultimo_recibido["humedad"] = ahora
        elif topic == "esp32/biometrico":
            if datos_actuales["bpm"] is None:
                print("[CONECTADO] ESP32 biométrico reconectado")
            datos_actuales["bpm"] = payload.get("bpm")
            datos_actuales["dedo"] = payload.get("dedo")
            ultimo_recibido["biometrico"] = ahora

    except Exception as e:
        print(f"[ERROR] Procesando mensaje de {msg.topic}: {e}")


def limpiar_datos_stale():
    """Si un sensor lleva más de TIMEOUT_SENSOR segundos sin enviar, poner a None."""
    ahora = time.time()

    if ahora - ultimo_recibido["temperatura"] > TIMEOUT_SENSOR:
        if datos_actuales["temperatura"] is not None:
            print("[TIMEOUT] SensorTile temperatura desconectado")
        datos_actuales["temperatura"] = None

    if ahora - ultimo_recibido["humedad"] > TIMEOUT_SENSOR:
        if datos_actuales["humedad"] is not None:
            print("[TIMEOUT] ESP32 humedad desconectado")
        datos_actuales["humedad"] = None

    if ahora - ultimo_recibido["biometrico"] > TIMEOUT_SENSOR:
        if datos_actuales["bpm"] is not None:
            print("[TIMEOUT] ESP32 biométrico desconectado")
        datos_actuales["bpm"] = None
        datos_actuales["dedo"] = None


def main():
    global ejecutando

    args = parsear_args()
    remote_broker = args.remoto

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Cliente LOCAL (se suscribe a los sensores)
    cliente_local = mqtt.Client(client_id="bridge-local")
    cliente_local.on_message = on_message_local

    def on_connect_local(client, userdata, flags, rc):
        if rc == 0:
            print(f"[LOCAL] Conectado a {LOCAL_BROKER}:{LOCAL_PORT}")
            for topic in TOPICS:
                client.subscribe(topic, qos=1)
                print(f"[LOCAL] Suscrito a: {topic}")
        else:
            print(f"[LOCAL] Error de conexión: {rc}")

    cliente_local.on_connect = on_connect_local

    # Cliente REMOTO (publica en EC2)
    cliente_remoto = mqtt.Client(client_id="bridge-remoto")

    def on_connect_remoto(client, userdata, flags, rc):
        if rc == 0:
            print(f"[REMOTO] Conectado a {remote_broker}:{REMOTE_PORT}")
        else:
            print(f"[REMOTO] Error de conexión: {rc}")

    cliente_remoto.on_connect = on_connect_remoto

    # Conectar ambos
    try:
        cliente_local.connect(LOCAL_BROKER, LOCAL_PORT, keepalive=60)
        cliente_local.loop_start()
    except Exception as e:
        print(f"[LOCAL] No se pudo conectar: {e}")
        sys.exit(1)

    try:
        cliente_remoto.connect(remote_broker, REMOTE_PORT, keepalive=60)
        cliente_remoto.loop_start()
    except Exception as e:
        print(f"[REMOTO] No se pudo conectar a {remote_broker}: {e}")
        sys.exit(1)

    print("=" * 50)
    print(f"Bridge activo: {WORKER_ID}")
    print(f"Broker remoto: {remote_broker}:{REMOTE_PORT}")
    print(f"Topic salida: {TOPIC_SALIDA}")
    print(f"Publicando cada {INTERVALO}s")
    print(f"Timeout sensores: {TIMEOUT_SENSOR}s")
    print("Ctrl+C para detener")
    print("=" * 50)

    # Esperar para que lleguen los primeros datos
    print("[INFO] Esperando primeros datos de sensores...")
    time.sleep(3)

    # Bucle principal
    while ejecutando:
        # Limpiar datos de sensores desconectados
        limpiar_datos_stale()

        mensaje = {
            "worker_id": WORKER_ID,
            "temperatura": datos_actuales["temperatura"],
            "humedad": datos_actuales["humedad"],
            "bpm": datos_actuales["bpm"],
            "dedo": datos_actuales["dedo"],
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        resultado = cliente_remoto.publish(
            TOPIC_SALIDA,
            json.dumps(mensaje),
            qos=1
        )

        t = datos_actuales["temperatura"] if datos_actuales["temperatura"] is not None else "--"
        h = datos_actuales["humedad"] if datos_actuales["humedad"] is not None else "--"
        b = datos_actuales["bpm"] if datos_actuales["bpm"] is not None else "--"

        if resultado.rc == mqtt.MQTT_ERR_SUCCESS:
            print(f"[→ EC2] {WORKER_ID} | {t}°C | {h}% | {b} BPM")
        else:
            print(f"[ERROR] Fallo publicando en EC2, rc={resultado.rc}")

        time.sleep(INTERVALO)

    # Limpieza
    cliente_local.loop_stop()
    cliente_local.disconnect()
    cliente_remoto.loop_stop()
    cliente_remoto.disconnect()
    print("[INFO] Bridge detenido.")


if __name__ == "__main__":
    main()