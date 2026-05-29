"""Lee TEMPERATURA del SensorTile.Box PRO vía BLE y publica en broker MQTT local.

Si la cajita se apaga, detecta la desconexión y se reconecta
automáticamente cuando vuelva a encenderse.

Uso:
    python3 sensortile_temperatura_mqtt.py
    python3 sensortile_temperatura_mqtt.py --intervalo 5
"""
import asyncio
import argparse
import json
import struct
import signal
import sys
import time
from datetime import datetime, timezone

from bleak import BleakClient, BleakError, BleakScanner
import paho.mqtt.client as mqtt

# CONFIGURACIÓN SENSORTILE
MAC_SENSORTILE = "CE:9E:57:98:59:E1"
CHAR_TEMPERATURA = "00040000-0001-11e1-ac36-0002a5d5c51b"

# CONFIGURACIÓN MQTT
MQTT_TOPIC = "sensortile/temperatura"
MQTT_TOPIC_STATUS = "sensortile/status"
MQTT_CLIENT_ID = "raspi-sensortile-temp"
MQTT_PORT = 1883
MQTT_QOS = 1

# ESTADO GLOBAL
ultima_temperatura = None
ultimo_dato_ble = 0
TIMEOUT_BLE = 15.0
ejecutando = True


def parsear_args():
    parser = argparse.ArgumentParser(
        description="Lee temperatura del SensorTile y publica en MQTT local"
    )
    parser.add_argument(
        "--broker",
        default="localhost",
        help="IP del broker MQTT (default: localhost)"
    )
    parser.add_argument(
        "--intervalo",
        type=float,
        default=5.0,
        help="Segundos entre publicaciones MQTT (default: 5)"
    )
    return parser.parse_args()


def conectar_mqtt(broker, port):
    cliente = mqtt.Client(client_id=MQTT_CLIENT_ID)

    def on_connect(client, userdata, flags, rc):
        if rc == 0:
            print(f"[MQTT] Conectado al broker {broker}:{port}")
        else:
            print(f"[MQTT] Error de conexión, código: {rc}")

    def on_disconnect(client, userdata, rc):
        print(f"[MQTT] Desconectado del broker (rc={rc})")

    cliente.on_connect = on_connect
    cliente.on_disconnect = on_disconnect

    cliente.will_set(
        MQTT_TOPIC_STATUS,
        json.dumps({"estado": "offline", "sensor": "temperatura"}),
        qos=MQTT_QOS,
        retain=True
    )

    try:
        cliente.connect(broker, port, keepalive=60)
        cliente.loop_start()
    except Exception as e:
        print(f"[MQTT] No se pudo conectar al broker: {e}")
        sys.exit(1)

    return cliente


def decodificar_temperatura(data):
    if len(data) < 4:
        return None
    try:
        timestamp, temp_raw = struct.unpack_from("<Hh", data, 0)
        return temp_raw / 10.0
    except struct.error:
        return None


def callback_notificacion(sender, data):
    global ultima_temperatura, ultimo_dato_ble
    temp = decodificar_temperatura(data)
    if temp is not None:
        ultima_temperatura = temp
        ultimo_dato_ble = time.time()


async def sesion_ble(cliente_mqtt, args):
    """Una sesión BLE. Retorna True si debe reintentar, False si hay que parar."""
    global ultima_temperatura, ultimo_dato_ble

    print(f"[BLE] Conectando a SensorTile ({MAC_SENSORTILE})...")

    try:
        async with BleakClient(MAC_SENSORTILE, timeout=10.0) as client:
            if not client.is_connected:
                print("[BLE] No se pudo conectar")
                return True

            print("[BLE] Conectado al SensorTile")
            await client.start_notify(CHAR_TEMPERATURA, callback_notificacion)
            ultimo_dato_ble = time.time()
            ultima_temperatura = None

            while ejecutando:
                await asyncio.sleep(args.intervalo)

                if not ejecutando:
                    break

                ahora = time.time()
                tiempo_sin_datos = ahora - ultimo_dato_ble

                # Si no hay datos en TIMEOUT_BLE segundos, la cajita se apagó
                if tiempo_sin_datos > TIMEOUT_BLE:
                    print(f"[TIMEOUT] SensorTile sin datos hace {tiempo_sin_datos:.0f}s → desconectando BLE")
                    try:
                        await client.stop_notify(CHAR_TEMPERATURA)
                    except Exception:
                        pass
                    return True  # reintentar conexión

                if ultima_temperatura is not None:
                    payload = {
                        "temperatura": ultima_temperatura,
                        "unidad": "C",
                        "sensor": "STTS22H",
                        "dispositivo": "SensorTile.box PRO",
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }

                    resultado = cliente_mqtt.publish(
                        MQTT_TOPIC, json.dumps(payload), qos=MQTT_QOS
                    )

                    if resultado.rc == mqtt.MQTT_ERR_SUCCESS:
                        print(f"[OK] {ultima_temperatura:.1f} °C → {MQTT_TOPIC}")
                    else:
                        print(f"[ERROR] Fallo al publicar (rc={resultado.rc})")

            return False  # Ctrl+C, no reintentar

    except BleakError as e:
        print(f"[BLE] Error: {e}")
        return True  # reintentar
    except Exception as e:
        print(f"[ERROR] {e}")
        return True


async def bucle_principal(args):
    global ejecutando

    cliente_mqtt = conectar_mqtt(args.broker, MQTT_PORT)

    print(f"[INFO] Publicando cada {args.intervalo}s en {MQTT_TOPIC}")
    print(f"[INFO] Timeout BLE: {TIMEOUT_BLE}s")
    print(f"[INFO] Reconexión automática activada")
    print("-" * 50)

    while ejecutando:
        reintentar = await sesion_ble(cliente_mqtt, args)

        if not reintentar or not ejecutando:
            break

        print("[INFO] Esperando 5s antes de reintentar conexión BLE...")
        for i in range(5):
            if not ejecutando:
                break
            await asyncio.sleep(1)

    # Limpieza
    cliente_mqtt.publish(
        MQTT_TOPIC_STATUS,
        json.dumps({"estado": "offline", "sensor": "temperatura"}),
        qos=MQTT_QOS,
        retain=True
    )
    cliente_mqtt.loop_stop()
    cliente_mqtt.disconnect()
    print("[INFO] Desconectado. Fin.")


def signal_handler(sig, frame):
    global ejecutando
    print("\n[INFO] Ctrl+C detectado, cerrando...")
    ejecutando = False


if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    args = parsear_args()
    asyncio.run(bucle_principal(args))