/*
 * PROYECTO: 40ºC a la sombra - Monitorización IoT Estrés Térmico
 * 
 * Hardware:
 *   - ESP32 Wemos D1 R32
 *   - Shield HY-M302 (DHT11 en GPIO17)
 *   - MAX30102 (I2C: SDA=GPIO21, SCL=GPIO22)
 * 
 * Publica por MQTT al broker Mosquitto de la Raspberry Pi.
 * Topics:
 *   esp32/humedad    → JSON con humedad del DHT11
 *   esp32/biometrico → JSON con BPM del MAX30102
 * 
 * Librerías necesarias (instalar desde Library Manager):
 *   1. DHT sensor library (Adafruit)
 *   2. Adafruit Unified Sensor
 *   3. SparkFun MAX3010x Pulse and Proximity Sensor Library
 *   4. PubSubClient (by Nick O'Leary)
 * 
 * Placa en Arduino IDE: "ESP32 Dev Module"
 * Velocidad Serial Monitor: 115200 baud
 * ============================================================
 */

#include <WiFi.h>
#include <PubSubClient.h>
#include <DHT.h>
#include <Wire.h>
#include "MAX30105.h"
#include "heartRate.h"

// ============================================================
// CONFIGURACIÓN WiFi - CAMBIAR POR TUS DATOS
// ============================================================
const char* WIFI_SSID     = "MIWIFI_jRCx";
const char* WIFI_PASSWORD = "MbdDanmN";
//const char* WIFI_SSID     = "IOT";
//const char* WIFI_PASSWORD = "53JP5wq@";

// ============================================================
// CONFIGURACIÓN MQTT - Broker en Raspberry Pi
// ============================================================
//Casa
const char* MQTT_BROKER   = "192.168.1.146";
//Clase
//const char* MQTT_BROKER   = "192.168.8.38";

const int   MQTT_PORT     = 1883;
const char* MQTT_CLIENT   = "esp32-sensores";
const char* TOPIC_HUMEDAD    = "esp32/humedad";
const char* TOPIC_BIOMETRICO = "esp32/biometrico";

// ============================================================
// CONFIGURACIÓN SENSORES
// ============================================================
#define DHTPIN  17
#define DHTTYPE DHT11
DHT dht(DHTPIN, DHTTYPE);

MAX30105 pulseSensor;

// ============================================================
// VARIABLES FRECUENCIA CARDÍACA
// ============================================================
const byte RATE_SIZE = 4;
byte rates[RATE_SIZE];
byte rateSpot = 0;
long lastBeat = 0;
float beatsPerMinute = 0;
int beatAvg = 0;

// ============================================================
// MQTT y WiFi
// ============================================================
WiFiClient espClient;
PubSubClient mqtt(espClient);
unsigned long lastPublish = 0;
const long PUBLISH_INTERVAL = 5000; // publicar cada 5 segundos

// ============================================================
// FUNCIONES
// ============================================================

void conectarWiFi() {
  Serial.print("Conectando a WiFi");
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  
  int intentos = 0;
  while (WiFi.status() != WL_CONNECTED && intentos < 20) {
    delay(500);
    Serial.print(".");
    intentos++;
  }
  
  if (WiFi.status() == WL_CONNECTED) {
    Serial.println();
    Serial.print("WiFi OK - IP: ");
    Serial.println(WiFi.localIP());
  } else {
    Serial.println();
    Serial.println("ERROR: No se pudo conectar al WiFi");
  }
}

void conectarMQTT() {
  while (!mqtt.connected()) {
    Serial.print("Conectando MQTT...");
    if (mqtt.connect(MQTT_CLIENT)) {
      Serial.println(" OK");
    } else {
      Serial.print(" Error: ");
      Serial.println(mqtt.state());
      delay(2000);
    }
  }
}

void setup() {
  Serial.begin(115200);
  Serial.println("=== Estrés Térmico - ESP32 ===");
  
  // WiFi
  conectarWiFi();
  
  // MQTT
  mqtt.setServer(MQTT_BROKER, MQTT_PORT);
  
  // DHT11
  dht.begin();
  Serial.println("DHT11 iniciado (GPIO17)");
  
  // MAX30102
  if (pulseSensor.begin(Wire, I2C_SPEED_FAST)) {
    Serial.println("MAX30102 iniciado (I2C)");
    pulseSensor.setup();
    pulseSensor.setPulseAmplitudeRed(0x0A);
    pulseSensor.setPulseAmplitudeGreen(0);
  } else {
    Serial.println("ERROR: MAX30102 no encontrado");
  }
  
  Serial.println("------------------------------");
}

void loop() {
  // Reconectar WiFi si se pierde
  if (WiFi.status() != WL_CONNECTED) {
    conectarWiFi();
  }
  
  // Reconectar MQTT si se pierde
  if (!mqtt.connected()) {
    conectarMQTT();
  }
  mqtt.loop();
  
  // Leer MAX30102 continuamente (necesita muestreo rápido)
  long irValue = pulseSensor.getIR();
  
  if (checkForBeat(irValue)) {
    long delta = millis() - lastBeat;
    lastBeat = millis();
    
    beatsPerMinute = 60 / (delta / 1000.0);
    
    if (beatsPerMinute > 20 && beatsPerMinute < 255) {
      rates[rateSpot++] = (byte)beatsPerMinute;
      rateSpot %= RATE_SIZE;
      
      beatAvg = 0;
      for (byte x = 0; x < RATE_SIZE; x++) {
        beatAvg += rates[x];
      }
      beatAvg /= RATE_SIZE;
    }
  }
  
  // Publicar cada 5 segundos
  unsigned long now = millis();
  if (now - lastPublish >= PUBLISH_INTERVAL) {
    lastPublish = now;
    
    // --- Leer DHT11 ---
    float humedad = dht.readHumidity();
    
    if (!isnan(humedad)) {
      // Publicar humedad
      char jsonHumedad[128];
      snprintf(jsonHumedad, sizeof(jsonHumedad),
        "{\"humedad\":%.1f,\"unidad\":\"%%\",\"sensor\":\"DHT11\"}",
        humedad);
      
      mqtt.publish(TOPIC_HUMEDAD, jsonHumedad);
      Serial.print("[OK] Humedad: ");
      Serial.print(humedad);
      Serial.println(" %");
    } else {
      Serial.println("[ERROR] DHT11 sin lectura");
    }
    
    // --- Publicar BPM ---
    bool dedoPresente = (pulseSensor.getIR() > 50000);
    
    char jsonBio[128];
    snprintf(jsonBio, sizeof(jsonBio),
      "{\"bpm\":%d,\"dedo\":%s,\"sensor\":\"MAX30102\"}",
      dedoPresente ? beatAvg : 0,
      dedoPresente ? "true" : "false");
    
    mqtt.publish(TOPIC_BIOMETRICO, jsonBio);
    Serial.print("[OK] BPM: ");
    Serial.print(dedoPresente ? beatAvg : 0);
    Serial.println(dedoPresente ? " (dedo detectado)" : " (sin dedo)");
    
    Serial.println("------------------------------");
  }
}
