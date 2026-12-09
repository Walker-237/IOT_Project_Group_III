#include <WiFi.h>
#include <PicoMQTT.h>
#include "secrets.h"

PicoMQTT::Server mqtt;

void setup() {
  Serial.begin(115200);
  delay(2000);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  while (WiFi.status() != WL_CONNECTED) { delay(500); Serial.print("."); }
  Serial.printf("\nBroker IP: %s  port 1883\n", WiFi.localIP().toString().c_str());

  mqtt.subscribe("#", [](const char* topic, const char* payload) {
    Serial.printf("[%lu] %s %s\n", millis(), topic, payload);   // broker log
  });
  mqtt.begin();
}

void loop() {
  mqtt.loop();
}
