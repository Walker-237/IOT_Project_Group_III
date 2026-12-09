#include <Wire.h>

void setup() {
  Serial.begin(115200);
  delay(2000);
  Wire.begin(8, 9);  // SDA = GPIO 8, SCL = GPIO 9
  Serial.println("I2C scan...");
}

void loop() {
  int found = 0;
  for (byte addr = 1; addr < 127; addr++) {
    Wire.beginTransmission(addr);
    if (Wire.endTransmission() == 0) {
      Serial.printf("Found device at 0x%02X\n", addr);
      found++;
    }
  }
  if (found == 0) Serial.println("No device found");
  Serial.println("---");
  delay(3000);
}