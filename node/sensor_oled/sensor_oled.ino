#include <Wire.h>
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>
#include <Adafruit_SSD1306.h>

Adafruit_MPU6050 mpu;
Adafruit_SSD1306 display(128, 64, &Wire, -1);

const float G = 9.80665, RAD2DEG = 57.2958;
const uint32_t SAMPLE_MS = 20;   // 50 Hz
const uint32_t PRINT_MS  = 100;  // serial 10 Hz
const uint32_t OLED_MS   = 200;  // screen 5 Hz

float gxBias = 0, gyBias = 0, gzBias = 0, magScale = 1;
float ax, ay, az, mag, gx, gy, gz;
uint32_t lastSample, lastPrint, lastOled, lastRate, sampleCount = 0;
float rateHz = 0;

void showMessage(const char* l1, const char* l2) {
  display.clearDisplay();
  display.setCursor(0, 0);  display.println(l1);
  display.setCursor(0, 16); display.println(l2);
  display.display();
}

void calibrate() {
  showMessage("Calibrating...", "Keep still");
  const int N = 200;
  double sgx = 0, sgy = 0, sgz = 0, smag = 0;
  for (int i = 0; i < N; i++) {
    sensors_event_t a, g, t;
    mpu.getEvent(&a, &g, &t);
    float x = a.acceleration.x / G, y = a.acceleration.y / G, z = a.acceleration.z / G;
    smag += sqrt(x * x + y * y + z * z);
    sgx += g.gyro.x * RAD2DEG; sgy += g.gyro.y * RAD2DEG; sgz += g.gyro.z * RAD2DEG;
    delay(10);
  }
  gxBias = sgx / N; gyBias = sgy / N; gzBias = sgz / N;
  magScale = 1.0 / (smag / N);
  Serial.printf("CALIB gyro_bias_dps=%.2f,%.2f,%.2f mag_rest_g=%.4f scale=%.4f\n",
                gxBias, gyBias, gzBias, smag / N, magScale);
}

void readImu() {
  sensors_event_t a, g, t;
  mpu.getEvent(&a, &g, &t);
  ax = a.acceleration.x / G * magScale;
  ay = a.acceleration.y / G * magScale;
  az = a.acceleration.z / G * magScale;
  mag = sqrt(ax * ax + ay * ay + az * az);
  gx = g.gyro.x * RAD2DEG - gxBias;
  gy = g.gyro.y * RAD2DEG - gyBias;
  gz = g.gyro.z * RAD2DEG - gzBias;
}

void updateOled() {
  display.clearDisplay();
  display.setCursor(0, 0);  display.println("FALL MONITOR / node01");
  display.setCursor(0, 16); display.printf("Accel: %.2f g", mag);
  display.setCursor(0, 28); display.printf("Rate:  %.0f Hz", rateHz);
  display.setCursor(0, 40); display.println("State: NORMAL");
  display.setCursor(0, 52); display.println("MQTT:  OFF");
  display.display();
}

void setup() {
  Serial.begin(115200);
  delay(2000);
  Wire.begin(8, 9);
  Wire.setClock(400000);  // fast I2C so the OLED refresh doesn't block sampling

  if (!display.begin(SSD1306_SWITCHCAPVCC, 0x3C)) {
    Serial.println("OLED not found");
    while (true) delay(100);
  }
  display.setTextSize(1);
  display.setTextColor(SSD1306_WHITE);

  if (!mpu.begin(0x68, &Wire)) {
    showMessage("MPU6050 not found", "");
    while (true) delay(100);
  }
  mpu.setAccelerometerRange(MPU6050_RANGE_8_G);
  mpu.setGyroRange(MPU6050_RANGE_500_DEG);
  mpu.setFilterBandwidth(MPU6050_BAND_21_HZ);

  calibrate();
  Serial.println("ax_g,ay_g,az_g,mag_g,gx_dps,gy_dps,gz_dps,rate_hz");
  lastSample = lastPrint = lastOled = lastRate = millis();
}

void loop() {
  uint32_t now = millis();

  if (now - lastSample >= SAMPLE_MS) {   // no delay(): non-blocking
    lastSample += SAMPLE_MS;
    readImu();
    sampleCount++;
  }
  if (now - lastRate >= 1000) {
    rateHz = sampleCount * 1000.0 / (now - lastRate);
    sampleCount = 0;
    lastRate = now;
  }
  if (now - lastPrint >= PRINT_MS) {
    lastPrint = now;
    Serial.printf("%.3f,%.3f,%.3f,%.3f,%.1f,%.1f,%.1f,%.1f\n",
                  ax, ay, az, mag, gx, gy, gz, rateHz);
  }
  if (now - lastOled >= OLED_MS) {
    lastOled = now;
    updateOled();
  }
}
