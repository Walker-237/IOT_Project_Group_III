#include <Wire.h>
#include <Adafruit_MPU6050.h>
#include <Adafruit_Sensor.h>

Adafruit_MPU6050 mpu;
const float G = 9.80665;

void setup() {
  Serial.begin(115200);
  delay(2000);
  Wire.begin(8, 9);

  if (!mpu.begin(0x68, &Wire)) {
    Serial.println("MPU6050 not found");
    while (true) delay(100);
  }
  mpu.setAccelerometerRange(MPU6050_RANGE_8_G);
  mpu.setGyroRange(MPU6050_RANGE_500_DEG);
  mpu.setFilterBandwidth(MPU6050_BAND_21_HZ);

  Serial.println("ax_g,ay_g,az_g,mag_g,gx_dps,gy_dps,gz_dps");
}

void loop() {
  sensors_event_t a, g, t;
  mpu.getEvent(&a, &g, &t);

  float ax = a.acceleration.x / G;
  float ay = a.acceleration.y / G;
  float az = a.acceleration.z / G;
  float mag = sqrt(ax * ax + ay * ay + az * az);

  Serial.printf("%.3f,%.3f,%.3f,%.3f,%.1f,%.1f,%.1f\n",
                ax, ay, az, mag,
                g.gyro.x * 57.2958, g.gyro.y * 57.2958, g.gyro.z * 57.2958);
  delay(100);  // 10 Hz for reading; the 50 Hz sampling comes later
}