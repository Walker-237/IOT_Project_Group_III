/*
  FALL MONITOR - SENDER NODE (ESP32-S3 + MPU6050 [+ SSD1306 OLED])
  -----------------------------------------------------------------
  Reads the MPU6050, runs the fall-detection state machine and publishes
  to the relay broker (FALL-MONITOR-BROKER, 192.168.4.1:1883).

  Wiring (one I2C bus):
    MPU6050 VCC -> 3V3   GND -> GND   SDA -> GPIO 8   SCL -> GPIO 9   AD0 -> GND (addr 0x68)
    OLED    VCC -> 3V3   GND -> GND   SDA -> GPIO 8   SCL -> GPIO 9              (addr 0x3C)

  Libraries (Library Manager):
    - "MQTT" by Joel Gaehwiler
    - only if USE_OLED is 1: "Adafruit SSD1306" (+ "Adafruit GFX Library", installed with it)
  The MPU6050 is read directly with Wire, no library needed.

  Topics:
    iot/fall/<id>/telemetry  QoS 0  summary every 500 ms
    iot/fall/<id>/event      QoS 1  confirmed POSSIBLE_FALL
    iot/fall/<id>/candidate  QoS 0  impacts that were checked and rejected (for evaluation)
    iot/fall/<id>/status     retained, online/offline

  Educational prototype - not a medical device.
*/

#include <WiFi.h>
#include <Wire.h>
#include <MQTT.h>
#include <Preferences.h>

// ======================= SETTINGS =======================
const char* DEVICE_ID = "node01";          // "node02" on the second sender
#define USE_OLED 1                         // 0 if no screen is connected

const char* WIFI_SSID   = "FALL-MONITOR-BROKER";
const char* WIFI_PASS   = "fallmonitor123";
const char* BROKER_IP   = "192.168.4.1";
const int   BROKER_PORT = 1883;

const int SDA_PIN = 8;
const int SCL_PIN = 9;
const int MPU_ADDR = 0x68;

// ---- Detection parameters: starting guesses, TUNE THEM with your trials ----
const float IMPACT_G         = 2.5;    // impact if acceleration magnitude goes above this
const unsigned long IMPACT_WINDOW_MS = 1000;  // after impact: collect peaks
const unsigned long VERIFY_WINDOW_MS = 1500;  // then: check stillness + orientation
const float STILL_MOTION_G   = 0.12;   // "lying still" if mean |a - 1 g| stays below this
const float ORIENT_CHANGE_DEG = 40.0;  // orientation change that supports a fall
const float GYRO_PEAK_DPS    = 120.0;  // rotation speed that supports a fall
const unsigned long COOLDOWN_MS = 10000;      // alert shown this long before re-arming
const char* ALGORITHM_VERSION = "baseline-1";

const unsigned long SAMPLE_MS    = 20;    // 50 Hz sampling
const unsigned long TELEMETRY_MS = 500;   // 2 Hz telemetry
const unsigned long RECONNECT_MS = 2000;
// ========================================================

#if USE_OLED
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
Adafruit_SSD1306 display(128, 64, &Wire, -1);
bool oledOk = false;
#endif

WiFiClient net;
MQTTClient mqtt(512);
Preferences prefs;

char topicTelemetry[48], topicEvent[48], topicCandidate[48], topicStatus[48];

// ---- sensor state ----
float accelScale = 1.0;                 // from calibration: makes rest magnitude = 1 g
float gyroBias[3] = {0, 0, 0};
float ax, ay, az, gx, gy, gz, amag, gmag;
float gLp[3] = {0, 0, 1};               // low-passed gravity direction
bool mpuOk = false;

// ---- detection state machine ----
enum State { NORMAL, CANDIDATE, VERIFY, ALERT };
State state = NORMAL;
const char* stateName[] = {"NORMAL", "CANDIDATE", "VERIFY", "ALERT"};
unsigned long tImpact = 0, tAlert = 0;
float peakAccel = 0, peakGyro = 0;
float preG[3];                          // gravity direction before impact
float motionSum = 0, postSum[3];
int verifyCount = 0;
float lastMotion = 0, lastOrient = 0;
uint32_t eventSeq = 0;

// ---- telemetry summary ----
float telMaxAccel = 0, telMaxGyro = 0;

// ---- events waiting to be sent (if offline) ----
const int QUEUE_SIZE = 5;
String pending[QUEUE_SIZE];
int pendingCount = 0;

unsigned long lastSample = 0, lastTelemetry = 0, lastReconnect = 0, lastOled = 0;

// ======================= MPU6050 =======================
void mpuWrite(uint8_t reg, uint8_t val) {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(reg);
  Wire.write(val);
  Wire.endTransmission();
}

bool mpuInit() {
  Wire.beginTransmission(MPU_ADDR);
  if (Wire.endTransmission() != 0) return false;   // nothing answers at 0x68
  mpuWrite(0x6B, 0x00);   // wake up
  delay(50);
  mpuWrite(0x1A, 0x03);   // digital low-pass filter ~44 Hz
  mpuWrite(0x1B, 0x08);   // gyro  +-500 dps  -> 65.5 LSB per dps
  mpuWrite(0x1C, 0x10);   // accel +-8 g      -> 4096 LSB per g (avoids clipping on impacts)
  return true;
}

bool mpuReadRaw(float &rax, float &ray, float &raz, float &rgx, float &rgy, float &rgz) {
  Wire.beginTransmission(MPU_ADDR);
  Wire.write(0x3B);
  if (Wire.endTransmission(false) != 0) return false;
  if (Wire.requestFrom(MPU_ADDR, 14) != 14) return false;
  int16_t v[7];
  for (int i = 0; i < 7; i++) v[i] = (Wire.read() << 8) | Wire.read();
  rax = v[0] / 4096.0;  ray = v[1] / 4096.0;  raz = v[2] / 4096.0;   // v[3] = temperature
  rgx = v[4] / 65.5;    rgy = v[5] / 65.5;    rgz = v[6] / 65.5;
  return true;
}

void calibrate() {
  Serial.println("Calibrating: keep the sensor STILL for 2 seconds...");
#if USE_OLED
  if (oledOk) { display.clearDisplay(); display.setCursor(0, 0);
    display.println("FALL MONITOR"); display.println(); display.println("Calibrating..."); display.println("keep still"); display.display(); }
#endif
  float sumMag = 0, sg[3] = {0, 0, 0};
  int n = 0;
  for (int i = 0; i < 100; i++) {
    float a1, a2, a3, g1, g2, g3;
    if (mpuReadRaw(a1, a2, a3, g1, g2, g3)) {
      sumMag += sqrt(a1 * a1 + a2 * a2 + a3 * a3);
      sg[0] += g1; sg[1] += g2; sg[2] += g3;
      n++;
    }
    delay(20);
  }
  if (n > 0) {
    accelScale = n / sumMag;
    for (int k = 0; k < 3; k++) gyroBias[k] = sg[k] / n;
  }
  Serial.printf("Calibration done: rest magnitude %.3f g -> scale %.3f, gyro bias %.2f %.2f %.2f dps\n",
                sumMag / max(n, 1), accelScale, gyroBias[0], gyroBias[1], gyroBias[2]);
}

bool readSensor() {
  float a1, a2, a3, g1, g2, g3;
  if (!mpuReadRaw(a1, a2, a3, g1, g2, g3)) return false;
  ax = a1 * accelScale; ay = a2 * accelScale; az = a3 * accelScale;
  gx = g1 - gyroBias[0]; gy = g2 - gyroBias[1]; gz = g3 - gyroBias[2];
  amag = sqrt(ax * ax + ay * ay + az * az);
  gmag = sqrt(gx * gx + gy * gy + gz * gz);
  // slow low-pass of the accel vector = gravity direction (only updated while NORMAL)
  if (state == NORMAL) {
    gLp[0] += 0.05 * (ax - gLp[0]); gLp[1] += 0.05 * (ay - gLp[1]); gLp[2] += 0.05 * (az - gLp[2]);
  }
  return true;
}

float angleBetween(const float a[3], const float b[3]) {
  float dot = a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
  float na = sqrt(a[0] * a[0] + a[1] * a[1] + a[2] * a[2]);
  float nb = sqrt(b[0] * b[0] + b[1] * b[1] + b[2] * b[2]);
  if (na < 0.01 || nb < 0.01) return 0;
  float c = constrain(dot / (na * nb), -1.0f, 1.0f);
  return acos(c) * 180.0 / PI;
}

// ======================= MQTT =======================
bool sendOrQueue(const char* topic, const String& msg, int qos) {
  if (mqtt.connected() && mqtt.publish(topic, msg.c_str(), false, qos)) return true;
  if (pendingCount < QUEUE_SIZE) pending[pendingCount++] = msg;   // keep it for later
  Serial.println("  (offline: event queued)");
  return false;
}

void flushQueue() {
  while (pendingCount > 0 && mqtt.connected()) {
    if (!mqtt.publish(topicEvent, pending[0].c_str(), false, 1)) return;
    Serial.println("  queued event sent");
    for (int i = 1; i < pendingCount; i++) pending[i - 1] = pending[i];
    pendingCount--;
  }
}

bool connectMqtt() {
  Serial.printf("Connecting to broker %s as %s... ", BROKER_IP, DEVICE_ID);
  char will[96];
  snprintf(will, sizeof(will), "{\"device_id\":\"%s\",\"state\":\"offline\"}", DEVICE_ID);
  mqtt.setWill(topicStatus, will, true, 0);
  if (!mqtt.connect(DEVICE_ID)) { Serial.println("failed"); return false; }
  Serial.println("OK");
  char online[128];
  snprintf(online, sizeof(online), "{\"device_id\":\"%s\",\"state\":\"online\",\"algorithm_version\":\"%s\"}",
           DEVICE_ID, ALGORITHM_VERSION);
  mqtt.publish(topicStatus, online, true, 0);   // retained, QoS 0 (QoS 1 retained triggers a broker bug)
  flushQueue();
  return true;
}

void publishTelemetry() {
  char msg[220];
  snprintf(msg, sizeof(msg),
    "{\"schema_version\":1,\"device_id\":\"%s\",\"device_uptime_ms\":%lu,"
    "\"accel_mag_g\":%.3f,\"accel_max_g\":%.3f,\"gyro_max_dps\":%.1f,\"state\":\"%s\"}",
    DEVICE_ID, millis(), amag, telMaxAccel, telMaxGyro, stateName[state]);
  mqtt.publish(topicTelemetry, msg, false, 0);
  telMaxAccel = 0; telMaxGyro = 0;
}

String buildDetectionJson(const char* result) {
  char msg[360];
  snprintf(msg, sizeof(msg),
    "{\"schema_version\":1,\"device_id\":\"%s\",\"event_id\":\"%s-%06lu\",\"device_uptime_ms\":%lu,"
    "\"state\":\"%s\",\"accel_peak_g\":%.2f,\"post_impact_motion_g\":%.3f,\"gyro_peak_dps\":%.1f,"
    "\"orientation_change_deg\":%.1f,\"algorithm_version\":\"%s\"}",
    DEVICE_ID, DEVICE_ID, (unsigned long)eventSeq, tImpact, result,
    peakAccel, lastMotion, peakGyro, lastOrient, ALGORITHM_VERSION);
  return String(msg);
}

// ======================= DETECTION =======================
void setState(State s) {
  if (s != state) Serial.printf("[%lu ms] %s -> %s\n", millis(), stateName[state], stateName[s]);
  state = s;
}

void updateDetection(unsigned long now) {
  switch (state) {
    case NORMAL:
      if (amag > IMPACT_G) {
        tImpact = now;
        peakAccel = amag; peakGyro = gmag;
        for (int k = 0; k < 3; k++) preG[k] = gLp[k];
        setState(CANDIDATE);
      }
      break;

    case CANDIDATE:   // collect peaks right after the impact
      peakAccel = max(peakAccel, amag);
      peakGyro  = max(peakGyro, gmag);
      if (now - tImpact >= IMPACT_WINDOW_MS) {
        motionSum = 0; verifyCount = 0; postSum[0] = postSum[1] = postSum[2] = 0;
        setState(VERIFY);
      }
      break;

    case VERIFY: {    // is it lying still, and did it turn?
      peakGyro = max(peakGyro, gmag);
      motionSum += fabs(amag - 1.0);
      postSum[0] += ax; postSum[1] += ay; postSum[2] += az;
      verifyCount++;
      if (now - tImpact >= IMPACT_WINDOW_MS + VERIFY_WINDOW_MS) {
        lastMotion = motionSum / max(verifyCount, 1);
        lastOrient = angleBetween(preG, postSum);
        bool still   = lastMotion < STILL_MOTION_G;
        bool rotated = lastOrient > ORIENT_CHANGE_DEG || peakGyro > GYRO_PEAK_DPS;

        eventSeq++;
        prefs.putUInt("seq", eventSeq);   // event numbers survive reboots

        if (still && rotated) {
          String msg = buildDetectionJson("POSSIBLE_FALL");
          Serial.println("POSSIBLE FALL: " + msg);
          sendOrQueue(topicEvent, msg, 1);       // QoS 1
          tAlert = now;
          setState(ALERT);
        } else {
          String msg = buildDetectionJson("REJECTED");
          Serial.printf("Rejected (still=%d rotated=%d): %s\n", still, rotated, msg.c_str());
          if (mqtt.connected()) mqtt.publish(topicCandidate, msg.c_str(), false, 0);
          setState(NORMAL);
        }
      }
      break;
    }

    case ALERT:
      if (now - tAlert >= COOLDOWN_MS) {
        gLp[0] = ax; gLp[1] = ay; gLp[2] = az;   // new resting orientation
        setState(NORMAL);
      }
      break;
  }
}

// ======================= OLED =======================
void updateOled() {
#if USE_OLED
  if (!oledOk) return;
  display.clearDisplay();
  display.setTextSize(1);
  display.setCursor(0, 0);
  display.printf("FALL MONITOR/%s\n", DEVICE_ID);
  display.printf("Accel: %.2f g\n", amag);
  if (state == ALERT) {
    display.printf("Peak:  %.2f g\n\n", peakAccel);
    display.setTextSize(2);
    display.println("POSSIBLE");
    display.println("FALL");
    display.setTextSize(1);
  } else {
    display.printf("\nState: %s\n", stateName[state]);
  }
  display.setCursor(0, 56);
  if (!mpuOk) display.print("SENSOR ERROR");
  else display.printf("MQTT: %s", mqtt.connected() ? "CONNECTED" : (pendingCount ? "PENDING" : "OFFLINE"));
  display.display();
#endif
}

// ======================= SETUP / LOOP =======================
void setup() {
  Serial.begin(115200);
  delay(1500);
  Serial.printf("\n=== SENDER %s (MPU6050, %s) ===\n", DEVICE_ID, ALGORITHM_VERSION);

  Wire.begin(SDA_PIN, SCL_PIN);
  Wire.setClock(400000);

#if USE_OLED
  oledOk = display.begin(SSD1306_SWITCHCAPVCC, 0x3C);
  if (oledOk) { display.setTextColor(SSD1306_WHITE); display.setTextSize(1); }
  Serial.println(oledOk ? "OLED found at 0x3C" : "OLED NOT found (check wiring or set USE_OLED 0)");
#endif

  mpuOk = mpuInit();
  if (!mpuOk) {
    Serial.println("ERROR: MPU6050 not found at 0x68 - check SDA=8, SCL=9, VCC, GND, AD0->GND");
  } else {
    Serial.println("MPU6050 found at 0x68");
    calibrate();
    readSensor();
    gLp[0] = ax; gLp[1] = ay; gLp[2] = az;
  }

  prefs.begin("fallmon", false);
  eventSeq = prefs.getUInt("seq", 0);
  Serial.printf("Last event number: %lu\n", (unsigned long)eventSeq);

  snprintf(topicTelemetry, sizeof(topicTelemetry), "iot/fall/%s/telemetry", DEVICE_ID);
  snprintf(topicEvent,     sizeof(topicEvent),     "iot/fall/%s/event",     DEVICE_ID);
  snprintf(topicCandidate, sizeof(topicCandidate), "iot/fall/%s/candidate", DEVICE_ID);
  snprintf(topicStatus,    sizeof(topicStatus),    "iot/fall/%s/status",    DEVICE_ID);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  WiFi.setSleep(false);

  mqtt.begin(BROKER_IP, BROKER_PORT, net);
  mqtt.setKeepAlive(10);
  mqtt.setTimeout(500);   // keep connection attempts short so sampling isn't blocked long
}

void loop() {
  unsigned long now = millis();
  mqtt.loop();

  // 1) Sample the sensor at 50 Hz and run detection (works with or without Wi-Fi)
  if (mpuOk && now - lastSample >= SAMPLE_MS) {
    lastSample = now;
    if (readSensor()) {
      telMaxAccel = max(telMaxAccel, amag);
      telMaxGyro  = max(telMaxGyro, gmag);
      updateDetection(now);
    }
  }

  // 2) Reconnect if needed (not during a detection window, so no impact is missed)
  if (!mqtt.connected() && (state == NORMAL || state == ALERT) && now - lastReconnect > RECONNECT_MS) {
    lastReconnect = now;
    if (WiFi.status() == WL_CONNECTED) connectMqtt();
    else Serial.println("Wi-Fi not connected yet...");
  }

  // 3) Telemetry
  if (mqtt.connected() && now - lastTelemetry >= TELEMETRY_MS) {
    lastTelemetry = now;
    publishTelemetry();
  }

  // 4) Screen
  if (now - lastOled >= 200) {
    lastOled = now;
    updateOled();
  }
}