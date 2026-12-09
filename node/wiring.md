# Node wiring (ESP32-S3 NeuroBoard + MPU6050 + OLED)

Photo: [wiring.png](wiring.png)

## I2C bus (shared)

| Signal | ESP32-S3 pin |
|--------|--------------|
| SDA    | GPIO 8       |
| SCL    | GPIO 9       |

## Devices

| Module  | I2C address | VCC          | GND          |
|---------|-------------|--------------|--------------|
| MPU6050 | 0x68        | 3V3 (+ rail) | GND (- rail) |
| OLED    | 0x3C        | 3V3 (+ rail) | GND (- rail) |

3V3 from the board feeds the + rail; board GND feeds the - rail.

## Verification

`i2c_scanner/i2c_scanner.ino` reports:

```
Found device at 0x3C
Found device at 0x68
```
