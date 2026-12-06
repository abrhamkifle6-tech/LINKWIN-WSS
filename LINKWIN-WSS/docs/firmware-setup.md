# Firmware setup (current analog profile)

This repository currently implements the existing classic ESP32 DevKit V1 analog prototype:

| Part | Connection |
|---|---|
| MAX9814 OUT | GPIO34 |
| ESP32 DAC → PAM8403 input | GPIO25 |
| PTT button to GND | GPIO13, `INPUT_PULLUP` |
| Emergency transmit-stop button to GND | GPIO12, `INPUT_PULLUP`, active LOW |
| Red LED | GPIO15 through resistor |
| Green LED | GPIO27 through resistor |

The INMP441/MAX98357A I2S pinout in the newer written proposal is not the confirmed build and is deliberately not used. Do not upload this sketch to an I2S-only wiring harness.

## Arduino IDE

Install Espressif's **esp32** board package and select **ESP32 Dev Module**. The sketch targets Arduino-ESP32 3.3.x (the project was authored against 3.3.12). Install the Links2004/Markus Sattler **WebSockets** library, recommended 2.7.2.

Edit only the private configuration in `secrets.h`: Wi-Fi values, `DEVICE_TOKEN`, a unique `LINKWIN_DEVICE_ID`, and the common `LINKWIN_ROOM_ID`. The committed sketch already uses `linkwin-wss-1.onrender.com`, `/ws`, and TLS port 443. It synchronizes NTP time before TLS and uses a core-0 network task plus dedicated core-1 capture and playback tasks. Use a unique device ID per radio and the same room for radios that should talk.

## TLS

`root_ca.h` intentionally contains a placeholder. Obtain the trusted CA certificate for the deployed Render hostname from the certificate chain and paste the public PEM into `ROOT_CA_PEM`. The sketch refuses to start WSS while the placeholder remains. Never use `setInsecure()`, embed a private key, or commit the real token.

## Upload and test

Select the correct COM port, use 115200 baud, upload, and open Serial Monitor at 115200. Confirm Wi-Fi, WSS, `[AUTH] Device registered`, and then `[PTT] Floor granted`. The firmware reconnects Wi-Fi/WSS, re-registers after every connection, sends a 10-second application heartbeat, tracks sequence gaps, bounds its playback ring, mutes playback while transmitting, and clears stale playback on PTT transitions.

The 8-bit internal DAC and analog path are prototype limitations. Audio quality, latency, and reconnection behavior require physical validation; this environment cannot compile/upload Arduino firmware or test speakers.
