# Reliability and audio behavior

The ESP32 keeps WebSocket access in the network task. The physical PTT and the relay floor grant are both required before the capture path can transmit; releasing PTT immediately clears the transmit interlock and prevents buffered microphone samples from being sent. The emergency stop input also forces transmit inactive.

PTT control messages carry a monotonically increasing request ID. A delayed `granted` or `busy` reply for an older start request is ignored. Stop requests are retried until acknowledged, and heartbeat acknowledgements reconcile the local floor state at least once per heartbeat.

Audio remains the existing fixed wire format: 8 kHz mono PCM16, 160 samples per 20 ms frame, 332 bytes including the LWA1 header. The relay forwards audio only from the registered connection holding the room floor. The firmware uses the existing capture high-pass, gate, AGC, bounded TX queue, jitter buffer, and playback underrun protections; this document does not change the ISR/DSP format.

For a board-specific identity, define `LINKWIN_DEVICE_ID` in the private build configuration, or leave it empty to derive `radio-<last-three-MAC-bytes>`. Wi-Fi recovery tries the configured SSID first, then visible scanned SSIDs using the configured Wi-Fi password, as authorized for the Wingate indoor deployment. The password is never printed.

The DAC timer ISR uses the direct register path because calling `dacWrite()` from an ISR is unsafe. This choice must be verified on the actual ESP32 hardware: confirm clean playback, no watchdog resets, and correct DAC output after flashing.