# LINKWIN WSS DMA half-duplex firmware

This is an isolated firmware variant. It preserves the existing LINKWIN WebSocket protocol, room, device identity, pins, and 8 kHz `LWA1` audio frames.

Audio engine:

- GPIO34 analog microphone through the ESP32 legacy I2S ADC DMA driver while transmitting.
- Built-in DAC on GPIO25 through I2S DAC DMA while receiving.
- The I2S peripheral is stopped and uninstalled before changing direction.
- The microphone is enabled only while physical PTT is held and the relay floor is granted.
- The speaker path is stopped while PTT is pressed.

Before compiling, copy the existing project `secrets.h` into this folder. Do not copy secrets into source control.

This folder is experimental and separate from `firmware/LINKWIN_WSS_ESP32`; the restored project remains unchanged.
