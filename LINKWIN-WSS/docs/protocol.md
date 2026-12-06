# LINKWIN protocol v1 (authoritative)

The current repository targets the existing analog MAX9814/PAM8403 hardware. The later INMP441/MAX98357A I2S proposal is not implemented here; do not mix its pins or 16 kHz format into this build.

- WebSocket URL: `wss://linkwin-wss-1.onrender.com/ws` (host-only form for firmware: `linkwin-wss-1.onrender.com`)
- Authentication: HTTP `Authorization: Bearer DEVICE_TOKEN` during the WebSocket handshake
- Text frames: UTF-8 JSON control messages
- Binary frames: fixed-size little-endian PCM frames
- One active transmitter per room; sender never receives its own audio

## Control messages

Register once after every successful connection:

```json
{"type":"register","deviceId":"radio-a","room":"default"}
```

IDs are 1–32 characters matching `[A-Za-z0-9_-]+`. If a second connection registers the same device ID and room, the newest connection replaces the old one and any held floor is released.

Heartbeat, every 10 seconds:

```json
{"type":"heartbeat"}
```

PTT start/stop:

```json
{"type":"ptt","state":"start","id":17}
{"type":"ptt","state":"stop","id":18}
```

The optional numeric `id` is echoed in `floor` replies. A `stop` always receives a `floor/released` acknowledgement, even if that connection did not hold the floor. A busy reply includes the current holder deviceId. Heartbeat acknowledgements include `holder` and `youHaveFloor` for resynchronization. Server-initiated revocations omit `id` and include their `reason`. Malformed JSON, invalid identities, unauthorized PTT, invalid frames, and strict control violations receive an error and close the connection; heartbeat/PTT bursts are dropped softly.

## Binary audio frame

Every frame is exactly **332 bytes** and represents 20 ms of audio:

| Offset | Length | Meaning |
|---:|---:|---|
| 0 | 4 | ASCII `LWA1` |
| 4 | 4 | sequence number, unsigned uint32 little-endian |
| 8 | 2 | sample count, uint16 LE, exactly `160` |
| 10 | 2 | sample rate, uint16 LE, exactly `8000` |
| 12 | 320 | 160 signed PCM16 little-endian mono samples |

The relay validates magic, exact size, sample count, and sample rate before forwarding, requires an increasing uint32 sequence (with wraparound), and accepts audio only from the registered floor holder. Audio uses an independent token bucket with a 75-frame/second refill rate and a 100-frame burst (normal operation is 50 frames/second); control traffic is limited to 30 messages per 10 seconds. Receiver buffering is bounded, so overloaded receivers may drop frames rather than consume unbounded memory. WSS encrypts transport, but this is not end-to-end encryption: the relay can access audio.
