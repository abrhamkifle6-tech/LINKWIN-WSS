# LINKWIN protocol v1

## WebSocket

- URL: `wss://HOST/ws`
- Port: 443
- Authorization: `Bearer DEVICE_TOKEN`
- Text frames: JSON control messages
- Binary frames: fixed-size audio frames

## Registration

Client sends:
```json
{"type":"register","deviceId":"radio-a","room":"default"}
```

Server replies:
```json
{"type":"registered","deviceId":"radio-a","room":"default"}
```

## Heartbeat

Client sends every 10 seconds:
```json
{"type":"heartbeat"}
```

Server replies:
```json
{"type":"heartbeat_ack","at":1730000000000}
```

## PTT floor

Request:
```json
{"type":"ptt","state":"start"}
```

Grant:
```json
{"type":"floor","state":"granted"}
```

Busy:
```json
{"type":"floor","state":"busy"}
```

Release:
```json
{"type":"ptt","state":"stop"}
```

## Binary audio frame (172 bytes)

| Offset | Length | Meaning |
|---:|---:|---|
| 0 | 4 | ASCII `LWA1` |
| 4 | 4 | sequence uint32 little-endian |
| 8 | 2 | sample count uint16 LE (160) |
| 10 | 2 | sample rate uint16 LE (8000) |
| 12 | 320 | 160 signed PCM16 little-endian samples |

Server forwards audio only to other registered clients in the same room while the sender owns the PTT floor.
