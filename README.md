# DroneRF — Unified RF Control System

Aggregates up to **100 drone RF channels** across multiple frequency bands into a
single WiFi-based remote control dashboard.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│              DroneRF Aggregator Server                  │
│  ┌────────────────┐   ┌─────────────┐   ┌───────────┐  │
│  │  WebSocket Hub │   │  REST API   │   │  Health   │  │
│  │  :8765         │   │  :5000/api  │   │  Monitor  │  │
│  └────────┬───────┘   └─────────────┘   └───────────┘  │
└───────────┼─────────────────────────────────────────────┘
            │ WiFi (WebSocket)
     ┌──────┴──────────────────────────────────┐
     │                                         │
  Drone 1                                   Drone N (≤100)
  RF: 2.4GHz / 5.8GHz                       RF: 433MHz / 915MHz
  (drone_client.py)                          (drone_client.py)
```

## RF Bands Supported

| Band   | Frequency Range    | Typical Use        |
|--------|--------------------|--------------------|
| 433MHz | 433.05 – 434.79MHz | Long-range control |
| 868MHz | 868.0 – 868.6MHz   | EU ISM band        |
| 915MHz | 902 – 928MHz       | US ISM band        |
| 1.2GHz | 1200 – 1300MHz     | Video downlink     |
| 2.4GHz | 2400 – 2483.5MHz   | Standard RC/WiFi   |
| 5.8GHz | 5725 – 5850MHz     | HD video / FPV     |

## Quick Start

### 1. Install dependencies
```bash
pip install -r requirements.txt
```

### 2. Start the aggregator server
```bash
python server.py
```

### 3. Connect simulated drones (in another terminal)
```bash
# Simulate 10 drones with 3 channels each (30 total RF channels)
python drone_client.py --drones 10 --channels 3

# Simulate maximum 100 drones with 1 channel each
python drone_client.py --drones 100 --channels 1

# Single real drone mode
python drone_client.py --drones 1 --name "MyDrone-Alpha" --channels 4
```

### 4. Open the dashboard
Open `dashboard.html` in your browser (or serve it via any HTTP server).

```bash
# Quick serve with Python
python -m http.server 8080
# Then open http://localhost:8080/dashboard.html
```

## REST API

| Method | Endpoint         | Description                          |
|--------|------------------|--------------------------------------|
| GET    | /api/status      | Full system state snapshot           |
| GET    | /api/drones      | All connected drones + channels      |
| POST   | /api/command     | Send command to one or all drones    |
| POST   | /api/freq_hop    | Trigger frequency hop                |
| GET    | /api/rf_bands    | Supported RF band definitions        |

### Command payload example
```json
POST /api/command
{
  "command_type": "THROTTLE",
  "payload": {"delta_m": 2.5},
  "target_drones": ["abc123", "def456"],
  "priority": 1
}
```

### Command types
- `TAKEOFF` — arm and take off
- `LAND` — controlled landing
- `RTH` — return to home
- `HOVER` — hold position
- `THROTTLE` — altitude change `{delta_m: float}`
- `PITCH` — pitch angle `{delta: float}`
- `ROLL` — roll angle `{delta: float}`
- `YAW` — yaw rotation `{degrees: float}`
- `FREQ_HOP` — switch RF frequency `{target_frequency_mhz: float}`
- `PING` — connectivity check

## Drone WebSocket Protocol

Drones connect to `ws://SERVER:8765/drone`

### Registration (first message)
```json
{
  "type": "register",
  "drone_id": "abc123",
  "name": "Drone-Alpha",
  "firmware_version": "2.1.4",
  "rf_channels": [
    {
      "channel_id": "ch_abc123_0",
      "frequency_mhz": 2437.0,
      "band": "2.4GHz",
      "bandwidth_hz": 2000000,
      "power_dbm": 20.0,
      "snr_db": 28.5,
      "rssi_dbm": -62.0,
      "modulation": "FHSS"
    }
  ]
}
```

### Heartbeat (every 2 seconds)
```json
{
  "type": "heartbeat",
  "drone_id": "abc123",
  "timestamp": 1700000000.0,
  "channels": [
    {"channel_id": "ch_abc123_0", "rssi_dbm": -63.2, "snr_db": 27.1, "active": true}
  ]
}
```

### Telemetry (every 1 second)
```json
{
  "type": "telemetry",
  "drone_id": "abc123",
  "data": {
    "altitude_m": 42.3,
    "speed_ms": 5.2,
    "battery_pct": 87.4,
    "heading_deg": 135.0,
    "latitude": 37.7749,
    "longitude": -122.4194
  }
}
```

## Security Notes

- In production, add TLS (`wss://` / `https://`) via nginx/Caddy reverse proxy
- Implement authentication tokens in the registration handshake
- Use VPN or private WiFi network for drone control traffic
- Rate-limit commands to prevent frequency jamming

## Frequency Hopping

The system implements **Frequency Hopping Spread Spectrum (FHSS)**:
- Each drone gets a pseudo-random hop sequence generated at registration
- Hop can be triggered manually (dashboard button) or automatically on poor SNR
- All channels hop simultaneously on `FREQ_HOP` command for interference avoidance
