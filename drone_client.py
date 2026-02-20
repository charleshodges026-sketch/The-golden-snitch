#!/usr/bin/env python3
"""
DroneRF Node Client
Runs on each physical drone. Manages real RF hardware and connects to aggregator server via WiFi.
Simulates realistic RF channel behavior for testing without physical hardware.
"""

import asyncio
import json
import logging
import math
import random
import time
import uuid
import argparse
from dataclasses import dataclass, asdict
from typing import List, Dict, Optional

import websockets

log = logging.getLogger("DroneClient")

# ─── RF Channel Simulator ─────────────────────────────────────────────────────
@dataclass
class RFChannelSim:
    channel_id: str
    frequency_mhz: float
    band: str
    bandwidth_hz: int
    power_dbm: float
    modulation: str
    # Dynamic values
    rssi_dbm: float = -65.0
    snr_db: float = 25.0
    active: bool = True
    tx_packets: int = 0
    rx_packets: int = 0
    error_rate: float = 0.01

    def simulate_tick(self):
        """Simulate realistic RF fluctuations each tick."""
        # RSSI random walk with bounds
        self.rssi_dbm += random.gauss(0, 0.8)
        self.rssi_dbm = max(-95.0, min(-40.0, self.rssi_dbm))

        # SNR inversely correlated to RSSI noise
        noise_floor = -100
        signal_power = self.rssi_dbm
        self.snr_db = signal_power - noise_floor + random.gauss(0, 0.5)
        self.snr_db = max(3.0, min(40.0, self.snr_db))

        # Error rate increases with poor SNR
        self.error_rate = max(0.0, 0.01 + (15 - self.snr_db) * 0.002)

        return {
            "channel_id": self.channel_id,
            "frequency_mhz": self.frequency_mhz,
            "rssi_dbm": round(self.rssi_dbm, 2),
            "snr_db": round(self.snr_db, 2),
            "active": self.active,
            "error_rate": round(self.error_rate, 4),
        }

    def hop_to(self, new_freq_mhz: float):
        """Perform frequency hop."""
        old = self.frequency_mhz
        self.frequency_mhz = new_freq_mhz
        log.info(f"  ↪ Channel {self.channel_id}: {old:.1f}→{new_freq_mhz:.1f} MHz")


# ─── Drone Node ───────────────────────────────────────────────────────────────
class DroneNode:
    def __init__(self,
                 server_url: str,
                 drone_id: Optional[str] = None,
                 name: Optional[str] = None,
                 num_channels: int = 3,
                 bands: Optional[List[str]] = None):
        self.server_url = server_url
        self.drone_id = drone_id or str(uuid.uuid4())[:8]
        self.name = name or f"Drone-{self.drone_id[:4]}"
        self.channels = self._init_channels(num_channels, bands or ["2.4GHz", "5.8GHz"])
        self.ws: Optional[websockets.WebSocketClientProtocol] = None
        self.running = False
        self.telemetry = {
            "altitude_m": 0.0,
            "speed_ms": 0.0,
            "battery_pct": 100.0,
            "heading_deg": 0.0,
            "latitude": 37.7749 + random.uniform(-0.01, 0.01),
            "longitude": -122.4194 + random.uniform(-0.01, 0.01),
        }

    def _init_channels(self, count: int, bands: List[str]) -> List[RFChannelSim]:
        BAND_FREQS = {
            "433MHz":  [433.1, 433.5, 433.9, 434.3],
            "868MHz":  [868.1, 868.3, 868.5],
            "915MHz":  [915.0, 920.0, 925.0],
            "1.2GHz":  [1220.0, 1240.0, 1260.0],
            "2.4GHz":  [2412.0, 2437.0, 2462.0, 2422.0, 2447.0],
            "5.8GHz":  [5745.0, 5765.0, 5785.0, 5805.0, 5825.0],
        }
        channels = []
        for i in range(count):
            band = bands[i % len(bands)]
            freq_list = BAND_FREQS.get(band, [2437.0])
            freq = random.choice(freq_list)
            channels.append(RFChannelSim(
                channel_id=f"ch_{self.drone_id}_{i}",
                frequency_mhz=freq + random.uniform(-0.1, 0.1),
                band=band,
                bandwidth_hz={"2.4GHz": 2_000_000, "5.8GHz": 4_000_000}.get(band, 250_000),
                power_dbm=20.0 + random.uniform(-3, 3),
                modulation=random.choice(["FHSS", "DSSS", "LoRa"]),
                rssi_dbm=-60.0 + random.uniform(-15, 10),
                snr_db=25.0 + random.uniform(-5, 10),
            ))
        return channels

    # ── Connection ─────────────────────────────────────────────────────────────
    async def connect_and_run(self):
        self.running = True
        url = f"{self.server_url}/drone"
        while self.running:
            try:
                log.info(f"[{self.name}] Connecting to {url}…")
                async with websockets.connect(url, ping_interval=5, ping_timeout=10) as ws:
                    self.ws = ws
                    await self._register()
                    await asyncio.gather(
                        self._recv_loop(),
                        self._heartbeat_loop(),
                        self._telemetry_loop(),
                    )
            except (websockets.exceptions.ConnectionClosed,
                    OSError, asyncio.TimeoutError) as e:
                log.warning(f"[{self.name}] Connection lost: {e} — retrying in 3s")
                await asyncio.sleep(3)
            except Exception as e:
                log.error(f"[{self.name}] Fatal: {e}")
                await asyncio.sleep(5)

    async def _register(self):
        await self.ws.send(json.dumps({
            "type": "register",
            "drone_id": self.drone_id,
            "name": self.name,
            "firmware_version": "2.1.4",
            "rf_channels": [
                {
                    "channel_id": ch.channel_id,
                    "frequency_mhz": ch.frequency_mhz,
                    "band": ch.band,
                    "bandwidth_hz": ch.bandwidth_hz,
                    "power_dbm": ch.power_dbm,
                    "snr_db": ch.snr_db,
                    "rssi_dbm": ch.rssi_dbm,
                    "modulation": ch.modulation,
                }
                for ch in self.channels
            ]
        }))
        resp = json.loads(await asyncio.wait_for(self.ws.recv(), timeout=5.0))
        log.info(f"[{self.name}] Registered ✅  server_id={resp.get('drone_id')}")

    # ── Loops ──────────────────────────────────────────────────────────────────
    async def _recv_loop(self):
        async for raw in self.ws:
            await self._handle_message(json.loads(raw))

    async def _heartbeat_loop(self):
        while True:
            await asyncio.sleep(2.0)
            channel_states = [ch.simulate_tick() for ch in self.channels]
            await self._send({
                "type": "heartbeat",
                "drone_id": self.drone_id,
                "timestamp": time.time(),
                "channels": channel_states,
            })

    async def _telemetry_loop(self):
        while True:
            await asyncio.sleep(1.0)
            self._simulate_flight()
            await self._send({
                "type": "telemetry",
                "drone_id": self.drone_id,
                "data": {k: round(v, 4) for k, v in self.telemetry.items()},
            })

    def _simulate_flight(self):
        t = self.telemetry
        t["altitude_m"] = max(0, t["altitude_m"] + random.gauss(0, 0.5))
        t["speed_ms"] = max(0, t["speed_ms"] + random.gauss(0, 0.3))
        t["battery_pct"] = max(0, t["battery_pct"] - 0.01)
        t["heading_deg"] = (t["heading_deg"] + random.gauss(0, 1)) % 360
        t["latitude"] += random.gauss(0, 0.00001)
        t["longitude"] += random.gauss(0, 0.00001)

    # ── Command Handling ───────────────────────────────────────────────────────
    async def _handle_message(self, msg: dict):
        msg_type = msg.get("type")

        if msg_type == "command":
            await self._execute_command(msg)
        elif msg_type == "registered":
            pass   # already handled

    async def _execute_command(self, cmd: dict):
        cmd_type = cmd.get("command_type")
        payload = cmd.get("payload", {})
        cmd_id = cmd.get("cmd_id")

        log.info(f"[{self.name}] ▶ CMD {cmd_type}  payload={payload}")

        if cmd_type == "THROTTLE":
            self.telemetry["altitude_m"] += payload.get("delta_m", 0)
        elif cmd_type == "PITCH":
            self.telemetry["latitude"] += payload.get("delta", 0) * 0.0001
        elif cmd_type == "ROLL":
            self.telemetry["longitude"] += payload.get("delta", 0) * 0.0001
        elif cmd_type == "YAW":
            self.telemetry["heading_deg"] = (
                self.telemetry["heading_deg"] + payload.get("degrees", 0)) % 360
        elif cmd_type == "FREQ_HOP":
            new_freq = payload.get("target_frequency_mhz")
            if new_freq:
                for ch in self.channels:
                    ch.hop_to(new_freq + random.uniform(-0.5, 0.5))
                await self._send({
                    "type": "rf_update",
                    "drone_id": self.drone_id,
                    "channels": [
                        {"channel_id": ch.channel_id,
                         "frequency_mhz": ch.frequency_mhz,
                         "active": ch.active}
                        for ch in self.channels
                    ]
                })
        elif cmd_type == "LAND":
            self.telemetry["altitude_m"] = 0.0
            self.telemetry["speed_ms"] = 0.0

        # Send acknowledgment
        await self._send({"type": "ack", "cmd_id": cmd_id, "drone_id": self.drone_id})

    async def _send(self, data: dict):
        if self.ws and not self.ws.closed:
            try:
                await self.ws.send(json.dumps(data))
            except Exception:
                pass


# ─── Multi-Drone Simulator ────────────────────────────────────────────────────
async def run_simulation(server_url: str, num_drones: int, channels_per_drone: int):
    log.info(f"🛸 Launching {num_drones} simulated drones ({channels_per_drone} channels each)")
    log.info(f"   Total RF channels: {num_drones * channels_per_drone}")

    drones = []
    bands_rotation = [
        ["2.4GHz", "5.8GHz"],
        ["433MHz", "915MHz"],
        ["868MHz", "2.4GHz"],
        ["1.2GHz", "5.8GHz"],
        ["2.4GHz", "433MHz", "5.8GHz"],
    ]

    for i in range(num_drones):
        d = DroneNode(
            server_url=server_url,
            name=f"Drone-{i+1:03d}",
            num_channels=channels_per_drone,
            bands=bands_rotation[i % len(bands_rotation)],
        )
        drones.append(d)

    tasks = [asyncio.create_task(d.connect_and_run()) for d in drones]
    await asyncio.gather(*tasks)


# ─── CLI ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    parser = argparse.ArgumentParser(description="DroneRF Node Client / Simulator")
    parser.add_argument("--server", default="ws://localhost:8765",
                        help="WebSocket server URL")
    parser.add_argument("--drones", type=int, default=5,
                        help="Number of simulated drones (1–100)")
    parser.add_argument("--channels", type=int, default=3,
                        help="RF channels per drone")
    parser.add_argument("--name", default=None,
                        help="Single drone name (if running 1 real drone)")
    args = parser.parse_args()

    num = min(MAX_DRONES if (MAX_DRONES := 100) else 100, max(1, args.drones))

    asyncio.run(run_simulation(args.server, num, args.channels))
