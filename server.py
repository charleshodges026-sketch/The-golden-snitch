#!/usr/bin/env python3
"""
DroneRF Aggregator Server
Connects up to 100 drone RF frequencies into a single unified WiFi remote control.
"""

import asyncio
import json
import logging
import time
import uuid
import math
import random
from dataclasses import dataclass, field, asdict
from typing import Dict, List, Optional, Set
from datetime import datetime

import websockets
from websockets.server import WebSocketServerProtocol
from flask import Flask, jsonify, request
from flask_cors import CORS
import threading

# ─── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("DroneRF")

# ─── Constants ───────────────────────────────────────────────────────────────
MAX_DRONES = 100
WS_HOST = "0.0.0.0"
WS_PORT = 8765
HTTP_PORT = 5000
HEARTBEAT_INTERVAL = 2.0      # seconds
DRONE_TIMEOUT = 8.0           # seconds before drone marked offline

# RF Band definitions
RF_BANDS = {
    "433MHz":   {"freq_range": (433.05, 434.79), "bandwidth": 250_000},
    "868MHz":   {"freq_range": (868.0,  868.6),  "bandwidth": 250_000},
    "915MHz":   {"freq_range": (902.0,  928.0),  "bandwidth": 500_000},
    "1.2GHz":   {"freq_range": (1200.0, 1300.0), "bandwidth": 1_000_000},
    "2.4GHz":   {"freq_range": (2400.0, 2483.5), "bandwidth": 2_000_000},
    "5.8GHz":   {"freq_range": (5725.0, 5850.0), "bandwidth": 4_000_000},
}

# ─── Data Models ─────────────────────────────────────────────────────────────
@dataclass
class RFChannel:
    channel_id: str
    frequency_mhz: float
    band: str
    bandwidth_hz: int
    power_dbm: float
    snr_db: float
    rssi_dbm: float
    active: bool = True
    modulation: str = "FHSS"      # FHSS / DSSS / LoRa / FSK

    def to_dict(self):
        return asdict(self)


@dataclass
class DroneNode:
    drone_id: str
    name: str
    ip_address: str
    connected_at: float
    last_heartbeat: float
    rf_channels: List[RFChannel] = field(default_factory=list)
    telemetry: Dict = field(default_factory=dict)
    status: str = "online"           # online / degraded / offline
    firmware_version: str = "1.0.0"
    ws: Optional[object] = None      # WebSocket handle

    @property
    def channel_count(self):
        return len(self.rf_channels)

    def is_alive(self):
        return (time.time() - self.last_heartbeat) < DRONE_TIMEOUT

    def to_dict(self):
        return {
            "drone_id": self.drone_id,
            "name": self.name,
            "ip_address": self.ip_address,
            "connected_at": self.connected_at,
            "last_heartbeat": self.last_heartbeat,
            "status": self.status,
            "firmware_version": self.firmware_version,
            "channel_count": self.channel_count,
            "rf_channels": [c.to_dict() for c in self.rf_channels],
            "telemetry": self.telemetry,
        }


@dataclass
class AggregatedCommand:
    """A single logical command broadcast across all managed RF channels."""
    cmd_id: str
    timestamp: float
    command_type: str          # THROTTLE / PITCH / ROLL / YAW / AUX / FREQ_HOP
    payload: Dict
    target_drones: List[str]   # drone IDs; empty = broadcast all
    delivered: Dict[str, bool] = field(default_factory=dict)
    priority: int = 5          # 1 (highest) – 10 (lowest)


# ─── Core Aggregator ─────────────────────────────────────────────────────────
class DroneRFAggregator:
    """
    Central hub that:
      • Maintains WebSocket connections from up to 100 drones
      • Aggregates their RF channels into one unified control plane
      • Translates high-level commands → per-drone RF packets
      • Monitors signal quality and triggers automatic frequency hopping
    """

    def __init__(self):
        self.drones: Dict[str, DroneNode] = {}
        self.ws_clients: Dict[WebSocketServerProtocol, str] = {}   # ws → drone_id
        self.dashboard_clients: Set[WebSocketServerProtocol] = set()
        self.command_log: List[AggregatedCommand] = []
        self.freq_hop_table: Dict[str, List[float]] = {}  # drone_id → hop sequence
        self._lock = asyncio.Lock()
        self.total_commands_sent = 0
        self.server_start_time = time.time()

    # ── Registration ──────────────────────────────────────────────────────────
    async def register_drone(self, ws: WebSocketServerProtocol, reg_msg: dict) -> DroneNode:
        drone_id = reg_msg.get("drone_id") or str(uuid.uuid4())[:8]
        name = reg_msg.get("name", f"Drone-{drone_id[:4]}")
        ip = ws.remote_address[0]

        channels = []
        for ch_data in reg_msg.get("rf_channels", []):
            channels.append(RFChannel(
                channel_id=ch_data.get("channel_id", str(uuid.uuid4())[:6]),
                frequency_mhz=float(ch_data["frequency_mhz"]),
                band=ch_data.get("band", "2.4GHz"),
                bandwidth_hz=int(ch_data.get("bandwidth_hz", 2_000_000)),
                power_dbm=float(ch_data.get("power_dbm", 20.0)),
                snr_db=float(ch_data.get("snr_db", 25.0)),
                rssi_dbm=float(ch_data.get("rssi_dbm", -65.0)),
                modulation=ch_data.get("modulation", "FHSS"),
            ))

        # Build default hop sequence for this drone
        self.freq_hop_table[drone_id] = self._generate_hop_sequence(channels)

        drone = DroneNode(
            drone_id=drone_id,
            name=name,
            ip_address=ip,
            connected_at=time.time(),
            last_heartbeat=time.time(),
            rf_channels=channels,
            firmware_version=reg_msg.get("firmware_version", "1.0.0"),
            ws=ws,
        )

        async with self._lock:
            if len(self.drones) >= MAX_DRONES:
                raise ValueError("Maximum drone capacity (100) reached")
            self.drones[drone_id] = drone
            self.ws_clients[ws] = drone_id

        log.info(f"✅ Registered {name} ({drone_id}) @ {ip} — {len(channels)} RF channels")
        await self._broadcast_dashboard({"type": "drone_registered", "drone": drone.to_dict()})
        return drone

    async def unregister_drone(self, ws: WebSocketServerProtocol):
        async with self._lock:
            drone_id = self.ws_clients.pop(ws, None)
            if drone_id and drone_id in self.drones:
                self.drones[drone_id].status = "offline"
                drone_dict = self.drones[drone_id].to_dict()
                del self.drones[drone_id]
                log.info(f"❌ Drone {drone_id} disconnected")
                await self._broadcast_dashboard({"type": "drone_disconnected", "drone_id": drone_id, "drone": drone_dict})

    # ── Message Routing ───────────────────────────────────────────────────────
    async def handle_drone_message(self, ws: WebSocketServerProtocol, raw: str):
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        drone_id = self.ws_clients.get(ws)
        if not drone_id:
            return

        msg_type = msg.get("type")

        if msg_type == "heartbeat":
            await self._handle_heartbeat(drone_id, msg)
        elif msg_type == "telemetry":
            await self._handle_telemetry(drone_id, msg)
        elif msg_type == "rf_update":
            await self._handle_rf_update(drone_id, msg)
        elif msg_type == "ack":
            await self._handle_ack(drone_id, msg)

    async def _handle_heartbeat(self, drone_id: str, msg: dict):
        async with self._lock:
            if drone_id in self.drones:
                drone = self.drones[drone_id]
                drone.last_heartbeat = time.time()
                drone.status = "online"
                # Update channel signal metrics from heartbeat
                for ch_update in msg.get("channels", []):
                    for ch in drone.rf_channels:
                        if ch.channel_id == ch_update.get("channel_id"):
                            ch.rssi_dbm = ch_update.get("rssi_dbm", ch.rssi_dbm)
                            ch.snr_db = ch_update.get("snr_db", ch.snr_db)

        await self._broadcast_dashboard({
            "type": "heartbeat",
            "drone_id": drone_id,
            "timestamp": time.time(),
        })

    async def _handle_telemetry(self, drone_id: str, msg: dict):
        async with self._lock:
            if drone_id in self.drones:
                self.drones[drone_id].telemetry = msg.get("data", {})

        await self._broadcast_dashboard({
            "type": "telemetry",
            "drone_id": drone_id,
            "data": msg.get("data", {}),
        })

    async def _handle_rf_update(self, drone_id: str, msg: dict):
        async with self._lock:
            if drone_id in self.drones:
                drone = self.drones[drone_id]
                for ch_data in msg.get("channels", []):
                    for ch in drone.rf_channels:
                        if ch.channel_id == ch_data.get("channel_id"):
                            ch.frequency_mhz = ch_data.get("frequency_mhz", ch.frequency_mhz)
                            ch.rssi_dbm = ch_data.get("rssi_dbm", ch.rssi_dbm)
                            ch.snr_db = ch_data.get("snr_db", ch.snr_db)
                            ch.active = ch_data.get("active", ch.active)

    async def _handle_ack(self, drone_id: str, msg: dict):
        cmd_id = msg.get("cmd_id")
        for cmd in reversed(self.command_log[-200:]):
            if cmd.cmd_id == cmd_id:
                cmd.delivered[drone_id] = True
                break

    # ── Command Dispatch ──────────────────────────────────────────────────────
    async def send_command(self, command_type: str, payload: dict,
                           target_drone_ids: Optional[List[str]] = None,
                           priority: int = 5) -> AggregatedCommand:
        """
        Send a unified command across RF-aggregated drone network.
        If target_drone_ids is None or empty, broadcasts to ALL connected drones.
        """
        cmd = AggregatedCommand(
            cmd_id=str(uuid.uuid4())[:8],
            timestamp=time.time(),
            command_type=command_type,
            payload=payload,
            target_drones=target_drone_ids or list(self.drones.keys()),
            priority=priority,
        )

        packet = {
            "type": "command",
            "cmd_id": cmd.cmd_id,
            "command_type": command_type,
            "payload": payload,
            "timestamp": cmd.timestamp,
            "priority": priority,
        }

        async with self._lock:
            targets = {
                did: d for did, d in self.drones.items()
                if did in cmd.target_drones and d.ws and d.status == "online"
            }

        send_tasks = []
        for drone_id, drone in targets.items():
            cmd.delivered[drone_id] = False
            send_tasks.append(self._safe_send(drone.ws, packet))

        await asyncio.gather(*send_tasks)
        self.total_commands_sent += 1

        async with self._lock:
            self.command_log.append(cmd)
            if len(self.command_log) > 1000:
                self.command_log = self.command_log[-500:]

        await self._broadcast_dashboard({
            "type": "command_dispatched",
            "cmd": {
                "cmd_id": cmd.cmd_id,
                "command_type": cmd.command_type,
                "target_count": len(targets),
                "timestamp": cmd.timestamp,
                "payload": payload,
            }
        })

        log.info(f"📡 CMD [{command_type}] → {len(targets)} drones  (id={cmd.cmd_id})")
        return cmd

    async def trigger_freq_hop(self, drone_id: Optional[str] = None):
        """Trigger frequency hopping on one or all drones to avoid interference."""
        if drone_id:
            targets = [drone_id]
        else:
            targets = list(self.drones.keys())

        for did in targets:
            hop_seq = self.freq_hop_table.get(did, [])
            if hop_seq:
                next_freq = hop_seq.pop(0)
                hop_seq.append(next_freq)      # rotate
                await self.send_command(
                    "FREQ_HOP",
                    {"target_frequency_mhz": next_freq},
                    target_drone_ids=[did],
                    priority=1,               # highest priority
                )

    # ── Dashboard WebSocket ───────────────────────────────────────────────────
    async def register_dashboard(self, ws: WebSocketServerProtocol):
        self.dashboard_clients.add(ws)
        # Send full state snapshot
        state = await self.get_full_state()
        await self._safe_send(ws, {"type": "state_snapshot", "state": state})

    async def unregister_dashboard(self, ws: WebSocketServerProtocol):
        self.dashboard_clients.discard(ws)

    async def _broadcast_dashboard(self, msg: dict):
        if not self.dashboard_clients:
            return
        dead = set()
        raw = json.dumps(msg)
        for ws in list(self.dashboard_clients):
            try:
                await ws.send(raw)
            except Exception:
                dead.add(ws)
        self.dashboard_clients -= dead

    async def get_full_state(self) -> dict:
        async with self._lock:
            total_channels = sum(d.channel_count for d in self.drones.values())
            online = sum(1 for d in self.drones.values() if d.status == "online")
            return {
                "drones": [d.to_dict() for d in self.drones.values()],
                "total_drones": len(self.drones),
                "online_drones": online,
                "total_rf_channels": total_channels,
                "total_commands_sent": self.total_commands_sent,
                "server_uptime": time.time() - self.server_start_time,
                "rf_bands": RF_BANDS,
                "max_capacity": MAX_DRONES,
            }

    # ── Background Tasks ──────────────────────────────────────────────────────
    async def run_health_monitor(self):
        """Periodically check drone health and mark timed-out nodes offline."""
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            now = time.time()
            changed = []
            async with self._lock:
                for did, drone in self.drones.items():
                    was = drone.status
                    if (now - drone.last_heartbeat) > DRONE_TIMEOUT:
                        drone.status = "offline"
                    elif (now - drone.last_heartbeat) > DRONE_TIMEOUT / 2:
                        drone.status = "degraded"
                    else:
                        drone.status = "online"
                    if drone.status != was:
                        changed.append((did, drone.status))

            for did, new_status in changed:
                log.warning(f"⚠️  Drone {did} status → {new_status}")
                await self._broadcast_dashboard({
                    "type": "status_change",
                    "drone_id": did,
                    "status": new_status,
                })

    async def run_telemetry_push(self):
        """Push periodic aggregated stats to dashboard."""
        while True:
            await asyncio.sleep(1.0)
            state = await self.get_full_state()
            await self._broadcast_dashboard({"type": "stats_update", "state": state})

    # ── Helpers ───────────────────────────────────────────────────────────────
    @staticmethod
    def _generate_hop_sequence(channels: List[RFChannel]) -> List[float]:
        """Generate a pseudo-random frequency hop sequence from available channels."""
        freqs = [ch.frequency_mhz for ch in channels if ch.active]
        if not freqs:
            freqs = [2412.0, 2437.0, 2462.0]  # fallback 2.4GHz channels
        hops = freqs * 10
        random.shuffle(hops)
        return hops

    @staticmethod
    async def _safe_send(ws, data: dict):
        try:
            await ws.send(json.dumps(data))
        except Exception as e:
            log.debug(f"Send failed: {e}")


# ─── Global Aggregator Instance ───────────────────────────────────────────────
aggregator = DroneRFAggregator()


# ─── WebSocket Server ─────────────────────────────────────────────────────────
async def ws_handler(ws: WebSocketServerProtocol, path: str):
    client_type = path.strip("/")

    if client_type == "dashboard":
        await aggregator.register_dashboard(ws)
        try:
            async for _ in ws:
                pass   # dashboard is receive-only via WS (commands via REST)
        finally:
            await aggregator.unregister_dashboard(ws)
        return

    # Drone connection path: /drone
    try:
        # First message must be registration
        raw_reg = await asyncio.wait_for(ws.recv(), timeout=10.0)
        reg_msg = json.loads(raw_reg)
        if reg_msg.get("type") != "register":
            await ws.close(1008, "First message must be register")
            return

        drone = await aggregator.register_drone(ws, reg_msg)
        await aggregator._safe_send(ws, {
            "type": "registered",
            "drone_id": drone.drone_id,
            "name": drone.name,
            "server_time": time.time(),
        })

        async for raw in ws:
            await aggregator.handle_drone_message(ws, raw)

    except asyncio.TimeoutError:
        log.warning("Drone registration timed out")
    except ValueError as e:
        log.error(str(e))
        await ws.close(1013, str(e))
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        await aggregator.unregister_drone(ws)


# ─── REST API (Flask) ─────────────────────────────────────────────────────────
flask_app = Flask(__name__)
CORS(flask_app)

def run_flask():
    flask_app.run(host="0.0.0.0", port=HTTP_PORT, debug=False, use_reloader=False)


@flask_app.route("/api/status")
def api_status():
    loop = asyncio.new_event_loop()
    state = loop.run_until_complete(aggregator.get_full_state())
    loop.close()
    return jsonify(state)


@flask_app.route("/api/drones")
def api_drones():
    return jsonify({did: d.to_dict() for did, d in aggregator.drones.items()})


@flask_app.route("/api/command", methods=["POST"])
def api_command():
    data = request.json or {}
    cmd_type = data.get("command_type", "PING")
    payload = data.get("payload", {})
    targets = data.get("target_drones", None)
    priority = data.get("priority", 5)

    async def _send():
        return await aggregator.send_command(cmd_type, payload, targets, priority)

    loop = asyncio.new_event_loop()
    cmd = loop.run_until_complete(_send())
    loop.close()
    return jsonify({"cmd_id": cmd.cmd_id, "dispatched_to": len(cmd.target_drones)})


@flask_app.route("/api/freq_hop", methods=["POST"])
def api_freq_hop():
    data = request.json or {}
    drone_id = data.get("drone_id", None)

    async def _hop():
        await aggregator.trigger_freq_hop(drone_id)

    loop = asyncio.new_event_loop()
    loop.run_until_complete(_hop())
    loop.close()
    return jsonify({"status": "ok", "hopped": drone_id or "all"})


@flask_app.route("/api/rf_bands")
def api_rf_bands():
    return jsonify(RF_BANDS)


# ─── Main Entrypoint ──────────────────────────────────────────────────────────
async def main():
    # Start background tasks
    asyncio.create_task(aggregator.run_health_monitor())
    asyncio.create_task(aggregator.run_telemetry_push())

    # Start Flask in a thread
    flask_thread = threading.Thread(target=run_flask, daemon=True)
    flask_thread.start()

    log.info(f"🚀 DroneRF Aggregator Server")
    log.info(f"   WebSocket : ws://0.0.0.0:{WS_PORT}/drone      (drones)")
    log.info(f"   WebSocket : ws://0.0.0.0:{WS_PORT}/dashboard  (UI)")
    log.info(f"   REST API  : http://0.0.0.0:{HTTP_PORT}/api")
    log.info(f"   Capacity  : {MAX_DRONES} drones / unlimited RF channels")

    async with websockets.serve(ws_handler, WS_HOST, WS_PORT):
        await asyncio.Future()   # run forever


if __name__ == "__main__":
    asyncio.run(main())
