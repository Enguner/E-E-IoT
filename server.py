"""CECS 327 Assignment 8: same server.py runs in House A and House B.

Each database owns its house's history and has forward-only DataNiz replicas
of the other house. The peer TCP endpoint returns *aggregates*, never raw
historical rows. Only the owning database is authoritative for its house.

Protocol: one JSON object per line on TCP port 50000.
"""
from __future__ import annotations

import calendar
import getpass
import hashlib
import hmac
import json
import os
import secrets
import socket
import socketserver
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import psycopg
from dotenv import load_dotenv

load_dotenv()
SERVER_IP = "0.0.0.0"
PORT = 50000
TIMEOUT = 12
MAX_LINE = 65536
PACIFIC = ZoneInfo("America/Los_Angeles")

MOISTURE_QUERY = (
    "What is the average moisture inside our kitchen fridges "
    "in the past hours, week and month?"
)
WATER_QUERY = (
    "What is the average water consumption per cycle across our smart "
    "dishwashers in the past hour, week and month?"
)
ELECTRICITY_QUERY = (
    "Which house consumed more electricity in the past 24 hours, and by how much?"
)
UNSUPPORTED_RESPONSE = (
    "Sorry, this query cannot be processed. "
    "Please try one of the supported queries."
)

HOUSE_ID = os.getenv("HOUSE_ID", "").strip().upper()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
PEER_HOST: str | None = None
PEER_PORT = PORT
PEER_SECRET = ""
SEEN_NONCES: dict[str, int] = {}
NONCE_LOCK = threading.Lock()

# The topic identifies the data's ORIGINAL house and device. The sensor
# metadata in each payload supplies parent_asset_uid and board_name.
# A refrigerator2's room is not recorded in its topic, so the kitchen-only
# moisture question excludes it unless its location is confirmed and updated.
@dataclass(frozen=True)
class Device:
    topic: str
    name: str
    location: str
    sensors: dict[str, tuple[str, tuple[str, ...], tuple[str, ...]]]
    # metric -> (preferred exact key, other exact keys, LIKE patterns)


DEVICES: dict[str, tuple[Device, ...]] = {
    "A": (
        Device(
            "josedanielvillamil21@gmail.com/home/refrigerator1",
            "Refrigerator 1", "kitchen",
            {
                "moisture": ("FridgeMoisture", (), ("FridgeMoisture 1 %",)),
                "electricity": ("FridgeCurrent", (), ("FridgeCurrent 3 %",)),
            },
        ),
        Device(
            "josedanielvillamil21@gmail.com/home/refrigerator2",
            "Refrigerator 2", "unconfirmed",
            {
                "moisture": ("FridgeMoisture 1 fa9011aa-9071-45eb-a23a-13d8025a1682", (), ("FridgeMoisture 1 %",)),
                "electricity": ("FridgeCurrent 3 fa9011aa-9071-45eb-a23a-13d8025a1682", (), ("FridgeCurrent 3 %",)),
            },
        ),
        Device(
            "josedanielvillamil21@gmail.com/home/dishwasher1",
            "Dishwasher 1", "kitchen",
            {
                "water": ("DishwasherWaterUsage", (), ()),
                "electricity": ("DishwasherCurrent", (), ()),
            },
        ),
    ),
    "B": (
        Device(
            "edibabun@gmail.com/home/kitchen/refrigerator1",
            "Kitchen Refrigerator 1", "kitchen",
            {
                "moisture": ("Moisture Meter - fridge1_moisture", (), ()),
                "electricity": ("fridge1_current", (), ()),
            },
        ),
        Device(
            "edibabun@gmail.com/home/garage/refrigerator2",
            "Garage Refrigerator 2", "garage",
            {
                "moisture": ("Moisture Meter - fridge1_moisture 3 04dc34cb-9dd2-43c2-af52-46f983800af4", (), ("Moisture Meter - fridge1_moisture 3 %",)),
                "electricity": ("fridge1_current 1 04dc34cb-9dd2-43c2-af52-46f983800af4", (), ("fridge1_current 1 %",)),
            },
        ),
        Device(
            "edibabun@gmail.com/home/kitchen/dishwasher",
            "Kitchen Dishwasher", "kitchen",
            {
                "water": ("YF-S201 - dishwasher_water_flow", (), ()),
                "electricity": ("dishwasher_current", (), ()),
            },
        ),
    ),
}


# Query one canonical sensor value per device/timestamp. In some payloads
# duplicate/copied sensor keys appear together. DISTINCT ON prevents one
# sensor event being counted twice when duplicate rows or keys are present.
DEVICE_SUMMARY_SQL = """
WITH candidates AS (
    SELECT v.time,
           NULLIF(v.payload::jsonb ->> 'parent_asset_uid', '') AS device_uid,
           NULLIF(v.payload::jsonb ->> 'board_name', '') AS board_name,
           e.key AS sensor_key, e.value AS sensor_value,
           CASE WHEN e.key = %s THEN 0 ELSE 1 END AS priority
    FROM sensor_data_virtual v
    CROSS JOIN LATERAL jsonb_each_text(v.payload::jsonb) AS e(key, value)
    WHERE v.topic = %s
      AND v.time >= %s
      AND v.time < %s
      AND (e.key = ANY(%s::text[]) OR e.key LIKE ANY(%s::text[]))
      AND e.value ~ '^[0-9]+(\\.[0-9]+)?$'
), samples AS (
    SELECT DISTINCT ON (time)
           time, sensor_value::numeric AS reading, device_uid, board_name
    FROM candidates
    ORDER BY time, priority, sensor_key
)
SELECT COUNT(*)::bigint,
       COALESCE(SUM(reading), 0)::numeric,
       MIN(time), MAX(time),
       ARRAY_REMOVE(ARRAY_AGG(DISTINCT device_uid), NULL),
       ARRAY_REMOVE(ARRAY_AGG(DISTINCT board_name), NULL)
FROM samples
"""


def normalize_query(message: str) -> str:
    return " ".join(message.strip().casefold().split())


def parsed_utc(text: str) -> datetime:
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Timestamp must contain a timezone offset")
    return dt.astimezone(timezone.utc)


def previous_month(dt: datetime) -> datetime:
    year, month = (dt.year - 1, 12) if dt.month == 1 else (dt.year, dt.month - 1)
    day = min(dt.day, calendar.monthrange(year, month)[1])
    return dt.replace(year=year, month=month, day=day)


def windows_for(metric: str, end: datetime) -> list[tuple[str, datetime, datetime]]:
    if metric == "electricity":
        return [("Past 24 hours", end - timedelta(hours=24), end)]
    return [
        ("Past hour", end - timedelta(hours=1), end),
        ("Past week", end - timedelta(days=7), end),
        ("Past month", previous_month(end), end),
    ]


def selected_devices(house: str, metric: str) -> tuple[Device, ...]:
    return tuple(
        d for d in DEVICES[house]
        if metric in d.sensors and (metric != "moisture" or d.location == "kitchen")
    )


def empty_summary(device: Device) -> dict:
    return {
        "topic": device.topic, "device": device.name, "location": device.location,
        "count": 0, "sum": 0.0, "first": None, "last": None,
        "device_uids": [], "board_names": [],
    }


def device_summary(cursor, device: Device, metric: str,
                   start: datetime, end: datetime) -> dict:
    preferred, extra_exact, patterns = device.sensors[metric]
    exact = [preferred, *extra_exact]
    cursor.execute(
        DEVICE_SUMMARY_SQL,
        (preferred, device.topic, start, end, exact, list(patterns)),
    )
    count, total, first, last, uids, boards = cursor.fetchone()
    result = empty_summary(device)
    result.update({
        "count": int(count), "sum": float(total),
        "first": first.isoformat() if first else None,
        "last": last.isoformat() if last else None,
        "device_uids": uids or [], "board_names": boards or [],
    })
    return result


def house_summary(cursor, house: str, metric: str,
                  start: datetime, end: datetime) -> dict[str, dict]:
    return {
        d.topic: device_summary(cursor, d, metric, start, end)
        for d in selected_devices(house, metric)
    }


def totals(items: dict[str, dict]) -> tuple[int, float]:
    return sum(item["count"] for item in items.values()), sum(item["sum"] for item in items.values())


def sign_packet(packet: dict, secret: str) -> str:
    canonical = json.dumps(
        {k: v for k, v in packet.items() if k != "auth"},
        sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")
    return hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()


def authorize_peer(packet: dict) -> bool:
    if not PEER_SECRET or not isinstance(packet.get("auth"), str):
        return False
    issued = packet.get("issued")
    nonce = packet.get("nonce")
    if not isinstance(issued, int) or not isinstance(nonce, str) or len(nonce) < 16:
        return False
    now = int(time.time())
    if abs(now - issued) > 120:
        return False
    if not hmac.compare_digest(packet["auth"], sign_packet(packet, PEER_SECRET)):
        return False
    with NONCE_LOCK:
        for key, when in list(SEEN_NONCES.items()):
            if now - when > 180:
                del SEEN_NONCES[key]
        if nonce in SEEN_NONCES:
            return False
        SEEN_NONCES[nonce] = now
    return True


def send_json(host: str, port: int, packet: dict) -> dict:
    wire = (json.dumps(packet, separators=(",", ":")) + "\n").encode("utf-8")
    if len(wire) > MAX_LINE:
        raise ValueError("Request too large")
    with socket.create_connection((host, port), timeout=TIMEOUT) as sock:
        sock.settimeout(TIMEOUT)
        sock.sendall(wire)
        with sock.makefile("rb") as stream:
            line = stream.readline(MAX_LINE + 1)
    if not line or len(line) > MAX_LINE:
        raise ConnectionError("No response or oversized response")
    return json.loads(line)


def request_peer_summary(metric: str, start: datetime, end: datetime) -> dict:
    if not PEER_HOST or not PEER_SECRET:
        raise ConnectionError("Peer IP or shared peer password not configured")
    peer_house = "B" if HOUSE_ID == "A" else "A"
    request = {
        "kind": "peer_summary", "target_house": peer_house,
        "metric": metric, "start": start.isoformat(), "end": end.isoformat(),
        "issued": int(time.time()), "nonce": secrets.token_hex(16),
    }
    request["auth"] = sign_packet(request, PEER_SECRET)
    response = send_json(PEER_HOST, PEER_PORT, request)
    if not response.get("ok") or response.get("house") != peer_house:
        raise ConnectionError(response.get("error", "Invalid peer response"))
    local_topics = {d.topic for d in selected_devices(peer_house, metric)}
    if set(response.get("items", {})) != local_topics:
        raise ConnectionError("Peer response has unexpected or missing devices")
    for topic, item in response["items"].items():
        if item.get("topic") != topic or item.get("count", -1) < 0:
            raise ConnectionError("Invalid peer device summary")
    return response["items"]


def reconcile_replica(replica: dict[str, dict], authoritative: dict[str, dict]
                      ) -> tuple[dict[str, dict], str, int]:
    """Prefer source-owner aggregates if replicas differ; never sum two copies.

    A count/sum mismatch includes missing pre-sharing history (or other gaps),
    while an equal count/sum indicates agreement at the aggregated level only.
    """
    missing = 0
    differs = []
    for topic, source in authoritative.items():
        cached = replica[topic]
        count_delta = source["count"] - cached["count"]
        if count_delta > 0:
            missing += count_delta
        source_uids = set(source.get("device_uids", []))
        replica_uids = set(cached.get("device_uids", []))
        uid_conflict = bool(source_uids and replica_uids and source_uids != replica_uids)
        if (source["count"] != cached["count"]
                or abs(source["sum"] - cached["sum"]) > 0.00001
                or uid_conflict):
            differs.append(source["device"])
    if differs:
        return authoritative, "Peer original data used for: " + ", ".join(differs), missing
    return replica, "Shared readings agree with original source (count and sum)", 0


def fmt_avg(count: int, total: float, unit: str = "") -> str:
    return f"{total / count:.2f}{unit}" if count else "No data"


def build_result(metric: str) -> str:
    if HOUSE_ID not in DEVICES or not DATABASE_URL:
        return "ERROR: HOUSE_ID or DATABASE_URL not configured in .env"
    end = datetime.now(timezone.utc)
    headings = {
        "moisture": "Average Kitchen Refrigerator Moisture",
        "water": "Dishwasher Water Sensor Readings",
        "electricity": "Electricity Usage - Past 24 Hours",
    }
    lines = [headings[metric], f"As of: {end.astimezone(PACIFIC):%Y-%m-%d %I:%M:%S %p %Z}"]
    peer_house = "B" if HOUSE_ID == "A" else "A"
    unable_to_verify = False
    historical_updates: list[str] = []

    try:
        with psycopg.connect(DATABASE_URL, connect_timeout=10) as conn:
            with conn.cursor() as cursor:
                for label, start, finish in windows_for(metric, end):
                    own_items = house_summary(cursor, HOUSE_ID, metric, start, finish)
                    shared_items = house_summary(cursor, peer_house, metric, start, finish)
                    try:
                        # Compare the peer's authoritative aggregate to the locally
                        # replicated aggregate for this *same* exact UTC window.
                        # Requesting aggregates, not raw readings, leaves old data
                        # in its original database and prevents double counting.
                        original = request_peer_summary(metric, start, finish)
                        peer_items, explanation, missing = reconcile_replica(shared_items, original)
                        if missing:
                            historical_updates.append(f"{label}: {missing} additional {peer_house} samples in original DB")
                        print(f"[{metric} {label}] {explanation}")
                    except (OSError, ValueError, json.JSONDecodeError) as error:
                        unable_to_verify = True
                        peer_items = shared_items
                        print(f"[{metric} {label}] Peer unavailable: {error}")

                    by_house = {HOUSE_ID: totals(own_items), peer_house: totals(peer_items)}
                    a_count, a_total = by_house["A"]
                    b_count, b_total = by_house["B"]
                    lines.append(f"\n{label}:")
                    if metric == "moisture":
                        lines.append(f"  House A: {fmt_avg(a_count, a_total, '%')} ({a_count} samples)")
                        lines.append(f"  House B: {fmt_avg(b_count, b_total, '%')} ({b_count} samples)")
                        lines.append(f"  Combined: {fmt_avg(a_count+b_count, a_total+b_total, '%')} (sample-weighted)")
                    elif metric == "water":
                        lines.append(f"  House A: {fmt_avg(a_count, a_total)} raw sensor units/sample ({a_count} samples)")
                        lines.append(f"  House B: {fmt_avg(b_count, b_total)} raw sensor units/sample ({b_count} samples)")
                        if a_count:
                            # A configured its value as liters per reading.
                            lines.append(f"  House A: {(a_total / a_count) * 0.2641720524:.2f} US gal/sample (IF A value is liters)")
                    else:
                        # 120 volts, PF=1, one minute represented by each reading.
                        a_kwh = a_total * 120 / 60 / 1000
                        b_kwh = b_total * 120 / 60 / 1000
                        lines.append(f"  House A: {a_kwh:.4f} kWh (estimated, {a_count} samples)")
                        lines.append(f"  House B: {b_kwh:.4f} kWh (estimated, {b_count} samples)")
                        if unable_to_verify or not a_count or not b_count:
                            lines.append("  Winner: Cannot confirm complete comparison; peer history unverified")
                        else:
                            winner = "House A" if a_kwh > b_kwh else "House B" if b_kwh > a_kwh else "Tie"
                            lines.append(f"  Higher consumption: {winner}")
                        lines.append(f"  Difference: {abs(a_kwh - b_kwh):.4f} kWh (estimated)")

    except (psycopg.Error, ValueError) as error:
        return f"Database error: {error}"

    if historical_updates:
        lines.append("\nAdditional original-house data identified through TCP:")
        lines.extend("  " + update for update in historical_updates)
    if unable_to_verify:
        lines.append("\nWARNING: Peer server unavailable; peer values are provisional shared-only data.")
    if metric == "water":
        lines.append("\nWARNING: House B's YF-S201 sensor is labeled water FLOW; its units are unverified.")
        lines.append("A reading is not a verified dishwasher cycle. Gallons per cycle require cycle boundaries and units.")
    elif metric == "moisture":
        lines.append("\nScope: Kitchen refrigerators only; garage and unconfirmed-location fridges excluded.")
    else:
        lines.append("\nAssumptions: 120V, power factor=1, 1 minute represented by each current reading.")
        lines.append("A newer device (House A refrigerator2) does not have a full historical 24h sample window.")
    lines.append("DataNiz parent_asset_uid and board_name are retained as device metadata; MQTT topic maps ownership.")
    return "\n".join(lines)


def average_fridge_moisture() -> str:
    return build_result("moisture")


def average_dishwasher_water() -> str:
    return build_result("water")


def compare_house_electricity() -> str:
    return build_result("electricity")


def handle_query(message: str) -> str:
    query = normalize_query(message)
    if query == normalize_query(MOISTURE_QUERY):
        return average_fridge_moisture()
    if query == normalize_query(WATER_QUERY):
        return average_dishwasher_water()
    if query == normalize_query(ELECTRICITY_QUERY):
        return compare_house_electricity()
    return UNSUPPORTED_RESPONSE


def handle_packet(packet: dict) -> dict:
    if packet.get("kind") == "query":
        message = packet.get("query", "")
        if not isinstance(message, str):
            return {"ok": False, "error": "Query must be text"}
        return {"ok": True, "message": handle_query(message)}
    if packet.get("kind") != "peer_summary":
        return {"ok": False, "error": "Unsupported request type"}
    if not authorize_peer(packet):
        return {"ok": False, "error": "Unauthorized peer request"}
    if packet.get("target_house") != HOUSE_ID:
        return {"ok": False, "error": "Wrong destination house"}
    metric = packet.get("metric")
    if metric not in ("moisture", "water", "electricity"):
        return {"ok": False, "error": "Unsupported metric"}
    try:
        start = parsed_utc(packet["start"])
        end = parsed_utc(packet["end"])
        if start >= end or end > datetime.now(timezone.utc) + timedelta(minutes=2):
            raise ValueError("Invalid requested time range")
        if (end - start) > timedelta(days=45):
            raise ValueError("Peer historical request exceeds 45 days")
        with psycopg.connect(DATABASE_URL, connect_timeout=10) as conn:
            with conn.cursor() as cursor:
                items = house_summary(cursor, HOUSE_ID, metric, start, end)
        return {"ok": True, "house": HOUSE_ID, "items": items}
    except (KeyError, ValueError, psycopg.Error) as error:
        return {"ok": False, "error": f"Peer summary error: {error}"}


class TcpHandler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(300)
        try:
            while True:
                line = self.rfile.readline(MAX_LINE + 1)
                if not line:
                    return
                if len(line) > MAX_LINE:
                    self.wfile.write(b'{"ok":false,"error":"Request too large"}\n')
                    return
                try:
                    packet = json.loads(line)
                    if not isinstance(packet, dict):
                        raise ValueError("Request must be a JSON object")
                    result = handle_packet(packet)
                except (ValueError, json.JSONDecodeError) as error:
                    result = {"ok": False, "error": f"Malformed request: {error}"}
                self.wfile.write((json.dumps(result, separators=(",", ":")) + "\n").encode("utf-8"))
                self.wfile.flush()
        except (ConnectionError, OSError, TimeoutError):
            pass


class ThreadedServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    daemon_threads = True
    allow_reuse_address = True


def configure_peer():
    global PEER_HOST, PEER_PORT, PEER_SECRET
    print("\n--- Peer Server Configuration ---")
    print(f"Local House: {HOUSE_ID}")
    PEER_HOST = input("Other house's reachable IP (Enter to skip): ").strip() or None
    if PEER_HOST:
        value = input(f"Other house's server port [{PORT}]: ").strip()
        PEER_PORT = int(value) if value else PORT
        PEER_SECRET = getpass.getpass("Shared peer password (same on both computers): ")
        if not PEER_SECRET:
            print("WARNING: No peer password: peer summaries are disabled.")
        else:
            print("Peer connection configured; connection will be tested when queried.")
    else:
        # The server can still accept peer summary requests if the other
        # house connects to us; a password is required for that.
        PEER_SECRET = getpass.getpass("Shared peer password for incoming requests (Enter to disable): ")


def main():
    if HOUSE_ID not in ("A", "B"):
        raise SystemExit("Set HOUSE_ID=A or HOUSE_ID=B in your .env")
    if not DATABASE_URL:
        raise SystemExit("Set DATABASE_URL in your .env")
    configure_peer()
    with ThreadedServer((SERVER_IP, PORT), TcpHandler) as server:
        print(f"Listening on {SERVER_IP}:{PORT} as House {HOUSE_ID}")
        print("Press Ctrl+C to stop; close public port-forwarding after testing.")
        try:
            server.serve_forever(poll_interval=0.5)
        except KeyboardInterrupt:
            print("\nServer stopped.")


if __name__ == "__main__":
    main()
