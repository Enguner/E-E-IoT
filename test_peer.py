"""Test the remote server's historical aggregate endpoint without changing any data."""
import getpass
import secrets
import time
from datetime import datetime, timedelta, timezone

from server import PORT, send_json, sign_packet


def main():
    host = input("Other house's public/reachable IP: ").strip()
    port = int(input(f"Port [{PORT}]: ").strip() or PORT)
    house = input("Remote house ID (A/B): ").strip().upper()
    metric = input("Metric [moisture]: ").strip().lower() or "moisture"
    if house not in ("A", "B") or metric not in ("moisture", "water", "electricity"):
        raise SystemExit("House must be A/B; metric must be moisture/water/electricity")
    password = getpass.getpass("Shared peer password: ")
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=14)
    packet = {
        "kind": "peer_summary", "target_house": house, "metric": metric,
        "start": start.isoformat(), "end": end.isoformat(),
        "issued": int(time.time()), "nonce": secrets.token_hex(16),
    }
    packet["auth"] = sign_packet(packet, password)
    try:
        result = send_json(host, port, packet)
    except (OSError, ValueError) as error:
        raise SystemExit(f"Could not contact peer: {error}") from error
    if not result.get("ok"):
        print("Remote error:", result.get("error"))
        return
    print(f"\nPeer historical aggregates: House {result['house']}, {metric}")
    print("Window (UTC):", start.isoformat(), "through", end.isoformat())
    for info in result["items"].values():
        print(f"{info['device']}: count={info['count']}, sum={info['sum']:.4f}")
        print(f"  First: {info['first']} | Last: {info['last']}")
        print(f"  DataNiz device UID(s): {info['device_uids']}")
    print("Only aggregates were returned; no historical raw rows were copied.")


if __name__ == "__main__":
    main()
