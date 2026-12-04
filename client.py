"""CECS 327 Assignment 8 TCP client. Use with the matching server.py."""
import json
import socket

from server import (
    MOISTURE_QUERY, WATER_QUERY, ELECTRICITY_QUERY,
    UNSUPPORTED_RESPONSE, normalize_query, PORT, MAX_LINE,
)

SUPPORTED = {normalize_query(q) for q in (MOISTURE_QUERY, WATER_QUERY, ELECTRICITY_QUERY)}


def main():
    host = input("Server IP [127.0.0.1]: ").strip() or "127.0.0.1"
    raw_port = input(f"Server port [{PORT}]: ").strip()
    port = int(raw_port) if raw_port else PORT
    print("\nSupported questions (copy/paste one):")
    for q in (MOISTURE_QUERY, WATER_QUERY, ELECTRICITY_QUERY):
        print("-", q)
    print("Type 'exit' to quit.\n")

    try:
        with socket.create_connection((host, port), timeout=12) as sock:
            sock.settimeout(75)  # peer lookups can add latency
            with sock.makefile("rb") as stream:
                print("Connection Successful")
                while True:
                    message = input("~Enter message: ").strip()
                    if normalize_query(message) == "exit":
                        break
                    if normalize_query(message) not in SUPPORTED:
                        print(UNSUPPORTED_RESPONSE)
                        continue
                    request = {"kind": "query", "query": message}
                    sock.sendall((json.dumps(request) + "\n").encode("utf-8"))
                    line = stream.readline(MAX_LINE + 1)
                    if not line or len(line) > MAX_LINE:
                        raise ConnectionError("Server closed the connection or response was too large")
                    result = json.loads(line)
                    print("Server:", result.get("message", result.get("error", "Unknown reply")))
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"Connection or protocol error: {error}")


if __name__ == "__main__":
    main()
