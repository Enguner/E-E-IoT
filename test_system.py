"""Offline tests for the shared TCP protocol and aggregate reconciliation."""
import json
import secrets
import threading
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import server


class FakeConnection:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return self


def fake_house_summary(cursor, house, metric, start, end):
    devices = server.selected_devices(house, metric)
    answer = {}
    for device in devices:
        d = server.empty_summary(device)
        d.update({"count": 3, "sum": 60.0, "device_uids": ["test-device"]})
        answer[device.topic] = d
    return answer


class Tests(unittest.TestCase):
    def test_reconciliation_prevents_double_count(self):
        d = server.DEVICES["B"][0]
        local = server.empty_summary(d)
        local.update({"count": 2, "sum": 40.0})
        original = server.empty_summary(d)
        original.update({"count": 3, "sum": 60.0})
        chosen, msg, extra = server.reconcile_replica(
            {d.topic: local}, {d.topic: original}
        )
        self.assertEqual(server.totals(chosen), (3, 60.0))
        self.assertEqual(extra, 1)
        self.assertIn("Peer original data", msg)

    def test_equal_replica_can_serve_query(self):
        d = server.DEVICES["B"][0]
        reading = server.empty_summary(d)
        reading.update({"count": 2, "sum": 40.0})
        chosen, msg, extra = server.reconcile_replica(
            {d.topic: reading}, {d.topic: dict(reading)}
        )
        self.assertEqual(chosen[d.topic]["count"], 2)
        self.assertEqual(extra, 0)
        self.assertIn("agree", msg)

    def test_kitchen_only_scope(self):
        self.assertEqual(len(server.selected_devices("A", "moisture")), 1)
        self.assertEqual(len(server.selected_devices("B", "moisture")), 1)
        self.assertEqual(len(server.selected_devices("B", "electricity")), 3)

    def test_month_boundary(self):
        end = datetime(2026, 3, 31, 12, 0, tzinfo=timezone.utc)
        self.assertEqual(server.previous_month(end).isoformat(), "2026-02-28T12:00:00+00:00")

    def test_query_uses_peer_original_when_history_missing(self):
        old_house, old_url = server.HOUSE_ID, server.DATABASE_URL
        try:
            server.HOUSE_ID = "A"
            server.DATABASE_URL = "mock-connection"
            def local_items(cursor, house, metric, start, end):
                items = fake_house_summary(cursor, house, metric, start, end)
                return items
            def owner_items(metric, start, end):
                items = fake_house_summary(None, "B", metric, start, end)
                for item in items.values():
                    item["count"] = 7
                    item["sum"] = 140.0
                return items
            with patch.object(server.psycopg, "connect", return_value=FakeConnection()), \
                 patch.object(server, "house_summary", side_effect=local_items), \
                 patch.object(server, "request_peer_summary", side_effect=owner_items):
                response = server.average_fridge_moisture()
            self.assertIn("House A: 20.00%", response)
            self.assertIn("House B: 20.00%", response)
            self.assertIn("additional B samples", response)
            self.assertNotIn("provisional", response)
        finally:
            server.HOUSE_ID, server.DATABASE_URL = old_house, old_url

    def test_tcp_peer_auth_and_protocol(self):
        old_house, old_secret = server.HOUSE_ID, server.PEER_SECRET
        try:
            server.HOUSE_ID = "B"
            server.PEER_SECRET = "testing-secret"
            with patch.object(server.psycopg, "connect", return_value=FakeConnection()), \
                 patch.object(server, "house_summary", side_effect=fake_house_summary):
                with server.ThreadedServer(("127.0.0.1", 0), server.TcpHandler) as listener:
                    port = listener.server_address[1]
                    thread = threading.Thread(target=listener.serve_forever, daemon=True)
                    thread.start()
                    packet = {
                        "kind": "peer_summary", "target_house": "B", "metric": "moisture",
                        "start": "2026-11-20T00:00:00+00:00", "end": "2026-11-21T00:00:00+00:00",
                        "issued": int(time.time()), "nonce": secrets.token_hex(16),
                    }
                    packet["auth"] = server.sign_packet(packet, server.PEER_SECRET)
                    result = server.send_json("127.0.0.1", port, packet)
                    self.assertTrue(result["ok"])
                    self.assertEqual(result["house"], "B")
                    self.assertEqual(sum(x["count"] for x in result["items"].values()), 3)
                    replay = server.send_json("127.0.0.1", port, packet)
                    self.assertFalse(replay["ok"])
                    invalid = server.send_json("127.0.0.1", port, {"kind": "query", "query": "invalid question"})
                    self.assertEqual(invalid["message"], server.UNSUPPORTED_RESPONSE)
                    listener.shutdown()
                    thread.join(timeout=2)
        finally:
            server.HOUSE_ID, server.PEER_SECRET = old_house, old_secret


if __name__ == "__main__":
    unittest.main(verbosity=2)
