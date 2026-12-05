# CECS 327 Assignment 8 — Two-House Distributed IoT TCP System

Both partners use the **same `server.py` and `client.py`**. Each partner has an
independent DataNiz account and NeonDB database. DataNiz replicates only new
shared readings; each house retains its original historical data.

## Files

- `server.py` — threaded universal TCP server, PostgreSQL queries, peer summaries,
  reconciliation, formatting; House A and House B run identical code.
- `client.py` — local or remote TCP client, accepts the three exact assignment queries.
- `test_peer.py` — tests the remote server's historical aggregate endpoint.
- `test_system.py` — offline protocol/authentication/aggregation tests.
- `.env.example` — only `HOUSE_ID` and `DATABASE_URL`.
- `requirements.txt` — Python dependencies.

## Setup (both computers)

1. Install **Python 3.10+** and run `python -m pip install -r requirements.txt`.
2. Copy `.env.example` to `.env`.
3. Set `HOUSE_ID=A` for the first student, `HOUSE_ID=B` for the second;
   each uses their **own** NeonDB `DATABASE_URL`.
4. Do **not** commit `.env` or share database passwords.
5. Run `python server.py` on both machines. Enter the other house's reachable
   IP address, port `50000`, and **the same shared peer password** on both machines.
   If testing alone, press Enter to skip the peer IP; you can still choose a
   password for incoming peer requests.
6. Run `python client.py` on either machine; enter the server's reachable IP,
   or press Enter to connect to your own server (`127.0.0.1`). Copy one of the
   three supported queries from the menu. Type `exit` to quit.
7. To test remote historical retrieval, run `python test_peer.py`, enter the
   partner's reachable IP, his/her `HOUSE_ID`, metric, and the same peer password.
8. Optionally run offline tests: `python -m unittest -v test_system.py`.

### Connection across different Wi-Fi networks

Reuse the public IP and port forwarding previously used in class. Each router
must forward **TCP 50000** to the corresponding computer; Windows Firewall must
allow it. `127.0.0.1` only works on the same machine. Verify reachability:

```powershell
Test-NetConnection -ComputerName OTHER_HOUSE_PUBLIC_IP -Port 50000
```

**Security:** The TCP query service is not encrypted or user-authenticated.
Peer aggregate requests use a shared-password **HMAC** (the password is not sent
in plaintext), fresh nonce, and two-minute timestamp tolerance, but all returned
sensor summaries still travel without encryption. Use trusted access controls,
source-IP-limited firewall rules, or a VPN for real deployments. **Do not expose
port 50000 to the internet indefinitely; close the port forward after the demo.**

## How peer history works

1. A client requests an exact supported query from its chosen TCP server.
2. That server calculates its **own-house** data from the local original DB,
   and calculates the other house's **shared replica** from the same DB.
3. For each window (hour, week, month or 24 hours), the server asks the other
   house's TCP server for an **aggregate (count/sum) of that house's own data**
   in the exact same UTC window. It does not fetch or copy raw records.
4. If the local replica's count/sum matches the owner's aggregate, use the
   locally shared results. If they differ because of missing pre-sharing
   readings, delays, duplication, or other gaps, use the **source-owner's**
   authoritative aggregate for that house. Do not add the whole remote aggregate
   to the local copy: that would double-count the shared period. The code reports
   how many more readings are at the original source when counts differ.
5. Combine the two **nonoverlapping house-owned** results and return one final
   response to the client. Both houses can initiate the same workflow.
6. If the peer is offline, the response says the shared-only result is
   **provisional**, not fully historically complete.

The system validates aggregates against the original source on each request;
that costs a peer connection even for a window which may already be completely
replicated, but gives a stronger completeness check than relying only on the
first shared timestamp. Count/sum equality is not proof of row-for-row equality.

## Metadata and duplicate handling

The exact MQTT topic maps each sample to an original house, device name, and
location; DataNiz `parent_asset_uid` and `board_name` are read from the payload.
`parent_asset_uid` is used to flag disagreement between the original and replica.
One selected sensor value is used per device/timestamp so duplicate sensor keys
or repeated rows do not multiply an event. The definitions are explicit at the
top of `server.py` in `DEVICES`; add new device topics or metadata there.

### DataNiz Sharing Implementation

Both houses configured their virtual IoT devices to send sensor readings to their respective NeonDB databases. Through DataNiz sharing, each house also receives new readings from the other house's shared devices. MQTT topics identify which house originally generated each reading, while device metadata helps distinguish individual appliances.

Because sharing only transfers newly generated readings, older data remains in the original database. Our TCP servers address this by requesting historical aggregates from the original house when necessary, allowing both houses to calculate results without manually merging their databases.

## Calculations, units, limitations

- **Moisture:** Sample-weighted average of percentage sensor values. Because the
  assignment says **kitchen fridges**, the known garage refrigerator is excluded.
  House A `refrigerator2` has **unconfirmed room/location**, so is also excluded
  from moisture until its location is established. All fridges are included for
  whole-house electricity.
- **Water:** Reports average raw sensor value per reading. House A's
  `DishwasherWaterUsage` is *assumed* liters/sample, with conditional US gallons
  conversion (`liters × 0.2641720524`). Edi's `YF-S201 - dishwasher_water_flow`
  may measure **flow rate**, not volume per wash cycle. Neither database contains
  a verified `cycle_id` or verified start/end of a wash cycle. **This is not yet
  a defensible gallons-per-cycle answer**; the team must confirm both units and
  a cycle-definition/aggregation before claiming the assignment's water query
  is fully satisfied.
- **Electricity:** `kWh ≈ sum(Amperes × 120 V × 1 min / 60 min/h / 1000)`,
  assuming 120V, power factor 1, and one-minute measurement intervals. This is
  an estimate, not direct metering. A recently added device has less than a full
  day of history. Unusually high usage comparisons should be qualified.
- **Time:** Query windows use UTC instants and a proper calendar month;
  visible as-of timestamps are converted to the `America/Los_Angeles` zone
  (PST in winter, PDT in summer). The Python `tzdata` package supports Windows.

## Demo checklist / remaining work

- [ ] Start both servers, confirm peer TCP connection in both directions.
- [ ] Demonstrate a query spanning before the sharing start; show console
      message that original-peer data was used.
- [ ] Demonstrate one query with source-owner and shared aggregate counts equal.
- [ ] Demonstrate Query 1, Query 2, Query 3, and an invalid query.
- [ ] Verify reciprocal DataNiz sharing and metadata values on both sides.
- [ ] Verify House A refrigerator2's room and dishwasher units/cycle semantics.
- [ ] Record screenshots of sharing configuration and forward-only data timestamps.
- [ ] Document sensor specifications, units, precision, and assumptions.
- [ ] Produce <=1.5-page report and 5–10 minute presentation; invite the ISA
      to the GitHub repo.

### Tested locally

### Testing and Validation

Our team successfully tested TCP communication between House A and House B across separate networks. Both clients were able to connect to either server and execute all three supported queries.

We also verified historical-data retrieval through TCP, including identifying additional readings available in the original house's database. Unsupported questions were successfully rejected by the client.

The system includes `test_peer.py` for testing historical aggregate requests and `test_system.py` for automated protocol and aggregation tests.
