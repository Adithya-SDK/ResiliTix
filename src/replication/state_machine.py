import hashlib
import json

def book_seat(conn, event_id, seat_id, customer_id, booking_id):
    if not all((event_id, seat_id, customer_id, booking_id)):
        return False

    cursor = conn.execute("""
        UPDATE seats
        SET customer_id = ?, booking_id = ?
        WHERE event_id = ?
          AND seat_id = ?
          AND booking_id IS NULL
          AND customer_id IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM seats WHERE booking_id = ?
          )
    """, (
        customer_id,
        booking_id,
        event_id,
        seat_id,
        booking_id
    ))

    return cursor.rowcount == 1

def cancel_booking(conn, event_id, seat_id, customer_id, booking_id):
    if not all((event_id, seat_id, customer_id, booking_id)):
        return False

    cursor = conn.execute("""
        UPDATE seats
        SET customer_id = NULL, booking_id = NULL
        WHERE event_id = ?
          AND seat_id = ?
          AND customer_id = ?
          AND booking_id = ?
    """, (
        event_id,
        seat_id,
        customer_id,
        booking_id
    ))

    return cursor.rowcount == 1

def apply_request(conn, command):
    if not conn.in_transaction:
        raise RuntimeError("Start a write transaction before applying a request")

    fields = ("event_id", "seat_id", "customer_id", "booking_id")
    if set(command) != {"request_id", "operation", *fields}:
        raise ValueError("Expected the six booking command fields")
    if any(not isinstance(v, str) or not v.strip() for v in command.values()):
        raise ValueError("Command fields must be non-empty strings")

    operation = command["operation"]
    if operation not in ("book", "cancel"):
        raise ValueError("Only book and cancel are supported")

    request_id = command["request_id"]
    payload = {k: v for k, v in command.items() if k != "request_id"}
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    fingerprint = hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    stored = conn.execute(
        "SELECT fingerprint, result FROM requests WHERE request_id = ?",
        (request_id,)
    ).fetchone()

    if stored is not None:
        if stored[0] != fingerprint:
            return {"ok": False, "error": "request_id_conflict"}
        return json.loads(stored[1])

    action = book_seat if operation == "book" else cancel_booking
    success = action(conn, **{key: command[key] for key in fields})
    result = {"ok": bool(success), "booking_id": command["booking_id"]}

    conn.execute(
        "INSERT INTO requests (request_id, fingerprint, result) VALUES (?, ?, ?)",
        (request_id, fingerprint, json.dumps(result, sort_keys=True))
    )
    return result
