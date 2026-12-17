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