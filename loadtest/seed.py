"""One day of COMPLETED history in the isolated load-test database, so tables and indexes are not tiny.

Every seeded order is consistent with the schema and with every audit rule (app/audit/checks.py):
- status DELIVERED, PAID, one order_items row whose price equals the total;
- a gap-free event log 1..8 (ORDER_PLACED, PAYMENT_CONFIRMED, ACCEPTED, READY, OFFER_CREATED,
  RIDER_ASSIGNED, PICKED_UP, DELIVERED) with event_seq = 8;
- exactly one ACCEPTED offer, answered before it expired, from the rider recorded on the order;
- no jobs and no open offers, so nothing is left for the workers to do and rider counters stay at 0;
- ready_at - accepted_at between 10 and 20 minutes, which gives the ETA a real preparation history.
Seeded orders are created more than an hour before the run starts and are never counted in its results.
"""

import uuid

import asyncpg

_SEED_SQL = """
CREATE TEMP TABLE seed ON COMMIT DROP AS
SELECT gen_random_uuid() AS id,
       ($2::uuid[])[1 + floor(random() * array_length($2::uuid[], 1))::int] AS customer_id,
       ($1::uuid[])[1 + floor(random() * array_length($1::uuid[], 1))::int] AS restaurant_id,
       ($3::uuid[])[1 + floor(random() * array_length($3::uuid[], 1))::int] AS rider_id,
       12.9716 + (random() - 0.5) * 0.12 AS lat,
       77.5946 + (random() - 0.5) * 0.12 AS lng,
       t.placed,
       t.placed + interval '30 seconds' AS accepted,
       t.placed + interval '30 seconds' + make_interval(secs => 600 + random() * 600) AS ready
FROM generate_series(1, $4::int) AS g,
     LATERAL (SELECT clock_timestamp() - interval '26 hours'
                     + g * (interval '24 hours' / $4::int) AS placed) t;

ALTER TABLE seed ADD COLUMN picked timestamptz, ADD COLUMN delivered timestamptz, ADD COLUMN offer_id uuid;
UPDATE seed SET picked = ready + make_interval(secs => 300 + random() * 300),
                offer_id = gen_random_uuid();
UPDATE seed SET delivered = picked + make_interval(secs => 600 + random() * 900);

INSERT INTO orders (id, customer_id, restaurant_id, status, total, payment_status, delivery_lat, delivery_lng,
                    rider_id, event_seq, created_at, updated_at, accepted_at, ready_at, picked_up_at,
                    delivered_at)
SELECT id, customer_id, restaurant_id, 'DELIVERED', 80.00, 'PAID', lat, lng, rider_id, 8, placed, delivered,
       accepted, ready, picked, delivered
FROM seed;

INSERT INTO order_items (order_id, line_no, name, qty, unit_price)
SELECT id, 1, 'Idli', 2, 40.00 FROM seed;

INSERT INTO dispatch_offers (id, order_id, rider_id, status, attempt, distance_m, created_at, expires_at,
                             responded_at)
SELECT offer_id, id, rider_id, 'ACCEPTED', 1, 1500, ready + interval '2 seconds',
       ready + interval '32 seconds', ready + interval '12 seconds'
FROM seed;

INSERT INTO order_events (order_id, seq, type, payload, created_at)
SELECT s.id, e.seq, e.type, e.payload, e.at
FROM seed s
CROSS JOIN LATERAL (VALUES
    (1, 'ORDER_PLACED', jsonb_build_object('total', '80.00'), s.placed),
    (2, 'PAYMENT_CONFIRMED', jsonb_build_object('amount', '80.00'), s.placed + interval '5 seconds'),
    (3, 'STATUS_CHANGED', jsonb_build_object('from', 'PLACED', 'to', 'ACCEPTED', 'by_role', 'restaurant'),
        s.accepted),
    (4, 'STATUS_CHANGED', jsonb_build_object('from', 'ACCEPTED', 'to', 'READY', 'by_role', 'restaurant'),
        s.ready),
    (5, 'OFFER_CREATED', jsonb_build_object('offer_id', s.offer_id::text, 'rider_id', s.rider_id::text,
        'attempt', 1, 'distance_m', 1500), s.ready + interval '2 seconds'),
    (6, 'RIDER_ASSIGNED', jsonb_build_object('offer_id', s.offer_id::text, 'rider_id', s.rider_id::text),
        s.ready + interval '12 seconds'),
    (7, 'STATUS_CHANGED', jsonb_build_object('from', 'READY', 'to', 'PICKED_UP', 'by_role', 'rider'),
        s.picked),
    (8, 'STATUS_CHANGED', jsonb_build_object('from', 'PICKED_UP', 'to', 'DELIVERED', 'by_role', 'rider'),
        s.delivered)
) AS e(seq, type, payload, at);
"""


async def seed_history(
    dsn: str,
    restaurants: list[uuid.UUID],
    customers: list[uuid.UUID],
    riders: list[uuid.UUID],
    orders: int,
) -> dict[str, int]:
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            for statement in [s for s in _SEED_SQL.split(";\n") if s.strip()]:
                if "$" in statement:
                    await conn.execute(statement, restaurants, customers, riders, orders)
                else:
                    await conn.execute(statement)
        counts = await conn.fetchrow(
            "SELECT (SELECT count(*) FROM orders) AS orders, (SELECT count(*) FROM order_events) AS events, "
            "(SELECT count(*) FROM dispatch_offers) AS offers, (SELECT count(*) FROM jobs) AS jobs"
        )
        return dict(counts)
    finally:
        await conn.close()
