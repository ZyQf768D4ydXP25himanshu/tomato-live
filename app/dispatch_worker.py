import asyncio, json
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from app.config import settings
from app.redis_geo import (
    QUEUE_KEY, r, find_nearest_riders, publish_order_event, haversine_km
)

ALLOWED_TRANSITIONS = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

async def append_event(db: AsyncSession, order_id: str, event_type: str, payload: dict) -> int:
    seq = (
        await db.execute(
            text("""
                UPDATE orders
                SET event_seq = event_seq + 1
                WHERE id = :oid
                RETURNING event_seq
            """),
            {"oid": order_id},
        )
    ).scalar_one()
    await db.execute(
        text("""
            INSERT INTO order_events (order_id, seq, event_type, payload)
            VALUES (:oid, :seq, :etype, CAST(:payload AS jsonb))
        """),
        {"oid": order_id, "seq": seq, "etype": event_type, "payload": json.dumps(payload)},
    )
    await publish_order_event(order_id, seq, event_type, payload)
    return seq

async def dispatch_loop(SessionLocal: async_sessionmaker[AsyncSession]):
    while True:
        try:
            item = await r.brpop(QUEUE_KEY, timeout=1)
            if item:
                _, order_id = item
                async with SessionLocal() as db:
                    async with db.begin():
                        await _offer_next_rider(db, order_id)

            async with SessionLocal() as db:
                async with db.begin():
                    expired_orders = (
                        await db.execute(
                            text("""
                                UPDATE dispatch_offers
                                SET status = 'EXPIRED', responded_at = NOW()
                                WHERE status = 'OFFERED' AND expires_at <= NOW()
                                RETURNING DISTINCT order_id
                            """)
                        )
                    ).scalars().all()
                    for oid in expired_orders:
                        await _offer_next_rider(db, str(oid))
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(0.5)

async def _offer_next_rider(db: AsyncSession, order_id: str):
    order = (
        await db.execute(
            text("""
                SELECT id, status, rider_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, dispatch_epoch
                FROM orders WHERE id = :oid FOR UPDATE
            """),
            {"oid": order_id},
        )
    ).mappings().first()
    if not order or order["status"] != "READY" or order["rider_id"] is not None:
        return

    tried = set(
        (
            await db.execute(
                text("""
                    SELECT rider_id FROM dispatch_offers
                    WHERE order_id = :oid AND dispatch_epoch = :ep
                """),
                {"oid": order_id, "ep": order["dispatch_epoch"]},
            )
        ).scalars().all()
    )

    candidates = await find_nearest_riders(
        order["pickup_lat"], order["pickup_lng"], settings.DISPATCH_RADIUS_KM, count=20
    )
    chosen = None
    for cand in candidates:
        if cand in tried:
            continue
        elig = (
            await db.execute(
                text("""
                    SELECT id FROM actors
                    WHERE id = :rid AND role = 'rider' AND active_orders < rider_capacity
                """),
                {"rid": cand},
            )
        ).first()
        if elig:
            chosen = cand
            break

    if not chosen:
        return

    new_epoch = order["dispatch_epoch"] + 1
    await db.execute(
        text("UPDATE orders SET dispatch_epoch = :ep, updated_at = NOW() WHERE id = :oid"),
        {"ep": new_epoch, "oid": order_id},
    )
    offer = (
        await db.execute(
            text("""
                INSERT INTO dispatch_offers (order_id, rider_id, dispatch_epoch, status, expires_at)
                VALUES (:oid, :rid, :ep, 'OFFERED', NOW() + (:ttl || ' seconds')::interval)
                RETURNING id, expires_at
            """),
            {"oid": order_id, "rid": chosen, "ep": new_epoch, "ttl": str(settings.OFFER_TTL_SECONDS)},
        )
    ).mappings().first()

    dist_km = haversine_km(order["pickup_lat"], order["pickup_lng"], order["dropoff_lat"], order["dropoff_lng"])
    eta_min = max(1, round((dist_km / 22.0) * 60 + 4))
    await append_event(
        db,
        order_id,
        "dispatch_offered",
        {"offer_id": str(offer["id"]), "rider_id": chosen, "eta_minutes": eta_min},
    )
