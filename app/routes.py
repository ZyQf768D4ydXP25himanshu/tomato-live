import asyncio, hashlib, hmac, json, time
from fastapi import APIRouter, Depends, Header, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.auth import api_error, create_token, require_roles
from app.config import settings
from app.dispatch_worker import ALLOWED_TRANSITIONS, append_event
from app.redis_geo import (
    check_rate_limit, compute_surge, enqueue_dispatch, haversine_km, r, update_rider_location
)

async def get_db():
    raise RuntimeError("DB dependency not overridden")

router = APIRouter(prefix="/api")

class OrderCreate(BaseModel):
    customer_id: str
    restaurant_id: str
    total: float = Field(gt=0)
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float
    items: list[dict] = []

class StatusUpdate(BaseModel):
    status: str

class LocationPing(BaseModel):
    lat: float
    lng: float

class EvalActorsReq(BaseModel):
    riders: int = Field(ge=1, le=500)
    restaurants: int = Field(ge=1, le=500)
    customers: int = Field(ge=1, le=500)
    near: dict
    rider_capacity: int = Field(default=2, ge=1, le=10)

class SupportAsk(BaseModel):
    order_id: str
    question: str

def _order_json(row) -> dict:
    return {
        "id": str(row["id"]),
        "status": row["status"],
        "total": float(row["total"]),
        "payment_status": row["payment_status"],
        "rider_id": str(row["rider_id"]) if row["rider_id"] else None,
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
    }

@router.post("/eval/actors")
async def eval_actors(req: EvalActorsReq, db: AsyncSession = Depends(get_db)):
    if not settings.ENABLE_EVAL_HOOKS:
        api_error(403, "EVAL_DISABLED", "Eval hooks disabled")
    lat, lng = float(req.near["lat"]), float(req.near["lng"])
    out = {"riders": [], "restaurants": [], "customers": []}
    for role, count, key in [
        ("rider", req.riders, "riders"),
        ("restaurant", req.restaurants, "restaurants"),
        ("customer", req.customers, "customers"),
    ]:
        for i in range(count):
            row = (
                await db.execute(
                    text("""
                        INSERT INTO actors (role, name, rider_capacity, is_online, last_seen_at, base_lat, base_lng)
                        VALUES (:role, :name, :cap, :online, NOW(), :lat, :lng)
                        RETURNING id, rider_capacity
                    """),
                    {
                        "role": role,
                        "name": f"eval-{role}-{i}",
                        "cap": req.rider_capacity if role == "rider" else 1,
                        "online": role == "rider",
                        "lat": lat + i * 0.0005,
                        "lng": lng + i * 0.0005,
                    },
                )
            ).mappings().first()
            token = create_token(str(row["id"]), role)
            if role == "rider":
                await update_rider_location(str(row["id"]), lat + i * 0.0005, lng + i * 0.0005)
                out["riders"].append({"id": str(row["id"]), "token": token, "capacity": row["rider_capacity"]})
            else:
                out[key].append({"id": str(row["id"]), "token": token})
    await db.commit()
    return out

@router.post("/orders", status_code=201)
async def create_order(
    body: OrderCreate,
    request: Request,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: dict = Depends(require_roles("customer", "admin")),
    db: AsyncSession = Depends(get_db),
):
    if not await check_rate_limit(request.client.host if request.client else "anon"):
        api_error(429, "RATE_LIMITED", "Rate limit exceeded")
    if idempotency_key:
        existing = (
            await db.execute(text("SELECT * FROM orders WHERE idempotency_key = :k"), {"k": idempotency_key})
        ).mappings().first()
        if existing:
            return _order_json(existing)
    surge = await compute_surge(body.pickup_lat, body.pickup_lng)
    row = (
        await db.execute(
            text("""
                INSERT INTO orders (
                    customer_id, restaurant_id, status, total,
                    pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, items, idempotency_key
                ) VALUES (
                    :cid, :rid, 'PLACED', :total, :plat, :plng, :dlat, :dlng, CAST(:items AS jsonb), :ikey
                ) RETURNING *
            """),
            {
                "cid": body.customer_id,
                "rid": body.restaurant_id,
                "total": round(body.total * surge, 2),
                "plat": body.pickup_lat,
                "plng": body.pickup_lng,
                "dlat": body.dropoff_lat,
                "dlng": body.dropoff_lng,
                "items": json.dumps(body.items),
                "ikey": idempotency_key,
            },
        )
    ).mappings().first()
    await append_event(db, str(row["id"]), "order_placed", {"status": "PLACED", "surge": surge})
    await db.commit()
    return _order_json(row)

@router.post("/orders/{order_id}/status")
async def update_status(
    order_id: str,
    body: StatusUpdate,
    actor: dict = Depends(require_roles("restaurant", "rider", "admin")),
    db: AsyncSession = Depends(get_db),
):
    async with db.begin():
        order = (
            await db.execute(text("SELECT * FROM orders WHERE id = :oid FOR UPDATE"), {"oid": order_id})
        ).mappings().first()
        if not order:
            api_error(404, "ORDER_NOT_FOUND", "Order not found")
        target = body.status
        if target not in ALLOWED_TRANSITIONS.get(order["status"], set()):
            api_error(409, "INVALID_TRANSITION", f"{order['status']} -> {target} not allowed")
        if target == "ACCEPTED" and order["payment_status"] != "SUCCEEDED":
            api_error(409, "PAYMENT_REQUIRED", "Order cannot be ACCEPTED before payment succeeds")

        await db.execute(
            text("""
                UPDATE orders
                SET status = :st,
                    ready_at = CASE WHEN :st = 'READY' THEN NOW() ELSE ready_at END,
                    picked_up_at = CASE WHEN :st = 'PICKED_UP' THEN NOW() ELSE picked_up_at END,
                    delivered_at = CASE WHEN :st = 'DELIVERED' THEN NOW() ELSE delivered_at END,
                    updated_at = NOW()
                WHERE id = :oid
            """),
            {"st": target, "oid": order_id},
        )
        if target in ("DELIVERED", "CANCELLED") and order["rider_id"]:
            await db.execute(
                text("UPDATE actors SET active_orders = GREATEST(0, active_orders - 1) WHERE id = :rid"),
                {"rid": str(order["rider_id"])},
            )
        await append_event(db, order_id, "status_changed", {"status": target})

    if target == "READY":
        await enqueue_dispatch(order_id)

    refreshed = (await db.execute(text("SELECT * FROM orders WHERE id = :oid"), {"oid": order_id})).mappings().first()
    return _order_json(refreshed)

@router.post("/riders/{rider_id}/location")
async def post_location(
    rider_id: str,
    body: LocationPing,
    actor: dict = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
):
    await update_rider_location(rider_id, body.lat, body.lng)
    active_orders = (
        await db.execute(
            text("SELECT id, dropoff_lat, dropoff_lng FROM orders WHERE rider_id = :rid AND status IN ('READY','PICKED_UP')"),
            {"rid": rider_id},
        )
    ).mappings().all()
    for o in active_orders:
        km = haversine_km(body.lat, body.lng, o["dropoff_lat"], o["dropoff_lng"])
        eta_min = max(1, round((km / 22.0) * 60))
        await append_event(db, str(o["id"]), "location_update", {"rider_id": rider_id, "lat": body.lat, "lng": body.lng, "eta_minutes": eta_min})
    await db.commit()
    return {"ok": True, "rider_id": rider_id}

@router.get("/riders/{rider_id}/offers")
async def list_offers(rider_id: str, db: AsyncSession = Depends(get_db)):
    rows = (
        await db.execute(
            text("""
                SELECT id AS offer_id, order_id
                FROM dispatch_offers
                WHERE rider_id = :rid AND status = 'OFFERED' AND expires_at > NOW()
                ORDER BY created_at ASC
            """),
            {"rid": rider_id},
        )
    ).mappings().all()
    return {"offers": [{"offer_id": str(r["offer_id"]), "order_id": str(r["order_id"])} for r in rows]}

@router.post("/riders/{rider_id}/offers/{offer_id}/accept")
async def accept_offer(
    rider_id: str,
    offer_id: str,
    actor: dict = Depends(require_roles("rider", "admin")),
    db: AsyncSession = Depends(get_db),
):
    async with db.begin():
        offer = (
            await db.execute(
                text("SELECT * FROM dispatch_offers WHERE id = :oid AND rider_id = :rid FOR UPDATE"),
                {"oid": offer_id, "rid": rider_id},
            )
        ).mappings().first()
        if not offer or offer["status"] != "OFFERED":
            api_error(409, "OFFER_INACTIVE", "Offer expired or no longer active")

        expired = (await db.execute(text("SELECT expires_at <= NOW() FROM dispatch_offers WHERE id = :oid"), {"oid": offer_id})).scalar()
        if expired:
            await db.execute(text("UPDATE dispatch_offers SET status='EXPIRED', responded_at=NOW() WHERE id=:oid"), {"oid": offer_id})
            api_error(409, "OFFER_EXPIRED", "Offer exceeded 30-second window")

        order = (
            await db.execute(text("SELECT * FROM orders WHERE id = :oid FOR UPDATE"), {"oid": str(offer["order_id"])})
        ).mappings().first()
        if not order or order["rider_id"] is not None or order["dispatch_epoch"] != offer["dispatch_epoch"]:
            api_error(409, "OFFER_SUPERSEDED", "Order already assigned or epoch changed")

        rider = (
            await db.execute(
                text("""
                    UPDATE actors SET active_orders = active_orders + 1
                    WHERE id = :rid AND role = 'rider' AND active_orders < rider_capacity
                    RETURNING id
                """),
                {"rid": rider_id},
            )
        ).first()
        if not rider:
            api_error(409, "RIDER_AT_CAPACITY", "Rider reached max capacity")

        await db.execute(text("UPDATE orders SET rider_id = :rid, updated_at = NOW() WHERE id = :oid"), {"rid": rider_id, "oid": str(offer["order_id"])})
        await db.execute(text("UPDATE dispatch_offers SET status='ACCEPTED', responded_at=NOW() WHERE id=:oid"), {"oid": offer_id})
        await append_event(db, str(offer["order_id"]), "rider_assigned", {"rider_id": rider_id, "offer_id": offer_id})
    return {"status": "ASSIGNED", "order_id": str(offer["order_id"]), "rider_id": rider_id}

@router.get("/orders/{order_id}")
async def get_order(order_id: str, db: AsyncSession = Depends(get_db)):
    row = (await db.execute(text("SELECT * FROM orders WHERE id = :oid"), {"oid": order_id})).mappings().first()
    if not row:
        api_error(404, "ORDER_NOT_FOUND", "Order not found")
    return _order_json(row)

@router.get("/orders/{order_id}/track")
async def track_order(order_id: str, request: Request, last_event_id: int | None = Query(default=None)):
    pubsub = r.pubsub()
    await pubsub.subscribe(f"order:{order_id}:events")

    async def event_gen():
        try:
            yield f"event: connected\ndata: {json.dumps({'order_id': order_id, 'replay_from': last_event_id or 0})}\n\n"
            while True:
                if await request.is_disconnected():
                    break
                msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=5.0)
                if msg and msg["type"] == "message":
                    payload = json.loads(msg["data"])
                    yield f"id: {payload['seq']}\nevent: {payload['type']}\ndata: {json.dumps(payload['data'])}\n\n"
                else:
                    yield ": ping\n\n"
                await asyncio.sleep(0.05)
        finally:
            await pubsub.unsubscribe(f"order:{order_id}:events")
            await pubsub.aclose()

    return StreamingResponse(event_gen(), media_type="text/event-stream")

@router.post("/payments/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
):
    raw_body = await request.body()
    if not x_signature:
        api_error(401, "MISSING_SIGNATURE", "Missing X-Signature")
    try:
        parts = dict(p.split("=", 1) for p in x_signature.split(","))
        ts = int(parts["t"])
        sig = parts["v1"]
    except Exception:
        api_error(401, "BAD_SIGNATURE_FORMAT", "Malformed X-Signature")

    if abs(int(time.time()) - ts) > 300:
        api_error(401, "STALE_WEBHOOK", "Timestamp outside tolerance")

    expected = hmac.new(
        settings.WEBHOOK_SECRET.encode(),
        f"{ts}.".encode() + raw_body,
        hashlib.sha256,
    ).hexdigest()
    if not hmac.compare_digest(expected, sig):
        api_error(401, "INVALID_SIGNATURE", "HMAC mismatch")

    payload = json.loads(raw_body.decode())
    event_id = payload["id"]
    order_id = payload["data"]["order_id"]

    async with db.begin():
        inserted = (
            await db.execute(
                text("""
                    INSERT INTO processed_webhooks (event_id, event_type, order_id)
                    VALUES (:eid, :etype, :oid)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                """),
                {"eid": event_id, "etype": payload["type"], "oid": order_id},
            )
        ).first()
        if not inserted:
            return {"status": "duplicate_ignored", "event_id": event_id}

        if payload["type"] == "payment.succeeded":
            await db.execute(
                text("UPDATE orders SET payment_status='SUCCEEDED', updated_at=NOW() WHERE id=:oid"),
                {"oid": order_id},
            )
            await append_event(db, order_id, "payment_succeeded", {"amount": payload["data"].get("amount")})
    return {"status": "processed", "event_id": event_id}

@router.post("/support/ask")
async def support_ask(body: SupportAsk, db: AsyncSession = Depends(get_db)):
    order = (await db.execute(text("SELECT * FROM orders WHERE id = :oid"), {"oid": body.order_id})).mappings().first()
    if not order:
        api_error(404, "ORDER_NOT_FOUND", "Cannot answer: order does not exist")
    active_offer = (
        await db.execute(
            text("SELECT rider_id, expires_at FROM dispatch_offers WHERE order_id = :oid AND status='OFFERED' LIMIT 1"),
            {"oid": body.order_id},
        )
    ).mappings().first()

    delay_reason = "ON_TRACK"
    if order["status"] == "READY" and order["rider_id"] is None:
        delay_reason = "DISPATCH_SEARCH_OR_OFFER_TIMEOUT"
    elif order["payment_status"] != "SUCCEEDED":
        delay_reason = "PAYMENT_PENDING"

    eta_text = "Assigned rider en route" if order["rider_id"] else ("Awaiting rider offer acceptance" if active_offer else "No rider assigned yet")
    return {
        "order_id": str(order["id"]),
        "grounded_status": order["status"],
        "payment_status": order["payment_status"],
        "rider_id": str(order["rider_id"]) if order["rider_id"] else None,
        "delay_classification": delay_reason,
        "answer": f"Order {order['id']} is currently {order['status']} (payment: {order['payment_status']}). {eta_text}.",
    }
