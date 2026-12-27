import asyncio, hashlib, hmac, json, os, time
import httpx, pytest

BASE_URL = os.getenv("TOMATO_BASE_URL", "http://localhost:8000")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")

def sign_webhook(raw_body: bytes, secret: str = WEBHOOK_SECRET, ts: int | None = None) -> str:
    ts = int(time.time()) if ts is None else ts
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"

@pytest.mark.asyncio
async def test_webhook_forgery_and_replay():
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=15.0) as client:
        body = json.dumps({"id": "evt_qa_1", "type": "payment.succeeded", "data": {"order_id": "00000000-0000-0000-0000-000000000000", "amount": 250}}).encode()
        bad = await client.post("/api/payments/webhook", content=body, headers={"X-Signature": sign_webhook(body, "wrong_secret")})
        assert bad.status_code == 401
        stale = await client.post("/api/payments/webhook", content=body, headers={"X-Signature": sign_webhook(body, ts=int(time.time()) - 999)})
        assert stale.status_code == 401

@pytest.mark.asyncio
async def test_dispatch_race_and_capacity():
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        actors = (await client.post("/api/eval/actors", json={"riders": 4, "restaurants": 1, "customers": 1, "near": {"lat": 28.4744, "lng": 77.5040}, "rider_capacity": 2})).raise_for_status().json()
        cust, rest, riders = actors["customers"][0], actors["restaurants"][0], actors["riders"]
        order_payload = {"customer_id": cust["id"], "restaurant_id": rest["id"], "total": 320.0, "pickup_lat": 28.4744, "pickup_lng": 77.5040, "dropoff_lat": 28.4820, "dropoff_lng": 77.5110, "items": [{"name": "Paneer Bowl", "qty": 1}]}
        order = (await client.post("/api/orders", json=order_payload, headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "qa-idem-1"})).raise_for_status().json()
        assert {"id", "status", "total"} <= set(order.keys())
        order_dup = (await client.post("/api/orders", json=order_payload, headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "qa-idem-1"})).raise_for_status().json()
        assert order_dup["id"] == order["id"]
        illegal = await client.post(f"/api/orders/{order['id']}/status", json={"status": "READY"}, headers={"Authorization": f"Bearer {rest['token']}"})
        assert illegal.status_code == 409
        wh_body = json.dumps({"id": f"evt_{order['id']}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
        assert (await client.post("/api/payments/webhook", content=wh_body, headers={"X-Signature": sign_webhook(wh_body)})).status_code == 200
        assert (await client.post("/api/payments/webhook", content=wh_body, headers={"X-Signature": sign_webhook(wh_body)})).json()["status"] == "duplicate_ignored"
        assert (await client.post(f"/api/orders/{order['id']}/status", json={"status": "ACCEPTED"}, headers={"Authorization": f"Bearer {rest['token']}"})).status_code == 200
        assert (await client.post(f"/api/orders/{order['id']}/status", json={"status": "READY"}, headers={"Authorization": f"Bearer {rest['token']}"})).status_code == 200
        offer_id, chosen_rider = None, None
        for _ in range(30):
            for r in riders:
                offers = (await client.get(f"/api/riders/{r['id']}/offers")).json()["offers"]
                matching = [o for o in offers if o["order_id"] == order["id"]]
                if matching:
                    offer_id, chosen_rider = matching[0]["offer_id"], r
                    break
            if offer_id: break
            await asyncio.sleep(0.5)
        assert offer_id is not None
        responses = await asyncio.gather(*[client.post(f"/api/riders/{chosen_rider['id']}/offers/{offer_id}/accept", headers={"Authorization": f"Bearer {chosen_rider['token']}"}) for _ in range(20)])
        assert len([x for x in responses if x.status_code == 200]) == 1
        assert len([x for x in responses if x.status_code == 409]) == 19
