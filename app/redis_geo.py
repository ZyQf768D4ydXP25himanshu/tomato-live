import json, math, time
import redis.asyncio as redis
from app.config import settings

r = redis.from_url(settings.REDIS_URL, decode_responses=True)

GEO_KEY = "riders:geo"
QUEUE_KEY = "dispatch:queue"

def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    R = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R * math.asin(math.sqrt(a))

async def update_rider_location(rider_id: str, lat: float, lng: float):
    now = int(time.time())
    pipe = r.pipeline()
    pipe.geoadd(GEO_KEY, (lng, lat, rider_id))
    pipe.set(f"rider:hb:{rider_id}", str(now), ex=settings.RIDER_OFFLINE_SECONDS)
    pipe.set(f"rider:pos:{rider_id}", json.dumps({"lat": lat, "lng": lng, "ts": now}))
    await pipe.execute()

async def find_nearest_riders(lat: float, lng: float, radius_km: float, count: int = 10) -> list[str]:
    candidates = await r.geosearch(
        GEO_KEY, longitude=lng, latitude=lat, radius=radius_km, unit="km", sort="ASC", count=count
    )
    alive: list[str] = []
    for rider_id in candidates:
        if await r.exists(f"rider:hb:{rider_id}"):
            alive.append(rider_id)
        else:
            await r.zrem(GEO_KEY, rider_id)
    return alive

async def enqueue_dispatch(order_id: str):
    await r.lpush(QUEUE_KEY, order_id)

async def publish_order_event(order_id: str, seq: int, event_type: str, payload: dict):
    frame = json.dumps({"seq": seq, "type": event_type, "data": payload})
    await r.publish(f"order:{order_id}:events", frame)

async def compute_surge(lat: float, lng: float) -> float:
    nearby = await find_nearest_riders(lat, lng, settings.DISPATCH_RADIUS_KM, count=50)
    pending = await r.llen(QUEUE_KEY)
    ratio = (pending + 1) / max(len(nearby), 1)
    return round(min(2.5, max(1.0, 0.85 + ratio * 0.25)), 2)

async def check_rate_limit(key: str) -> bool:
    bucket = f"rl:{key}:{int(time.time()) // 60}"
    cnt = await r.incr(bucket)
    if cnt == 1:
        await r.expire(bucket, 65)
    return cnt <= settings.RATE_LIMIT_PER_MIN
