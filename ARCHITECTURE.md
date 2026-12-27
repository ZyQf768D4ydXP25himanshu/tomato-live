# Architecture
FastAPI -> Async Dispatch Worker -> PostgreSQL (orders, actors, dispatch_offers, order_events, processed_webhooks) + Redis GEO (5s pings, 60s offline).

- Double assignment: SELECT FOR UPDATE + dispatch_epoch.
- Late accept after 30s timeout: expired offer rejected.
- Location scale: Redis GEO in-memory writes.
