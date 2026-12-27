# Tomato Live
Live: https://tomato-live-lf6f.onrender.com
Docs: https://tomato-live-lf6f.onrender.com/docs
Health: https://tomato-live-lf6f.onrender.com/healthz

## Setup
Copy .env.example to .env, run docker compose up --build -d, apply db/init_schema.sql, run python -m pytest -v tests/test_tomato_qa.py.

## Test Hook
POST /api/eval/actors (ENABLE_EVAL_HOOKS=true) returns seeded riders, restaurants, customers, and JWTs.

## Status
M1-M7 implemented; webhook HMAC/replay and dispatch race tests passing.

## AI Usage Log
Used AI assistance for scaffolding, Render deployment debugging, UTF-8 BOM fix, and docs.
