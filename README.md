# User Journey Logs (FastAPI)

Given a user uuid: fetch `createdOn` from `{BASE_URL}/v2.0/users/{uuid}` (→ UTC), scan the
parquet logs in S3 for that uuid from `createdOn` to `createdOn + window`, and build a
per-service timeline.

## Run
    python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
    cp .env.example .env   # set BASE_URL, ACCESS_TOKEN, COMPONENTS
    .venv/bin/uvicorn app.main:app --reload

AWS credentials come from the default chain (env vars / `AWS_PROFILE`).

## API
- `GET /api/users/{uuid}/timeline?window_hours=24` → services with start/end, duration, log/error counts, per-pod spans
- `GET /api/users/{uuid}/services/{service}/logs?pod=&offset=0&limit=1000` → full logs of that service for the uuid

Downloads: with `CACHE_DIR=.cache` in `.env`, S3 files are kept on disk and reused across requests and restarts (each file is downloaded once, even for concurrent users). With `CACHE_DIR=` empty, they go to a per-request system temp dir that is deleted when the request finishes. Parsed results are also cached in memory for `RESULT_TTL_SECONDS`.
Interactive docs: http://localhost:8000/docs
