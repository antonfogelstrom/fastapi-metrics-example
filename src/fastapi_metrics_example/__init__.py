import asyncio
import os
import time

import httpx2
import uvicorn
from fastapi import FastAPI, Request, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)


def parse_resources(spec: str) -> dict[str, str]:
    """Parse "name=url,name=url" into {name: url}.

    Split on the first "=" only, since URLs may have "=" in their query string.
    """
    resources = {}
    for entry in spec.split(","):
        if not entry.strip():
            continue
        name, sep, url = entry.partition("=")
        if not sep or not name.strip() or not url.strip():
            raise ValueError(f"EXTERNAL_RESOURCES entry must be name=url, got {entry!r}")
        resources[name.strip()] = url.strip()
    return resources


EXTERNAL_RESOURCES = parse_resources(
    os.environ.get("EXTERNAL_RESOURCES", "example=https://example.com,example2=https://example.com")
)
EXTERNAL_RESOURCE_TIMEOUT_SECONDS = 2.0

REQUESTS = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "path", "status"],
)
LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "path"],
)
# Labelled by the configured name, not the URL: names stay stable when a URL
# changes, and URLs can carry credentials in their query string.
EXTERNAL_RESOURCE_HEALTHY = Gauge(
    "external_resource_healthy",
    "1 if the external resource answered with a successful response, else 0",
    ["resource"],
)


async def check_external_resource(client: httpx2.AsyncClient, url: str) -> float:
    # httpx2 raises on connection errors and timeouts, but returns 4xx/5xx as
    # ordinary responses, so check the status explicitly. Catch everything: an
    # exception here would fail the whole /metrics scrape.
    try:
        response = await client.get(url)
    except Exception:
        return 0.0
    return 1.0 if response.is_success else 0.0


app = FastAPI()


@app.middleware("http")
async def track_metrics(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    # Label with the route template (e.g. /items/{item_id}) rather than the raw
    # URL, so label cardinality stays bounded.
    route = request.scope.get("route")
    path = getattr(route, "path", "unmatched")
    if path != "/metrics":
        LATENCY.labels(request.method, path).observe(time.perf_counter() - start)
        REQUESTS.labels(request.method, path, response.status_code).inc()
    return response


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    # Checked on each scrape, so the values are always current. The checks run
    # concurrently, so a scrape takes about as long as the slowest check rather
    # than the sum of them, and stays under Prometheus's scrape timeout.
    async with httpx2.AsyncClient(
        timeout=EXTERNAL_RESOURCE_TIMEOUT_SECONDS, follow_redirects=True
    ) as client:
        results = await asyncio.gather(
            *(check_external_resource(client, url) for url in EXTERNAL_RESOURCES.values())
        )
    for name, value in zip(EXTERNAL_RESOURCES, results):
        EXTERNAL_RESOURCE_HEALTHY.labels(name).set(value)
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/")
async def root():
    return {"message": "Hello World"}


@app.get("/items/{item_id}")
async def read_item(item_id: int):
    return {"item_id": item_id}


def main() -> None:
    uvicorn.run(app, host="0.0.0.0", port=8000)
