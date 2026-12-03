# Build context is the repository root:
#   docker build -f deploy/kind/Dockerfile -t deferd-e2e:dev .
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /build
COPY pyproject.toml README.md ./
COPY src ./src
# uvicorn serves the app container (web.py) and the sink; httpx comes with lightkube; the load
# generator uses aiohttp.
RUN pip install --no-cache-dir ".[kubernetes,redis]" "uvicorn==0.32.1" "httpx>=0.27" "aiohttp>=3.9" "py-spy==0.4.0"

WORKDIR /app
COPY deploy/kind/e2eapp ./e2eapp

EXPOSE 7946 9090 8080
