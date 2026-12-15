FROM python:3.12-slim-bookworm
RUN pip install --no-cache-dir uv==0.11.1
WORKDIR /srv
COPY backend backend
COPY contracts contracts
RUN --mount=type=cache,target=/root/.cache/uv uv sync --project backend --frozen --no-dev
ENV PYTHONPATH=/srv/backend:/plugin PYTHONDONTWRITEBYTECODE=1
WORKDIR /unit
ENTRYPOINT ["/srv/backend/.venv/bin/python", "/plugin/launch.py"]
