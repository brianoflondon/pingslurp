# python:3.11 is the full Debian image: compilers, headers, and about 1 GB
# before this app is installed. The runtime only needs the slim interpreter.
# Native dependencies, including pymssql, install from wheels. The pymssql
# wheel bundles FreeTDS, so freetds-dev is not required. uv stays in the
# builder stage and is not copied into the image that gets published.

FROM python:3.11-slim-bookworm AS builder

COPY --from=ghcr.io/astral-sh/uv:0.13.8 /uv /bin/uv

ENV UV_LINK_MODE=copy \
    UV_NO_CACHE=1 \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project --python-preference only-system

# Keep the src layout. Copying src/ onto /app makes uv look for
# /app/src/pingslurp, so the pingslurper script is installed but
# `import pingslurp` fails. README.md is required to build the wheel.
# --no-editable installs the package into site-packages, so the runtime
# stage only needs the virtualenv.
COPY README.md LICENSE ./
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable --python-preference only-system \
    && find /app/.venv -depth -type d -name __pycache__ -exec rm -rf {} +

FROM python:3.11-slim-bookworm

COPY --from=builder /app/.venv /app/.venv

ENV PATH="/app/.venv/bin:${PATH}" \
    VIRTUAL_ENV=/app/.venv \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN pingslurper --help && python -c "import pymssql, nectar, pymongo"
