FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

ARG UV_VERSION=0.13.14

# Microsoft ODBC Driver 18 is required by pyodbc for the Fabric SQL endpoint.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl gnupg unixodbc \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
       | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && curl -fsSL https://packages.microsoft.com/config/debian/12/prod.list \
       -o /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir "uv==${UV_VERSION}" \
    && useradd --create-home --uid 1000 --shell /usr/sbin/nologin appuser

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-default-groups --only-group app --no-install-project

COPY --chown=appuser:appuser app ./app
COPY --chown=appuser:appuser scripts/dashboard.py ./scripts/dashboard.py
COPY --chown=appuser:appuser .streamlit/config.toml ./.streamlit/config.toml

USER appuser
ENV PATH="/app/.venv/bin:${PATH}" \
    HOME="/home/appuser"

EXPOSE 8501
# Render injects PORT; default to 8501 for local runs.
# Run the bounded SQL readiness probe before Streamlit; liveness stays on /_stcore/health.
CMD ["sh", "-c", "python app/readiness.py --timeout 10 || true; exec streamlit run app/streamlit_app.py --server.port=${PORT:-8501} --server.address=0.0.0.0 --server.headless=true"]
