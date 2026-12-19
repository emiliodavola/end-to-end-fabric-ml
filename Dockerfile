FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

ARG UV_VERSION=0.13.14
ARG UV_SHA256=7102a7a85acbd33cd847451ead0b1e955ce28029e17ddb6bcc2bbc35f8fa2595
ARG MSODBCSQL18_VERSION=18.7.2.1-1

# Microsoft ODBC Driver 18 is required by pyodbc for the Fabric SQL endpoint.
# Pin the Microsoft package version; the Debian base image digest pins the rest.
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl gnupg unixodbc \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
       | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && curl -fsSL https://packages.microsoft.com/config/debian/12/prod.list \
       -o /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends \
       "msodbcsql18=${MSODBCSQL18_VERSION}" \
    && rm -rf /var/lib/apt/lists/*

# Install uv from the checksum-verified release archive for linux/amd64 (Render).
RUN curl -fsSL \
       "https://github.com/astral-sh/uv/releases/download/${UV_VERSION}/uv-x86_64-unknown-linux-gnu.tar.gz" \
       -o /tmp/uv.tar.gz \
    && echo "${UV_SHA256}  /tmp/uv.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/uv.tar.gz -C /tmp \
    && install -m 0755 /tmp/uv-x86_64-unknown-linux-gnu/uv /usr/local/bin/uv \
    && install -m 0755 /tmp/uv-x86_64-unknown-linux-gnu/uvx /usr/local/bin/uvx \
    && rm -rf /tmp/uv.tar.gz /tmp/uv-x86_64-unknown-linux-gnu \
    && uv --version \
    && useradd --create-home --uid 1000 --shell /usr/sbin/nologin appuser

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-default-groups --only-group app --no-install-project

COPY --chown=appuser:appuser app ./app
# The app-only sync skips the project install, but scripts/dashboard.py imports
# the shared package; copy it onto PYTHONPATH instead of pulling fabric-cicd in.
COPY --chown=appuser:appuser src/fabric_forecast ./src/fabric_forecast
COPY --chown=appuser:appuser scripts/dashboard.py ./scripts/dashboard.py
COPY --chown=appuser:appuser .streamlit/config.toml ./.streamlit/config.toml

USER appuser
ENV PATH="/app/.venv/bin:${PATH}" \
    PYTHONPATH="/app/src" \
    HOME="/home/appuser"

EXPOSE 8501
# Render injects PORT; default to 8501 for local runs.
# Run the bounded SQL readiness probe before Streamlit; liveness stays on /_stcore/health.
CMD ["sh", "-c", "python app/readiness.py --timeout 10 || true; exec streamlit run app/streamlit_app.py --server.port=${PORT:-8501} --server.address=0.0.0.0 --server.headless=true"]
