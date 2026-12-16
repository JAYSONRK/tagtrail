FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md LICENSE NOTICE ./
COPY src ./src
# /app/data holds the disk buffer (store-and-forward queue); mount a volume there.
RUN pip install . && useradd --create-home --uid 10001 tagtrail \
    && mkdir -p /app/data && chown tagtrail /app/data

USER tagtrail

# The collector by default. Override the command to run the simulator instead.
CMD ["python", "-m", "tagtrail.collector", "--config", "/config/tags.yaml"]
