FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY pyproject.toml README.md LICENSE NOTICE ./
COPY src ./src
RUN pip install . && useradd --create-home --uid 10001 tagtrail

USER tagtrail

# The collector by default. Override the command to run the simulator instead.
CMD ["python", "-m", "tagtrail.collector", "--config", "/config/tags.yaml"]
