# CTMS producer worker. Configure with CTMS_* environment variables; see README "Deploy a producer worker".
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
RUN useradd --system --uid 10001 --home-dir /nonexistent --shell /usr/sbin/nologin ctms
WORKDIR /opt/ctms
COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY ctms_producer/ ctms_producer/
COPY spec/topics.json spec/topics.json

USER 10001
# SIGTERM stops at the next chunk boundary. Give the stop timeout room for one chunk (for example 60 s).
STOPSIGNAL SIGTERM
ENTRYPOINT ["python", "-m", "ctms_producer.service", "--env"]
