# One node of the service. The image is the Python 3.10 runtime and the source of this repository: nothing is installed with pip, because the
# service uses the Python standard library only. See docs/operations.md.
FROM python:3.10-slim

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY src ./src

# 7000 peers (TCP), 5353 DNS (UDP and TCP), 8800 administration (HTTP). Run it with --user and a volume on /data.
EXPOSE 7000/tcp 5353/udp 5353/tcp 8800/tcp

ENTRYPOINT ["python", "-m", "p18.adapters.server"]
