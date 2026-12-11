FROM python:3.13-alpine

LABEL org.opencontainers.image.title="openface-seeder-status" \
      org.opencontainers.image.description="Live status page for an OpenFace seeder node" \
      org.opencontainers.image.source="https://github.com/joeglenn/openface-seeder-status" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.authors="Joe Glenn"

WORKDIR /app
COPY openface_seeder_status.py ./
COPY static ./static

ENV OFS_BIND=0.0.0.0 \
    OFS_PORT=8642 \
    OFS_STATE_DIR=/state \
    PYTHONUNBUFFERED=1

VOLUME ["/state"]
EXPOSE 8642

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
  CMD wget -qO- "http://127.0.0.1:${OFS_PORT}/healthz" >/dev/null || exit 1

ENTRYPOINT ["python3", "/app/openface_seeder_status.py"]
