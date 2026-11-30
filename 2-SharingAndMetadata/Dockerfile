FROM python:3.12-slim
WORKDIR /app
COPY 2-SharingAndMetadata/backend ./backend
ENV PYTHONUNBUFFERED=1 METADATA_HTTP_ADDR=0.0.0.0:8080 METADATA_RAFT_ADDR=0.0.0.0:9090 METADATA_DATA_DIR=/data
EXPOSE 8080 9090
CMD ["python", "-m", "backend.cmd.metadata"]
