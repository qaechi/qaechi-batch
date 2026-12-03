# The coordinator, built from this checkout. qaechi-stack builds its image from the PyPI release
# instead (images/batch), with pinned versions and a vulnerability scan.
#   docker build -t qaechi-batch .
#   docker run -p 127.0.0.1:3200:3200 --env-file .env qaechi-batch
FROM python:3.13-slim

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY qaechi ./qaechi
# server: the API and loops; s3: manifests and reports in S3 or MinIO; otel: metrics over OTLP.
ARG EXTRAS=server,s3,otel
RUN pip install --no-cache-dir ".[${EXTRAS}]" \
 && useradd --create-home --uid 10001 qaechi
USER qaechi
WORKDIR /home/qaechi

EXPOSE 3200
# 0.0.0.0 is needed inside the container. Publish the port on loopback or an internal network only.
CMD ["qaechi-batch", "serve", "--host", "0.0.0.0", "--port", "3200"]
