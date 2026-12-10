# syntax=docker/dockerfile:1
# qaechi-batch image: the batch coordinator: HTTP API, publishing, results, timeouts and reports.
#
# Releases are built from the PyPI package of the same version and published as
# ghcr.io/qaechi/batch by .github/workflows/image.yml:
#   docker build --build-arg VERSION=1.2.3 -t qaechi-batch .
# Without VERSION this checkout is installed instead (CI and local development):
#   docker build -t qaechi-batch .
#   docker run -p 127.0.0.1:3200:3200 --env-file .env qaechi-batch
#
# The base image is pinned by digest and Dependabot proposes new ones. A released version is
# rebuilt on a newer base as the next revision (for example 1.2.3-r2), see image.yml.
FROM python:3.16.0a2-slim@sha256:62de2628c6fb67671f1c6753e2227b2d65f0eef87bb59f14e09257acd44390c6

LABEL org.opencontainers.image.source="https://github.com/qaechi/qaechi-batch" \
      org.opencontainers.image.licenses="Apache-2.0"

ARG VERSION=
# `all`: the server, S3 manifests and reports, and OpenTelemetry metrics.
ARG EXTRAS=all
# Debian security updates first: the base image can lag behind them by days.
# Installers are removed at the end: the service never installs anything at runtime, and pip
# vendors an old copy of setuptools' pkg_resources that scanners report.
# The checkout is mounted only for this step (read-write, changes are thrown away), so source
# builds leave nothing of it in the image.
RUN --mount=type=bind,target=/src,rw \
    apt-get update && apt-get upgrade -y --no-install-recommends \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir --upgrade pip \
 && if [ -n "$VERSION" ]; then spec="qaechi-batch[${EXTRAS}]==${VERSION}"; else spec="/src[${EXTRAS}]"; fi \
 && pip install --no-cache-dir "$spec" \
 && python -m pip uninstall -y setuptools wheel pip \
 && useradd --create-home --uid 10001 qaechi \
 && mkdir /home/qaechi/reports && chown qaechi:qaechi /home/qaechi/reports
USER qaechi
WORKDIR /home/qaechi
EXPOSE 3200
HEALTHCHECK --interval=10s --timeout=3s --retries=12 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:3200/health')"
# 0.0.0.0 inside the container only. Publish the port on loopback or an internal network.
CMD ["qaechi-batch", "serve", "--host", "0.0.0.0", "--port", "3200"]
