# Image for the inspection-batch online-merge topology.
#
# Build context is the inspection-merge/ directory (see
# docker-compose.yml which sets `context: ..` and this dockerfile).
# The plugin and all tools are stdlib/Datasette code copied from the
# task package; Datasette 1.0a47 (the exact release the plugin was
# developed and verified against) is installed from the configured
# package mirror.
FROM python:3.11-slim

ARG PIP_INDEX_URL=http://172.17.0.1:18796/pypi/simple/
ARG PIP_TRUSTED_HOST=172.17.0.1

ENV PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_INDEX_URL=${PIP_INDEX_URL} \
    PIP_TRUSTED_HOST=${PIP_TRUSTED_HOST} \
    LANG=C.UTF-8

WORKDIR /app

# Datasette runtime (the plugin imports datasette.hookimpl / Response).
RUN pip install --no-cache-dir "datasette==1.0a47"

# Task package: plugin + stdlib-only tools.
COPY plugin /app/inspection-merge/plugin
COPY tools /app/inspection-merge/tools
COPY deploy/entrypoint-datasette.sh /app/inspection-merge/deploy/entrypoint-datasette.sh
RUN chmod +x /app/inspection-merge/deploy/entrypoint-datasette.sh

# The same image runs four roles via compose `command`/`entrypoint`:
#   north-ds / south-ds -> entrypoint-datasette.sh (seed + datasette serve)
#   router               -> tools/router_proxy.py
#   supervisor           -> tools/migration_supervisor.py
#   station clients      -> tools/station_client.py
EXPOSE 8001 8080 8081 9090
