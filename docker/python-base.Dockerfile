# Common base image for fog nodes, controller, loadgen and subscriber (SPEC §2).
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends iproute2 iputils-ping tcpdump \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --chmod=755 fog-entrypoint.sh /usr/local/bin/fog-entrypoint.sh
