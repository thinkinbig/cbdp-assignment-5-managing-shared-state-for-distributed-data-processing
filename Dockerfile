FROM ubuntu:22.04 AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential ca-certificates cmake git libcurl4-openssl-dev libssl-dev pkg-config uuid-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

RUN cmake -S . -B docker-build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build docker-build -j --target coordinator worker

FROM ubuntu:22.04 AS base

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libcurl4 libssl3 libuuid1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /cbdp
ENV CBDP_PORT=4242

FROM base AS coordinator

COPY --from=builder /src/docker-build/coordinator .
COPY coordinator-entrypoint.sh .
RUN chmod +x coordinator-entrypoint.sh
ENTRYPOINT ["./coordinator-entrypoint.sh"]

FROM base AS worker

ENV CBDP_COORDINATOR=coordinator
COPY --from=builder /src/docker-build/worker .
COPY worker-entrypoint.sh .
RUN chmod +x worker-entrypoint.sh
ENTRYPOINT ["./worker-entrypoint.sh"]
