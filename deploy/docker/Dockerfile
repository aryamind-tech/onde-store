# Copyright (c) 2026 Aryamind SARL. All rights reserved.
#
# Onde Store Docker image (08.01 Phase 2). Single image — no per-adapter
# variants (Store does not embed input adapters; it is consumed via gRPC).
# Multi-region and clustering are runtime configuration, not build-time
# selection.

FROM eclipse-temurin:21-jre-jammy AS runtime

LABEL org.opencontainers.image.source="https://github.com/aryamind-private/onde-store"
LABEL org.opencontainers.image.licenses="Proprietary"
LABEL org.opencontainers.image.title="Onde Store"
LABEL org.opencontainers.image.description="Producer-owned verifiable event store"

WORKDIR /opt/onde-store

# The store-server jar's manifest sets Class-Path: lib/<dep>.jar... via
# maven-jar-plugin + maven-dependency-plugin (mirroring the witness-server
# layout). `java -jar store-server.jar` resolves every transitive dep at
# runtime. v0.2.0 may swap this for a shaded uber-jar.
COPY store-server/target/store-server-*.jar ./store-server.jar
COPY store-server/target/lib ./lib
COPY deploy/docker/entrypoint.sh ./entrypoint.sh
RUN chmod +x entrypoint.sh

# 7000 — gRPC client + replication; 9090 — Prometheus scrape
EXPOSE 7000 9090

ENTRYPOINT ["./entrypoint.sh"]
