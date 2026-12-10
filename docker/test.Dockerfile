# An image for running slip-stream's test suite against several Postgres
# majors. The tests start their own throwaway servers, so the image only
# needs each major's server programs (/usr/lib/postgresql/<N>/bin). compose.yaml
# picks one through SLIP_STREAM_PG_BIN.
FROM rust:1.100.1-trixie

ARG PG_MAJORS="14 15 16 17 18 19"

# Postgres from the PostgreSQL project's apt repository, which carries every
# supported major. Packages must not create a cluster of their own.
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-common ca-certificates cmake \
 && /usr/share/postgresql-common/pgdg/apt.postgresql.org.sh -y \
 && sed -ri 's/^#?\s*create_main_cluster\s*=.*/create_main_cluster = false/' \
      /etc/postgresql-common/createcluster.conf \
 && apt-get install -y --no-install-recommends \
      $(for v in $PG_MAJORS; do printf 'postgresql-%s ' "$v"; done) \
 && rm -rf /var/lib/apt/lists/*

# initdb refuses to run as root. The folders below become named volumes;
# creating them here gives those volumes this user as owner.
RUN useradd --create-home --uid 1000 tester \
 && mkdir -p /home/tester/.cargo /target \
 && chown tester:tester /home/tester/.cargo /target

USER tester
ENV CARGO_HOME=/home/tester/.cargo \
    CARGO_TARGET_DIR=/target \
    PATH=/usr/local/cargo/bin:$PATH
WORKDIR /src
