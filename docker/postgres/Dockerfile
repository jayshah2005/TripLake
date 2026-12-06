# PostgreSQL 17 + PostGIS 3, built on the official multi-arch postgres image.
# (The postgis/postgis image has no arm64 build, so on Apple Silicon it would run
#  under x86 emulation. Building our own keeps it native and fast.)
FROM postgres:17

RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-17-postgis-3 \
 && rm -rf /var/lib/apt/lists/*
