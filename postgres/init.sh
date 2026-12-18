#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v writer_password="$DB_WRITER_PASSWORD" -v reader_password="$DB_READER_PASSWORD" -f /schema.sql
