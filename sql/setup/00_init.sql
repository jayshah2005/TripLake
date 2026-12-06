-- =============================================================================
-- Database setup: PostGIS and the three schemas (PostgreSQL)
-- =============================================================================
-- Run with:   psql postgresql://triplake:triplake@localhost:5432/triplake -f sql/setup/00_init.sql
-- Tested by:  tests/test_db_setup.py
--
--   staging  the lake's gold tables, COPY-loaded as they are
--   dw       the star schema (Q1-Q6)
--   app      trip documents (JSONB) and their geography (PostGIS) (Q7-Q9)
--
-- Idempotent (IF NOT EXISTS throughout): a second run changes nothing, so the same script
-- sets up an empty container after `docker compose down -v` and is harmless on one that
-- is already set up.
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS postgis;

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS app;
COMMENT ON SCHEMA staging IS 'Gold Parquet tables COPY-loaded as-is; input to the dw load SQL';
COMMENT ON SCHEMA dw IS 'Star schema: trip and harsh-event facts plus conformed dimensions';
COMMENT ON SCHEMA app IS 'Application schema for trip documents and geo';

