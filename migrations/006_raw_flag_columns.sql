-- The raw.data fields aiqg-dashboard-be's Model selection Lab reads on every
-- row, as columns on the Spark-owned aiqg.event_metrics hypertable
-- (TimescaleDB, tas_events db).
--
-- Why. The Lab's live cells (BE-2) and the Phase C locale column read
-- synthetic, tools_declared, schema_requested, the locale, locale_tier and
-- pack from raw on every row of the window. raw is pglz-compressed inline and
-- touching it costs ~40 us a row: ~5.8 s per read on EV Motors' 137k events
-- (production, 2026-12-11). Read from columns, the same reads take ~0.8 s.
--
-- The definitions (over d = raw->'data') are aether-shared
-- timescaledb-migrations/016_event_raw_flag_columns.sql's, which states and
-- explains each. This aggregator computes them in its upsert from the same
-- raw it stores (jobs/aiqg_aggregator/main.py, write_batch), so the columns
-- and raw can never disagree.
--
-- aether-shared 016 repeats this ALTER verbatim (ADD COLUMN IF NOT EXISTS).
-- Whichever runs first creates the columns; the other is a no-op. Keep the
-- two identical (tests/test_aiqg_schema.py checks).
--
-- Apply BEFORE the aggregator image that writes them (tas-spark-jobs 0.8.0):
-- its INSERT names the columns and fails every batch without them.
--   psql "$JDBC_URL_equivalent" -f migrations/006_raw_flag_columns.sql
--
-- Rows written before this read false / NULL until the aether-shared
-- backfill (timescaledb-migrations/backfill/016_raw_flag_backfill.sql) fills
-- them; the dashboard reads raw until that script records its marker.
SET lock_timeout = '10s';

ALTER TABLE aiqg.event_metrics
  ADD COLUMN IF NOT EXISTS synthetic        BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS tools_declared   BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS schema_requested BOOLEAN NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS locale           TEXT,
  ADD COLUMN IF NOT EXISTS locale_tier      TEXT,
  ADD COLUMN IF NOT EXISTS pack             TEXT;

RESET lock_timeout;
