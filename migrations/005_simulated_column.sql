-- Simulated traffic as a first-class column on the Spark-owned
-- aiqg.event_metrics hypertable (TimescaleDB, tas_events db).
--
-- Why. aiqg-dashboard-be separates Simulate volume's modelled traffic from
-- real traffic in every live figure (routing gates, Lab > Model selection,
-- the vendor feed, workload classes, the Traffic Explorer filter). The only
-- mark was raw->'data'->>'simulated', so each of those reads detoasted `raw`
-- on every row of the window just to drop most of them: measured 2026-12-10
-- on EV Motors (136,710 simulated of 140,974 events), ~5 s warm per read on
-- production.
--
-- The definition is exactly that stamp: simulated = (raw->'data'->>'simulated'
-- = 'true'). This aggregator computes it in its upsert from the same raw it
-- stores (jobs/aiqg_aggregator/main.py, write_batch), so the column and the
-- raw can never disagree. The gateway does not stamp the field today, so every
-- row Spark writes is false; the simulator writes its own rows straight into
-- the hypertable with true.
--
-- NOT NULL DEFAULT false, unlike 001-004's nullable columns: there is no
-- "unknown" here (an event without the stamp is not simulated), and a constant
-- default is metadata-only, so the ALTER rewrites no chunk.
--
-- aether-shared timescaledb-migrations/015_event_simulated_column.sql repeats
-- this ALTER verbatim (ADD COLUMN IF NOT EXISTS) and adds the same column to
-- aiqg.tool_call_events. Whichever runs first creates it; the other is a
-- no-op. Keep the two identical (tests/test_aiqg_schema.py checks).
--
-- Apply BEFORE the aggregator image that writes it (tas-spark-jobs 0.7.0):
-- its INSERT names the column and fails every batch without it.
--   psql "$JDBC_URL_equivalent" -f migrations/005_simulated_column.sql
--
-- Rows written before this read false until the aether-shared backfill
-- (timescaledb-migrations/backfill/015_simulated_backfill.sql) fills them;
-- nothing reads the column until that script records its marker.
SET lock_timeout = '10s';

ALTER TABLE aiqg.event_metrics
  ADD COLUMN IF NOT EXISTS simulated BOOLEAN NOT NULL DEFAULT false;

RESET lock_timeout;
