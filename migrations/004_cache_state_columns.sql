-- AIQG-116 — response-cache columns on the Spark-owned aiqg.event_metrics
-- hypertable (TimescaleDB, tas_events db).
--
-- Why. The gateway stamps how each request met the response cache
-- (cache_state: hit | semantic_hit | miss | bypass) and, on a hit, what the
-- vendor call would have cost (cache_saved_*). None of it was promoted, so
-- aiqg-dashboard-be's caching report and the Home Savings widget parsed
-- raw->'data' for every event in the window. Measured 2026-11-30 on EV Motors
-- (137,445 events in 7 days): QueryCachingReport 4.8 s warm and close to its
-- 10 s budget cold; Home at 7d took 15.2 s.
--
-- Additive + nullable ONLY (mirrors 001-003). NULL means what the absent
-- field means on the event: every one of these is `omitempty` in
-- tas-llm-router pkg/aiqg/events/event.go, so cache_state is absent when the
-- cache did not participate, cache_saved_* are absent on a miss or bypass,
-- and cache_similarity / cache_threshold are present only on a semantic_hit.
-- Defaulting 0 would make "saved nothing" and "no cache" indistinguishable.
--
-- INTEGER for tokens (prompt_tokens, Spark IntegerType); DOUBLE PRECISION for
-- USD and similarity (total_cost_usd, 002, 003).
--
-- aether-shared timescaledb-migrations/011_event_metrics_cache_1h.sql repeats
-- this ALTER verbatim (ADD COLUMN IF NOT EXISTS), because its rollup reads
-- these columns and the migrate Job there may run before this file is
-- applied. Whichever runs first creates them; the other is a no-op. Keep the
-- two lists identical.
--
-- Apply BEFORE the aggregator image that writes them (tas-spark-jobs 0.6.0):
-- its INSERT names these columns and fails every batch without them.
--   psql "$JDBC_URL_equivalent" -f migrations/004_cache_state_columns.sql
--
-- Rows written before this are filled by the aether-shared backfill
-- (timescaledb-migrations/backfill/011_cache_columns_backfill.sql), which is
-- not part of any automatic migration.
--
-- Contract: tas-llm-router/pkg/aiqg/events/event.go (Response cache fields,
-- json tags cache_state ... cache_threshold).
ALTER TABLE aiqg.event_metrics
  ADD COLUMN IF NOT EXISTS cache_state                    TEXT,
  ADD COLUMN IF NOT EXISTS cache_key_hash                 TEXT,
  ADD COLUMN IF NOT EXISTS cache_saved_prompt_tokens      INTEGER,
  ADD COLUMN IF NOT EXISTS cache_saved_completion_tokens  INTEGER,
  ADD COLUMN IF NOT EXISTS cache_saved_cost_usd           DOUBLE PRECISION,
  ADD COLUMN IF NOT EXISTS cache_similarity               DOUBLE PRECISION,
  ADD COLUMN IF NOT EXISTS cache_threshold                DOUBLE PRECISION;
