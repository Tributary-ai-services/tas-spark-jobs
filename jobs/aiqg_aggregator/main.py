"""
AIQG Aggregator — Spark Structured Streaming job.

Reads CloudEvents from the tas.aiqg.events.v1 Kafka topic and runs three
streaming queries over it:

- com.tas.aiqg.response.v1 -> upserts scalar metrics into the
  aiqg.event_metrics hypertable in TimescaleDB.
- com.tas.aiqg.tool_call.v1 -> aiqg.tool_call_events, merging the proxy's
  and the gateway's sighting of one call into one row (tool_calls.py).
- com.tas.aiqg.tool_catalogue.v1 (proxy) and the tools_offered list on
  com.tas.aiqg.response.v1 (gateway) -> aiqg.tool_catalogue, one row per
  offered tool per hour (tool_catalogue.py).

The continuous aggregates are computed in-database by TimescaleDB policies.

Why a separate job from events_aggregator:
- AIQG envelopes use a rich nested data{} payload (CLEAR scores,
  token_accounting, event_timestamps) that doesn't fit the generic
  CE extension shape that public.events expects.
- Independent failure domain — an AIQG schema bug must not stall the
  generic activity/compliance pipeline.
- Independent consumer group + checkpoint so back-pressure tuning
  can diverge without coupling.

Consumer groups: spark-aiqg-aggregator (responses),
spark-aiqg-aggregator-tool-calls (tool calls) and
spark-aiqg-aggregator-tool-catalogue (catalogue). Each query has its own group
and checkpoint, so their offsets advance independently. A failure in any
query stops the job (awaitAnyTermination) so it restarts loudly rather than
losing rows silently; aiqg.tool_call_events and aiqg.tool_catalogue
(aether-shared migration 009) must therefore exist before this version deploys.

Why the catalogue is its own query and not folded into the response query,
although the gateway half of it rides on response events:
- The response query's projection to event_metrics stays byte-for-byte as it
  was. Exploding tools_offered inside write_batch would put a second table
  write into the transaction that event_metrics depends on, and make a
  catalogue problem replay event_metrics batches.
- The proxy half (tool_catalogue.v1) is not a response event at all, so a
  fold-in would split one table's writer across two queries. One query per
  target table keeps each table's ordering, dedupe and checkpoint in one place.
- The cost is one more Kafka consumer over the same topic, which at this
  topic's volume is negligible. Stop-on-failure is unchanged: the job still
  waits on any query.
"""

import os

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from schema import AIQG_RESPONSE_ENVELOPE
from tool_calls import apply_batch as apply_tool_call_batch
from tool_calls import parse_tool_call_envelopes
from tool_catalogue import apply_batch as apply_tool_catalogue_batch
from tool_catalogue import parse_tool_catalogue_envelopes

# Canonical UUID text, case-insensitive (used with ~*). event_metrics.token_id
# is UUID; a value that is not one is stored NULL instead of failing the batch.
UUID_RE = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"


def get_env(key: str, default: str = "") -> str:
    return os.environ.get(key, default)


def create_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("tas-aiqg-aggregator")
        .config("spark.sql.streaming.checkpointLocation",
                get_env("CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/aiqg-aggregator"))
        .config("spark.hadoop.fs.s3a.endpoint", get_env("MINIO_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", get_env("MINIO_ACCESS_KEY", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key", get_env("MINIO_SECRET_KEY", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


def read_kafka(spark: SparkSession, group_id: str = "spark-aiqg-aggregator") -> DataFrame:
    """Subscribe to the AIQG events topic.

    AIQG_TOPIC defaults to the v1 topic. The schema is versioned in the
    topic name (tas.aiqg.events.v1) so a breaking change spawns v2
    rather than overloading this subscriber.
    """
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", get_env("KAFKA_BOOTSTRAP", "localhost:9092"))
        .option("subscribe", get_env("AIQG_TOPIC", "tas.aiqg.events.v1"))
        .option("startingOffsets", get_env("STARTING_OFFSETS", "latest"))
        .option("kafka.group.id", group_id)
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_response_envelopes(kafka_df: DataFrame) -> DataFrame:
    """Parse the CE envelope and project the columns aiqg.event_metrics expects.

    Filter to com.tas.aiqg.response.v1 — the paired request envelope on
    the same topic is dropped. The emitter denormalizes the slicing
    dimensions (vendor / model / workflow / source_app) + the agent_context
    identity block onto the response envelope, so we read them directly
    here without a stateful join.
    """
    return (
        kafka_df
        .select(
            F.col("timestamp").alias("kafka_ts"),
            F.from_json(F.col("value").cast("string"), AIQG_RESPONSE_ENVELOPE).alias("ce"),
            F.col("value").cast("string").alias("raw_json"),
        )
        .filter(F.col("ce.specversion") == "1.0")
        .filter(F.col("ce.type") == "com.tas.aiqg.response.v1")
        # Drop messages that didn't carry a tenant_id or response_event_id —
        # those are the primary-key columns and a NULL would fail the
        # INSERT. Logs the count via metrics on the driver.
        .filter(F.col("ce.data.tenant_id").isNotNull())
        .filter(F.col("ce.data.response_event_id").isNotNull())
        .select(
            F.coalesce(F.col("ce.time"), F.col("kafka_ts")).alias("time"),
            F.col("ce.data.tenant_id").alias("tenant_id"),
            F.col("ce.data.aiqg_account_id").alias("aiqg_account_id"),
            # Plan #22 P1: authenticated "who" (event_metrics.token_id /
            # owner_sub, TimescaleDB migration 007). Kept apart from
            # agent_context.user_id, which the caller asserts.
            F.col("ce.data.tas_auth_token_id").alias("token_id"),
            F.col("ce.data.token_owner_sub").alias("owner_sub"),
            F.col("ce.data.vendor").alias("vendor"),
            F.col("ce.data.model").alias("model"),
            F.col("ce.data.workflow").alias("workflow"),
            F.col("ce.data.source_app").alias("source_app"),
            # Classification drift (Axis-1, Plan #8) — declared vs inferred
            # workflow; NULL when no declared signal.
            F.col("ce.data.workflow_declared").alias("workflow_declared"),
            F.col("ce.data.workflow_declared_op").alias("workflow_declared_op"),
            F.col("ce.data.workflow_inferred").alias("workflow_inferred"),
            F.col("ce.data.workflow_drift").alias("workflow_drift"),
            F.col("ce.data.otel_map_version").alias("otel_map_version"),
            F.col("ce.data.experiment_id").alias("experiment_id"),
            F.col("ce.data.experiment_variant").alias("experiment_variant"),
            F.col("ce.data.status").alias("status"),
            F.col("ce.data.http_status").alias("http_status"),
            F.col("ce.data.finish_reason").alias("finish_reason"),
            F.col("ce.data.clear_scores.composite").alias("clear_composite"),
            F.col("ce.data.clear_scores.cost").alias("clear_cost"),
            F.col("ce.data.clear_scores.latency").alias("clear_latency"),
            F.col("ce.data.clear_scores.efficacy").alias("clear_efficacy"),
            F.col("ce.data.clear_scores.assurance").alias("clear_assurance"),
            F.col("ce.data.clear_scores.reliability").alias("clear_reliability"),
            F.col("ce.data.event_timestamps.end_to_end_ms").cast("int").alias("end_to_end_ms"),
            F.col("ce.data.token_accounting.prompt_tokens").alias("prompt_tokens"),
            F.col("ce.data.token_accounting.completion_tokens").alias("completion_tokens"),
            F.col("ce.data.token_accounting.total_tokens").alias("total_tokens"),
            F.col("ce.data.token_accounting.total_cost_usd").alias("total_cost_usd"),
            # Cache-aware cost (AIQG-47). NULL when the vendor reported no
            # cache tokens; readers use COALESCE(cache_aware_total_cost_usd,
            # total_cost_usd).
            F.col("ce.data.token_accounting.model_pricing_version")
                .alias("model_pricing_version"),
            F.col("ce.data.token_accounting.cache_creation_tokens")
                .alias("cache_creation_tokens"),
            F.col("ce.data.token_accounting.cache_read_tokens")
                .alias("cache_read_tokens"),
            F.col("ce.data.token_accounting.cache_creation_cost_usd")
                .alias("cache_creation_cost_usd"),
            F.col("ce.data.token_accounting.cache_read_cost_usd")
                .alias("cache_read_cost_usd"),
            F.col("ce.data.token_accounting.cache_aware_total_cost_usd")
                .alias("cache_aware_total_cost_usd"),
            # CLEAR v0.2 cost decomposition (Contract v1, projected basis,
            # AIQG-3). NULL on unpriced traffic and on any request the gateway
            # didn't decompose; reduction_mode is the discriminator the
            # projected-savings queries filter on.
            F.col("ce.data.token_accounting.reduction_mode").alias("reduction_mode"),
            F.col("ce.data.token_accounting.projected_direct_payload_waste_usd")
                .alias("projected_direct_payload_waste_usd"),
            F.col("ce.data.token_accounting.projected_reduction_relevance_usd")
                .alias("projected_reduction_relevance_usd"),
            F.col("ce.data.token_accounting.projected_reduction_slm_usd")
                .alias("projected_reduction_slm_usd"),
            F.col("ce.data.token_accounting.projected_reduction_combined_usd")
                .alias("projected_reduction_combined_usd"),
            F.col("ce.data.token_accounting.induced_output_waste_estimated_usd")
                .alias("induced_output_waste_estimated_usd"),
            F.col("ce.data.token_accounting.genuine_post_model_waste_usd")
                .alias("genuine_post_model_waste_usd"),
            F.col("ce.data.token_accounting.context_efficiency_ratio")
                .alias("context_efficiency_ratio"),
            # Response cache (AIQG-116, migration 004). Top-level on data.
            # NULL cache_state = the cache did not participate; the
            # dashboard's caching report and event_metrics_cache_1h read
            # these columns instead of parsing raw on every row.
            F.col("ce.data.cache_state").alias("cache_state"),
            F.col("ce.data.cache_key_hash").alias("cache_key_hash"),
            F.col("ce.data.cache_saved_prompt_tokens").alias("cache_saved_prompt_tokens"),
            F.col("ce.data.cache_saved_completion_tokens").alias("cache_saved_completion_tokens"),
            F.col("ce.data.cache_saved_cost_usd").alias("cache_saved_cost_usd"),
            F.col("ce.data.cache_similarity").alias("cache_similarity"),
            F.col("ce.data.cache_threshold").alias("cache_threshold"),
            F.col("ce.data.assurance.inbound_count").alias("assurance_inbound_count"),
            F.col("ce.data.assurance.outbound_count").alias("assurance_outbound_count"),
            F.col("ce.data.assurance.nist_secure_resilient").alias("nist_secure_resilient"),
            F.col("ce.data.assurance.nist_privacy_enhanced").alias("nist_privacy_enhanced"),
            F.col("ce.data.assurance.nist_valid_reliable").alias("nist_valid_reliable"),
            F.col("ce.data.assurance.nist_safe").alias("nist_safe"),
            F.col("ce.data.response_event_id").alias("response_event_id"),
            F.col("ce.data.request_event_id").alias("request_event_id"),
            # Self-asserted identity attribution (NULL when unattributed) —
            # powers the per-agent / per-flow rollups behind /metrics/agents
            # and /flows.
            F.col("ce.data.agent_context.agent_id").alias("agent_id"),
            F.col("ce.data.agent_context.agent_name").alias("agent_name"),
            F.col("ce.data.agent_context.user_id").alias("user_id"),
            F.col("ce.data.agent_context.conversation_id").alias("conversation_id"),
            F.col("ce.data.agent_context.flow_id").alias("flow_id"),
            F.col("ce.data.agent_context.principal_id").alias("principal_id"),
            F.col("ce.data.agent_context.client_ip").alias("client_ip"),
            F.col("ce.data.agent_context.identity_source").alias("identity_source"),
            F.col("ce.data.agent_context.step_id").alias("step_id"),
            F.col("ce.data.agent_context.parent_step_id").alias("parent_step_id"),
            F.col("ce.data.agent_context.flow_step_seq").alias("flow_step_seq"),
            # Attribution drift (Axis-1, Plan #8) — declared agent vs inferred
            # surrogate; NULL when no declared agent.
            F.col("ce.data.agent_context.agent_declared").alias("agent_declared"),
            F.col("ce.data.agent_context.agent_inferred").alias("agent_inferred"),
            F.col("ce.data.agent_context.agent_drift").alias("agent_drift"),
            F.col("ce.data.agent_context.drift_source").alias("drift_source"),
            # Tag findings as raw JSON string — the typed schema can't
            # express a map with arbitrary string keys cleanly, so we
            # extract the sub-object as JSON via path query and cast
            # to JSONB in the upsert SQL. NULL when no matchers fired.
            F.get_json_object(F.col("raw_json"), "$.data.assurance.tag_findings").alias("tags"),
            F.col("raw_json").alias("raw"),
        )
        .withWatermark("time", "2 minutes")
    )


def _jdbc():
    jdbc_url = get_env("JDBC_URL", "jdbc:postgresql://localhost:5432/tas_events")
    jdbc_props = {
        "user": get_env("JDBC_USER", "tas_events_rw"),
        "password": get_env("JDBC_PASSWORD", "taseventspass"),
        "driver": "org.postgresql.Driver",
    }
    return jdbc_url, jdbc_props


def _stage(batch_df: DataFrame, staging_table: str, jdbc_url: str, jdbc_props: dict) -> None:
    """Write a micro-batch to a plain staging table via JDBC."""
    (
        batch_df.write
        .format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", staging_table)
        .option("user", jdbc_props["user"])
        .option("password", jdbc_props["password"])
        .option("driver", jdbc_props["driver"])
        .option("batchsize", "500")
        .mode("overwrite")
        .save()
    )


def _pg_connect(jdbc_url: str, jdbc_props: dict):
    import psycopg2

    jdbc_parts = jdbc_url.replace("jdbc:postgresql://", "").split("/")
    host_port = jdbc_parts[0].split(":")
    host = host_port[0]
    port = host_port[1] if len(host_port) > 1 else "5432"
    dbname = jdbc_parts[1] if len(jdbc_parts) > 1 else "tas_events"
    return psycopg2.connect(
        host=host, port=port, dbname=dbname,
        user=jdbc_props["user"], password=jdbc_props["password"],
    )


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Stage + INSERT ... ON CONFLICT DO NOTHING into aiqg.event_metrics.

    Same pattern as events_aggregator.write_raw_batch: stream the batch
    to a temp table via JDBC, then a single upsert SQL pulls it into
    the hypertable. ON CONFLICT DO NOTHING because foreachBatch is
    at-least-once — a retry must be idempotent. The PK
    (time, tenant_id, response_event_id) makes the dedupe deterministic.
    """
    if batch_df.isEmpty():
        return

    jdbc_url, jdbc_props = _jdbc()
    staging_table = f"aiqg_event_metrics_stage_{batch_id}"
    _stage(batch_df, staging_table, jdbc_url, jdbc_props)

    conn = _pg_connect(jdbc_url, jdbc_props)
    try:
        with conn.cursor() as cur:
            cur.execute(f"""
                INSERT INTO aiqg.event_metrics (
                    time, tenant_id, aiqg_account_id, vendor, model, workflow, source_app,
                    workflow_declared, workflow_declared_op, workflow_inferred,
                    workflow_drift, otel_map_version,
                    experiment_id, experiment_variant,
                    status, http_status, finish_reason,
                    clear_composite, clear_cost, clear_latency,
                    clear_efficacy, clear_assurance, clear_reliability,
                    end_to_end_ms,
                    prompt_tokens, completion_tokens, total_tokens, total_cost_usd,
                    model_pricing_version,
                    cache_creation_tokens, cache_read_tokens,
                    cache_creation_cost_usd, cache_read_cost_usd,
                    cache_aware_total_cost_usd,
                    reduction_mode,
                    projected_direct_payload_waste_usd,
                    projected_reduction_relevance_usd,
                    projected_reduction_slm_usd,
                    projected_reduction_combined_usd,
                    induced_output_waste_estimated_usd,
                    genuine_post_model_waste_usd,
                    context_efficiency_ratio,
                    cache_state, cache_key_hash,
                    cache_saved_prompt_tokens, cache_saved_completion_tokens,
                    cache_saved_cost_usd, cache_similarity, cache_threshold,
                    assurance_inbound_count, assurance_outbound_count,
                    nist_secure_resilient, nist_privacy_enhanced,
                    nist_valid_reliable, nist_safe,
                    response_event_id, request_event_id,
                    agent_id, agent_name, user_id, conversation_id,
                    flow_id, principal_id, client_ip, identity_source,
                    step_id, parent_step_id, flow_step_seq,
                    agent_declared, agent_inferred, agent_drift, drift_source,
                    token_id, owner_sub,
                    tags, raw, simulated,
                    synthetic, tools_declared, schema_requested,
                    locale, locale_tier, pack
                )
                SELECT
                    time, tenant_id, aiqg_account_id, vendor, model, workflow, source_app,
                    workflow_declared, workflow_declared_op, workflow_inferred,
                    workflow_drift, otel_map_version,
                    experiment_id, experiment_variant,
                    status, http_status, finish_reason,
                    clear_composite, clear_cost, clear_latency,
                    clear_efficacy, clear_assurance, clear_reliability,
                    end_to_end_ms,
                    prompt_tokens, completion_tokens, total_tokens, total_cost_usd,
                    model_pricing_version,
                    cache_creation_tokens, cache_read_tokens,
                    cache_creation_cost_usd, cache_read_cost_usd,
                    cache_aware_total_cost_usd,
                    reduction_mode,
                    projected_direct_payload_waste_usd,
                    projected_reduction_relevance_usd,
                    projected_reduction_slm_usd,
                    projected_reduction_combined_usd,
                    induced_output_waste_estimated_usd,
                    genuine_post_model_waste_usd,
                    context_efficiency_ratio,
                    cache_state, cache_key_hash,
                    cache_saved_prompt_tokens, cache_saved_completion_tokens,
                    cache_saved_cost_usd, cache_similarity, cache_threshold,
                    assurance_inbound_count, assurance_outbound_count,
                    nist_secure_resilient, nist_privacy_enhanced,
                    nist_valid_reliable, nist_safe,
                    response_event_id, request_event_id,
                    agent_id, agent_name, user_id, conversation_id,
                    flow_id, principal_id, client_ip, identity_source,
                    step_id, parent_step_id, flow_step_seq,
                    agent_declared, agent_inferred, agent_drift, drift_source,
                    -- token_id is UUID in the hypertable; anything else (a
                    -- hand-written MapResolver id) is stored NULL rather than
                    -- failing the whole batch on a bad cast.
                    CASE WHEN token_id ~* '{UUID_RE}' THEN token_id::uuid END,
                    NULLIF(owner_sub, ''),
                    NULLIF(tags, '')::jsonb, raw::jsonb,
                    -- Simulated traffic (migration 005). The expression is
                    -- the definition itself, the same one the backfill and
                    -- every pre-column reader used, applied to the same raw,
                    -- so this writer cannot drift from it. The gateway never
                    -- stamps data.simulated today, so this is false on every
                    -- event Spark sees; it is computed rather than defaulted
                    -- so that stays true if that ever changes.
                    COALESCE(raw::jsonb->'data'->>'simulated', '') = 'true',
                    -- The raw.data fields the Model selection Lab reads on
                    -- every row (migration 006). Each expression is the
                    -- definition aether-shared 016 states and its backfill
                    -- verifies, applied to the same raw, parsed once (x.d).
                    COALESCE(x.d->>'synthetic', '') = 'true',
                    COALESCE(x.d->>'tools_declared', '') = 'true',
                    COALESCE(x.d->>'schema_requested', '') = 'true',
                    NULLIF(BTRIM(COALESCE(NULLIF(x.d->>'target_locale', ''), NULLIF(x.d->'labels'->>'target_locale', ''), x.d->'labels'->>'locale')), ''),
                    x.d->>'locale_tier',
                    x.d->>'pack'
                FROM {staging_table}
                CROSS JOIN LATERAL (SELECT raw::jsonb->'data' AS d) x
                ON CONFLICT (time, tenant_id, response_event_id) DO NOTHING;
            """)
            cur.execute(f"DROP TABLE IF EXISTS {staging_table};")
        conn.commit()
    finally:
        conn.close()


def write_tool_call_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Stage a tool-call batch, then merge it into aiqg.tool_call_events.

    The merge (proxy + gateway sightings of one call -> one row) runs in one
    transaction; see tool_calls.py for the rules. At-least-once safe: a retried
    batch merges into the rows it already wrote and changes nothing.
    """
    if batch_df.isEmpty():
        return

    jdbc_url, jdbc_props = _jdbc()
    staging_table = f"aiqg_tool_call_stage_{batch_id}"
    _stage(batch_df, staging_table, jdbc_url, jdbc_props)

    conn = _pg_connect(jdbc_url, jdbc_props)
    try:
        apply_tool_call_batch(conn, staging_table)
    finally:
        conn.close()


def write_tool_catalogue_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Stage a catalogue batch, then INSERT ... ON CONFLICT DO NOTHING it into
    aiqg.tool_catalogue. Re-delivery and repeats across gateway replicas are
    no-ops on the snapshot key; see tool_catalogue.py.
    """
    if batch_df.isEmpty():
        return

    jdbc_url, jdbc_props = _jdbc()
    staging_table = f"aiqg_tool_catalogue_stage_{batch_id}"
    _stage(batch_df, staging_table, jdbc_url, jdbc_props)

    conn = _pg_connect(jdbc_url, jdbc_props)
    try:
        apply_tool_catalogue_batch(conn, staging_table)
    finally:
        conn.close()


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = read_kafka(spark)
    parsed = parse_response_envelopes(kafka_df)

    (
        parsed.writeStream
        .foreachBatch(write_batch)
        .option("checkpointLocation",
                get_env("CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/aiqg-aggregator") + "/raw/")
        .trigger(processingTime="30 seconds")
        .start()
    )

    tool_calls = parse_tool_call_envelopes(read_kafka(spark, "spark-aiqg-aggregator-tool-calls"))
    (
        tool_calls.writeStream
        .foreachBatch(write_tool_call_batch)
        .option("checkpointLocation",
                get_env("CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/aiqg-aggregator") + "/tool_calls/")
        .trigger(processingTime="30 seconds")
        .start()
    )

    catalogue = parse_tool_catalogue_envelopes(read_kafka(spark, "spark-aiqg-aggregator-tool-catalogue"))
    (
        catalogue.writeStream
        .foreachBatch(write_tool_catalogue_batch)
        .option("checkpointLocation",
                get_env("CHECKPOINT_LOCATION", "/tmp/spark-checkpoints/aiqg-aggregator") + "/tool_catalogue/")
        .trigger(processingTime="30 seconds")
        .start()
    )

    # Any query failing stops the job, so the operator restarts it.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
