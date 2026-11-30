"""AIQG response envelope schema for Spark Structured Streaming.

Matches the CloudEvents 1.0 envelope emitted by tas-llm-router's
events.MultiEmitter for type=com.tas.aiqg.response.v1 messages on
the tas.aiqg.events.v1 topic.

Only the fields the aggregator extracts into aiqg.event_metrics are
typed here. Unknown fields stay in the raw JSON for replay.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

EVENT_TIMESTAMPS = StructType([
    StructField("request_received_at", TimestampType(), True),
    StructField("response_complete_at", TimestampType(), True),
    StructField("end_to_end_ms", LongType(), True),
])

TOKEN_ACCOUNTING = StructType([
    StructField("prompt_tokens", IntegerType(), True),
    StructField("completion_tokens", IntegerType(), True),
    StructField("total_tokens", IntegerType(), True),
    StructField("input_cost_usd", DoubleType(), True),
    StructField("output_cost_usd", DoubleType(), True),
    StructField("total_cost_usd", DoubleType(), True),
    # Pricing table that priced this row (AIQG-47). Present on priced traffic.
    StructField("model_pricing_version", StringType(), True),
    # Cache accounting (AIQG-41 / AIQG-47) -- tas-llm-router
    # pkg/aiqg/events/event.go. All `omitempty`: absent when the vendor
    # reported no cache tokens, so NULL means "no cache activity", not zero.
    # total_cost_usd above stays the legacy uncached-input+output figure;
    # cache_aware_total_cost_usd is what the vendor actually bills.
    StructField("cache_creation_tokens", IntegerType(), True),
    StructField("cache_read_tokens", IntegerType(), True),
    StructField("cache_creation_cost_usd", DoubleType(), True),
    StructField("cache_read_cost_usd", DoubleType(), True),
    StructField("cache_aware_total_cost_usd", DoubleType(), True),
    # CLEAR v0.2 cost decomposition (Contract v1, projected basis) --
    # tas-llm-router/pkg/clear/cost_decomposer.go. Absent on unpriced
    # traffic, and every USD field is `omitempty` on a float64, so a
    # genuine zero is omitted rather than sent: reduction_mode is the
    # discriminator for "this request was decomposed at all".
    StructField("reduction_mode", StringType(), True),
    StructField("projected_direct_payload_waste_usd", DoubleType(), True),
    StructField("projected_reduction_relevance_usd", DoubleType(), True),
    StructField("projected_reduction_slm_usd", DoubleType(), True),
    StructField("projected_reduction_combined_usd", DoubleType(), True),
    StructField("induced_output_waste_estimated_usd", DoubleType(), True),
    StructField("genuine_post_model_waste_usd", DoubleType(), True),
    StructField("context_efficiency_ratio", DoubleType(), True),
])

ASSURANCE = StructType([
    StructField("inbound_count", IntegerType(), True),
    StructField("outbound_count", IntegerType(), True),
    # Per-NIST AI RMF characteristic finding counts. Populated when
    # the response carries assurance findings (PR #53 in tas-llm-router).
    StructField("nist_secure_resilient", IntegerType(), True),
    StructField("nist_privacy_enhanced", IntegerType(), True),
    StructField("nist_valid_reliable", IntegerType(), True),
    StructField("nist_safe", IntegerType(), True),
])

CLEAR_SCORES = StructType([
    StructField("composite", IntegerType(), True),
    StructField("cost", IntegerType(), True),
    StructField("latency", IntegerType(), True),
    StructField("efficacy", IntegerType(), True),
    StructField("assurance", IntegerType(), True),
    StructField("reliability", IntegerType(), True),
])

# Self-asserted identity attribution (AgentContext in tas-llm-router's
# event.go). Present on the response envelope when the request carried
# baggage / TAS-Agent-* / traceparent headers or an AIQG token; the whole
# struct is NULL when unattributed. Feeds the per-agent / per-flow rollups
# behind /metrics/agents and /flows.
AGENT_CONTEXT = StructType([
    StructField("agent_id", StringType(), True),
    StructField("agent_name", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("conversation_id", StringType(), True),
    StructField("flow_id", StringType(), True),
    StructField("principal_id", StringType(), True),
    StructField("client_ip", StringType(), True),
    StructField("identity_source", StringType(), True),
    # linked-tier flow/step topology (tool_call_id echo reconstruction).
    StructField("step_id", StringType(), True),
    StructField("parent_step_id", StringType(), True),
    StructField("flow_step_seq", IntegerType(), True),
    # Attribution drift (Axis-1, Plan #8 — classification-drift.md §3). Declared
    # agent vs the gateway's inferred surrogate; drift_source = otel|tas_asserted.
    StructField("agent_declared", StringType(), True),
    StructField("agent_inferred", StringType(), True),
    StructField("agent_drift", BooleanType(), True),
    StructField("drift_source", StringType(), True),
])

# The data payload of a com.tas.aiqg.response.v1 CloudEvent.
RESPONSE_DATA = StructType([
    StructField("response_event_id", StringType(), True),
    StructField("request_event_id", StringType(), True),
    StructField("tenant_id", StringType(), True),
    StructField("aiqg_account_id", StringType(), True),
    # Plan #22 P1 (tas-llm-router 5.119.0-rc.3): the token that authenticated
    # the request and the Keycloak sub of the person who issued it. Absent on
    # older gateways and for unowned tokens.
    StructField("tas_auth_token_id", StringType(), True),
    StructField("token_owner_sub", StringType(), True),
    StructField("status", StringType(), True),
    StructField("http_status", IntegerType(), True),
    StructField("finish_reason", StringType(), True),
    # vendor/model/workflow are NOT on the response envelope today —
    # they live on the paired request envelope. Future enrichment in
    # the emitter will copy them across; until then these stay NULL.
    StructField("vendor", StringType(), True),
    StructField("model", StringType(), True),
    StructField("workflow", StringType(), True),
    StructField("source_app", StringType(), True),
    # Classification drift (Axis-1, Plan #8 — classification-drift.md §3).
    # workflow above is the effective (winner) type; these record the declared
    # (TAS-Workflow or mapped OTel op) and inferred (heuristic) inputs.
    StructField("workflow_declared", StringType(), True),
    StructField("workflow_declared_op", StringType(), True),
    StructField("workflow_inferred", StringType(), True),
    StructField("workflow_drift", BooleanType(), True),
    StructField("otel_map_version", StringType(), True),
    # Experiments runner (Phase D) — the experiment + variant that claimed
    # this request; powers the per-variant /results rollup.
    StructField("experiment_id", StringType(), True),
    StructField("experiment_variant", StringType(), True),
    # Response cache (C1 exact / C4 semantic; AIQG-116) -- tas-llm-router
    # pkg/aiqg/events/event.go. Top-level on data, not inside
    # token_accounting, and every field is `omitempty`: cache_state is absent
    # when the cache did not participate, cache_saved_* are absent on a miss
    # or bypass, and cache_similarity / cache_threshold are present only on a
    # semantic_hit. Columns from migration 004.
    StructField("cache_state", StringType(), True),
    StructField("cache_key_hash", StringType(), True),
    StructField("cache_saved_prompt_tokens", IntegerType(), True),
    StructField("cache_saved_completion_tokens", IntegerType(), True),
    StructField("cache_saved_cost_usd", DoubleType(), True),
    StructField("cache_similarity", DoubleType(), True),
    StructField("cache_threshold", DoubleType(), True),
    StructField("event_timestamps", EVENT_TIMESTAMPS, True),
    StructField("token_accounting", TOKEN_ACCOUNTING, True),
    StructField("assurance", ASSURANCE, True),
    StructField("clear_scores", CLEAR_SCORES, True),
    StructField("agent_context", AGENT_CONTEXT, True),
])

# Outer CloudEvents 1.0 envelope. We only use the type + time + the
# nested data block, but the schema as a whole has to match the JSON
# Spark sees for from_json() to succeed.
AIQG_RESPONSE_ENVELOPE = StructType([
    StructField("specversion", StringType(), False),
    StructField("type", StringType(), False),
    StructField("source", StringType(), True),
    StructField("id", StringType(), True),
    StructField("time", TimestampType(), True),
    StructField("datacontenttype", StringType(), True),
    StructField("data", RESPONSE_DATA, True),
])


# The data payload of a com.tas.aiqg.tool_call.v1 CloudEvent (Plan #22 T.2 /
# T.5; design org-structure-and-attribution.md §9.5). Emitted by the MCP proxy
# (tas-mcp, observed_by="proxy") and the LLM gateway (tas-llm-router,
# observed_by="gateway") on the same tas.aiqg.events.v1 topic. Written to
# aiqg.tool_call_events (aether-shared TimescaleDB migration 009).
#
# `findings` ({"<pattern category>": count}) is a map with arbitrary keys, so
# it is not typed here: the writer extracts it from the raw JSON, as it does
# for the response event's tag_findings.
TOOL_CALL_DATA = StructType([
    StructField("tenant_id", StringType(), True),
    StructField("token_id", StringType(), True),
    StructField("owner_sub", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("agent_id", StringType(), True),
    StructField("source_app", StringType(), True),
    StructField("flow_id", StringType(), True),
    StructField("step_id", StringType(), True),
    StructField("tool_call_id", StringType(), True),
    StructField("tool_name", StringType(), True),
    # NULL = the call did not go through the proxy.
    StructField("server_id", StringType(), True),
    StructField("observed_by", StringType(), True),
    StructField("outcome", StringType(), True),
    StructField("duration_ms", LongType(), True),
    StructField("round_trip_ms", LongType(), True),
    StructField("result_bytes", LongType(), True),
    StructField("result_tokens_est", LongType(), True),
    StructField("reduced_bytes", LongType(), True),
    StructField("scan_skipped", BooleanType(), True),
    StructField("occurred_at", TimestampType(), True),
])

AIQG_TOOL_CALL_ENVELOPE = StructType([
    StructField("specversion", StringType(), False),
    StructField("type", StringType(), False),
    StructField("source", StringType(), True),
    StructField("id", StringType(), True),
    StructField("time", TimestampType(), True),
    StructField("datacontenttype", StringType(), True),
    StructField("data", TOOL_CALL_DATA, True),
])


# Tool catalogue snapshots (Plan #22 T.6/T.7, design §9.5 "Never called"),
# written to aiqg.tool_catalogue (aether-shared migration 009). Two sources on
# tas.aiqg.events.v1, parsed by one schema:
#
#   * com.tas.aiqg.tool_catalogue.v1 from the MCP proxy: one event per server
#     per hour, its tools/list in `tools`.
#   * com.tas.aiqg.response.v1 from the LLM gateway: `tools_offered`, the
#     request's toolset, present once per toolset per tenant per hour per
#     replica (tas-llm-router#284). `tools_schema_bytes` rides on every
#     response; it is not a catalogue row and is not read here.
#
# Sizes are LongType so an out-of-range value is NULLed by the writer's range
# check instead of wrapping in a Spark cast to int. snapshot_at is text and
# parsed by the writer, so a malformed time drops one event, not the record.
OFFERED_TOOL = StructType([
    StructField("name", StringType(), True),
    StructField("schema_bytes", LongType(), True),
])

TOOL_CATALOGUE_DATA = StructType([
    StructField("snapshot_at", StringType(), True),
    StructField("server_id", StringType(), True),
    StructField("observed_by", StringType(), True),
    StructField("tenant_id", StringType(), True),
    StructField("tools", ArrayType(OFFERED_TOOL), True),
    StructField("tools_offered", ArrayType(OFFERED_TOOL), True),
])

AIQG_TOOL_CATALOGUE_ENVELOPE = StructType([
    StructField("specversion", StringType(), False),
    StructField("type", StringType(), False),
    StructField("id", StringType(), True),
    StructField("time", TimestampType(), True),
    StructField("data", TOOL_CATALOGUE_DATA, True),
])
