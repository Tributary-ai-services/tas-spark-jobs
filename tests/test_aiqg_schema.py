"""Schema validation for the AIQG response envelope.

Mirrors the JSON shape emitted by tas-llm-router's MultiEmitter onto
the tas.aiqg.events.v1 Kafka topic. A real production payload (with
secret values masked) is parsed via the schema's field tree to catch
drift between the producer and the aggregator's expectations.
"""

import importlib.util
import json
import os

# Load the AIQG schema module by path. Loading via `sys.path.insert` +
# `import schema` would collide with tests/test_schema.py, which loads
# events_aggregator/schema.py under the same module name and wins
# whichever import happens first.
_aiqg_schema_path = os.path.join(
    os.path.dirname(__file__), '..', 'jobs', 'aiqg_aggregator', 'schema.py'
)
_spec = importlib.util.spec_from_file_location('aiqg_schema', _aiqg_schema_path)
_aiqg_schema = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_aiqg_schema)
AIQG_RESPONSE_ENVELOPE = _aiqg_schema.AIQG_RESPONSE_ENVELOPE
RESPONSE_DATA = _aiqg_schema.RESPONSE_DATA


def _field(struct, name):
    for f in struct.fields:
        if f.name == name:
            return f
    raise AssertionError(f"{name} not in {[f.name for f in struct.fields]}")


def test_envelope_required_ce_fields():
    for name in ('specversion', 'type', 'data'):
        _field(AIQG_RESPONSE_ENVELOPE, name)


def test_response_data_has_pk_fields():
    """time + tenant_id + response_event_id form the hypertable PK."""
    for name in ('tenant_id', 'response_event_id'):
        _field(RESPONSE_DATA, name)


def test_response_data_has_clear_scores():
    scores = _field(RESPONSE_DATA, 'clear_scores').dataType
    for name in ('composite', 'cost', 'latency', 'efficacy', 'assurance', 'reliability'):
        _field(scores, name)


def test_response_data_has_token_accounting():
    ta = _field(RESPONSE_DATA, 'token_accounting').dataType
    for name in ('prompt_tokens', 'completion_tokens', 'total_tokens', 'total_cost_usd'):
        _field(ta, name)


def test_token_accounting_has_cost_decomposition():
    """CLEAR v0.2 decomposition fields (Contract v1, AIQG-3).

    These land in dedicated aiqg.event_metrics columns via migration 002.
    A producer rename here silently NULLs those columns -- Spark's
    from_json() returns NULL for an absent field rather than failing --
    so the field names are pinned.
    """
    ta = _field(RESPONSE_DATA, 'token_accounting').dataType
    for name in ('reduction_mode',
                 'projected_direct_payload_waste_usd',
                 'projected_reduction_relevance_usd',
                 'projected_reduction_slm_usd',
                 'projected_reduction_combined_usd',
                 'induced_output_waste_estimated_usd',
                 'genuine_post_model_waste_usd',
                 'context_efficiency_ratio'):
        _field(ta, name)


def test_production_decomposed_token_accounting_is_typed():
    """A real decomposed token_accounting block from aiqg.event_metrics.

    Captured 2026-09-28 from the live hypertable (the most recent row
    carrying a non-zero genuine_post_model_waste_usd). Every key here that
    migration 002 gives a column must be typed in TOKEN_ACCOUNTING, or the
    aggregator writes NULL into it forever -- Spark's from_json() returns
    NULL for an absent field instead of failing, so this is exactly the
    class of drift that fails silently.

    Note what is ABSENT and why: projected_direct_payload_waste_usd and
    induced_output_waste_estimated_usd are `omitempty` on a float64, so a
    zero is omitted rather than sent. That is the reason the columns are
    nullable rather than NOT NULL DEFAULT 0.
    """
    block = {
        "total_tokens": 14008,
        "prompt_tokens": 14008,
        "input_cost_usd": 0.007004,
        "reduction_mode": "projected",
        "total_cost_usd": 0.007004,
        "actual_cost_usd": 0.007004,
        "output_cost_usd": 0,
        "completion_tokens": 0,
        "actual_cost_source": "vendor_usage",
        "model_pricing_version": "pricing-v2026-06-05",
        "context_efficiency_ratio": 0,
        "projected_reduction_slm_usd": 0.001751,
        "genuine_post_model_waste_usd": 0.007004,
        "projected_reduction_combined_usd": 0.007004,
        "projected_reduction_relevance_usd": 0.007004,
        "projected_reduction_slm_confidence": "low",
        "projected_reduction_relevance_confidence": "medium",
    }
    ta = _field(RESPONSE_DATA, 'token_accounting').dataType
    typed = {f.name for f in ta.fields}
    stored = {
        "reduction_mode", "context_efficiency_ratio",
        "projected_reduction_slm_usd", "genuine_post_model_waste_usd",
        "projected_reduction_combined_usd", "projected_reduction_relevance_usd",
    }
    for name in stored:
        assert name in block, f"fixture lost {name}; recapture it from the hypertable"
        assert name in typed, f"production emits token_accounting.{name} but the schema drops it"

    # The bound invariant migration 002 enforces, on this exact row:
    #   direct + induced + genuine <= total_cost_usd.
    # It sits exactly ON the bound, which is why the CHECK carries an epsilon.
    total = (block.get("projected_direct_payload_waste_usd", 0.0)
             + block.get("induced_output_waste_estimated_usd", 0.0)
             + block.get("genuine_post_model_waste_usd", 0.0))
    assert total <= block["total_cost_usd"] + 1e-9


def test_token_accounting_has_cache_aware_cost():
    """Cache accounting + pricing version (AIQG-41 / AIQG-47).

    These land in dedicated aiqg.event_metrics columns via migration 003.
    from_json() returns NULL for a field absent from the schema instead of
    failing, so a producer rename or a forgotten field silently NULLs the
    column forever -- the field names are pinned.
    """
    ta = _field(RESPONSE_DATA, 'token_accounting').dataType
    for name in ('model_pricing_version',
                 'cache_creation_tokens',
                 'cache_read_tokens',
                 'cache_creation_cost_usd',
                 'cache_read_cost_usd',
                 'cache_aware_total_cost_usd'):
        _field(ta, name)


def test_production_cached_token_accounting_is_typed():
    """A real cached token_accounting block from aiqg.event_metrics.

    Captured 2026-10-07 from the live hypertable (a claude-sonnet-5-5 request
    with 68,370 cache-read tokens). Every key migration 003 gives a column
    must be typed in TOKEN_ACCOUNTING, or the aggregator writes NULL into it
    forever.

    Note what is ABSENT: cache_creation_* -- `omitempty`, and this request
    wrote nothing to the cache. That is why the columns are nullable rather
    than NOT NULL DEFAULT 0.
    """
    block = {
        "total_tokens": 74454,
        "prompt_tokens": 74454,
        "input_cost_usd": 0.14890799999999998,
        "total_cost_usd": 0.14890799999999998,
        "output_cost_usd": 0,
        "cache_read_tokens": 68370,
        "completion_tokens": 0,
        "cache_read_cost_usd": 0.013674,
        "model_pricing_version": "pricing-v2026-10-06.1",
        "cache_aware_total_cost_usd": 0.16258199999999998,
    }
    ta = _field(RESPONSE_DATA, 'token_accounting').dataType
    typed = {f.name for f in ta.fields}
    stored = {"model_pricing_version", "cache_read_tokens",
              "cache_read_cost_usd", "cache_aware_total_cost_usd"}
    for name in stored:
        assert name in block, f"fixture lost {name}; recapture it from the hypertable"
        assert name in typed, f"production emits token_accounting.{name} but the schema drops it"

    # The identity the gateway computes (pkg/clear/cost.go CacheAwareCost):
    # prompt_tokens is the vendor's input_tokens, EXCLUSIVE of cache tokens, so
    # the cache-aware total is legacy total + cache read + cache creation.
    expected = (block["total_cost_usd"]
                + block.get("cache_creation_cost_usd", 0.0)
                + block["cache_read_cost_usd"])
    assert abs(block["cache_aware_total_cost_usd"] - expected) < 1e-9


def test_aggregator_upsert_lists_every_cache_column():
    """The column list is written twice in write_batch (INSERT and SELECT).

    A column added to one list and not the other fails at runtime in the
    foreachBatch, not at import, so check both here.
    """
    import re
    src = open(os.path.join(os.path.dirname(__file__), '..',
                            'jobs', 'aiqg_aggregator', 'main.py')).read()
    for col in ('model_pricing_version', 'cache_creation_tokens',
                'cache_read_tokens', 'cache_creation_cost_usd',
                'cache_read_cost_usd', 'cache_aware_total_cost_usd'):
        # once as a projection alias, twice in the upsert SQL
        assert len(re.findall(rf'\b{col}\b', src)) >= 3, f"{col} not wired through main.py"


def test_response_data_has_agent_context():
    """Identity attribution feeds the per-agent / per-flow rollups."""
    ac = _field(RESPONSE_DATA, 'agent_context').dataType
    for name in ('agent_id', 'agent_name', 'user_id', 'conversation_id',
                 'flow_id', 'principal_id', 'client_ip', 'identity_source'):
        _field(ac, name)


def test_response_data_has_classification_drift():
    """Axis-1 workflow drift fields (Plan #8) on the response data."""
    for name in ('workflow_declared', 'workflow_declared_op', 'workflow_inferred',
                 'workflow_drift', 'otel_map_version'):
        _field(RESPONSE_DATA, name)


def test_agent_context_has_attribution_drift():
    """Axis-1 attribution drift fields (Plan #8) on agent_context."""
    ac = _field(RESPONSE_DATA, 'agent_context').dataType
    for name in ('agent_declared', 'agent_inferred', 'agent_drift', 'drift_source'):
        _field(ac, name)


def test_production_payload_matches_schema_shape():
    """A captured envelope from tas.aiqg.events.v1 should parse cleanly.

    If this fails, the emitter shape has diverged from the schema and
    the aggregator will start dropping events. Update the schema in
    the SAME change that updates the emitter.
    """
    sample = {
        "specversion": "1.0",
        "type": "com.tas.aiqg.response.v1",
        "source": "urn:tas:service:tas-llm-router",
        "id": "b4050cea-ff07-4631-9e30-37609924a3f6",
        "time": "2026-06-08T18:22:23.058269197Z",
        "datacontenttype": "application/json",
        "data": {
            "response_event_id": "b4050cea-ff07-4631-9e30-37609924a3f6",
            "request_event_id": "0abe0687-af19-494d-99e8-1826d59c7ee9",
            "tenant_id": "a689c0b2-02ca-46d1-9916-f9a30c00222a",
            "aiqg_account_id": "bb27246b-7898-4936-a789-ff82cfa7308c",
            "status": "success",
            "http_status": 200,
            "finish_reason": "length",
            "event_timestamps": {
                "request_received_at": "2026-06-08T18:22:21.022606019Z",
                "response_complete_at": "2026-06-08T18:22:23.058269197Z",
                "end_to_end_ms": 2035,
            },
            "token_accounting": {
                "prompt_tokens": 9,
                "completion_tokens": 5,
                "total_tokens": 14,
                "input_cost_usd": 0.00000135,
                "output_cost_usd": 0.000003,
                "total_cost_usd": 0.0000043499,
            },
            "assurance": {
                "inbound_count": 0,
                "outbound_count": 0,
            },
            "clear_scores": {
                "composite": 92,
                "cost": 100,
                "latency": 100,
                "efficacy": 60,
                "assurance": 100,
                "reliability": 100,
            },
            "agent_context": {
                "agent_id": "agent-7",
                "agent_name": "Coder",
                "user_id": "u_42",
                "flow_id": "f_12",
                "identity_source": "asserted",
            },
        },
    }
    envelope_fields = {f.name for f in AIQG_RESPONSE_ENVELOPE.fields}
    for k in sample:
        assert k in envelope_fields, f"production field '{k}' missing from envelope schema"
    data_fields = {f.name for f in RESPONSE_DATA.fields}
    for k in sample["data"]:
        assert k in data_fields, f"production data.{k} missing from RESPONSE_DATA schema"
    # round-trip JSON serialization sanity
    assert json.loads(json.dumps(sample))["data"]["clear_scores"]["composite"] == 92


def test_response_data_has_token_owner():
    """Plan #22 P1: the authenticated "who" (tas-llm-router 5.119.0-rc.3).

    Mapped to aiqg.event_metrics.token_id / owner_sub (TimescaleDB migration
    007 in aether-shared). Both nullable: older gateways and unowned tokens
    send neither.
    """
    for name in ('tas_auth_token_id', 'token_owner_sub'):
        f = _field(RESPONSE_DATA, name)
        assert f.nullable


def _aiqg_main_source():
    path = os.path.join(os.path.dirname(__file__), '..', 'jobs', 'aiqg_aggregator', 'main.py')
    with open(path) as fh:
        return fh.read()


def test_writer_maps_and_inserts_token_owner():
    """The select maps both fields and the INSERT names both columns.

    A column in the INSERT list without a SELECT expression (or the reverse)
    fails every batch, so check the two lists stay the same length too.
    """
    src = _aiqg_main_source()
    assert 'F.col("ce.data.tas_auth_token_id").alias("token_id")' in src
    assert 'F.col("ce.data.token_owner_sub").alias("owner_sub")' in src
    insert = src.split('INSERT INTO aiqg.event_metrics (')[1].split(')')[0]
    assert 'token_id, owner_sub' in insert


def test_uuid_guard_regex():
    """token_id is UUID in Timescale; a non-UUID id must become NULL, not abort the batch."""
    import re
    src = _aiqg_main_source()
    pattern = re.search(r'UUID_RE = "([^"]+)"', src).group(1)
    rx = re.compile(pattern, re.IGNORECASE)  # SQL uses ~* (case-insensitive)
    assert rx.match('8f29197c-818b-4b69-bf59-200f5c3228f5')
    assert rx.match('8F29197C-818B-4B69-BF59-200F5C3228F5')
    for bad in ('', 'tok-1', '8f29197c818b4b69bf59200f5c3228f5', "x'; drop table t; --"):
        assert not rx.match(bad), bad


CACHE_COLUMNS = ('cache_state', 'cache_key_hash',
                 'cache_saved_prompt_tokens', 'cache_saved_completion_tokens',
                 'cache_saved_cost_usd', 'cache_similarity', 'cache_threshold')


def test_response_data_has_cache_fields():
    """Response-cache fields (AIQG-116), top-level on data.

    Migration 004 gives each a column. from_json() returns NULL for a field
    absent from the schema instead of failing, so a missing or renamed field
    would silently NULL the column -- the names are pinned.
    """
    for name in CACHE_COLUMNS:
        f = _field(RESPONSE_DATA, name)
        assert f.nullable


def test_production_semantic_hit_cache_fields_are_typed():
    """Cache fields of a real gateway semantic_hit (shape of tas-llm-router
    pkg/aiqg/events/event.go, values from aiqg.event_metrics raw, 2026-11-30).

    A hit carries no token_accounting at all (the vendor was not called), so
    the saving lives only in these top-level fields.
    """
    data = {
        "cache_state": "semantic_hit",
        "cache_key_hash": "9f2c51d0a4b7e3c8",
        "cache_saved_prompt_tokens": 412,
        "cache_saved_completion_tokens": 188,
        "cache_saved_cost_usd": 0.004056,
        "cache_similarity": 0.9731,
        "cache_threshold": 0.95,
    }
    typed = {f.name: f.dataType.typeName() for f in RESPONSE_DATA.fields}
    want = {"cache_state": "string", "cache_key_hash": "string",
            "cache_saved_prompt_tokens": "integer", "cache_saved_completion_tokens": "integer",
            "cache_saved_cost_usd": "double", "cache_similarity": "double", "cache_threshold": "double"}
    for k in data:
        assert typed.get(k) == want[k], f"data.{k}: schema {typed.get(k)}, want {want[k]}"


def test_aggregator_upsert_lists_every_response_cache_column():
    """Each cache column appears as a projection alias and in both halves of
    the upsert, and the INSERT and SELECT lists stay the same length (a
    mismatch fails every batch at runtime, not at import)."""
    import re
    src = _aiqg_main_source()
    for col in CACHE_COLUMNS:
        assert f'F.col("ce.data.{col}").alias("{col}")' in src, col
        assert len(re.findall(rf'\b{col}\b', src)) >= 4, f"{col} not in both upsert lists"
    sql = src.split('INSERT INTO aiqg.event_metrics (')[1]
    insert_cols = sql.split(')')[0]
    select_cols = sql.split('SELECT', 1)[1].split('FROM {staging_table}')[0]
    n_insert = len([c for c in insert_cols.split(',') if c.strip()])
    # The SELECT ends with expressions (CASE ... END, NULLIF(...)); count the
    # top-level commas instead of names.
    depth, n_select = 0, 1
    for ch in re.sub(r'--[^\n]*', '', select_cols):
        if ch == '(':
            depth += 1
        elif ch == ')':
            depth -= 1
        elif ch == ',' and depth == 0:
            n_select += 1
    assert n_insert == n_select, f"INSERT names {n_insert} columns, SELECT yields {n_select}"


def test_migration_004_matches_aether_shared_011_column_list():
    """004 and aether-shared 011 add the same columns with the same types.

    The aether-shared copy is checked only when that repo is checked out
    alongside this one (the TAS layout); otherwise just 004 is parsed.
    """
    import re
    here = os.path.join(os.path.dirname(__file__), '..', 'migrations', '004_cache_state_columns.sql')
    cols = dict(re.findall(r'ADD COLUMN IF NOT EXISTS (\w+)\s+([A-Z ]+?)[,;]?\n', open(here).read()))
    assert set(cols) == set(CACHE_COLUMNS), cols
    other = os.path.join(os.path.dirname(__file__), '..', '..', 'aether-shared', 'k8s-shared-infrastructure',
                         'timescaledb-migrations', '011_event_metrics_cache_1h.sql')
    if os.path.exists(other):
        theirs = dict(re.findall(r'ADD COLUMN IF NOT EXISTS (cache_\w+)\s+([A-Z ]+?)[,;]?\n', open(other).read()))
        assert {k: v.strip() for k, v in theirs.items()} == {k: v.strip() for k, v in cols.items()}


SIMULATED_DEFINITION = "COALESCE(raw::jsonb->'data'->>'simulated', '') = 'true'"


def test_aggregator_upsert_writes_simulated_from_raw():
    """The upsert names `simulated` right after raw in the INSERT list and
    computes it from raw with the definition the backfill and the readers use
    (migration 005). The column-count test above keeps the lists aligned."""
    src = _aiqg_main_source()
    sql = src.split('INSERT INTO aiqg.event_metrics (')[1]
    insert_cols = [c.strip() for c in sql.split(')')[0].split(',') if c.strip()]
    assert insert_cols[insert_cols.index('raw') + 1] == 'simulated', insert_cols[-8:]
    select_part = sql.split('SELECT', 1)[1].split('FROM {staging_table}')[0]
    assert SIMULATED_DEFINITION + ',' in select_part, select_part[-600:]


# Migration 006 / aether-shared 016: the column and its definition over
# d = raw->'data', exactly as 016's header and backfill state them.
RAW_FLAG_DEFINITIONS = [
    ('synthetic', "COALESCE(x.d->>'synthetic', '') = 'true'"),
    ('tools_declared', "COALESCE(x.d->>'tools_declared', '') = 'true'"),
    ('schema_requested', "COALESCE(x.d->>'schema_requested', '') = 'true'"),
    ('locale', "NULLIF(BTRIM(COALESCE(NULLIF(x.d->>'target_locale', ''), NULLIF(x.d->'labels'->>'target_locale', ''), "
               "x.d->'labels'->>'locale')), '')"),
    ('locale_tier', "x.d->>'locale_tier'"),
    ('pack', "x.d->>'pack'"),
]


def test_aggregator_upsert_writes_raw_flag_columns_from_raw():
    """The six 006 columns end the INSERT list, in order, and the SELECT ends
    with their definitions, in the same order, over raw parsed once."""
    src = _aiqg_main_source()
    sql = src.split('INSERT INTO aiqg.event_metrics (')[1]
    insert_cols = [c.strip() for c in sql.split(')')[0].split(',') if c.strip()]
    assert insert_cols[-6:] == [c for c, _ in RAW_FLAG_DEFINITIONS], insert_cols[-6:]
    select_part = sql.split('SELECT', 1)[1].split('FROM {staging_table}')[0]
    lines = [l.strip().rstrip(',') for l in select_part.strip().splitlines() if l.strip() and not l.strip().startswith('--')]
    assert lines[-6:] == [d for _, d in RAW_FLAG_DEFINITIONS], lines[-6:]
    assert "CROSS JOIN LATERAL (SELECT raw::jsonb->'data' AS d) x" in sql


def test_raw_flag_definitions_match_aether_shared_016_backfill():
    """Each definition is the one aether-shared's 016 backfill writes and
    verifies (whitespace-insensitive), when that checkout is alongside."""
    import re
    other = os.path.join(os.path.dirname(__file__), '..', '..', 'aether-shared', 'k8s-shared-infrastructure',
                         'timescaledb-migrations', 'backfill', '016_raw_flag_backfill.sql')
    if not os.path.exists(other):
        return
    theirs = re.sub(r'\s+', ' ', open(other).read())
    for col, d in RAW_FLAG_DEFINITIONS:
        assert re.sub(r'\s+', ' ', d) in theirs, col


def test_migration_006_matches_aether_shared_016():
    """006 and aether-shared 016 add the same six columns identically."""
    import re
    pat = r'ADD COLUMN IF NOT EXISTS (\w+)\s+([A-Z ]+?(?: DEFAULT false)?)[,;]'
    here = os.path.join(os.path.dirname(__file__), '..', 'migrations', '006_raw_flag_columns.sql')
    mine = re.findall(pat, open(here).read())
    assert [c for c, _ in mine] == [c for c, _ in RAW_FLAG_DEFINITIONS], mine
    other = os.path.join(os.path.dirname(__file__), '..', '..', 'aether-shared', 'k8s-shared-infrastructure',
                         'timescaledb-migrations', '016_event_raw_flag_columns.sql')
    if os.path.exists(other):
        assert re.findall(pat, open(other).read()) == mine


def test_migration_005_matches_aether_shared_015():
    """005 and aether-shared 015 add event_metrics.simulated identically."""
    import re
    pat = r'ALTER TABLE aiqg\.event_metrics\s+ADD COLUMN IF NOT EXISTS simulated ([^;]+);'
    here = os.path.join(os.path.dirname(__file__), '..', 'migrations', '005_simulated_column.sql')
    mine = re.findall(pat, open(here).read())
    assert mine == ['BOOLEAN NOT NULL DEFAULT false'], mine
    other = os.path.join(os.path.dirname(__file__), '..', '..', 'aether-shared', 'k8s-shared-infrastructure',
                         'timescaledb-migrations', '015_event_simulated_column.sql')
    if os.path.exists(other):
        assert re.findall(pat, open(other).read()) == mine
