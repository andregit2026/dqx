# Databricks DQX - Functionality Summary

**Package**: `databricks-labs-dqx` | **Current Version**: 0.13.0
**Docs**: https://databrickslabs.github.io/dqx/
**GitHub**: https://github.com/databrickslabs/dqx

DQX is a PySpark data quality library for Databricks that adds quality checks to streaming and batch DataFrames, profiles data to generate rules automatically, and tracks metrics over time.

---

## 1. Core Engine - Applying Checks

The central class is `DQEngine`. It takes a DataFrame and a list of rules, evaluates each check, and returns the DataFrame enriched with `_errors` and `_warnings` columns.

```python
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

engine = DQEngine(WorkspaceClient())

# Apply checks - adds _errors / _warnings struct columns
result_df = engine.apply_checks(df, checks)

# Apply and split into good records / quarantine records
good_df, bad_df = engine.apply_checks_and_split(df, checks)

# Apply from dict/YAML metadata (no DQRule objects needed)
result_df = engine.apply_checks_by_metadata(df, checks_metadata)
good_df, bad_df = engine.apply_checks_by_metadata_and_split(df, checks_metadata)
```

**Output columns**:
- `_errors` - struct column listing all error-criticality failures for that row
- `_warnings` - struct column listing all warn-criticality failures

---

## 2. Defining Rules

Rules can be defined as Python objects or as YAML/dict metadata (for no-code workflows).

### Python class syntax
```python
from databricks.labs.dqx.rule import DQRule, Criticality
from databricks.labs.dqx import check_funcs as F

checks = [
    DQRule(name="id_not_null",      check_func=F.is_not_null,        col_names=["id"]),
    DQRule(name="age_in_range",     check_func=F.is_in_range,        col_names=["age"],     args={"min_limit": 18, "max_limit": 120}),
    DQRule(name="country_in_list",  check_func=F.is_in_list,         col_names=["country"], args={"allowed": ["Germany", "France"]}),
    DQRule(name="id_unique",        check_func=F.is_unique,          col_names=["id"],      criticality=Criticality.WARN),
]
```

### YAML metadata syntax
```yaml
- criticality: error
  name: id_not_null
  check:
    function: is_not_null
    arguments:
      column: id

- criticality: warn
  name: age_in_range
  check:
    function: is_in_range
    arguments:
      column: age
      min_limit: 18
      max_limit: 120
```

**Criticality levels**: `error` (moves row to bad_df) | `warn` (flags row but keeps it in good_df)

**Filter attribute**: Apply a rule only to a subset of rows using a SQL expression filter.

---

## 3. Check Functions

70+ built-in check functions in two categories.

### Row-level checks (per-row evaluation)

| Function | Description |
|----------|-------------|
| `is_not_null` | Column must not be NULL |
| `is_not_empty` | String must not be empty |
| `is_not_null_and_not_empty` | Combined NULL and empty check |
| `is_null` | Column must be NULL |
| `is_empty` | String must be empty |
| `is_null_or_empty` | Column must be NULL or empty string |
| `is_in_range` | Value within min/max bounds (supports int, float, Decimal) |
| `is_in_list` | Value must be in allowed list |
| `is_not_in_list` | Value must not be in list |
| `is_equal_to` | Exact match (with optional tolerance) |
| `is_not_equal_to` | Not equal (with optional tolerance) |
| `is_not_greater_than` | Value <= limit |
| `is_not_less_than` | Value >= limit |
| `is_unique` | No duplicate values in column |
| `matches_pattern` | Regex pattern match |
| `is_valid_date` | Valid date with optional format |
| `is_valid_timestamp` | Valid timestamp with optional format |
| `is_valid_email` | Valid email address format |
| `is_valid_ipv4_address` | Valid IPv4 address |
| `is_valid_ipv6_address` | Valid IPv6 address |
| `is_valid_json` | Valid JSON string |
| `sql_expression` | Custom SQL expression returning boolean |

### Dataset-level checks (cross-row / aggregate evaluation)

| Function | Description |
|----------|-------------|
| `has_no_duplicates` | No duplicate rows across given columns |
| `has_valid_schema` | DataFrame schema matches expected schema |
| `foreign_key` | Values exist in a reference table column |
| `compare_datasets` | Diff two DataFrames column by column |
| `aggregate_check` | COUNT/SUM/AVG/MIN/MAX vs threshold |
| `is_aggr_not_less_than` | Aggregate value must be >= limit |
| `is_aggr_not_greater_than` | Aggregate value must be <= limit |

### Geometry checks (`geo/`)
Spatial validation checks for geometry and geography columns (requires `sedona` or H3).

### PII detection checks (`pii/` - requires `[pii]` extra)
```python
from databricks.labs.dqx.pii.pii_detection_funcs import contains_pii

checks = [DQRule(name="no_pii_in_notes", check_func=contains_pii, col_names=["notes"],
                 args={"entities": ["PERSON", "EMAIL_ADDRESS", "LOCATION"], "threshold": 0.7})]
```
Uses Microsoft Presidio + spaCy NLP models. Supports custom named entity recognizers.

---

## 4. Data Profiling and Automatic Rule Generation

`DQProfiler` scans a DataFrame or table and produces statistical profiles. `DQGenerator` converts profiles into DQX rules automatically.

```python
from databricks.labs.dqx.profiler.profiler import DQProfiler
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.config import InputConfig

profiler = DQProfiler(ws)
generator = DQGenerator(ws)

# Profile the data
profiles = profiler.profile_table(InputConfig(location="catalog.schema.my_table"))

# Generate rules from profiles
rules = generator.generate_dq_rules(profiles, criticality="error")
```

**What the profiler detects**: nullability, min/max, cardinality, string patterns, date ranges, numeric distributions.

**DLT expectations**: `DLTGenerator` converts profiles to Delta Live Tables `@dlt.expect` annotations.

---

## 5. AI-Assisted Rule Generation (requires `[llm]` extra)

Three levels of LLM assistance, all using the Databricks-hosted Claude model by default.

### From user requirements + optional schema
```python
rules = generator.generate_dq_rules_ai_assisted(
    user_instructions="Validate that age is between 0 and 150, email is valid, country is ISO code",
    input_config=InputConfig(location="catalog.schema.table"),  # optional - adds schema context
)
```

### From profiler statistics
```python
profiles = profiler.profile_table(input_config)
rules = generator.generate_dq_rules_ai_assisted(profiles=profiles)
```

### LLM-based Primary Key detection
```python
from databricks.labs.dqx.llm.llm_engine import DQLLMEngine

llm_engine = DQLLMEngine(ws)

# Detect PKs using schema analysis
pks = llm_engine.detect_primary_keys(input_config)

# Automatically generate uniqueness rules from detected PKs
rules = generator.generate_dq_rules_from_pk_detection(input_config)
```

---

## 6. ODCS Data Contract Integration (requires `[datacontract]` extra)

DQX natively reads **Open Data Contract Standard (ODCS) v3.x** contracts and generates rules from three sources within the contract.

```python
rules = generator.generate_rules_from_contract(
    contract_file="orders_contract.yaml",
    process_text_rules=True,   # enable AI-assisted text rule generation
    default_criticality="error"
)
```

### Three rule types generated from a contract

| Rule Type | Contract Source | Example |
|-----------|----------------|---------|
| **Predefined** | `required`, `unique`, `logicalTypeOptions` | `is_not_null`, `is_unique`, `regex_match`, `is_in_range` |
| **Explicit DQX** | `quality` section with `engine: dqx` + `implementation` | Any DQX function embedded directly |
| **Text-based (LLM)** | `quality` section with `type: text` + natural language description | AI converts business logic to executable rules |

### Supported ODCS v3.x constraints to DQX rules

| ODCS Constraint | DQX Rule |
|----------------|----------|
| `required: true` | `is_not_null` |
| `unique: true` | `is_unique` |
| `pattern: regex` | `regex_match` |
| `minimum` / `maximum` | `is_in_range` or `sql_expression` |
| `minLength` / `maxLength` | `sql_expression` (LENGTH check) |
| `format` (date/timestamp) | `is_valid_date` / `is_valid_timestamp` |

---

## 7. Streaming Support

DQX integrates directly with Spark Structured Streaming. Quality checks run on each micro-batch.

```python
# Auto Loader ingestion with inline DQX checks
stream_df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .load(source_path))

engine = DQEngine(ws)

# Apply checks to streaming DataFrame
checked_stream = engine.apply_checks(stream_df, checks)

# Write silver (good) and quarantine (bad) streams separately
good_query = (checked_stream
    .filter(F.col("_errors").isNull())
    .writeStream.format("delta")
    .option("checkpointLocation", silver_checkpoint)
    .start(silver_path))

bad_query = (checked_stream
    .filter(F.col("_errors").isNotNull())
    .writeStream.format("delta")
    .option("checkpointLocation", quarantine_checkpoint)
    .start(quarantine_path))
```

`StreamingMetricsListener` tracks quality metrics across micro-batches for streaming pipelines.

---

## 8. Multi-Table Processing

Process multiple tables in a single run using `RunConfig` with wildcard patterns.

```python
from databricks.labs.dqx.config import RunConfig, InputConfig, OutputConfig

run_config = RunConfig(
    tables=[
        InputConfig(location="catalog.schema.*"),          # all tables in schema
        InputConfig(location="catalog.schema.orders_*"),   # wildcard prefix
    ],
    exclude_tables=["catalog.schema.temp_*"],              # skip temp tables
    output=OutputConfig(location="catalog.dq_schema.results", mode="append"),
)

manager = DQRuleManager(ws, run_config)
manager.run()
```

Each table gets its rules from a configured storage backend (file, Delta table, workspace). Results are appended to a shared output table.

---

## 9. Storage Backends for Rules

Rules (checks) can be persisted to and loaded from multiple backends.

```python
from databricks.labs.dqx.config import (
    WorkspaceFileChecksStorageConfig,
    DeltaTableChecksStorageConfig,
    VolumeChecksStorageConfig,
)

# Save to workspace file (YAML)
engine.save_checks(rules, WorkspaceFileChecksStorageConfig(
    location="/Workspace/Users/me/rules.yml"
))

# Save to Delta table
engine.save_checks(rules, DeltaTableChecksStorageConfig(
    location="catalog.schema.dq_rules"
))

# Save to Unity Catalog Volume
engine.save_checks(rules, VolumeChecksStorageConfig(
    location="/Volumes/catalog/schema/volume/rules.yml"
))

# Load back
loaded_rules = engine.load_checks(storage_config)
```

---

## 10. Summary Metrics and Persistence

```python
from databricks.labs.dqx.metrics_observer import DQMetricsObserver

observer = DQMetricsObserver()
result_df = engine.apply_checks(df, checks, metrics_observer=observer)

# Get summary metrics
metrics = observer.get_metrics_data()
# => total_checks, passed_checks, failed_checks, pass_rate, run_timestamp ...

# Persist results and metrics to Delta tables
engine.save_results_in_table(result_df, output_config, summary_metrics=metrics)
engine.save_summary_metrics(metrics, metrics_config)
```

Persisted metrics feed the **AI/BI Dashboard** (installed via `dqx install` or Databricks CLI), which shows:
- **Tab 1 - Data Quality Summary**: overall pass rate, rule breakdown, breach register
- **Tab 2 - by Table (Time Series)**: pass rate trend per table over time
- **Tab 3 - by Table (Full Snapshot)**: cross-table heatmap at a point in time

---

## 11. DQX App (FastAPI + React)

A web application deployable as a Databricks App (DAB) with:
- Configuration management UI
- AI-assisted rule generation from natural language input
- Future: visual rule authoring, load/save rules from UI

```bash
# Deploy the app to a Databricks workspace
cd app/
databricks bundle deploy
databricks bundle run dqx_app
```

Backend: FastAPI with OBO (`On-Behalf-Of`) authentication using `X-Forwarded-Access-Token`.
Frontend: React + TypeScript + Vite + TanStack Router. TypeScript types auto-generated from OpenAPI schema via orval.

---

## 12. Check Validation

Before applying rules to a cluster, validate them locally to catch configuration errors.

```python
validation_status = DQEngine.validate_checks(rules)

if validation_status.has_errors:
    for error in validation_status.errors:
        print(error)
else:
    print("All rules valid")
```

---

## 13. Installation

```bash
# Core library
pip install databricks-labs-dqx

# With optional extras
pip install "databricks-labs-dqx[llm]"           # AI-assisted rule generation
pip install "databricks-labs-dqx[pii]"           # PII detection
pip install "databricks-labs-dqx[datacontract]"  # ODCS contract support
pip install "databricks-labs-dqx[llm,pii,datacontract]"  # all extras

# Workspace deployment (creates workflows, dashboard, SQL warehouse)
databricks labs install dqx
```

---

## Quick Reference - Feature Matrix

| Capability | Extra Required | Key Class / Function |
|------------|---------------|----------------------|
| Apply row-level checks | none | `DQEngine.apply_checks` |
| Apply dataset checks | none | `DQEngine.apply_checks` (dataset-level funcs) |
| Split good/bad rows | none | `DQEngine.apply_checks_and_split` |
| Structured Streaming | none | `DQEngine.apply_checks` on streaming df |
| Multi-table runs | none | `DQRuleManager` + `RunConfig` |
| Data profiling | none | `DQProfiler.profile_table` |
| Rule generation from profiles | none | `DQGenerator.generate_dq_rules` |
| AI-assisted rule generation | `[llm]` | `DQGenerator.generate_dq_rules_ai_assisted` |
| LLM primary key detection | `[llm]` | `DQLLMEngine.detect_primary_keys` |
| ODCS data contract support | `[datacontract]` | `DQGenerator.generate_rules_from_contract` |
| PII detection checks | `[pii]` | `pii_detection_funcs.contains_pii` |
| Geometry/geography checks | none | `geo/check_funcs` |
| Summary metrics + dashboard | none | `DQMetricsObserver` + `dqx install` |
| DQX Web App | none (DAB deploy) | `app/` FastAPI + React |
