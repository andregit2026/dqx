# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Dev Commands

This project uses **Hatch** as the build tool. All commands run through `hatch run`.

```bash
# Set up environment (first time)
pip install hatch
hatch env create
hatch run pip install ".[llm,pii,datacontract]"

# Run unit tests (parallel, 10 workers)
hatch run test
# Run a single test file
hatch run pytest tests/unit/test_engine.py
# Run a single test
hatch run pytest tests/unit/test_engine.py::test_name

# Lint (check only)
hatch run verify

# Format (fix in place)
hatch run fmt

# Integration tests (requires live Databricks workspace)
hatch run integration

# End-to-end tests
hatch run e2e

# Coverage report
hatch run coverage
```

## Architecture Overview

**Package**: `databricks-labs-dqx` — a PySpark data quality library for Databricks.
**Entry point**: `src/databricks/labs/dqx/`

### Core Flow

```
DQRule definitions
       ↓
  DQEngine.apply_checks(df, checks)
       ↓
  DQRuleExecutor (row-level or dataset-level)
       ↓
  check_funcs.py dispatched per rule
       ↓
  DataFrame with _errors / _warnings cols + DQ_RESULT
       ↓
  DQMetricsObserver → summary metrics
       ↓
  save_results_in_table() → Delta table
```

### Key Classes

| Class | File | Role |
|-------|------|------|
| `DQEngine` | `engine.py` | Main API — apply checks, load/save rules, split good/bad rows |
| `DQRule` | `rule.py` | Single check definition (function + column + criticality + filter) |
| `DQProfiler` | `profiler/profiler.py` | Profiles a DataFrame/table, outputs statistical profiles |
| `DQGenerator` | `profiler/generator.py` | Generates `DQRule` lists from profiles, ODCS contracts, or LLM |
| `DQLLMEngine` | `llm/llm_engine.py` | AI-assisted rule generation and PK detection |
| `DQRuleManager` | `manager.py` | Orchestrates multi-table rule application |

### Check Functions (`check_funcs.py`)

70+ check functions registered via `@register_rule` decorator. Two categories:
- **Row-level** (`SingleColumnMixin` / `MultipleColumnsMixin`): `is_not_null`, `is_in_range`, `is_valid_email`, `matches_pattern`, `is_valid_json`, etc.
- **Dataset-level**: `compare_datasets`, `foreign_key`, `has_no_duplicates`, `has_valid_schema`, `aggregate_check`, etc.

Custom check functions can be registered with `@register_rule` and resolved via `checks_resolver.py`.

### Storage Backends (`checks_storage.py`)

Checks can be loaded/saved from: local file (YAML/JSON), Delta table, Databricks Workspace, Unity Catalog Volume, or Lakebase. The factory `ChecksStorageHandlerFactory` selects the backend from `*ChecksStorageConfig`.

### Optional Feature Modules

| Module | Extra | Purpose |
|--------|-------|---------|
| `pii/` | `pii` | PII detection using Presidio + spaCy |
| `llm/` | `llm` | Rule generation with DSPy + LangChain |
| `geo/` | *(core)* | Geometry/geography validation |
| `datacontract/` | `datacontract` | Rule generation from ODCS data contracts |

All optional modules degrade gracefully if extras are not installed.

### App (`app/`)

A standalone FastAPI + React dashboard application deployed as a Databricks App (DAB).
- **Backend**: `app/src/databricks_labs_dqx_app/backend/` — FastAPI, OBO auth via `X-Forwarded-Access-Token`
- **Frontend**: `app/src/databricks_labs_dqx_app/ui/` — React + TypeScript + Vite + TanStack Router
- **OpenAPI → TypeScript**: orval generates typed API clients from the FastAPI schema
- Has its own `pyproject.toml` and `databricks.yml` (DAB config)

### Installer (`installer/`)

`dqx install` deploys the full pipeline to a Databricks workspace: creates workflows, SQL warehouse, dashboards, and stores config. Each component has a dedicated installer class (`DashboardInstaller`, `WorkflowInstaller`, `WarehouseInstaller`).

### Contexts (`contexts/`)

Four execution contexts adapt the same logic to different runtime environments: CLI, global (notebook/REPL), workflow (Databricks Jobs), and workspace.

## Test Layout

```
tests/unit/          # Pure Python, no Spark cluster needed
tests/integration/   # Requires live Databricks workspace + cluster
tests/e2e/           # Full pipeline end-to-end on Databricks
tests/perf/          # Benchmarks (pytest-benchmark)
tests/resources/     # YAML/JSON fixtures, sample data
```

`tests/conftest.py` is large (28 KB) — contains shared fixtures including `spark` session, mock workspace clients, and sample DataFrames.

## Versioning

Version is the single source of truth in `src/databricks/labs/dqx/__about__.py`. The `.codegen.json` file drives automated version bumps.
