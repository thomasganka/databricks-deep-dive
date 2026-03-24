# Databricks Deep Dive - Dagster Demo

A comprehensive Dagster demo showcasing multi-workspace Databricks orchestration with real-time ingestion, cross-workspace dependencies, and enterprise data pipelines.

## Architecture

This project demonstrates orchestrating **4 Databricks workspaces** from a single Dagster deployment, with data flowing across business domains:

```
Kafka / Fivetran (Ingestion)
    │
    ├── Customer Analytics Workspace
    │     ├── enrich_profiles → enriched_customer_profiles
    │     └── segment_customers → customer_segments
    │
    ├── Sales Analytics Workspace
    │     ├── order_fulfillment → order_fulfillment
    │     └── revenue_forecasting → revenue_forecast
    │
    ├── Marketing Attribution Workspace
    │     ├── campaign_performance → campaign_performance
    │     ├── attribution_model → attribution_model
    │     └── customer_lifetime_value → customer_lifetime_value
    │
    └── Finance Reporting Workspace
          ├── invoice_reconciliation → invoice_reconciliation
          ├── payment_tracking → payment_tracking
          ├── financial_statements → financial_statements
          └── customer_segments_aggregation (cross-workspace)
```

### Key Features

- **DatabricksWorkspaceComponent** — declarative YAML-based workspace definitions that auto-discover jobs and map tasks to Dagster assets
- **Cross-workspace dependencies** — finance aggregates customer segments, marketing depends on sales fulfillment data
- **Kafka sensors** — event-driven ingestion with configurable consumer groups and demo mode
- **Fivetran integrations** — Salesforce and HubSpot data synced as upstream assets
- **Legacy data federation** — SQL Server and Postgres accessed via Databricks Lakehouse Federation

## Prerequisites

- Python 3.10+
- A Databricks workspace with the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/index.html) configured (`~/.databrickscfg`)
- Dagster 1.12+

## Getting Started

### Install dependencies

```bash
uv sync
source .venv/bin/activate
```

### Configure Databricks credentials

Create a `.env` file with your Databricks token:

```bash
DATABRICKS_TOKEN=dapi...
```

### Run Dagster

```bash
dg dev
```

Open http://localhost:3000 to see the project.

## Project Structure

```
src/databricks_deep_dive/
├── definitions.py                  # Entry point
├── assets.py                       # Core ingestion and transformation assets
├── sensors.py                      # Kafka sensor with demo mode
├── components/
│   └── databricks_workspace_demo.py  # Demo subclass of DatabricksWorkspaceComponent
└── defs/
    ├── core_assets/                # Assets, sensors, jobs, and resources
    ├── customer_analytics_workspace/
    ├── sales_analytics_workspace/
    ├── marketing_attribution_workspace/
    └── finance_reporting_workspace/
```

Each workspace directory contains a `defs.yaml` that configures a `DatabricksWorkspaceComponent` with job filters, asset mappings, and local state management.
