# Agentic Analytics Lakehouse

A full agentic analytics platform on AWS that enables plain-English queries across structured and unstructured data — no SQL required. Built as part of the AWS AI-DLC Workshop.

## Architecture

```
┌─────────────────────────────────────────────────┐
│           Natural Language Interface             │
│         Claude Code  ·  Streamlit UI             │
└──────────────────────┬──────────────────────────┘
                       │ Cognito OAuth
┌──────────────────────▼──────────────────────────┐
│        Bedrock AgentCore Gateway                 │
│  ┌─────────────┐ ┌──────────────┐ ┌──────────┐  │
│  │ Athena MCP  │ │S3Vectors MCP │ │Redshift  │  │
│  │   Server    │ │   Server     │ │  MCP     │  │
│  └─────────────┘ └──────────────┘ └──────────┘  │
└──────────────────────┬──────────────────────────┘
                       │ graph-based semantic layer
┌──────────────────────▼──────────────────────────┐
│              Query Engines                       │
│     Amazon Athena  ·  Redshift Serverless        │
│              Redshift Spectrum                   │
└──────────────────────┬──────────────────────────┘
                       │
┌──────────────────────▼──────────────────────────┐
│           Data Lakehouse (S3)                    │
│  Apache Iceberg  ·  Parquet  ·  AWS Glue Catalog │
│  ·  S3Vectors (unstructured documents)           │
└─────────────────────────────────────────────────┘
```

## What Was Built

### ETL Layer (`etl/`)
Two AWS Glue jobs that ingest raw data into the lakehouse:

**`iceberg_etl.py`** — Aurora MySQL → Apache Iceberg  
Ingests e-commerce transactional data (customers, orders, products, order items, returns) from Aurora Serverless v2 into ACID-compliant Iceberg tables on S3. Handles full CDC: auto-detects table existence, schema changes (ALTER TABLE), and deleted rows (MERGE + DELETE). Idempotent — safe to run on a schedule.

**`payment_transactions_etl.py`** — Kinesis Firehose → Parquet  
Reads JSON payment transaction events delivered by Kinesis Firehose from S3, enriches with timestamp partitions (year/month/day/hour), and writes snappy-compressed Parquet with job bookmarking to avoid reprocessing. Triggers the Glue Crawler on completion to keep the Data Catalog current.

**`mysql_init.sql`** — Aurora schema + seed data  
Defines the fraud analytics schema: customers with return-abuse risk scores, orders with return flags, products with return rates, and a dedicated returns table with fraud classification (`legitimate`, `buyer_remorse`, `serial_returner`, `fraud`). Includes sample customers seeded across risk tiers.

### AgentCore Layer (`agentcore/`)
MCP servers deployed to **Amazon Bedrock AgentCore Runtime** and exposed via a managed **AgentCore Gateway** with Cognito OAuth:

- **`athena_mcp.py`** — FastMCP server wrapping Athena; tools for listing databases/tables, executing queries with polling, and fetching results
- **`s3vectors_mcp.py`** — FastMCP server for S3Vectors; semantic search over unstructured documents (return policies, product manuals)
- **`AgentCore_MCP_Deployment.ipynb`** — Notebook to register MCP servers on AgentCore Runtime and wire them to the Gateway
- **`ac_utils.py`** — Shared utilities (auth, config, logging)
- **`test_ac_runtime.py` / `test_gateway.py`** — Integration tests for runtime and gateway connectivity

### Agent Layer (`agent/`)
A **Strands Agents SDK** agent (Claude Sonnet 4.5 via Bedrock) that connects to the AgentCore Gateway over MCP with OAuth bearer tokens:

- **`agent.py`** — Agent definition with a detailed system prompt that routes queries to the right data source (payment fraud → Athena `payment_transactions_db`, return fraud → Athena `iceberg_db`, policies → S3Vectors). Supports cross-source correlation (customers with both payment and return fraud).
- **`streamlit_app.py`** — Chat UI; sidebar for MCP gateway config, chat history, example fraud queries.

### Sample Documents (`sample_docs/`)
PDF documents indexed in S3Vectors for unstructured search:
- `electronics_manual.pdf` — Product specifications and warranty info
- `return-policy.pdf` — Return and refund policy

## Use Case: Fraud Analytics

The platform is built around an e-commerce fraud detection scenario with two fraud types that can be correlated:

| Fraud Type | Data Source | Detection Signal |
|---|---|---|
| Payment fraud | `payment_transactions_db` (Parquet/Athena) | `is_fraudulent`, `fraud_score`, `fraud_type` |
| Return fraud | `iceberg_db` (Iceberg/Athena) | `return_category`, `return_rate`, `fraud_risk_score` |

Cross-fraud correlation is possible via `customer_id` — customers flagged in both systems (e.g., high payment fraud score **and** serial returner status) are surfaced automatically.

**Example queries the agent handles:**
- *"Show me customers with both payment fraud and high return rates"*
- *"Find serial returners with fraud risk score above 70"*
- *"What's our return window policy on Electronics?"* → routed to S3Vectors
- *"Top 10 merchants by fraudulent transaction volume"*

## Tech Stack

`Python` · `Amazon Bedrock AgentCore` · `MCP (Model Context Protocol)` · `Apache Iceberg` · `AWS Glue` · `Amazon Athena` · `Amazon Kinesis Firehose` · `S3Vectors` · `Amazon Cognito` · `Strands Agents SDK` · `Streamlit` · `PySpark` · `boto3`

## Setup

### Prerequisites
- AWS account with Bedrock, Glue, Athena, S3, and AgentCore access
- Aurora Serverless v2 instance with the schema from `etl/mysql_init.sql`
- Kinesis Firehose delivering payment transaction JSON to S3
- Bedrock AgentCore Runtime + Gateway configured (see `agentcore/AgentCore_MCP_Deployment.ipynb`)
- Cognito user pool for OAuth

### Run ETL Jobs
Upload `etl/iceberg_etl.py` and `etl/payment_transactions_etl.py` as AWS Glue jobs. The Iceberg job requires a Glue connection to Aurora MySQL.

### Deploy MCP Servers
Follow `agentcore/AgentCore_MCP_Deployment.ipynb` to:
1. Deploy `athena_mcp.py` and `s3vectors_mcp.py` to AgentCore Runtime
2. Create an AgentCore Gateway and attach both MCP servers
3. Configure Cognito OAuth on the Gateway

### Run the Agent UI
```bash
cd agent
pip install -r requirements.txt
# Set env vars: MCP_SERVER_URL, CLIENT_ID, CLIENT_SECRET, TOKEN_URL
streamlit run streamlit_app.py
```
