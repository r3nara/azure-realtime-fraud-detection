# Intelligent Real-Time Fraud Detection Platform with AI-Powered Analytics Assistant

**Real-time fraud detection, streaming analytics, and Retrieval-Augmented Generation (RAG) for intelligent fraud investigation.**
<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" />
  <img src="https://img.shields.io/badge/Microsoft_Azure-0089D6?logo=microsoftazure&logoColor=white" />
  <img src="https://img.shields.io/badge/Event_Hubs-0078D4?logo=microsoftazure&logoColor=white" />
  <img src="https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white" />
  <img src="https://img.shields.io/badge/Delta_Lake-003366?logo=databricks&logoColor=white" />
  <img src="https://img.shields.io/badge/Power_BI-F2C811?logo=powerbi&logoColor=black" />
  <img src="https://img.shields.io/badge/RAG-6C5CE7?style=flat" />
  <img src="https://img.shields.io/badge/FAISS-Vector_Search-00A98F" />
  <img src="https://img.shields.io/badge/Ollama-Local_LLM-black" />
  <img src="https://img.shields.io/badge/Streamlit-App-FF4B4B?logo=streamlit&logoColor=white" />
</p>

An end-to-end data engineering portfolio project demonstrating real-time financial transaction ingestion, event-driven processing, fraud detection, distributed analytics, and business intelligence using Microsoft Azure and modern data engineering technologies.

## Table of Contents

- [1. Project Overview](#1-project-overview)
- [2. Architecture](#2-architecture)
- [3. Technology Stack](#3-technology-stack)
- [4. Implemented Capabilities](#4-implemented-capabilities)
  - [4.1 Real-time transaction ingestion](#41-real-time-transaction-ingestion)
  - [4.2 Fraud detection](#42-fraud-detection)
  - [4.3 Raw archival](#43-raw-archival)
  - [4.4 PySpark and data quality](#44-pyspark-and-data-quality)
  - [4.5 Delta Lake and medallion architecture](#45-delta-lake-and-medallion-architecture)
- [5. Gold Analytics Layer](#5-gold-analytics-layer)
- [6. Power BI Analytics](#6-power-bi-analytics)
- [7. AI Fraud Analytics Assistant](#7-ai-fraud-analytics-assistant)
- [8. Repository Structure](#8-repository-structure)
- [9. Local Development Setup](#9-local-development-setup)
- [10. Testing and Verification](#10-testing-and-verification)
- [11. Project Status](#11-project-status)
- [12. Known Limitations and Future Improvements](#12-known-limitations-and-future-improvements)
- [13. Design and Engineering Principles](#13-design-and-engineering-principles)
- [14. Disclaimer](#14-disclaimer)


## Solution at a Glance

```mermaid
flowchart TD
    A["Python Transaction Generator"] --> B["Azure Event Hubs"]
    B --> C["Python Fraud Detection"]
    B --> D["Raw Archival - ADLS Gen2"]
    C --> E["Processed Data - ADLS Gen2"]
    D --> F["PySpark Processing"]
    E --> F
    F --> G["Delta Lake - Bronze / Silver / Gold"]
    G --> H["Gold Analytics"]
    H --> I["Power BI Dashboards"]
    H --> J["Gold Data Access"]
    K["Project Documentation and Source Code"] --> L["Hybrid RAG Retrieval"]
    J --> M["Question Router"]
    L --> M
    M --> N["Qwen 2.5 3B - Ollama"]
    N --> O["Streamlit AI Assistant"]
```

This is a high-level view of the data platform and its AI analytics assistant.

---

## 1. Project Overview


This project simulates a banking transaction environment and builds an event-driven data platform to identify potentially suspicious transactions in near real time.

The platform combines:

- Synthetic financial transaction generation
- Real-time ingestion using Azure Event Hubs
- Independent Event Hubs consumer groups
- Python-based fraud detection
- Raw transaction archival in Azure Data Lake Storage Gen2
- Distributed processing using PySpark
- Delta Lake medallion architecture
- Data quality validation and quarantine
- Gold-layer analytical datasets
- Power BI dashboards
- AI-powered fraud analytics assistant using Retrieval-Augmented Generation (RAG)

The project focuses on practical data engineering concepts, including partition-aware streaming, checkpoint recovery, idempotency, data quality, distributed processing, analytical modelling, and cloud cost management.

## 2. Architecture

### Implemented architecture

```text
Synthetic Transaction Generator
             |
             v
       Azure Event Hubs
        (4 partitions)
             |
      +------+------+
      |             |
      v             v
Fraud Detection  Raw Archive
  Consumer       Consumer
      |             |
      v             v
Fraud Rules     ADLS Gen2 Raw
      |             |
      +------+------+
             |
             v
       PySpark Processing
             |
             v
          Delta Lake
       Bronze / Silver / Gold
             |
       +-----+------+
       |            |
       v            v
   Gold CSV      Power BI
    Exports      Dashboards
       |
       +-------------------------------+
                                       |
Project Documentation + Python Source |
       |                               |
       v                               v
 Markdown/Python ingestion       Gold CSV access
       |                               |
       v                               |
 Sentence Transformer embeddings      |
       |                               |
       v                               |
 FAISS + BM25 hybrid retrieval         |
       |                               |
       +---------------+---------------+
                       |
                       v
                 Question Router
             KNOWLEDGE / DATA / COMBINED
                       |
                       v
                 Qwen 2.5 3B
                    Ollama
                       |
                       v
              Streamlit Chat UI
```

### Azure infrastructure

| Component | Configuration |
|---|---|
| Resource group | `rg-fraud-detection-dev` |
| Region | Central India |
| Event Hubs namespace | `evhbns-fraud-dev` |
| Event Hub | `transactions` |
| Event Hub partitions | 4 |
| Fraud consumer group | `cg-fraud-detection` |
| Archive consumer group | `cg-raw-archive` |
| ADLS Gen2 account | `stfrauddev2026` |
| Storage redundancy | LRS |
| Hierarchical namespace | Enabled |

Azure resource names are provided for project documentation. They are not credentials. Users must configure their own Azure resources and permissions to reproduce the cloud integration.

## 3. Technology Stack

| Area | Technology |
|---|---|
| Programming | Python 3.12 |
| Streaming ingestion | Azure Event Hubs |
| Event production | Azure Event Hubs Python SDK |
| Event consumption | Azure Event Hubs Python SDK |
| Authentication | Microsoft Entra ID / Azure CLI |
| Cloud storage | Azure Data Lake Storage Gen2 |
| Checkpoint management | Azure Blob Storage |
| Data validation | Pydantic |
| Testing | Pytest |
| Distributed processing | PySpark 3.5.10 |
| Data lake format | Delta Lake 3.3.2 |
| Data export | PySpark CSV |
| Visualization | Microsoft Power BI Desktop |
| Version control | Git and GitHub |
| Embeddings | Sentence Transformers (`all-MiniLM-L6-v2`) |
| Vector search | FAISS (`IndexFlatIP`) |
| Keyword search | BM25 (`rank-bm25`) |
| Hybrid ranking | Reciprocal Rank Fusion (RRF) |
| Local LLM inference | Ollama with Qwen 2.5 3B |
| AI application | Streamlit |
| AI evaluation | Custom 10-question functional benchmark |

## 4. Implemented Capabilities

### 4.1 Real-time transaction ingestion

- Synthetic transaction generation.
- Transaction schema validation using Pydantic.
- Event publishing to Azure Event Hubs.
- Four-partition event streaming.
- Customer-based partition key routing.
- Independent consumer groups for fraud detection and raw archival.

### 4.2 Fraud detection

Implemented rule-based fraud detection:

| Rule | Description | Score |
|---|---|---:|
| F01 | High transaction value above ₹50,000 | 30 |
| F02 | More than 5 transactions in 10 minutes | 25 |
| F03 | Location change within 30 minutes | 30 |
| F04 | At least 3 failed transactions in 10 minutes | 15 |

Risk classification:

| Score | Risk level |
|---|---|
| 0–29 | LOW |
| 30–59 | MEDIUM |
| 60–100 | HIGH |

These are illustrative project rules, not industry-standard banking fraud thresholds.

Implemented features include:

- Stateful fraud detection.
- Customer transaction history.
- Fraud result persistence.
- Idempotency checks.
- Recovery of previously processed results.
- Quarantine handling.

### 4.3 Raw archival

An independent Event Hubs consumer archives incoming transaction events to ADLS Gen2.

The archival process:

- Uses `cg-raw-archive`.
- Preserves Event Hubs partition and sequence metadata.
- Writes raw event envelopes to ADLS Gen2.
- Uses deterministic archive paths.
- Prevents duplicate blob creation using overwrite protection.
- Maintains checkpoint information.

### 4.4 PySpark and data quality

Implemented PySpark processing for:

- Reading archived transaction JSON files.
- Schema parsing and standardisation.
- Required-field validation.
- Invalid-record quarantine.
- Duplicate transaction detection.
- Deduplication.
- Parquet and Delta Lake output.

### 4.5 Delta Lake and medallion architecture

Implemented Delta Lake capabilities:

- Delta table creation.
- Incremental append.
- Time travel.
- Schema enforcement.
- Schema evolution.
- UPDATE and DELETE operations.
- MERGE operations.

The project includes Bronze, Silver and Gold analytical processing.

**Bronze**

Stores archived raw transaction events and source metadata.

**Silver**

Contains validated and standardised transaction and fraud datasets.

**Gold**

Contains aggregated analytical datasets designed for reporting.

## 5. Gold Analytics Layer

Six Gold Delta tables were implemented.

| Gold table | Records | Purpose |
|---|---:|---|
| `customer_transaction_summary` | 5 | Customer transaction metrics |
| `merchant_transaction_summary` | 1 | Merchant transaction metrics |
| `daily_transaction_metrics` | 1 | Daily transaction metrics |
| `customer_fraud_risk_summary` | 84 | Customer-level fraud risk |
| `daily_fraud_metrics` | 3 | Daily fraud scoring metrics |
| `fraud_rule_distribution` | 4 | Fraud rule occurrence metrics |

The Gold tables are independently generated from their corresponding Silver datasets.

**Important modelling limitation:** The current transaction and fraud-result datasets do not have overlapping transaction IDs. Therefore, the current implementation does not calculate joined transaction-level fraud metrics, merchant fraud rates, or fraud rates by transaction value.

## 6. Power BI Analytics

The Gold Delta tables are exported into CSV format using PySpark and imported into Power BI Desktop.

### Reporting data flow

```text
Gold Delta Tables
       |
       v
PySpark CSV Export
       |
       v
Power BI CSV Datasets
       |
       v
Power BI Desktop
       |
       v
Three Dashboard Pages
```

The CSV exports are presentation extracts. Delta Lake remains the analytical storage layer.

### Dashboard Page 1 – Executive Fraud Overview

Provides an executive-level view of fraud detection results.

KPI cards:

| Metric | Current result |
|---|---:|
| Total Scored Transactions | 167 |
| Total Flagged Transactions | 7 |
| Average Risk Score | 4.85 |
| Flagged Transaction Rate | 4.19% |

Visualisations:

- Fraud Risk Distribution by Scoring Date.
- Fraud Rule Trigger Distribution.
- Daily Fraud Flagging Rate.

### Dashboard Page 2 – Customer Risk Analysis

Provides customer-level risk insights.

Customer risk cards:

| Metric | Current result |
|---|---:|
| Low Risk Customers | 82 |
| Medium Risk Customers | 5 |
| High Risk Customers | 0 |

Visualisations:

- Top 10 Customers by Average Risk Score.
- Customers with Flagged Transactions.
- Top 10 Customers by Transaction Activity.

Risk-category customer counts are not mutually exclusive because a customer can have transactions in multiple risk categories.

### Dashboard Page 3 – Transaction Analytics

Provides an overview of transaction activity and value.

KPI cards:

| Metric | Current result |
|---|---:|
| Total Transactions | 10 |
| Total Transaction Value | ₹45,000 |
| Successful Transactions | 10 |
| Failed Transactions | 0 |

Visualisations:

- Daily Transaction Volume.
- Transaction Volume by Merchant.
- Top 5 Customers by Transaction Value.

### Power BI data limitations

The current transaction dataset contains:

- 10 transactions.
- 5 customers.
- 1 merchant.
- 1 transaction date.
- 10 successful transactions.

The fraud dataset contains 167 scored transactions across three scoring dates.

These datasets are currently small test datasets. Dashboard results demonstrate the analytical architecture and reporting capabilities, but are not representative of production banking activity.

## 7. AI Fraud Analytics Assistant

### Application Preview
![AI Fraud Analytics Assistant](docs/images/ai-fraud-assistant.webp)

The project includes a locally running AI Fraud Analytics Assistant that answers questions using both project knowledge and Gold analytical data.


### Architecture and capabilities

- **Document ingestion:** Processes project Markdown documentation and selected Python source files into searchable chunks.
- **Embedding generation:** Uses `sentence-transformers/all-MiniLM-L6-v2` to create 384-dimensional embeddings.
- **Vector retrieval:** Stores normalized embeddings in a FAISS `IndexFlatIP` index.
- **Keyword retrieval:** Uses BM25 to find exact terms, identifiers and technical references.
- **Hybrid retrieval:** Combines dense and keyword rankings using Reciprocal Rank Fusion (RRF).
- **LLM generation:** Uses the local `qwen2.5:3b` model through Ollama.
- **Analytical access:** Reads local CSV exports of the Gold datasets through a Python data-access layer.
- **Question routing:** Routes questions to KNOWLEDGE, DATA or COMBINED processing.
- **User interface:** Provides an interactive Streamlit chat application with source-reference details.

### Question types

| Route | Purpose | Example |
|---|---|---|
| KNOWLEDGE | Retrieves explanations from project documentation and source code | Explain F03_LOCATION_CHANGE |
| DATA | Answers analytical questions using Gold CSV data | How many transactions were flagged? |
| COMBINED | Combines Gold metrics with documentation/code explanations | Which fraud rule triggered most frequently, and explain how it works? |

### Gold data integration

The assistant currently uses the six CSV exports under `data/output/powerbi/`. It does not start Spark or query Azure services for each question. This keeps local question answering lightweight and avoids additional Azure consumption.

The implemented data-access functions currently support:
- High-risk customer counts.
- Fraud overview metrics, including scored and flagged transactions.
- Fraud rule trigger distribution.

### Running the AI assistant

The RAG environment was developed and tested in Ubuntu WSL using Python 3.12.

1. Start Ollama on Windows and ensure the `qwen2.5:3b` model is available.
2. In Ubuntu WSL, navigate to the repository and activate the RAG environment:

```bash
cd /mnt/d/DataEnggProject/azure-realtime-fraud-detection
source .venv-rag/bin/activate
```

3. Start the Streamlit application:

```bash
streamlit run app.py
```

4. Open `http://localhost:8501` in a browser.

The Ollama service must remain running and reachable from WSL. The application uses local model inference; it does not require a paid Azure OpenAI deployment.

### AI evaluation

An initial functional benchmark of ten questions was executed across knowledge, data, combined and unsupported-question scenarios.

| Evaluation metric | Result |
|---|---:|
| Questions evaluated | 10 |
| Passed implemented checks | 10 |
| Review required | 0 |
| Errors | 0 |
| Pass rate | 100% |
| Average response time | 11.95 seconds |
| Total execution time | 119.47 seconds |

The evaluation report is available at `docs/ai/evaluation-results.md`.

**Evaluation qualification:** This is an initial keyword-based functional benchmark. It checks routing, expected answer facts, source-reference presence and abstention phrases. It does not fully measure semantic correctness or independently verify that every citation supports every claim. The results are a baseline, not a guarantee of production accuracy.

## 8. Repository Structure

```text
azure-realtime-fraud-detection/
│
├── src/
│   ├── common/
│   │   └── transaction_schema.py
│   ├── transaction_generator/
│   ├── event_producer/
│   ├── fraud_processor/
│   └── raw_archiver/
│
├── scripts/
│   ├── publish_bronze_test_events.py
│   ├── rag_document_ingestion.py
│   ├── rag_build_vector_index.py
│   ├── rag_search.py
│   ├── rag_hybrid_search.py
│   ├── rag_answer.py
│   ├── gold_data_access.py
│   └── question_router.py

├── app.py

├── data/
│   ├── rag/                  # Local generated RAG index artefacts
│   └── output/
│       ├── gold/             # Generated Gold Delta datasets
│       └── powerbi/          # Gold CSV exports used by the assistant
│
├── spark/
│   ├── 01_dataframe_basics.py
│   ├── 02_read_fraud_json.py
│   ├── 03_data_quality.py
│   ├── 04_data_quality_pipeline.py
│   ├── 05_write_silver_quarantine.py
│   ├── 06_delta_silver.py
│   ├── 07_delta_append.py
│   ├── 08_delta_time_travel.py
│   ├── 09_delta_schema_enforcement.py
│   ├── 10_delta_update_delete_merge.py
│   ├── 11_bronze_delta_pipeline.py
│   ├── 12_silver_transactions.py
│   ├── 13_gold_analytics.py
│   └── 14_export_gold_for_powerbi.py
│
├── tests/
│   ├── unit/
│   ├── integration/
│   └── evaluate_rag_assistant.py
│
├── docs/
│   ├── architecture/
│   ├── design-decisions/
│   └── ai/
│       └── evaluation-results.md
│
├── data/
│   └── output/
│       ├── bronze-delta/
│       ├── silver/
│       ├── gold/
│       └── powerbi/
│
├── analytics/
├── ai/
├── infrastructure/
├── .github/
│   └── workflows/
│
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

Generated data directories are excluded from Git where configured in `.gitignore`. The repository contains the implementation scripts and documentation rather than generated datasets.

## 9. Local Development Setup

### Prerequisites

- Python 3.12
- Git
- Visual Studio Code
- Azure CLI
- Azure subscription for cloud integration
- Azure Event Hubs namespace and event hub
- ADLS Gen2 storage account
- Java 11 for the tested local Spark environment
- Ubuntu WSL environment for the tested PySpark and Delta Lake setup
- Power BI Desktop for dashboard development
- Ollama with the `qwen2.5:3b` model for the local AI assistant
- Separate Ubuntu WSL Python environment for RAG and Streamlit dependencies

### 1. Clone the repository

```powershell
git clone https://github.com/r3nara/azure-realtime-fraud-detection.git

cd azure-realtime-fraud-detection
```

### 2. Create a Python virtual environment

```powershell
py -3.12 -m venv .venv
```

Activate:

```powershell
.\.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python -m pip install -r requirements.txt
```

### 4. Authenticate with Azure

```powershell
az login --use-device-code
```

Verify the active subscription:

```powershell
az account show
```

Ensure the authenticated identity has the required Azure data-plane permissions.

### 5. Run unit tests

```powershell
python -m pytest tests/unit -v
```

### 6. Run the transaction producer test

```powershell
$env:PYTHONPATH = (Get-Location).Path

python .\scripts\publish_bronze_test_events.py
```

### 7. Run the raw archive consumer

```powershell
python -m src.raw_archiver.consumer --max-events 5 --timeout 120
```

### 8. Run Spark processing

Use the Ubuntu WSL environment configured with PySpark and Delta Lake.

Example:

```bash
source .venv-linux/bin/activate

python spark/11_bronze_delta_pipeline.py
python spark/12_silver_transactions.py
python spark/13_gold_analytics.py
```

### 9. Export Gold tables for Power BI

```bash
python spark/14_export_gold_for_powerbi.py
```

The CSV exports are generated under:

```text
data/output/powerbi/
```

Import the six exported CSV datasets into Power BI Desktop.

**Note:** Azure resource configuration, permissions, local dependencies and authentication must be configured for your own environment. Never commit credentials, access keys or private environment files.

### 10. Run the local AI assistant

The AI assistant uses a separate WSL virtual environment so it does not interfere with the Windows Python environment used for Azure and other tooling.

```bash
cd /mnt/d/DataEnggProject/azure-realtime-fraud-detection
source .venv-rag/bin/activate
streamlit run app.py
```

Keep the Ollama service running on Windows. Configure WSL connectivity as described in the project environment notes if Ollama is not reachable from the Streamlit process.

The RAG index and Gold CSV exports must be present locally. The RAG virtual environment and local model files are not committed to Git.

## 10. Testing and Verification

The project includes unit and integration testing for transaction generation, schema validation, Azure connectivity, event publishing, event consumption, checkpointing and processing.

Additional processing verification includes:

- Bronze archive replay and deduplication.
- Silver data-quality validation.
- Invalid-record quarantine.
- Delta Lake append and time travel.
- Schema enforcement and evolution.
- UPDATE, DELETE and MERGE operations.
- Silver transaction replay verification.
- Gold table generation and independent reads.
- Gold full-refresh repeatability.
- CSV export verification.

### Verified analytical results

| Layer | Verification |
|---|---|
| Bronze | 10 archived test events processed |
| Silver transactions | 10 valid records |
| Silver fraud results | 167 records |
| Gold customer transaction summary | 5 records |
| Gold merchant transaction summary | 1 record |
| Gold daily transaction metrics | 1 record |
| Gold customer fraud risk summary | 84 records |
| Gold daily fraud metrics | 3 records |
| Gold fraud rule distribution | 4 records |
| Power BI exports | 6 CSV files |

These are verified results from the current project test datasets, not production performance benchmarks.

## 11. Project Status

| Component | Status |
|---|---|
| Azure infrastructure foundation | Completed |
| Python development environment | Completed |
| Transaction generator | Implemented |
| Transaction schema validation | Implemented |
| Event Hubs producer | Implemented |
| Fraud detection consumer | Implemented and tested |
| Raw archival consumer | Implemented and tested |
| Checkpoint persistence | Verified |
| Fraud result persistence and recovery | Tested |
| Bronze Delta pipeline | Implemented and tested |
| Silver transaction processing | Implemented and tested |
| Silver fraud processing | Implemented |
| Data quality and quarantine | Implemented and tested |
| Delta Lake operations | Tested |
| Gold analytics | Implemented and verified |
| Power BI CSV export | Implemented and verified |
| Power BI dashboards | Completed |
| RAG document ingestion and indexing | Implemented and tested |
| Hybrid FAISS + BM25 retrieval | Implemented and tested |
| Local Qwen 2.5 3B integration | Implemented and tested |
| Gold analytical data access for AI | Implemented and tested |
| KNOWLEDGE / DATA / COMBINED routing | Implemented and tested |
| Streamlit AI assistant | Implemented and tested |
| Initial AI evaluation benchmark | 10/10 checks passed |
| CI/CD automation | Planned |

## 12. Known Limitations and Future Improvements

### Current limitations

- The live Event Hubs archive-to-Spark workflow currently uses bounded test runs and local file processing rather than a continuous production streaming pipeline.
- The current transaction and fraud datasets do not have overlapping transaction IDs.
- The transaction dataset contains only one merchant and one transaction date.
- The fraud scoring rules are illustrative and require calibration against realistic labelled data before any operational use.
- Fraud state and result persistence use separate storage operations; they are not an atomic transaction.
- The current implementation does not provide distributed concurrency control for multiple fraud processor instances.
- Power BI consumes CSV extracts rather than a continuously refreshed direct connection to Delta Lake.
- The current dashboard data is a portfolio test dataset, not a production banking dataset.

### Future improvements

1. Generate a larger and more realistic synthetic transaction dataset.
2. Produce matching transaction IDs in the transaction and fraud streams.
3. Build reliable joined transaction-level fraud analytics.
4. Add merchant-level fraud rates and customer behaviour trends.
5. Improve incremental file discovery and processing.
6. Add automated Power BI dataset refresh.
7. Expand the AI evaluation benchmark and add semantic and citation-grounding evaluation.
8. Add CI/CD workflows and automated quality checks.
9. Improve observability, alerting and operational monitoring.
10. Evaluate production-grade state management and distributed processing guarantees.

## 13. Design and Engineering Principles

The project demonstrates:

- Event-driven architecture.
- Partition-aware streaming.
- Independent consumer groups.
- Checkpoint-based recovery.
- At-least-once processing considerations.
- Idempotent data processing.
- Data validation and quarantine.
- Bronze, Silver and Gold medallion architecture.
- Delta Lake transaction-log capabilities.
- Distributed data processing.
- Analytical data modelling.
- Business intelligence integration.
- Cloud cost optimisation.
- Secure authentication and least-privilege access.

## 14. Disclaimer

This project uses synthetic financial transaction data for educational and portfolio purposes.

It is not connected to real banking systems and does not authorize, approve, or block real financial transactions.

The fraud detection rules and risk scores are illustrative and must not be used as a substitute for a validated financial fraud detection system.
