# System Architecture — Intelligent Real-Time Fraud Detection & AI Analytics Platform

**Project:** Intelligent Real-Time Fraud Detection & AI Analytics Platform  
**Architecture Version:** 1.0  
**Status:** Implemented and validated components; some cloud-hosted capabilities remain future enhancements  
**Cloud Platform:** Microsoft Azure

## 1. Introduction

This project implements an event-driven data engineering platform that generates synthetic banking transactions, ingests them through Azure Event Hubs, detects potentially suspicious activity, archives transaction events, and processes historical data for analytics.

The platform combines:

- Python-based transaction generation and processing.
- Azure Event Hubs for real-time event ingestion.
- Azure Data Lake Storage Gen2 (ADLS Gen2) for data storage.
- PySpark for distributed data processing.
- Delta Lake for analytical data management.
- Power BI for analytical reporting.
- A planned Retrieval-Augmented Generation (RAG) assistant for natural-language questions over project documentation and analytical data.

All financial transactions used in this project are synthetic. The platform is intended for learning, demonstration and analytical purposes. It does not authorize, reject or block actual banking payments.

## 2. Architecture Objectives

The architecture is designed to:

- Generate and ingest transaction events continuously.
- Decouple transaction generation from downstream processing.
- Allow multiple applications to consume the same event stream independently.
- Identify potentially suspicious transactions using configurable fraud detection rules.
- Preserve original transaction events for historical reference and reprocessing.
- Process historical transaction data using PySpark.
- Organize analytical data using a medallion-style architecture.
- Provide curated datasets for Power BI reporting.
- Support future natural-language analytics using RAG.
- Maintain modular, testable and maintainable application components.

## 3. Technology Stack

| Layer | Technology | Purpose |
|---|---|---|
| Transaction generation | Python | Generate synthetic banking transactions |
| Data validation | Python and Pydantic | Validate transaction structure and fields |
| Event ingestion | Azure Event Hubs | Receive and distribute transaction events |
| Fraud processing | Python | Apply fraud detection rules |
| Event archival | Python | Consume and archive original events |
| Checkpoint persistence | Azure Blob Storage | Maintain consumer checkpoint information |
| Raw storage | ADLS Gen2 | Retain original transaction events |
| Distributed processing | PySpark | Transform and validate historical data |
| Analytical table format | Delta Lake | Manage analytical datasets |
| Visualization | Power BI | Present fraud and transaction analytics |
| AI enhancement | RAG | Planned natural-language access to project knowledge and analytics |

## 4. Implemented Architecture

The implemented platform uses an event-driven architecture with independent consumers.

### 4.1 Transaction Generation

A Python transaction generator creates synthetic banking transactions.

Transaction records contain attributes such as:

- Transaction ID
- Customer ID
- Transaction amount
- Transaction timestamp
- Merchant ID
- Transaction location
- Transaction channel
- Transaction status

The generated records are validated before being published to the event stream.

### 4.2 Streaming Ingestion — Azure Event Hubs

Azure Event Hubs is used as the central streaming ingestion service.

The implemented Event Hubs configuration includes:

| Resource | Configuration |
|---|---|
| Resource group | `rg-fraud-detection-dev` |
| Azure region | Central India |
| Namespace | `evhbns-fraud-dev` |
| Event Hub | `transactions` |
| Namespace tier | Standard |
| Partitions | 4 |
| Message retention | 24 hours |
| Fraud consumer group | `cg-fraud-detection` |
| Archival consumer group | `cg-raw-archive` |

The Event Hub distributes incoming transaction events across partitions.

A customer identifier can be used as a partition key when customer-level event ordering is required.

Separate consumer groups allow fraud processing and archival to read the event stream independently.

### 4.3 Fraud Detection Processing

A Python-based consumer reads transaction events through the fraud detection consumer group.

The processing component applies fraud detection rules to identify potentially suspicious activity.

Examples of detection scenarios include:

- Unusually high transaction amounts.
- Multiple transactions within a short time interval.
- Transactions originating from unusual locations.
- Repeated failed transaction attempts.

The processing logic maintains the required state for evaluating transaction patterns and producing fraud classifications.

The implementation was tested using transaction events and the project's test suite.

**Deployment status:** The Python fraud processing component was implemented and tested locally. An Azure Functions-hosted deployment was not completed and is not represented as a deployed service in this architecture.

### 4.4 Raw Transaction Archival

A separate Python consumer reads original transaction events using the `cg-raw-archive` consumer group.

The archival component writes original transaction events to ADLS Gen2.

This separation provides an independent copy of the incoming event stream for:

- Historical processing.
- Data validation.
- Reprocessing.
- Audit and analytical reference.

Checkpoint information is maintained using Azure Blob Storage so that the archival consumer can resume processing from its saved progress.

### 4.5 Azure Data Lake Storage Gen2

ADLS Gen2 provides the project's cloud storage layer.

The configured storage account is:

`stfrauddev2026`

The file system/container used by the project is:

`fraud-data`

The logical storage directories include:

| Directory | Purpose |
|---|---|
| `raw` | Original transaction events |
| `processed` | Processed transaction data |
| `curated` | Curated analytical datasets |
| `quarantine` | Records requiring investigation or separate handling |

A separate checkpoint container named `eventhub-checkpoints` is used for consumer checkpoint persistence.

### 4.6 Historical Processing — PySpark

PySpark is used to process stored transaction data.

The processing workflow includes:

- Reading archived transaction data.
- Applying transformations.
- Performing data quality checks.
- Identifying invalid or inconsistent records.
- Preparing structured datasets for analytical use.

The processing pipeline supports the project's medallion-style data organization.

### 4.7 Delta Lake and Medallion Architecture

Delta Lake is used as the analytical table format in the local data processing workflow.

The analytical organization follows the medallion architecture:

**Bronze layer**
- Retains ingested transaction data.
- Provides a foundation for downstream processing.

**Silver layer**
- Contains transformed and validated transaction records.
- Supports consistent downstream analysis.

**Gold layer**
- Contains curated analytical datasets.
- Supports fraud monitoring and reporting.

The Gold datasets are used as the source for Power BI reporting.

### 4.8 Power BI Analytics

Power BI provides analytical views over the curated project datasets.

The report includes three main analytical areas:

1. **Executive Fraud Overview**
   - Transaction and fraud summaries.
   - High-level monitoring metrics.
   - Fraud trends.

2. **Customer Risk Analysis**
   - Customer-level risk information.
   - Risk-related transaction patterns.

3. **Transaction Analytics**
   - Transaction-level trends.
   - Transaction distribution and analytical breakdowns.

The Power BI report uses exported Gold-layer datasets as its reporting inputs.

### 4.9 AI and Retrieval-Augmented Generation

A RAG-based assistant is planned as an enhancement to the platform.

The intended assistant will combine:

- Retrieval from project documentation for technical explanations.
- Access to curated analytical data for current project metrics.
- Natural-language responses grounded in retrieved information.

The initial implementation is being developed locally before selecting any managed Azure AI services.

## 5. End-to-End Data Flow

The implemented and developed workflow can be summarized as follows:

1. Python generates synthetic banking transactions.
2. Transaction records are validated.
3. The producer publishes events to Azure Event Hubs.
4. Event Hubs distributes events across its partitions.
5. The fraud detection consumer independently reads events through `cg-fraud-detection`.
6. The Python fraud processing component evaluates transaction patterns and produces fraud classifications.
7. The archival consumer independently reads original events through `cg-raw-archive`.
8. Original events are archived in ADLS Gen2.
9. Consumer checkpoint information is persisted in Azure Blob Storage.
10. PySpark processes stored transaction data.
11. Delta Lake supports the analytical data layers.
12. Gold datasets are exported for Power BI reporting.
13. The planned RAG assistant will provide natural-language access to project knowledge and analytical information.

**Deployment distinction:** The Azure ingestion and storage resources were provisioned. The Python consumers and processing workflows were implemented and validated locally. A fully cloud-hosted, continuously running fraud processing service was not deployed.

## 6. Reliability and Data Quality Considerations

The project addresses or evaluates the following engineering concerns:

- Event replay and duplicate processing.
- Checkpoint management and consumer recovery.
- Transaction schema validation.
- Missing and invalid transaction values.
- Fraud processing state.
- Error handling and logging.
- Data quality validation.
- Separation of original and processed data.
- Historical reprocessing.

## 7. Security Considerations

The project follows these security principles:

- Keep credentials and secrets outside source code.
- Use environment variables for local configuration.
- Use Azure identity-based authentication where supported.
- Apply least-privilege access.
- Avoid real customer or financial information.
- Review repository contents before publishing.

## 8. Deployment and Execution Model

The project uses a combination of Azure-hosted infrastructure and local development execution.

**Azure-provisioned services**
- Azure Resource Group.
- Azure Event Hubs Standard namespace and Event Hub.
- Azure Data Lake Storage Gen2.
- Azure Blob Storage for checkpoint persistence.

**Locally implemented and tested components**
- Python transaction generator and producer.
- Python fraud detection consumer.
- Python raw archival consumer.
- PySpark processing workflows.
- Delta Lake analytical processing.
- Gold dataset export for Power BI.

An Azure Functions deployment was not completed. The Python fraud processing component is therefore documented as a locally implemented and tested component rather than a deployed Function App.

## 9. Current Implementation Status

| Component | Status |
|---|---|
| Azure resource group | Provisioned |
| Event Hubs namespace and Event Hub | Provisioned |
| Event Hub partitions and consumer groups | Configured |
| ADLS Gen2 storage | Provisioned and connectivity tested |
| Python transaction generator | Implemented and tested |
| Transaction schema validation | Implemented and tested |
| Event Hubs producer | Implemented and tested |
| Fraud detection consumer | Implemented and tested locally |
| Raw archival consumer | Implemented and tested |
| Checkpoint persistence | Implemented and tested |
| PySpark processing | Implemented |
| Data quality processing | Implemented |
| Delta Lake analytical workflow | Implemented |
| Gold analytical datasets | Prepared and exported |
| Power BI report | Developed |
| Azure Functions deployment | Not completed |
| RAG assistant | Under development |

## 10. Architecture Diagram

Refer to `architecture-diagram.mmd` in this directory for the editable Mermaid architecture diagram.

The diagram should distinguish Azure-provisioned infrastructure from locally executed processing components.

## 11. Future Enhancements

Potential enhancements include:

- Deploying the fraud processing component as an Azure-hosted service.
- Improving operational monitoring and alerting.
- Measuring consumer lag and processing latency.
- Expanding fraud detection rules.
- Improving anomaly detection.
- Automating deployment through GitHub Actions.
- Implementing a RAG assistant with retrieval evaluation.
- Integrating natural-language analytics with Gold-layer data.
- Evaluating managed Azure AI services after validating cost and availability.

## 12. Design and Engineering Principles

The project follows these principles:

- Event-driven and decoupled processing.
- Independent consumers for separate processing responsibilities.
- Reusable and modular Python components.
- Validation at ingestion boundaries.
- Separation of raw and analytical data.
- Reproducible data processing.
- Test-driven development where practical.
- Clear distinction between implemented and planned capabilities.
- Cost-conscious use of cloud services.

## 13. Disclaimer

This project is an educational and demonstration platform using synthetic transaction data.

It is not a production banking fraud prevention system and does not interact with real banking payment authorization systems.