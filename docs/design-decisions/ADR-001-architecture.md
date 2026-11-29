# ADR-001: Selection of Event-Driven Architecture

**Status:** Accepted and implemented  
**Date:** 17 November 2026  
**Last Updated:** 30 November 2026  
**Decision Area:** Streaming ingestion and independent event consumption

## 1. Context

The project requires continuous ingestion and near-real-time processing of simulated banking transactions.

A traditional batch-oriented architecture would process accumulated transactions at scheduled intervals. This would introduce processing delays and would not adequately demonstrate independent real-time event consumption.

The platform therefore requires an architecture capable of:

- Receiving transaction events continuously.
- Decoupling transaction generation from downstream processing.
- Allowing multiple applications to consume the same transaction stream independently.
- Supporting fraud detection and raw transaction archival as separate processing responsibilities.
- Retaining original transaction events for historical processing and reprocessing.

## 2. Decision

Adopt an event-driven architecture using **Azure Event Hubs** as the streaming ingestion platform.

Use separate consumer groups for independent processing responsibilities:

1. `cg-fraud-detection` — consumes transaction events for fraud detection.
2. `cg-raw-archive` — independently consumes original transaction events for archival.

Use Python applications for transaction generation, event publishing, fraud processing and raw archival.

Use Azure Data Lake Storage Gen2 for transaction data storage and Azure Blob Storage for consumer checkpoint persistence.

Use PySpark and Delta Lake for historical data processing and analytical data preparation.

## 3. Implemented Configuration

The implemented Event Hubs configuration is:

| Setting | Value |
|---|---|
| Resource group | `rg-fraud-detection-dev` |
| Region | Central India |
| Namespace | `evhbns-fraud-dev` |
| Event Hub | `transactions` |
| Tier | Standard |
| Partitions | 4 |
| Retention | 24 hours |
| Fraud consumer group | `cg-fraud-detection` |
| Archival consumer group | `cg-raw-archive` |

The storage configuration includes:

- ADLS Gen2 storage account: `stfrauddev2026`
- Transaction file system/container: `fraud-data`
- Checkpoint container: `eventhub-checkpoints`

## 4. Alternatives Considered

### 4.1 Batch-only processing

**Not selected as the primary ingestion architecture.**

Scheduled batch processing introduces latency between transaction generation and processing.

Batch processing remains useful for historical analytics, reprocessing and reporting.

### 4.2 Direct producer-to-consumer integration

**Not selected.**

Direct integration would tightly couple the transaction generator with downstream processing applications.

It would also make it more difficult to support multiple independent consumers.

### 4.3 Azure Stream Analytics as the primary processor

**Deferred.**

Azure Stream Analytics was considered as an optional learning exercise.

The initial implementation instead uses custom Python processing logic to provide greater control over fraud detection rules and application behavior.

### 4.4 Azure Functions as the fraud processing host

Azure Functions was considered as a potential hosting option for the Python fraud processing component.

However, the Azure Functions deployment was not completed. The implemented Python consumer was developed and tested locally.

The architecture therefore does not treat an Azure Function App as a deployed component.

## 5. Consequences

### 5.1 Benefits

- Producers and consumers are decoupled.
- Multiple applications can independently consume transaction events.
- Fraud processing and archival can operate separately.
- The architecture supports near-real-time event ingestion.
- Original transaction events can be retained for historical processing.
- Consumer groups provide independent consumption progress.
- The design provides practical experience with partitions, checkpoints and event-driven processing.

### 5.2 Trade-offs

- Checkpoint and duplicate-processing management are required.
- Consumer applications require error handling and recovery mechanisms.
- Event Hubs introduces cloud infrastructure and operating costs.
- Partition count and throughput capacity require consideration.
- Independent consumers introduce additional operational components.
- A locally executed consumer is not equivalent to a continuously running cloud-hosted service.

## 6. Implementation and Validation Status

The following implementation activities were completed:

- Azure Event Hubs namespace and Event Hub provisioned.
- Four Event Hubs partitions configured.
- Separate fraud detection and archival consumer groups configured.
- Python transaction generator implemented.
- Transaction validation implemented.
- Python Event Hubs producer implemented and tested.
- Fraud detection consumer implemented and tested locally.
- Raw archival consumer implemented and tested.
- Checkpoint persistence configured and tested.
- ADLS Gen2 connectivity verified.
- PySpark and Delta Lake processing workflows developed.
- Gold analytical datasets prepared for Power BI reporting.

**Deployment limitation:** The Python fraud processing component was not deployed as an Azure Function. The platform should therefore be described as having provisioned Azure streaming and storage infrastructure with locally implemented and validated processing components, rather than a fully cloud-hosted end-to-end streaming deployment.

## 7. Decision Outcome

The event-driven architecture remains the accepted design for the project.

Azure Event Hubs provides the central ingestion layer, while independent Python consumers implement fraud processing and raw archival responsibilities.

PySpark and Delta Lake support historical processing and analytical data preparation.

The decision remains valid for the current project implementation. Future hosting and deployment improvements can be introduced without changing the fundamental event-driven design.