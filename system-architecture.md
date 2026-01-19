# System Architecture - Healthcare Data Streaming POC

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           DATA SOURCES LAYER                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐                  │
│  │   Hospital   │    │  IoT Patient │    │   Clinical   │                  │
│  │  EHR Systems │    │  Monitoring  │    │  Event Logs  │                  │
│  │   (HL7v2)    │    │   Devices    │    │   (FHIR)     │                  │
│  └──────┬───────┘    └──────┬───────┘    └──────┬───────┘                  │
│         │                   │                     │                          │
│         └───────────────────┴─────────────────────┘                          │
│                              ▼                                                │
└─────────────────────────────────────────────────────────────────────────────┘
                               │
┌──────────────────────────────▼──────────────────────────────────────────────┐
│                      INGESTION & STREAMING LAYER                             │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌────────────────────────────────────────────────────────────────────┐     │
│  │              Azure Event Hubs / Kafka (3 Topics)                   │     │
│  ├────────────────────────────────────────────────────────────────────┤     │
│  │  Topic 1: patient-vitals      (10 partitions, 7-day retention)    │     │
│  │  Topic 2: hl7-messages         (6 partitions, 30-day retention)   │     │
│  │  Topic 3: clinical-alerts      (3 partitions, 90-day retention)   │     │
│  └────────────────────────────────────────────────────────────────────┘     │
│                              │  Schema Registry                              │
│                              │  Consumer Groups: ASA, Databricks, PowerBI    │
└──────────────────────────────┴──────────────────────────────────────────────┘
                               │
            ┌──────────────────┴──────────────────┐
            ▼                                      ▼
┌─────────────────────────────┐    ┌─────────────────────────────┐
│  REAL-TIME PROCESSING       │    │  BATCH PROCESSING           │
│  (Hot Path)                 │    │  (Warm/Cold Path)           │
├─────────────────────────────┤    ├─────────────────────────────┤
│                             │    │                             │
│  Azure Stream Analytics     │    │  Databricks Spark           │
│  - CEP & Windowing          │    │  Structured Streaming       │
│  - Real-time Aggregations   │    │  - Medallion Architecture   │
│  - Alerting Logic           │    │  - Bronze/Silver/Gold       │
│  - <5 sec latency           │    │  - Delta Lake ACID          │
│                             │    │  - Data Quality Checks      │
│         │                   │    │            │                │
│         ▼                   │    │            ▼                │
│  ┌─────────────────┐        │    │  ┌─────────────────┐       │
│  │ Power BI Stream │        │    │  │ Delta Tables    │       │
│  │ Dataset         │        │    │  │ - Bronze Layer  │       │
│  └─────────────────┘        │    │  │ - Silver Layer  │       │
│                             │    │  │ - Gold Layer    │       │
└─────────────────────────────┘    │  └─────────────────┘       │
                                   └─────────────────────────────┘
                                              │
┌─────────────────────────────────────────────▼──────────────────────────────┐
│                          STORAGE LAYER                                      │
├────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Azure Data Lake Storage Gen2 (ADLS)                                       │
│  ┌────────────────────────────────────────────────────────────────────┐   │
│  │  /bronze/    - Raw ingested data (append-only, no transformations) │   │
│  │  /silver/    - Cleansed, validated, deduplicated data             │   │
│  │  /gold/      - Aggregated, analytics-ready dimensional models     │   │
│  │  /checkpoints/ - Streaming checkpoints for fault tolerance        │   │
│  └────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Data Format: Delta Lake (Parquet + Transaction Log)                       │
│  Partitioning: By date (year/month/day) and patient_id                     │
│  Compression: Snappy                                                        │
│  Z-Ordering: On patient_id, timestamp for query optimization               │
└─────────────────────────────────────────────────────────────────────────────┘
                               │
┌──────────────────────────────▼──────────────────────────────────────────────┐
│                      SERVING & ANALYTICS LAYER                               │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐            │
│  │  Power BI       │  │  Azure ML       │  │  Clinical       │            │
│  │  Dashboards     │  │  Endpoints      │  │  Applications   │            │
│  │  - Real-time    │  │  - Sepsis Risk  │  │  - Alert Panel  │            │
│  │  - Historical   │  │  - Deterioration│  │  - Patient View │            │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘            │
│                                                                               │
└─────────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────────┐
│                    CROSS-CUTTING CONCERNS                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│  Security & Governance        Monitoring & Observability                     │
│  ├─ Azure Key Vault           ├─ Azure Monitor                              │
│  ├─ Managed Identities        ├─ Application Insights                       │
│  ├─ RBAC & Network ACLs       ├─ Log Analytics Workspace                    │
│  ├─ Data Encryption           ├─ Custom Metrics & Alerts                    │
│  └─ Azure Purview             └─ Distributed Tracing                        │
│                                                                               │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Data Flow Diagrams

### 1. Patient Vitals Real-Time Processing Flow

```
IoT Device → Event Hub → Stream Analytics → Power BI Dashboard
    │                │                            (2-3 sec latency)
    │                ├──→ Databricks Streaming
    │                │         ↓
    │                │    Delta Lake (Bronze)
    │                │         ↓
    │                │    Cleansing & Validation
    │                │         ↓
    │                │    Delta Lake (Silver)
    │                │         ↓
    5sec interval    │    1-min Aggregations
                     │         ↓
                     │    Delta Lake (Gold)
                     │         ↓
                     └──→ Historical Analytics
```

### 2. HL7 Message Processing Flow

```
Hospital EHR → HL7 Producer → Event Hub → Databricks
                                  │
                                  ├─→ Parse HL7v2 Format
                                  │
                                  ├─→ Transform to FHIR
                                  │
                                  ├─→ Data Quality Checks
                                  │
                                  ├─→ Enrich with Reference Data
                                  │
                                  └─→ Write to Delta Lake
                                        │
                                        ├─→ Clinical Data Warehouse
                                        └─→ Analytics & Reporting
```

### 3. Critical Alert Flow

```
Vitals Reading → Condition Detection → Alert Generation → Multiple Targets
                        │                      │
                        │                      ├─→ Event Hub (Alerts Topic)
                   (in Stream Analytics)       │
                        │                      ├─→ Azure Function
                        │                      │   (Send to Clinical System)
                   Heart Rate > 140            │
                   or BP < 90                  ├─→ Power BI (Dashboard)
                   or O2 < 90                  │
                                               ├─→ Teams/Email Notification
                                               │
                                               └─→ Cosmos DB (Audit Log)
```

## Medallion Architecture Detail

```
┌─────────────────────────────────────────────────────────────────────┐
│                         BRONZE LAYER (Raw)                           │
├─────────────────────────────────────────────────────────────────────┤
│  Purpose: Exact copy of source data                                 │
│  Format:  JSON/Avro as received                                     │
│  Schema:  Source schema + metadata (ingestion_time, source_system)  │
│  Quality: No validation or transformation                           │
│  Updates: Append-only                                               │
│                                                                      │
│  /bronze/vitals/year=2024/month=01/day=19/hour=14/                  │
│     part-00000-<uuid>.snappy.parquet                                │
└─────────────────────────────────────────────────────────────────────┘
                               ↓
┌─────────────────────────────────────────────────────────────────────┐
│                      SILVER LAYER (Cleansed)                         │
├─────────────────────────────────────────────────────────────────────┤
│  Purpose: Validated, cleansed, standardized data                    │
│  Format:  Parquet (columnar) with Delta                             │
│  Schema:  Flattened, typed, normalized                              │
│  Quality: Data quality rules applied                                │
│          - Range checks (HR: 30-200, BP: 60-220, etc.)              │
│          - Null handling                                            │
│          - Deduplication                                            │
│          - Schema evolution                                         │
│  Updates: Merge (upsert) operations                                 │
│                                                                      │
│  /silver/vitals/patient_id=P123456/                                 │
│     date=2024-01-19/part-00000.parquet                              │
└─────────────────────────────────────────────────────────────────────┘
                               ↓
┌─────────────────────────────────────────────────────────────────────┐
│                     GOLD LAYER (Curated)                             │
├─────────────────────────────────────────────────────────────────────┤
│  Purpose: Business-level aggregations & dimensional models          │
│  Format:  Optimized Parquet with Delta                              │
│  Schema:  Star schema, dimensional model                            │
│  Quality: Fully validated, complete                                 │
│  Updates: Replace or incremental merge                              │
│                                                                      │
│  Tables:                                                             │
│  - fact_patient_vitals_1min                                         │
│  - fact_patient_vitals_5min                                         │
│  - fact_patient_vitals_hourly                                       │
│  - dim_patient                                                       │
│  - dim_device                                                        │
│  - fact_clinical_alerts                                             │
│                                                                      │
│  /gold/fact_vitals_1min/year=2024/month=01/                         │
└─────────────────────────────────────────────────────────────────────┘
```

## Technical Implementation Details

### Event Hub Configuration
- **Partition Strategy**: Hash on patient_id for ordering guarantees
- **Retention**: 7-90 days based on topic
- **Throughput Units**: Auto-scale 2-10 TUs
- **Consumer Groups**: Isolated for each consumer application
- **Capture**: Automatic backup to ADLS Gen2 in Avro format

### Stream Analytics Windows
```sql
-- 1-minute tumbling window
TumblingWindow(minute, 1)

-- 5-minute sliding window (1-minute hop)
SlidingWindow(minute, 5)

-- Session window (30-minute timeout)
SessionWindow(minute, 30)
```

### Delta Lake Optimizations
```python
# Optimize table layout
OPTIMIZE patient_vitals_silver 
ZORDER BY (patient_id, timestamp)

# Vacuum old versions (retain 7 days)
VACUUM patient_vitals_silver RETAIN 168 HOURS

# Enable auto-optimize
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```

### Performance Tuning
- **Kafka Partitions**: 10 for vitals, 6 for HL7, 3 for alerts
- **Spark Executor Config**: 4 cores, 16GB RAM per executor
- **Checkpointing**: Every 30 seconds
- **Micro-batch Interval**: 10-15 seconds
- **Watermark**: 30 seconds for late arrivals

## Security Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Network Security                          │
├─────────────────────────────────────────────────────────────┤
│  - Virtual Network with Private Endpoints                   │
│  - Network Security Groups (NSGs)                           │
│  - Service Endpoints for PaaS services                      │
│  - Firewall rules (IP whitelist)                            │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                   Identity & Access                          │
├─────────────────────────────────────────────────────────────┤
│  - Managed Service Identity (MSI)                           │
│  - Azure AD authentication                                  │
│  - RBAC with least privilege                                │
│  - Service Principal for automation                         │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                   Data Protection                            │
├─────────────────────────────────────────────────────────────┤
│  - Encryption at rest (AES-256)                             │
│  - Encryption in transit (TLS 1.2+)                         │
│  - Key management (Azure Key Vault)                         │
│  - PHI data masking in non-prod                             │
└─────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────┐
│                   Compliance & Audit                         │
├─────────────────────────────────────────────────────────────┤
│  - HIPAA compliance patterns                                │
│  - Audit logging (Azure Monitor)                            │
│  - Data lineage (Azure Purview)                             │
│  - Change tracking (Delta Lake versioning)                  │
└─────────────────────────────────────────────────────────────┘
```

## Monitoring & Alerting

### Key Metrics Tracked
1. **Throughput Metrics**
   - Messages per second (by topic)
   - Processing latency (end-to-end)
   - Consumer lag

2. **Quality Metrics**
   - Data quality failure rate
   - Schema validation errors
   - Duplicate rate

3. **System Health**
   - CPU/Memory utilization
   - Network throughput
   - Error rates

4. **Business Metrics**
   - Critical alerts generated
   - Average time to alert
   - Patient monitoring coverage

### Alert Thresholds
- Consumer lag > 1000 messages → Page on-call
- Processing latency > 10 seconds → Email team
- Error rate > 0.1% → Create incident
- Data quality failure > 5% → Email data owners
