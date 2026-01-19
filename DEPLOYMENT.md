# Deployment Guide - Healthcare Streaming POC

## Prerequisites

### Required Tools
- Azure CLI 2.50+
- Terraform 1.5+
- Python 3.9+
- Docker Desktop
- Git
- Visual Studio Code (recommended)

### Azure Subscription Requirements
- Contributor role or higher
- Sufficient quota for:
  - Event Hubs Standard tier
  - Storage accounts (GRS)
  - Databricks workspace
  - Stream Analytics (3+ SUs)
  - Virtual Network

### Local Development Setup
```bash
# Clone repository
git clone https://github.com/yourusername/healthcare-streaming-poc
cd healthcare-streaming-poc

# Create Python virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt

# Install pre-commit hooks
pre-commit install
```

## Infrastructure Deployment

### Step 1: Azure Authentication

```bash
# Login to Azure
az login

# Set subscription
az account set --subscription "Your Subscription Name"

# Verify
az account show
```

### Step 2: Backend Storage for Terraform State

```bash
# Create resource group for Terraform state
az group create \
  --name rg-terraform-state \
  --location "UK South"

# Create storage account
az storage account create \
  --name stterraformstate \
  --resource-group rg-terraform-state \
  --location "UK South" \
  --sku Standard_LRS \
  --encryption-services blob

# Create container
az storage container create \
  --name tfstate \
  --account-name stterraformstate
```

### Step 3: Deploy Infrastructure with Terraform

```bash
cd infrastructure/terraform

# Initialize Terraform
terraform init

# Create terraform.tfvars
cat > terraform.tfvars << EOF
environment               = "dev"
location                  = "UK South"
eventhub_capacity         = 2
eventhub_max_throughput_units = 10
stream_analytics_units    = 3
allowed_ip_addresses      = ["YOUR_IP/32"]
EOF

# Plan deployment
terraform plan -out=tfplan

# Review plan carefully
terraform show tfplan

# Apply infrastructure
terraform apply tfplan

# Save outputs
terraform output -json > outputs.json
```

### Step 4: Post-Deployment Configuration

```bash
# Get connection strings
EVENTHUB_CONN=$(terraform output -raw eventhub_connection_string)
STORAGE_CONN=$(terraform output -raw storage_connection_string)

# Store in local .env file (DO NOT commit)
cat > .env << EOF
EVENTHUB_CONNECTION_STRING="$EVENTHUB_CONN"
STORAGE_CONNECTION_STRING="$STORAGE_CONN"
KAFKA_BOOTSTRAP_SERVERS="$(terraform output -raw eventhub_namespace).servicebus.windows.net:9093"
EOF
```

## Application Deployment

### Step 1: Deploy Data Generators

```bash
# Navigate to data sources
cd data-sources

# Build Docker images
docker build -t hl7-generator:latest ./hl7-generator
docker build -t vitals-simulator:latest ./iot-device-simulator

# Run locally for testing
docker run -d --name hl7-gen \
  --env-file .env \
  hl7-generator:latest

docker run -d --name vitals-sim \
  --env-file .env \
  vitals-simulator:latest

# View logs
docker logs -f hl7-gen
docker logs -f vitals-sim
```

### Step 2: Deploy Stream Analytics Job

```bash
# Upload query to Stream Analytics
az stream-analytics transformation create \
  --resource-group $(terraform output -raw resource_group_name) \
  --job-name saj-vitals-processor-dev \
  --transformation-name Transformation \
  --saql @streaming/stream-analytics-jobs/vitals_alerting.asaql

# Start the job
az stream-analytics job start \
  --resource-group $(terraform output -raw resource_group_name) \
  --name saj-vitals-processor-dev \
  --output-start-mode JobStartTime
```

### Step 3: Deploy Databricks Notebooks

```bash
# Install Databricks CLI
pip install databricks-cli

# Configure Databricks
databricks configure --token

# Upload notebooks
databricks workspace import_dir \
  ./processing/databricks-notebooks \
  /healthcare-streaming-poc \
  --overwrite

# Create job cluster config
cat > cluster-config.json << EOF
{
  "cluster_name": "streaming-processor",
  "spark_version": "13.3.x-scala2.12",
  "node_type_id": "Standard_DS3_v2",
  "num_workers": 2,
  "autoscale": {
    "min_workers": 2,
    "max_workers": 8
  },
  "spark_conf": {
    "spark.databricks.delta.preview.enabled": "true"
  }
}
EOF

# Create cluster
databricks clusters create --json-file cluster-config.json
```

### Step 4: Schedule Streaming Jobs

```bash
# Create Databricks job for streaming
cat > streaming-job.json << EOF
{
  "name": "Vitals Stream Processor",
  "new_cluster": {
    "cluster_name": "streaming-processor",
    "spark_version": "13.3.x-scala2.12",
    "node_type_id": "Standard_DS3_v2",
    "num_workers": 2
  },
  "spark_python_task": {
    "python_file": "/healthcare-streaming-poc/vitals_stream_processor.py"
  },
  "max_concurrent_runs": 1,
  "timeout_seconds": 0
}
EOF

databricks jobs create --json-file streaming-job.json
databricks jobs run-now --job-id <job-id>
```

## Validation & Testing

### Step 1: Verify Data Ingestion

```bash
# Check Event Hub metrics
az monitor metrics list \
  --resource $(terraform output -raw eventhub_namespace_id) \
  --metric IncomingMessages \
  --interval PT1M \
  --start-time $(date -u -d '5 minutes ago' +%Y-%m-%dT%H:%M:%SZ) \
  --end-time $(date -u +%Y-%m-%dT%H:%M:%SZ)

# Check consumer lag
# (Use Azure Portal Event Hub metrics)
```

### Step 2: Verify Data in Delta Lake

```python
# In Databricks notebook
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# Read Bronze data
bronze_df = spark.read.format("delta").load("abfss://bronze@<storage>.dfs.core.windows.net/vitals")
print(f"Bronze records: {bronze_df.count()}")

# Read Silver data
silver_df = spark.read.format("delta").load("abfss://silver@<storage>.dfs.core.windows.net/vitals")
print(f"Silver records: {silver_df.count()}")

# Check for critical alerts
silver_df.filter("is_critical = true").show(10)
```

### Step 3: Run Integration Tests

```bash
# Run test suite
cd tests
pytest integration-tests/ -v --cov=../ --cov-report=html

# Generate test report
open htmlcov/index.html  # On Mac
```

### Step 4: Load Testing

```bash
# Install load testing tool
pip install locust

# Run load test
cd tests/load-tests
locust -f vitals_load_test.py --host=<eventhub-endpoint>

# Open web UI
open http://localhost:8089
```

## Monitoring Setup

### Step 1: Configure Application Insights

```bash
# Get instrumentation key
INSTRUMENTATION_KEY=$(terraform output -raw app_insights_instrumentation_key)

# Add to application config
# (Already configured in Python producers)
```

### Step 2: Create Monitoring Dashboard

```bash
# Deploy pre-built dashboard
az portal dashboard create \
  --resource-group $(terraform output -raw resource_group_name) \
  --name healthcare-streaming-dashboard \
  --input-path ./monitoring/dashboards/main-dashboard.json
```

### Step 3: Configure Alerts

```bash
# Consumer lag alert
az monitor metrics alert create \
  --name high-consumer-lag \
  --resource-group $(terraform output -raw resource_group_name) \
  --scopes $(terraform output -raw eventhub_namespace_id) \
  --condition "avg ConsumerLag > 1000" \
  --window-size 5m \
  --evaluation-frequency 1m \
  --action alert-action-group

# Processing latency alert
az monitor metrics alert create \
  --name high-latency \
  --resource-group $(terraform output -raw resource_group_name) \
  --scopes $(terraform output -raw stream_analytics_job_id) \
  --condition "avg Watermark Delay > 10000" \
  --window-size 5m \
  --evaluation-frequency 1m
```

## Production Deployment Checklist

### Pre-Deployment
- [ ] Security review completed
- [ ] Capacity planning validated
- [ ] Disaster recovery plan documented
- [ ] Runbooks created
- [ ] On-call rotation established
- [ ] Cost estimates approved
- [ ] Compliance requirements verified

### Deployment
- [ ] Infrastructure deployed in production
- [ ] Network connectivity verified
- [ ] Security groups configured
- [ ] SSL certificates installed
- [ ] Monitoring configured
- [ ] Alerts tested
- [ ] Backup strategy implemented
- [ ] CI/CD pipeline configured

### Post-Deployment
- [ ] Health checks passing
- [ ] End-to-end tests executed
- [ ] Performance baseline established
- [ ] Documentation updated
- [ ] Team training completed
- [ ] Handover to operations
- [ ] Post-implementation review scheduled

## Troubleshooting

### Common Issues

#### Issue: Consumer Lag Increasing
```bash
# Check consumer group status
az eventhubs eventhub consumer-group show \
  --resource-group $(terraform output -raw resource_group_name) \
  --namespace-name $(terraform output -raw eventhub_namespace) \
  --eventhub-name patient-vitals \
  --name databricks-cg

# Solution: Scale out consumers or increase throughput units
az eventhubs namespace update \
  --resource-group $(terraform output -raw resource_group_name) \
  --name $(terraform output -raw eventhub_namespace) \
  --capacity 4
```

#### Issue: Stream Analytics Job Failing
```bash
# Check job status
az stream-analytics job show \
  --resource-group $(terraform output -raw resource_group_name) \
  --name saj-vitals-processor-dev

# View diagnostic logs
az monitor diagnostic-settings show \
  --resource $(terraform output -raw stream_analytics_job_id)

# Restart job
az stream-analytics job stop && az stream-analytics job start
```

#### Issue: Delta Lake Write Errors
```python
# In Databricks
# Check for schema evolution issues
spark.sql("DESCRIBE HISTORY delta.`/path/to/table`").show()

# Repair table
spark.sql("MSCK REPAIR TABLE table_name")

# Restore to previous version if needed
spark.sql("RESTORE TABLE table_name TO VERSION AS OF 10")
```

## Cost Optimization

### Reduce Costs in Dev/Test
```bash
# Pause Databricks cluster when not in use
databricks clusters delete --cluster-id <cluster-id>

# Reduce Event Hub throughput units
az eventhubs namespace update --capacity 1

# Use cool storage tier for older data
az storage blob tier set \
  --account-name $(terraform output -raw storage_account_name) \
  --container-name gold \
  --name "year=2024/month=01/*" \
  --tier Cool
```

### Production Cost Management
- Enable auto-scaling for Event Hubs
- Set up budget alerts
- Implement data lifecycle policies
- Use reserved capacity for predictable workloads
- Archive old data to cold storage

## Security Hardening

### Additional Security Steps

1. **Enable Private Endpoints**
```bash
# For Storage Account
az network private-endpoint create \
  --resource-group $(terraform output -raw resource_group_name) \
  --name pe-storage \
  --vnet-name $(terraform output -raw vnet_name) \
  --subnet default \
  --private-connection-resource-id $(terraform output -raw storage_account_id) \
  --group-id blob \
  --connection-name storage-connection
```

2. **Rotate Secrets**
```bash
# Regenerate Event Hub keys quarterly
az eventhubs namespace authorization-rule keys renew \
  --resource-group $(terraform output -raw resource_group_name) \
  --namespace-name $(terraform output -raw eventhub_namespace) \
  --name RootManageSharedAccessKey \
  --key PrimaryKey
```

3. **Enable Audit Logging**
```bash
# Enable diagnostic settings for all resources
az monitor diagnostic-settings create \
  --resource $(terraform output -raw eventhub_namespace_id) \
  --name audit-logs \
  --logs '[{"category": "OperationalLogs", "enabled": true}]' \
  --workspace $(terraform output -raw log_analytics_workspace_id)
```

## Backup & Disaster Recovery

### Backup Strategy
- Event Hub capture to ADLS (enabled by default)
- Delta Lake time travel (30-day retention)
- Terraform state backup
- Configuration backup in Git

### Recovery Procedures

#### Scenario 1: Region Failure
1. Switch to secondary region (if geo-replicated)
2. Update DNS entries
3. Restore data from backup
4. Validate data integrity

#### Scenario 2: Data Corruption
1. Identify corruption timestamp
2. Stop streaming jobs
3. Restore Delta table to previous version
4. Replay events from Event Hub capture
5. Restart streaming jobs

## Support & Maintenance

### Regular Maintenance Tasks

**Daily**
- Monitor dashboards
- Review critical alerts
- Check consumer lag

**Weekly**
- Review error logs
- Analyze performance trends
- Validate data quality metrics

**Monthly**
- Update dependencies
- Review and optimize queries
- Capacity planning review
- Cost analysis
- Security patching

### Getting Help

**Documentation**: `/docs` directory in repo
**Runbooks**: `/docs/runbooks`
**Architecture Diagrams**: `/docs/architecture`
**Contact**: data-engineering-team@example.com
**On-Call**: PagerDuty #healthcare-streaming
