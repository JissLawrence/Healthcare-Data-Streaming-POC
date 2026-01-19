# Quick Start Guide - Healthcare Streaming POC

## 5-Minute Demo Setup

### Prerequisites
- Docker Desktop installed
- Python 3.9+ installed
- 8GB RAM available

### Step 1: Start Local Environment (2 minutes)

```bash
# Clone or navigate to the project
cd healthcare-streaming-poc

# Start all services
docker-compose up -d

# Wait for services to be ready (30 seconds)
docker-compose ps

# Expected output: All services showing "Up" status
```

### Step 2: Verify Services (1 minute)

```bash
# Check Kafka is running
curl http://localhost:8080  # Kafka UI

# Check if topics were created
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Step 3: Start Data Generators (1 minute)

```bash
# Terminal 1 - Start HL7 generator
docker-compose logs -f hl7-generator

# Terminal 2 - Start Vitals simulator
docker-compose logs -f vitals-simulator

# You should see messages being produced every few seconds
```

### Step 4: Monitor Data Flow (1 minute)

Open in browser:
- **Kafka UI**: http://localhost:8080
- **Grafana**: http://localhost:3000 (admin/admin)
- **Jupyter**: http://localhost:8888

Navigate in Kafka UI:
1. Click "Topics"
2. Click "patient-vitals"
3. Click "Messages"
4. See real-time vitals data streaming

### What's Running

```
Service              Port    Purpose
─────────────────────────────────────────────────
Kafka                9092    Message streaming
Kafka UI             8080    Kafka monitoring
Zookeeper            2181    Kafka coordination
Schema Registry      8081    Schema management
PostgreSQL           5432    Metadata storage
MinIO                9000    S3-compatible storage
Jupyter              8888    Interactive notebooks
Grafana              3000    Monitoring dashboards
Prometheus           9090    Metrics collection
HL7 Generator        -       Produces HL7 messages
Vitals Simulator     -       Produces patient vitals
```

## Azure Deployment (10 minutes)

### Quick Azure Setup

```bash
# 1. Login to Azure
az login

# 2. Set subscription
az account set --subscription "Your Subscription"

# 3. Deploy infrastructure
cd infrastructure/terraform
terraform init
terraform apply -auto-approve

# 4. Get connection strings
terraform output -json > outputs.json
```

### Configure Environment

```bash
# Create .env file with Azure credentials
cat > .env << EOF
EVENTHUB_CONNECTION_STRING="$(terraform output -raw eventhub_connection_string)"
STORAGE_CONNECTION_STRING="$(terraform output -raw storage_connection_string)"
KAFKA_BOOTSTRAP_SERVERS="$(terraform output -raw eventhub_namespace).servicebus.windows.net:9093"
EOF
```

### Start Streaming to Azure

```bash
# Update data generators to use Azure Event Hubs
export $(cat .env | xargs)

# Run HL7 generator
python data-sources/hl7-generator/hl7_producer.py &

# Run vitals simulator
python data-sources/iot-device-simulator/vitals_producer.py &
```

## Common Commands

### Docker Management
```bash
# Start all services
docker-compose up -d

# Stop all services
docker-compose down

# View logs
docker-compose logs -f [service-name]

# Restart a service
docker-compose restart [service-name]

# Remove all data and start fresh
docker-compose down -v
```

### Kafka Operations
```bash
# List topics
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092

# Create topic manually
docker exec -it kafka kafka-topics --create \
  --bootstrap-server localhost:9092 \
  --topic test-topic \
  --partitions 3 \
  --replication-factor 1

# Consume messages
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic patient-vitals \
  --from-beginning
```

### Testing Data Generation
```bash
# Test HL7 generator standalone
cd data-sources/hl7-generator
python hl7_producer.py

# Test vitals simulator standalone
cd data-sources/iot-device-simulator
python vitals_producer.py

# View generated messages
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic patient-vitals \
  --max-messages 5
```

## Troubleshooting

### Services Won't Start
```bash
# Check Docker resources
docker system df

# Increase Docker memory to 8GB in Docker Desktop settings
# Restart Docker Desktop

# Clean up old containers
docker system prune -a
```

### No Messages in Kafka
```bash
# Check if producers are running
docker-compose ps

# Check producer logs
docker-compose logs hl7-generator
docker-compose logs vitals-simulator

# Verify Kafka connectivity
docker exec -it kafka kafka-broker-api-versions --bootstrap-server localhost:9092
```

### Jupyter Notebooks Won't Load
```bash
# Get Jupyter token
docker-compose logs jupyter | grep token

# Or use configured no-password access
# Open: http://localhost:8888
```

## Demo Scenarios

### Scenario 1: Real-Time Vitals Monitoring
1. Open Kafka UI (http://localhost:8080)
2. Navigate to `patient-vitals` topic
3. View incoming messages in real-time
4. Notice critical alerts (is_critical: true)
5. Observe different patient scenarios

### Scenario 2: HL7 Message Processing
1. Open Kafka UI
2. Navigate to `hl7-messages` topic
3. View ADT (admission/discharge/transfer) messages
4. View ORU (lab results) messages
5. Observe HL7v2 pipe-delimited format

### Scenario 3: Alert Generation
1. Open Kafka UI
2. Navigate to `clinical-alerts` topic
3. View critical condition alerts
4. Notice alert reasons (TACHYCARDIA, HYPOXEMIA, etc.)
5. Observe severity levels

## Sample Data Exploration

### Using Kafka UI
1. Open http://localhost:8080
2. Click "Topics" → "patient-vitals"
3. Click "Messages" tab
4. See JSON format with structure:
```json
{
  "device_id": "MON-1234",
  "patient_id": "P123456",
  "timestamp": "2024-01-19T14:30:15",
  "vitals": {
    "heart_rate": 85,
    "blood_pressure": {
      "systolic": 120,
      "diastolic": 80
    },
    "oxygen_saturation": 97.5,
    "respiratory_rate": 16,
    "temperature": 36.8
  },
  "is_critical": false
}
```

### Using Jupyter
1. Open http://localhost:8888
2. Create new notebook
3. Run this code:
```python
from confluent_kafka import Consumer

consumer = Consumer({
    'bootstrap.servers': 'kafka:29092',
    'group.id': 'jupyter-consumer',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe(['patient-vitals'])

# Read 10 messages
for i in range(10):
    msg = consumer.poll(1.0)
    if msg is not None:
        print(f"Message {i}: {msg.value().decode('utf-8')}")
```

## Performance Testing

### Load Test
```bash
# Increase message rate in docker-compose.yml
# For hl7-generator:
environment:
  EVENTS_PER_MINUTE: 300  # Increase from 60

# For vitals-simulator:
environment:
  NUM_PATIENTS: 100  # Increase from 20
  READING_INTERVAL: 2  # Decrease from 5

# Restart services
docker-compose restart hl7-generator vitals-simulator

# Monitor performance
docker stats
```

### Monitor Kafka Performance
1. Open Kafka UI
2. Go to "Brokers" tab
3. Monitor:
   - Messages per second
   - Bytes in/out
   - Under-replicated partitions

## Next Steps

### Local Development
1. Modify data generators to add new scenarios
2. Create custom Jupyter notebooks for analysis
3. Experiment with different Kafka configurations
4. Add new topics for additional data sources

### Azure Deployment
1. Follow DEPLOYMENT.md for full Azure setup
2. Configure Stream Analytics job
3. Deploy Databricks notebooks
4. Set up Power BI dashboards

### Production Readiness
1. Review security configurations
2. Implement monitoring and alerts
3. Configure backup and disaster recovery
4. Perform load testing
5. Document runbooks

## Learning Resources

### Within This Project
- `/docs/architecture/system-architecture.md` - Detailed architecture
- `/docs/DEPLOYMENT.md` - Full deployment guide
- `/processing/` - Stream processing examples
- `/infrastructure/` - Infrastructure as code

### External Resources
- [Kafka Documentation](https://kafka.apache.org/documentation/)
- [Delta Lake](https://delta.io/)
- [Azure Event Hubs](https://docs.microsoft.com/en-us/azure/event-hubs/)
- [PySpark Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)

## Support

For issues or questions:
1. Check logs: `docker-compose logs [service]`
2. Review documentation in `/docs`
3. Check GitHub issues (if published)
4. Contact: data-engineering-team@example.com

---

**Tip**: Start simple with the local Docker setup, verify everything works, then proceed to Azure deployment for the full experience.
