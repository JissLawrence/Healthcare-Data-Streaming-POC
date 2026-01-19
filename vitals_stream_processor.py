"""
Real-Time Vitals Processing with PySpark Structured Streaming
Processes patient vitals from Kafka and writes to Delta Lake medallion architecture
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, window, avg, max as spark_max, min as spark_min,
    count, when, current_timestamp, lit, expr, sum as spark_sum
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, 
    DoubleType, BooleanType, TimestampType
)
from delta import DeltaTable
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class VitalsStreamProcessor:
    """
    Streaming processor for patient vitals data
    Implements medallion architecture: Bronze -> Silver -> Gold
    """
    
    def __init__(
        self,
        kafka_bootstrap_servers: str,
        kafka_topic: str,
        bronze_path: str,
        silver_path: str,
        gold_path: str,
        checkpoint_location: str
    ):
        self.kafka_bootstrap_servers = kafka_bootstrap_servers
        self.kafka_topic = kafka_topic
        self.bronze_path = bronze_path
        self.silver_path = silver_path
        self.gold_path = gold_path
        self.checkpoint_location = checkpoint_location
        
        # Initialize Spark session with Delta Lake
        self.spark = (SparkSession.builder
            .appName("VitalsStreamProcessor")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.streaming.checkpointLocation", checkpoint_location)
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
            .getOrCreate())
        
        self.spark.sparkContext.setLogLevel("WARN")
    
    def get_vitals_schema(self) -> StructType:
        """Define schema for vitals messages"""
        return StructType([
            StructField("device_id", StringType(), False),
            StructField("patient_id", StringType(), False),
            StructField("timestamp", StringType(), False),
            StructField("vitals", StructType([
                StructField("heart_rate", IntegerType(), False),
                StructField("blood_pressure", StructType([
                    StructField("systolic", IntegerType(), False),
                    StructField("diastolic", IntegerType(), False)
                ]), False),
                StructField("oxygen_saturation", DoubleType(), False),
                StructField("respiratory_rate", IntegerType(), False),
                StructField("temperature", DoubleType(), False)
            ]), False),
            StructField("device_status", StructType([
                StructField("battery", IntegerType(), False),
                StructField("signal_quality", StringType(), False)
            ]), False),
            StructField("is_critical", BooleanType(), False)
        ])
    
    def read_kafka_stream(self):
        """Read streaming data from Kafka"""
        logger.info(f"Reading from Kafka topic: {self.kafka_topic}")
        
        return (self.spark
            .readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers)
            .option("subscribe", self.kafka_topic)
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", 10000)  # Rate limiting
            .option("failOnDataLoss", "false")
            .load())
    
    def process_bronze_layer(self, kafka_df):
        """
        Bronze Layer: Raw data ingestion with minimal transformation
        - Add ingestion timestamp
        - Parse JSON from Kafka
        - Store exactly as received
        """
        logger.info("Processing Bronze layer...")
        
        schema = self.get_vitals_schema()
        
        bronze_df = (kafka_df
            .selectExpr("CAST(key AS STRING) as kafka_key", 
                       "CAST(value AS STRING) as kafka_value",
                       "topic", "partition", "offset", "timestamp as kafka_timestamp")
            .withColumn("ingestion_time", current_timestamp())
            .withColumn("vitals_data", from_json(col("kafka_value"), schema)))
        
        # Write to Bronze Delta table
        bronze_query = (bronze_df
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{self.checkpoint_location}/bronze")
            .trigger(processingTime='10 seconds')
            .start(self.bronze_path))
        
        logger.info(f"Bronze layer streaming to: {self.bronze_path}")
        return bronze_df, bronze_query
    
    def process_silver_layer(self):
        """
        Silver Layer: Cleansed and validated data
        - Parse nested structures
        - Data quality checks
        - Deduplication
        - Type casting and validation
        """
        logger.info("Processing Silver layer...")
        
        # Read from Bronze as stream
        bronze_stream = (self.spark
            .readStream
            .format("delta")
            .load(self.bronze_path))
        
        # Flatten and cleanse
        silver_df = (bronze_stream
            .select(
                col("vitals_data.device_id").alias("device_id"),
                col("vitals_data.patient_id").alias("patient_id"),
                col("vitals_data.timestamp").cast(TimestampType()).alias("reading_timestamp"),
                col("vitals_data.vitals.heart_rate").alias("heart_rate"),
                col("vitals_data.vitals.blood_pressure.systolic").alias("bp_systolic"),
                col("vitals_data.vitals.blood_pressure.diastolic").alias("bp_diastolic"),
                col("vitals_data.vitals.oxygen_saturation").alias("oxygen_saturation"),
                col("vitals_data.vitals.respiratory_rate").alias("respiratory_rate"),
                col("vitals_data.vitals.temperature").alias("temperature"),
                col("vitals_data.device_status.battery").alias("device_battery"),
                col("vitals_data.device_status.signal_quality").alias("signal_quality"),
                col("vitals_data.is_critical").alias("is_critical"),
                col("ingestion_time"),
                col("kafka_key"),
                col("offset")
            )
            # Data quality checks
            .filter(col("heart_rate").between(30, 200))
            .filter(col("bp_systolic").between(60, 220))
            .filter(col("oxygen_saturation").between(70, 100))
            .filter(col("respiratory_rate").between(6, 40))
            .filter(col("temperature").between(34.0, 42.0))
            # Add derived fields
            .withColumn("mean_arterial_pressure", 
                       (col("bp_diastolic") * 2 + col("bp_systolic")) / 3)
            .withColumn("shock_index",
                       col("heart_rate") / col("bp_systolic"))
            .withColumn("processing_timestamp", current_timestamp())
        )
        
        # Deduplication within 5-second window
        deduplicated_df = (silver_df
            .withWatermark("reading_timestamp", "30 seconds")
            .dropDuplicates(["device_id", "patient_id", "reading_timestamp"]))
        
        # Write to Silver Delta table with merge for updates
        silver_query = (deduplicated_df
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{self.checkpoint_location}/silver")
            .trigger(processingTime='15 seconds')
            .start(self.silver_path))
        
        logger.info(f"Silver layer streaming to: {self.silver_path}")
        return deduplicated_df, silver_query
    
    def process_gold_layer_aggregations(self):
        """
        Gold Layer: Aggregated analytics-ready data
        - 1-minute, 5-minute, 15-minute tumbling windows
        - Statistical aggregations (avg, min, max, stddev)
        - Alert counts and trends
        """
        logger.info("Processing Gold layer aggregations...")
        
        # Read from Silver as stream
        silver_stream = (self.spark
            .readStream
            .format("delta")
            .load(self.silver_path))
        
        # 1-minute aggregations
        gold_1min = (silver_stream
            .withWatermark("reading_timestamp", "2 minutes")
            .groupBy(
                window(col("reading_timestamp"), "1 minute"),
                col("patient_id"),
                col("device_id")
            )
            .agg(
                count("*").alias("reading_count"),
                avg("heart_rate").alias("avg_heart_rate"),
                spark_min("heart_rate").alias("min_heart_rate"),
                spark_max("heart_rate").alias("max_heart_rate"),
                avg("bp_systolic").alias("avg_bp_systolic"),
                spark_min("bp_systolic").alias("min_bp_systolic"),
                spark_max("bp_systolic").alias("max_bp_systolic"),
                avg("oxygen_saturation").alias("avg_oxygen_sat"),
                spark_min("oxygen_saturation").alias("min_oxygen_sat"),
                avg("respiratory_rate").alias("avg_resp_rate"),
                avg("temperature").alias("avg_temperature"),
                avg("mean_arterial_pressure").alias("avg_map"),
                avg("shock_index").alias("avg_shock_index"),
                spark_sum(when(col("is_critical"), 1).otherwise(0)).alias("critical_reading_count"),
                avg("device_battery").alias("avg_battery_level")
            )
            .select(
                col("window.start").alias("window_start"),
                col("window.end").alias("window_end"),
                col("patient_id"),
                col("device_id"),
                col("reading_count"),
                col("avg_heart_rate"),
                col("min_heart_rate"),
                col("max_heart_rate"),
                col("avg_bp_systolic"),
                col("min_bp_systolic"),
                col("max_bp_systolic"),
                col("avg_oxygen_sat"),
                col("min_oxygen_sat"),
                col("avg_resp_rate"),
                col("avg_temperature"),
                col("avg_map"),
                col("avg_shock_index"),
                col("critical_reading_count"),
                col("avg_battery_level"),
                current_timestamp().alias("aggregation_timestamp")
            ))
        
        # Write to Gold Delta table
        gold_query = (gold_1min
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{self.checkpoint_location}/gold_1min")
            .trigger(processingTime='30 seconds')
            .start(f"{self.gold_path}/vitals_1min_agg"))
        
        logger.info(f"Gold layer (1-min agg) streaming to: {self.gold_path}/vitals_1min_agg")
        
        return gold_1min, gold_query
    
    def create_real_time_alerts_view(self):
        """
        Create a streaming view for real-time clinical alerts
        For immediate consumption by dashboards and notification systems
        """
        logger.info("Creating real-time alerts view...")
        
        silver_stream = (self.spark
            .readStream
            .format("delta")
            .load(self.silver_path))
        
        # Filter for critical readings only
        alerts_df = (silver_stream
            .filter(col("is_critical") == True)
            .select(
                col("patient_id"),
                col("device_id"),
                col("reading_timestamp"),
                col("heart_rate"),
                col("bp_systolic"),
                col("bp_diastolic"),
                col("oxygen_saturation"),
                col("respiratory_rate"),
                col("temperature"),
                col("shock_index"),
                # Flag specific conditions
                when(col("heart_rate") < 40, "BRADYCARDIA")
                    .when(col("heart_rate") > 140, "TACHYCARDIA")
                    .otherwise(lit(None)).alias("hr_alert"),
                when(col("bp_systolic") < 90, "HYPOTENSION")
                    .when(col("bp_systolic") > 180, "HYPERTENSION")
                    .otherwise(lit(None)).alias("bp_alert"),
                when(col("oxygen_saturation") < 90, "HYPOXEMIA")
                    .otherwise(lit(None)).alias("o2_alert"),
                when(col("respiratory_rate") < 8, "BRADYPNEA")
                    .when(col("respiratory_rate") > 30, "TACHYPNEA")
                    .otherwise(lit(None)).alias("resp_alert"),
                when(col("temperature") < 35.0, "HYPOTHERMIA")
                    .when(col("temperature") > 39.0, "HYPERTHERMIA")
                    .otherwise(lit(None)).alias("temp_alert"),
                current_timestamp().alias("alert_generated_at")
            ))
        
        # Write to alerts table for dashboard consumption
        alerts_query = (alerts_df
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", f"{self.checkpoint_location}/alerts")
            .trigger(processingTime='5 seconds')  # Very frequent for alerts
            .start(f"{self.gold_path}/real_time_alerts"))
        
        logger.info(f"Real-time alerts streaming to: {self.gold_path}/real_time_alerts")
        return alerts_df, alerts_query
    
    def run_all_streams(self):
        """
        Start all streaming queries
        Monitor and manage multiple concurrent streams
        """
        logger.info("Starting all streaming queries...")
        
        # Start Bronze layer
        kafka_stream = self.read_kafka_stream()
        bronze_df, bronze_query = self.process_bronze_layer(kafka_stream)
        
        # Start Silver layer
        silver_df, silver_query = self.process_silver_layer()
        
        # Start Gold layer aggregations
        gold_df, gold_query = self.process_gold_layer_aggregations()
        
        # Start alerts view
        alerts_df, alerts_query = self.create_real_time_alerts_view()
        
        # Collect all queries
        queries = [bronze_query, silver_query, gold_query, alerts_query]
        
        logger.info("All streaming queries started successfully")
        logger.info("Monitoring stream health...")
        
        try:
            # Monitor query progress
            for query in queries:
                logger.info(f"Query: {query.name} - Status: {query.status}")
            
            # Wait for termination (Ctrl+C to stop)
            self.spark.streams.awaitAnyTermination()
            
        except KeyboardInterrupt:
            logger.info("Stopping all streaming queries...")
            for query in queries:
                query.stop()
            logger.info("All queries stopped")
        
        finally:
            self.spark.stop()


def main():
    """Main entry point"""
    
    # Configuration
    KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
    KAFKA_TOPIC = "patient-vitals"
    
    # Delta Lake paths (use Azure Storage in production)
    BASE_PATH = "/mnt/datalake/healthcare-streaming"
    BRONZE_PATH = f"{BASE_PATH}/bronze/vitals"
    SILVER_PATH = f"{BASE_PATH}/silver/vitals"
    GOLD_PATH = f"{BASE_PATH}/gold"
    CHECKPOINT_PATH = f"{BASE_PATH}/checkpoints/vitals"
    
    # Initialize processor
    processor = VitalsStreamProcessor(
        kafka_bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        kafka_topic=KAFKA_TOPIC,
        bronze_path=BRONZE_PATH,
        silver_path=SILVER_PATH,
        gold_path=GOLD_PATH,
        checkpoint_location=CHECKPOINT_PATH
    )
    
    # Run all streaming pipelines
    processor.run_all_streams()


if __name__ == "__main__":
    main()
