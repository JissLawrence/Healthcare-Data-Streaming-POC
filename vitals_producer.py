"""
IoT Patient Vitals Simulator for Healthcare Streaming POC
Simulates real-time patient monitoring devices sending vitals data
"""

import json
import random
import time
import math
from datetime import datetime
from typing import Dict, List, Tuple
import logging
from dataclasses import dataclass, asdict
from confluent_kafka import Producer
import uuid

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class VitalSigns:
    """Patient vital signs from monitoring device"""
    device_id: str
    patient_id: str
    timestamp: str
    heart_rate: int
    blood_pressure_systolic: int
    blood_pressure_diastolic: int
    oxygen_saturation: float
    respiratory_rate: int
    temperature: float
    device_battery: int
    signal_quality: str
    
    def is_critical(self) -> bool:
        """Check if any vital sign is in critical range"""
        critical_conditions = [
            self.heart_rate < 40 or self.heart_rate > 140,
            self.blood_pressure_systolic < 90 or self.blood_pressure_systolic > 180,
            self.oxygen_saturation < 90,
            self.respiratory_rate < 8 or self.respiratory_rate > 30,
            self.temperature < 35.0 or self.temperature > 39.0
        ]
        return any(critical_conditions)
    
    def get_alert_reasons(self) -> List[str]:
        """Get list of critical conditions"""
        alerts = []
        if self.heart_rate < 40:
            alerts.append("BRADYCARDIA")
        elif self.heart_rate > 140:
            alerts.append("TACHYCARDIA")
            
        if self.blood_pressure_systolic < 90:
            alerts.append("HYPOTENSION")
        elif self.blood_pressure_systolic > 180:
            alerts.append("HYPERTENSION")
            
        if self.oxygen_saturation < 90:
            alerts.append("HYPOXEMIA")
            
        if self.respiratory_rate < 8:
            alerts.append("BRADYPNEA")
        elif self.respiratory_rate > 30:
            alerts.append("TACHYPNEA")
            
        if self.temperature < 35.0:
            alerts.append("HYPOTHERMIA")
        elif self.temperature > 39.0:
            alerts.append("HYPERTHERMIA")
            
        return alerts


class PatientSimulator:
    """
    Simulates a patient's vital signs over time with realistic patterns
    Includes normal variation, circadian rhythms, and clinical scenarios
    """
    
    def __init__(self, patient_id: str, scenario: str = "stable"):
        self.patient_id = patient_id
        self.device_id = f"MON-{random.randint(1000, 9999)}"
        self.scenario = scenario
        self.time_offset = 0
        
        # Baseline vitals (normal ranges)
        self.baseline = {
            "heart_rate": random.randint(60, 80),
            "bp_systolic": random.randint(110, 130),
            "bp_diastolic": random.randint(70, 85),
            "oxygen_sat": random.uniform(96.0, 99.0),
            "respiratory_rate": random.randint(12, 18),
            "temperature": random.uniform(36.5, 37.2)
        }
        
        # Scenario-specific trends
        self.deterioration_rate = 0
        if scenario == "deteriorating":
            self.deterioration_rate = 0.02  # 2% per reading
        elif scenario == "sepsis":
            self.deterioration_rate = 0.03
            self.baseline["heart_rate"] = 95  # Start elevated
            self.baseline["temperature"] = 37.8
    
    def generate_reading(self) -> VitalSigns:
        """Generate next vital signs reading with realistic variation"""
        
        # Add circadian variation (heart rate lower at night, etc.)
        hour_of_day = datetime.now().hour
        circadian_hr_modifier = -5 if 0 <= hour_of_day < 6 else 0
        
        # Random biological variation
        hr_variation = random.gauss(0, 3)
        bp_variation = random.gauss(0, 5)
        
        # Apply deterioration trend if applicable
        if self.scenario == "deteriorating":
            self.baseline["heart_rate"] += self.deterioration_rate * self.baseline["heart_rate"]
            self.baseline["bp_systolic"] -= self.deterioration_rate * self.baseline["bp_systolic"]
            self.baseline["oxygen_sat"] -= self.deterioration_rate * 0.5
            
        elif self.scenario == "sepsis":
            # Sepsis pattern: increasing HR and temp, decreasing BP
            self.baseline["heart_rate"] += 0.5
            self.baseline["bp_systolic"] -= 0.3
            self.baseline["temperature"] += 0.01
            self.baseline["respiratory_rate"] += 0.05
        
        # Calculate actual values with noise
        heart_rate = int(self.baseline["heart_rate"] + hr_variation + circadian_hr_modifier)
        bp_systolic = int(self.baseline["bp_systolic"] + bp_variation)
        bp_diastolic = int(self.baseline["bp_diastolic"] + bp_variation * 0.6)
        oxygen_sat = round(self.baseline["oxygen_sat"] + random.gauss(0, 0.5), 1)
        respiratory_rate = int(self.baseline["respiratory_rate"] + random.gauss(0, 1))
        temperature = round(self.baseline["temperature"] + random.gauss(0, 0.1), 1)
        
        # Device metadata
        battery = random.randint(75, 100) if self.time_offset < 1000 else random.randint(20, 100)
        signal_quality = random.choices(
            ["EXCELLENT", "GOOD", "FAIR", "POOR"],
            weights=[0.7, 0.2, 0.08, 0.02]
        )[0]
        
        self.time_offset += 1
        
        return VitalSigns(
            device_id=self.device_id,
            patient_id=self.patient_id,
            timestamp=datetime.now().isoformat(),
            heart_rate=max(30, min(200, heart_rate)),  # Clamp to realistic ranges
            blood_pressure_systolic=max(60, min(220, bp_systolic)),
            blood_pressure_diastolic=max(40, min(140, bp_diastolic)),
            oxygen_saturation=max(70.0, min(100.0, oxygen_sat)),
            respiratory_rate=max(6, min(40, respiratory_rate)),
            temperature=max(34.0, min(42.0, temperature)),
            device_battery=battery,
            signal_quality=signal_quality
        )


class IoTVitalsProducer:
    """Kafka producer for patient vitals streaming"""
    
    def __init__(self, bootstrap_servers: str, vitals_topic: str, alerts_topic: str):
        self.vitals_topic = vitals_topic
        self.alerts_topic = alerts_topic
        
        self.producer_config = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'iot-vitals-producer',
            'acks': '1',  # Leader acknowledgment only for low latency
            'compression.type': 'lz4',
            'linger.ms': 10,  # Low latency for real-time data
            'batch.size': 16384
        }
        
        self.producer = Producer(self.producer_config)
        self.message_count = 0
        self.alert_count = 0
        
    def delivery_report(self, err, msg):
        """Callback for message delivery confirmation"""
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            if msg.topic() == self.alerts_topic:
                logger.warning(f"ALERT delivered to {msg.topic()} at offset {msg.offset()}")
    
    def send_vitals(self, vitals: VitalSigns):
        """Send vitals reading to Kafka"""
        try:
            message = {
                "device_id": vitals.device_id,
                "patient_id": vitals.patient_id,
                "timestamp": vitals.timestamp,
                "vitals": {
                    "heart_rate": vitals.heart_rate,
                    "blood_pressure": {
                        "systolic": vitals.blood_pressure_systolic,
                        "diastolic": vitals.blood_pressure_diastolic
                    },
                    "oxygen_saturation": vitals.oxygen_saturation,
                    "respiratory_rate": vitals.respiratory_rate,
                    "temperature": vitals.temperature
                },
                "device_status": {
                    "battery": vitals.device_battery,
                    "signal_quality": vitals.signal_quality
                },
                "is_critical": vitals.is_critical()
            }
            
            # Send to vitals topic
            self.producer.produce(
                topic=self.vitals_topic,
                key=vitals.patient_id.encode('utf-8'),
                value=json.dumps(message).encode('utf-8'),
                callback=self.delivery_report
            )
            
            self.message_count += 1
            
            # If critical, also send to alerts topic
            if vitals.is_critical():
                alert_message = {
                    "alert_id": str(uuid.uuid4()),
                    "alert_type": "CRITICAL_VITALS",
                    "severity": "HIGH",
                    "timestamp": vitals.timestamp,
                    "patient_id": vitals.patient_id,
                    "device_id": vitals.device_id,
                    "conditions": vitals.get_alert_reasons(),
                    "vitals_snapshot": message["vitals"],
                    "requires_immediate_attention": True
                }
                
                self.producer.produce(
                    topic=self.alerts_topic,
                    key=vitals.patient_id.encode('utf-8'),
                    value=json.dumps(alert_message).encode('utf-8'),
                    callback=self.delivery_report
                )
                
                self.alert_count += 1
                logger.warning(
                    f"CRITICAL ALERT - Patient {vitals.patient_id}: "
                    f"{', '.join(vitals.get_alert_reasons())}"
                )
            
            self.producer.poll(0)
            
        except Exception as e:
            logger.error(f"Error sending vitals: {e}")
    
    def simulate_ward(
        self,
        num_patients: int = 20,
        duration_seconds: int = 600,
        reading_interval: int = 5
    ):
        """
        Simulate a hospital ward with multiple patients
        
        Args:
            num_patients: Number of patients to simulate
            duration_seconds: How long to run simulation
            reading_interval: Seconds between readings per patient
        """
        logger.info(f"Starting IoT simulation for {num_patients} patients")
        logger.info(f"Duration: {duration_seconds}s, Reading interval: {reading_interval}s")
        
        # Create patient simulators with different scenarios
        scenarios = ["stable"] * 15 + ["deteriorating"] * 3 + ["sepsis"] * 2
        random.shuffle(scenarios)
        
        simulators = [
            PatientSimulator(
                patient_id=f"P{random.randint(100000, 999999)}",
                scenario=scenarios[i] if i < len(scenarios) else "stable"
            )
            for i in range(num_patients)
        ]
        
        logger.info("Patient scenarios:")
        for sim in simulators:
            if sim.scenario != "stable":
                logger.info(f"  Patient {sim.patient_id}: {sim.scenario.upper()}")
        
        start_time = time.time()
        
        try:
            while (time.time() - start_time) < duration_seconds:
                iteration_start = time.time()
                
                # Generate readings for all patients
                for simulator in simulators:
                    vitals = simulator.generate_reading()
                    self.send_vitals(vitals)
                
                # Log progress
                elapsed = time.time() - start_time
                if self.message_count % 100 == 0:
                    rate = self.message_count / elapsed
                    logger.info(
                        f"Readings: {self.message_count} | Alerts: {self.alert_count} | "
                        f"Rate: {rate:.1f} msg/sec"
                    )
                
                # Sleep to maintain reading interval
                iteration_time = time.time() - iteration_start
                sleep_time = max(0, reading_interval - iteration_time)
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            logger.info("Simulation interrupted by user")
        finally:
            self.producer.flush()
            elapsed = time.time() - start_time
            logger.info(f"\nSimulation Summary:")
            logger.info(f"  Duration: {elapsed:.1f} seconds")
            logger.info(f"  Total readings: {self.message_count}")
            logger.info(f"  Critical alerts: {self.alert_count}")
            logger.info(f"  Average rate: {self.message_count / elapsed:.1f} readings/sec")
            logger.info(f"  Alert rate: {(self.alert_count / self.message_count * 100):.2f}%")


def main():
    """Main entry point"""
    # Configuration
    KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
    VITALS_TOPIC = "patient-vitals"
    ALERTS_TOPIC = "clinical-alerts"
    
    # Create producer
    producer = IoTVitalsProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        vitals_topic=VITALS_TOPIC,
        alerts_topic=ALERTS_TOPIC
    )
    
    # Simulate 20 patients for 10 minutes with readings every 5 seconds
    # This generates: 20 patients * 120 readings * 10 minutes = 24,000 readings
    producer.simulate_ward(
        num_patients=20,
        duration_seconds=600,
        reading_interval=5
    )


if __name__ == "__main__":
    main()
