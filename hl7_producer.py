"""
HL7 Message Producer for Healthcare Streaming POC
Generates realistic HL7v2 ADT and ORU messages for patient events
"""

import json
import random
import time
from datetime import datetime, timedelta
from typing import Dict, List
import logging
from dataclasses import dataclass, asdict
from confluent_kafka import Producer
import uuid

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class Patient:
    """Patient demographic information"""
    patient_id: str
    nhs_number: str
    first_name: str
    last_name: str
    date_of_birth: str
    gender: str
    address: str
    postcode: str
    phone: str
    
    
@dataclass
class HL7Message:
    """HL7v2 message structure"""
    message_id: str
    message_type: str
    message_timestamp: str
    sending_facility: str
    receiving_facility: str
    patient: Patient
    event_type: str
    visit_number: str
    admission_datetime: str = None
    discharge_datetime: str = None
    location: str = None
    attending_doctor: str = None
    lab_results: Dict = None


class HL7MessageGenerator:
    """Generate realistic HL7v2 messages for healthcare events"""
    
    FIRST_NAMES = [
        "James", "Mary", "John", "Patricia", "Robert", "Jennifer",
        "Michael", "Linda", "William", "Elizabeth", "David", "Barbara"
    ]
    
    LAST_NAMES = [
        "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia",
        "Miller", "Davis", "Rodriguez", "Martinez", "Hernandez", "Lopez"
    ]
    
    FACILITIES = [
        "Royal London Hospital", "Guy's Hospital", "St Thomas' Hospital",
        "Chelsea and Westminster", "King's College Hospital"
    ]
    
    LOCATIONS = [
        "Emergency Department", "Intensive Care Unit", "Medical Ward A",
        "Surgical Ward B", "Coronary Care Unit", "Paediatrics Ward"
    ]
    
    DOCTORS = [
        "Dr. Smith, John", "Dr. Patel, Priya", "Dr. Chen, Wei",
        "Dr. Johnson, Sarah", "Dr. Ali, Mohammed", "Dr. Williams, Emma"
    ]
    
    LAB_TESTS = {
        "WBC": (4.0, 11.0, "10^9/L"),  # White Blood Cell Count
        "HGB": (12.0, 17.0, "g/dL"),   # Hemoglobin
        "PLT": (150, 400, "10^9/L"),   # Platelets
        "SODIUM": (135, 145, "mmol/L"),
        "POTASSIUM": (3.5, 5.1, "mmol/L"),
        "CREATININE": (0.7, 1.3, "mg/dL"),
        "GLUCOSE": (70, 140, "mg/dL")
    }
    
    def __init__(self):
        self.patients_cache: Dict[str, Patient] = {}
        
    def generate_patient(self) -> Patient:
        """Generate a new patient with realistic demographics"""
        patient_id = f"P{random.randint(100000, 999999)}"
        nhs_number = f"{random.randint(100, 999)} {random.randint(100, 999)} {random.randint(1000, 9999)}"
        
        # Generate date of birth (ages 18-85)
        age_days = random.randint(18*365, 85*365)
        dob = datetime.now() - timedelta(days=age_days)
        
        patient = Patient(
            patient_id=patient_id,
            nhs_number=nhs_number,
            first_name=random.choice(self.FIRST_NAMES),
            last_name=random.choice(self.LAST_NAMES),
            date_of_birth=dob.strftime("%Y%m%d"),
            gender=random.choice(["M", "F"]),
            address=f"{random.randint(1, 999)} {random.choice(['High', 'Main', 'Church', 'Station'])} Street",
            postcode=f"{random.choice(['SW', 'SE', 'E', 'N'])}1 {random.randint(1, 9)}AA",
            phone=f"07{random.randint(100000000, 999999999)}"
        )
        
        self.patients_cache[patient_id] = patient
        return patient
    
    def get_or_create_patient(self, patient_id: str = None) -> Patient:
        """Get existing patient or create new one"""
        if patient_id and patient_id in self.patients_cache:
            return self.patients_cache[patient_id]
        return self.generate_patient()
    
    def generate_adt_message(self, event_type: str) -> HL7Message:
        """
        Generate ADT (Admission, Discharge, Transfer) message
        Event types: A01 (Admit), A03 (Discharge), A02 (Transfer)
        """
        patient = self.get_or_create_patient()
        message_timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        
        hl7_msg = HL7Message(
            message_id=str(uuid.uuid4()),
            message_type=f"ADT^{event_type}",
            message_timestamp=message_timestamp,
            sending_facility=random.choice(self.FACILITIES),
            receiving_facility=random.choice(self.FACILITIES),
            patient=patient,
            event_type=event_type,
            visit_number=f"V{random.randint(1000000, 9999999)}",
            location=random.choice(self.LOCATIONS),
            attending_doctor=random.choice(self.DOCTORS)
        )
        
        if event_type == "A01":  # Admission
            hl7_msg.admission_datetime = message_timestamp
        elif event_type == "A03":  # Discharge
            admit_time = datetime.now() - timedelta(days=random.randint(1, 10))
            hl7_msg.admission_datetime = admit_time.strftime("%Y%m%d%H%M%S")
            hl7_msg.discharge_datetime = message_timestamp
            
        return hl7_msg
    
    def generate_oru_message(self) -> HL7Message:
        """
        Generate ORU (Observation Result) message for lab results
        """
        patient = self.get_or_create_patient()
        message_timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        
        # Generate lab results
        lab_results = {}
        num_tests = random.randint(3, 7)
        selected_tests = random.sample(list(self.LAB_TESTS.keys()), num_tests)
        
        for test_name in selected_tests:
            min_val, max_val, unit = self.LAB_TESTS[test_name]
            value = round(random.uniform(min_val, max_val), 2)
            
            # 10% chance of abnormal result
            if random.random() < 0.1:
                value = round(random.uniform(min_val * 0.7, max_val * 1.3), 2)
                
            lab_results[test_name] = {
                "value": value,
                "unit": unit,
                "reference_range": f"{min_val}-{max_val}",
                "abnormal_flag": "H" if value > max_val else "L" if value < min_val else "N"
            }
        
        hl7_msg = HL7Message(
            message_id=str(uuid.uuid4()),
            message_type="ORU^R01",
            message_timestamp=message_timestamp,
            sending_facility=random.choice(self.FACILITIES),
            receiving_facility=random.choice(self.FACILITIES),
            patient=patient,
            event_type="R01",
            visit_number=f"V{random.randint(1000000, 9999999)}",
            location=random.choice(self.LOCATIONS),
            attending_doctor=random.choice(self.DOCTORS),
            lab_results=lab_results
        )
        
        return hl7_msg
    
    def format_as_hl7v2(self, hl7_msg: HL7Message) -> str:
        """Format message as HL7v2 pipe-delimited format"""
        segments = []
        
        # MSH - Message Header
        msh = (f"MSH|^~\\&|{hl7_msg.sending_facility}|{hl7_msg.sending_facility}|"
               f"{hl7_msg.receiving_facility}|{hl7_msg.receiving_facility}|"
               f"{hl7_msg.message_timestamp}||{hl7_msg.message_type}|"
               f"{hl7_msg.message_id}|P|2.5")
        segments.append(msh)
        
        # PID - Patient Identification
        pid = (f"PID|1||{hl7_msg.patient.patient_id}||"
               f"{hl7_msg.patient.last_name}^{hl7_msg.patient.first_name}||"
               f"{hl7_msg.patient.date_of_birth}|{hl7_msg.patient.gender}||"
               f"|{hl7_msg.patient.address}^^London^England^{hl7_msg.patient.postcode}||"
               f"{hl7_msg.patient.phone}||||{hl7_msg.patient.nhs_number}")
        segments.append(pid)
        
        # PV1 - Patient Visit
        pv1 = (f"PV1|1|I|{hl7_msg.location}|||"
               f"{hl7_msg.attending_doctor}|||||||||"
               f"{hl7_msg.visit_number}")
        segments.append(pv1)
        
        # OBR/OBX for lab results (if ORU message)
        if hl7_msg.lab_results:
            obr = f"OBR|1||LAB{random.randint(100000, 999999)}|PANEL^Complete Blood Count|||{hl7_msg.message_timestamp}"
            segments.append(obr)
            
            for idx, (test_name, result) in enumerate(hl7_msg.lab_results.items(), 1):
                obx = (f"OBX|{idx}|NM|{test_name}^{test_name}||"
                       f"{result['value']}|{result['unit']}|"
                       f"{result['reference_range']}|{result['abnormal_flag']}|||F")
                segments.append(obx)
        
        return "\r".join(segments)


class KafkaHL7Producer:
    """Kafka producer for HL7 messages"""
    
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer_config = {
            'bootstrap.servers': bootstrap_servers,
            'client.id': 'hl7-message-producer',
            'acks': 'all',  # Wait for all replicas
            'retries': 3,
            'max.in.flight.requests.per.connection': 1,  # Maintain ordering
            'compression.type': 'snappy',
            'linger.ms': 100,  # Batch messages
            'batch.size': 32768
        }
        self.producer = Producer(self.producer_config)
        self.message_generator = HL7MessageGenerator()
        
    def delivery_report(self, err, msg):
        """Callback for message delivery confirmation"""
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
    
    def send_message(self, hl7_msg: HL7Message):
        """Send HL7 message to Kafka topic"""
        try:
            # Convert to JSON for easier downstream processing
            message_dict = {
                "message_id": hl7_msg.message_id,
                "message_type": hl7_msg.message_type,
                "timestamp": hl7_msg.message_timestamp,
                "hl7v2_format": self.message_generator.format_as_hl7v2(hl7_msg),
                "structured_data": {
                    "patient": asdict(hl7_msg.patient),
                    "event_type": hl7_msg.event_type,
                    "visit_number": hl7_msg.visit_number,
                    "location": hl7_msg.location,
                    "attending_doctor": hl7_msg.attending_doctor,
                    "lab_results": hl7_msg.lab_results
                }
            }
            
            # Use patient_id as key for partitioning (all messages for same patient go to same partition)
            key = hl7_msg.patient.patient_id
            value = json.dumps(message_dict)
            
            self.producer.produce(
                topic=self.topic,
                key=key.encode('utf-8'),
                value=value.encode('utf-8'),
                callback=self.delivery_report
            )
            
            self.producer.poll(0)  # Trigger callbacks
            
        except Exception as e:
            logger.error(f"Error sending message: {e}")
    
    def run_simulation(self, duration_seconds: int = 300, events_per_minute: int = 60):
        """
        Run continuous simulation of healthcare events
        
        Args:
            duration_seconds: How long to run the simulation
            events_per_minute: Target event rate
        """
        logger.info(f"Starting HL7 message simulation for {duration_seconds} seconds")
        logger.info(f"Target rate: {events_per_minute} events/minute")
        
        start_time = time.time()
        message_count = 0
        
        try:
            while (time.time() - start_time) < duration_seconds:
                # Generate random event type
                event_weights = [0.3, 0.3, 0.1, 0.3]  # A01, A03, A02, ORU
                event_type = random.choices(
                    ["A01", "A03", "A02", "ORU"],
                    weights=event_weights
                )[0]
                
                if event_type == "ORU":
                    message = self.message_generator.generate_oru_message()
                else:
                    message = self.message_generator.generate_adt_message(event_type)
                
                self.send_message(message)
                message_count += 1
                
                # Sleep to maintain target rate
                sleep_time = 60.0 / events_per_minute
                time.sleep(sleep_time)
                
                # Log progress every 100 messages
                if message_count % 100 == 0:
                    elapsed = time.time() - start_time
                    rate = message_count / (elapsed / 60)
                    logger.info(f"Sent {message_count} messages | Rate: {rate:.1f} msg/min")
                    
        except KeyboardInterrupt:
            logger.info("Simulation interrupted by user")
        finally:
            # Flush remaining messages
            self.producer.flush()
            elapsed = time.time() - start_time
            logger.info(f"Simulation completed: {message_count} messages in {elapsed:.1f} seconds")
            logger.info(f"Average rate: {message_count / (elapsed / 60):.1f} messages/minute")


def main():
    """Main entry point"""
    # Configuration - update these for your environment
    KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"  # or Event Hub connection string
    KAFKA_TOPIC = "hl7-messages"
    
    # Create producer and run simulation
    producer = KafkaHL7Producer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=KAFKA_TOPIC
    )
    
    # Run for 5 minutes at 60 events/minute = 300 total messages
    producer.run_simulation(duration_seconds=300, events_per_minute=60)


if __name__ == "__main__":
    main()
