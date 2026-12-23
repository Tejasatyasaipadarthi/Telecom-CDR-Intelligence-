"""Optional Kafka demo. Start Kafka and create topic cdr-events before running."""
from pathlib import Path
import csv, json, time
from kafka import KafkaProducer
ROOT=Path(__file__).resolve().parents[1]
producer=KafkaProducer(bootstrap_servers="localhost:9092",value_serializer=lambda v: json.dumps(v).encode("utf-8"))
with (ROOT/"data/raw/telecom_cdr.csv").open(encoding="utf-8") as f:
    for row in csv.DictReader(f):
        producer.send("cdr-events",row)
        time.sleep(0.01)
producer.flush(); producer.close()
print("CDR events sent to Kafka topic cdr-events")
