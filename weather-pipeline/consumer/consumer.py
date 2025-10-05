import json
from kafka import KafkaConsumer
from pymongo import MongoClient

consumer = KafkaConsumer(
    "api-processed-data",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    group_id="weather-consumer"
)

mongo = MongoClient("mongodb://localhost:27017")
db = mongo["weather_db"]
col = db["weather_readings"]

for msg in consumer:
    doc = msg.value
    key = f"{doc['location']['lat']},{doc['location']['lon']}:{doc['fetched_at']}"
    doc["_id"] = key
    col.replace_one({"_id": key}, doc, upsert=True)
    print("Inserted:", doc)
