import json, time, requests
from kafka import KafkaProducer

LAT, LON = 21.1458, 79.0882  # Nagpur
URL = f"https://api.open-meteo.com/v1/forecast?latitude={LAT}&longitude={LON}&current=temperature_2m,relative_humidity_2m,apparent_temperature,wind_speed_10m&timezone=auto"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

while True:
    try:
        r = requests.get(URL, timeout=10)
        data = r.json()
        payload = {
            "source": "open-meteo",
            "location": {"lat": LAT, "lon": LON},
            "current": data.get("current", {}),
            "fetched_at": int(time.time() * 1000)
        }
        producer.send("api-raw-data", payload)
        print("Sent:", payload)
    except Exception as e:
        print("Error:", e)
    time.sleep(30)
