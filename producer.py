from kafka import KafkaProducer
from faker import Faker
import json, random, time
from datetime import datetime

fake = Faker('en_IN')

# Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Beverage catalog
BEVERAGES = [
    {"type": "Espresso",       "brand": "Starbucks",   "caffeine_mg": 75},
    {"type": "Cappuccino",     "brand": "Cafe Coffee Day", "caffeine_mg": 63},
    {"type": "Cold Brew",      "brand": "Blue Tokai",  "caffeine_mg": 150},
    {"type": "Energy Drink",   "brand": "Red Bull",    "caffeine_mg": 80},
    {"type": "Energy Drink",   "brand": "Monster",     "caffeine_mg": 160},
    {"type": "Filter Coffee",  "brand": "Local",       "caffeine_mg": 60},
    {"type": "Green Tea",      "brand": "Tetley",      "caffeine_mg": 28},
    {"type": "Black Coffee",   "brand": "Nescafe",     "caffeine_mg": 95},
]

CITIES      = ["Bengaluru", "Mumbai", "Delhi", "Chennai", "Hyderabad", "Pune"]
AGE_GROUPS  = ["18-24", "25-34", "35-44", "45+"]
SOURCES     = ["web_app", "simulated"]

# Track cumulative daily intake per user
cumulative = {}

print("Producer started. Sending events to Kafka...")
print("Press Ctrl+C to stop.\n")

try:
    while True:
        uid = f"usr_{random.randint(1000, 5000)}"
        bev = random.choice(BEVERAGES)

        # Add to that user's daily total
        cumulative[uid] = cumulative.get(uid, 0) + bev["caffeine_mg"]

        event = {
            "user_id":            uid,
            "age_group":          random.choice(AGE_GROUPS),
            "city":               random.choice(CITIES),
            "beverage_type":      bev["type"],
            "brand":              bev["brand"],
            "caffeine_mg":        bev["caffeine_mg"],
            "cumulative_today_mg": cumulative[uid],
            "timestamp":          datetime.now().isoformat(),
            "source":             random.choice(SOURCES)
        }

        # Send to raw_events topic
        producer.send('raw_events', event)
        producer.flush()

        print(f"[SENT] {event['user_id']} | {event['city']} | "
              f"{event['beverage_type']} ({event['brand']}) | "
              f"{event['caffeine_mg']}mg | "
              f"Total today: {event['cumulative_today_mg']}mg")

        time.sleep(0.8)   # one event every 0.8 seconds

except KeyboardInterrupt:
    print("\nProducer stopped.")
    producer.close()