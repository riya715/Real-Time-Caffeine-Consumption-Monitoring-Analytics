from kafka import KafkaConsumer
import json
import mysql.connector
from datetime import datetime
from collections import defaultdict

# Connect to Kafka
consumer = KafkaConsumer(
    'raw_events',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id='caffeine-consumer-group',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Connect to MySQL
db = mysql.connector.connect(
    host="localhost",
    user="root",
    password="12345678",   # <-- change this
    database="caffeine_db"
)
cursor = db.cursor()

# In-memory analytics counters
hourly_totals  = defaultdict(int)   # hour -> total mg
city_totals    = defaultdict(int)   # city -> total mg
beverage_count = defaultdict(int)   # beverage -> count
user_daily     = defaultdict(int)   # user_id -> cumulative mg

ALERT_THRESHOLD = 400               # mg/day (WHO guideline)

print("Consumer started. Listening for events...")
print("Press Ctrl+C to stop.\n")

def insert_event(e):
    """Save raw event to MySQL."""
    sql = """
        INSERT INTO events
            (user_id, age_group, city, beverage_type,
             brand, caffeine_mg, cumulative_mg, event_time)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    values = (
        e['user_id'],
        e['age_group'],
        e['city'],
        e['beverage_type'],
        e['brand'],
        e['caffeine_mg'],
        e['cumulative_today_mg'],
        e['timestamp']
    )
    cursor.execute(sql, values)
    db.commit()

def insert_alert(user_id, cumulative_mg):
    """Save alert to MySQL when user crosses threshold."""
    sql = """
        INSERT INTO alerts (user_id, cumulative_mg, alert_message)
        VALUES (%s, %s, %s)
    """
    msg = f"User {user_id} has consumed {cumulative_mg}mg today — over the 400mg limit."
    cursor.execute(sql, (user_id, cumulative_mg, msg))
    db.commit()

def print_analytics():
    """Print a live summary every 10 events."""
    print("\n" + "="*55)
    print("         LIVE ANALYTICS SNAPSHOT")
    print("="*55)

    print("\nTop cities by caffeine consumed:")
    for city, mg in sorted(city_totals.items(),
                           key=lambda x: x[1], reverse=True)[:3]:
        print(f"  {city:<15} {mg} mg")

    print("\nMost popular beverages:")
    for bev, cnt in sorted(beverage_count.items(),
                           key=lambda x: x[1], reverse=True)[:3]:
        print(f"  {bev:<20} {cnt} events")

    print("\nHourly intake (mg):")
    for hour in sorted(hourly_totals.keys())[-4:]:
        print(f"  {hour}:00  →  {hourly_totals[hour]} mg")

    print("="*55 + "\n")

try:
    event_count = 0

    for message in consumer:
        e = message.value

        # 1. Save to database
        insert_event(e)

        # 2. Update in-memory analytics
        hour = e['timestamp'][11:13]
        hourly_totals[hour]          += e['caffeine_mg']
        city_totals[e['city']]       += e['caffeine_mg']
        beverage_count[e['beverage_type']] += 1
        user_daily[e['user_id']]      = e['cumulative_today_mg']

        # 3. Check alert threshold
        if e['cumulative_today_mg'] >= ALERT_THRESHOLD:
            insert_alert(e['user_id'], e['cumulative_today_mg'])
            print(f"  ⚠  ALERT: {e['user_id']} hit {e['cumulative_today_mg']}mg today!")

        # 4. Print confirmation
        print(f"[RECEIVED] {e['user_id']} | {e['city']} | "
              f"{e['beverage_type']} | {e['caffeine_mg']}mg | "
              f"Cumulative: {e['cumulative_today_mg']}mg")

        # 5. Print analytics snapshot every 10 events
        event_count += 1
        if event_count % 10 == 0:
            print_analytics()

except KeyboardInterrupt:
    print("\nConsumer stopped.")
    cursor.close()
    db.close()
    consumer.close()