import mysql.connector
from datetime import datetime, timedelta

MYSQL_CONFIG = {
    "host": "localhost",
    "user": "root",
    "password": "12345678",
    "database": "caffeine_db"
}

db = mysql.connector.connect(**MYSQL_CONFIG)
cursor = db.cursor()

now = datetime.now()
window_start = now.replace(second=0, microsecond=0) - timedelta(minutes=10)
window_end = window_start + timedelta(minutes=10)

# City agg
cities = ['Delhi', 'Mumbai', 'Bengaluru']
for city in cities:
    cursor.execute("""
        INSERT INTO spark_city_agg (window_start, window_end, city, total_mg, event_count)
        VALUES (%s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE total_mg = VALUES(total_mg), event_count = VALUES(event_count)
    """, (window_start, window_end, city, 500, 25))

# Bev agg
beverages = [('Energy Drink', 'Red Bull'), ('Filter Coffee', 'Local')]
for bev, brand in beverages:
    cursor.execute("""
        INSERT INTO spark_bev_agg (window_start, beverage_type, brand, drink_count, total_mg)
        VALUES (%s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE drink_count = VALUES(drink_count), total_mg = VALUES(total_mg)
    """, (window_start, bev, brand, 15, 250))

# Age agg
age_groups = ['18-25', '26-35']
for age in age_groups:
    cursor.execute("""
        INSERT INTO spark_age_agg (window_start, age_group, total_mg, event_count)
        VALUES (%s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE total_mg = VALUES(total_mg), event_count = VALUES(event_count)
    """, (window_start, age, 350, 20))

# Alerts agg
cursor.execute("""
    INSERT INTO spark_alerts_agg (window_start, user_id, max_cumulative_mg)
    VALUES (%s, %s, %s)
    ON DUPLICATE KEY UPDATE max_cumulative_mg = VALUES(max_cumulative_mg)
""", (window_start, 'usr_1001', 450))

db.commit()
cursor.close()
db.close()
print("Sample data inserted.")
