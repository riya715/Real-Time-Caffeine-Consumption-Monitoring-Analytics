import os
import json
import mysql.connector
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window,
    sum as _sum, count, max as _max
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType
)

# ── MySQL config — change password to yours ───────────────────
MYSQL_CONFIG = {
    "host":     "localhost",
    "user":     "root",
    "password": "12345678",   # <-- change this
    "database": "caffeine_db"
}

# ── Checkpoint directories ────────────────────────────────────
os.makedirs("/tmp/chk_city",  exist_ok=True)
os.makedirs("/tmp/chk_bev",   exist_ok=True)
os.makedirs("/tmp/chk_age",   exist_ok=True)
os.makedirs("/tmp/chk_alert", exist_ok=True)

# ── Create Spark tables in MySQL if they don't exist ──────────
def init_mysql_tables():
    db = mysql.connector.connect(**MYSQL_CONFIG)
    cursor = db.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS spark_city_agg (
            id            INT AUTO_INCREMENT PRIMARY KEY,
            window_start  DATETIME,
            window_end    DATETIME,
            city          VARCHAR(50),
            total_mg      BIGINT,
            event_count   BIGINT,
            updated_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        ON UPDATE CURRENT_TIMESTAMP,
            UNIQUE KEY uq_city_window (window_start, city)
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS spark_bev_agg (
            id            INT AUTO_INCREMENT PRIMARY KEY,
            window_start  DATETIME,
            beverage_type VARCHAR(50),
            brand         VARCHAR(50),
            drink_count   BIGINT,
            total_mg      BIGINT,
            updated_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        ON UPDATE CURRENT_TIMESTAMP,
            UNIQUE KEY uq_bev_window (window_start, beverage_type, brand)
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS spark_age_agg (
            id            INT AUTO_INCREMENT PRIMARY KEY,
            window_start  DATETIME,
            age_group     VARCHAR(10),
            total_mg      BIGINT,
            event_count   BIGINT,
            updated_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                        ON UPDATE CURRENT_TIMESTAMP,
            UNIQUE KEY uq_age_window (window_start, age_group)
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS spark_alerts_agg (
            id               INT AUTO_INCREMENT PRIMARY KEY,
            window_start     DATETIME,
            user_id          VARCHAR(20),
            max_cumulative_mg BIGINT,
            updated_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                           ON UPDATE CURRENT_TIMESTAMP,
            UNIQUE KEY uq_alert_window (window_start, user_id)
        )
    """)
    db.commit()
    cursor.close()
    db.close()
    print("MySQL Spark tables ready.")

init_mysql_tables()

# ── foreachBatch writer functions ─────────────────────────────
# These run on every micro-batch and upsert results into MySQL.

def write_city_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    db = mysql.connector.connect(**MYSQL_CONFIG)
    cursor = db.cursor()
    for row in batch_df.collect():
        cursor.execute("""
            INSERT INTO spark_city_agg
                (window_start, window_end, city, total_mg, event_count)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                window_end  = VALUES(window_end),
                total_mg    = VALUES(total_mg),
                event_count = VALUES(event_count)
        """, (row.window_start, row.window_end,
              row.city, row.total_mg, row.event_count))
    db.commit()
    cursor.close()
    db.close()
    print(f"[city_agg]  batch {batch_id} — {batch_df.count()} rows written to MySQL")

def write_bev_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    db = mysql.connector.connect(**MYSQL_CONFIG)
    cursor = db.cursor()
    for row in batch_df.collect():
        cursor.execute("""
            INSERT INTO spark_bev_agg
                (window_start, beverage_type, brand, drink_count, total_mg)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                drink_count = VALUES(drink_count),
                total_mg    = VALUES(total_mg)
        """, (row.window_start, row.beverage_type,
              row.brand, row.drink_count, row.total_mg))
    db.commit()
    cursor.close()
    db.close()
    print(f"[bev_agg]   batch {batch_id} — {batch_df.count()} rows written to MySQL")

def write_age_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    db = mysql.connector.connect(**MYSQL_CONFIG)
    cursor = db.cursor()
    for row in batch_df.collect():
        cursor.execute("""
            INSERT INTO spark_age_agg
                (window_start, age_group, total_mg, event_count)
            VALUES (%s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                total_mg    = VALUES(total_mg),
                event_count = VALUES(event_count)
        """, (row.window_start, row.age_group,
              row.total_mg, row.event_count))
    db.commit()
    cursor.close()
    db.close()
    print(f"[age_agg]   batch {batch_id} — {batch_df.count()} rows written to MySQL")

def write_alert_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
    db = mysql.connector.connect(**MYSQL_CONFIG)
    cursor = db.cursor()
    for row in batch_df.collect():
        cursor.execute("""
            INSERT INTO spark_alerts_agg
                (window_start, user_id, max_cumulative_mg)
            VALUES (%s, %s, %s)
            ON DUPLICATE KEY UPDATE
                max_cumulative_mg = VALUES(max_cumulative_mg)
        """, (row.window_start, row.user_id, row.max_cumulative_mg))
    db.commit()
    cursor.close()
    db.close()
    print(f"[alert_agg] batch {batch_id} — {batch_df.count()} rows written to MySQL")

# ── Spark Session ─────────────────────────────────────────────
spark = SparkSession.builder \
    .appName("CaffeineMonitor") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── Schema ────────────────────────────────────────────────────
schema = StructType([
    StructField("user_id",             StringType(),  True),
    StructField("age_group",           StringType(),  True),
    StructField("city",                StringType(),  True),
    StructField("beverage_type",       StringType(),  True),
    StructField("brand",               StringType(),  True),
    StructField("caffeine_mg",         IntegerType(), True),
    StructField("cumulative_today_mg", IntegerType(), True),
    StructField("timestamp",           StringType(),  True),
    StructField("source",              StringType(),  True),
])

# ── Read from Kafka ───────────────────────────────────────────
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "raw_events") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# ── Parse + watermark ─────────────────────────────────────────
events = raw.select(
    from_json(col("value").cast("string"), schema).alias("d")
).select(
    col("d.user_id"),
    col("d.age_group"),
    col("d.city"),
    col("d.beverage_type"),
    col("d.brand"),
    col("d.caffeine_mg"),
    col("d.cumulative_today_mg"),
    col("d.source"),
    col("d.timestamp").cast("timestamp").alias("event_time")
).withWatermark("event_time", "2 minutes")

# ── Aggregations ──────────────────────────────────────────────
city_agg = events.groupBy(
    window(col("event_time"), "10 minutes"), col("city")
).agg(
    _sum("caffeine_mg").alias("total_mg"),
    count("*").alias("event_count")
).select(
    col("window.start").alias("window_start"),
    col("window.end").alias("window_end"),
    col("city"), col("total_mg"), col("event_count")
)

bev_agg = events.groupBy(
    window(col("event_time"), "10 minutes"),
    col("beverage_type"), col("brand")
).agg(
    count("*").alias("drink_count"),
    _sum("caffeine_mg").alias("total_mg")
).select(
    col("window.start").alias("window_start"),
    col("beverage_type"), col("brand"),
    col("drink_count"), col("total_mg")
)

age_agg = events.groupBy(
    window(col("event_time"), "10 minutes"), col("age_group")
).agg(
    _sum("caffeine_mg").alias("total_mg"),
    count("*").alias("event_count")
).select(
    col("window.start").alias("window_start"),
    col("age_group"), col("total_mg"), col("event_count")
)

alerts_agg = events.groupBy(
    window(col("event_time"), "10 minutes"), col("user_id")
).agg(
    _max("cumulative_today_mg").alias("max_cumulative_mg")
).where(col("max_cumulative_mg") >= 400).select(
    col("window.start").alias("window_start"),
    col("user_id"), col("max_cumulative_mg")
)

# ── Start streams — write to MySQL via foreachBatch ───────────
print("\n" + "=" * 60)
print("   SPARK STRUCTURED STREAMING — CAFFEINE MONITOR")
print("=" * 60)
print("Reading from : raw_events (Kafka)")
print("Writing to   : MySQL (spark_city_agg, spark_bev_agg,")
print("                       spark_age_agg, spark_alerts_agg)")
print("Trigger      : every 15 seconds")
print("Press Ctrl+C to stop.\n")

q1 = city_agg.writeStream \
    .outputMode("update") \
    .foreachBatch(write_city_batch) \
    .trigger(processingTime="15 seconds") \
    .option("checkpointLocation", "/tmp/chk_city") \
    .queryName("city_caffeine") \
    .start()

q2 = bev_agg.writeStream \
    .outputMode("update") \
    .foreachBatch(write_bev_batch) \
    .trigger(processingTime="15 seconds") \
    .option("checkpointLocation", "/tmp/chk_bev") \
    .queryName("beverage_popularity") \
    .start()

q3 = age_agg.writeStream \
    .outputMode("update") \
    .foreachBatch(write_age_batch) \
    .trigger(processingTime="15 seconds") \
    .option("checkpointLocation", "/tmp/chk_age") \
    .queryName("age_group_breakdown") \
    .start()

q4 = alerts_agg.writeStream \
    .outputMode("update") \
    .foreachBatch(write_alert_batch) \
    .trigger(processingTime="15 seconds") \
    .option("checkpointLocation", "/tmp/chk_alert") \
    .queryName("users_over_threshold") \
    .start()

spark.streams.awaitAnyTermination()