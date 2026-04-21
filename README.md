# ☕ Real-Time-Caffeine-Consumption-Monitoring-Analytics-Platform

> **Real-Time Caffeine Consumption Monitoring & Analytics Platform**  
> Built with Apache Kafka · PySpark Structured Streaming · MySQL · Streamlit

![Python](https://img.shields.io/badge/Python-3.12-blue?style=flat-square&logo=python)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.x-black?style=flat-square&logo=apachekafka)
![Spark](https://img.shields.io/badge/PySpark-4.1.1-orange?style=flat-square&logo=apachespark)
![MySQL](https://img.shields.io/badge/MySQL-8.x-blue?style=flat-square&logo=mysql)
![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-red?style=flat-square&logo=streamlit)

---

## Overview

A public-facing, real-time data pipeline that simulates and monitors caffeine consumption events across Indian cities. Events flow from a Kafka producer through two parallel consumers — a Python consumer for real-time storage and alerting, and a PySpark Structured Streaming consumer for windowed Big Data analytics — and are visualised live on a two-tab Streamlit dashboard.

Built as a Big Data Analytics (BDA) AAT project demonstrating end-to-end streaming architecture.

---

## Architecture

```
Producer (Python)
      │
      ▼
Apache Kafka ──── raw_events topic ────┬──────────────────────────────┐
                                       │                              │
                               consumer.py                  consumer_spark.py
                           (Python consumer)             (PySpark Structured
                                   │                       Streaming consumer)
                                   │                              │
                               MySQL DB                       MySQL DB
                           ┌────────────┐               ┌──────────────────┐
                           │  events    │               │ spark_city_agg   │
                           │  alerts    │               │ spark_bev_agg    │
                           │daily_summ. │               │ spark_age_agg    │
                           └────────────┘               │ spark_alerts_agg │
                                   │                    └──────────────────┘
                                   └──────────┬─────────────────┘
                                              │
                                      dashboard.py
                                    (Streamlit — 2 tabs)
                              ┌───────────────────────────┐
                              │  ☕ Live Pipeline          │
                              │  ⚡ Spark Analytics        │
                              └───────────────────────────┘
```

---

## Features

- **Real-time event streaming** via Apache Kafka (`raw_events` topic, 3 partitions)
- **Simulated events** for 6 Indian cities, 8 beverages, 4 age groups, multiple brands
- **WHO threshold alerting** — flags users who exceed 400mg caffeine/day
- **PySpark windowed aggregations** — 10-minute tumbling windows written to MySQL every 15 seconds
- **Two-tab live dashboard** — consumer analytics + Spark analytics displayed side by side
- **Auto-refresh** — dashboard updates every 5–10 seconds without a page reload

---

## Project Structure

```
Real-Time-Caffeine-Consumption-Monitoring-Analytics-Platform/
├── producer.py          # Kafka producer — simulates caffeine events at 0.8s intervals
├── consumer.py          # Python Kafka consumer — saves to MySQL, triggers alerts
├── consumer_spark.py    # PySpark Structured Streaming — windowed aggs → MySQL
├── dashboard.py         # Streamlit dashboard — Live Pipeline + Spark Analytics tabs
├── db_setup.sql         # MySQL schema — all tables
├── requirements.txt     # Python dependencies
└── README.md
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Event streaming | Apache Kafka 3.x (Zookeeper mode) |
| Producer | Python · `kafka-python` · `faker` |
| Consumer (real-time) | Python · `kafka-python` · `mysql-connector-python` |
| Consumer (analytics) | PySpark 4.1.1 Structured Streaming |
| Storage | MySQL 8.x |
| Dashboard | Streamlit · Plotly |
| Language | Python 3.12 |

---

## Prerequisites

- Java 17+ (required by Kafka and Spark)
- Apache Kafka 3.x ([download](https://kafka.apache.org/downloads))
- MySQL 8.x ([download](https://dev.mysql.com/downloads/mysql/))
- Python 3.12
- PySpark 4.1.1

---

## Setup & Installation

### 1. Clone the repo

```bash
git clone https://github.com/shriyansnayak/Real-Time-Caffeine-Consumption-Monitoring-Analytics-Platform.git
cd Real-Time-Caffeine-Consumption-Monitoring-Analytics-Platform
```

### 2. Create and activate a virtual environment

```bash
python -m venv venv

# Mac/Linux
source venv/bin/activate

# Windows
venv\Scripts\activate
```

### 3. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 4. Set up MySQL

```bash
mysql -u root -p < db_setup.sql
```

This creates the `caffeine_db` database and all required tables.

### 5. Update credentials

In `consumer.py`, `consumer_spark.py`, and `dashboard.py`, replace:
```python
password="your_new_password"
```
with your MySQL root password.

### 6. Create Kafka topics

With Kafka running (see below), create the three topics:

```bash
# Mac/Linux
~/kafka/bin/kafka-topics.sh --create --topic raw_events       --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
~/kafka/bin/kafka-topics.sh --create --topic alerts_topic     --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
~/kafka/bin/kafka-topics.sh --create --topic aggregated_stats --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

---

## Running the Full Pipeline

Open **6 terminals** and run in this order:

**Terminal 1 — Zookeeper**
```bash
~/kafka/bin/zookeeper-server-start.sh ~/kafka/config/zookeeper.properties
```
Wait for: `INFO binding to port 2181`

**Terminal 2 — Kafka Broker**
```bash
~/kafka/bin/kafka-server-start.sh ~/kafka/config/server.properties
```
Wait for: `INFO [KafkaServer id=0] started`

**Terminal 3 — Producer**
```bash
source venv/bin/activate
python producer.py
```
Wait for: `[SENT]` lines appearing every 0.8 seconds

**Terminal 4 — Python Consumer**
```bash
source venv/bin/activate
python consumer.py
```
Wait for: `[RECEIVED]` lines and analytics snapshot every 10 events

**Terminal 5 — Spark Consumer**
```bash
source venv/bin/activate
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0 consumer_spark.py
```
Wait for: `MySQL Spark tables ready.` and `batch X — N rows written to MySQL` every 15s

> **Note:** First run downloads Kafka-Spark JARs (~60MB). Subsequent runs use the local cache.

**Terminal 6 — Streamlit Dashboard**
```bash
source venv/bin/activate
streamlit run dashboard.py
```
Open [http://localhost:8501](http://localhost:8501)

---

## Dashboard

### ☕ Live Pipeline tab
Displays data from `consumer.py` → MySQL in real time:
- KPI metrics (total events, total caffeine, unique users, alerts)
- Hourly caffeine intake bar chart
- City-wise consumption chart
- Beverage popularity pie chart
- Age group breakdown
- Top brands
- Cumulative mg timeline per user
- WHO 400mg alert panel
- Live scrolling event feed

### ⚡ Spark Analytics tab
Displays data from `consumer_spark.py` → MySQL (PySpark windowed aggregations):
- Spark aggregation summary KPIs
- Total caffeine by city (Spark)
- Beverage popularity with brand breakdown (Spark)
- Caffeine by age group — donut chart (Spark)
- High-risk users over 400mg (Spark)
- Windowed city caffeine time-series
- Raw Spark aggregation tables (expandable)

---

## Data Model

### Event schema (Kafka message)
```json
{
  "user_id":             "usr_4821",
  "age_group":           "25-34",
  "city":                "Bengaluru",
  "beverage_type":       "Espresso",
  "brand":               "Starbucks",
  "caffeine_mg":         75,
  "cumulative_today_mg": 225,
  "timestamp":           "2026-04-11T14:32:00",
  "source":              "mobile_app"
}
```

### MySQL tables

| Table | Source | Description |
|---|---|---|
| `events` | consumer.py | Raw event log |
| `alerts` | consumer.py | Users who crossed 400mg |
| `daily_summary` | consumer.py | Per-city daily totals |
| `spark_city_agg` | consumer_spark.py | City caffeine by 10-min window |
| `spark_bev_agg` | consumer_spark.py | Beverage popularity by window |
| `spark_age_agg` | consumer_spark.py | Age group breakdown by window |
| `spark_alerts_agg` | consumer_spark.py | High-risk users by window |

---

## Beverages Simulated

| Beverage | Brand | Caffeine |
|---|---|---|
| Espresso | Starbucks | 75mg |
| Cappuccino | Cafe Coffee Day | 63mg |
| Cold Brew | Blue Tokai | 150mg |
| Energy Drink | Red Bull | 80mg |
| Energy Drink | Monster | 160mg |
| Filter Coffee | Local | 60mg |
| Green Tea | Tetley | 28mg |
| Black Coffee | Nescafe | 95mg |

---

## Troubleshooting

**Dashboard shows "No data yet"**  
→ Check that `consumer.py` is running and MySQL has rows: `SELECT COUNT(*) FROM events;`

**Spark exits immediately after WARNING line**  
→ Make sure you are using `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0` and PySpark 4.1.x

**Spark Analytics tab shows "No Spark data yet"**  
→ Wait for at least one 15-second trigger to complete. Check terminal 5 for `batch X — N rows written to MySQL`.

**MySQL connection error**  
→ Verify the password in `consumer.py`, `consumer_spark.py`, and `dashboard.py` all match your MySQL root password.

**Port 8501 already in use**  
→ Run `streamlit run dashboard.py --server.port 8502`

**Old checkpoint conflict after code changes**  
→ Run `rm -rf /tmp/chk_city /tmp/chk_bev /tmp/chk_age /tmp/chk_alert` then restart Spark.

---

## License

MIT
