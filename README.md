# Real-Time Industrial IoT Damage Monitoring Pipeline

> Mirrors the architecture used by **Hitachi Lumada**, **Bosch Connected Industry**, and **Siemens MindSphere** for real-time heavy machinery damage detection.

---

## What This Project Does

Monitors a JCB construction machine (simulated via phone sensors) in real time — detecting structural damage from vibration, temperature, and strain readings — and alerts operators before failure occurs.

A phone acts as the IoT device, sending real accelerometer data via MQTT to Azure IoT Hub. A PySpark streaming job processes incoming data, flags damage, and stores results in PostgreSQL. Grafana visualizes live sensor readings and damage alerts on a dashboard.

---

## Architecture

```
Phone (real accelerometer)
        │
        │  MQTT over TCP-SSL (port 8883)
        ▼
Azure IoT Hub
(device registry + authentication)
        │
        │  Built-in endpoint
        ▼
Azure Event Hub
(partitioned message stream — Kafka equivalent)
        │
        │  Spark readStream
        ▼
PySpark Structured Streaming
(clean → transform → damage_flag)
        │
        ├──────────────────────────┐
        │                         │
        ▼                         ▼
PostgreSQL                   Alert logic
(sensor_readings table)      (damage_flag = 1)
        │
        ▼
Grafana Dashboard
(live vibration graph + damage alerts)
```

---

## Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| IoT Device | Phone + IoT MQTT Panel app | Real sensor data source |
| Protocol | MQTT (TCP-SSL port 8883) | Secure device-to-cloud transport |
| Cloud ingestion | Azure IoT Hub | Device registry + secure entry point |
| Message buffer | Azure Event Hub | Partitioned stream buffer |
| Stream processing | PySpark Structured Streaming | Real-time data transformation |
| Storage | PostgreSQL | Processed sensor data |
| Orchestration | Apache Airflow | Pipeline scheduling |
| Visualization | Grafana | Live dashboard |

---

## Damage Detection Logic

```python
processed_df = parsed_df.withColumn(
    "damage_flag",
    when(
        (col("vibration") > 7.5) |
        (col("temperature") > 100.0) |
        (col("strain") > 300.0),
        1
    ).otherwise(0)
)
```

| Sensor | Threshold | Condition |
|---|---|---|
| Vibration | > 7.5 g-force | Abnormal impact |
| Temperature | > 100 degrees C | Hydraulic overheating |
| Strain | > 300 units | Structural overload |

---

## Project Structure

```
IOT/
├── device_simulator.py        # Python IoT device simulator (alternative to phone)
├── spark_processor.py         # PySpark Structured Streaming job
├── jcb_pipeline_dag.py        # Airflow DAG for orchestration
└── README.md
```

---

## Prerequisites

- Python 3.10+
- Apache Spark 3.3+ (WSL recommended on Windows)
- PostgreSQL 15+
- Grafana (via apt on WSL)
- Azure account (free tier works)
- Azure CLI

---

## Setup

### 1 — Azure IoT Hub

```bash
# Login
az login

# Create resource group
az group create --name jcb-iot-project --location southindia

# Create IoT Hub (free tier)
az iot hub create --name jcb-damage-monitor --resource-group jcb-iot-project --sku F1

# Register device
az iot hub device-identity create --hub-name jcb-damage-monitor --device-id JCB_001

# Get device connection string
az iot hub device-identity connection-string show --hub-name jcb-damage-monitor --device-id JCB_001
```

### 2 — PostgreSQL

```sql
CREATE DATABASE jcbdb;

\c jcbdb

CREATE TABLE sensor_readings (
    reading_id SERIAL PRIMARY KEY,
    machine_id TEXT NOT NULL,
    "timestamp" TEXT,
    vibration DECIMAL(10, 2),
    temperature DECIMAL(10, 2),
    strain DECIMAL(10, 2),
    damage_flag SMALLINT DEFAULT 0
);
```

### 3 — Device Simulator

```bash
pip install azure-iot-device

# Update CONNECTION_STRING in device_simulator.py
python device_simulator.py
```

### 4 — Spark Processor

```bash
# Get Event Hub connection string from Azure portal
# IoT Hub → Built-in endpoints → Event Hub-compatible connection string

# Update connection string and PostgreSQL IP in spark_processor.py

spark-submit \
  --packages com.microsoft.azure:azure-eventhubs-spark_2.12:2.3.22,org.postgresql:postgresql:42.6.0 \
  spark_processor.py
```

### 5 — Grafana Dashboard

```bash
# Install
sudo apt-get install -y grafana
sudo systemctl start grafana-server

# Open http://localhost:3000
# Login: admin / admin
# Add PostgreSQL data source
# Create dashboard with vibration time series query
```

**Vibration dashboard query:**
```sql
SELECT
  "timestamp"::timestamp as time,
  vibration,
  machine_id
FROM sensor_readings
ORDER BY "timestamp" ASC
```

**Damage alert query:**
```sql
SELECT
  "timestamp"::timestamp as time,
  machine_id,
  vibration,
  damage_flag
FROM sensor_readings
WHERE damage_flag = 1
ORDER BY "timestamp" DESC
```

---

## Using Phone as Real IoT Device

Instead of the simulator, use your phone as a real sensor:

1. Install **IoT MQTT Panel** from Play Store
2. Generate SAS token:
```bash
az iot hub generate-sas-token --hub-name jcb-damage-monitor --device-id JCB_001 --duration 86400
```
3. Configure connection:
   - Broker: `jcb-damage-monitor.azure-devices.net`
   - Port: `8883`
   - Protocol: `TCP-SSL`
   - Username: `jcb-damage-monitor.azure-devices.net/JCB_001/?api-version=2021-04-12`
   - Password: SAS token
4. Publish to topic: `devices/JCB_001/messages/events/`
5. Payload:
```json
{
  "machine_id": "JCB_001",
  "timestamp": "2026-03-21T15:30:00+00:00",
  "vibration": 8.5,
  "temperature": 95.0,
  "strain": 320.0
}
```

---

## Monitor Live Messages

```bash
az iot hub monitor-events --hub-name jcb-damage-monitor --device-id JCB_001
```

---

## Key Debugging Notes

### WSL to Windows PostgreSQL Connection

WSL cannot reach Windows PostgreSQL via localhost — different network namespace.

```bash
# Get Windows host IP from WSL
ip route show | grep -i default | awk '{print $3}'

# Test connection
nc -zv <windows-ip> 5432
```

Fix checklist:
- PostgreSQL listen_addresses = * (verify: SHOW listen_addresses;)
- pg_hba.conf: add host all all 0.0.0.0/0 md5
- Windows Firewall: netsh advfirewall firewall add rule name="PostgreSQL" dir=in action=allow protocol=TCP localport=5432
- Use Windows IP in JDBC URL: jdbc:postgresql://172.x.x.x:5432/jcbdb

---

## Real World Relevance

This project mirrors production systems at:

| Company | Platform | Use Case |
|---|---|---|
| Hitachi | Lumada IoT | Construction equipment monitoring |
| Bosch | Connected Industry | Factory robot condition monitoring |
| Siemens | MindSphere | Industrial machinery predictive maintenance |
| Caterpillar | Cat Connect | Heavy equipment telematics |
| ABB | Ability | Industrial automation monitoring |

---

## What I Learned Building This

- MQTT protocol internals — QoS levels, persistent sessions, port 8883 SSL
- Azure IoT Hub device authentication — SAS tokens vs X.509 certificates
- PySpark Structured Streaming — readStream, foreachBatch, awaitTermination
- WSL networking — host IP resolution, firewall rules, pg_hba.conf
- IoT data schema design — time-series tables, SMALLINT for flags, UTC timestamps
- Edge computing concepts — Azure IoT Edge, Docker on edge devices, GPIO, fault tolerance
- Real-world architecture patterns — Lambda architecture, hot path vs cold path

---

## Author

Fresher Data Engineer | Building production-grade IoT pipelines

Connect on LinkedIn — always open to discuss IoT + DE

---

## License

MIT
