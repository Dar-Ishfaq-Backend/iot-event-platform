
# 🌐 Real-Time IoT Data Processing System (Event-Driven Architecture)

This is a backend project where I built a complete event-driven system to handle real-time IoT data.
The goal was to simulate how production systems process continuous streams of data, detect anomalies, and provide live insights.

Instead of just building APIs, this project focuses on **data flow, scalability, and real-time processing**.

---

## 📐 How the System Works

At a high level, the system follows this flow:

* Simulated IoT devices generate data (temperature, humidity, etc.)
* Data is sent to Kafka as streaming events
* Consumers process the data:

  * detect anomalies
  * store results
  * send alerts
* Processed data is stored in PostgreSQL
* Redis is used for caching and real-time communication
* FastAPI exposes APIs and WebSocket streams
* A simple dashboard shows live updates

So basically, it's a pipeline:
**Devices → Kafka → Processing → Storage → API → Dashboard**

---

## 🗂 Project Structure (Simple View)

```
iot-event-platform/

producer/         → Simulates IoT devices
consumer/         → Processes events and detects anomalies
api/              → FastAPI backend (REST + WebSocket)
shared/           → Common configs and schemas
dashboard/        → Live frontend (HTML)
monitoring/       → Metrics (optional)
tests/            → Unit + integration tests
docker-compose.yml→ Runs everything together
```

Each folder represents one part of the system, similar to how real microservices are organized.

---

## 🚀 How to Run the Project

### Requirements

* Docker Desktop (important)
* Python (only if you want to run tests locally)

---

### Step 1 — Clone the project

```bash
git clone https://github.com/yourname/iot-event-platform
cd iot-event-platform
cp .env.example .env
```

---

### Step 2 — Start everything

```bash
docker compose up --build
```

This will automatically start:

* PostgreSQL
* Redis
* Kafka + Zookeeper
* API server
* Data producer (simulated devices)
* Consumers
* Aggregator
* Kafka UI

---

### Step 3 — Check if it’s running

```bash
docker compose ps
```

Test API:

```bash
curl http://localhost:8000/health
```

---

### Step 4 — Open dashboard

Open:

```
dashboard/index.html
```

Or:

```bash
cd dashboard
python -m http.server 3000
```

Then go to:

```
http://localhost:3000
```

---

### Step 5 — Explore APIs

* Swagger docs:
  `http://localhost:8000/docs`

* Kafka UI:
  `http://localhost:8080`

---

## 📡 API Overview

| Endpoint                     | What it does                 |
| ---------------------------- | ---------------------------- |
| `/health`                    | Checks if service is alive   |
| `/ready`                     | Checks DB + Redis connection |
| `/analytics/events`          | Get processed events         |
| `/analytics/alerts`          | Get anomaly alerts           |
| `/analytics/aggregations`    | Get time-based stats         |
| `/analytics/devices/summary` | Device overview              |
| `/analytics/stats`           | Overall system metrics       |
| `/ws/stream`                 | Real-time updates            |

---

## 🧪 Running Tests

```bash
pip install -r requirements.txt
pytest tests/unit/ -v
```

---

## ⚙️ Key Design Choices (Interview Explanation)

These are the things you can confidently explain in interviews:

**Why Kafka?**
Because it supports streaming, replaying events, and scaling using partitions.

**Why Redis?**
Used for fast communication and pushing real-time updates to clients.

**Why PostgreSQL?**
Reliable storage for structured data and analytics queries.

**Why FastAPI?**
Easy to build async APIs with automatic documentation.

**Why event-driven design?**
It decouples components, making the system scalable and easier to extend.

---

## 📊 Scalability (Simple Explanation)

* You can increase consumers to handle more data
* Kafka partitions allow parallel processing
* API can be scaled horizontally
* Redis helps reduce load with caching

---

## 🔧 What I Would Improve Next

If I continue working on this project, I would add:

* Better monitoring (Grafana + Prometheus)
* Schema validation using Avro/Protobuf
* CI/CD pipeline for automation
* Authentication (JWT)
* Kubernetes deployment
* More advanced anomaly detection using ML

---

## 📚 Tech Stack

* Python 3.12
* FastAPI
* Apache Kafka
* PostgreSQL
* Redis
* Docker
* Pydantic
* asyncpg
* aiokafka

---

## 🎯 What This Project Shows

This project demonstrates:

* Understanding of real-time data systems
* Event-driven architecture
* Backend development with async Python
* Working with Kafka and streaming data
* System design thinking

---

## 💬 How to Explain This Project in an Interview

You can say:

> “I built a real-time IoT data processing system using Kafka where simulated devices send data, consumers process it, detect anomalies, and store results. I used Redis for real-time updates and FastAPI for APIs and WebSocket streaming. The system is designed to be scalable and modular.”

---
