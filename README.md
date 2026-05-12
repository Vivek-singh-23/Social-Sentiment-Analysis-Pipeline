# 🚀 Real-Time Social Media Sentiment Pipeline

A scalable multi-cloud streaming analytics pipeline for processing, enriching, analyzing, and visualizing social media sentiment data in real time.

---

# 📌 Overview

This project implements an end-to-end real-time sentiment analytics platform capable of:

- Ingesting social media events continuously
- Enriching streaming data with metadata
- Detecting trending hashtags and viral content
- Performing real-time sentiment analytics
- Routing events across Azure and GCP
- Delivering analytics-ready data into Snowflake
- Powering dashboard-based business insights

The architecture is designed for scalability, reliability, low-latency processing, and cross-cloud interoperability.

---

# 🏗️ Architecture

```text
                    ┌──────────────────────┐
                    │   posts.json         │
                    │   users.json         │
                    │   hashtags.json      │
                    └──────────┬───────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │   Producer Service   │
                    │  (Azure Event Hub)   │
                    └──────────┬───────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │    Raw Event Hub     │
                    │       (eh-1)         │
                    └──────────┬───────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │   Enricher Service   │
                    │ User + Hashtag Join  │
                    └──────────┬───────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │  Enriched Event Hub  │
                    │       (eh-2)         │
                    └──────┬───────┬───────┘
                           │       │
            ┌──────────────┘       └──────────────┐
            ▼                                     ▼
┌──────────────────────┐              ┌──────────────────────┐
│ Azure Stream         │              │ Router Microservice  │
│ Analytics            │              │ Azure → GCP Bridge   │
└──────────┬───────────┘              └──────────┬───────────┘
           │                                     │
           ▼                                     ▼
┌──────────────────────┐              ┌──────────────────────┐
│ ADLS Gen2            │              │ GCP Pub/Sub          │
└──────────┬───────────┘              └──────────┬───────────┘
           │                                     │
           ▼                                     ▼
┌──────────────────────┐              ┌──────────────────────┐
│ Synapse Analytics    │              │ GCS Writer Service   │
└──────────────────────┘              └──────────┬───────────┘
                                                  │
                                                  ▼
                                      ┌──────────────────────┐
                                      │ Google Cloud Storage │
                                      └──────────┬───────────┘
                                                  │
                                                  ▼
                                      ┌──────────────────────┐
                                      │ Snowflake Warehouse  │
                                      └──────────┬───────────┘
                                                  │
                                                  ▼
                                      ┌──────────────────────┐
                                      │ Dashboards & KPIs    │
                                      └──────────────────────┘
```

---

# 🎯 Business Objectives

- Build a real-time social media monitoring pipeline
- Analyze streaming sentiment data from multiple platforms
- Detect trending hashtags and viral posts
- Enable brand monitoring and engagement analytics
- Support scalable real-time processing across cloud providers
- Provide business-ready dashboard insights

---

# 🛠️ Technology Stack

| Layer | Technology |
|---|---|
| Streaming Ingestion | Azure Event Hub |
| Stream Processing | Azure Stream Analytics |
| Data Routing | GCP Pub/Sub |
| Data Lake | Azure Data Lake Gen2 + GCS |
| Data Warehouse | Snowflake |
| Orchestration | Docker Compose |
| Cloud Providers | Azure + GCP |
| Programming Language | Python |

---

# 📦 Key Features

- Real-time event streaming
- Cross-cloud architecture
- Sentiment aggregation
- Trending hashtag detection
- Viral post identification
- Snowflake analytics warehouse
- Dashboard-ready KPIs
- Scalable distributed processing

---

# 📈 Dashboard Reports

## Platform Performance Overview

Tracks:
- Engagement trends
- Platform growth
- Sentiment activity

## Sentiment Distribution

Shows:
- Positive sentiment
- Negative sentiment
- Neutral sentiment

## Top Hashtags

Displays:
- Most engaging hashtags
- Viral trends
- Mention spikes

---

# 🔒 Reliability Features

- Offset checkpointing
- Replay support
- At-least-once delivery
- Partition-based scaling
- Fault-tolerant streaming

---

# 🚀 Future Enhancements

- ML-based sentiment prediction
- Real-time anomaly detection
- Kafka integration
- Multi-region deployment
- AI-powered summarization

# 📜 License

Educational and portfolio use only.
