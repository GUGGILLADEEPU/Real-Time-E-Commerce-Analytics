# Real-Time E-Commerce Analytics System

Production-quality end-to-end Big Data Analytics system utilizing PySpark, Kafka, Docker, and Streamlit.

## Architecture

```text
[Data Generator (Python)] ---> [Kafka Cluster (Docker)] ---> [PySpark Structured Streaming]
                                                                        |
                                                                        | (Windowed/Complete CSV Sets)
                                                                        v
                                                             [Streamlit Dashboard]
```

## Features Deep Dive
- **Real-Time Data Generator**: Robust simulation emitting varied realistic patterns, spontaneous flash sale spikes, and configurable retries directly mapped towards standard ecommerce variables.
- **PySpark Stream Processing**: Showcases scalable streaming implementation incorporating PySpark structured streaming native schemas, watermarking strategies circumventing late data blocks, parallel exception handlers natively bypassing complete mode incompatibilities via Python standard function proxies (foreachBatch) and comprehensive Ivy fix methodologies explicitly tracking temp OS caching.
- **Streamlit Dashboard**: Dynamically polls multiple streaming directories extracting the latest operational CSV "parts-" intelligently bypassing IO races while graphing real-time anomaly behaviors smoothly.
- **Resilient Kafka Networking**: Leverages externalized docker components handling localized networking explicitly natively routing traffic without complicated virtualization.

## Technical Requirements
- Docker & Docker Compose
- Python 3.8+ 
- Java 8 or 11 (Winutils prerequisites installed successfully natively for Windows compatibility)

---

## Instructions & Setup Guide

### 1. Build and Prepare Environment
```powershell
# In Windows PowerShell, install primary processing dependencies.
pip install kafka-python pyspark pandas streamlit fastapi uvicorn[standard]
```

### 2. Run the FastAPI Service
From the main project directory, launch the API with:
```powershell
python api.py
```

Then open:
```text
http://localhost:8000/docs
```

### 3. Run All Services
To launch the entire stack automatically (Docker Kafka, Data Generator, PySpark Consumer, Streamlit Dashboard, and FastAPI), navigate to the main project directory and execute the `run_all.ps1` script:
```powershell
# Navigate up one level to the main directory
cd ..
.\run_all.ps1
```
*(Wait while the script brings up Docker and launches the necessary terminal windows for the Producer, Consumer, Dashboard, and FastAPI)*

### 4. Stop All Services
To gracefully shut down the analytics stack—terminating the Python processes and stopping the Docker containers—execute the `stop_all.ps1` script:
```powershell
.\stop_all.ps1
```

## Resume Project Bullet Highlights
- **Designed and engineered** a rapid real-time big data analytical pipeline heavily using Apache Kafka, structured PySpark aggregation and interactive Streamlit tracking to orchestrate large throughput.
- **Programmed sophisticated PySpark streaming logic** integrating Watermarks processing native time constraints allowing micro-batch operations to efficiently calculate high variance transaction data.
- **Architected unified cross-environment bindings** utilizing sophisticated Docker Compose host-binding interfaces securely mitigating localized port limitations directly inside containerized ecosystems. 
- **Automated Anomaly detection matrices** leveraging instantaneous DataFrame filtering isolating variable anomalies presenting responsive action metrics minimizing lag natively inside visual representations.

*(Screenshots Placeholders)*
[Insert Dashboard Screenshot Here]
[Insert Data Flow Console Output Screenshot Here]
