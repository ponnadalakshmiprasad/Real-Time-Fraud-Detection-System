# 🛡️ Real-Time Fraud Detection System

**A Machine Learning pipeline that detects fraudulent credit card transactions in real-time using Kafka and XGBoost.**

![Python](https://img.shields.io/badge/Python-3.9-blue)
![Machine Learning](https://img.shields.io/badge/Model-XGBoost-orange)
![Streaming](https://img.shields.io/badge/Streaming-Apache%20Kafka-black)
![Container](https://img.shields.io/badge/Docker-Compose-2496ED)

## 📌 Project Overview
Traditional fraud detection analyzes data in batches (e.g., overnight). This project treats fraud detection as a **stream processing problem**, catching anomalies milliseconds after they occur.

It consists of:
1.  **The Brain:** An XGBoost Classifier trained on the highly imbalanced Credit Card Fraud Detection dataset (284k+ records).
2.  **The Stream:** A local Apache Kafka cluster (Zookeeper + Broker) managing the data flow.
3.  **The Simulation:** A Producer script that mimics live credit card swipes.
4.  **The Detective:** A Consumer script that loads the model and flags suspicious transactions instantly.

## 🚀 Key Results
* **Precision:** ~89% (High trust; low false alarms)
* **Recall:** ~83% (High safety; catches most fraud)
* **Latency:** Real-time inference (<50ms per transaction)

## 📸 Demo
*The system in action: detecting a high-value fraud transaction with 99.99% confidence.*

![Real-Time Alert](/Users/prasad/Desktop/Resume_Project/Screenshot 2025-12-25 at 3.45.57 PM.png)

## 🛠️ Tech Stack
* **Model Training:** Python, Pandas, Scikit-Learn, XGBoost
* **Stream Processing:** Apache Kafka, Kafka-Python
* **Infrastructure:** Docker, Docker Compose
* **Data Handling:** Imbalanced-Learn (SMOTE/undersampling techniques were explored)

## ⚙️ How to Run
1.  **Start Infrastructure:**
    ```bash
    docker-compose up
    ```
2.  **Start the Detective (Consumer):**
    ```bash
    python consumer.py
    ```
3.  **Start the Simulation (Producer):**
    ```bash
    python producer.py
    ```