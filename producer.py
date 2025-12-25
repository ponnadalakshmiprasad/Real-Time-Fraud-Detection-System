import pandas as pd
import json
import time
import random
from kafka import KafkaProducer

# 1. Connect to Kafka
print("🔌 Connecting to Kafka...")
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# 2. Load Data
df = pd.read_csv('creditcard.csv')
print("🚀 Simulation Starting...")

while True:
    # Pick a random row
    random_row = df.sample(1).to_dict(orient='records')[0]
    
    # Remove the answer key (Class)
    actual_class = random_row.pop('Class') 
    
    # Send to Kafka
    producer.send('transactions', value=random_row)
    
    # Visual Log for you
    if actual_class == 1:
        print(f"Sent: FRAUDULENT Transaction (${random_row['Amount']})")
    else:
        print(f"Sent: Legit Transaction (${random_row['Amount']})")
        
    # Sleep (fast simulation)
    time.sleep(0.2)