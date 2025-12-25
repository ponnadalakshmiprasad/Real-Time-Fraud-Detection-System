import json
import joblib
import pandas as pd
import time
from kafka import KafkaConsumer
from datetime import datetime

# 1. Load Model
print("🧠 Loading the Brain...")
model = joblib.load('fraud_model.pkl')
print("✅ Model Loaded!")

# 2. Define Exact Column Order (Must match training!)
# We create a list [V1, V2, ..., V28, Amount]
expected_columns = [f"V{i}" for i in range(1, 29)] + ['Amount']

# 3. Connect to Kafka
print("👂 Connecting to Kafka Stream...")
consumer = None
while consumer is None:
    try:
        consumer = KafkaConsumer(
            'transactions',
            bootstrap_servers=['localhost:9092'],
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print("✅ Connected to Kafka!")
    except Exception:
        print("⏳ Waiting for Kafka...")
        time.sleep(5)

# 4. Process Stream
print("🚀 Real-Time Detection Active... (Showing Probability Scores)")
try:
    for message in consumer:
        transaction = message.value
        
        # Prepare data
        df_scan = pd.DataFrame([transaction])
        
        # FORCE COLUMN ORDER (The Fix)
        # 1. Drop Time if exists
        if 'Time' in df_scan.columns:
            df_scan = df_scan.drop('Time', axis=1)
        
        # 2. Reorder columns to match training exactly
        df_scan = df_scan[expected_columns]
        
        # Predict
        prediction = model.predict(df_scan)[0]
        probability = model.predict_proba(df_scan)[0][1] # Get the % confidence
        
        # Print Alert OR just the probability
        if prediction == 1:
            timestamp = datetime.now().strftime("%H:%M:%S")
            print(f"\n🚨 ALERT [{timestamp}] FRAUD DETECTED!")
            print(f"   Amount: ${transaction['Amount']:.2f}")
            print(f"   Confidence: {probability:.4f} (Very High!)")
            print("-" * 30)
        else:
            # Print the probability for legit ones too, just to verify it's working
            # (It should be very low, like 0.0001)
            print(f"Legit ({probability:.4f})", end=" | ", flush=True)

except KeyboardInterrupt:
    print("\n🛑 Detective shutting down.")