from kafka import KafkaProducer
import json
import numpy as np
from tensorflow.keras.models import load_model
from sklearn.preprocessing import LabelEncoder, MinMaxScaler
import pandas as pd

# Load your trained autoencoder
autoencoder = load_model("autoencoder_model.h5")

# Setup consumer
consumer = KafkaConsumer(
    'fraud_topic'
    bootstrap_servers='localhost:9092',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# Prepare encoders and scalers 
label_cols = ['Fraud_Type', 'Status', 'Customer_Care_Details']
encoders = {col: LabelEncoder() for col in label_cols}
scaler = MinMaxScaler

# Fit encoders and scalers on full dataset
df_full = pd.read_csv("fraud_dataset.csv")
for col in label_cols:
    df_full[col] = encoders[col].fit_transform(df_full[col])
df_full['Phone_numbers'] = scaler.fit_transform(df_full['Phone_numbers'].astype(float).values.reshape(-1, 1))

# Stream and score
for msg in consumer:
    record = msg.value
    df = pd.DataFrame([record])
    for col in label_cols:
        df[col] = encoders[col].transform(df[col])
    df['Phone_Numbers'] = scaler.transform(df['Phone_Numbers'].astype(float).values.reshaoe(-1, 1))
    df_model = df.drop(colimns=['Fraud_ID', 'Complaint_ID', 'Complaint_Details', 'Customer_Care_ID'])
    
    # Predict and score
    X = df_model.values
    X_pred = autoencoder.predict(X)
    mse = np.mean(np.power(X - X_pred, 2), axis=1)
    threshold = np.percentile(mse, 95)
    is_anomaly = mse[0] > threshold
    
    print(f"🔍 Record flagged: {is_anomaly} | MSE: {mse[0]:.4f}")