from kafka import KafkaProducer
import pandas as pd
import json
import time

# Load the preprocessed dataset
df = pd.read_csv(r"C:\Mpesa dataset\preprocessed_fraud_dataset.csv")

# Initialize Kafka producer
producer = KafkaProducer(bootstrap_servers='localhost:9092',
                         value_serializer=lambda v: json.dumps(v).encode('utf-8'))

# Send each record as a message to the Kafka topic
for index, row in df.iterrows():
    producer.send('fraud_detection', value=row.to_dict())
    time.sleep(0.1)  # Sleep to simulate real-time data streaming

producer.flush()  # Ensure all messages are sent

# Close the Kafka producer
producer.close()    