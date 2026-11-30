# Task2
# I choose the topic of "transactions", beceause every row in the transaction.csv file represents a transaction event.
# My consumer will then aggregate the transaction amount values.
# Firstly we start with the default number of partiitions (1).


# Task3
# My Python producer (stream_csv_to_kafka) opens transactions.csv with csv.DictReader, 
# reads one row at a time, 
# serializes each row as JSON bytes, 
# and sends it as a single Kafka message to the topic. 
# It uses time.sleep(delay) (0.5s) between rows to stream gradually rather than all at once, 
# then calls flush() and close() on completion.

import csv
import json
import time
from kafka import KafkaProducer

def create_producer():
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    )
    return producer

def stream_csv_to_kafka(csv_file_path, topic_name, delay=0.5):
    producer = create_producer()
    
    try:
        with open(csv_file_path, 'r', encoding='utf-8') as file:
            for row in csv.DictReader(file):
                print(f"Sending row: {row}")
                producer.send(topic_name, value=dict(row))
                time.sleep(delay)
        
        print(" Streaming completed")
        
    except FileNotFoundError:
        print(f"Error: File not found - {csv_file_path}")
    except Exception as e:
        print(f"Error: {e}")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
   
    CSV_FILE = "/Users/veronicacornwell/Streaming_Code/Kafka-Streaming/csv_lab/data/transactions.csv"  
    TOPIC_NAME = "transactions"
    DELAY_SECONDS = 0.5 
    
    stream_csv_to_kafka(CSV_FILE, TOPIC_NAME, DELAY_SECONDS)

