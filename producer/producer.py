# producer/producer.py (phiên bản để test)
import json
from kafka import KafkaProducer
import time

print("--- Test Producer Starting ---")

producer = None
# Cố gắng kết nối đến Kafka
for i in range(10): # Thử lại 10 lần
    try:
        producer = KafkaProducer(
            bootstrap_servers=[
            'kafka-1:9092',
            'kafka-2:9093',
            'kafka-3:9094'
            ],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print(f"✅ Test Producer connected on attempt {i+1}")
        break # Thoát vòng lặp nếu kết nối thành công
    except Exception as e:
        print(f"❌ Test Producer failed to connect on attempt {i+1}. Retrying...")
        time.sleep(5)

if producer:
    test_url = "http://test-from-producer.com"
    data = {'url': test_url, 'label': None}

    print(f"Sending test URL: {test_url}")
    producer.send('url-topic', value=data)
    producer.flush()
    producer.close()
    print("--- Test URL sent. Producer finished. ---")
else:
    print("--- Could not connect to Kafka after all retries. Producer exiting. ---")