import requests
from bs4 import BeautifulSoup
import json
from kafka import KafkaProducer
import time
from urllib.parse import urljoin, urlparse

KAFKA_BROKERS = ['kafka-1:9092', 'kafka-2:9093', 'kafka-3:9094'] 
PRODUCER_TOPIC = 'url-topic'

def get_kafka_producer():
    producer = None
    max_retries = 10
    for i in range(max_retries):
        try:
            print(f"Attempting to connect to Kafka (Attempt {i+1})...")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                request_timeout_ms=5000
            )
            print("✅ Kafka Producer connected successfully!")
            return producer
        except Exception as e:
            print(f"❌ Kafka Producer failed to connect on attempt {i+1}: {e}. Retrying...")
            time.sleep(5)
    print("--- ❌ Giving up on Kafka connection. Producer is None. ---")
    return None

def crawl_and_send_urls(start_url, producer, max_depth=1, current_depth=0, visited_urls=None):
    if visited_urls is None:
        visited_urls = set()

    if current_depth > max_depth or start_url in visited_urls:
        return

    print(f"Crawling: {start_url} (Depth: {current_depth})")
    visited_urls.add(start_url)

    try:
        response = requests.get(start_url, timeout=10)
        response.raise_for_status() # Ném lỗi cho mã trạng thái HTTP xấu (4xx hoặc 5xx)
        soup = BeautifulSoup(response.text, 'html.parser')

        # Gửi URL gốc (start_url) đến Kafka
        data = {'url': start_url}
        producer.send(PRODUCER_TOPIC, value=data)
        print(f"Sent to Kafka: {start_url}")

        # Tìm tất cả các thẻ <a> và trích xuất href
        for link in soup.find_all('a', href=True):
            href = link['href']
            absolute_url = urljoin(start_url, href) # Chuyển đổi URL tương đối thành tuyệt đối

            # Lọc bỏ các URL không phải http/https hoặc các loại file không mong muốn
            if absolute_url.startswith(('http://', 'https://')) and not any(absolute_url.endswith(ext) for ext in ['.pdf', '.zip', '.rar', '.jpg', '.png', '.gif']):
                # Gửi các URL tìm thấy đến Kafka
                data = {'url': absolute_url}
                producer.send(PRODUCER_TOPIC, value=data)
                print(f"Sent to Kafka: {absolute_url}")

                # Tiếp tục crawl các URL tìm thấy (nếu chưa đạt max_depth)
                crawl_and_send_urls(absolute_url, producer, max_depth, current_depth + 1, visited_urls)

    except requests.exceptions.RequestException as e:
        print(f"Error crawling {start_url}: {e}")
    except Exception as e:
        print(f"An unexpected error occurred: {e}")

if __name__ == "__main__":
    producer = get_kafka_producer()
    if producer:
        # Danh sách các URL ban đầu để bắt đầu crawl
        initial_urls = [
            "https://vnexpress.net/",
            "https://dantri.com.vn/",
            # Thêm các URL khác mà bạn muốn hệ thống bắt đầu crawl
        ]
        
        for url in initial_urls:
            crawl_and_send_urls(url, producer, max_depth=0) # Chỉ crawl trang ban đầu, không đi sâu
            time.sleep(5) # Chờ một chút giữa các lần crawl để tránh bị chặn

        producer.flush() # Đảm bảo tất cả tin nhắn được gửi đi
        producer.close()
        print("Web crawling finished.")
    else:
        print("Could not get Kafka producer. Exiting.")