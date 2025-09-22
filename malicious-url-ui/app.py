import json
import time
from flask import Flask, render_template, request, redirect, url_for
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure
import requests # <-- Thêm import này để gọi API của crawler

app = Flask(__name__)
# Cấu hình
KAFKA_BROKERS = ['kafka-1:9092', 'kafka-2:9093', 'kafka-3:9094']
PRODUCER_TOPIC = 'url-topic'
MONGO_URI = 'mongodb://mongo:27017/'

# --- HÀM TẠO PRODUCER "KIÊN NHẪN" HƠN ---
def get_kafka_producer():
    producer = None
    for i in range(9):
        try:
            print(f"Attempting to connect to Kafka (Attempt {i+1})...")
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BROKERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                request_timeout_ms=5000
            )
            print("✅ Kafka Producer connected successfully!")
            return producer
        except NoBrokersAvailable:
            print(f"❌ Could not connect. Retrying in 5 seconds...")
            time.sleep(5)
    print("--- ❌ Giving up on Kafka connection. Producer is None. ---")
    return None

# --- HÀM TẠO MONGO CLIENT "KIÊN NHẪN" HƠN ---
def get_mongo_db():
    client = None
    for i in range(9):
        try:
            print(f"Attempting to connect to MongoDB (Attempt {i+1})...")
            client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
            client.admin.command('ping')
            print("✅ MongoDB connected successfully!")
            return client.malicious_urls_db
        except ConnectionFailure as e:
            print(f"❌ MongoDB connection failed: {e}. Retrying in 5 seconds...")
            time.sleep(5)
        except Exception as e:
            print(f"❌ An unexpected error occurred during MongoDB connection: {e}. Retrying...")
            time.sleep(5)
    print("--- ❌ Giving up on MongoDB connection. DB client is None. ---")
    return None

@app.route('/', methods=['GET', 'POST'])
def index():
    if request.method == 'POST':
        # Logic này dành cho việc gửi nhiều URL trực tiếp
        # Kiểm tra xem form nào đã được submit (dựa vào tên trường)
        if 'urls' in request.form: # Form gửi URL thủ công
            urls_input = request.form['urls']
            urls_to_check = [url.strip() for url in urls_input.split('\n') if url.strip()]
            
            producer = get_kafka_producer()
            sent_count = 0
            failed_urls = []

            if producer:
                for url_to_check in urls_to_check:
                    try:
                        data = {'url': url_to_check}
                        producer.send(PRODUCER_TOPIC, value=data)
                        print(f"URL sent to Kafka: {url_to_check}")
                        sent_count += 1
                    except Exception as e:
                        print(f"Lỗi khi gửi URL '{url_to_check}' đến Kafka: {e}")
                        failed_urls.append(url_to_check)
                
                producer.flush() 

                if sent_count > 0:
                    message = f"Đã gửi thành công {sent_count} URL để xử lý."
                    if failed_urls:
                        message += f" Lỗi khi gửi các URL sau: {', '.join(failed_urls)}."
                else:
                    message = "Không có URL nào hợp lệ được gửi."
                
                return render_template('index.html', message=message)
            else:
                error_msg = "Lỗi: Không thể gửi URL. Không kết nối được tới hệ thống xử lý Kafka."
                return render_template('index.html', message=error_msg)
        
        # Nếu không phải form gửi URL thủ công, có thể là lỗi hoặc form khác
        return render_template('index.html', message="Yêu cầu không hợp lệ.")
    
    return render_template('index.html', message=None)


# --- ROUTE MỚI ĐỂ BẮT ĐẦU CRAWL ---
@app.route('/start_crawl', methods=['POST'])
def start_crawl_ui():
    start_url = request.form['start_url'].strip()
    # Chuyển đổi max_depth sang int, mặc định là 0 nếu không có hoặc lỗi
    try:
        max_depth = int(request.form.get('max_depth', 0))
    except ValueError:
        max_depth = 0 # Gán mặc định nếu không phải số

    if not start_url:
        return render_template('index.html', message="Vui lòng nhập URL bắt đầu crawl.")

    # Gửi yêu cầu POST đến API của dịch vụ web-crawler
    # Sử dụng tên dịch vụ 'web-crawler' và cổng nội bộ của nó (5002)
    crawler_api_url = "http://web-crawler:5002/crawl"
    headers = {'Content-Type': 'application/json'}
    payload = {'url': start_url, 'max_depth': max_depth}

    try:
        response = requests.post(crawler_api_url, headers=headers, json=payload, timeout=15) # Tăng timeout
        response.raise_for_status() # Ném lỗi cho mã trạng thái HTTP xấu (4xx hoặc 5xx)
        
        crawler_response = response.json()
        if crawler_response.get("status") == "success":
            message = f"✅ Yêu cầu crawl đã được gửi: {crawler_response.get('message')}"
        else:
            message = f"❌ Lỗi từ Crawler: {crawler_response.get('message', 'Không rõ')}"
        
        return render_template('index.html', message=message)

    except requests.exceptions.ConnectionError:
        message = "❌ Lỗi kết nối đến dịch vụ Web Crawler. Đảm bảo nó đang chạy và healthy."
    except requests.exceptions.Timeout:
        message = "❌ Yêu cầu đến Web Crawler bị hết thời gian. Dịch vụ có thể bận hoặc không phản hồi."
    except requests.exceptions.RequestException as e:
        message = f"❌ Lỗi khi gọi API của Web Crawler: {e}"
    except Exception as e:
        message = f"❌ Một lỗi không mong muốn đã xảy ra: {e}"
        
    return render_template('index.html', message=message)


# --- ROUTE KẾT QUẢ (Giữ nguyên logic) ---
@app.route('/results')
def results():
    db = get_mongo_db()
    all_results = []
    if db is not None:
        try:
            predictions_cursor = db.predictions.find().sort("processed_at", -1).limit(20)
            all_results = list(predictions_cursor)
        except Exception as e:
            print(f"Error querying MongoDB: {e}")

    return render_template('results.html', results=all_results)

@app.route('/stats')
def stats():
    db = get_mongo_db()
    chart_data = {'labels': [], 'data': []}

    if db is not None:
        try:
            pipeline = [
                {"$group": {"_id": "$prediction", "count": {"$sum": 1}}},
                {"$sort": {"_id": 1}}
            ]
            stats_cursor = db.predictions.aggregate(pipeline)
            for item in stats_cursor:
                chart_data['labels'].append(item['_id'])
                chart_data['data'].append(item['count'])
            print(f"Chart Data: {chart_data}")
        except Exception as e:
            print(f"Error querying MongoDB for stats: {e}")

    return render_template('stats.html', chart_data=chart_data)

if __name__ == '__main__':
    get_kafka_producer()
    get_mongo_db()
    app.run(host='0.0.0.0', port=5000, debug=True)