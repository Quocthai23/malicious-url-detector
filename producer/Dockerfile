FROM python:3.9-slim

# Cài đặt netcat (nc) để kiểm tra kết nối mạng
RUN apt-get update && apt-get install -y netcat-openbsd

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY producer.py .

CMD ["python", "producer.py"]

# Không cần CMD ở đây, chúng ta sẽ định nghĩa nó trong docker-compose