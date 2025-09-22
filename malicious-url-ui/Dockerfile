# Sử dụng một image Python gọn nhẹ
FROM python:3.9-slim

# Đặt thư mục làm việc bên trong container
WORKDIR /app

# Sao chép file requirements và cài đặt thư viện
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Sao chép toàn bộ code của ứng dụng web vào container
COPY . .

# Lệnh để chạy ứng dụng Flask khi container khởi động
# host=0.0.0.0 để có thể truy cập từ bên ngoài container
CMD ["flask", "run", "--host=0.0.0.0"]