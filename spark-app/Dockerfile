# Sử dụng image Spark của Bitnami làm nền
FROM bitnami/spark:3.5

# Chuyển sang user root để có quyền cài đặt
USER root

# Cài đặt thư viện hệ thống còn thiếu cho LightGBM
RUN apt-get update && apt-get install -y libgomp1

# Đặt thư mục làm việc mặc định
WORKDIR /app

# Thêm thư mục /app vào PYTHONPATH
ENV PYTHONPATH "${PYTHONPATH}:/app"

# Sao chép file requirements.txt vào trước
COPY requirements.txt .

# Chạy lệnh cài đặt các thư viện Python
RUN pip install --no-cache-dir -r requirements.txt

# Sao chép TOÀN BỘ các file code Python và dữ liệu cần thiết
COPY . .

# Chuyển về user mặc định của image
USER 1001