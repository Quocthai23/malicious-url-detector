import joblib
import pandas as pd
import numpy as np
import re
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp
from pyspark.sql.types import StructType, StringType, IntegerType

from features import get_numerical_values

# --- 1) Tải mô hình ---
MODEL_PATH = "/app/model/malicious_url_model.pkl" 
pipeline = joblib.load(MODEL_PATH)
print("Pipeline loaded successfully!")

# --- 2) Khởi tạo SparkSession ---
spark = SparkSession.builder \
    .appName("MaliciousURLtoMongo") \
    .getOrCreate()

spark.sparkContext.addFile("tlds.txt")
spark.sparkContext.setLogLevel("WARN")
print("SparkSession created.")

# --- 3) Hàm tiện ích làm sạch tên cột ---
def clean_col_names(df):
    cols = df.columns; new_cols = []; col_counts = defaultdict(int)
    for col in cols:
        new_col = re.sub(r'[^\w]+', '_', col).strip('_')
        cleaned_name = new_col
        while cleaned_name in new_cols:
            col_counts[new_col] += 1
            cleaned_name = f"{new_col}_{col_counts[new_col]}"
        new_cols.append(cleaned_name)
    df.columns = new_cols
    return df

# --- 4) Schema và đọc stream từ Kafka ---
schema = StructType().add("url", StringType())
kafka_df = spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka-1:9092,kafka-2:9093,kafka-3:9094").option("subscribe", "url-topic").load()
parsed_df = kafka_df.selectExpr("CAST(value AS STRING) AS json_str").select(from_json(col("json_str"), schema).alias("data")).select("data.url")
print("Reading stream from Kafka topic 'url-topic'...")

# --- 5) Hàm xử lý batch ---
def process_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return
    print(f"--- Processing Batch ID: {batch_id} ---")
    
    urls_to_process = [row.url for row in batch_df.collect()]
    if not urls_to_process:
        return
    print(f"Received {len(urls_to_process)} URLs.")
    
    results = []
    class_mapping = {
        0: 'benign',
        1: 'defacement',
        2: 'phishing',
        3: 'malware'
    }

    try:
        # Lặp qua từng URL và thực hiện dự đoán
        for url in urls_to_process:
            if not url:
                continue
            
            # Trích xuất đặc trưng số cho một URL
            numerical_values = get_numerical_values(url)
            
            # Chuẩn bị dữ liệu đầu vào cho pipeline
            # Chuyển đổi dict thành mảng numpy theo đúng thứ tự
            feature_array = np.array(list(numerical_values.values())).reshape(1, -1)
            
            # Dự đoán bằng pipeline
            prediction_int = pipeline.predict(feature_array)[0]
            prediction_label = class_mapping.get(prediction_int, 'Unknown')
            
            results.append({'url': url, 'prediction': prediction_label})

        if not results:
            return
            

        results_spark_df = spark.createDataFrame(pd.DataFrame(results))

        results_with_timestamp = results_spark_df.withColumn("processed_at", current_timestamp())
        

        results_with_timestamp.write \
            .format("mongodb") \
            .mode("append") \
            .option("connection.uri", "mongodb://mongo:27017/malicious_urls_db.predictions") \
            .save()
            
        print(f"✅ Successfully wrote {results_with_timestamp.count()} records to MongoDB.")

    except Exception as e:
        import traceback
        print(f"❌ An error occurred during batch processing: {e}")
        traceback.print_exc()

# --- 6) Khởi chạy Streaming job ---
query = parsed_df.writeStream.foreachBatch(process_batch).start()
print("Streaming query started. Waiting for termination...")
query.awaitTermination()
