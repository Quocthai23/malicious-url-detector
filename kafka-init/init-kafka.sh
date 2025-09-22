

echo "⏳ Waiting for Kafka to be ready... (sleeping for 20 seconds)"

sleep 20

echo "✅ Creating Kafka topics..."


kafka-topics.sh --create --if-not-exists --topic malicious_urls_raw \
  --bootstrap-server kafka-1:9092 \
  --replication-factor 3 \
  --partitions 3


kafka-topics.sh --create --if-not-exists --topic malicious_urls_classified \
  --bootstrap-server kafka-1:9092 \
  --replication-factor 3 \
  --partitions 3


kafka-topics.sh --create --if-not-exists --topic url-topic \
  --bootstrap-server kafka-1:9092 \
  --replication-factor 3 \
  --partitions 3

echo "✅ All topics created successfully!"

kafka-topics.sh --create --if-not-exists --topic url_results \
  --bootstrap-server kafka-1:9092 \
  --replication-factor 3 \
  --partitions 3