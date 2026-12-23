FROM prom/prometheus:v3.17.0
COPY prometheus.yml alerts.yml /etc/prometheus/
# The query limits stop one heavy query (the dashboards are public on AWS) from using up the memory.
CMD ["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus", "--storage.tsdb.retention.time=7d", \
     "--query.max-samples=5000000", "--query.timeout=15s", "--query.max-concurrency=8"]
