FROM prom/prometheus:v3.17.0
COPY prometheus.yml alerts.yml /etc/prometheus/
CMD ["--config.file=/etc/prometheus/prometheus.yml", "--storage.tsdb.path=/prometheus", "--storage.tsdb.retention.time=7d"]
