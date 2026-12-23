FROM grafana/grafana:13.4.1
# Read-only access without a login. On AWS this is public (through API Gateway), so there is no login form and
# no admin account that could be guessed, no /metrics, and
# no direct proxy to Prometheus (the allowlist holds only a name that cannot exist). Grafana Live is off: API Gateway HTTP APIs have no WebSockets.
ENV GF_AUTH_ANONYMOUS_ENABLED=true \
    GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
    GF_AUTH_DISABLE_LOGIN_FORM=true \
    GF_AUTH_BASIC_ENABLED=false \
    GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION=true \
    GF_SECURITY_DATA_SOURCE_PROXY_WHITELIST=none.invalid:1 \
    GF_METRICS_ENABLED=false \
    GF_SNAPSHOTS_ENABLED=false \
    GF_LIVE_MAX_CONNECTIONS=0 \
    GF_SERVER_ENABLE_GZIP=true \
    GF_ANALYTICS_REPORTING_ENABLED=false \
    GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/grafana-dashboards/prices.json
COPY provisioning /etc/grafana/provisioning
COPY dashboards /var/lib/grafana-dashboards
