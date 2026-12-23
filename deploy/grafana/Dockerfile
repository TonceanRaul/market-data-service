FROM grafana/grafana:13.4.1
# Read-only access without a login. The port must only be reachable through localhost or the tunnel.
ENV GF_AUTH_ANONYMOUS_ENABLED=true \
    GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
    GF_AUTH_DISABLE_LOGIN_FORM=true \
    GF_AUTH_BASIC_ENABLED=false \
    GF_ANALYTICS_REPORTING_ENABLED=false \
    GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH=/var/lib/grafana-dashboards/market-data.json
COPY provisioning /etc/grafana/provisioning
COPY dashboards /var/lib/grafana-dashboards
