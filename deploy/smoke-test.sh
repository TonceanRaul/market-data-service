#!/usr/bin/env bash
# Checks a running stack (docker compose up -d) from the outside: feeds, gRPC, Prometheus, Grafana.
set -euo pipefail
cd "$(dirname "$0")/.."

retry() { # description, command...
    local what=$1
    shift
    for _ in $(seq 1 45); do
        if "$@" >/dev/null 2>&1; then
            echo "ok    $what"
            return
        fi
        sleep 1
    done
    echo "FAIL  $what"
    exit 1
}
all_prices() { # a quote and a trade for each of the 6 instruments, all of them live
    local out
    out=$(docker compose exec -T market-data md-client snapshot)
    [[ $(wc -l <<<"$out") -eq 12 && $out != *cached* ]]
}
prometheus_has() { curl -sf -G localhost:9090/api/v1/query --data-urlencode "query=$1" | grep -q '"value":'; }

retry "both feeds connected" curl -sf localhost:9100/readyz
retry "gRPC serves live prices for all instruments" all_prices
retry "Prometheus collects metrics" prometheus_has 'up{job="market-data"} == 1'
retry "Prometheus has prices" prometheus_has 'md_price{type="last"} > 0'
for dashboard in market-data prices; do
    retry "Grafana has the dashboard '$dashboard'" curl -sf "localhost:3000/api/dashboards/uid/$dashboard"
done
docker compose exec -T market-data md-client bench --seconds 5
