# Low-Latency Market Data Service

[![ci-cd](https://github.com/TonceanRaul/market-data-service/actions/workflows/ci.yml/badge.svg)](https://github.com/TonceanRaul/market-data-service/actions/workflows/ci.yml)

A service in **C++ and Rust** that reads exchange feeds over WebSocket, normalizes them in a **lock-free
pipeline** and serves them over **gRPC**. The hot state is kept in **Redis**, latency histograms go to
**Prometheus and Grafana**, and everything runs in **Docker**, locally or on **AWS** (ECS Fargate).

**Live website: https://d2o2z06762au0b.cloudfront.net** (it shows a recording while the service is switched off)

```mermaid
flowchart LR
    B["Binance"] -->|WebSocket| FB["feed task<br/>(Rust)"]
    C["Coinbase"] -->|WebSocket| FC["feed task<br/>(Rust)"]
    FB -->|ring| E["engine thread (C++)<br/>parse, normalize,<br/>check sequence"]
    FC -->|ring| E
    E -->|ring| D["dispatcher thread<br/>(Rust)"]
    D -->|queue per client| G["gRPC streams"]
    D --> L[("latest state<br/>(seqlock)")]
    L -.->|every 20 ms| R[("Redis")]
    L -.-> S["gRPC snapshots"]
    D -.-> P["Prometheus, Grafana"]
```

Solid lines are the hot path, dotted lines are off to the side: if Redis is slow or down, ticks keep flowing.

## Run it

You only need Docker.

```bash
docker compose up -d --build                             # with simulated exchanges, works offline
docker compose exec market-data md-client watch          # live ticks
docker compose exec market-data md-client snapshot       # latest state
docker compose exec market-data md-client book           # live order books
docker compose exec market-data md-client bench          # latency, measured by a client
docker compose down
```

With the **real Binance and Coinbase feeds** (public data, no account needed):

```bash
docker compose -f docker-compose.yml -f docker-compose.live.yml up -d --build
```

Grafana is on http://localhost:3000 (no login), with two dashboards: **Market data service** (latency and
health) and [**Prices**](http://localhost:3000/d/prices). Prometheus on http://localhost:9090, gRPC on `localhost:50051` (with
reflection, so `grpcurl -plaintext localhost:50051 list` works). The API is defined in
[market_data.proto](crates/service/proto/market_data.proto).

The website runs with Node.js, on the data of the local service:

```bash
cd web && npm ci && npm run dev                          # http://localhost:5173
```

Things to try: `SIM_GAP_PCT=5` (lost trades are detected), `SIM_RATE=100000` (load),
`WAIT_STRATEGY=spin` (lowest latency), and `docker compose stop redis` (streams don't notice). `SIM_GAP_PCT` also loses order book changes. Set the
variables in front of `docker compose up -d`.

## How it works

| Property | How |
|---|---|
| **Lock-free pipeline** | Every ring has one producer and one consumer, so it needs no locks and no compare-and-swap ([spsc_ring.hpp](crates/engine/cpp/spsc_ring.hpp)). In Rust the ends of a ring cannot be cloned, so a second producer does not compile ([lib.rs](crates/engine/src/lib.rs)) |
| **Exact prices** | Prices are integers scaled by 1e8, never floating point. A value that does not fit exactly is rejected and counted, not rounded |
| **Lost data is visible** | Trade ids are consecutive, so a jump means lost trades: the next tick says how many (`missed_before`). Duplicates and out-of-order messages are dropped |
| **Overload has one outcome** | If the engine falls behind, new frames are refused at the first ring and counted. Nothing blocks and memory stays bounded |
| **A slow client hurts only itself** | Each client has its own bounded queue. When it is full, that client loses ticks and is told how many (`dropped`) ([hub.rs](crates/service/src/hub.rs)) |
| **Hot state** | The newest quote and trade per instrument are in memory behind a seqlock ([latest.rs](crates/service/src/latest.rs)). Redis gets only the newest value, so an outage creates no backlog. After a restart the state is loaded from Redis and marked `from_cache` |
| **Failures** | Feeds reconnect with backoff, also when a connection goes silent. Any panic ends the process so that Docker or ECS restarts it |

### Order books

Every Binance instrument also has a full order book ([book.cpp](crates/engine/cpp/book.cpp),
[books.rs](crates/service/src/books.rs)). gRPC clients get the 20 best levels per side (`SubscribeBook`).

- **Correct or absent.** Binance numbers its changes. The service opens the stream, loads a snapshot of 5,000 levels per
  side and applies the changes that follow it. If a number is missing, or the best bid is not below the best ask, the book is
  withdrawn at once (`synced: false`) and loaded again.
- **Off the hot path.** Book messages are larger and rarer than quotes, so they have their own connections and tasks, and the
  quotes never wait for them.
- **Always the newest.** Each message is the complete top of the book, not a difference. A slow client skips versions.
- **Fast enough.** Each side is a sorted array with the best price last, because nearly all changes happen there. A change
  takes about 7 µs, including the parsing.
- **Checked** against a reference model with random changes, and against a separate implementation on live data: 1,159 versions
  of three books, all 20 levels identical.

**Why two languages?** The C++ engine does the part where memory layout and instruction count matter. Rust does
the concurrent networking, where its compiler rules out data races. They meet in a small C interface
([engine.h](crates/engine/cpp/engine.h)).

## Measured latency

Docker Desktop on a 32-thread Windows PC, simulated feeds, one client subscribed to everything. From the
server's socket read to the decoded message in the client, in microseconds:

| Wait strategy | Load | p50 | p99 | p99.9 |
|---|---|---|---|---|
| `backoff`, 50 µs sleep | 4,000 ticks/s | 146 | 278 | 472 |
| `backoff`, 10 µs sleep (default) | 4,000 ticks/s | 98 | 213 | 418 |
| `spin` | 4,000 ticks/s | 64 | 178 | 290 |
| `spin` | 200,000 ticks/s, none dropped | 71 | 193 | 440 |

- Inside the service (socket to fan-out) the median with `spin` is about **1 µs**. The rest is gRPC, the kernel's
  network stack and waking up the client.
- **On AWS** (one shared ARM CPU, real feeds, socket to fan-out): median 20 µs and p99 about 70 µs, with an average CPU use of
  19%. Before the shorter sleep it was 63 and 146 µs, at 8%. Now and then p99 jumps for a minute or two, as on any shared server.
- Parsing takes about 170 ns for a Binance trade and 240 ns for a Coinbase ticker.
- `backoff` sleeps when idle, at two points; that is most of its latency. `spin` never sleeps and uses two whole
  cores.
- **How long to sleep** (`IDLE_SLEEP_US`), measured with one CPU and 700 ticks/s, like on AWS. Below 10 µs there is
  little left to gain:

  | Sleep | p50, socket to fan-out | p99 | CPU |
  |---|---|---|---|
  | 50 µs | 61 | 148 | 22% |
  | 25 µs | 37 | 95 | |
  | 10 µs | 22 | 69 | 45% |
  | 5 µs | 18 | 63 | 53% |
- Single runs of 12 seconds on a desktop computer: read them as orders of magnitude, not guarantees.

**Metrics.** `md_stage_latency_seconds` has the stages `queue` (waiting for the engine), `normalize` (C++),
`dispatch` (second ring and fan-out) and `total`. `md_delivery_latency_seconds` ends at the gRPC stream.
`md_exchange_latency_seconds` starts at the exchange's own timestamp, so it includes the difference between the
two clocks. The dashboards are generated by [make-dashboard.py](deploy/grafana/make-dashboard.py).

## AWS

[infra/](infra/lib/market-data-stack.ts) is a CDK app with three Fargate services: `market-data`, `redis` and
`monitoring` (Prometheus and Grafana). Two things are public, both read-only: the [website](web/index.html) on
CloudFront (stack output `SiteUrl`) and the Grafana dashboards through API Gateway (`PublicUrl`). Everything else is
private: you connect through an SSM tunnel.

The website gets its data from `/api/live` and `/api/history` ([site.rs](crates/service/src/site.rs)): a sample taken
once per second, off the hot path. CloudFront caches it and reaches the private service through a small Lambda
([website.ts](infra/lib/website.ts)), so there is no load balancer to pay for.

```powershell
cd web; npm ci; npm run build                              # the website is deployed from web/dist
cd ../infra; npm ci
$env:AWS_PROFILE = "<profile>"
npx cdk deploy MarketData                                  # the first deploy also starts the services
cd ..
./deploy/fleet.ps1 tunnel prometheus -AwsProfile <profile> # then open http://localhost:9091
./deploy/fleet.ps1 down -AwsProfile <profile>              # stop paying; "up" starts it again
```

- **Cost:** roughly USD 0.09 per hour (about 2 per day) while running. Always run `down` afterwards.
- **Public dashboards:** no admin account or login, an allowlist of requests, and at most 50 requests per second for
  all visitors together. Visitors can run their own read-only queries. Access logs (with IP addresses) are kept for a
  week. To make it private again, remove the "Public dashboards" section of the stack.
- **Recording:** while the service is off, the website shows [recording.json](web/public/recording.json). To renew it:
  `curl -s $SITE/api/live` and `/api/history`, saved together as `{"live": ..., "history": ...}`.
- **Building:** images are built for Graviton (ARM), which is slow to emulate on an Intel or AMD computer. Add
  `-c arch=amd64` to build and run on x86 instead.
- **Tunnel:** needs the
  [Session Manager plugin](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html).
- **Latency on AWS:** the region matters more than anything in this repository, because the distance to the
  exchange is counted in milliseconds. For the lowest latency, use a region near the exchange and EC2 with
  dedicated cores, `WAIT_STRATEGY=spin` and `ENGINE_CPU`. Fargate was chosen for simplicity and cost.

## Tests

```bash
bash crates/engine/cpp/run-tests.sh          # C++ with address, undefined-behaviour and thread sanitizers
cargo test --workspace                       # needs protoc and a C++20 compiler
REDIS_TEST_URL=redis://localhost:6379 cargo test --workspace -- --include-ignored
```

The end-to-end tests run the whole service against the simulator, which speaks the real wire formats of both
exchanges.

**Pipeline** ([ci.yml](.github/workflows/ci.yml)), on every push and pull request:

1. C++ tests with sanitizers, Rust lint and tests (with a real Redis), and the AWS template with its security
   checks (cdk-nag).
2. The whole stack is built and started on x86 and on ARM, then tested from the outside
   ([smoke-test.sh](deploy/smoke-test.sh)).
3. On `main` only, the tested image is published as `ghcr.io/tonceanraul/market-data-service`, tagged `latest`
   and with the commit.

4. On `main` only, the `MarketData` stack is deployed to AWS. GitHub gets temporary credentials through OpenID
   Connect, so no AWS keys are stored. A deployment never starts services that `fleet.ps1 down` stopped.

To set up the deployment in a new AWS account, once: `npx cdk bootstrap`, then `npx cdk deploy MarketDataCi`. In
GitHub, create the environment `production` (only `main` may use it) with the secret `AWS_DEPLOY_ROLE_ARN` (an output
of `MarketDataCi`) and the variable `AWS_REGION`.

## Known limits

- Order books for Binance only: the changes in Coinbase's free feed are not numbered, so a lost one could not be noticed.
- Binance sends book changes every 100 ms. The quotes have no such delay.
- gRPC has no TLS or login: it relies on the private network. Add both before exposing it.
- One server is one point of failure. A second one can run next to it (both write the same Redis keys), but
  clients must choose between them.
- Prometheus and Redis have no persistent storage on AWS: history is lost when their task restarts.
