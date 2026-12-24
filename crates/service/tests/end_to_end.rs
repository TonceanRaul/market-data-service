//! The whole service against the simulated exchanges, over real sockets.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use clap::Parser;
use market_data::proto::{
    market_data_client::MarketDataClient, tick::Body, Exchange, Filter, GetSnapshotRequest,
    ListInstrumentsRequest, SubscribeRequest, Tick, TickKind,
};
use market_data::{app::App, config::Config, sim};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

async fn start_sim(addr: &str, gap_pct: f64) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind(addr).await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let task = tokio::spawn(async move {
        sim::serve(listener, sim::SimConfig { rate: 2000, gap_pct })
            .await
            .unwrap();
    });
    (addr, task)
}

fn config(sim: &str) -> Config {
    let url = format!("ws://{sim}");
    Config::parse_from([
        "test",
        "--grpc-addr=127.0.0.1:0",
        "--http-addr=127.0.0.1:0",
        &format!("--binance-url={url}"),
        &format!("--coinbase-url={url}"),
    ])
}

async fn collect(app: &App, req: SubscribeRequest, n: usize) -> Vec<Tick> {
    let mut client = MarketDataClient::connect(format!("http://{}", app.grpc_addr))
        .await
        .unwrap();
    let mut stream = client.subscribe(req).await.unwrap().into_inner();
    let mut ticks = Vec::new();
    let work = async {
        while ticks.len() < n {
            let batch = stream.message().await.unwrap().expect("stream ended");
            assert_eq!(batch.dropped, 0);
            ticks.extend(batch.ticks);
        }
    };
    tokio::time::timeout(Duration::from_secs(20), work)
        .await
        .expect("too few ticks");
    ticks
}

async fn http_get(app: &App, path: &str) -> String {
    let mut s = TcpStream::connect(app.http_addr).await.unwrap();
    s.write_all(format!("GET {path} HTTP/1.0\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

fn metric(text: &str, name: &str) -> f64 {
    let line = text
        .lines()
        .find(|l| l.starts_with(name))
        .unwrap_or_else(|| panic!("no metric {name}"));
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn ticks_flow_from_both_exchanges_to_grpc() {
    let (sim, _sim) = start_sim("127.0.0.1:0", 0.0).await;
    let app = App::start(config(&sim)).await.unwrap();

    let ticks = collect(
        &app,
        SubscribeRequest {
            snapshot_first: true,
            ..Default::default()
        },
        4000,
    )
    .await;
    let seen: HashSet<(i32, &str)> = ticks.iter().map(|t| (t.exchange, t.symbol.as_str())).collect();
    assert_eq!(seen.len(), 6, "{seen:?}");
    let mut last: HashMap<(i32, String, bool), u64> = HashMap::new();
    for t in &ticks {
        let is_trade = match t.body.as_ref().unwrap() {
            Body::Quote(q) => {
                assert!(0 < q.bid_price_e8 && q.bid_price_e8 <= q.ask_price_e8);
                false
            }
            Body::Trade(d) => {
                assert!(d.price_e8 > 0 && d.quantity_e8 > 0 && d.aggressor != 0);
                true
            }
        };
        // Strictly increasing: nothing repeated, not even between the snapshot and the live ticks.
        let prev = last.insert((t.exchange, t.symbol.clone(), is_trade), t.sequence);
        assert!(prev.is_none_or(|p| p < t.sequence), "{prev:?} then {t:?}");
        assert_eq!(t.missed_before, 0);
    }

    let only = SubscribeRequest {
        filter: Some(Filter {
            exchanges: vec![Exchange::Coinbase as i32],
            symbols: vec!["ETH-USD".into()],
        }),
        kinds: vec![TickKind::Trade as i32],
        snapshot_first: false,
    };
    for t in collect(&app, only, 20).await {
        assert_eq!((t.exchange(), t.symbol.as_str()), (Exchange::Coinbase, "ETH-USD"));
        assert!(matches!(t.body, Some(Body::Trade(_))));
    }

    let mut client = MarketDataClient::connect(format!("http://{}", app.grpc_addr))
        .await
        .unwrap();
    let list = client
        .list_instruments(ListInstrumentsRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(list.instruments.len(), 6);
    let snap = client
        .get_snapshot(GetSnapshotRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(snap.ticks.len(), 12); // a quote and a trade each
    let bad = SubscribeRequest {
        filter: Some(Filter {
            symbols: vec!["NOPE-USD".into()],
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        client.subscribe(bad).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    assert!(http_get(&app, "/readyz").await.contains("200 OK"));
    tokio::time::sleep(Duration::from_millis(400)).await; // histograms are merged every 250 ms
    let m = http_get(&app, "/metrics").await;
    assert!(metric(&m, "md_stage_latency_seconds_count{stage=\"total\"}") >= 4000.0);
    assert_eq!(
        metric(
            &m,
            "md_feed_messages_total{exchange=\"coinbase\",result=\"parse_error\"}"
        ),
        0.0
    );
    assert_eq!(
        metric(
            &m,
            "md_feed_messages_total{exchange=\"binance\",result=\"parse_error\"}"
        ),
        0.0
    );

    for (exchange, symbol) in [("binance", "BTC-USDT"), ("coinbase", "BTC-USD")] {
        let labels = |last: &str| format!("coin=\"BTC\",exchange=\"{exchange}\",symbol=\"{symbol}\"{last}}}");
        let price = |kind| metric(&m, &format!("md_price{{{}", labels(&format!(",type=\"{kind}\""))));
        assert!(50_000.0 < price("bid") && price("bid") < price("ask") && price("ask") < 200_000.0);
        assert!(price("last") > 50_000.0);
        let value = |side| {
            metric(
                &m,
                &format!("md_traded_value_total{{aggressor=\"{side}\",{}", labels("")),
            )
        };
        assert!(value("buy") > 0.0 && value("sell") > 0.0);
    }

    // The website's data: every instrument has prices, and the latencies are filled in.
    let json = |response: String| -> serde_json::Value {
        let (head, body) = response.split_once("\r\n\r\n").unwrap();
        assert!(
            head.contains("200 OK") && head.contains("cache-control: public"),
            "{head}"
        );
        serde_json::from_str(body).unwrap()
    };
    tokio::time::sleep(Duration::from_millis(1100)).await; // recorded once per second
    let live = json(http_get(&app, "/api/live").await);
    let list = live["instruments"].as_array().unwrap();
    assert_eq!(list.len(), 6);
    for i in list {
        let (bid, ask) = (&i["quote"]["bid"], &i["quote"]["ask"]);
        assert!(0.0 < bid.as_f64().unwrap() && bid.as_f64() <= ask.as_f64(), "{i}");
        assert!(i["trades"].as_u64().unwrap() > 0 && i["bought"].as_f64().unwrap() > 0.0);
    }
    let stages = live["latency"]["stages"].as_array().unwrap();
    assert_eq!(stages.len(), 4);
    assert!(stages
        .iter()
        .all(|s| s["p50_us"].as_f64() <= s["p99_us"].as_f64()));
    assert!(stages[3]["p50_us"].as_f64().unwrap() > 0.0);
    assert!(live["feeds"]
        .as_array()
        .unwrap()
        .iter()
        .all(|f| f["connected"] == true));
    let history = json(http_get(&app, "/api/history").await);
    let points = history["t"].as_array().unwrap().len();
    assert!(points >= 2);
    let mids = history["mid"].as_array().unwrap();
    assert!(mids.len() == 6 && mids.iter().all(|m| m.as_array().unwrap().len() == points));

    // Shutdown ends open streams instead of hanging on them.
    let mut open = client
        .subscribe(SubscribeRequest::default())
        .await
        .unwrap()
        .into_inner();
    tokio::spawn(async move { while let Ok(Some(_)) = open.message().await {} });
    drop(client);
    tokio::time::timeout(Duration::from_secs(4), app.shutdown())
        .await
        .expect("shutdown hangs");
}

#[tokio::test(flavor = "multi_thread")]
async fn lost_trades_are_reported() {
    let (sim, _sim) = start_sim("127.0.0.1:0", 20.0).await;
    let app = App::start(config(&sim)).await.unwrap();
    let ticks = collect(&app, SubscribeRequest::default(), 4000).await;
    assert!(ticks.iter().map(|t| u64::from(t.missed_before)).sum::<u64>() > 0);
    app.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reconnects_after_the_exchange_goes_away() {
    let (addr, sim) = start_sim("127.0.0.1:0", 0.0).await;
    let app = App::start(config(&addr)).await.unwrap();
    collect(&app, SubscribeRequest::default(), 100).await;
    sim.abort();
    let _ = sim.await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(http_get(&app, "/readyz").await.contains("503"));
    let _sim = start_sim(&addr, 0.0).await;
    collect(&app, SubscribeRequest::default(), 100).await;
    // Each feed has its own retry delay, so the second one may need a little longer.
    let both_back = async {
        while !http_get(&app, "/readyz").await.contains("200 OK") {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), both_back)
        .await
        .expect("a feed did not reconnect");
    app.shutdown().await;
}

/// Needs a Redis: `REDIS_TEST_URL=redis://localhost:6379 cargo test -- --ignored`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs Redis"]
async fn state_survives_a_restart_through_redis() {
    let url = std::env::var("REDIS_TEST_URL").expect("REDIS_TEST_URL");
    let (addr, sim) = start_sim("127.0.0.1:0", 0.0).await;
    let mut cfg = config(&addr);
    cfg.redis_url = Some(url);
    let app = App::start(cfg.clone()).await.unwrap();
    collect(&app, SubscribeRequest::default(), 2000).await;
    app.shutdown().await;
    sim.abort();
    let _ = sim.await;

    // No exchange this time: everything must come from Redis, and say so.
    let app = App::start(cfg).await.unwrap();
    let mut client = MarketDataClient::connect(format!("http://{}", app.grpc_addr))
        .await
        .unwrap();
    let snap = client
        .get_snapshot(GetSnapshotRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(snap.ticks.len(), 12);
    assert!(snap.ticks.iter().all(|t| t.from_cache && t.sequence > 0));
    app.shutdown().await;
}
