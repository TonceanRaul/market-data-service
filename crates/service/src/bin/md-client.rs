//! Example client: print ticks, print the latest state, or measure end-to-end latency.

use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use hdrhistogram::Histogram;
use market_data::feeds::wall_ns;
use market_data::proto::{
    market_data_client::MarketDataClient, tick::Body, BookLevel, Exchange, Filter, GetSnapshotRequest,
    ListInstrumentsRequest, OrderBook, Side, SubscribeBookRequest, SubscribeRequest, Tick,
};
use market_data::redis_state::format_fixed;

#[derive(Parser)]
struct Args {
    #[arg(
        long,
        env = "MD_ADDR",
        default_value = "http://127.0.0.1:50051",
        global = true
    )]
    addr: String,
    /// Only these symbols (BTC-USDT,ETH-USD). Default: all.
    #[arg(long, value_delimiter = ',', global = true)]
    symbols: Vec<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print live ticks until Ctrl-C.
    Watch,
    /// Print the latest quote and trade of each instrument.
    Snapshot,
    /// Print the order book each time it changes (only Binance symbols have one).
    Book {
        /// Levels per side, up to 20.
        #[arg(long, default_value_t = 10)]
        depth: u32,
        /// Stop when each book has been shown once.
        #[arg(long)]
        once: bool,
    },
    /// Measure latency from the server's socket to this client. Both must run on the same machine,
    /// because it compares their clocks.
    Bench {
        #[arg(long, default_value_t = 10)]
        seconds: u64,
    },
}

fn show(t: &Tick) {
    let exchange = Exchange::try_from(t.exchange).map_or("?", |e| match e {
        Exchange::Binance => "binance",
        Exchange::Coinbase => "coinbase",
        Exchange::Unspecified => "?",
    });
    let body = match &t.body {
        Some(Body::Quote(q)) => format!(
            "quote  bid {} x {}   ask {} x {}",
            format_fixed(q.bid_price_e8),
            format_fixed(q.bid_quantity_e8),
            format_fixed(q.ask_price_e8),
            format_fixed(q.ask_quantity_e8)
        ),
        Some(Body::Trade(d)) => {
            let side = if d.aggressor() == Side::Buy { "buy" } else { "sell" };
            format!(
                "trade  {side} {} @ {}",
                format_fixed(d.quantity_e8),
                format_fixed(d.price_e8)
            )
        }
        None => String::new(),
    };
    let missed = if t.missed_before > 0 {
        format!("  [{} missed]", t.missed_before)
    } else {
        String::new()
    };
    let cached = if t.from_cache { "  [cached]" } else { "" };
    println!("{exchange:<9}{:<10}{body}{missed}{cached}", t.symbol);
}

fn show_book(b: &OrderBook) {
    let state = if b.synced { "" } else { "  [not in sync]" };
    println!("{:<10} update {}{state}", b.symbol, b.update_id);
    let cell = |l: Option<&BookLevel>| {
        l.map_or_else(Default::default, |l| {
            (format_fixed(l.price_e8), format_fixed(l.quantity_e8))
        })
    };
    for i in 0..b.bids.len().max(b.asks.len()) {
        let ((bid, bid_qty), (ask, ask_qty)) = (cell(b.bids.get(i)), cell(b.asks.get(i)));
        println!("{bid_qty:>16} {bid:>14} | {ask:<14} {ask_qty}");
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let endpoint = tonic::transport::Endpoint::new(args.addr)?.tcp_nodelay(true);
    let mut client = MarketDataClient::new(endpoint.connect().await?);
    let symbols: Vec<String> = args.symbols.iter().map(|s| s.to_ascii_uppercase()).collect();
    let filter = Some(Filter {
        symbols: symbols.clone(),
        exchanges: vec![],
    });

    if let Command::Snapshot = args.command {
        let reply = client
            .get_snapshot(GetSnapshotRequest { filter })
            .await?
            .into_inner();
        reply.ticks.iter().for_each(show);
        return Ok(());
    }
    if let Command::Book { depth, once } = args.command {
        let request = SubscribeBookRequest { filter, depth };
        let mut stream = client.subscribe_book(request).await?.into_inner();
        let mut seen = std::collections::HashSet::new();
        let books = client
            .list_instruments(ListInstrumentsRequest {})
            .await?
            .into_inner();
        let wanted = books.instruments.iter().filter(|i| {
            i.exchange() == Exchange::Binance && (symbols.is_empty() || symbols.contains(&i.symbol))
        });
        let wanted = wanted.count();
        while let Some(book) = stream.message().await? {
            if once && (!book.synced || !seen.insert(book.symbol.clone())) {
                continue;
            }
            show_book(&book);
            if once && seen.len() == wanted {
                break;
            }
        }
        return Ok(());
    }
    let snapshot_first = matches!(args.command, Command::Watch);
    let mut stream = client
        .subscribe(SubscribeRequest {
            filter,
            kinds: vec![],
            snapshot_first,
        })
        .await?
        .into_inner();
    let Command::Bench { seconds } = args.command else {
        while let Some(batch) = stream.message().await? {
            batch.ticks.iter().for_each(show);
            if batch.dropped > 0 {
                println!("-- this client is too slow: {} ticks lost --", batch.dropped);
            }
        }
        return Ok(());
    };

    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let (mut batches, mut dropped) = (0u64, 0u64);
    // Skip the first second: connection setup is not what we measure.
    let start = Instant::now() + Duration::from_secs(1);
    let end = start + Duration::from_secs(seconds);
    while Instant::now() < end {
        let Ok(next) = tokio::time::timeout_at(end.into(), stream.message()).await else {
            break;
        };
        let Some(batch) = next? else { break };
        if Instant::now() < start {
            continue;
        }
        let now = wall_ns();
        batches += 1;
        dropped += batch.dropped;
        for t in &batch.ticks {
            hist.saturating_record((now - t.receive_time_ns).max(1) as u64);
        }
    }
    let us = |q: f64| hist.value_at_quantile(q) as f64 / 1000.0;
    println!(
        "ticks     {} ({:.0}/s, {batches} messages, {dropped} dropped)",
        hist.len(),
        hist.len() as f64 / seconds as f64
    );
    println!("latency   server socket -> this client, microseconds");
    println!(
        "  p50 {:.1}   p90 {:.1}   p99 {:.1}   p99.9 {:.1}   max {:.1}",
        us(0.5),
        us(0.9),
        us(0.99),
        us(0.999),
        us(1.0)
    );
    Ok(())
}
