use anyhow::{bail, Result};
use engine::Exchange;

use crate::proto;

pub fn exchange_name(e: Exchange) -> &'static str {
    match e {
        Exchange::Binance => "binance",
        Exchange::Coinbase => "coinbase",
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instrument {
    pub exchange: Exchange,
    /// BASE-QUOTE, the same on every exchange.
    pub symbol: String,
    /// What the exchange calls it: BTCUSDT on Binance, BTC-USD on Coinbase.
    pub native: String,
}

impl Instrument {
    /// "BTC" for BTC-USDT.
    pub fn coin(&self) -> &str {
        self.symbol.split('-').next().unwrap_or(&self.symbol)
    }
}

/// All instruments, fixed at startup. An instrument's id is its index here.
#[derive(Debug, Default)]
pub struct Instruments(Vec<Instrument>);

impl Instruments {
    pub fn new(binance: &[String], coinbase: &[String]) -> Result<Self> {
        let mut all: Vec<Instrument> = Vec::new();
        let named = binance
            .iter()
            .map(|s| (Exchange::Binance, s))
            .chain(coinbase.iter().map(|s| (Exchange::Coinbase, s)));
        for (exchange, raw) in named {
            let symbol = raw.trim().to_ascii_uppercase();
            if symbol.is_empty() {
                continue; // an empty environment variable parses as one empty symbol
            }
            let valid = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric());
            if !symbol
                .split_once('-')
                .is_some_and(|(base, quote)| valid(base) && valid(quote))
            {
                bail!("symbol '{raw}' must look like BTC-USD");
            }
            if all.iter().any(|i| i.exchange == exchange && i.symbol == symbol) {
                bail!(
                    "symbol '{symbol}' is listed twice for {}",
                    exchange_name(exchange)
                );
            }
            let native = match exchange {
                Exchange::Binance => symbol.replace('-', ""),
                Exchange::Coinbase => symbol.clone(),
            };
            all.push(Instrument {
                exchange,
                symbol,
                native,
            });
        }
        if all.is_empty() {
            bail!("no symbols configured");
        }
        Ok(Self(all))
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn get(&self, id: u32) -> &Instrument {
        &self.0[id as usize]
    }
    pub fn iter(&self) -> impl Iterator<Item = (u32, &Instrument)> {
        self.0.iter().enumerate().map(|(i, ins)| (i as u32, ins))
    }
    /// (native symbol, id) of every instrument on this exchange.
    pub fn on(&self, exchange: Exchange) -> Vec<(&str, u32)> {
        self.iter()
            .filter(|(_, i)| i.exchange == exchange)
            .map(|(id, i)| (i.native.as_str(), id))
            .collect()
    }

    /// Ids matching a gRPC filter. An unknown symbol is an error, not an empty (silent) stream.
    pub fn select(&self, filter: Option<&proto::Filter>) -> Result<Vec<u32>, String> {
        let default = proto::Filter::default();
        let f = filter.unwrap_or(&default);
        for s in &f.symbols {
            if !self.0.iter().any(|i| i.symbol.eq_ignore_ascii_case(s)) {
                return Err(format!("unknown symbol '{s}'; see ListInstruments"));
            }
        }
        let ids: Vec<u32> = self
            .iter()
            .filter(|(_, i)| f.exchanges.is_empty() || f.exchanges.contains(&(i.exchange as i32)))
            .filter(|(_, i)| {
                f.symbols.is_empty() || f.symbols.iter().any(|s| i.symbol.eq_ignore_ascii_case(s))
            })
            .map(|(id, _)| id)
            .collect();
        if ids.is_empty() {
            return Err("the filter matches no instrument; see ListInstruments".into());
        }
        Ok(ids)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(s: &[&str]) -> Vec<String> {
        s.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn normalizes_and_selects() {
        let all = Instruments::new(&list(&["btc-usdt", "ETH-USDT"]), &list(&["BTC-USD"])).unwrap();
        assert_eq!(all.on(Exchange::Binance), [("BTCUSDT", 0), ("ETHUSDT", 1)]);
        assert_eq!(all.on(Exchange::Coinbase), [("BTC-USD", 2)]);
        assert_eq!(all.select(None).unwrap(), [0, 1, 2]);
        let filter = |exchanges: &[i32], symbols: &[&str]| proto::Filter {
            exchanges: exchanges.to_vec(),
            symbols: list(symbols),
        };
        assert_eq!(all.select(Some(&filter(&[2], &[]))).unwrap(), [2]);
        assert_eq!(all.select(Some(&filter(&[], &["eth-usdt"]))).unwrap(), [1]);
        assert!(all.select(Some(&filter(&[], &["DOGE-USD"]))).is_err());
        assert!(all.select(Some(&filter(&[2], &["ETH-USDT"]))).is_err());
    }

    #[test]
    fn rejects_bad_symbols() {
        assert!(Instruments::new(&list(&["BTCUSDT"]), &[]).is_err());
        assert!(Instruments::new(&list(&["BTC-USDT", "btc-usdt"]), &[]).is_err());
        assert!(Instruments::new(&list(&[""]), &[]).is_err());
        assert_eq!(
            Instruments::new(&list(&[""]), &list(&["BTC-USD"])).unwrap().len(),
            1
        );
    }
}
