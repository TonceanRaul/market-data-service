// What the service sends (crates/service/src/site.rs), and how the page gets it.

export interface Quote { bid: number; bid_qty: number; ask: number; ask_qty: number; age_ms: number }
export interface Trade { price: number; qty: number; side: 'buy' | 'sell' | null; age_ms: number }
export interface Instrument {
  exchange: string; symbol: string; coin: string;
  quote: Quote | null; trade: Trade | null;
  bought: number; sold: number; trades: number;
}
export interface Prices { t: number[]; mid: (number | null)[][] }
export interface Feed {
  exchange: string; connected: boolean; ticks_per_s: number; network_p50_ms: number | null;
  ticks: number; missed_trades: number; parse_errors: number; dropped_frames: number;
}
export interface Live {
  now_ms: number; uptime_s: number; window_s: number;
  instruments: Instrument[]; recent: Prices;
  latency: { stages: { stage: string; p50_us: number | null; p99_us: number | null }[]; bounds_us: number[]; counts: number[] };
  feeds: Feed[]; redis_up: boolean; books?: Book[];
}
/** The best levels as [price, quantity], best first. */
export interface Book {
  exchange: string; symbol: string; coin: string; synced: boolean;
  bids: [number, number][]; asks: [number, number][];
  age_ms: number; updates: number; gaps: number;
}
export type Mode = 'connecting' | 'live' | 'recorded' | 'offline';
/** One point per second: the time, then a mid price per instrument. */
export type Point = { t: number; mid: (number | null)[] };

const HISTORY_S = 900;

async function get<T>(url: string): Promise<T> {
  const r = await fetch(url, { signal: AbortSignal.timeout(5000) });
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  return (await r.json()) as T;
}

/** Polls the service. While it is switched off, shows a recording of it (and keeps trying). */
export class Source {
  mode: Mode = 'connecting';
  live: Live | null = null;
  points: Point[] = [];
  private failures = 0;

  constructor(private readonly changed: () => void) {
    void this.poll();
    document.addEventListener('visibilitychange', () => {
      if (!document.hidden) void this.poll();
    });
  }

  private timer = 0;
  private busy = false;

  private async poll(): Promise<void> {
    clearTimeout(this.timer);
    if (this.busy || document.hidden) return; // a hidden tab stops asking
    this.busy = true;
    try {
      const live = await get<Live>('/api/live');
      const last = this.points.at(-1)?.t ?? 0;
      const gap = (live.recent.t[0] ?? 0) > last;
      if (this.mode !== 'live' || gap) {
        this.points = [];
        this.merge(await get<Prices>('/api/history'));
      }
      this.merge(live.recent);
      this.live = live;
      this.mode = 'live';
      this.failures = 0;
    } catch {
      this.failures += 1;
      if (this.failures >= 2 && this.mode !== 'recorded') await this.loadRecording();
    }
    this.busy = false;
    this.changed();
    this.timer = window.setTimeout(() => void this.poll(), this.failures > 2 ? 10_000 : 1000);
  }

  private async loadRecording(): Promise<void> {
    try {
      const r = await get<{ live: Live; history: Prices }>('/recording.json');
      this.points = [];
      this.merge(r.history);
      this.live = r.live;
      this.mode = 'recorded';
    } catch {
      this.mode = 'offline';
    }
  }

  private merge(p: Prices): void {
    const byTime = new Map(this.points.map((x) => [x.t, x]));
    p.t.forEach((t, i) => byTime.set(t, { t, mid: p.mid.map((m) => m[i] ?? null) }));
    const all = [...byTime.values()].sort((a, b) => a.t - b.t);
    const newest = all.at(-1)?.t ?? 0;
    this.points = all.filter((x) => x.t > newest - HISTORY_S);
  }
}
