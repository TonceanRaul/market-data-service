import './style.css';
import { drawHistogram, LineChart, type Series } from './charts';
import { type Live, Source } from './data';
import { $, clock, duration, el, exchangeName, micros, num } from './dom';

const RANGES = [[60, '1 min'], [300, '5 min'], [900, '15 min']] as const;
const STAGES: Record<string, [string, string]> = {
  queue: ['Wait for the engine', 'Rust hands the raw message to the C++ thread through a ring'],
  normalize: ['Parse and normalize', 'C++ reads the JSON, checks the sequence and writes one fixed format'],
  dispatch: ['Fan out', 'A second ring, then a queue for each subscriber'],
};

let coin = 'BTC';
let range = 900;
const chart = new LineChart($('price-chart'), 'Mid price per exchange');
const source = new Source(render);

function segmented<T>(host: Element, options: readonly (readonly [T, string])[], selected: () => T, pick: (v: T) => void): () => void {
  const buttons = options.map(([value, label]) => {
    const b = el('button', { type: 'button' }, label);
    b.addEventListener('click', () => { pick(value); render(); });
    return [value, b] as const;
  });
  host.replaceChildren(...buttons.map(([, b]) => b));
  return () => buttons.forEach(([value, b]) => b.setAttribute('aria-pressed', String(value === selected())));
}
const markRange = segmented($('ranges'), RANGES, () => range, (v) => { range = v; });
let markCoin: (() => void) | null = null;

function row(tag: 'td' | 'th', cells: (string | Node)[]): HTMLElement {
  return el('tr', {}, ...cells.map((c, i) => (i === 0 && tag === 'td' ? el('th', { scope: 'row' }, c) : el(tag, tag === 'th' ? { scope: 'col' } : {}, c))));
}

function renderStatus(live: Live | null): void {
  const status = $('status');
  status.dataset.mode = source.mode;
  const down = live?.feeds.filter((f) => !f.connected).map((f) => exchangeName(f.exchange)) ?? [];
  let text = 'Connecting to the service…';
  if (source.mode === 'offline') text = 'The service is switched off right now.';
  if (source.mode === 'live') {
    text = down.length ? `Live, but reconnecting to ${down.join(' and ')}` : `Live, running for ${duration(live?.uptime_s ?? 0)}`;
  }
  if (source.mode === 'recorded' && live) {
    const when = new Date(live.now_ms).toLocaleString([], { dateStyle: 'medium', timeStyle: 'short' });
    text = `Recording from ${when}. The live service is switched off right now to save costs.`;
  }
  if (status.textContent !== text) status.textContent = text;
}

function renderFacts(live: Live): void {
  const sum = (f: (x: Live['feeds'][number]) => number) => live.feeds.reduce((a, x) => a + f(x), 0);
  const facts: [string, string][] = [
    ['Ticks per second', num(sum((f) => f.ticks_per_s))],
    ['Ticks since start', num(sum((f) => f.ticks))],
    ['Trades missed', num(sum((f) => f.missed_trades))],
    ['Messages dropped or unreadable', num(sum((f) => f.dropped_frames + f.parse_errors))],
    ...live.feeds.map((f): [string, string] => [
      `From ${exchangeName(f.exchange)} to here`,
      f.network_p50_ms === null ? '–' : `${num(f.network_p50_ms, f.network_p50_ms < 10 ? 1 : 0)} ms`,
    ]),
  ];
  $('facts').replaceChildren(...facts.map(([k, v]) => el('div', {}, el('dt', {}, k), el('dd', {}, v))));
}

function renderPrices(live: Live): void {
  if (!markCoin) {
    const coins = [...new Set(live.instruments.map((i) => i.coin))];
    markCoin = segmented($('coins'), coins.map((c) => [c, c] as const), () => coin, (v) => { coin = v; });
  }
  markCoin();
  markRange();

  const shown = live.instruments.map((ins, id) => ({ ins, id })).filter(({ ins }) => ins.coin === coin);
  const digits = 2;
  $('quotes').replaceChildren(
    el('thead', {}, row('th', ['Exchange', 'Bid', 'Ask', 'Spread', 'Last trade', `Bought, last ${live.window_s} s`, 'Sold'])),
    el('tbody', {}, ...shown.map(({ ins }) => {
      const [q, t] = [ins.quote, ins.trade];
      const unit = ins.symbol.split('-')[1] ?? '';
      const name = el('span', {}, el('i', { class: `key ${ins.exchange}` }), `${exchangeName(ins.exchange)} `, el('small', {}, ins.symbol));
      return row('td', [
        name,
        q ? num(q.bid, digits) : '–',
        q ? num(q.ask, digits) : '–',
        q ? num(q.ask - q.bid, digits) : '–',
        t ? `${num(t.price, digits)}${t.side ? ` ${t.side}` : ''}` : '–',
        `${num(ins.bought)} ${unit}`,
        `${num(ins.sold)} ${unit}`,
      ]);
    })),
  );

  const newest = source.points.at(-1)?.t ?? 0;
  const points = source.points.filter((p) => p.t > newest - range);
  const series: Series[] = shown.map(({ ins, id }) => ({
    name: `${exchangeName(ins.exchange)} ${ins.symbol}`, className: ins.exchange, values: points.map((p) => p.mid[id] ?? null),
  }));
  $('chart-title').textContent = `${coin}, midpoint of bid and ask`;
  $('legend').replaceChildren(...series.map((s) => el('span', {}, el('i', { class: `key ${s.className}` }), s.name)));
  chart.set(points.map((p) => p.t), series, digits);

  const mids = series.map((s) => s.values.at(-1) ?? null);
  const [a, b] = mids;
  $('gap').textContent = a != null && b != null && shown[0] && shown[1]
    ? `${exchangeName(shown[0].ins.exchange)} is ${num(Math.abs((a / b - 1) * 100), 3)}% ${a >= b ? 'above' : 'below'} ` +
      `${exchangeName(shown[1].ins.exchange)}. Much of that is the currency: Binance quotes in USDT, a token that follows the dollar, and Coinbase in dollars.`
    : '';

  const details = $('price-table').closest('details');
  if (details?.open) {
    const every = Math.max(1, Math.floor(points.length / 15));
    const rows = points.filter((_, i) => (points.length - 1 - i) % every === 0).reverse();
    $('price-table').replaceChildren(
      el('thead', {}, row('th', ['Time', ...series.map((s) => s.name)])),
      el('tbody', {}, ...rows.map((p) => row('td', [clock(p.t), ...shown.map(({ id }) => { const v = p.mid[id]; return v == null ? '–' : num(v, digits); })]))),
    );
  }
}

/** Significant digits instead of decimals: quantities range from 0.0001 BTC to 10,000 SOL. */
const amount = (v: number): string => v.toLocaleString('en-US', { maximumSignificantDigits: v >= 1000 ? 6 : 4 });

function renderBook(live: Live): void {
  const book = live.books?.find((b) => b.coin === coin);
  $('book').hidden = !book;
  if (!book) return;
  $('book-title').textContent = `Order book, ${book.symbol}`;
  const total = (side: [number, number][]) => side.reduce((sum, [, qty]) => sum + qty, 0);
  const most = Math.max(total(book.bids), total(book.asks));
  const side = (name: string, title: string, levels: [number, number][]) => {
    let sum = 0;
    const rows = levels.map(([price, qty]) => {
      sum += qty;
      const line = row('td', [num(price, 2), amount(qty), amount(sum)]);
      line.style.setProperty('--share', `${(sum / most) * 100}%`);
      return line;
    });
    return el('table', { class: name }, el('caption', {}, title),
      el('thead', {}, row('th', ['Price', `Quantity, ${book.coin}`, 'Total'])), el('tbody', {}, ...rows));
  };
  $('ladder').replaceChildren(...(book.synced
    ? [side('bids', 'Buyers', book.bids), side('asks', 'Sellers', book.asks)]
    : [el('p', { class: 'empty' }, 'Loading a new snapshot from Binance…')]));
  $('book-state').textContent =
    `${num(book.updates)} changes applied since the start, ${num(book.gaps)} ${book.gaps === 1 ? 'gap' : 'gaps'} found.`;
}

function renderLatency(live: Live): void {
  const stage = (name: string) => live.latency.stages.find((s) => s.stage === name);
  const total = stage('total');
  $('p50').textContent = total?.p50_us == null ? '–' : num(total.p50_us, total.p50_us < 10 ? 1 : 0);
  $('p99').textContent = micros(total?.p99_us ?? null);
  $('stages').replaceChildren(...Object.entries(STAGES).map(([name, [title, text]]) => {
    const s = stage(name);
    return el('li', {}, el('h3', {}, title), el('p', { class: 'stage-value' }, micros(s?.p50_us ?? null)),
      el('p', { class: 'stage-p99' }, `99%: ${micros(s?.p99_us ?? null)}`), el('p', {}, text));
  }));
  drawHistogram($('latency-chart'), live.latency.bounds_us, live.latency.counts);
}

function render(): void {
  const live = source.live;
  renderStatus(live);
  if (!live) return;
  renderFacts(live);
  renderPrices(live);
  renderBook(live);
  renderLatency(live);
}
$('price-table').closest('details')?.addEventListener('toggle', render);
