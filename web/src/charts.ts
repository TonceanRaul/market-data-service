import { clock, el, num, svg } from './dom';

export interface Series { name: string; className: string; values: (number | null)[] }

const HEIGHT = 280;
const PAD = { top: 12, right: 12, bottom: 26, left: 66 };

/** Round axis steps: 1, 2 or 5 times a power of ten. */
function ticks(min: number, max: number, count: number): number[] {
  const raw = (max - min) / count;
  const power = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 5, 10].map((m) => m * power).find((s) => s >= raw) ?? raw;
  const out: number[] = [];
  for (let i = Math.ceil(min / step); i * step <= max; i++) out.push(i * step);
  return out;
}

/** Lines over time, with a crosshair that reads out every series. Redrawn whole: a few hundred points. */
export class LineChart {
  private times: number[] = [];
  private series: Series[] = [];
  private digits = 2;
  private hover: number | null = null; // a time, so the crosshair stays on it while the chart moves
  private readonly plot = el('div', { class: 'plot', tabindex: '0', role: 'img' });
  private readonly tip = el('div', { class: 'tip', hidden: '' });

  constructor(host: Element, label: string) {
    this.plot.setAttribute('aria-label', `${label}. Left and right arrow keys read out values.`);
    host.append(this.plot, this.tip);
    new ResizeObserver(() => this.draw()).observe(host);
    this.plot.addEventListener('pointermove', (e) => {
      const box = this.plot.getBoundingClientRect();
      const share = (e.clientX - box.left - PAD.left) / (box.width - PAD.left - PAD.right);
      const [first, last] = [this.times[0], this.times.at(-1)];
      if (first === undefined || last === undefined) return;
      this.hover = first + Math.min(1, Math.max(0, share)) * (last - first);
      this.draw();
    });
    const leave = () => { this.hover = null; this.draw(); };
    this.plot.addEventListener('pointerleave', leave);
    this.plot.addEventListener('blur', leave);
    this.plot.addEventListener('keydown', (e) => {
      const step = e.key === 'ArrowLeft' ? -1 : e.key === 'ArrowRight' ? 1 : 0;
      if (!step || !this.times.length) return;
      e.preventDefault();
      const at = this.hover === null ? this.times.length - 1 : this.nearest(this.hover) + step;
      this.hover = this.times[Math.min(this.times.length - 1, Math.max(0, at))] ?? null;
      this.draw();
    });
  }

  set(times: number[], series: Series[], digits: number): void {
    [this.times, this.series, this.digits] = [times, series, digits];
    this.draw();
  }

  private nearest(t: number): number {
    let best = 0;
    this.times.forEach((x, i) => { if (Math.abs(x - t) < Math.abs((this.times[best] ?? 0) - t)) best = i; });
    return best;
  }

  private draw(): void {
    const width = this.plot.clientWidth;
    const all = this.series.flatMap((s) => s.values).filter((v): v is number => v !== null);
    const [t0, t1] = [this.times[0], this.times.at(-1)];
    if (width === 0 || t0 === undefined || t1 === undefined || t0 === t1 || !all.length) {
      this.plot.replaceChildren(el('p', { class: 'empty' }, 'Collecting prices…'));
      this.tip.hidden = true;
      return;
    }
    let [min, max] = [Math.min(...all), Math.max(...all)];
    const margin = Math.max((max - min) * 0.08, max * 0.00002);
    [min, max] = [min - margin, max + margin];
    const x = (t: number) => PAD.left + ((t - t0) / (t1 - t0)) * (width - PAD.left - PAD.right);
    const y = (v: number) => HEIGHT - PAD.bottom - ((v - min) / (max - min)) * (HEIGHT - PAD.top - PAD.bottom);
    const root = svg('svg', { width, height: HEIGHT, 'aria-hidden': 'true' });

    for (const v of ticks(min, max, 4)) {
      root.append(
        svg('line', { class: 'grid', x1: PAD.left, x2: width - PAD.right, y1: y(v), y2: y(v) }),
        svg('text', { class: 'axis', x: PAD.left - 8, y: y(v) + 4, 'text-anchor': 'end' }, num(v, this.digits)),
      );
    }
    const wanted = Math.max(2, Math.floor(width / 130));
    const step = [5, 10, 15, 30, 60, 120, 180, 300, 600].find((s) => (t1 - t0) / s <= wanted) ?? 900;
    for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) {
      if (x(t) < PAD.left + 20 || x(t) > width - 30) continue;
      root.append(svg('text', { class: 'axis', x: x(t), y: HEIGHT - 6, 'text-anchor': 'middle' }, clock(t, step < 60)));
    }

    for (const s of this.series) {
      let [d, pen] = ['', false];
      this.times.forEach((t, i) => {
        const v = s.values[i] ?? null;
        if (v !== null) d += `${pen ? 'L' : 'M'}${x(t).toFixed(1)} ${y(v).toFixed(1)}`;
        pen = v !== null; // a disconnected feed leaves a hole, not a straight line
      });
      root.append(svg('path', { class: `line ${s.className}`, d }));
      const last = s.values.at(-1) ?? null;
      if (last !== null) root.append(svg('circle', { class: `dot ${s.className}`, cx: x(t1), cy: y(last), r: 4 }));
    }

    this.tip.hidden = this.hover === null;
    if (this.hover !== null) {
      const i = this.nearest(this.hover);
      const t = this.times[i] ?? t0;
      root.append(svg('line', { class: 'cross', x1: x(t), x2: x(t), y1: PAD.top, y2: HEIGHT - PAD.bottom }));
      this.tip.replaceChildren(el('div', { class: 'tip-time' }, clock(t)));
      for (const s of this.series) {
        const v = s.values[i] ?? null;
        if (v !== null) root.append(svg('circle', { class: `dot ${s.className}`, cx: x(t), cy: y(v), r: 4 }));
        this.tip.append(
          el('div', {}, el('i', { class: `key ${s.className}` }), el('strong', {}, v === null ? 'no data' : num(v, this.digits)), ` ${s.name}`),
        );
      }
      const left = x(t) + 12 + this.tip.offsetWidth > width ? x(t) - this.tip.offsetWidth - 12 : x(t) + 12;
      this.tip.style.left = `${Math.max(0, left)}px`;
    }
    this.plot.replaceChildren(root);
  }
}

const bound = (us: number): string => (us >= 1e6 ? `${us / 1e6} s` : us >= 1000 ? `${us / 1000} ms` : `${us} µs`);

/** Number of ticks per latency bucket. Plain HTML, so it needs no measuring. */
export function drawHistogram(host: Element, bounds: number[], counts: number[]): void {
  const total = counts.reduce((a, b) => a + b, 0);
  const first = counts.findIndex((c) => c > 0);
  if (total === 0 || first < 0) {
    host.replaceChildren(el('p', { class: 'empty' }, 'Collecting latencies…'));
    return;
  }
  const last = counts.findLastIndex((c) => c > 0);
  const top = Math.max(...counts);
  const bars = counts.slice(first, last + 1).map((count, k) => {
    const i = first + k;
    const [low, high] = [bounds[i - 1] ?? 0, bounds[i]];
    const range = high === undefined ? `over ${bound(low)}` : `${low === 0 ? '0' : bound(low)} to ${bound(high)}`;
    const share = (count / total) * 100;
    const percent = `${num(share, share < 10 ? 1 : 0)}%`;
    const bar = el('span', { class: 'bar' });
    bar.style.height = `${count === 0 ? 0 : Math.max(0.5, (count / top) * 100)}%`;
    return el(
      'li',
      { tabindex: '0', 'aria-label': `${range}: ${percent} of ticks` },
      el('span', { class: 'column' }, bar),
      el('span', { class: 'bar-label' }, high === undefined ? `> ${bound(low)}` : `≤ ${bound(high)}`),
      el('span', { class: 'tip' }, el('strong', {}, percent), ` ${range}`, el('br'), `${num(count)} ticks`),
    );
  });
  const list = el('ol', { class: 'histogram' }, ...bars);
  const old = host.querySelector('.histogram');
  // Update in place when the buckets are the same, so that a focused or hovered bar stays so.
  if (old && old.children.length === bars.length) {
    bars.forEach((fresh, i) => {
      const item = old.children[i] as HTMLElement;
      item.setAttribute('aria-label', fresh.getAttribute('aria-label') ?? '');
      (item.querySelector('.bar') as HTMLElement).style.height = (fresh.querySelector('.bar') as HTMLElement).style.height;
      item.querySelector('.bar-label')?.replaceWith(fresh.querySelector('.bar-label') as Node);
      item.querySelector('.tip')?.replaceWith(fresh.querySelector('.tip') as Node);
    });
  } else {
    host.replaceChildren(list);
  }
}
