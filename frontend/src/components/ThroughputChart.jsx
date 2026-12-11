import { useEffect, useRef, useState } from 'react';
import { clock, fmt, fmtRate } from '../format.js';

// Categorical slots 1-3 in fixed order (validated for light and dark surfaces).
export const SERIES = [
  { key: 'produced', name: 'Produced', cls: 's1', color: 'var(--series-1)' },
  { key: 'consumed', name: 'Consumed', cls: 's2', color: 'var(--series-2)' },
  { key: 'replicated', name: 'Replicated', cls: 's3', color: 'var(--series-3)' },
];

const HEIGHT = 260;
const M = { left: 44, right: 112, top: 12, bottom: 24 };

/** A rounded tick step so that 4 steps cover v (1, 2, 2.5 or 5 times a power of ten). */
function niceStep(v) {
  if (v <= 4) return 1;
  const raw = v / 4;
  const exp = 10 ** Math.floor(Math.log10(raw));
  for (const m of [1, 2, 2.5, 5, 10]) if (m * exp >= raw) return m * exp;
  return 10 * exp;
}

function useWidth(ref) {
  const [width, setWidth] = useState(600);
  useEffect(() => {
    if (!ref.current) return undefined;
    const observer = new ResizeObserver(([entry]) => setWidth(entry.contentRect.width));
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, [ref]);
  return width;
}

export default function ThroughputChart({ points }) {
  const wrapRef = useRef(null);
  const tipRef = useRef(null);
  const width = useWidth(wrapRef);
  const [hoverX, setHoverX] = useState(null);
  const [asTable, setAsTable] = useState(false);

  const w = Math.max(50, width - M.left - M.right);
  const h = HEIGHT - M.top - M.bottom;
  const step = niceStep(Math.max(0, ...points.flatMap(p => SERIES.map(s => p[s.key]))));
  const max = step * 4;
  const t0 = points[0]?.timestamp ?? 0;
  const t1 = points[points.length - 1]?.timestamp ?? 0;
  const span = Math.max(1000, t1 - t0);
  const x = t => M.left + ((t - t0) / span) * w;
  const y = v => M.top + h - (v / max) * h;

  // Direct labels at the line ends, nudged apart so they never overlap.
  const last = points[points.length - 1];
  const labels = last ? SERIES.map(s => ({ s, y: y(last[s.key]) })).sort((a, b) => a.y - b.y) : [];
  for (let i = 1; i < labels.length; i++) labels[i].y = Math.max(labels[i].y, labels[i - 1].y + 14);
  const overflow = labels.length ? labels[labels.length - 1].y - (M.top + h) : 0;
  if (overflow > 0) labels.forEach(l => { l.y -= overflow; });

  let hover = null;
  if (hoverX != null && points.length) {
    let best = 0;
    for (let i = 1; i < points.length; i++) {
      if (Math.abs(x(points[i].timestamp) - hoverX) < Math.abs(x(points[best].timestamp) - hoverX)) best = i;
    }
    hover = points[best];
  }
  const tipW = tipRef.current?.offsetWidth || 160;
  const hx = hover ? x(hover.timestamp) : 0;

  return (
    <div ref={wrapRef}>
      <div className="panel-head">
        <h2>Cluster throughput, records per second (last 2 minutes)</h2>
        <button className="link-btn" aria-pressed={asTable} onClick={() => setAsTable(v => !v)}>
          {asTable ? 'Chart view' : 'Table view'}
        </button>
      </div>

      {asTable ? (
        <div className="chart-table">
          <table>
            <thead>
              <tr><th>Time</th>{SERIES.map(s => <th key={s.key} className="num">{s.name} /s</th>)}</tr>
            </thead>
            <tbody>
              {points.slice(-30).reverse().map(p => (
                <tr key={p.timestamp}>
                  <td className="mono">{clock(p.timestamp)}</td>
                  {SERIES.map(s => <td key={s.key} className="num">{fmt(p[s.key])}</td>)}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <>
          <div className="legend">
            {SERIES.map(s => <span key={s.key}><i style={{ background: s.color }} />{s.name}</span>)}
          </div>
          <div className="chart-wrap">
            <svg
              id="chart"
              role="img"
              aria-label="Records per second over the last two minutes"
              viewBox={`0 0 ${width} ${HEIGHT}`}
              onPointerMove={e => setHoverX(e.clientX - e.currentTarget.getBoundingClientRect().left)}
              onPointerLeave={() => setHoverX(null)}
            >
              {!points.length ? (
                <text x={width / 2} y={HEIGHT / 2} textAnchor="middle" fill="var(--text-secondary)" fontSize="12">
                  Waiting for data…
                </text>
              ) : (
                <>
                  {[0, 1, 2, 3, 4].map(i => {
                    const v = step * i;
                    return (
                      <g key={i}>
                        <line className="gridline" x1={M.left} x2={M.left + w} y1={y(v)} y2={y(v)} />
                        <g className="axis"><text x={M.left - 8} y={y(v) + 4} textAnchor="end">{fmtRate(v)}</text></g>
                      </g>
                    );
                  })}
                  {[0, 30, 60, 90, 120].filter(s => t1 - s * 1000 >= t0).map(s => (
                    <g className="axis" key={s}>
                      <text x={x(t1 - s * 1000)} y={HEIGHT - 6} textAnchor="middle">{s === 0 ? 'now' : `−${s}s`}</text>
                    </g>
                  ))}
                  {SERIES.map(s => (
                    <path
                      key={s.key}
                      className={`line ${s.cls}`}
                      stroke={s.color}
                      d={points.map((p, i) => `${i ? 'L' : 'M'}${x(p.timestamp).toFixed(1)},${y(p[s.key]).toFixed(1)}`).join('')}
                    />
                  ))}
                  {labels.map(l => (
                    <text key={l.s.key} className="end-label" x={M.left + w + 8} y={l.y + 4}>
                      {l.s.name} {fmtRate(last[l.s.key])}
                    </text>
                  ))}
                  {hover && (
                    <g>
                      <line className="cross" x1={hx} x2={hx} y1={M.top} y2={M.top + h} />
                      {SERIES.map(s => (
                        <circle key={s.key} className="marker" cx={hx} cy={y(hover[s.key])} r="4.5" fill={s.color} />
                      ))}
                    </g>
                  )}
                </>
              )}
            </svg>
            {hover && (
              <div
                className="tooltip"
                ref={tipRef}
                style={{ left: hx + 14 + tipW > width ? hx - tipW - 14 : hx + 14, top: M.top }}
              >
                <div className="t">{clock(hover.timestamp)}</div>
                {SERIES.map(s => (
                  <div className="row" key={s.key}>
                    <i style={{ background: s.color }} />{s.name}<b>{fmt(hover[s.key])}/s</b>
                  </div>
                ))}
              </div>
            )}
          </div>
        </>
      )}
      <p className="caveat">
        Produced is counted on partition leaders, consumed on the broker that served the fetch, replicated on followers.
      </p>
    </div>
  );
}
