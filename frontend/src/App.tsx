import React, { useEffect, useMemo, useState } from 'react'
import { api } from './api'
import { MarketChart } from './components/MarketChart'
import type {
  ArticleDetail,
  ArticleSummary,
  Candle,
  FeaturePoint,
  SentimentPoint,
  TopEntry,
} from './types'

const SYMBOLS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'SOLUSDT']
const WINDOWS = ['15m', '1h', '24h'] as const
const TIMEFRAMES = ['1s', '1m', '1h', '1d'] as const
const CANDLE_LIMIT = 400

export default function App() {
  const [symbol, setSymbol] = useState<string>('BTCUSDT')
  const [windowSize, setWindowSize] = useState<(typeof WINDOWS)[number]>('15m')
  const [timeframe, setTimeframe] = useState<(typeof TIMEFRAMES)[number]>('1s')
  const [candles, setCandles] = useState<Candle[]>([])
  const [sentiment, setSentiment] = useState<SentimentPoint[]>([])
  const [articles, setArticles] = useState<ArticleSummary[]>([])
  const [tops, setTops] = useState<TopEntry[]>([])
  const [features, setFeatures] = useState<FeaturePoint[]>([])
  const [articleDetail, setArticleDetail] = useState<ArticleDetail | null>(null)
  const [isLoadingDetail, setIsLoadingDetail] = useState<boolean>(false)

  const latestCandle = candles.length > 0 ? candles[candles.length - 1] : null
  const previousClose = candles.length > 1 ? candles[candles.length - 2].c : latestCandle?.o ?? null
  const priceChange = latestCandle && previousClose ? latestCandle.c - previousClose : null
  const priceChangePct = priceChange !== null && previousClose ? (priceChange / previousClose) * 100 : null
  const lastUpdateLabel = latestCandle ? new Date(latestCandle.ts).toLocaleString() : '–'
  const lastVolume = latestCandle?.v ?? null
  const lastFeature = features.length > 0 ? features[features.length - 1] : null

  const priceFormatter = useMemo(
    () => new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 6 }),
    [],
  )
  const volumeFormatter = useMemo(
    () => new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }),
    [],
  )
  const percentFormatter = useMemo(
    () => new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 }),
    [],
  )

  const sma20 = useMemo(() => {
    if (candles.length < 20) {
      return null
    }
    const window = candles.slice(-20)
    const total = window.reduce((sum, entry) => sum + entry.c, 0)
    return total / window.length
  }, [candles])

  const sma50 = useMemo(() => {
    if (candles.length < 50) {
      return null
    }
    const window = candles.slice(-50)
    const total = window.reduce((sum, entry) => sum + entry.c, 0)
    return total / window.length
  }, [candles])

  const volumeWindow = useMemo(() => {
    if (candles.length === 0) {
      return null
    }
    const window = candles.slice(-Math.min(candles.length, 50))
    return window.reduce((sum, entry) => sum + entry.v, 0)
  }, [candles])

  const averageVolume = useMemo(() => {
    if (volumeWindow === null) {
      return null
    }
    const divisor = Math.min(candles.length, 50)
    return divisor > 0 ? volumeWindow / divisor : null
  }, [candles.length, volumeWindow])

  const indicatorAvailable = timeframe === '1m'
  const ema20Value = lastFeature?.ema_20 ?? null
  const vwapValue = lastFeature?.vwap ?? null
  const rsiValue = lastFeature?.rsi_14 ?? null

  const priceVsEma = useMemo(() => {
    if (!latestCandle || ema20Value === null || ema20Value === 0) {
      return null
    }
    return ((latestCandle.c - ema20Value) / ema20Value) * 100
  }, [ema20Value, latestCandle])

  const rsiTone = (() => {
    if (rsiValue === null) {
      return '#101828'
    }
    if (rsiValue >= 70) {
      return '#ef5350'
    }
    if (rsiValue <= 30) {
      return '#22c55e'
    }
    return '#0284c7'
  })()

  const priceChangeLabel =
    priceChange !== null
      ? `${priceChange > 0 ? '+' : priceChange < 0 ? '-' : ''}${priceFormatter.format(Math.abs(priceChange))}`
      : '–'
  const priceTrendColor =
    priceChange === null ? '#f8fafc' : priceChange > 0 ? '#22c55e' : priceChange < 0 ? '#ef5350' : '#f8fafc'

  const formatPrice = (value: number | null | undefined) => {
    if (value === null || value === undefined || Number.isNaN(value)) {
      return '–'
    }
    return priceFormatter.format(value)
  }

  const formatVolume = (value: number | null | undefined) => {
    if (value === null || value === undefined || Number.isNaN(value)) {
      return '–'
    }
    return volumeFormatter.format(value)
  }

  const formatPercent = (value: number | null | undefined) => {
    if (value === null || value === undefined || !Number.isFinite(value)) {
      return '–'
    }
    const absolute = Math.abs(value)
    const formatted = percentFormatter.format(absolute)
    const sign = value > 0 ? '+' : value < 0 ? '-' : ''
    return `${sign}${formatted}%`
  }

  const aggregateDaily = (hourlyCandles: Candle[]): Candle[] => {
    const buckets = new Map<string, Candle>()

    hourlyCandles.forEach((candle) => {
      const ts = new Date(candle.ts)
      const bucketKey = new Date(Date.UTC(ts.getUTCFullYear(), ts.getUTCMonth(), ts.getUTCDate())).toISOString()
      const existing = buckets.get(bucketKey)
      if (!existing) {
        buckets.set(bucketKey, { ...candle, ts: bucketKey })
      } else {
        existing.h = Math.max(existing.h, candle.h)
        existing.l = Math.min(existing.l, candle.l)
        existing.c = candle.c
        existing.v += candle.v
      }
    })

    return Array.from(buckets.values()).sort(
      (a, b) => new Date(a.ts).getTime() - new Date(b.ts).getTime(),
    )
  }

  const cardStyle: React.CSSProperties = {
    border: '1px solid #e2e2e2',
    borderRadius: 12,
    background: '#fff',
    boxShadow: '0 4px 12px rgba(15, 23, 42, 0.08)',
  }

  const rangeFromIso = useMemo(() => {
    const now = Date.now()
    const msByWindow: Record<(typeof WINDOWS)[number], number> = {
      '15m': 15 * 60 * 1000,
      '1h': 60 * 60 * 1000,
      '24h': 24 * 60 * 60 * 1000,
    }
    const delta = msByWindow[windowSize]
    const fromDate = new Date(now - delta)
    return fromDate.toISOString()
  }, [windowSize])

  useEffect(() => {
    const tfParam = timeframe === '1d' ? '1h' : timeframe
    const limit = tfParam === '1h' && timeframe === '1d' ? CANDLE_LIMIT : 180
    api
      .get('/candles', { params: { symbol, tf: tfParam, limit, from: rangeFromIso } })
      .then((r) => {
        if (timeframe === '1d') {
          setCandles(aggregateDaily(r.data))
          return
        }
        setCandles(r.data)
      })
      .catch(() => setCandles([]))
  }, [symbol, timeframe, rangeFromIso])

  useEffect(() => {
    api
      .get('/articles', { params: { symbol, limit: 40 } })
      .then((r) => setArticles(r.data))
      .catch(() => setArticles([]))

    setArticleDetail(null)
  }, [symbol])

  useEffect(() => {
    api
      .get('/analytics/sentiment', { params: { symbol, window: windowSize, limit: 120 } })
      .then((r) => setSentiment(r.data))
      .catch(() => setSentiment([]))
  }, [symbol, windowSize])

  useEffect(() => {
    api
      .get('/tops', { params: { window: windowSize, limit: 10 } })
      .then((r) => setTops(r.data))
      .catch(() => setTops([]))
  }, [windowSize])

  useEffect(() => {
    if (timeframe !== '1m') {
      setFeatures([])
      return
    }
    api
      .get('/features', { params: { symbol, tf: timeframe, limit: 120, from: rangeFromIso } })
      .then((r) => setFeatures(r.data))
      .catch(() => setFeatures([]))
  }, [symbol, timeframe, rangeFromIso])

  const onSelectArticle = (articleId: string) => {
    setIsLoadingDetail(true)
    api
      .get(`/articles/${articleId}`)
      .then((r) => setArticleDetail(r.data))
      .finally(() => setIsLoadingDetail(false))
  }

  const recentCandles = useMemo(() => {
    const slice = candles.slice(-20)
    return slice.reverse()
  }, [candles])
  const latestSentiment = useMemo(() => sentiment.slice(-20).reverse(), [sentiment])
  const latestFeaturePoints = useMemo(
    () => (indicatorAvailable ? features.slice(-6).reverse() : []),
    [features, indicatorAvailable],
  )

  return (
    <div style={{ fontFamily: 'Inter, sans-serif', padding: 24, maxWidth: 1200, margin: '0 auto', color: '#101828' }}>
      <header style={{ display: 'flex', flexWrap: 'wrap', gap: 16, alignItems: 'center', marginBottom: 24 }}>
        <h1 style={{ margin: 0, fontSize: 26 }}>CryptoVizz</h1>
        <label style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 14 }}>
          Pair
          <select
            style={{ padding: '6px 10px', borderRadius: 8, border: '1px solid #d0d5dd', fontSize: 14 }}
            value={symbol}
            onChange={(e) => setSymbol(e.target.value)}
          >
            {SYMBOLS.map((sym) => (
              <option key={sym} value={sym}>
                {sym}
              </option>
            ))}
          </select>
        </label>
        <label style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 14 }}>
          Window
          <select
            style={{ padding: '6px 10px', borderRadius: 8, border: '1px solid #d0d5dd', fontSize: 14 }}
            value={windowSize}
            onChange={(e) => setWindowSize(e.target.value as (typeof WINDOWS)[number])}
          >
            {WINDOWS.map((w) => (
              <option key={w} value={w}>
                {w}
              </option>
            ))}
          </select>
        </label>
        <label style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 14 }}>
          Timeframe
          <select
            style={{ padding: '6px 10px', borderRadius: 8, border: '1px solid #d0d5dd', fontSize: 14 }}
            value={timeframe}
            onChange={(e) => setTimeframe(e.target.value as (typeof TIMEFRAMES)[number])}
          >
            {TIMEFRAMES.map((tf) => (
              <option key={tf} value={tf}>
                {tf}
              </option>
            ))}
          </select>
        </label>
      </header>

      <section
        style={{
          display: 'grid',
          gridTemplateColumns: 'minmax(0, 2.2fr) minmax(0, 1fr)',
          gap: 24,
          alignItems: 'stretch',
        }}
      >
        <div style={{ ...cardStyle, padding: 16, background: '#0f172a', color: '#f8fafc', border: 'none' }}>
          <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'baseline', gap: 12, marginBottom: 12 }}>
            <h2 style={{ margin: 0, fontSize: 20, fontWeight: 600 }}>
              {symbol} · {timeframe}
            </h2>
            <span style={{ color: '#9ba0b9', fontSize: 13 }}>Last update: {lastUpdateLabel}</span>
            {latestCandle && (
              <span style={{ marginLeft: 'auto', fontSize: 18, fontWeight: 600, color: priceTrendColor }}>
                {formatPrice(latestCandle.c)}
                {priceChangeLabel !== '–' && priceChangePct !== null && (
                  <span style={{ fontSize: 13, marginLeft: 8 }}>
                    {priceChangeLabel} ({formatPercent(priceChangePct)})
                  </span>
                )}
              </span>
            )}
          </div>
          {candles.length > 0 ? (
            <>
              <MarketChart candles={candles} features={indicatorAvailable ? features : []} />
              <div style={{ display: 'flex', flexWrap: 'wrap', gap: 14, marginTop: 12, fontSize: 12, color: '#9ba0b9' }}>
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <span style={{ width: 12, height: 3, background: '#ffd166', borderRadius: 2 }} />
                  EMA 20
                </span>
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <span style={{ width: 12, height: 3, background: '#ef476f', borderRadius: 2 }} />
                  SMA 50
                </span>
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <span style={{ width: 12, height: 3, background: '#118ab2', borderRadius: 2 }} />
                  VWAP
                </span>
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                  <span
                    style={{
                      width: 12,
                      height: 12,
                      borderRadius: 2,
                      background: 'linear-gradient(90deg, #ef5350 0%, #26a69a 100%)',
                    }}
                  />
                  Volume (buy vs sell pulse)
                </span>
              </div>
            </>
          ) : (
            <div style={{ padding: '48px 0', textAlign: 'center', color: '#9ba0b9' }}>No market data yet.</div>
          )}
        </div>
        <div style={{ display: 'flex', flexDirection: 'column', gap: 16 }}>
          <div style={{ ...cardStyle, padding: 16 }}>
            <h2 style={{ margin: '0 0 12px 0', fontSize: 18 }}>Market snapshot</h2>
            <div style={{ display: 'grid', gridTemplateColumns: 'repeat(2, minmax(0, 1fr))', gap: 12, fontSize: 14 }}>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Open</div>
                <div style={{ fontWeight: 600 }}>{formatPrice(latestCandle?.o)}</div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Close</div>
                <div style={{ fontWeight: 600 }}>{formatPrice(latestCandle?.c)}</div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>High</div>
                <div style={{ fontWeight: 600 }}>{formatPrice(latestCandle?.h)}</div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Low</div>
                <div style={{ fontWeight: 600 }}>{formatPrice(latestCandle?.l)}</div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Volume (bar)</div>
                <div style={{ fontWeight: 600 }}>{formatVolume(lastVolume)}</div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Avg volume (50 bars)</div>
                <div style={{ fontWeight: 600 }}>{formatVolume(averageVolume)}</div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Price change</div>
                <div
                  style={{
                    fontWeight: 600,
                    color:
                      priceChange !== null && priceChange < 0 ? '#dc2626' : priceChange !== null && priceChange > 0 ? '#16a34a' : '#111827',
                  }}
                >
                  {priceChangeLabel}
                  {priceChangePct !== null && ` (${formatPercent(priceChangePct)})`}
                </div>
              </div>
              <div>
                <div style={{ fontSize: 12, color: '#64748b' }}>Last update</div>
                <div style={{ fontWeight: 600 }}>{lastUpdateLabel}</div>
              </div>
            </div>
          </div>
          <div style={{ ...cardStyle, padding: 16 }}>
            <h2 style={{ margin: '0 0 12px 0', fontSize: 18 }}>Technical indicators</h2>
            {indicatorAvailable ? (
              features.length > 0 ? (
                <>
                  <ul style={{ listStyle: 'none', padding: 0, margin: 0, display: 'grid', gap: 10, fontSize: 14 }}>
                    <li style={{ display: 'flex', justifyContent: 'space-between' }}>
                      <span>EMA 20</span>
                      <span>{formatPrice(ema20Value)}</span>
                    </li>
                    <li style={{ display: 'flex', justifyContent: 'space-between' }}>
                      <span>SMA 20</span>
                      <span>{formatPrice(sma20)}</span>
                    </li>
                    <li style={{ display: 'flex', justifyContent: 'space-between' }}>
                      <span>SMA 50</span>
                      <span>{formatPrice(sma50)}</span>
                    </li>
                    <li style={{ display: 'flex', justifyContent: 'space-between' }}>
                      <span>VWAP</span>
                      <span>{formatPrice(vwapValue)}</span>
                    </li>
                    <li style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
                      <span>RSI 14</span>
                      <span style={{ fontWeight: 600, color: rsiTone }}>{rsiValue !== null ? rsiValue.toFixed(2) : '–'}</span>
                    </li>
                    <li style={{ display: 'flex', justifyContent: 'space-between' }}>
                      <span>Price vs EMA</span>
                      <span>{formatPercent(priceVsEma)}</span>
                    </li>
                  </ul>
                  <div style={{ marginTop: 12 }}>
                    <h3 style={{ margin: '0 0 8px 0', fontSize: 13, color: '#64748b', textTransform: 'uppercase', letterSpacing: 0.6 }}>
                      Latest prints
                    </h3>
                    <ul style={{ listStyle: 'none', padding: 0, margin: 0, display: 'grid', gap: 6, fontSize: 12, color: '#475569' }}>
                      {latestFeaturePoints.length > 0 ? (
                        latestFeaturePoints.map((point) => (
                          <li key={point.ts} style={{ display: 'flex', justifyContent: 'space-between' }}>
                            <span>{new Date(point.ts).toLocaleTimeString()}</span>
                            <span>
                              RSI {point.rsi_14 !== null ? point.rsi_14.toFixed(1) : '–'} · EMA{' '}
                              {point.ema_20 !== null ? point.ema_20.toFixed(2) : '–'} · VWAP {point.vwap !== null ? point.vwap.toFixed(2) : '–'}
                            </span>
                          </li>
                        ))
                      ) : (
                        <li>No indicator history yet.</li>
                      )}
                    </ul>
                  </div>
                </>
              ) : (
                <p style={{ color: '#64748b', fontSize: 14 }}>Indicators are warming up. Hang tight for the next minute of data.</p>
              )
            ) : (
              <p style={{ color: '#64748b', fontSize: 14 }}>Switch to the 1m timeframe to unlock EMA, VWAP, and RSI overlays.</p>
            )}
          </div>
        </div>
      </section>

      <section style={{ marginTop: 32, display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(320px, 1fr))', gap: 24 }}>
        <div style={{ ...cardStyle, padding: 16 }}>
          <h2 style={{ margin: '0 0 12px 0' }}>Sentiment · {symbol}</h2>
          <ul style={{ listStyle: 'none', padding: 0, margin: 0, display: 'grid', gap: 8 }}>
            {latestSentiment.length > 0 ? (
              latestSentiment.map((point) => (
                <li
                  key={point.window_end}
                  style={{
                    display: 'grid',
                    gridTemplateColumns: '110px 1fr',
                    gap: 12,
                    fontSize: 13,
                    padding: '6px 0',
                    borderBottom: '1px solid #e2e8f0',
                  }}
                >
                  <span style={{ fontWeight: 600 }}>{new Date(point.window_end).toLocaleTimeString()}</span>
                  <span>
                    μ={point.mean_sentiment?.toFixed(3)} · n={point.n}
                    {point.top_topics.length > 0 && (
                      <span style={{ marginLeft: 8, color: '#64748b' }}>topics: {point.top_topics.slice(0, 3).join(', ')}</span>
                    )}
                  </span>
                </li>
              ))
            ) : (
              <li style={{ fontSize: 14, color: '#64748b' }}>No analytics yet.</li>
            )}
          </ul>
        </div>
        <div style={{ ...cardStyle, padding: 16 }}>
          <h2 style={{ margin: '0 0 12px 0' }}>Recent candles · {symbol}</h2>
          <ul style={{ listStyle: 'none', padding: 0, margin: 0, display: 'grid', gap: 6 }}>
            {recentCandles.length > 0 ? (
              recentCandles.map((candle) => {
                const change = candle.c - candle.o
                const tone = change > 0 ? '#16a34a' : change < 0 ? '#dc2626' : '#0f172a'
                return (
                  <li
                    key={candle.ts}
                    style={{
                      display: 'grid',
                      gridTemplateColumns: '120px repeat(4, minmax(0, 1fr))',
                      gap: 12,
                      fontSize: 13,
                      padding: '6px 0',
                      borderBottom: '1px solid #e2e8f0',
                    }}
                  >
                    <span style={{ fontWeight: 600 }}>{new Date(candle.ts).toLocaleTimeString()}</span>
                    <span>O {formatPrice(candle.o)}</span>
                    <span>C {formatPrice(candle.c)}</span>
                    <span>H {formatPrice(candle.h)}</span>
                    <span>L {formatPrice(candle.l)}</span>
                    <span style={{ color: tone }}>
                      Δ {change > 0 ? '+' : change < 0 ? '-' : ''}
                      {priceFormatter.format(Math.abs(change))}
                    </span>
                  </li>
                )
              })
            ) : (
              <li style={{ fontSize: 14, color: '#64748b' }}>No market data yet.</li>
            )}
          </ul>
        </div>
      </section>

      <section style={{ marginTop: 32 }}>
        <h2 style={{ margin: '0 0 16px 0' }}>Top symbols ({windowSize})</h2>
        <ul
          style={{
            listStyle: 'none',
            padding: 0,
            margin: 0,
            display: 'grid',
            gap: 16,
            gridTemplateColumns: 'repeat(auto-fill, minmax(220px, 1fr))',
          }}
        >
          {tops.length > 0 ? (
            tops.map((entry) => (
              <li key={entry.symbol} style={{ ...cardStyle, padding: 16 }}>
                <div style={{ fontWeight: 600, fontSize: 16 }}>{entry.symbol}</div>
                <div style={{ fontSize: 12, color: '#64748b' }}>{new Date(entry.window_end).toLocaleTimeString()}</div>
                <div style={{ marginTop: 8, fontSize: 13 }}>μ={entry.mean_sentiment.toFixed(3)} · n={entry.n}</div>
                {entry.top_topics.length > 0 && (
                  <div style={{ marginTop: 6, fontSize: 13, color: '#475569' }}>{entry.top_topics.slice(0, 3).join(', ')}</div>
                )}
              </li>
            ))
          ) : (
            <li style={{ fontSize: 14, color: '#64748b' }}>No analytics computed yet.</li>
          )}
        </ul>
      </section>

      <section style={{ marginTop: 32, display: 'grid', gridTemplateColumns: 'minmax(0, 2fr) minmax(0, 3fr)', gap: 24 }}>
        <div style={{ ...cardStyle, padding: 16 }}>
          <h2 style={{ margin: '0 0 12px 0' }}>Latest articles · {symbol}</h2>
          <ul style={{ listStyle: 'none', padding: 0, margin: 0 }}>
            {articles.length > 0 ? (
              articles.map((item) => (
                <li
                  key={item.id}
                  style={{ padding: '12px 0', borderBottom: '1px solid #e2e8f0', cursor: 'pointer' }}
                  onClick={() => onSelectArticle(item.id)}
                >
                  <div style={{ fontWeight: 600 }}>{item.title}</div>
                  <div style={{ fontSize: 12, color: '#64748b' }}>
                    {item.source} · {new Date(item.published_at).toLocaleString()} · {item.lang?.toUpperCase() || '??'}
                  </div>
                  {item.snippet && <div style={{ marginTop: 4, color: '#475569', fontSize: 13 }}>{item.snippet}</div>}
                </li>
              ))
            ) : (
              <li style={{ fontSize: 14, color: '#64748b' }}>No articles recorded for this symbol yet.</li>
            )}
          </ul>
        </div>
        <div style={{ ...cardStyle, padding: 16 }}>
          <h2 style={{ margin: '0 0 12px 0' }}>Article detail</h2>
          {isLoadingDetail && <p style={{ margin: 0 }}>Loading…</p>}
          {!isLoadingDetail && articleDetail && (
            <article>
              <h3 style={{ marginTop: 0 }}>{articleDetail.title}</h3>
              <div style={{ fontSize: 12, color: '#64748b', marginBottom: 8 }}>
                {articleDetail.source} · {new Date(articleDetail.published_at).toLocaleString()} · {articleDetail.lang?.toUpperCase() || '??'}
              </div>
              {articleDetail.symbols.length > 0 && (
                <div style={{ marginBottom: 8, color: '#475569', fontSize: 13 }}>Symbols: {articleDetail.symbols.join(', ')}</div>
              )}
              {articleDetail.text ? (
                <p style={{ lineHeight: 1.5, whiteSpace: 'pre-line' }}>{articleDetail.text}</p>
              ) : (
                <p style={{ color: '#64748b' }}>No full text available.</p>
              )}
              <a href={articleDetail.url} target="_blank" rel="noreferrer" style={{ color: '#2563eb', fontWeight: 600 }}>
                Open source
              </a>
            </article>
          )}
          {!isLoadingDetail && !articleDetail && (
            <p style={{ color: '#64748b', margin: 0 }}>Select an article in the list to inspect the full text.</p>
          )}
        </div>
      </section>
    </div>
  )
}
