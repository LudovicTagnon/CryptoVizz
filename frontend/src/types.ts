export type Candle = {
  ts: string
  o: number
  h: number
  l: number
  c: number
  v: number
}

export type SentimentPoint = {
  window_end: string
  mean_sentiment: number
  n: number
  top_topics: string[]
}

export type ArticleSummary = {
  id: string
  source: string
  url: string
  title: string
  published_at: string
  lang?: string
  snippet?: string
}

export type ArticleDetail = ArticleSummary & {
  fetched_at?: string
  text?: string | null
  symbols: string[]
}

export type TopEntry = {
  symbol: string
  window: string
  window_end: string
  mean_sentiment: number
  n: number
  top_topics: string[]
}

export type FeaturePoint = {
  ts: string
  rsi_14: number | null
  ema_20: number | null
  vwap: number | null
}
