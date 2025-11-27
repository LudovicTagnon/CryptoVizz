CREATE TABLE IF NOT EXISTS articles (
  id VARCHAR(64) PRIMARY KEY,
  source VARCHAR(64),
  url TEXT,
  title TEXT,
  published_at DATETIME(3),
  fetched_at DATETIME(3),
  lang VARCHAR(8),
  KEY (published_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS article_texts (
  article_id VARCHAR(64) PRIMARY KEY,
  text MEDIUMTEXT
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS article_entities (
  article_id VARCHAR(64),
  symbol VARCHAR(16),
  confidence DECIMAL(5,4),
  PRIMARY KEY (article_id, symbol),
  KEY (symbol)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sentiment_windows (
  symbol VARCHAR(16),
  window ENUM('15m','1h','24h'),
  window_end DATETIME(3),
  mean_sentiment DECIMAL(6,4),
  n INT,
  top_topics_json JSON,
  PRIMARY KEY (symbol, window, window_end)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS candles (
  symbol VARCHAR(16),
  tf ENUM('1s','1m','1h','1d'),
  ts DATETIME(3),
  o DECIMAL(18,8), h DECIMAL(18,8), l DECIMAL(18,8),
  c DECIMAL(18,8), v DECIMAL(28,8),
  PRIMARY KEY (symbol, tf, ts),
  KEY (symbol, ts)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS features (
  symbol VARCHAR(16),
  tf ENUM('1s','1m','1h','1d'),
  ts DATETIME(3),
  rsi_14 DECIMAL(6,2),
  ema_20 DECIMAL(18,8),
  vwap DECIMAL(18,8),
  PRIMARY KEY (symbol, tf, ts)
) ENGINE=InnoDB;
