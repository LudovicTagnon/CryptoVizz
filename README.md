# CryptoVizz — starter (solo)

Monorepo prêt à lancer pour:
- Redpanda (Kafka + Schema Registry)
- MariaDB (+ init schema)
- MinIO (S3) + bucket `cryptoviz`
- BFF FastAPI (REST + WS)
- Scraper news (Kafka producer)
- Producer ticks Binance (Kafka producer)
- Spark jobs (Structured Streaming): News analytics + OHLCV 1s

## Démarrage rapide
1) Copie `.env.example` → `.env` si besoin d'éditer (sinon valeurs par défaut).
2) `docker compose -f infra/docker-compose.yml up --build` 
3) Redpanda Console: http://localhost:8081 — MariaDB Adminer: http://localhost:8080 — MinIO Console: http://localhost:9001

> Les jobs Spark démarrent en mode `local[*]` et utilisent `--packages` pour Kafka, MySQL et S3 (S3A).

## Organisation
- `infra/` : docker compose
- `db/init` : création de schémas + index
- `bff/` : FastAPI
- `scraper/` : récup RSS + push Kafka (`news_raw`)
- `ticks/` : producer Binance (`ticks_raw`)
- `streaming/jobs` : 2 jobs Spark (news_streaming.py, ohlcv_streaming.py)
- `frontend/` : Vite + React minimal (appelle BFF)
- `cryptovizz_alexis` / `cryptovizz_xavier` / `cryptovizz_matheo` : apports des autres membres (stream Binance+kafka, pipeline d'agg, frontend Next) conservés pour référence
- Prom/Grafana ajoutés pour la démo: scrape des métriques FastAPI (`/metrics`), dashboards sur `http://localhost:3000` (admin/admin par défaut)

## Notes
- Connecteurs S3 via Spark → Parquet dans MinIO (endpoint S3). 
- Tu peux désactiver `ticks` ou `spark-ohlcv` si tu veux avancer d'abord côté news.
- Le job OHLCV envoie maintenant les ticks bruts en Parquet (`RAW_LAKE_PATH`, par défaut `s3a://<bucket>/ticks_raw`) en plus des bougies/features.
- Script TTL inspiré des contributions d'agg: `python streaming/jobs/ttl_purge.py --hours 72` pour nettoyer les tables (candles/features/sentiment/articles).
