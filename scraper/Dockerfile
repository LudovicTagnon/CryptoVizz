FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt
COPY news_scraper /app/news_scraper
CMD ["python", "-m", "news_scraper.run"]
