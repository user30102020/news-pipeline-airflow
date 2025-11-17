from __future__ import annotations

from datetime import datetime, timedelta
from typing import Dict, List, Any

import json
import logging
import requests

from airflow import DAG
from airflow.models import Variable
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.http_sensor import HttpSensor
from airflow.hooks.base import BaseHook

from airflow.providers.postgres.hooks.postgres import PostgresHook


DAG_ID = "news_sentiment_pipeline"
TABLE_SQL = """
CREATE TABLE IF NOT EXISTS news_sentiment (
    id SERIAL PRIMARY KEY,
    title TEXT NOT NULL,
    source VARCHAR(255),
    published_at TIMESTAMP,
    sentiment VARCHAR(50),
    topic VARCHAR(255),
    retrieved_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
"""


def get_news_api_key() -> str:
    conn = BaseHook.get_connection("news_api")
    extra = conn.extra_dejson or {}
    api_key = extra.get("api_key")
    if not api_key:
        raise RuntimeError("В Connection 'news_api' не найден api_key в Extra.")
    return api_key


def extract_news(query: str) -> List[Dict[str, Any]]:
    api_key = get_news_api_key()
    conn = BaseHook.get_connection("news_api")
    base_url = conn.host.rstrip("/")

    url = f"{base_url}/v2/everything"
    params = {
        "q": query,
        "language": "en",
        "pageSize": 50,
        "sortBy": "publishedAt",
    }
    r = requests.get(url, headers={"X-Api-Key": api_key}, params=params, timeout=60)
    r.raise_for_status()
    data = r.json()

    articles = data.get("articles", [])

    cleaned = []
    for a in articles:
        cleaned.append({
            "title": a.get("title"),
            "description": a.get("description"),
            "source": (a.get("source") or {}).get("name"),
            "published_at": a.get("publishedAt"),
            "topic": query,
        })
    logging.info("Извлечено %s статей по теме '%s'", len(cleaned), query)
    return cleaned


GOOD_WORDS = {
    "good", "great", "positive", "growth", "up", "gain", "success", "beat", "surge",
    "strong", "record", "improve", "rise", "win", "bullish", "optimistic",
}
BAD_WORDS = {
    "bad", "poor", "negative", "down", "loss", "fail", "miss", "fall", "weak",
    "drop", "decline", "bearish", "pessimistic", "risk", "concern",
}


def simple_sentiment(text: str) -> str:
    if not text:
        return "neutral"
    t = text.lower()
    score = 0
    for w in GOOD_WORDS:
        if w in t:
            score += 1
    for w in BAD_WORDS:
        if w in t:
            score -= 1
    if score > 0:
        return "positive"
    if score < 0:
        return "negative"
    return "neutral"


_VADER = None


def _get_vader():
    global _VADER
    if _VADER is None:
        from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
        _VADER = SentimentIntensityAnalyzer()
    return _VADER


def ml_sentiment_vader(text: str) -> str:
    if not text or not text.strip():
        return "neutral"
    try:
        analyzer = _get_vader()
        scores = analyzer.polarity_scores(text)
        c = scores.get("compound", 0.0)
        if c >= 0.05:
            return "positive"
        if c <= -0.05:
            return "negative"
        return "neutral"
    except Exception as e:
        logging.exception("VADER failed, fallback to simple: %s", e)
        return simple_sentiment(text)


def analyze_sentiment(text: str) -> str:
    provider = Variable.get("sentiment_model", default_var="vader").strip().lower()
    if provider == "vader":
        return ml_sentiment_vader(text)
    return simple_sentiment(text)


def transform_and_analyze(query: str, **context) -> List[Dict[str, Any]]:
    ti = context["ti"]
    articles = ti.xcom_pull(key="return_value", task_ids=f"topic_{query}.extract_news")
    transformed = []

    for a in articles or []:
        combined = " ".join([a.get("title") or "", a.get("description") or ""]).strip()
        sentiment = analyze_sentiment(combined)
        transformed.append({
            "title": a.get("title"),
            "source": a.get("source"),
            "published_at": a.get("published_at"),
            "sentiment": sentiment,
            "topic": query,
        })

    logging.info("Аналитика по теме '%s': %s записей", query, len(transformed))
    return transformed


def load_to_postgres(query: str, **context) -> None:
    ti = context["ti"]
    records = ti.xcom_pull(key="return_value", task_ids=f"topic_{query}.transform_and_analyze")

    pg = PostgresHook(postgres_conn_id="postgres_default")
    with pg.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(TABLE_SQL)
            if records:
                insert_sql = """
                    INSERT INTO news_sentiment (title, source, published_at, sentiment, topic)
                    VALUES (%s, %s, %s, %s, %s);
                """
                for r in records:

                    published = r.get("published_at")
                    cur.execute(
                        insert_sql,
                        (r.get("title"), r.get("source"), published, r.get("sentiment"), r.get("topic"))
                    )
        conn.commit()
    logging.info("Загружено в Postgres по теме '%s': %s строк", query, len(records or []))


default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id=DAG_ID,
    description="ETL-пайплайн: NewsAPI -> Sentiment -> Postgres",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["etl", "news", "sentiment", "demo"],
) as dag:

    start = EmptyOperator(task_id="start_pipeline")
    finish = EmptyOperator(task_id="finish_pipeline", trigger_rule="all_done")

    _api_key = None
    try:
        _api_key = get_news_api_key()
    except Exception as e:

        logging.warning("Не удалось прочитать api_key при парсинге DAG: %s", e)

    is_news_api_available = HttpSensor(
        task_id="is_news_api_available",
        http_conn_id="news_api",
        endpoint="/v2/top-headlines",
        request_params={"country": "us", "pageSize": 1},
        headers={"X-Api-Key": _api_key} if _api_key else None,
        poke_interval=30,
        timeout=60 * 5,
        mode="reschedule",
    )

    raw = Variable.get("news_query", default_var="technology")
    try:
        queries = json.loads(raw) if raw.strip().startswith("[") else [raw]
    except Exception:
        queries = [raw]

    previous = start >> is_news_api_available
    for q in queries:
        safe_q = q.replace(" ", "_").lower()
        with TaskGroup(group_id=f"topic_{q}") as tg:
            extract = PythonOperator(
                task_id="extract_news",
                python_callable=extract_news,
                op_kwargs={"query": q},
            )
            transform = PythonOperator(
                task_id="transform_and_analyze",
                python_callable=transform_and_analyze,
                op_kwargs={"query": q},
            )
            load = PythonOperator(
                task_id="load_to_postgres",
                python_callable=load_to_postgres,
                op_kwargs={"query": q},
            )
            extract >> transform >> load
        previous >> tg >> finish