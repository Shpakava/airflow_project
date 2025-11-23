from __future__ import annotations

import datetime
import logging
import pandas as pd
import os
from pymongo import MongoClient
from airflow.decorators import dag, task

# Конфигурация для MongoDB
MONGO_HOST = os.environ.get('MONGO_HOST', 'mongodb')
MONGO_USERNAME = os.environ.get('MONGO_INITDB_ROOT_USERNAME')
MONGO_PASSWORD = os.environ.get('MONGO_INITDB_ROOT_PASSWORD')
MONGO_PORT = os.environ.get('MONGO_PORT', '27017')
MONGO_DB = os.environ.get('MONGO_DB', 'data_warehouse')
MONGO_COLLECTION = os.environ.get('MONGO_COLLECTION', 'processed_data')

if MONGO_USERNAME and MONGO_PASSWORD:
    MONGO_URI = f"mongodb://{MONGO_USERNAME}:{MONGO_PASSWORD}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}?authSource=admin"
else:
    MONGO_URI = f"mongodb://{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}"

# Конфигурация для вывода файлов
OUTPUT_DIR = "/opt/airflow/data/input"

# Файл для топ-5 комментариев
TOP_COMMENTS_FILE_NAME = "top_5_comments.csv"
FULL_TOP_COMMENTS_FILE_PATH = os.path.join(OUTPUT_DIR, TOP_COMMENTS_FILE_NAME)

# Файл для коротких комментариев
SHORT_COMMENTS_FILE_NAME = "short_comments.csv"
FULL_SHORT_COMMENTS_FILE_PATH = os.path.join(OUTPUT_DIR, SHORT_COMMENTS_FILE_NAME)

# Файл для среднего рейтинга за день
DAILY_RATING_FILE_NAME = "daily_average_rating.csv"
FULL_DAILY_RATING_FILE_PATH = os.path.join(OUTPUT_DIR, DAILY_RATING_FILE_NAME)

log = logging.getLogger(__name__)


@dag(
    dag_id="tiktok_review_analyzer_dag",
    schedule=None,
    start_date=datetime.datetime(2025, 11, 23),
    catchup=False,
    tags=["tiktok", "reviews", "analysis", "mongodb"],
)
def tiktok_review_analyzer_dag_func():
    """
    Этот DAG подключается к MongoDB, выполняет запросы: топ-5 комментариев, короткие комментарии,
    средний рейтинг за день и сохраняет результаты в CSV-файлы.
    """

    # Поиск 5 самых частых комментариев
    @task(task_id="find_top_comments")
    def find_top_comments() -> list[dict]:
        client = None
        try:
            log.info(f"Попытка подключения к MongoDB по URI: {MONGO_URI}")
            client = MongoClient(MONGO_URI)

            db = client.get_default_database()
            collection = db[MONGO_COLLECTION]

            log.info(f"Успешное подключение к MongoDB. База: '{db.name}', Коллекция: '{collection.name}'")

            pipeline = [
                {"$group": {"_id": "$content", "count": {"$sum": 1}}},
                {"$sort": {"count": -1}},
                {"$limit": 5}
            ]

            log.info(f"Выполнение агрегации для поиска топ-5 комментариев")
            top_comments = list(collection.aggregate(pipeline))

            log.info(f"Найдено {len(top_comments)} самых частых комментариев.")
            formatted_comments = [{"content": item["_id"], "count": item["count"]} for item in top_comments]

            return formatted_comments

        except Exception as e:
            log.error(f"Ошибка при поиске топ-комментариев в MongoDB: {e}")
            raise
        finally:
            if client:
                client.close()
                log.info("Соединение с MongoDB закрыто.")

    # Сохранение топ-комментариев в CSV
    @task(task_id="save_top_comments_to_csv")
    def save_top_comments_to_csv(top_comments_data: list[dict]):
        if not top_comments_data:
            log.warning("Нет данных для сохранения топ-комментариев в CSV.")
            return

        try:
            df = pd.DataFrame(top_comments_data)
            os.makedirs(OUTPUT_DIR, exist_ok=True)
            df.to_csv(FULL_TOP_COMMENTS_FILE_PATH, index=False)
            log.info(f"Результаты топ-комментариев успешно сохранены в CSV-файл: {FULL_TOP_COMMENTS_FILE_PATH}")
        except Exception as e:
            log.error(f"Ошибка при сохранении топ-комментариев в CSV: {e}")
            raise

    # Поиск коротких комментариев
    @task(task_id="find_short_comments")
    def find_short_comments() -> list[dict]:
        client = None
        try:
            log.info(f"Попытка подключения к MongoDB по URI: {MONGO_URI}")
            client = MongoClient(MONGO_URI)

            db = client.get_default_database()
            collection = db[MONGO_COLLECTION]

            log.info(f"Успешное подключение к MongoDB. База: '{db.name}', Коллекция: '{collection.name}'")

            query = {
                "content": {"$type": "string"},
                "$expr": {
                    "$lt": [{"$strLenCP": "$content"}, 5]
                }
            }

            log.info(f"Выполнение запроса для поиска комментариев длиной менее 5 символов")

            projection = {"content": 1, "reviewId": 1, "userName": 1, "score": 1, "_id": 0}

            short_comments = list(collection.find(query, projection))

            log.info(f"Найдено {len(short_comments)} коротких комментариев (менее 5 символов).")

            return short_comments

        except Exception as e:
            log.error(f"Ошибка при поиске коротких комментариев в MongoDB: {e}")
            raise
        finally:
            if client:
                client.close()
                log.info("Соединение с MongoDB закрыто.")

    # Сохранение коротких комментариев в CSV
    @task(task_id="save_short_comments_to_csv")
    def save_short_comments_to_csv(short_comments_data: list[dict]):
        if not short_comments_data:
            log.warning("Нет коротких комментариев для сохранения в CSV.")
            return

        try:
            df = pd.DataFrame(short_comments_data)
            os.makedirs(OUTPUT_DIR, exist_ok=True)
            df.to_csv(FULL_SHORT_COMMENTS_FILE_PATH, index=False)
            log.info(f"Результаты коротких комментариев успешно сохранены в CSV-файл: {FULL_SHORT_COMMENTS_FILE_PATH}")
        except Exception as e:
            log.error(f"Ошибка при сохранении коротких комментариев в CSV: {e}")
            raise

    # Расчет среднего рейтинга за день
    @task(task_id="calculate_daily_average_rating")
    def calculate_daily_average_rating() -> list[dict]:
        client = None
        try:
            log.info(f"Попытка подключения к MongoDB по URI: {MONGO_URI}")
            client = MongoClient(MONGO_URI)

            db = client.get_default_database()
            collection = db[MONGO_COLLECTION]

            log.info(f"Успешное подключение к MongoDB. База: '{db.name}', Коллекция: '{collection.name}'")

            pipeline = [
                {
                    "$addFields": {
                        "date_obj": {
                            "$dateFromString": {
                                "dateString": "$at",
                                "format": "%Y-%m-%d %H:%M:%S"
                            }
                        }
                    }
                },
                {
                    "$group": {
                        "_id": {
                            "$dateToString": {
                                "format": "%Y-%m-%d",  # Форматирование даты в YYYY-MM-DD
                                "date": "$date_obj"
                            }
                        },
                        "average_score": {"$avg": "$score"}
                    }
                },
                {"$sort": {"_id": 1}}
            ]

            log.info(f"Выполнение агрегации для расчета среднего рейтинга за день")
            daily_avg_ratings = list(collection.aggregate(pipeline))

            log.info(f"Рассчитан средний рейтинг за {len(daily_avg_ratings)} дней.")

            formatted_ratings = [
                {"date": item["_id"],  "average_rating": round(item["average_score"], 2) if item["average_score"] is not None else None
                }
                for item in daily_avg_ratings
            ]

            return formatted_ratings

        except Exception as e:
            log.error(f"Ошибка при расчете среднего рейтинга за день в MongoDB: {e}")
            raise
        finally:
            if client:
                client.close()
                log.info("Соединение с MongoDB закрыто.")

    # Сохранение среднего рейтинга в CSV
    @task(task_id="save_daily_average_rating_to_csv")
    def save_daily_average_rating_to_csv(daily_ratings_data: list[dict]):
        if not daily_ratings_data:
            log.warning("Нет данных по среднему рейтингу за день для сохранения в CSV.")
            return

        try:
            df = pd.DataFrame(daily_ratings_data)
            os.makedirs(OUTPUT_DIR, exist_ok=True)
            df.to_csv(FULL_DAILY_RATING_FILE_PATH, index=False)
            log.info(
                f"Результаты среднего рейтинга за день успешно сохранены в CSV-файл: {FULL_DAILY_RATING_FILE_PATH}")
        except Exception as e:
            log.error(f"Ошибка при сохранении среднего рейтинга за день в CSV: {e}")
            raise

    # Установка порядка выполнения задач

    # 1. Задачи для топ-комментариев
    top_comments_result = find_top_comments()
    save_top_comments_to_csv(top_comments_data=top_comments_result)

    # 2. Задачи для коротких комментариев
    short_comments_result = find_short_comments()
    save_short_comments_to_csv(short_comments_data=short_comments_result)

    # 3. Задачи для среднего рейтинга за день
    daily_avg_rating_result = calculate_daily_average_rating()
    save_daily_average_rating_to_csv(daily_ratings_data=daily_avg_rating_result)


# Создание экземпляра DAG
tiktok_review_analyzer_dag_func()
