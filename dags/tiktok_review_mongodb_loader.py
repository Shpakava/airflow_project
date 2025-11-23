from __future__ import annotations

import datetime
import logging
import pandas as pd
import os
from pymongo import MongoClient
from airflow.decorators import dag, task

# --- Конфигурация ---
OUTPUT_DIR = "/opt/airflow/data/output"
PROCESSED_FILE_NAME = "processed_tiktok_reviews.csv"
FULL_PROCESSED_FILE_PATH = os.path.join(OUTPUT_DIR, PROCESSED_FILE_NAME)

# Получение параметров MongoDB из переменных окружения
MONGO_HOST = os.environ.get('MONGO_HOST', 'mongodb')
MONGO_USERNAME = os.environ.get('MONGO_INITDB_ROOT_USERNAME')
MONGO_PASSWORD = os.environ.get('MONGO_INITDB_ROOT_PASSWORD')
MONGO_PORT = os.environ.get('MONGO_PORT', '27017')
MONGO_DB = os.environ.get('MONGO_DB', 'data_warehouse')
MONGO_COLLECTION = os.environ.get('MONGO_COLLECTION', 'processed_data')

# Формирование URI подключения к MongoDB
if MONGO_USERNAME and MONGO_PASSWORD:
    MONGO_URI = f"mongodb://{MONGO_USERNAME}:{MONGO_PASSWORD}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}?authSource=admin"
else:
    MONGO_URI = f"mongodb://{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}"

log = logging.getLogger(__name__)


@dag(
    dag_id="tiktok_review_mongodb_loader",
    schedule=None,
    start_date=datetime.datetime(2025, 11, 23),
    catchup=False,
    tags=["tiktok", "reviews", "mongodb"],
)
def tiktok_review_mongodb_loader_dag():
    @task(task_id="load_processed_data")
    def load_processed_data(processed_file_path: str) -> pd.DataFrame:
        """Загрузка обработанных данных из локальной папки."""
        log.info(f"Попытка загрузки данных из {processed_file_path}")
        try:
            df = pd.read_csv(processed_file_path)
            log.info(f"Данные успешно загружены из {processed_file_path}. Найдено {len(df)} строк.")
            return df
        except FileNotFoundError:
            log.error(f"Файл не найден по пути: {processed_file_path}")
            raise
        except Exception as e:
            log.error(f"Ошибка при загрузке обработанных данных: {e}")
            raise

    @task(task_id="load_to_mongodb")
    def load_to_mongodb(df: pd.DataFrame):
        """Загрузка DataFrame в MongoDB, используя прямое подключение pymongo."""

        client = None
        try:
            log.info(
                f"Попытка подключения к MongoDB по URI: {MONGO_URI} в базу '{MONGO_DB}' и коллекцию '{MONGO_COLLECTION}'")
            client = MongoClient(MONGO_URI)

            db = client.get_default_database()
            collection = db[MONGO_COLLECTION]

            log.info(f"Успешное подключение к MongoDB. База: '{db.name}', Коллекция: '{collection.name}'")

        except Exception as e:
            log.error(f"Ошибка подключения к MongoDB или получения коллекции: {e}")
            raise

        data = df.to_dict(orient="records")

        if data:
            try:
                result = collection.insert_many(data)
                log.info(f"Успешно загружено {len(data)} документов в MongoDB. Вставленные ID: {result.inserted_ids}")
            except Exception as e:
                log.error(f"Ошибка при вставке данных в MongoDB: {e}")
                raise
        else:
            log.warning("Нет данных для загрузки в MongoDB.")


    processed_data_task = load_processed_data(processed_file_path=FULL_PROCESSED_FILE_PATH)

    load_to_mongodb_task = load_to_mongodb(df=processed_data_task)

# Создание экземпляра DAG
tiktok_review_mongodb_loader_dag()
