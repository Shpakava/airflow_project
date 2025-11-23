from __future__ import annotations

import datetime
import logging
import re
import pandas as pd
import os

from airflow.decorators import task
from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator
from airflow.utils.task_group import TaskGroup

# --- Конфигурация ---
INPUT_DIR = "/opt/airflow/data/input"
OUTPUT_DIR = "/opt/airflow/data/output" # Директория для вывода
FILE_TO_WATCH = "tiktok_google_play_reviews.csv"
PROCESSED_FILE_NAME = "processed_tiktok_reviews.csv"
FULL_INPUT_FILE_PATH = os.path.join(INPUT_DIR, FILE_TO_WATCH)
FULL_OUTPUT_FILE_PATH = os.path.join(OUTPUT_DIR, PROCESSED_FILE_NAME)

def choose_branch(file_path):
    """
    Определение, к какой задаче ветвиться в зависимости от того, пуст ли файл.
    """
    try:
        df = pd.read_csv(file_path)
        if df.empty:
            return "file_empty"
        else:
            return "process_data_group_start"
    except FileNotFoundError:
        logging.error(f"File not found: {file_path}")
        return "file_empty"
    except Exception as e:
        logging.error(f"Error reading file: {file_path}")
        return "file_empty"

with DAG(
        dag_id="tiktok_review_processing_dag",
        schedule=None,
        start_date=datetime.datetime(2025, 11, 23),
        catchup=False,
        tags=["tiktok", "reviews", "data_aware"],
) as dag:
    file_path = FULL_INPUT_FILE_PATH

    branch_task = BranchPythonOperator(
        task_id="branch_file_empty",
        python_callable=choose_branch,
        op_kwargs={"file_path": file_path},
    )

    file_empty_task = BashOperator(
        task_id="file_empty",
        bash_command="echo 'Файл пуст, пропуск обработки.'",
    )

    with TaskGroup("process_data_group") as process_data_group:
        @task(task_id="load_data")
        def load_data(file_path: str) -> pd.DataFrame:
            """Загружает CSV-файл в Pandas DataFrame."""
            df = pd.read_csv(file_path)
            return df

        @task(task_id="replace_nulls")
        def replace_nulls(df: pd.DataFrame) -> pd.DataFrame:
            """Заменяет значения null на '-'."""
            return df.fillna("-")


        @task(task_id="sort_by_date")
        def sort_by_date(df: pd.DataFrame) -> pd.DataFrame:
            """Сортирует DataFrame по дате создания."""
            df['at'] = pd.to_datetime(df['at'])
            return df.sort_values(by="at")


        @task(task_id="clean_content")
        def clean_content(df: pd.DataFrame) -> pd.DataFrame:
            """Удаляет нежелательные символы из столбца content."""

            def clean_text(text):
                if isinstance(text, str):
                    text = re.sub(r"[^\w\s.,?!;:'\"()-]", "", text)
                    return text
                else:
                    return str(text)

            df["content"] = df["content"].apply(clean_text)
            return df


        @task(task_id="save_processed_data")
        def save_processed_data(df: pd.DataFrame, output_file_path: str):
            """Сохраняет обработанный DataFrame в CSV-файл в локальную папку."""
            os.makedirs(os.path.dirname(output_file_path), exist_ok=True)
            df.to_csv(output_file_path, index=False)
            logging.info(f"Обработанные данные сохранены в {output_file_path}")


        # Определение зависимостей задач внутри TaskGroup
        loaded_data = load_data(file_path=file_path)
        nulls_replaced = replace_nulls(df=loaded_data)
        sorted_data = sort_by_date(df=nulls_replaced)
        cleaned_data = clean_content(df=sorted_data)
        # Передача пути для сохранения
        save_processed_data(df=cleaned_data, output_file_path=FULL_OUTPUT_FILE_PATH)

        # Определение задачи, которая будет запускать TaskGroup
    process_data_group_start = task(task_id="process_data_group_start")(lambda: True)()

    # Определение структуры DAG
    branch_task >> [file_empty_task, process_data_group_start]
    process_data_group_start >> process_data_group