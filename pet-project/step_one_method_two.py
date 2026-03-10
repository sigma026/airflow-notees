from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


SOURCE_CONN_ID = "postgres_online_school_vleshchinskij"
TARGET_CONN_ID = "greenplum_vleshchinskij"

TABLES = {
    "users": ["id", "name", "age", "email", "registration_date"],
    "lessons": ["id", "course_id", "title", "duration_min"],
    "lesson_views": ["id", "user_id", "lesson_id", "viewed_id"],
    "enrollments": ["id", "user_id", "course_id", "enrolled_at"],
    "courses": ["id", "title", "category", "created_at"],
}


@dag(
    dag_id="load_to_staging_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "postgres", "greenplum", "raw"],
)
def load_to_staging():

    @task
    def load_table(table_name: str, columns: list):
        src = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        gp = PostgresHook(postgres_conn_id=TARGET_CONN_ID)

        column_str = ", ".join(columns)

        rows = src.get_records(f"""
            SELECT {column_str}
            FROM vleshchinskij.{table_name}
        """)

        gp.run(f"TRUNCATE TABLE raw_airflow.{table_name}")

        if rows:
            gp.insert_rows(
                table=f"raw_airflow.{table_name}",
                rows=rows,
                target_fields=columns,
                commit_every=1000,
                replace=False,
            )

    for table_name, columns in TABLES.items():
        load_table.override(task_id=f"load_{table_name}")(table_name, columns)


load_to_staging_dag = load_to_staging()
