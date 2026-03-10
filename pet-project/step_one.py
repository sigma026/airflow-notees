from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


SOURCE_CONN_ID = "postgres_online_school_vleshchinskij"
TARGET_CONN_ID = "greenplum_vleshchinskij"


@dag(
    dag_id="vleshchinskij_load_to_staging_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["etl", "postgres", "greenplum", "raw"],
)
def load_to_staging():

    @task
    def load_users():
        src = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        gp = PostgresHook(postgres_conn_id=TARGET_CONN_ID)

        rows = src.get_records("""
            SELECT id, name, age, email, registration_date
            FROM vleshchinskij.users
        """)

        gp.run("TRUNCATE TABLE raw_airflow.users")

        if rows:
            gp.insert_rows(
                table="raw_airflow.users",
                rows=rows,
                target_fields=["id", "name", "age", "email", "registration_date"],
                commit_every=1000,
                replace=False,
            )

    @task
    def load_lessons():
        src = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        gp = PostgresHook(postgres_conn_id=TARGET_CONN_ID)

        rows = src.get_records("""
            SELECT id, course_id, title, duration_min
            FROM vleshchinskij.lessons
        """)

        gp.run("TRUNCATE TABLE raw_airflow.lessons")

        if rows:
            gp.insert_rows(
                table="raw_airflow.lessons",
                rows=rows,
                target_fields=["id", "course_id", "title", "duration_min"],
                commit_every=1000,
                replace=False,
            )

    @task
    def load_lesson_views():
        src = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        gp = PostgresHook(postgres_conn_id=TARGET_CONN_ID)

        rows = src.get_records("""
            SELECT id, user_id, lesson_id, viewed_at
            FROM vleshchinskij.lesson_views
        """)

        gp.run("TRUNCATE TABLE raw_airflow.lesson_views")

        if rows:
            gp.insert_rows(
                table="raw_airflow.lesson_views",
                rows=rows,
                target_fields=["id", "user_id", "lesson_id", "viewed_at"],
                commit_every=1000,
                replace=False,
            )

    @task
    def load_enrollments():
        src = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        gp = PostgresHook(postgres_conn_id=TARGET_CONN_ID)

        rows = src.get_records("""
            SELECT id, user_id, course_id, enrolled_at
            FROM vleshchinskij.enrollments
        """)

        gp.run("TRUNCATE TABLE raw_airflow.enrollments")

        if rows:
            gp.insert_rows(
                table="raw_airflow.enrollments",
                rows=rows,
                target_fields=["id", "user_id", "course_id", "enrolled_at"],
                commit_every=1000,
                replace=False,
            )

    @task
    def load_courses():
        src = PostgresHook(postgres_conn_id=SOURCE_CONN_ID)
        gp = PostgresHook(postgres_conn_id=TARGET_CONN_ID)

        rows = src.get_records("""
            SELECT id, title, category, created_at
            FROM vleshchinskij.courses
        """)

        gp.run("TRUNCATE TABLE raw_airflow.courses")

        if rows:
            gp.insert_rows(
                table="raw_airflow.courses",
                rows=rows,
                target_fields=["id", "title", "category", "created_at"],
                commit_every=1000,
                replace=False,
            )

    load_users()
    load_lessons()
    load_lesson_views()
    load_enrollments()
    load_courses()


load_to_staging_dag = load_to_staging()
