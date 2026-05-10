import random
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.python import PythonSensor
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.utils.trigger_rule import TriggerRule


MYSQL_CONN_ID = "mysql_olympic"
RESULT_TABLE = "olympic_dataset.medal_counts"


def create_table():
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)
    sql = f"""
    CREATE TABLE IF NOT EXISTS {RESULT_TABLE} (
        id INT AUTO_INCREMENT PRIMARY KEY,
        medal_type VARCHAR(20),
        count INT,
        created_at DATETIME
    );
    """
    hook.run(sql)


def choose_medal():
    medal = random.choice(["Bronze", "Silver", "Gold"])
    print(f"Selected medal: {medal}")
    return f"count_{medal.lower()}_medals"


def count_and_insert_medals(medal_type):
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)

    count_sql = """
    SELECT COUNT(*)
    FROM olympic_dataset.athlete_event_results
    WHERE medal = %s;
    """

    result = hook.get_first(count_sql, parameters=(medal_type,))
    medal_count = result[0]

    insert_sql = f"""
    INSERT INTO {RESULT_TABLE} (medal_type, count, created_at)
    VALUES (%s, %s, NOW());
    """

    hook.run(insert_sql, parameters=(medal_type, medal_count))
    print(f"Inserted {medal_type}: {medal_count}")


def delay_task():
    time.sleep(5)


def check_latest_record():
    hook = MySqlHook(mysql_conn_id=MYSQL_CONN_ID)

    sql = f"""
    SELECT created_at
    FROM {RESULT_TABLE}
    ORDER BY created_at DESC
    LIMIT 1;
    """

    result = hook.get_first(sql)

    if not result or not result[0]:
        print("No records found.")
        return False

    latest_created_at = result[0]
    current_time = datetime.now()
    age = current_time - latest_created_at

    print(f"Latest record created_at: {latest_created_at}")
    print(f"Current time: {current_time}")
    print(f"Record age: {age.total_seconds()} seconds")

    return age <= timedelta(seconds=30)


default_args = {
    "owner": "sergiy",
    "retries": 0,
}

with DAG(
    dag_id="olympic_medals_branching_dag",
    default_args=default_args,
    description="GoIT HW7 Apache Airflow DAG with MySQL, branching, delay and sensor",
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["goit", "hw7", "airflow", "mysql"],
) as dag:

    create_medal_table = PythonOperator(
        task_id="create_medal_table",
        python_callable=create_table,
    )

    choose_random_medal = BranchPythonOperator(
        task_id="choose_random_medal",
        python_callable=choose_medal,
    )

    count_bronze_medals = PythonOperator(
        task_id="count_bronze_medals",
        python_callable=count_and_insert_medals,
        op_kwargs={"medal_type": "Bronze"},
    )

    count_silver_medals = PythonOperator(
        task_id="count_silver_medals",
        python_callable=count_and_insert_medals,
        op_kwargs={"medal_type": "Silver"},
    )

    count_gold_medals = PythonOperator(
        task_id="count_gold_medals",
        python_callable=count_and_insert_medals,
        op_kwargs={"medal_type": "Gold"},
    )

    delay_next_task = PythonOperator(
        task_id="delay_next_task",
        python_callable=delay_task,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    check_recent_record = PythonSensor(
        task_id="check_recent_record",
        python_callable=check_latest_record,
        poke_interval=5,
        timeout=20,
        mode="poke",
    )

    create_medal_table >> choose_random_medal

    choose_random_medal >> [
        count_bronze_medals,
        count_silver_medals,
        count_gold_medals,
    ]

    [
        count_bronze_medals,
        count_silver_medals,
        count_gold_medals,
    ] >> delay_next_task >> check_recent_record
