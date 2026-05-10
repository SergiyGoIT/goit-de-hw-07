# goit-de-hw-07

## Apache Airflow Homework

Домашнє завдання до теми Apache Airflow.

## Опис проєкту

У цьому проєкті реалізовано DAG для Apache Airflow з використанням PythonOperator, BranchPythonOperator, PythonSensor та MySQL.

## Логіка DAG

1. Створення таблиці medal_counts.
2. Випадковий вибір медалі: Bronze, Silver або Gold.
3. Розгалуження DAG залежно від обраної медалі.
4. Підрахунок кількості записів у таблиці athlete_event_results.
5. Запис результату у таблицю medal_counts.
6. Затримка виконання через time.sleep().
7. Sensor перевіряє, що останній запис у таблиці не старший за 30 секунд.

## Структура проєкту

goit-de-hw-07/
airflow/
dags/
olympic_medals_dag.py
test_dag.py
screenshots/
README.md
.gitignore

## Використані технології

Python 3.12
Apache Airflow 2.10.5
MySQL 8
VS Code
Git

## Демонстрація failed sensor

Для демонстрації failed sensor тимчасово було використано:

time.sleep(35)

Через це sensor визначав, що запис старший за 30 секунд, і переходив у статус failed.

У фінальній версії DAG повернуто робочу затримку:

time.sleep(5)

## Screenshots

У папці screenshots містяться скріншоти:

1. Успішне виконання DAG.
2. Failed sensor при затримці більше 30 секунд.
3. Дані у таблиці medal_counts.
4. Airflow connection mysql_olympic.
5. Логи task check_recent_record.