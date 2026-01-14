"""
간단한 Airflow DAG 예제
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# 기본 인자 설정
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def print_hello():
    """간단한 Hello World 출력"""
    print("Hello from Airflow!")
    return "Hello World"


def print_date():
    """현재 날짜 출력"""
    from datetime import datetime
    current_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"Current date and time: {current_date}")
    return current_date


# DAG 정의
with DAG(
    'example_simple_dag',
    default_args=default_args,
    description='간단한 Airflow DAG 학습 예제',
    schedule_interval=timedelta(days=1),  # 매일 실행
    catchup=False,  # 과거 실행 건너뛰기
    tags=['example', 'beginner'],
) as dag:

    # Task 1: Bash 명령 실행
    task_bash = BashOperator(
        task_id='print_bash_hello',
        bash_command='echo "Hello from Bash!"',
    )

    # Task 2: Python 함수 실행
    task_hello = PythonOperator(
        task_id='print_hello',
        python_callable=print_hello,
    )

    # Task 3: Python 함수 실행
    task_date = PythonOperator(
        task_id='print_date',
        python_callable=print_date,
    )

    # Task 4: 마지막 Bash 명령
    task_finish = BashOperator(
        task_id='finish',
        bash_command='echo "DAG 실행 완료!"',
    )

    # Task 의존성 정의
    # task_bash가 먼저 실행되고, 그 다음 task_hello와 task_date가 병렬로 실행
    # 마지막으로 task_finish 실행
    task_bash >> [task_hello, task_date] >> task_finish
