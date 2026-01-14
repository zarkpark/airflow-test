"""
스케줄링과 트리거를 활용한 Airflow DAG 예제
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
}


def check_business_hours(**context):
    """
    업무 시간 체크 (9시-18시)
    """
    execution_date = context['execution_date']
    hour = execution_date.hour

    if 9 <= hour < 18:
        print(f"✅ 업무 시간입니다 (현재: {hour}시)")
        return True
    else:
        print(f"❌ 업무 시간이 아닙니다 (현재: {hour}시)")
        return False


def process_morning_tasks():
    """오전 작업"""
    print("☀️ 오전 작업을 실행합니다")
    print("- 일일 리포트 생성")
    print("- 데이터 동기화")
    return "morning_complete"


def process_afternoon_tasks():
    """오후 작업"""
    print("🌤️ 오후 작업을 실행합니다")
    print("- 데이터 분석")
    print("- 리포트 전송")
    return "afternoon_complete"


def process_evening_tasks():
    """저녁 작업"""
    print("🌙 저녁 작업을 실행합니다")
    print("- 데이터 백업")
    print("- 로그 정리")
    return "evening_complete"


# DAG 1: 시간별 실행
with DAG(
    'example_hourly_schedule',
    default_args=default_args,
    description='시간별로 실행되는 DAG',
    schedule_interval='0 * * * *',  # 매시간 0분에 실행
    catchup=False,
    tags=['example', 'schedule', 'hourly'],
) as dag_hourly:

    check_hours = PythonOperator(
        task_id='check_business_hours',
        python_callable=check_business_hours,
    )

    process_task = BashOperator(
        task_id='process_hourly_task',
        bash_command='echo "시간별 작업 실행: $(date)"',
    )

    check_hours >> process_task


# DAG 2: 시간대별 작업
with DAG(
    'example_time_based_tasks',
    default_args=default_args,
    description='시간대별로 다른 작업을 실행하는 DAG',
    schedule_interval='0 9,13,18 * * *',  # 9시, 13시, 18시에 실행
    catchup=False,
    tags=['example', 'schedule', 'time-based'],
) as dag_time_based:

    morning = PythonOperator(
        task_id='morning_tasks',
        python_callable=process_morning_tasks,
    )

    afternoon = PythonOperator(
        task_id='afternoon_tasks',
        python_callable=process_afternoon_tasks,
    )

    evening = PythonOperator(
        task_id='evening_tasks',
        python_callable=process_evening_tasks,
    )

    # 각 작업이 독립적으로 실행됨
    [morning, afternoon, evening]


# DAG 3: 주말/평일 구분
with DAG(
    'example_weekday_weekend',
    default_args=default_args,
    description='평일과 주말에 다른 작업을 실행',
    schedule_interval='0 9 * * *',  # 매일 오전 9시
    catchup=False,
    tags=['example', 'schedule', 'weekday'],
) as dag_weekday:

    def check_weekday(**context):
        """평일/주말 체크"""
        execution_date = context['execution_date']
        weekday = execution_date.weekday()  # 0=월요일, 6=일요일

        if weekday < 5:
            print(f"📅 평일입니다 (요일: {weekday})")
            return 'weekday_task'
        else:
            print(f"🎉 주말입니다 (요일: {weekday})")
            return 'weekend_task'

    check_day = PythonOperator(
        task_id='check_weekday',
        python_callable=check_weekday,
    )

    weekday_task = BashOperator(
        task_id='weekday_task',
        bash_command='echo "평일 작업 실행"',
    )

    weekend_task = BashOperator(
        task_id='weekend_task',
        bash_command='echo "주말 작업 실행"',
    )

    check_day >> [weekday_task, weekend_task]
