"""
TaskFlow API를 사용한 현대적인 Airflow DAG 예제
"""
from datetime import datetime, timedelta
from airflow.decorators import dag, task


@dag(
    dag_id='example_taskflow_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['example', 'taskflow'],
    description='TaskFlow API를 사용한 데이터 파이프라인 예제',
)
def example_taskflow_pipeline():
    """
    TaskFlow API를 사용한 간단한 ETL 파이프라인
    Extract -> Transform -> Load 과정을 시연
    """

    @task
    def extract():
        """
        데이터 추출 (Extract)
        실제로는 API, 데이터베이스 등에서 데이터를 가져옴
        """
        data = {
            'users': [
                {'id': 1, 'name': 'Alice', 'age': 30},
                {'id': 2, 'name': 'Bob', 'age': 25},
                {'id': 3, 'name': 'Charlie', 'age': 35},
            ]
        }
        print(f"추출된 데이터: {len(data['users'])}명의 사용자")
        return data

    @task
    def transform(data: dict):
        """
        데이터 변환 (Transform)
        데이터 정제, 필터링, 변환 등을 수행
        """
        # 30세 이상 사용자만 필터링
        filtered_users = [
            user for user in data['users']
            if user['age'] >= 30
        ]

        # 이름을 대문자로 변환
        transformed_data = [
            {
                'id': user['id'],
                'name': user['name'].upper(),
                'age': user['age'],
                'age_category': '중년' if user['age'] >= 30 else '청년'
            }
            for user in filtered_users
        ]

        print(f"변환된 데이터: {len(transformed_data)}명의 사용자")
        return transformed_data

    @task
    def load(data: list):
        """
        데이터 적재 (Load)
        실제로는 데이터베이스, 파일 시스템 등에 저장
        """
        print("데이터 저장 중...")
        for user in data:
            print(f"저장: {user}")
        print(f"총 {len(data)}명의 사용자 데이터 저장 완료")
        return len(data)

    @task
    def send_notification(count: int):
        """
        처리 완료 알림
        """
        message = f"ETL 파이프라인 완료! {count}명의 데이터 처리됨"
        print(f"📧 알림: {message}")
        return message

    # Task 실행 순서 정의
    extracted_data = extract()
    transformed_data = transform(extracted_data)
    loaded_count = load(transformed_data)
    send_notification(loaded_count)


# DAG 인스턴스 생성
dag_instance = example_taskflow_pipeline()
