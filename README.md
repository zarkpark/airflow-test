# Airflow 학습 프로젝트

Apache Airflow를 학습하기 위한 로컬 개발 환경입니다.

## 📋 목차

- [프로젝트 구조](#프로젝트-구조)
- [사전 요구사항](#사전-요구사항)
- [설치 및 실행](#설치-및-실행)
- [Airflow UI 접속](#airflow-ui-접속)
- [샘플 DAG 설명](#샘플-dag-설명)
- [유용한 명령어](#유용한-명령어)
- [문제 해결](#문제-해결)

## 📁 프로젝트 구조

```
airflow-test/
├── dags/                           # DAG 파일들
│   ├── example_simple_dag.py       # 기본 DAG 예제
│   ├── example_taskflow_dag.py     # TaskFlow API 예제
│   └── example_schedule_dag.py     # 스케줄링 예제
├── logs/                           # Airflow 실행 로그
├── plugins/                        # 커스텀 플러그인
├── config/                         # 설정 파일
├── docker-compose.yml              # Docker Compose 설정
├── requirements.txt                # Python 패키지 목록
├── .env                           # 환경 변수
└── README.md                      # 이 파일
```

## 🔧 사전 요구사항

로컬 환경에 다음이 설치되어 있어야 합니다:

- **Docker**: 20.10 이상
- **Docker Compose**: 2.0 이상

설치 확인:
```bash
docker --version
docker-compose --version
```

## 🚀 설치 및 실행

### 1. AIRFLOW_UID 설정 (macOS/Linux만 해당)

```bash
echo -e "AIRFLOW_UID=$(id -u)" >> .env
```

### 2. Airflow 초기화 및 실행

```bash
# Airflow 초기화 (최초 1회만 실행)
docker-compose up airflow-init

# Airflow 서비스 시작
docker-compose up -d
```

### 3. 실행 상태 확인

```bash
docker-compose ps
```

모든 서비스가 `healthy` 또는 `running` 상태여야 합니다.

## 🌐 Airflow UI 접속

브라우저에서 다음 주소로 접속:

```
http://localhost:8080
```

**기본 로그인 정보:**
- Username: `airflow`
- Password: `airflow`

## 📚 샘플 DAG 설명

### 1. `example_simple_dag`
**목적:** Airflow의 기본 개념 학습

**특징:**
- BashOperator와 PythonOperator 사용
- Task 의존성 설정 (`>>` 연산자)
- 병렬 실행 예제

**학습 포인트:**
- DAG 정의 방법
- Task 생성 및 연결
- 기본 Operator 사용법

### 2. `example_taskflow_dag`
**목적:** 현대적인 TaskFlow API 학습

**특징:**
- `@dag`, `@task` 데코레이터 사용
- Task 간 데이터 전달 (XCom 자동 처리)
- ETL 파이프라인 예제

**학습 포인트:**
- TaskFlow API 사용법
- 함수형 프로그래밍 스타일
- 데이터 파이프라인 구성

### 3. `example_schedule_dag`
**목적:** 스케줄링과 시간 기반 작업 학습

**특징:**
- 다양한 스케줄 표현식 (`cron`, `@daily`, 등)
- 실행 시간에 따른 조건부 로직
- 여러 개의 독립적인 DAG 예제

**학습 포인트:**
- Cron 표현식 사용
- 실행 컨텍스트 활용
- 시간대별 작업 분리

## 🛠️ 유용한 명령어

### Airflow 관리

```bash
# 서비스 시작
docker-compose up -d

# 서비스 중지
docker-compose down

# 로그 확인
docker-compose logs -f

# 특정 서비스 로그만 확인
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-webserver

# 모든 데이터 삭제 후 재시작 (주의!)
docker-compose down -v
```

### Airflow CLI 사용

```bash
# DAG 목록 확인
docker-compose exec airflow-webserver airflow dags list

# 특정 DAG 테스트 실행
docker-compose exec airflow-webserver airflow dags test example_simple_dag 2024-01-01

# Task 테스트 실행
docker-compose exec airflow-webserver airflow tasks test example_simple_dag print_hello 2024-01-01

# DAG 일시 중지/재개
docker-compose exec airflow-webserver airflow dags pause example_simple_dag
docker-compose exec airflow-webserver airflow dags unpause example_simple_dag
```

### 데이터베이스 접속

```bash
# PostgreSQL에 직접 접속
docker-compose exec postgres psql -U airflow
```

## 📖 Airflow 기본 개념

### DAG (Directed Acyclic Graph)
- 작업(Task)들의 모음과 실행 순서를 정의
- 순환 구조가 없는 방향성 그래프

### Operator
- 개별 작업을 정의하는 템플릿
- 종류: PythonOperator, BashOperator, EmailOperator 등

### Task
- Operator의 인스턴스
- DAG 내에서 실제로 실행되는 작업 단위

### Schedule Interval
- DAG이 실행되는 주기
- Cron 표현식 또는 사전 정의된 간격 사용

### XCom (Cross-Communication)
- Task 간 데이터 공유를 위한 메커니즘

## 🎓 학습 순서 추천

1. **기초 학습**
   - `example_simple_dag` 실행 및 분석
   - UI에서 Task 실행 과정 관찰
   - 로그 확인 연습

2. **중급 학습**
   - `example_taskflow_dag`로 현대적인 패턴 학습
   - Task 간 데이터 전달 이해
   - 에러 처리 및 재시도 테스트

3. **고급 학습**
   - `example_schedule_dag`로 스케줄링 마스터
   - 커스텀 Operator 작성
   - 센서(Sensor)와 트리거 활용

## 🐛 문제 해결

### 서비스가 시작되지 않을 때

```bash
# 로그 확인
docker-compose logs

# 모든 컨테이너 중지 및 재시작
docker-compose down
docker-compose up -d
```

### Permission 에러 발생 시

```bash
# macOS/Linux
sudo chmod -R 777 logs dags plugins

# 또는 AIRFLOW_UID 재설정
echo -e "AIRFLOW_UID=$(id -u)" > .env
docker-compose down -v
docker-compose up airflow-init
docker-compose up -d
```

### DAG이 UI에 표시되지 않을 때

1. DAG 파일의 Python 문법 확인
2. 로그에서 에러 메시지 확인: `docker-compose logs airflow-scheduler`
3. DAG 파일이 `dags/` 디렉토리에 있는지 확인
4. Scheduler 재시작: `docker-compose restart airflow-scheduler`

### 포트 충돌 시

`.env` 파일 또는 `docker-compose.yml`에서 포트 변경:
```yaml
ports:
  - "8081:8080"  # 8080 대신 8081 사용
```

## 📚 추가 학습 자료

- [Apache Airflow 공식 문서](https://airflow.apache.org/docs/)
- [Airflow Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)
- [TaskFlow API 가이드](https://airflow.apache.org/docs/apache-airflow/stable/tutorial_taskflow_api.html)
- [Best Practices](https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html)

## 🎯 다음 단계

1. 샘플 DAG들을 실행하고 동작 확인
2. 간단한 데이터 처리 파이프라인 직접 작성
3. 외부 API 연동 DAG 작성
4. 데이터베이스 연동 DAG 작성
5. 센서와 트리거 활용

## 💡 팁

- DAG 파일 수정 후 자동으로 반영됨 (약 30초 소요)
- Grid View에서 Task 실행 상태 시각적으로 확인 가능
- 각 Task의 로그는 UI에서 직접 확인 가능
- 실패한 Task는 UI에서 수동으로 재실행 가능

---

**Happy Learning! 🚀**
