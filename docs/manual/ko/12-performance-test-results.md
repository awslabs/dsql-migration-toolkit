# 부록: 성능 테스트 결과

[사용자 매뉴얼](README.md) › 부록: 성능 테스트 결과

_언어: [English](../en/12-performance-test-results.md) | **한국어** | [日本語](../ja/12-performance-test-results.md)_

이 부록은 Full Load와 CDC의 속도를 측정한 결과와, 실행마다 무엇이 속도를 제한했는지 보여 줍니다. 마이그레이션
시간을 추정하는 데 쓰되, **보장된 수치로 여기지는 마세요**. 소스, 스키마, 하드웨어, Aurora DSQL 클러스터에 따라
결과가 달라집니다.

Full Load 실행은 2026년 10월에, CDC 실행은 2026년 7월에 당시의 싱크 플러그인으로 측정했습니다. 둘 다 Aurora DSQL의
2026년 11월 스토리지 업그레이드 이전입니다. 도구는 소스와 같은 VPC에서 Amazon ECS와 AWS Fargate로 실행했습니다.

이 부록에 나오는 설정을 바꾸는 방법은 [§7.2](07-performance-and-tuning.md#72-병렬수-튜닝)에 있습니다.

**이 페이지의 내용**

- [한눈에 보기](#한눈에-보기)
- [Full Load](#full-load)
- [CDC 처리량](#cdc-처리량)
- [측정 재현](#측정-재현)

## 한눈에 보기

*전체*는 실행 전체의 평균 속도입니다. *안정 구간*은 느린 시작과 끝을 뺀 속도입니다.

| 16 vCPU에서 실행한 Full Load | 소스 | 전체 | 안정 구간 |
|---|---|---|---|
| 2,000만 행 테이블 16개 | PostgreSQL | ~336,000 rows/s | ~600,000 rows/s |
| 2,000만 행 테이블 16개 | MySQL | ~193,000 rows/s | ~226,000 rows/s |
| 1억 5,000만 행 테이블 하나 | PostgreSQL | ~205,000 rows/s | ~280,000 rows/s |
| 1억 5,000만 행 테이블 하나, 세션 하나로 읽기(기본값) | MySQL | 측정하지 않음 | ~55,500 rows/s |
| 1억 5,000만 행 테이블 하나, Full load + CDC, *Reader shards per large table* 16 | MySQL | ~164,000 rows/s | ~226,000 rows/s |

| CDC, MySQL 소스 | 속도 |
|---|---|
| *Sink compute (MCU)* 4(기본값) | ~21,000 rows/s |
| *Sink compute (MCU)* 8 | ~26,000 rows/s |

## Full Load

### 테스트 구성

| 항목 | 값 |
|---|---|
| 태스크 | ECS Fargate, 16 vCPU, 메모리 120 GB |
| 소스 | Aurora MySQL과 Aurora PostgreSQL, `db.r8g.16xlarge` |
| 타깃 | `ap-northeast-2`의 Aurora DSQL |
| *Tables in parallel* | 16 |
| *Reader shards per large table* | 자동. 다르게 설정한 실행에는 따로 적었습니다. |
| *Batches per table*과 *Rows per batch* | 기본값인 8과 2000 |

### 걸린 시간과 제한 요인

| 실행 | 행 수 | 시간 | 제한 요인 |
|---|---|---|---|
| PostgreSQL, 테이블 16개 | 3억 2,000만 | 15분 53초 | Aurora DSQL. 태스크는 코어를 약 3.5개 썼습니다. |
| PostgreSQL, 테이블 하나를 키 범위 32개로 나누어 프로세스 16개로 읽기 | 1억 5,000만 | 12분 12초 | Aurora DSQL |
| MySQL, 테이블 16개 | 3억 2,000만 | 27분 | 태스크의 CPU. vCPU 16개를 모두 썼습니다. |
| MySQL, 테이블 하나, Full load only, 세션 하나로 읽기 | 1억 5,000만 중 7,500만 | 25분에 중단 | CPU 코어 하나 |
| MySQL, 테이블 하나, Full load + CDC, 부분 16개로 나누어 읽기 | 1억 5,000만 | 15분 12초 | 태스크의 CPU. Aurora DSQL이 이전 복사본을 삭제하는 작업도 아직 진행 중이었습니다. |

### 결과를 활용하는 방법

- **여러 테이블을 동시에 적재하세요.** MySQL 행을 읽고 변환하는 데는 테이블이나 부분마다 CPU 코어가 약 하나씩
  필요합니다. *Tables in parallel*을 태스크의 vCPU 수(최대 16)에 맞추세요. PostgreSQL은 값을 그대로 복사하므로
  CPU를 덜 씁니다.
- **큰 테이블은 도구가 나누게 두세요.** 기본 키의 첫 컬럼이 정수이면 기본 설정에서 도구가 테이블을 나눕니다.
  Aurora DSQL이 키 범위 하나를 쓰는 속도는 동시에 쓰는 배치 수와 관계없이 약 20,000 rows/s였습니다. 이 값은
  2026년 11월 스토리지 업그레이드 이전인 2026년 10월에 측정했습니다. AWS에 따르면 이 업그레이드는 쓰기 처리량을
  높이며, 기본 키가 항상 증가하는 테이블에서 효과가 가장 큽니다.
- **거대한 MySQL 테이블 하나는 부분으로 나누어 읽으세요.** 기본 설정에서는 세션 하나가 테이블을 읽으므로 코어
  하나의 속도를 넘지 못합니다. **Full load + CDC**를 쓰고 시작 지점이 binlog 위치라면, *Reader shards per large
  table*을 설정해 여러 코어로 읽을 수 있습니다. 이때 복사본은 CDC가 변경을 재생한 뒤에야
  일관됩니다([§3.8](03-full-load.md#38-병렬-적재)).
- **처음 1분의 속도로 판단하지 마세요.** Aurora DSQL은 새 테이블을 파티션 하나로 시작하고, 테이블이 커지면
  파티션을 나눕니다.
- **실행마다 속도가 다를 수 있습니다.** 같은 MySQL 적재가 Fargate 호스트에 따라 최대 약 1.8배까지 차이 났습니다.
- **이전 복사본 때문에 다음 적재가 느려질 수 있습니다.** 7,500만 행 테이블을 삭제한 뒤 Aurora DSQL은 한 시간 넘게
  백그라운드에서 삭제 작업을 계속했습니다.

다음 표는 1억 5,000만 행 테이블을 여러 키 범위로 나누었을 때, 키 범위 하나로 적재할 때보다 얼마나 빨라졌는지 보여
줍니다.

| 소스 | 키 범위 하나와 비교한 속도 |
|---|---|
| PostgreSQL | 전체 기준 약 10배 |
| MySQL, 부분으로 나누어 읽기 | 전체 기준 약 8배 |
| MySQL, 세션 하나로 읽기 | 안정 구간 기준 2.8배 |

## CDC 처리량

CDC에서는 소스 커넥터가 변경을 Amazon MSK로 보내고, 싱크 커넥터가 이를 읽어 Aurora DSQL에 씁니다.

### 테스트 구성

| 항목 | 값 |
|---|---|
| 소스 커넥터 | MSK Connect의 Debezium for MySQL, 4 MCU |
| 싱크 커넥터 | 4 MCU 또는 8 MCU, 태스크 4개에서 8개 |
| 워크로드 | ECS 태스크 4개가 소스 테이블 하나에 합계 약 20,000 rows/s로 insert |
| 측정 방법 | CloudWatch의 MSK Connect 지표. Aurora DSQL의 행 수와 비교해 확인했습니다. |

지금은 도구가 소스 커넥터를 2 MCU로 배포합니다.

### 결과

| *Sink compute (MCU)* | 속도 | 싱크 CPU |
|---|---|---|
| 4 | ~21,000 rows/s | 약 80% |
| 8 | ~26,000 rows/s | 약 34% |

- **싱크의 CPU 사용률이 높으면 *Sink compute (MCU)* 값을 올리세요.** 소스 커넥터는 CPU에 여유가
  있었습니다([§7.2](07-performance-and-tuning.md#싱크-컴퓨트)).
- **그다음에는 소스가 한계입니다.** 리더 하나가 binlog를 읽습니다. vCPU가 2개인 소스는 CPU 사용률이 93%였고,
  인스턴스를 키우기 전까지 CDC 속도를 제한했습니다. 소스 커넥터 자체는 약 31,000 records/s까지 처리했습니다.
- **Aurora DSQL을 원인으로 보기 전에 쓰기 충돌부터 확인하세요.** 이 실행들에서 `OccConflicts` 지표는 계속
  0이었습니다.
- **소스가 재시작되어도 할 일은 없습니다.** CDC는 binlog의 마지막 위치에서 누락 없이 이어서
  진행했습니다([§7.2](07-performance-and-tuning.md#소스가-재시작될-때)).

## 측정 재현

[`deploy/run_measure_on_fargate.sh`](../../../deploy/run_measure_on_fargate.sh)는 MySQL 소스의 Full Load를
측정합니다. 배포된 앱의 네트워크 설정을 그대로 써서 일회성 Fargate 태스크를 시작합니다.

> [!WARNING]
> 측정하면 타깃 테이블을 삭제하고 다시 만듭니다. **프로덕션이 아닌 타깃에서만** 실행하세요.

### 시작하기 전에

- **테이블을 등록하세요.** 스크립트는 `scripts/_e2e_tables.py`에 있는 스키마만 받습니다. 이 파일에 스키마, 테이블,
  기본 키를 추가하세요.
- **이미지를 빌드하세요.** 바꾼 파일이 이미지에 들어 있어야
  합니다([`deploy/build_in_codebuild.sh`](../../../deploy/build_in_codebuild.sh)).
- **테스트용 태스크 정의를 등록하세요.** 앱의 태스크 정의를 복사해 두 가지를 바꿉니다. 이미지를 방금 빌드한 것으로
  바꾸고, 컨테이너의 `entryPoint`를 `["/bin/sh","-c"]`로 설정합니다. `entryPoint`를 바꾸지 않으면 태스크가 측정을
  실행하지 못합니다. 이 리비전은 앱의 서비스에 배포하지 마세요. 위의 실행을 똑같이 재현하려면 태스크에 16 vCPU와
  메모리 120 GB도 지정하세요.
- **소스의 사용자 이름과 비밀번호를 AWS Secrets Manager에 저장하세요.** `username`과 `password`가 있는 JSON
  형식입니다. 앱의 태스크 역할은 이름이 `mysql-dsql-migrator/cdc/*`인 시크릿을 읽을 수 있습니다. 스택의
  `SourceSecretArn`도 읽을 수 있으며, `DB_SECRET_ID`를 생략하면 스크립트가 이 시크릿을 씁니다.

### Full Load 측정하기

**Fargate에서 Full Load를 측정하려면**

1. Aurora DSQL에서 테이블의 이전 복사본을 삭제합니다. `sys.jobs`에 제출되었거나 처리 중인 작업이 없을 때까지
   기다립니다.
2. 스크립트를 실행합니다.

   ```bash
   AWS_REGION=<region> APP_STACK=<app-stack> TASK_DEF=<test-task-definition> \
   DB_HOST=<source-host> DB_PORT=3306 DB_SECRET_ID=<secret-arn> \
   TARGET_ENDPOINT=<dsql-cluster-endpoint> \
   MEASURE_SCHEMA=<schema> MEASURE_TABLES="<table> <table>" \
   TABLE_PARALLELISM=16 VARIANTS=auto \
   deploy/run_measure_on_fargate.sh
   ```

   `VARIANTS=auto`는 기본 설정을 측정합니다. `VARIANTS=shard16`은 큰 테이블을 각각 키 범위 16개로 나누어 읽습니다.
3. `perf-runs/auto-in-vpc.json`의 리포트를 읽습니다. 테이블별 속도와 시간에 따른 속도, 재시도 횟수, 쓰기 시간,
   인덱스 빌드가 끝난 시각이 나옵니다.

스크립트는 태스크에서 [`scripts/measure_performance.py`](../../../scripts/measure_performance.py)를 실행합니다.
스크립트가 다루지 않는 경우에는 같은 연결 변수를 설정하고 `measure_performance.py full-load --yes`를 직접
실행하세요. 경우에 따라 다음을 추가합니다.

| 경우 | 추가할 것 |
|---|---|
| PostgreSQL 소스 | 환경 변수 `PERF_SOURCE_ENGINE=postgres`와 `DB_NAME=<database>` |
| Full load + CDC에서 MySQL 테이블을 부분으로 나누어 읽기 | `--cdc-mode --reader-shards 16 --table-parallelism 16` |
| 적재하기 전에 Aurora DSQL의 백그라운드 작업이 끝나기를 기다리기 | `--wait-sys-jobs` |

### CDC 측정하기

**CDC를 측정하려면**

1. CDC 인프라를 배포하고 CDC를 시작합니다.
2. 소스에 일정한 속도로 행을 insert합니다.
3. CloudWatch에서 `AWS/KafkaConnect` 지표를 엽니다. 이름이 `-debezium-source`로 끝나는 커넥터에서는
   `SourceRecordWriteRate`를, `-dsql-sink`로 끝나는 커넥터에서는 `SinkRecordSendRate`를 읽습니다.
4. 이 속도를 일정 시간 동안 Aurora DSQL의 `COUNT(*)`가 늘어난 양과 비교합니다.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [11. 고객 FAQ](11-customer-faq.md) | [13. 테이블과 컬럼 제외](13-excluding-tables-and-columns.md) |
