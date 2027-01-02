# 7. 성능, 튜닝, 그리고 이 설계의 이유

[사용자 매뉴얼](README.md) › 7. 성능, 튜닝, 그리고 이 설계의 이유

_언어: [English](../en/07-performance-and-tuning.md) | **한국어** | [日本語](../ja/07-performance-and-tuning.md)_

**대부분의 마이그레이션은 튜닝이 필요 없습니다.** 기본값은 Aurora DSQL의 한도에 맞춰져 있고, 소스에 주는
부하도 크지 않습니다. 적재가 너무 느릴 때, 소스가 바쁠 때, 대규모 실행에 맞게 태스크 크기를 정할 때 이 장을
참고하세요.

| 상황 | 할 일 |
|---|---|
| 대규모 마이그레이션 | *Tables in parallel*을 태스크의 vCPU 수(최대 16)에 맞춥니다([§7.2](#72-병렬수-튜닝)). |
| 소스가 프로덕션 트래픽을 처리함 | *Tables in parallel*을 2–4로 시작하고, 소스를 지켜보면서 올립니다([§7.3](#73-소스-부하-최소화)). |
| CDC가 뒤처짐 | *Sink compute (MCU)* 값을 올립니다([§7.2](#싱크-컴퓨트)). |
| Cut over 후에도 쓰기가 느림 | 기본 키를 점검하거나([§7.1](#기본-키-전략--핫-파티션-회피)) 쿼리를 튜닝합니다([§7.4](#74-개별-쿼리-튜닝)). |

**이 페이지의 내용**

- [7.1 Aurora DSQL에서 도구가 대신 해 주는 일](#71-aurora-dsql에서-도구가-대신-해-주는-일)
- [7.2 병렬수 튜닝](#72-병렬수-튜닝)
- [7.3 소스 부하 최소화](#73-소스-부하-최소화)
- [7.4 개별 쿼리 튜닝](#74-개별-쿼리-튜닝)
- [7.5 라이브 인프라 실측 — §7.1과 §7.2의 근거](#75-라이브-인프라-실측--71과-72의-근거)
- [7.6 Settings 대화 상자](#76-settings-대화-상자)

## 7.1 Aurora DSQL에서 도구가 대신 해 주는 일

도구는 다음과 같은 Aurora DSQL의 한도와 동작에 이미 맞춰져 있습니다. 따로 설정할 것은 없습니다.

| Aurora DSQL의 동작 | 도구가 하는 일 |
|---|---|
| 트랜잭션 하나는 최대 3,000행, 10 MiB, 5분까지이며 DDL 문은 하나만 담을 수 있습니다. | 최대 3,000행, 약 8 MiB의 배치로 씁니다. 트랜잭션마다 DDL 문을 하나만 실행합니다. |
| 행 락이 없습니다. 쓰기가 충돌하면 커밋할 때 `40001`로 실패합니다. | 트랜잭션을 다시 시도합니다. 같은 쓰기를 반복해도 중복 행이 생기지 않습니다. |
| 행을 기본 키 순서로 저장합니다. 그래서 키 순서대로 insert하면 모두 한 키 범위로 갑니다. | 큰 테이블은 여러 키 범위로 나누어 동시에 읽고 씁니다([§7.2](#큰-테이블의-키-범위)). |
| 인덱스를 백그라운드에서 만듭니다(`CREATE INDEX ASYNC`). | 보조 인덱스를 빈 테이블에 미리 만듭니다. 그편이 훨씬 빠릅니다. **Drop & reload**는 적재하기 전에 인덱스가 완성되기를 최대 10분 기다립니다. |
| 로그인 토큰의 수명이 짧고, 연결은 60분 뒤에 끊깁니다. | 토큰과 연결을 자동으로 갱신합니다. 그래서 적재나 CDC 스트림을 몇 시간 동안 실행할 수 있습니다. |

한도는 AWS 문서에 나와 있습니다.
[쿼터와 한도](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html),
[동시성 제어](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-concurrency-control.html),
[PostgreSQL 호환성](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-migration-guide.html),
[비동기 인덱스](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-create-index-async.html),
[기본 키](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-primary-keys.html)를
참고하세요.

### 쓰기가 실패하면

오류의 종류에 따라 처리 방식이 다릅니다.

| 오류 | Full Load | CDC |
|---|---|---|
| **일시적인 오류:** 충돌(`40001`), Aurora DSQL의 일시적인 사용 불가(`XX000`), 끊긴 연결, 만료된 토큰 | 대기 시간을 늘려 가며 트랜잭션 전체를 다시 실행합니다. 시도 횟수를 다 쓰면 테이블이 실패하며, 그 때문에 격리(quarantine)되는 행은 없습니다. **Retry unfinished tables**를 선택하세요. | 트랜잭션 전체를 성공할 때까지 계속 다시 실행합니다. 그 때문에 dead letter가 되는 행은 없습니다. |
| **그 밖의 오류:** 컬럼에 맞지 않는 값 등 | 거부된 행만 격리합니다. 나머지 행은 씁니다. | 거부된 행만 DLQ로 보냅니다. 나머지 행은 씁니다. |

`XX000`이 계속 반복되면 AWS Support에 문의하세요.

### 기본 키 전략 — 핫 파티션 회피

**값이 항상 증가하는 키를 쓰면 새 행이 모두 같은 파티션으로 갑니다.** MySQL의 `AUTO_INCREMENT` 키가 그
예입니다. 이런 테이블에 insert가 몰리면 서로 충돌하는 행이 없어도 쓰기 지연이 늘어날 수 있습니다. AWS는 쓰기가
많은 테이블에 값이 무작위로 분산되는 기본 키를 권장합니다.

영향을 받는 것은 cut over 후 애플리케이션의 insert와, 그 전에 CDC가 하는 insert입니다. Full Load는 자신의
쓰기를 여러 키 범위로 분산합니다.

Evaluation이 이런 키를 알려 줍니다(`AUTO_INCREMENT`). 전략은 Schema Conversion에서 테이블마다 고릅니다. 캐시를
쓰는 identity 컬럼, 소스의 정수 키 그대로, 복합 키 중에서 고를 수 있습니다. `bigint`에 담을 수 있는 단일 컬럼
키라면 캐시를 쓰는 identity 컬럼이 기본값입니다.
[기본 키 전략 선택](02-evaluation-and-schema-conversion.md#기본-키-전략-선택)을 참고하세요.

#### 핫 파티션을 위한 복합 키 옵션

복합 키는 고유한 값이 많은 컬럼을 원래 키 앞에 둡니다. 예를 들어 `(id)`가 `(customer_id, id)`로 바뀝니다. 그러면
그 테이블의 쓰기가 모두 여러 키 범위로 분산됩니다. CDC의 쓰기도, cut over 후 애플리케이션의 쓰기도 마찬가지입니다.

다음 두 조건을 모두 만족할 때만 고르세요.

- **쓰기가 한 파티션에 몰립니다.** 부하가 걸리면 `CommitLatency`의 꼬리가 길어집니다(p99는 몇 초, 최댓값은 수십
  초). 이때도 충돌(`OccConflicts`)은 0에 가깝습니다.
- **앞에 두기에 알맞은 컬럼이 있습니다.** 고객 ID처럼 고유한 값이 많은 컬럼입니다.

태스크의 CPU 등 다른 것이 한계라면 복합 키는 도움이 되지 않습니다. 먼저 측정하세요.

고르기 전에 다음을 고려하세요.

- **애플리케이션을 바꿔야 합니다.** Cut over 후에는 쿼리, 조인, upsert가 복합 키를 사용해야 합니다.
- **앞에 둔 컬럼의 값은 절대 바뀌면 안 됩니다.** Aurora DSQL은 기본 키 값을 그 자리에서 바꿀 수 없습니다.
- **모든 컬럼을 쓸 수 있는 것은 아닙니다.** 앱은 Aurora DSQL이 인덱스를 만들 수 있는 타입의 `NOT NULL` 컬럼만
  보여 줍니다. 키 하나는 최대 8개 컬럼, 합계 1 KiB까지입니다.
- **원래 키는 계속 고유합니다.** 도구가 원래 키에 고유 인덱스를 추가합니다. 소스는 바뀌지 않습니다.
- **CDC에는 최신 인프라가 필요합니다.** 이전 버전의 도구로 배포했다면
  [6장](06-limitations.md#이전-버전이-배포한-cdc-인프라)을 보세요.
- **PostgreSQL 소스의 CDC에는 `REPLICA IDENTITY FULL`도 필요합니다.** 테이블과 모든 파티션에 설정하고, 실행이
  끝날 때까지 유지해야 합니다. 설정하지 않으면 Start가 차단됩니다
  ([§5.6](05-validation.md#56-재키잉된-postgresql-테이블과-cut-over)).

## 7.2 병렬수 튜닝

특정 단계가 너무 느리고 하드웨어에 여유가 있으면 설정값을 올리세요. 바쁜 소스를 보호하려면 내리세요. Full
Load에서 중요한 설정은 *Tables in parallel*입니다. CDC의 크기는 도구가 정합니다.

### 설정을 바꾸는 곳

| 바꾸는 곳 | 적용 시점 | 유지 기간 |
|---|---|---|
| 사이드바의 **Settings**([§7.6](#76-settings-대화-상자)) | Full Load와 Validation은 다음 실행부터, CDC는 다음 Start CDC부터 적용됩니다. | 앱을 재시작할 때까지 |
| 앱의 환경 변수 | 앱을 재시작한 뒤 적용됩니다. Fargate에서는 다시 배포한 뒤 적용됩니다. | 다시 바꿀 때까지 |

**Settings**에서 먼저 시험해 보고, 계속 쓸 값은 환경 변수에 넣으세요.

- **ECS Fargate:** *Tables in parallel*은 `deploy --set FullLoadTableParallelism=<숫자>`로 정합니다. 나머지는
  `deploy/cloudformation.yaml`이나 자신의 태스크 정의에서 컨테이너의 `Environment` 블록에 추가하고 다시 배포합니다.
- **단일 EC2 호스트:** 다음 명령으로 `/etc/dsql-migrator.env`에 한 줄씩 추가합니다. 이 파일에는 앱의 쿠키 서명
  시크릿도 들어 있으므로 열지 마세요.

  ```bash
  echo '<NAME>=<value>' | sudo tee -a /etc/dsql-migrator.env >/dev/null
  sudo systemctl restart dsql-migrator
  ```

- **로컬 실행:** `dsql-migration-toolkit ui`를 실행하는 셸에서 export 하세요. 앱은 이 설정을 `.env`에서 읽지
  않습니다.

### Full Load

Full Load 설정은 다음 두 표에 있습니다. 기울임꼴 이름은 **Settings → Full Load**에 표시되는 이름입니다. 두 설정은
환경 변수로만 바꿀 수 있습니다.

| 설정(환경 변수) | 기본값 | 범위 | 하는 일 |
|---|---|---|---|
| `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM` | 4 | 1–16 | *Tables in parallel*: 동시에 적재하는 테이블 또는 큰 테이블의 부분 수입니다. 각각 worker 프로세스 하나와 소스 연결 하나를 씁니다. |
| `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` | `0`(자동) | ≤ 32 | *Reader shards per large table*: 큰 테이블을 몇 개의 키 범위로 나누어 읽고 쓸지 정합니다. `0`은 크기에 따라 정하고, `1`은 나누지 않습니다. `2`–`32`는 나눌 만큼 큰 모든 테이블에 그 수를 적용합니다. |
| `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS` | 1000000 | ≥ 1 | 테이블을 나누는 데 필요한 최소 추정 행 수입니다. 자동일 때는 5,000,000행 이상이어야 나눕니다. 환경 변수로만 설정합니다. |
| `DSQL_MIGRATOR_FULL_LOAD_MAX_SOURCE_THREADS_RUNNING` | `0`(꺼짐) | 0–10000 | *Source-load throttle (max Threads_running)*: 소스가 이 값보다 바쁜 동안 읽기를 일시 중지합니다([§7.3](#소스가-바쁠-때-읽기-일시-중지)). |

다음 설정은 Aurora DSQL에 쓰는 쪽에만 영향을 줍니다. 바꿀 일이 거의 없습니다.

| 설정(환경 변수) | 기본값 | 범위 | 하는 일 |
|---|---|---|---|
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` | 8 | 1–32 | *Batches per table*: 테이블 또는 부분마다 동시에 쓰는 배치의 최대 수입니다. 대개 다른 상한이 먼저 적용되며, 그중 하나는 실행당 최대 128개입니다([아래](#동시에-쓰는-배치와-연결)). |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_ROWS` | 2000 | 1–3000 | *Rows per batch*: 한 번에 쓰는 행 수입니다. Aurora DSQL은 트랜잭션당 3,000행까지 허용합니다. |
| `DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS` | 20 | 1–100 | 일시적인 오류가 났을 때 배치 하나를 시도하는 횟수입니다. 20이면 대기 시간은 모두 합쳐 최대 약 66초입니다. 횟수를 다 쓰면 그 테이블이 실패합니다. 이때는 **Retry unfinished tables**를 선택하세요. 환경 변수로만 설정합니다. |

`OCC_MAX_ATTEMPTS`는 많은 연결이 한꺼번에 끊기는 동안 테이블이 이렇게 실패할 때만 올리세요.

#### 큰 테이블의 키 범위

**큰 테이블은 여러 키 범위로 나누어 쓰면 더 빨리 적재됩니다.** Aurora DSQL이 키 범위 하나를 쓰는 속도는 약
20,000 rows/s였습니다. 배치 크기나 동시에 쓰는 배치 수를 바꿔도 같았습니다. 이 값은 Aurora DSQL의 2026년 11월
스토리지 업그레이드 이전인 2026년 10월에 측정했습니다. AWS에 따르면 이 업그레이드는 쓰기 처리량을 높이며, 기본
키가 항상 증가하는 테이블에서 효과가 가장 큽니다.

기본 설정에서는 추정 5,000,000행 이상인 테이블을 2,500,000행마다 키 범위 하나씩, 최대 32개로 나눕니다. 예를 들어
2,000만 행이면 키 범위가 8개입니다.

테이블을 나누려면 기본 키의 첫 컬럼이 정수이고 *Tables in parallel*이 1보다 커야 합니다.

나누어 읽을 때의 부담은 소스에 따라 다릅니다.

| 소스 | 키 범위를 읽는 방식 | 예상되는 결과 |
|---|---|---|
| **PostgreSQL** | 스냅샷 하나를 공유하는 여러 worker 프로세스가 읽습니다. worker는 실행 전체의 행 수에서 테이블이 차지하는 비율에 따라 배정됩니다. | 1억 5,000만 행을 32개 키 범위로 나누었을 때 약 205,000 rows/s로 적재됐습니다. 소스는 스냅샷을 공유하는 마지막 테이블의 적재가 끝날 때까지 스냅샷을 유지합니다. |
| **MySQL**(기본값) | 세션 하나가 스냅샷 하나에서 읽습니다. | 테이블마다 연결 하나와 CPU 코어 하나 정도를 씁니다. 호스트에 따라 약 25,000–55,000 rows/s입니다. |
| **MySQL, 부분으로 나누어 읽기** | 부분마다 worker 프로세스 하나가 자신의 스냅샷에서 읽습니다. | 1억 5,000만 행을 16개 부분으로 나누었을 때 약 164,000 rows/s로 적재됐습니다. CDC가 변경을 재생해야 복사본이 일관됩니다. |

**거대한 MySQL 테이블 하나를 더 빨리 적재하려면**

1. **Full load + CDC**를 사용합니다. 시작 지점에 binlog 파일과 위치가 있어야 하고, 테이블의 모든 고유 키에 기본
   키의 첫 컬럼이 들어 있어야 합니다.
2. **Settings → Full Load**에서 *Reader shards per large table*을 2 이상으로 설정합니다. 부분을 동시에 적재하도록
   *Tables in parallel*도 그 수 이상으로 설정합니다. 최댓값은 16입니다.
3. Full Load를 실행한 뒤, 시작 지점을 **Automatic**으로 두고 CDC를 시작합니다.

이렇게 적재한 뒤에는 CDC의 재생을 건너뛰게 만드는 동작을 도구가 거부합니다. 테이블의 체크를 해제하는 것, **Full
load only**로 전환하는 것, 더 나중 지점에서 CDC를 시작하는 것이 여기에 해당합니다. 거부하는 동작과 거부를 끝내는
방법은 [§3.8](03-full-load.md#38-병렬-적재)에 있습니다.

> [!IMPORTANT]
> PostgreSQL 테이블을 나누거나 MySQL 테이블을 부분으로 나누면, 여러 프로세스가 그 테이블을 다 읽을 때까지 같은
> 테이블을 동시에 읽습니다. 소스 읽기 속도, Aurora DSQL 연결 수, 태스크의 메모리 사용량이 최대 *Tables in parallel*배까지
> 늘어날 수 있습니다. 프로덕션 소스라면 [스로틀](#소스가-바쁠-때-읽기-일시-중지)도 함께 설정하세요.

#### 동시에 쓰는 배치와 연결

도구는 *Batches per table* 안에서 다음 상한을 적용합니다.

- 키 범위당 최대 2개입니다. 다만 *Batches per table*이 더 작지 않으면 테이블 또는 부분당 최소 4개는 허용합니다.
- 실행당 최대 128개입니다.

따라서 키 범위 한두 개로 읽는 테이블에서는 *Batches per table*을 4보다 크게 해도 달라지는 것이 없습니다. 배치를
더 늘려도 초당 적재하는 행은 늘지 않습니다. 커밋 지연과 Aurora DSQL 컴퓨트 비용(`ComputeDPU`)만 늘어납니다.

동시에 쓰는 배치마다 Aurora DSQL 연결을 하나 쓰고, 실행 중인 테이블이나 부분마다 하나를 더 씁니다. 그래서 실행
하나는 클러스터당 연결 10,000개라는 기본 쿼터에 한참 못 미칩니다. Aurora DSQL은 새로 맺는 연결도 초당 100개로
제한합니다.

### Validation

| 설정(환경 변수) | 기본값 | 범위 | 하는 일 |
|---|---|---|---|
| `DSQL_MIGRATOR_VALIDATE_MAX_WORKERS` | 4 | 1–32 | *Tables in parallel*: 동시에 비교하는 테이블 수입니다. 각각 소스 연결 하나와 타깃 연결 하나를 씁니다. `1`이면 하나씩 차례로 비교합니다. |

Validation은 소스 테이블을 스캔하므로, 소스가 바쁘면 이 값을 내리세요.

### CDC (데이터 플레인)

**CDC의 크기는 도구가 CDC 인프라를 배포할 때 정합니다.** 캡처하는 테이블마다 Kafka 토픽이 하나씩 있습니다. 싱크
태스크 하나가 토픽 파티션을 하나 이상 읽으며, 도구는 싱크 태스크를 최대 8개 씁니다.

| 캡처하는 테이블 수 | 토픽당 파티션 | 싱크 태스크 |
|---|---|---|
| 1 | 8 | 8 |
| 2 | 4 | 8 |
| 3 | 3 | 8 |
| 4–7 | 2 | 8 |
| 8 이상 | 1(가장 큰 테이블은 그 이상) | 8 |

**큰 테이블에는 파티션을 더 줍니다.** 테이블을 8개 이상 캡처할 때 적용됩니다. 행 수가 평균의 두 배 이상이면
파티션을 2개, 네 배 이상이면 4개 줍니다. 모든 테이블의 크기가 비슷하면 1개씩 그대로 둡니다.

**[새 타입에 값이 다 담기지 않는 기본 키](06-limitations.md#새-타입에-값이-다-담기지-않는-기본-키)가 있는
테이블의 파티션은 항상 1개입니다.** 설정으로 바꿀 수 없습니다.

행 수는 추정치이며, 테이블을 스캔하지 않습니다. Full Load의 시작 지점에 기록된 값을 쓰고, CDC 인프라를 먼저
배포하면 소스에서 읽습니다. MySQL 8.0 이상(Aurora MySQL 3)에서는 InnoDB에서 읽습니다. MySQL이 기본적으로 하루
동안 캐시하는 사본(`information_schema_stats_expiry`)은 쓰지 않습니다.

기본 키가 바뀌지 않는 한 **한 행의 변경 순서는 유지됩니다.** 고유 값을 아직 다른 행이 가지고 있으면 CDC는 그
변경을 보류하고 기다립니다. 보류된 변경마다 최대 5분입니다. 기다리는 시간은 그 테이블의 Stream lag에 나타납니다.
자세한 내용은 [§6.2](06-limitations.md#기본-키-변경과-고유-값)에 있습니다.

#### 싱크 컴퓨트

**싱크가 따라오지 못하면 *Sink compute (MCU)* 값부터 올리세요.** CPU가 필요한 쪽은 싱크입니다. 소스 커넥터는 CPU에
여유가 있습니다. 1 MCU는 1 vCPU와 메모리 4 GiB입니다. 값이 클수록 커넥터가 실행되는 동안 비용이 더 듭니다.

| 설정(환경 변수) | 기본값 | 값 | 바꾸는 곳 |
|---|---|---|---|
| `DSQL_MIGRATOR_CDC_SINK_MCU_COUNT` | 4 | 1, 2, 4, 8 | **Settings → CDC → Sink compute (MCU)** |

테스트에서는 4 MCU로 약 21,000 rows/s, 8 MCU로 약 26,000 rows/s를 적용했습니다
([부록](12-performance-test-results.md#cdc-처리량)).

새 값은 Start CDC를 할 때 적용됩니다.

| 파이프라인 상태 | 값을 바꾸면 |
|---|---|
| CDC를 아직 배포하지 않음 | 다음 인프라 배포와 Start CDC에 쓰입니다. |
| 인프라를 배포했고 아직 시작하지 않음 | 다음 Start CDC에 쓰입니다. |
| **이미 스트리밍 중** | **다음 Start CDC까지 아무것도 바뀌지 않습니다. Stop CDC를 한 뒤 Start CDC를 하세요.** |

**CDC가 스트리밍하는 동안 싱크 컴퓨트를 바꾸려면**

1. **Settings → CDC**에서 *Sink compute (MCU)* 값을 설정합니다.
2. **Stop CDC**를 선택합니다.
3. **Start CDC**를 선택합니다. 커넥터가 새 값으로 다시 만들어집니다. 커넥터를 만들거나 삭제할 때마다 MSK
   Serverless 파티션을 씁니다.

> [!WARNING]
> Stop CDC를 했을 때 싱크가 아직 적용하지 않은 변경이 CDC 토픽에 남아 있는 동안에만 빈틈 없이 다시 시작할 수 있습니다.
> CDC를 오래 멈춰 두지 마세요([§4.3](04-cdc-and-dsql-constraints.md#43-무손실-full-load--cdc-핸드오프)).

#### CDC 크기를 직접 정하기(고급)

직접 정할 이유는 거의 없습니다. 테스트에서 파티션을 4개에서 8개로 늘렸을 때 처리량은 2배가 아니라 약 1.4배가
됐습니다. 그래도 정하려면 앱이 CDC 인프라를 배포하기 전에 다음 변수를 설정하세요. 비어 있거나 잘못된 값은
무시합니다.

| 환경 변수 | 기본값 | 정하는 것 |
|---|---|---|
| `DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` | 테이블 수에 따름 | 모든 테이블의 토픽 파티션 수입니다. 큰 테이블에 파티션을 더 주는 기능도 꺼집니다. |
| `DSQL_MIGRATOR_CDC_SINK_TASKS_MAX` | 최대 8 | 싱크 태스크의 최대 수입니다. 파티션 수보다 많은 태스크는 아무 일도 하지 않습니다. |
| `DSQL_MIGRATOR_CDC_MCU_COUNT` | 2 | **소스** 커넥터의 worker당 MCU입니다. 1, 2, 4, 8 중 하나입니다. |

토픽의 파티션 수는 토픽을 만들 때 고정됩니다. 나중에 바꾸려면 CDC 인프라를 삭제하고 다시 배포해야 합니다.
적재한 뒤라면 스트림 위치도 함께 삭제되므로, 먼저
[6장](06-limitations.md#이전-버전이-배포한-cdc-인프라)을 읽으세요.

#### 소스가 재시작될 때

CDC를 멈췄다가 다시 시작할 필요가 없습니다. 재부팅, 페일오버, 인스턴스 크기 변경 중에는 소스 커넥터가 최대
30분 동안 다시 시도합니다. 그런 다음 멈춘 곳부터 빈틈 없이 이어서 진행합니다.

소스가 그보다 오래 응답하지 않으면 CDC 단계에 소스 커넥터가 **FAILED**로 표시됩니다. 소스가 돌아오면
**Stop CDC**, **Start CDC**를 차례로 선택하세요. CDC가 멈춘 지점부터의 binlog나 복제 슬롯을 소스가 아직
보관하고 있으면 빈틈이 없습니다.

PostgreSQL 소스가 복제 슬롯 없이 돌아오면 CDC가 멈추고, CDC 단계에 계속하는 방법이 나옵니다.

v0.1.618 이상이 배포한 CDC 인프라에서만 이렇게 동작합니다. 그보다 이전 버전의 인프라에서는 재부팅 중에 소스
커넥터가 실패할 수 있습니다. 그때는 CDC를 멈췄다가 다시 시작하세요.

### 태스크 크기 정하기(ECS Fargate)

*Tables in parallel*을 태스크의 vCPU 수(최대 16)에 맞추세요. Settings에서 바꾼 값은 앱이 재시작하면
사라지고, 파라미터 `FullLoadTableParallelism`으로 정한 값은 유지됩니다. 그런 다음 태스크에 메모리를 충분히 주세요.

| 파라미터 | Evaluation과 소규모 적재(기본값) | 대규모 Full Load |
|---|---|---|
| `ContainerCpu` | 1 vCPU(`1024`) | 4–16 vCPU(`4096`–`16384`) |
| `ContainerMemory` | `2048` MiB | 4 vCPU에는 `8192` MiB 이상, 16 vCPU에는 `32768` MiB 이상 |
| `FullLoadTableParallelism` | `4` | vCPU 수(최대 16) |

v0.1.623 이하로 처음 배포한 앱은 바꾸기 전까지 원래 크기(기본값 0.5 vCPU, 1 GB)를 유지합니다. 대규모 적재에는 너무
작습니다.

> [!WARNING]
> 메모리는 넘을 수 없는 한도입니다. 태스크가 한도를 넘으면 앱에 아무 메시지도 남기지 않고 강제 종료됩니다.
> CloudWatch의 메모리 급증만 보이고, 페이지가 한동안 응답하지 않습니다. 적재 worker만 강제 종료되면 "a load worker process ended unexpectedly"라는 메시지와
> 함께 적재가 실패합니다.

- **넓은 행에는 메모리가 더 필요합니다.** `TEXT`나 `BLOB` 값이 큰 행은 배치마다 약 8 MiB를 채웁니다.
- **활동 로그를 확인하세요.** 앱은 메모리 최대 사용량을 기록하고, 한도의 약 80%에 이르면 경고를 남깁니다.
- **MySQL 적재에는 CPU가 필요합니다.** 테이블이나 부분마다 코어를 하나 정도 씁니다. 16 vCPU에서 2,000만 행 테이블
  16개가 약 193,000 rows/s로 적재됐고, 모든 코어가 계속 바빴습니다.
- **PostgreSQL 적재에는 CPU가 많이 필요하지 않습니다.** 336,000 rows/s에서 코어를 약 3.5개 썼습니다. 한계는
  Aurora DSQL 쪽에 있으므로 키 범위가 더 중요합니다.
- **Fargate 호스트마다 성능이 다릅니다.** 같은 MySQL 적재가 한 태스크에서 다른 태스크보다 최대 약 1.8배
  빨랐습니다. 두 번 이상 실행해서 비교하세요.

크기를 바꾸려면 다시 배포해야 합니다. Fargate는 태스크의 메모리를 스스로 늘리지 않습니다. 쓸 수 있는 조합은 모두
[태스크 사이징](../../../deploy/REFERENCE.ko.md#태스크-사이징--containercpu--containermemory)에 있습니다.

## 7.3 소스 부하 최소화

**읽기 부하는 *Tables in parallel* 하나로 조절합니다.** 도구는 키 순서로 작은 페이지씩 읽고, 읽을 때 전역 락을
잡지 않으며, `COUNT(*)` 대신 추정치를 씁니다. 관리할 것은 동시에 읽는 수뿐입니다.

### 조절할 값은 하나: 테이블 병렬수

*Tables in parallel*(기본값 4, 최댓값 16)은 동시에 읽는 테이블 또는 큰 테이블의 부분 수입니다. 읽기마다 소스
연결을 하나 씁니다. PostgreSQL에서는 테이블이 스냅샷을 공유하는 동안 하나를 더 씁니다. *Batches per table*과
*Rows per batch*는 소스 부하를 바꾸지 않습니다.

**안전한 값을 찾으려면**

1. 아래 [체크리스트](#시작-전-소스-점검)로 소스에 여유가 있는지 확인합니다.
2. 인스턴스가 크더라도 *Tables in parallel*을 2–4로 설정합니다.
3. 적재를 시작하고 5–10분 동안 소스를 지켜봅니다.
4. 여유가 분명하면 값을 조금 올립니다. 바꾼 값은 다음 실행부터 적용됩니다.
5. 3단계와 4단계를 반복합니다. 경고 신호가 보이면 바로 한 단계 되돌립니다.

적재는 사용량이 적은 시간에 실행하고, 백업 및 유지 관리 기간은 피하세요.

#### 지켜볼 신호

애플리케이션의 쿼리 지연을 가장 먼저 보세요. 지연이 늘어나면 인스턴스 지표와 관계없이 병렬수를 내리세요. 다른
신호는 Amazon CloudWatch와 CloudWatch Database Insights에서 볼 수 있습니다.

| 지표 | 올려도 되는 상태 | 바로 내려야 하는 상태 |
|---|---|---|
| `CPUUtilization` | 한도보다 한참 낮음 | 약 85–90%를 넘는 상태가 계속됨 |
| `ReadLatency` | `ReadIOPS`가 늘어도 그대로임 | IOPS는 더 늘지 않는데 2–5배로 높아짐 |
| `DiskQueueDepth` | 낮음 | 계속 늘어남 |
| `BurstBalance`, `EBSIOBalance%` | 100%에 가까움 | 0을 향해 떨어짐. 회복이 느립니다. |
| `CPUCreditBalance`(버스트 가능 인스턴스) | 일정함 | 0을 향해 떨어짐. 회복이 느립니다. |
| `FreeableMemory`, `SwapUsage` | 여유 메모리가 충분하고 스왑이 적음 | 여유 메모리가 거의 없거나 스왑이 늘어남 |
| `BufferCacheHitRatio`(Aurora) | 약 99%로 일정함 | 떨어짐. 적재가 애플리케이션의 페이지를 메모리에서 밀어내고 있습니다. |

#### 소스가 바쁠 때 읽기 일시 중지

*Source-load throttle (max Threads_running)* 설정은 소스의 활성 쿼리가 지정한 값보다 많은 동안 새 읽기를
일시 중지합니다. 기본값 `0`이면 꺼집니다. MySQL에서는 이 값을 `Threads_running`과 비교하고, PostgreSQL에서는 활성
세션 수를 셉니다. 일시 중지 때문에 적재가 실패하는 일은 없습니다.

PostgreSQL에서는 소스 사용자에게 `pg_read_all_stats`나 `pg_monitor` 역할이 있어야 다른 사용자의 세션이 보입니다.
역할이 없으면 스로틀이 애플리케이션의 쿼리에 반응하지 않습니다.

애플리케이션의 평소 활성 쿼리 수보다 높게 설정하고, 적재가 쓸 여유도 더하세요. 적재의 읽기도 최대 *Tables in
parallel* 값만큼 함께 세기 때문입니다. 값이 너무 낮으면 적재가 계속 멈춰 있습니다. 일시 중지 상태는 진행 표시의 설명에
나타납니다.

초당 쿼리 수를 제한하는 설정은 없습니다.

### 시작 전 소스 점검

평소 피크 시간에 다음 값을 기록하고, 적재를 감당할 여유가 있는지 확인하세요.

- **CPU:** `CPUUtilization`.
- **스토리지:** `ReadIOPS`, `ReadThroughput`, `ReadLatency`, `DiskQueueDepth`. Aurora에서는 `VolumeReadIOPs`도
  확인합니다.
- **gp2 볼륨:** `BurstBalance`. 긴 스캔이 버스트 크레딧을 다 쓰면 볼륨이 기준 IOPS로 떨어집니다. 프로덕션이
  느려지는 가장 흔한 원인입니다. IOPS에 여유가 있는 gp3 볼륨이라면 이런 일이 없습니다.
- **메모리:** `FreeableMemory`. Aurora에서는 `BufferCacheHitRatio`도 확인합니다.
- **연결:** `max_connections` 대비 `DatabaseConnections`. 적재의 읽기에 쓸 최대 16개와 몇 개를 더 남겨 두세요.
- **여유 스토리지:** RDS에서는 `FreeStorageSpace`.

### 쓰기 많은 소스의 대형 테이블

**오래 걸리는 읽기가 있으면 바쁜 소스는 이전 행 버전을 계속 보관합니다.** 그래서 디스크 사용량이 늘고 읽기가
느려질 수 있습니다. 얼마나 보관하는지는 가장 오래 열려 있는 읽기가 결정합니다.

- **MySQL:** 테이블마다 `REPEATABLE READ` 스냅샷 하나로 읽으며, 테이블을 다 읽을 때까지 스냅샷을 유지합니다.
  소스가 `READ-COMMITTED`로 설정되어 있어도 같습니다
  ([§3.2](03-full-load.md#32-스트리밍-export--테이블이-커도-메모리-사용량은-일정하게)). 그동안 InnoDB는 undo 이력을
  보관하며, 그 양은 **History List Length**로 볼 수 있습니다. Validation도 비교하는 테이블마다 똑같이 합니다.
- **PostgreSQL:** 스냅샷을 공유하는 마지막 테이블의 적재가 끝날 때까지 소스가 이전 행 버전을 보관합니다.

영향을 줄이려면 다음과 같이 하세요.

- *Tables in parallel*을 내려서 동시에 열려 있는 읽기를 줄입니다.
- 시작하기 전에 스토리지 여유를 확보하고 계속 지켜봅니다. MySQL에서는 History List Length도 지켜봅니다.
- Full load + CDC에서 거대한 MySQL 테이블을 적재한다면
  [부분으로 나누어 읽는 방법](#큰-테이블의-키-범위)을 고려하세요. 스냅샷 하나하나는 짧아지지만, 여러 부분을
  동시에 읽습니다.

### read replica에서 읽으면 어떨까?

**Full load only라면 read replica에서 읽는 것이 프로덕션을 보호하는 가장 좋은 방법입니다.** 읽기 부하가
primary에서 완전히 빠집니다. CDC를 쓴다면 primary(writer)에 연결하세요.

|  | Full load only | Full load + CDC |
|---|---|---|
| **읽을 곳** | read replica 또는 Aurora reader | primary 또는 writer. replica는 쓰지 않습니다. |
| **시작할 *Tables in parallel* 값** | 4–8 | 2–4 |
| **그 밖에** | 복사본이 replica의 지연만큼 primary보다 조금 오래된 상태입니다. | 사용량이 적은 시간에 실행합니다. binlog를 Full Load 전체 시간보다 오래 보존합니다. |

> [!WARNING]
> MySQL read replica를 CDC의 소스로 쓰지 마세요. CDC는 연결한 호스트의 binlog 위치에서 시작합니다. replica의
> binlog 위치는 primary와 다르고, binlog가 꺼져 있거나 잠깐만 보존되는 경우가 많습니다. 그러면 오류 없이 변경이
> 유실될 수 있습니다.

RDS for MySQL이나 Aurora MySQL의 binlog 보존 기간은
`CALL mysql.rds_set_configuration('binlog retention hours', N)`으로 설정합니다. 권장값은
[1장](01-setup.md)에 있습니다.

## 7.4 개별 쿼리 튜닝

쿼리 하나를 Aurora DSQL에 맞게 튜닝하려면 선택 기능인 **Query Converter**를 사용하세요. 소스의 쿼리를 변환하고,
타깃에서 `EXPLAIN`이나 `EXPLAIN ANALYZE`로 읽기 전용 테스트를 합니다. AI 어시스트를 켜면 **AI DBA**가 쿼리를 다시
작성하고, 원래 쿼리와 비교해 테스트할 수 있습니다.

쿼리는 PostgreSQL의 `cost=`가 아니라 Aurora DSQL의 과금 단위인 **DPU**로 비교하세요. 비용은 대부분 기본 키와
필터가 결정합니다. 전체 흐름은 [9장](09-query-validation.md)에 있습니다.

## 7.5 라이브 인프라 실측 — §7.1과 §7.2의 근거

이 결과는 **보장하는 값이 아니라** 참고용 예시입니다. 소스, 태스크가 실행된 호스트, Aurora DSQL의 상태에 따라
수치가 달라집니다.

> [!NOTE]
> Aurora DSQL의 2026년 11월 스토리지 업그레이드 이전인 2026년 10월에 측정했습니다. 지금 실행하면 다른 수치가 나올
> 수 있습니다. 도구는 서울(`ap-northeast-2`)의 Fargate 태스크 하나(16 vCPU, 120 GB)에서 실행했습니다. 소스는
> `db.r8g.16xlarge`의 Aurora MySQL과 Aurora PostgreSQL입니다. *Tables in parallel*은 16이고, 나머지 설정은
> 기본값입니다.

각 Full Load와 CDC 실행의 처리량은 [부록](12-performance-test-results.md#한눈에-보기)에 있습니다.

### 결과에서 알 수 있는 것

다음 내용에는 `db.r7g.large` 소스와 4 vCPU 태스크로 한 더 작은 실행의 결과도 들어 있습니다.

- **키 범위를 늘리면 빨라집니다.** 키 범위 하나는 약 20,000 rows/s였습니다. 2026년 11월 스토리지 업그레이드
  이전에 측정한 값입니다. 1,000만 행 테이블을 키 범위 4개로 나누자 전체 약 37,000–40,000 rows/s로 적재됐습니다.
- **배치를 늘려도 빨라지지 않습니다.** 다음 표는 키 범위 하나에 동시에 쓰는 배치를 늘린 결과입니다. 컴퓨트 비용은
  약 4배로 늘었지만 속도는 그대로였습니다.
- **보조 인덱스는 빈 테이블에서 더 빨리 만들어집니다.** MySQL에서 850만 행과 보조 인덱스 25개를 적재할 때 **Drop &
  reload**는 처음부터 끝까지 512초가 걸렸습니다. 행을 넣은 뒤에 인덱스를 만들면 873초가 걸렸습니다.
- **새 테이블은 처음에 느립니다.** Aurora DSQL은 새 테이블을 파티션 하나로 시작하고, 커지면 나눕니다. 짧은
  테스트라면 처음 1–2분을 빼고 속도가 안정된 구간으로 판단하세요.
- **이전 복사본이 다음 적재를 느리게 할 수 있습니다.** **Drop & reload**는 이전 테이블을 백그라운드에서
  삭제합니다. 7,500만 행 복사본을 삭제하는 데는 한 시간이 넘게 걸렸습니다.

키 범위 하나에 동시에 쓰는 배치를 늘린 결과입니다.

| 동시에 쓰는 배치 수 | rows/s | 커밋 지연 |
|---|---|---|
| 가벼운 부하 | — | 26 ms |
| 8 | 약 20,000 | 0.7초 |
| 32 | 약 20,000 | 3초 |

도구가 키 범위당 배치를 2개 쓰는 이유는 키 범위 31–32개로 나눈 8,000만 행 PostgreSQL 테이블에서 볼 수 있습니다.

| 키 범위당 배치 수 | rows/s | 커밋 지연 | 컴퓨트 비용(`ComputeDPU`) |
|---|---|---|---|
| 2 | 약 150,000 | 1.4–1.6초 | 약 절반 |
| 4 | 약 150,000 | 2.8초 | 약 두 배 |

배치가 2개일 때 행당 `TotalDPU`는 약 5% 낮았습니다.

### CDC 복제 지연

소스에서 커밋한 뒤 Aurora DSQL에서 행이 보일 때까지의 시간입니다. 테이블이 많거나 변경률이 높으면 늘어날 수
있습니다.

| 부하 | p50 | p95 |
|---|---|---|
| 꾸준한 부하 | 0.8초 | 1.3초 |
| 순간적으로 몰리는 부하 | 0.5초 | 0.7초 |

이 값은 `us-east-1`에서 따로 측정했습니다. 소스는 RDS for MySQL 8.0, 싱크는 1 MCU, 테이블은 컬럼이 하나인
테이블이었습니다.

### 직접 측정하기

> [!WARNING]
> `full-load`는 타깃 테이블을 삭제하고 다시 만듭니다. 프로덕션이 아닌 타깃에서만 사용하세요.

`scripts/measure_performance.py`에는 명령이 두 개 있습니다.

| 명령 | 보고하는 내용 |
|---|---|
| `full-load --yes` | 테이블별, 시간별 처리량과 재시도, 지연, 인덱스 빌드가 끝난 시점 |
| `cdc-lag` | 복제 지연. 실행 중인 CDC 파이프라인이 필요합니다. |

위의 실행을 재현하려면 `full-load`에 다음 옵션을 사용하세요.

- `--table-parallelism`과 `--reader-shards`는 *Tables in parallel*과 *Reader shards per large table*을 지정합니다.
- `--cdc-mode`는 Full load + CDC로 실행합니다.
- `--wait-sys-jobs`는 Aurora DSQL의 백그라운드 작업이 끝나기를 먼저 기다립니다. 공정하게 비교하려면 이전 복사본을
  삭제하고 이 옵션을 사용하세요.

Fargate에서 실행하는 방법은 [부록](12-performance-test-results.md#측정-재현)에 있습니다.

## 7.6 Settings 대화 상자

사이드바 아래쪽의 **Settings**를 선택하면 재시작하지 않고 다음 설정을 바꿀 수 있습니다. 바꾼 값은 앱을 쓰는 모든
사람에게 적용됩니다.

- **Full Load** 탭: *Tables in parallel*, *Batches per table*, *Rows per batch*, *Reader shards per large
  table*, *Source-load throttle (max Threads_running)*. 이 탭에는 *Batches in flight are capped at 2 per key
  range (never fewer than 4 per table or part unless Batches per table is lower) and 128 per run*이라는 알림이
  있습니다. 다음 실행부터 적용됩니다.
- **CDC** 탭: *Sink compute (MCU)*. 다음 Start CDC부터 적용됩니다.
- **Validation** 탭: *Tables in parallel*. 다음 실행부터 적용됩니다.
- **Activity log** 탭: 로그 수준(DEBUG 또는 INFO), 로그를 다른 곳에도 남기는 스위치, 로그 다운로드. 스위치의
  이름은 ECS에서는 **"Mirror to CloudWatch Logs"**, EC2 호스트에서는 **"Mirror to the system journal"**, 로컬
  실행에서는 **"Mirror to the console"** 입니다. ECS의 사본은 태스크가 교체되어도 남고, EC2 호스트의 사본은
  journald가 보관합니다. 바꾸면 바로 적용됩니다.

> [!IMPORTANT]
> 여기서 바꾼 값은 앱을 재시작하면 모두 사라집니다. 값을 유지하려면 해당 환경 변수를 설정하세요
> ([§7.2](#설정을-바꾸는-곳)). 로그 수준과 로그 사본의 변수는 `DSQL_MIGRATOR_LOG_LEVEL`과
> `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT`입니다.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [6. 한계](06-limitations.md) | [8. 테스트 및 검증](08-testing-and-verification.md) |
