# 6. 한계

[사용자 매뉴얼](README.md) › 6. 한계

_언어: [English](../en/06-limitations.md) | **한국어** | [日本語](../ja/06-limitations.md)_

이 페이지는 마이그레이션을 계획할 때 고려해야 할 한계를 정리합니다. 그중 내 스키마에 해당하는 것은
Evaluation이 알려 줍니다.

- 스키마를 변환하기 전에 [6.1](#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)을 읽으세요.
- CDC 마이그레이션을 시작하기 전에 [6.2](#62-마이그레이션-프로세스-한계)를 읽으세요. **Full load
  only**에도 해당하는 절은 6.2의 맨 앞에 목록으로 있습니다.
- 도구를 AWS에 배포하기 전에 [6.3](#63-배포-한계-aws-호스팅-형태)을 읽으세요.

**이 페이지의 내용**

- [이 페이지에서 쓰는 용어](#이-페이지에서-쓰는-용어)
- [6.1 Aurora DSQL 기능 한계 (스키마가 이에 맞아야 함)](#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)
- [6.2 마이그레이션 프로세스 한계](#62-마이그레이션-프로세스-한계)
- [6.3 배포 한계 (AWS 호스팅 형태)](#63-배포-한계-aws-호스팅-형태)

## 이 페이지에서 쓰는 용어

- **격리(quarantine)**: Full Load가 Aurora DSQL이 거부한 행을 따로 빼 두고 나머지 행을 적재하는
  것입니다.
- **Dead letter**: CDC가 적용할 수 없어서 따로 빼 둔 변경입니다. CDC는 이 변경을 dead letter
  큐(**DLQ**)로 보내고 계속 진행합니다.
- **CDC 스택**: CDC 단계에서 배포하는 CDC 인프라입니다.
- **싱크(sink)**: CDC 스택에서 Aurora DSQL에 쓰는 부분입니다.
- **CHECKSUM**: Validation의 **Row count + checksum** 모드입니다. 행 수만이 아니라 값까지 비교합니다.
- **`54000`, `23505` 등**: Aurora DSQL이 반환하는 오류 코드(SQLSTATE)입니다.

## 6.1 Aurora DSQL 기능 한계 (스키마가 이에 맞아야 함)

아래는 Aurora DSQL이 지원하지 않거나 상한을 두는 항목입니다. 단, 첫 항목인 기본 키는 이 도구의 요구
사항입니다.

`TOO_MANY_COLUMNS`처럼 괄호 안에 적은 이름은 Evaluation이 보고하는 항목입니다. 항목별 자세한 대처 방법은
[§2.4](02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)에 있습니다. 서비스 한도는 [Aurora
DSQL 쿼터](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html)를 참고하세요.

### 마이그레이션을 막는 한계

Evaluation은 이런 객체를 마이그레이션을 막는 것(**Unsupported**)으로 분류합니다. 마이그레이션하기 전에
하나씩 해결하세요.

**MySQL과 PostgreSQL 소스**

| 한계 | 영향 | 할 일 |
|---|---|---|
| 기본 키가 있어야 합니다(`NO_PRIMARY_KEY`). 이 도구의 요구 사항이며, Aurora DSQL은 기본 키 없는 테이블도 만들 수 있습니다. | 도구가 그 테이블을 마이그레이션할 수 없습니다. Full Load, CDC, Validation이 모두 키를 기준으로 동작하기 때문입니다. | 소스에서 기본 키를 추가합니다. |
| 기본 키의 컬럼은 8개까지입니다(`TOO_MANY_KEY_COLUMNS`). | 키가 거부되어(`54011`) 아무것도 적재되지 않습니다. MySQL은 16개까지 허용합니다. | 소스에서 키의 컬럼을 줄입니다. |
| 테이블당 컬럼은 255개까지입니다(`TOO_MANY_COLUMNS`). | `CREATE TABLE`이 실패합니다(`54011`). | 소스에서 테이블을 나눕니다. |
| 데이터베이스당 테이블은 1,000개까지입니다(`TABLE_COUNT_LIMIT`). | `CREATE`가 실패합니다(`54000`). | 마이그레이션을 여러 클러스터로 나눕니다. |
| 데이터베이스당 스키마는 1,000개까지입니다(`SCHEMA_COUNT_LIMIT`). | 위와 같습니다. | 위와 같습니다. |
| 데이터베이스당 뷰는 5,000개까지입니다(`VIEW_COUNT_LIMIT`). | 위와 같습니다. | 위와 같습니다. |

테이블, 스키마, 뷰의 개수에는 타깃에 이미 있는 것도 포함됩니다. 하나라도 한도를 넘으면 준비도 점수가
**Blocked**로 표시됩니다.

**MySQL 소스만**

| 한계 | 영향 | 할 일 |
|---|---|---|
| 예약 이벤트가 없습니다(`EVENT_UNSUPPORTED`). | 마이그레이션되지 않습니다. | 스케줄을 데이터베이스 밖에서 실행합니다. 예를 들어 EventBridge Scheduler와 Lambda를 씁니다. |

**PostgreSQL 소스만**

| 한계 | 영향 | 할 일 |
|---|---|---|
| 사용자 정의 집계 함수와 윈도 함수가 없습니다. SQL이나 PL/pgSQL이 아닌 언어로 작성한 함수와 프로시저도 없습니다(`PROC_PLPGSQL`). | 마이그레이션되지 않습니다. | 기본 제공 함수를 쓰거나 애플리케이션에서 계산합니다. C, PL/Perl, PL/Python 루틴은 PL/pgSQL로 다시 작성합니다. |
| 행 수준 보안이 없습니다(`PG_ROW_LEVEL_SECURITY`). | Cut over 후에는 테이블에 접근할 수 있는 모든 역할이 모든 행에 접근합니다. | 각 정책을 애플리케이션에서 강제합니다. |
| 일부 컬럼 타입에는 대체 타입이 없습니다(`PG_UNSUPPORTED_TYPE`). | 복합(composite) 타입, pgvector, Aurora DSQL에 없는 타입의 도메인이 여기에 해당합니다. | 다른 타깃 타입을 고릅니다([§2.3](02-evaluation-and-schema-conversion.md#23-타입-매핑-참조)). |

**마이그레이션 사용자와 행 수준 보안.** 정책이 적용되는 사용자로는 마이그레이션할 수 없습니다. 일부 행만
복사되는 일을 막기 위해 도구가 거부합니다. 다음 중 하나를 쓰세요.

- 슈퍼유저.
- `BYPASSRLS` 속성이 있는 역할.
- 테이블의 소유자. 단, 테이블이 `FORCE ROW LEVEL SECURITY`를 쓰지 않아야 합니다.

### Cut over 후 동작이 달라지는 한계

Evaluation은 이런 항목을 검토 대상(**Review needed**)으로 표시합니다. 데이터는 마이그레이션되지만,
애플리케이션이나 타깃 스키마를 바꿔야 할 수 있습니다.

**MySQL과 PostgreSQL 소스**

| 한계 | 영향 | 할 일 |
|---|---|---|
| 트리거, 저장 프로시저, 함수는 마이그레이션되지 않습니다(`TRIGGER_UNSUPPORTED`, `PROC_PLPGSQL`). | Aurora DSQL은 이들을 지원하지만, 다시 만들기 전까지는 그 일을 대신하는 것이 없습니다. | SQL이나 PL/pgSQL로 다시 만듭니다. `TRUNCATE` 트리거는 `DELETE` 트리거로 바꿉니다. [규칙](#트리거와-루틴-다시-만들기)을 참고하세요. |
| 소스의 `CHECK` 제약 조건은 옮기지 않습니다(`CHECK_CONSTRAINT_DROPPED`). | 규칙이 강제되지 않습니다. | `CHECK`를 다시 추가하거나 애플리케이션에서 규칙을 강제합니다. |
| 인덱스의 컬럼은 8개까지입니다(`TOO_MANY_KEY_COLUMNS`). | 컬럼이 더 많은 인덱스는 빠집니다. MySQL은 16개까지 허용합니다. | 쿼리에 컬럼이 더 적은 인덱스가 필요한지 확인합니다. |
| 테이블당 인덱스는 기본 키를 포함해 24개까지입니다(`TOO_MANY_INDEXES`). | 23개를 넘는 보조 인덱스는 빠집니다. MySQL은 64개까지 허용합니다. | 적용하기 전에 유지할 보조 인덱스 23개를 고릅니다. |

- **빠진 인덱스.** Schema Conversion의 노트에 이름이 나옵니다. 그 인덱스를 쓰던 쿼리는 스캔으로
  실행됩니다. 빠진 인덱스가 `UNIQUE`였다면 유일성도 강제되지 않습니다.
- **Enum.** 도구는 enum 컬럼에 `CHECK … IN (…)`을 만들어 줍니다. 나중에 소스 enum에 값이 추가되면, 그
  값을 쓰는 행은 CDC에서 dead letter가 됩니다(`23514`).
  [§4.2](04-cdc-and-dsql-constraints.md#cdc-중-소스-스키마-드리프트-감지처리)를 참고하세요.

**MySQL 소스만**

| 한계 | 영향 | 할 일 |
|---|---|---|
| 공간 타입이 없습니다(`SPATIAL_TYPE`). | 값이 WKB 형식의 `bytea`로 저장됩니다. | 애플리케이션을 맞춥니다([§2.3](02-evaluation-and-schema-conversion.md#23-타입-매핑-참조)). |
| FULLTEXT 인덱스와 SPATIAL 인덱스가 없습니다(`UNSUPPORTED_INDEX_TYPE`). | 테이블과 데이터는 인덱스 없이 마이그레이션됩니다. | 그 검색을 Amazon OpenSearch Service 등 데이터베이스 밖으로 옮깁니다. |

**PostgreSQL 소스만**

| 한계 | 영향 | 할 일 |
|---|---|---|
| `EXCLUDE` 제약 조건이 없습니다(`PG_EXCLUSION_CONSTRAINT`). | 제약 조건이 만들어지지 않습니다. 규칙에 어긋나는 행도 받아들입니다. | 애플리케이션에서 규칙을 강제합니다. 동시에 쓰는 트랜잭션들이 같은 행 하나를 갱신하게 하세요. |
| `PERIOD` 외래 키가 없습니다(`PG_FK_PERIOD`). | 위와 같습니다. | 위와 같습니다. |
| `WITHOUT OVERLAPS` 키가 없습니다(`PG_TEMPORAL_KEY`). | 일반 키가 됩니다. 정확히 같은 값만 거부하고, 기간이 겹치는 값은 거부하지 않습니다. | 같은 방법으로 규칙을 강제합니다. |
| 지연 가능한(deferrable) 고유 키가 없습니다(`PG_DEFERRABLE_KEY`). | 키를 즉시 검사합니다. 그래서 키 값을 맞바꾸거나 번호를 다시 매기는 작업이 실패할 수 있습니다. | 값을 맞바꾸는 SQL 문을 바꿉니다. |
| 테이블 상속이 없습니다. | 부모와 각 자식이 별개의 테이블로 마이그레이션됩니다. | [상속 부모 테이블](#상속-부모-테이블)을 참고하세요. |
| 배열, `money`, 기하 타입, enum이 없습니다(`PG_UNSUPPORTED_TYPE`). | 대체 타입으로 마이그레이션됩니다. 아래를 보세요. | 애플리케이션을 맞춥니다([§2.3](02-evaluation-and-schema-conversion.md#23-타입-매핑-참조)). |
| 시퀀스는 `bigint`만 됩니다(`PG_STANDALONE_SEQUENCE`, `NON_KEY_SEQUENCE`). | 일부 시퀀스는 만들어지지 않습니다. 아래를 보세요. | 직접 만듭니다. |

- **`WITHOUT OVERLAPS` 기본 키.** 이런 키가 있는 큰 테이블을 적재하기 전에, 소스에서 키 컬럼에 btree
  인덱스를 추가하세요.
- **CDC를 쓸 때의 지연 가능한 기본 키**(`PG_DEFERRABLE_KEY`). 이런 키는 `REPLICA IDENTITY`가 될 수
  없습니다. 그래서 `REPLICA IDENTITY DEFAULT`인 테이블은 사전 점검에서 실패합니다. 키를
  `NOT DEFERRABLE`로 다시 만들거나 테이블을 `REPLICA IDENTITY FULL`로 설정하세요.
- **대체 타입.** 배열은 `jsonb`가 되고 `money`는 `numeric(23,4)`가 됩니다. 기하 타입과 enum은 `text`가
  됩니다.
- **도메인.** 테이블을 적용하기 전에 Aurora DSQL에 도메인을 만드세요.
- **어떤 컬럼도 소유하지 않는 시퀀스**(`PG_STANDALONE_SEQUENCE`). Cut over 전에 Aurora DSQL에 만드세요.
  `CACHE`는 1이거나 65536 이상이어야 합니다.
- **키가 아닌 `serial` 컬럼이나 identity 컬럼**(`NON_KEY_SEQUENCE`). 값을 생성하는 기능을 잃습니다.
  유지하려면 적용하기 전에 타깃 DDL에서 컬럼을 `bigint … AS IDENTITY`로 선언하세요. 타입은 나중에 바꿀
  수 없습니다. `CACHE` 규칙은 위와 같습니다.

#### 트리거와 루틴 다시 만들기

- **MySQL.** 트리거나 루틴을 PL/pgSQL로 다시 작성하세요. Aurora DSQL의 PL/pgSQL에는 `EXCEPTION` 블록,
  명시적 커서, `RAISE LOG`, `RAISE DEBUG`가 없습니다.
- **만드는 시점.** 트리거는 데이터 적재가 끝난 뒤에만 만드세요. CDC 마이그레이션이라면 cut over 시점에
  만듭니다([§4.4](04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)).
- **PostgreSQL의 `TRUNCATE` 트리거.** Aurora DSQL에는 `TRUNCATE`가 없으며 이런 트리거를 거부합니다. 문장
  단위 `DELETE` 트리거로 바꾸세요. `DELETE` 트리거는 모든 `DELETE`에서 실행되므로, 테이블을 비우는
  삭제에서만 동작하게 하세요.
- **소스에서 비활성화되었거나 replica 전용인 PostgreSQL 트리거**는 대신할 것을 만들 필요가 없습니다.

### 크기 한도

| 한계 | 넘으면 일어나는 일 |
|---|---|
| 컬럼 값 하나에 1 MiB(`OVERSIZED_LOB`) | Aurora DSQL이 값을 거부합니다(`54000`). Full Load는 그 행을 격리하고, CDC는 **DLQ**로 보냅니다. |
| 행 하나에 2 MiB | 위와 같습니다. |
| 쓰기 트랜잭션 하나에 10 MiB | 도구는 자신의 트랜잭션을 이 한도 안에서 유지합니다. 애플리케이션도 그렇게 해야 합니다. |
| 기본 키나 인덱스 하나의 컬럼을 합쳐 1 KiB | 그 행의 `INSERT`나 `UPDATE`가 실패합니다(`54000`, `key size too large`). |

**큰 값.** 적재 전에 크기를 확인하세요. 큰 객체는 데이터베이스 밖에 저장하거나, 캡처에서 컬럼을
제외하세요([§13.5](13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)).

**긴 키.** 1 KiB 한도는 DDL이 아니라 값을 기준으로 검사합니다. 그래서 키가 너무 긴 행만 실패합니다.
선언된 길이로 보아 한도를 넘을 수 있으면 변환이 경고하지만, 막지는 않습니다. `utf8mb4` 문자는 하나를
4바이트로 계산합니다. 실제로 가장 긴 키 값을 확인하세요.

> [!WARNING]
> CDC를 쓴다면 변경 이벤트가 4 MiB를 넘을 수 있는 컬럼을 제외하세요. 그런 이벤트 하나가 모든 테이블의
> CDC를 멈춥니다([§4.5](04-cdc-and-dsql-constraints.md#45-1-mib-값당-한도-그리고-dlq)).

**1 MiB 한도를 재는 기준**

| 타입 | 기준 | 예 |
|---|---|---|
| `json`, `jsonb` | [압축한 뒤의 크기](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-supported-data-types.html) | 1 MiB보다 큰 문서도 압축해서 1 MiB 아래가 되면 저장됩니다. |
| `text` | 압축한 뒤의 크기 | 테스트에서 JSON 형태의 1.5 MiB 값은 저장되었습니다. 무작위 문자로 된 1.05 MiB 값은 거부되었습니다. |
| `bytea` | 원래 크기 | 1.5 MiB 이미지는 거부됩니다. |

**오류 메시지**는 다음 중 하나입니다. 마지막 메시지에는 컬럼이 아니라 타입이 나옵니다.

- `maximum column size exceeded`
- `maximum row size exceeded`
- `datatype limit greater than 1048576 bytes not supported for <type>`

**Evaluation이 표시하는 컬럼**(`OVERSIZED_LOB`)

| 소스 | 손실 가능으로 보고 | 권고로 보고 |
|---|---|---|
| MySQL | `MEDIUMBLOB`, `LONGBLOB`, `MEDIUMTEXT`, `LONGTEXT`, `JSON` | 없음 |
| PostgreSQL | `bytea`, `json`, `jsonb` | `text`, 길이 없는 `varchar` |

### 다르게 동작하는 기능

| Aurora DSQL | 의미 |
|---|---|
| 파티션이 테이블 하나가 됩니다(`PARTITIONED_TABLE`, 조언만). | Aurora DSQL이 행을 직접 분산합니다. CDC를 쓴다면 cut over까지 파티션 관리 작업을 멈추세요. |
| `TRUNCATE`가 없습니다. | `DELETE`를 쓰세요. 트랜잭션당 최대 3,000행입니다. |
| 트랜잭션당 DDL 문은 하나, 변경하는 행은 3,000개까지입니다. | 더 큰 트랜잭션은 애플리케이션에서 나누세요. |
| 낙관적 동시성 제어를 씁니다. | `40001`로 실패한 트랜잭션은 애플리케이션이 재시도해야 합니다. |
| 비밀번호 대신 IAM 토큰을 씁니다. | 애플리케이션이 IAM 토큰으로 로그인해야 합니다. |
| 외래 키를 강제하며, 비용이 듭니다. | 아래를 보세요. |

`TRUNCATE` 대체, 트랜잭션 한도, 재시도, IAM 토큰은 도구가 하는 작업에서는 도구가 알아서 처리합니다.

**외래 키의 비용**

- 관련 테이블에 쓸 때마다 읽기가 추가됩니다.
- 동시 쓰기가 충돌하면 `40001`로 실패합니다. 트랜잭션을 재시도하세요.
- `CASCADE`, `SET NULL`, `SET DEFAULT`가 바꾸는 행도 트랜잭션당 3,000행 한도에 포함됩니다. 부모 하나에
  딸린 자식 수에 제한이 없다면 `NO ACTION`이나 `RESTRICT`를 쓰세요.
- PostgreSQL 18에서 `NOT ENFORCED`(`PG_FK_NOT_ENFORCED`)나 `PERIOD`(`PG_FK_PERIOD`)로 선언한 키는 만들지
  않습니다.

도구가 외래 키를 추가하는 시점은 [외래 키](#외래-키)를 참고하세요.

### 상속 부모 테이블

이 절은 `INHERITS`를 쓰는 PostgreSQL 테이블에 해당합니다. 부모**와** 모든 자식 테이블을 선택하고, 각
자식에 자체 기본 키를 추가하세요. PostgreSQL은 기본 키를 상속하지 않습니다.

테이블마다 자신의 행만 복사됩니다. 모든 행이 자식에 있다면 부모는 한 행도 적재하지 않습니다. 상속을
파티셔닝 용도로 쓸 때 흔히 그렇습니다.

사전 점검은 이런 부모마다 경고합니다. 그다음 동작은 마이그레이션 유형에 따라 다릅니다.

- **Full load + CDC**에는 영향이 없습니다. CDC가 Full Load의 스냅샷 지점에서 시작하기 때문입니다.
- **CDC only**는 스냅샷을 뜨므로 Start CDC가 거부됩니다(*CDC cannot snapshot a table that has
  inheritance child tables*). 부모의 체크를 해제하고 자식은 체크한 채로 두세요. 각 자식은 그대로 별개의
  테이블로 마이그레이션됩니다.

스냅샷을 뜨는 다른 Start CDC도
거부됩니다([§4.3](04-cdc-and-dsql-constraints.md#start-cdc가-차단될-때-postgresql-소스)).

## 6.2 마이그레이션 프로세스 한계

이 한계는 대부분 **Full load + CDC**와 **CDC only**에만 해당합니다. **Full load only**라면 다음 절만
읽으세요.

- [리전, 사전 요구사항, 비용](#리전-사전-요구사항-비용)
- [외래 키](#외래-키)
- [Aurora DSQL이 담을 수 없는 값](#aurora-dsql이-담을-수-없는-값)
- [MySQL의 0 날짜와 잘못된 날짜](#mysql의-0-날짜와-잘못된-날짜)
- [PostgreSQL 17과 18](#postgresql-17과-18)

### 리전, 사전 요구사항, 비용

- **단일 리전.** 소스, 타깃, CDC 파이프라인이 모두 같은 리전에 있어야 합니다. Aurora DSQL 클러스터를
  소스의 리전에 만드세요. 도구는 Aurora DSQL을 제공하는 모든 리전에서 동작합니다.
- **CDC는 배포되어 있는 동안 과금됩니다.** MSK Serverless, MSK Connect, 그리고 NAT 게이트웨이를
  만들었다면 그 비용이 듭니다. Stop CDC를 해도 MSK Serverless 요금은 멈추지 않습니다. Cut over 후에
  **Delete CDC infrastructure**를 실행하세요. Full Load만 하면 스트리밍 인프라를 만들지 않습니다.
- **CDC에는 소스 설정이 필요합니다.** 설정이 갖춰질 때까지 사전 점검이 CDC를 막습니다. Full Load만 하면
  아무것도 필요 없습니다. 설정 방법은 [§1.6](01-setup.md#16-cdc를-위한-소스-준비)에 있습니다.

| 소스 | CDC에 필요한 설정 |
|---|---|
| MySQL | 전체 행 이미지를 기록하는 ROW 형식 바이너리 로그, 복제 권한, 더 긴 binlog 보존 기간 |
| PostgreSQL | `wal_level=logical`, 복제 사용자, writer 엔드포인트, 사용할 수 있는 `REPLICA IDENTITY` |

#### PostgreSQL: 복제 슬롯과 `REPLICA IDENTITY`

**비활성 복제 슬롯은 소스에 WAL을 계속 쌓아 두며**, 소스의 디스크를 가득 채울 수 있습니다. 슬롯의
`wal_status`를 지켜보세요. CDC 인프라가 더 이상 필요 없으면 삭제하세요. CDC 인프라를 배포한 적이 없어도
Full Load가 만든 슬롯은 남아 있습니다. **Start over**로 삭제하세요
([§1.6](01-setup.md#복제-슬롯-지켜보기)).

복제하는 모든 테이블에 사용할 수 있는 `REPLICA IDENTITY`가 있어야 합니다. 파티션된 테이블은 모든
파티션에도 있어야 합니다.

| 설정 | 쓸 수 있는 조건 |
|---|---|
| `DEFAULT` | 테이블에 `DEFERRABLE`이 아닌 유효한 기본 키가 있습니다. |
| `USING INDEX` | 고유 인덱스가 유효합니다. |
| `FULL` | 어떤 테이블이든 됩니다. 단, PostgreSQL 18에서 생성 컬럼이 있는 테이블은 예외입니다. |

사용할 수 있는 identity가 없는 테이블은 사전 점검과 Full Load가 거부합니다. 소스에서 아무것도 바꾸기
전에 거부하며, 실행할 SQL 문을 알려 줍니다.

**PostgreSQL 18에서는** identity에 생성 컬럼이 들어 있으면 안 됩니다. 그래서 생성 컬럼이 있는 테이블의
`FULL`과, 생성 컬럼이 들어 있는 키는 쓸 수 없습니다. 이를 어기면 테이블이 publication에 들어간 뒤부터
소스가 그 테이블의 모든 `UPDATE`와 `DELETE`를 거부합니다.

### CDC를 새 시작 지점으로 옮기기

CDC는 **시작 지점**부터 스트리밍합니다. 시작 지점은 Full Load가 기록한 위치(**Automatic**)이거나, 직접
고른 위치(**Manual**, MySQL)입니다.

이 페이지에서 설명하는 문제 중 일부는 CDC를 더 나중 지점에서 시작해야만 해결됩니다. Start CDC나 Retry CDC는
같은 변경을 다시 읽으므로 해결되지 않습니다.

> [!WARNING]
> Manual 시작 지점을 쓰면 CDC가 멈춘 곳과 새 지점 사이의 변경은 복제되지 않습니다. 그 사이에 바뀐
> 테이블을 모두 다시 적재하거나 바로잡으세요.

**CDC를 새 시작 지점으로 옮기려면**

1. CDC 단계에서 **Stop CDC**를 선택합니다.
2. CDC 스택이 스트리밍한 적이 있으면 **Delete CDC infrastructure**를 선택하고 다시 배포합니다. 새 스택의
   토픽은 비어 있습니다. 한 번이라도 시작했던 스택은 스트리밍한 것으로 봅니다. CloudFormation이 그
   Start를 롤백했더라도 마찬가지입니다.
3. 캡처하는 테이블의 정의가 바뀌었으면 [아래 절차](#바뀐-테이블-정의-갱신하기)로 갱신합니다.
4. 시작 지점을 정합니다.
   - **Full load + CDC:** 모든 테이블에 대해 **Drop & reload**로 **Re-run Full Load**를 선택합니다.
     기본값인 *Append*를 그대로 두지 마세요. *Append*는 이전 행을 그대로 두므로 그 사이의 update와
     delete가 빠집니다.
   - **CDC only, MySQL:** **Manual**, **Fetch current position**, **Use this start point**를 차례로
     선택합니다. 그 사이에 바뀐 행은 Aurora DSQL에서 바로잡습니다.
   - **CDC only, PostgreSQL:** 정할 것이 없습니다. 다음 Start CDC가 선택한 모든 테이블을 다시
     복사합니다. 그동안 소스에서 삭제된 행은 Aurora DSQL에 남으며, Validation이 EXTRA 행으로 보고합니다.
5. **Start CDC**를 선택합니다.
6. **Row count + checksum**으로 Validation을 실행합니다.

**테이블 몇 개만 다시 적재할 때는 이 절차가 필요 없습니다.** **Reload specific tables**와 **Retry
unfinished tables**는 원래 시작 지점을 유지하므로, CDC를 멈추면 바로 실행할 수 있습니다. 자세한 내용은
[§3.5](03-full-load.md#새-시작-지점에는-새-cdc-토픽이-필요합니다)에 있습니다.

#### 바뀐 테이블 정의 갱신하기

1. 1단계(Evaluation)를 다시 실행합니다.
2. Schema Conversion에서 테이블을 갱신합니다. DDL이나 키를 편집한 테이블은 그 편집이 유지되므로, 다시
   편집하거나 초기화하세요.
3. 삭제되거나 이름이 바뀐 컬럼이 있으면 먼저 Aurora DSQL에서 그 컬럼을 삭제하거나, 테이블을
   **Replace**로 적용합니다.

#### MySQL의 Full load + CDC: 바뀐 테이블만 다시 적재하기

**Full load + CDC**에서도 4단계에서 **Manual**을 쓸 수 있습니다. 그러면 그 사이에 바뀐 테이블만 **Drop &
reload**로 다시 적재하면 됩니다.

다시 적재하면 시작 지점이 **Automatic**으로 돌아갑니다. Start CDC 전에 **Manual**을 다시 선택하세요.
가져온 지점은 유지됩니다.

#### 2단계를 건너뛰면

이전 스택의 토픽에 남은 오래된 변경이 다시 적재한 테이블을 덮어쓸 수 있습니다. 그래서 도구가 진행을
거부합니다.

- **Full load + CDC**에서는 Full Load 단계가 재실행을 거부합니다.
- MySQL에서는 마이그레이션 유형과 상관없이 Start CDC가 더 새로운 시작 지점을 거부합니다.

**Full load only** 유형에는 CDC 단계가 없습니다. 스택을 삭제하려면 먼저 CDC 유형으로 바꾸세요.

**PostgreSQL.** Start CDC는 Full Load가 무엇을 기록했든 스택 자체의 복제 슬롯에서 이어 갑니다. 아직
적용하지 않은 변경이 CDC 토픽에 남아 있는 동안에만 빈틈이 없습니다.

소스 커넥터가 한 번도 스트리밍하지 않았다면, 먼저 선택한 모든 테이블을 다시 복사합니다. 다시 적재한 뒤
이 복사 전까지 소스에서 삭제된 행은 Aurora DSQL에 남습니다. Validation이 이를 EXTRA 행으로 보고합니다.

### CDC 파이프라인 하나가 캡처할 수 있는 테이블

일부 테이블 이름이나 너무 많은 테이블 수는 CDC를 막습니다. Deploy CDC infrastructure와 Start CDC는
무엇이든 만들기 전에 이런 캡처를 거부합니다. 이름 규칙은 Retry CDC도 확인합니다. **Full load +
CDC**에서는 토픽 이름이나 테이블 수에 문제가 있으면 Full Load 단계가 경고하지만, 적재는 그대로
진행됩니다.

#### 테이블 이름

CDC는 데이터베이스, 스키마, 테이블 이름으로 Kafka 토픽 이름을 만듭니다. 이런 이름에는 ASCII 영문자,
숫자, `_`, `-`를 쓸 수 있습니다. 테이블 이름에만 있는 `.`도 버전 0.1.589 이상이 배포한 CDC 인프라에서는
쓸 수 있습니다. MySQL의 `shop`.`orders.v2`와 PostgreSQL의 `app."orders.v2"`가 그 예입니다.

| CDC가 캡처할 수 없는 것 | 표시되는 내용 | 할 일 |
|---|---|---|
| 공백 등 그 밖의 문자가 있는 이름 | *Table names CDC cannot stream*. Evaluation에서는 `CDC_TOPIC_NAME`(조언만)입니다. | 테이블을 CDC에서 빼거나, 마이그레이션 전에 소스에서 이름을 바꿉니다. |
| 이름이 `.`과 `_`만 다른 두 테이블 | 위와 같습니다. | 둘 중 하나만 캡처합니다. |
| 이름에 `.`이 있는 데이터베이스나 스키마의 테이블 | **Unsupported**(`DOTTED_SCHEMA_NAME`). 도구의 어느 단계도 지원하지 않습니다. | 데이터베이스나 스키마의 이름을 바꾸거나, 그 테이블과 뷰를 마이그레이션에서 뺍니다([§2.4](02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)). |
| 데이터베이스, 테이블, 캡처하는 컬럼 중 하나의 이름이 63바이트를 넘는 MySQL 테이블 | *Names over 63 bytes CDC cannot stream*. Evaluation에서는 `IDENTIFIER_LENGTH`입니다. | 소스에서 이름을 줄이거나, 컬럼을 제외하거나, 테이블을 Full load only로 마이그레이션합니다. |
| 이름에 `?`, `%`, `$`, `+`, `/`, `\` 중 하나가 있는 PostgreSQL 데이터베이스 | *CDC cannot read a PostgreSQL database whose name contains one of these characters* | 소스에서 데이터베이스의 이름을 바꾸거나, Full load only로 마이그레이션합니다. |

- **보이지 않는 문자**는 코드 포인트로 표시됩니다(`<U+0020>`, `<U+200B>`).
- **`.`과 `_`만 다른 이름.** `shop.orders.v2`와 `shop.orders_v2`, `app.v2_users`와 `app_v2.users`가 그
  예입니다.
- **이름에 `.`이 있는 데이터베이스나 스키마**는 전체 이름이 같은 다른 곳의 테이블도 막을 수 있습니다.
  예를 들어 `shop`의 `orders.v2`와 `shop.orders`의 `v2`는 둘 다 `shop.orders.v2`입니다.
- **63바이트를 넘는 이름.** Aurora DSQL은 이런 이름을 잘라 냅니다. 그러면 CDC가 원래와 다른 값을
  저장해도 드러나지 않을 수 있습니다. 제외한 컬럼이나 STORED 생성 컬럼은 해당하지 않습니다.

#### 테이블 수

이름이 보통 길이라면 CDC 스택 하나가 약 80–160개의 테이블을 캡처합니다. Full load only에는 이런 한도가
없습니다. 테이블이 더 많으면 다음 메시지 중 하나가 표시됩니다.

- *Too many tables for one CDC pipeline*
- *Possibly too many tables for one CDC pipeline*: 최악의 경우에만 한도를 넘을 때 표시됩니다.

캡처하는 테이블을 줄이거나 Full load only를 사용하세요. 이름이 짧을수록 더 많은 테이블이 들어갑니다.

| `database.table` 또는 `schema.table`의 평균 길이 | 15바이트 | 20바이트 | 30바이트 | 40바이트 |
|---|---|---|---|---|
| 테이블 수(약) | 155 | 130 | 100 | 80 |

다른 길이 L의 경우에는 약 4,097 ÷ (L + 11)개입니다. 테이블 목록은 CloudFormation 파라미터 하나로
전달되는데, CloudFormation은 파라미터 값을 4,096바이트로 제한합니다.

#### CDC에서 뺀 테이블 마이그레이션하기

1. 테이블을 CDC에서 뺍니다.
   - **Full load + CDC**에서는 테이블을 적재한 뒤, CDC를 시작하기 전에 체크를 해제합니다. 테이블은
     적재된 그대로 Aurora DSQL에 남고, CDC와 Validation은 그 테이블을
     건너뜁니다([§13.7](13-excluding-tables-and-columns.md#full-load-후-테이블-집합-바꾸기-full-load--cdc)).
   - **CDC only**에서는 CDC 인프라를 배포하기 전에 선택을 해제합니다.
2. 그 테이블에 대한 쓰기가 멈추면 별도의 **Full load only** 마이그레이션으로 복사합니다.

#### 이전 Start CDC가 남긴 토픽

같은 클러스터에서 이전 실행이 남긴 토픽이 새 토픽과 충돌할 수 있습니다. 예를 들어 Start over 후 다른
테이블 집합을 쓸 때 그렇습니다. 그러면 Start CDC가 커넥터를 만드는 중에 실패하고, CloudFormation이 업데이트를
롤백합니다.

오류나 활동 로그에 토픽 이름이 나옵니다. 0.1.589 이전 버전이 배포한 CDC 인프라에서는 활동 로그에 나오지
않을 수 있습니다. 해결하려면 CDC 인프라를 삭제하고 다시 배포하세요.

#### 나누어 읽은 MySQL 테이블

**Full load + CDC** 실행에서 *Reader shards per large table*을 2 이상으로 설정했을 때만 해당합니다.
이때는 테이블의 부분마다 스냅샷이 따로 있습니다. 그래서 CDC가 그 테이블을 재생하기 전까지는 어떤 행이 두
번 있거나 아예 없을 수 있습니다. 행 수는 같을 수 있으므로 CHECKSUM에서만 드러납니다.

그래서 도구는 이런 테이블에 대해 다음 동작을 거부합니다.

| 거부하는 동작 | 풀리는 조건 |
|---|---|
| 테이블 체크 해제 | 리더 하나로 다시 적재합니다(**Drop & reload**). |
| **Full load only**로 전환하거나 더 나중의 CDC 시작 지점 사용 | 리더 하나로 다시 적재하거나, CHECKSUM 검증에서 그 테이블이 일치합니다. |

전체 규칙은 [§3.8](03-full-load.md#나누어-읽은-테이블에는-cdc의-재생이-필요합니다mysql)에 있습니다.

### 기본 키 변경과 고유 값

이 절은 기본 키 외에 고유 인덱스가 있는 테이블에 해당합니다. CDC는 서로 관련된 두 변경을 어느 순서로든
적용할 수 있습니다. 순서가 바뀌면 두 번째 행이 첫 번째 행이 아직 갖고 있는 값과 충돌합니다. Aurora
DSQL은 그 변경을 거부합니다(`23505`).

소스의 두 가지 변경이 원인이 될 수 있습니다.

- **기본 키의 `UPDATE`.** CDC는 이를 이전 키의 delete와 새 키의 insert로 복제합니다.
- **한 행에서 다른 행으로 넘어가는 고유 값.** 예를 들어 한 사용자가 쓰던 이메일 주소를 다른 사용자가
  이어서 쓰는 경우입니다.

순서는 테이블의 토픽에 파티션이 둘 이상일 때만 바뀔 수 있습니다. 캡처하는 테이블이 8개 미만이거나
테이블이 클 때 그렇습니다.

**CDC는 먼저 기다립니다.** 거부된 변경과 같은 파티션의 이후 변경을 모두 보류하고, 다른 행의 변경이
적용될 때까지 최대 **5분**을 기다립니다. 다른 파티션은 계속 흐릅니다. 기다리는 상황은 그 테이블의 Stream
lag에 나타납니다.

[재키잉](#재키잉된-postgresql-테이블)되지 않은 테이블에서는, 같은 행의 이후 변경이 보류 중인 변경을
완전히 대체하면 CDC가 보류 중인 변경을 건너뜁니다.

다음 경우에는 **그래도 dead letter가 됩니다**(*a unique constraint rejected the row*, 인덱스 이름 포함).

- 값을 비우는 변경이 5분 넘게 뒤처져 있습니다.
- 스트림 밖에서 쓴 값이 타깃에 이미 있습니다.
- 두 변경이 서로를 기다립니다. 값이 여러 행을 거쳐 넘어가는 경우나, PostgreSQL 트랜잭션이 `DEFERRABLE`
  고유 제약 조건 아래에서 값을 맞바꾼 경우가 그 예입니다.
- 재시작 후 이전 변경이 재생됩니다. 이때 같은 행의 이후 변경이 이미 쓴 값과 충돌합니다.
- 재키잉된(Composite key) 테이블에서 그 행의 이후 변경이 이미 충돌을 해소했습니다. 타깃은 결국 올바른
  상태가 됩니다.
- 소스에서 `UNIQUE` 인덱스를 삭제하거나 완화했습니다. Aurora DSQL에서도 인덱스를 삭제하세요. **Full load +
  CDC**라면 다시 적재하기 전에 1단계(Evaluation)를 다시 실행하세요.

**Dead letter가 생긴 테이블을 복구하려면**

1. **Stop CDC**를 선택합니다.
2. Full Load 단계에서 테이블을 **Drop & reload**로 다시 적재합니다. **CDC only**라면 Aurora DSQL에서
   행을 직접 바로잡습니다.
3. **Start CDC**를 선택합니다.
4. 테이블을 CHECKSUM으로 검증합니다. 일치할 때까지 Cut over가 기다립니다. 일치하면 CDC 단계에 *Verified
   by CHECKSUM*으로 표시됩니다.

#### 재키잉된 PostgreSQL 테이블

다음 두 경우에 테이블이 **재키잉**(re-keyed)됩니다.

- Schema Conversion에서 **Composite key**를 선택했습니다.
- 타깃 키를 편집해 소스 기본 키에 없는 컬럼을 추가했습니다.

PostgreSQL 소스에서 재키잉된 테이블은 **CDC를 실행하는 내내 `REPLICA IDENTITY FULL`이어야 합니다.**
테이블과 모든 파티션에 설정하세요. 나중에 만든 파티션은 `DEFAULT`로 시작하므로, 거기에도 설정하세요.

> [!WARNING]
> FULL이 아니면 `DELETE`가 오류도 dead letter도 없이 Aurora DSQL에 행을 남길 수 있습니다. 추가한 키
> 컬럼을 바꾸는 `UPDATE`는 dead letter가 되고, 이전 행이 그대로 남습니다.

**도구가 확인하는 방법**

- FULL이 아니면 사전 점검이 Start CDC를 막습니다.
- CDC가 실행되는 동안 도구가 최대 2분에 한 번 설정을 다시 읽습니다. Data Migration, Validation, Cut over
  단계 중 하나가 열려 있을 때만 읽습니다.
- 설정이 FULL에서 바뀌면 빨간 알림을 표시하고 Cut over를
  보류합니다([§5.6](05-validation.md#56-재키잉된-postgresql-테이블과-cut-over)).
- 두 번의 읽기 사이에 바뀌었다가 되돌아온 것은 보지 못합니다.
- 앱을 재시작하면 Connect 단계에서 소스를 다시 연결한 뒤에야 다시 읽습니다.

**PostgreSQL 18.** 생성 컬럼이 있는 재키잉된 테이블은 FULL을 쓸 수 없으므로, 도구가 아무것도 쓰지 않고
거부합니다. Schema Conversion에서 **Keep source PK**로 되돌린 뒤 다시 적재하세요. CDC only라면 **Start
over**로 다시 마이그레이션하세요.

### CDC 중 소스 스키마 변경

**CDC는 데이터를 복제하며 DDL은 복제하지 않습니다.** Aurora DSQL에서 대응하는 변경을 직접 하세요.

| 소스 변경 | Aurora DSQL에서 할 일 |
|---|---|
| 컬럼 추가 또는 이름 변경 | CDC 단계의 **Fix target schema…** 버튼을 사용합니다. |
| NULL을 허용하게 된 컬럼 | `ALTER TABLE … ALTER COLUMN … DROP NOT NULL`을 실행합니다. |
| 타입 또는 키 변경 | CDC를 멈춘 상태에서 테이블을 다시 만듭니다(**Replace** 후 **Drop & reload**). CDC only라면 [§4.2](04-cdc-and-dsql-constraints.md#cdc-중-소스-스키마-드리프트-감지처리)를 참고하세요. |
| 테이블의 `TRUNCATE` | **Drop & reload**로 남은 행을 지웁니다. CDC only라면 직접 지웁니다. 그런 다음 CHECKSUM으로 검증합니다. `TRUNCATE`는 dead letter가 되고, Cut over가 보류됩니다. |
| 파티션 관리 작업 | Cut over까지 멈춥니다. 아래를 보세요. |

CDC가 스트리밍하는 동안에는 Schema Conversion에서 테이블을 적용할 수 없습니다. **Replace**도
마찬가지입니다.

**파티션 관리 작업은 보고되지 않습니다.** 남거나 빠진 행은 Validation에서만 드러납니다. 다음
SQL 문이 해당합니다.

- **MySQL:** `TRUNCATE PARTITION`, `DROP PARTITION`.
- **PostgreSQL:** 파티션의 drop, detach, truncate, 그리고 행이 들어 있는 파티션의 attach.

#### 도구가 대신 찾아 주는 변경

일부 변경은 dead letter를 남기지 않습니다. NULL을 허용하는 컬럼의 삭제나 테이블 이름 변경이 그 예입니다.
도구는 캡처하는 테이블의 정의를 다시 읽어 이런 변경을 찾습니다. CDC 모니터, Validation, Cut over 중
하나가 열려 있는 동안 최대 5분에 한 번 읽습니다. 차이가 있으면 Cut over를
보류합니다([§5.7](05-validation.md#57-소스-스키마-변경과-cut-over)).

다음은 보지 못합니다.

- 두 번의 읽기 사이에 되돌린 변경.
- 이 페이지들이 하나도 열려 있지 않을 때 일어난 변경. 다음에 읽을 때 드러납니다.
- MySQL에서 같은 모양으로 다시 만든 테이블(`DROP TABLE` 후 `CREATE TABLE`).
- PostgreSQL enum에 추가된 값.
- 기본값, 주석, collation, 인덱스, 생성 컬럼의 식.
- 컬럼 순서 변경과 문자 집합 변환.
- 도구가 테이블을 처음 확인할 때 이미 1단계 인벤토리에 들어 있던 변경.
- 앱을 재시작한 뒤 Connect 단계에서 소스를 다시 연결할 때까지 일어난 모든 변경.

그러므로 테이블에 DDL을 실행했다면 CHECKSUM으로 검증하세요.

#### PostgreSQL: CDC를 멈춘 동안의 DDL

Aurora DSQL에 같은 변경을 하고, Cut over 전에 테이블을 CHECKSUM으로 검증하세요.

PostgreSQL 변경 스트림(`pgoutput`)에는 DDL이 없습니다. 그래서 CDC가 다시 이어질 때, 밀린 변경에 테이블의
현재 키와 NULL 규칙을 적용할 수 있습니다. DDL 이전에 일어난 변경도 마찬가지입니다. 이런 일이 있었는지는
도구가 알려 줄 수 없습니다.

#### MySQL: 시작 지점과 Start CDC 사이의 DDL

시작 지점부터 첫 Start CDC까지는 캡처하는 테이블에 DDL을 실행하는 일을 피하세요. CDC가 이전 행을
테이블의 현재 정의로 읽고, 값을 위치 순서대로 컬럼에 대응시키기 때문입니다.

| 시작 지점 이후의 변경 | CDC를 시작했을 때의 영향 |
|---|---|
| 컬럼 추가, 삭제, 이름 변경 | Start할 때마다 커넥터가 멈춥니다. |
| 타입 변경, 순서 변경, 삭제한 컬럼을 다른 컬럼으로 대체, 문자 집합 변환 | CDC가 다른 컬럼의 값이나 NULL을 **오류 없이** 씁니다. |

다음 Start가 해당합니다.

- Full Load 워터마크나 Manual 지점에서 시작하는 첫 Start.
- CDC 인프라를 삭제하고 다시 배포한 뒤의 첫 Start.

그래서 Start CDC는 캡처하는 각 테이블을 시작 지점에 기록된 정의와 비교합니다.

| 결과 | 조건 |
|---|---|
| **거부** | 테이블이 바뀌었습니다(*Captured tables changed since the CDC start point*). 정수 타입을 넓히거나 `ENUM` 값을 추가한 것도 해당합니다. |
| **거부** | 도구가 소스를 읽을 수 없습니다. Connect 단계에서 소스를 다시 테스트하세요. |
| **허용** | `CHAR`, `VARCHAR`, `VARBINARY`의 길이나, 스케일이 같은 `DECIMAL`의 정밀도만 바뀌었습니다. Aurora DSQL의 컬럼을 넓혀야 할 수는 있습니다. |
| **경고만** | 시작 지점에 기록된 정의가 없습니다. 직접 입력한 위치가 그 예입니다. |

거부된 뒤 계속하려면 [CDC를 새 시작 지점으로 옮기세요](#cdc를-새-시작-지점으로-옮기기).

이 비교는 다음을 보지 못합니다.

- CDC가 캡처하지 않는 테이블의 컬럼 이름 변경.
- 커넥터가 시작되는 동안 일어난 변경. 커넥터가 자동으로 재시작할 때도 Stop CDC 전까지는 같은 위험이
  있습니다.

#### MySQL: CDC를 멈춘 동안의 DDL

**Stop CDC 후의 재시작은 다릅니다.** 기록된 위치에서 이어 가며, CDC를 멈춘 동안의 DDL을 순서대로
반영합니다. 그 DDL의 후속 조치는 [이 절의 첫 번째 표](#cdc-중-소스-스키마-변경)를 따르세요. 기록된
스키마 히스토리가 없으면 Start가 실패하고 그렇다고 알려 줍니다.

**없어진 스키마 히스토리를 다시 만들려면**

1. **Stop CDC**를 선택합니다. 또는, 커넥터가 아직 목록에 남아 있으면 **Clean up leftover connector**를
   선택합니다.
2. **Start CDC**를 선택합니다. 이 Start는 위의 비교를 원래 시작 지점을 기준으로 다시 합니다.

### MySQL `gtid_mode`

**`gtid_mode`는 Full Load 전에 정하고 cut over까지 유지하세요.** CDC가 시작 지점을 찾는 방법이 이 값에
따라 달라집니다.

| `gtid_mode` | CDC가 시작하는 곳 |
|---|---|
| `ON` | 시작 지점과 함께 기록된 GTID 셋. binlog 위치는 무시합니다. |
| 그 밖의 값 | binlog `file:position`. |

한 방식으로 기록한 시작 지점을 다른 방식에서 항상 쓸 수 있는 것은 아닙니다. MySQL이 커넥터를 멈추거나,
변경을 오류 없이 건너뛸 수 있습니다.

> [!WARNING]
> CDC가 스트리밍하는 동안에는 `gtid_mode`를 바꾸지 마세요. 커넥터가 다음에 자동으로 재시작할 때
> 적용되어, 변경을 오류 없이 건너뛸 수 있습니다. 도구는 이를 막을 수 없습니다. 먼저 Stop CDC를 하세요.

#### Start CDC가 시작 지점을 거부할 때

`gtid_mode=ON`인 소스에서 Start CDC는 쓸 수 없는 시작 지점을 거부합니다(*Start CDC blocked: …*).

| 시작 지점 | 할 일 |
|---|---|
| GTID 셋이 없습니다. 직접 입력한 위치가 그 예입니다. | **Fetch current position**을 선택합니다. 위치와 GTID 셋을 함께 기록합니다. 또는 소스가 정확히 그 위치까지 실행한 GTID 셋을 입력합니다. |
| `gtid_mode`가 `ON`이 아닐 때 기록되었거나, 그때 스택이 마지막으로 실행되었습니다. | cut over까지 `gtid_mode`를 `ON_PERMISSIVE`로 되돌리고 CDC를 다시 시작합니다. 또는 [CDC를 새 시작 지점으로 옮깁니다](#cdc를-새-시작-지점으로-옮기기). |
| 소스가 실행한 적이 없는 GTID 셋입니다. | [CDC를 새 시작 지점으로 옮깁니다](#cdc를-새-시작-지점으로-옮기기). |
| GTID 셋 이후의 바이너리 로그가 이미 삭제(purge)되었습니다. | binlog 보존 기간을 늘린 뒤 [CDC를 새 시작 지점으로 옮깁니다](#cdc를-새-시작-지점으로-옮기기). |
| 도구가 `gtid_mode`나 GTID 셋을 확인할 수 없습니다. 소스가 연결되어 있지 않거나 읽기가 실패했습니다. | Connect 단계에서 소스를 다시 테스트한 뒤 Start CDC를 다시 실행합니다. |

- **GTID 셋이 없으면** MySQL이 보관 중인 바이너리 로그 전체를 다시 보내게 됩니다.
- **`gtid_mode`가 `ON`이 아닐 때 기록되었으면** Stop CDC 후의 재시작도 거부됩니다.

#### 시작 지점을 다시 쓰거나 편집하기

- **새 스택은 갖고 있는 시작 지점에서 정확히 시작합니다.** 그 지점을 기록할 때 `gtid_mode`가 `ON`이었고
  그 뒤로도 계속 `ON`이었다면 다시 쓸 수 있습니다. 그렇지 않으면 새 지점을 가져오세요.
- **Fetch current position 후에 위치를 편집하면** GTID 셋이 지워집니다.
- **GTID 셋을 편집하면** 기록된 테이블 정의가 지워집니다. 그러면 Start CDC는 바뀐 테이블에 대해 경고만
  할 수 있습니다.
- **형식.** GTID 셋은 `<server UUID>:<interval>` 형식으로 입력하고 쉼표로 구분합니다. 따옴표나 붙여 넣은
  `SET` 문이 있으면 `gtid_mode`와 상관없이 Start CDC가 거부합니다. 예:

  ```
  3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100
  ```

### CDC가 파싱하지 못하는 MySQL DDL 문

CDC는 커넥터(Debezium)가 파싱하지 못하는 DDL 문을 만나면 그 DDL 문 바로 앞에서 멈춥니다. **Retry CDC**를
하거나, 멈춘 뒤 **Start CDC**를 해도 같은 곳에서 다시 멈춥니다. CDC 단계에 원인이 나오고, 그 DDL 문의
앞부분이 표시됩니다. 따옴표로 묶인 값은 가려집니다.

서버의 어느 데이터베이스에서 실행한 DDL 문이든 원인이 될 수 있습니다. CDC는 시작 지점 이후의 모든 DDL 문을
읽기 때문입니다. 저장 루틴, 트리거, 뷰, 계정에 관한 DDL 문도 포함됩니다.

**계속하려면** [CDC를 그 DDL 문 이후의 새 시작 지점으로 옮기세요](#cdc를-새-시작-지점으로-옮기기). 커넥터
로그의 *binlog reader near position*은 쓰지 마세요. 실패한 DDL 문이 시작되는 위치입니다. 그 DDL 문을 건너뛸 수는
없습니다. 건너뛰면 이후의 행이 오류 없이 잘못된 컬럼에 들어갈 수 있기 때문입니다.

다음 두 경우에는 새 시작 지점만으로 해결되지 않습니다.

- **테이블의 정의 자체에 지원하지 않는 구문이 있습니다.** CDC는 이런 Start를 할 때마다 정의를 다시
  읽습니다. 소스에서 정의를 바꾼 뒤 **Stop CDC**와 **Start CDC**를 선택하세요. 또는 그 서버를 Full load
  only로 마이그레이션하세요.
- **그 DDL 문이 다시 실행됩니다.** 예약된 작업이나 스키마 마이그레이션 도구가 실행하는 경우입니다. 실행될
  때마다 CDC가 멈추므로, cut over까지 그 작업을 중지하세요.

PostgreSQL 소스에는 해당하지 않습니다.

### 외래 키

도구는 적재가 끝난 뒤에, CDC 마이그레이션이라면 cut over 시점에 외래 키를 추가합니다. `NOT VALID`로
추가하고, 그다음 Aurora DSQL이 적재된 행을
검증합니다([2장](02-evaluation-and-schema-conversion.md#외래-키)). 대신 애플리케이션에서 무결성을
강제하려면 Schema Conversion에서 **Preserve foreign keys**를 끄세요.

**PostgreSQL.** 키는 `MATCH FULL`, `DEFERRABLE`, `INITIALLY DEFERRED`를 유지합니다.
`NOT ENFORCED`(PostgreSQL 18)로 선언한 키와 `FOREIGN KEY … PERIOD` 키는 만들지 않습니다.

#### Aurora DSQL이 검증하지 못한 키

이런 키는 **`NOT VALID` 상태로 남습니다.** 그래도 새로운 쓰기에는 모두 강제됩니다. 부모가 없는 행을
쓰거나 아직 참조되는 부모를 삭제하면 거부됩니다(`23503`). 이미 있는 행은 검사하지 않습니다. 그런 행을
삭제하거나 다른 컬럼을 바꾸는 것은 가능합니다.

해결하려면 트랜잭션당 최대 3,000행씩 행을 고친 뒤 **Validate again**을 선택하세요. MySQL 소스라면 그
검사 없이 cut over할 수도 있습니다.

#### CDC를 쓸 때의 MySQL cascade 동작

**MySQL의 cascade 동작은 CDC로 복제되지 않습니다**(`FK_CASCADE_CDC_GAP`, **Review needed**). MySQL은
`CASCADE`, `SET NULL`, `SET DEFAULT`를 엔진 안에서 실행하며, binlog에는 전혀 기록하지 않습니다.

예를 들어 주문 하나를 삭제하면 MySQL은 `ON DELETE CASCADE`로 주문 상세 행도 삭제합니다. CDC는 Aurora
DSQL에서 주문만 삭제하고, 주문 상세 행은 그대로 남습니다.

- **나타나는 현상.** Cut over 때 자식 행 때문에 키 검증이 실패합니다. Validation의 고아 행 검사도 이
  행을 보고합니다. **I've cut over to DSQL** 버튼은 키가 검증되거나, 그 검사 없이 cut over하기로 선택할
  때까지 기다립니다.
- **할 일.** Cascade 동작에 맡기지 말고, 애플리케이션이 SQL 문으로 자식 행을 직접 바꾸게 하세요. 최종
  비교 전에 소스 쓰기를 멈추세요.

### Aurora DSQL이 담을 수 없는 값

**타깃 컬럼이 정확히 담을 수 없는 값은 변환하지 않고 거부합니다.** Full Load는 그 테이블의 적재를
중단합니다. CDC는 그 행을 dead letter로 보내고 배너를 표시합니다. 다음 값이 해당합니다.

- `boolean` 컬럼에 들어갈 0과 1 이외의 숫자. `2`가 들어 있는 MySQL `TINYINT(1)`이 그 예입니다.
- `numeric(p,s)` 컬럼이 유지하는 것보다 많은 소수 자릿수.
- 정수 컬럼에 들어갈 소수.

보통 1단계 이후에 소스 타입이 넓어졌거나, Schema Conversion에서 더 좁은 타입을 골랐을 때 생깁니다.

**`time`으로 바꾼 PostgreSQL `interval` 컬럼**에는 00:00:00부터 24:00:00까지만 들어갑니다. `1 day`나 `-1 hour` 같은
그 밖의 interval이 있는 행은 Full Load가 격리하고, CDC가 dead letter로 보냅니다.

**해결하려면** 값을 담을 수 있는 타입을 컬럼에 지정하고, **Replace**로 적용한 뒤 테이블을 다시
적재하세요. 또는 소스 데이터를 바로잡으세요.

> [!NOTE]
> 다음 세 경우에는 오류 없이 값이 바뀝니다.
>
> - 소수 자릿수가 더 적은 `numeric` 컬럼에 들어가는 `FLOAT`나 `DOUBLE` 값.
> - 정밀도 없이 선언한 PostgreSQL `numeric`. 타입을 바꾸지 않으면 `numeric(18,6)`으로 저장됩니다.
> - 값의 일부만 저장하는 타입을 직접 고른 경우. `date` 컬럼에 들어가는 날짜와 시각, `real` 컬럼에 들어가는
>   숫자가 그 예입니다. 키 컬럼이라면 [새 타입에 값이 다 담기지 않는 기본
>   키](#새-타입에-값이-다-담기지-않는-기본-키)를 참고하세요.

### CDC가 Full Load와 다르게 쓰는 컬럼

다음 컬럼에서는 CDC로 도착한 행의 값이 Full Load가 복사한 행의 값과 다를 수 있습니다. 이런 변경은 대부분 dead
letter가 되지 않습니다. 이전 버전이 배포한 CDC 인프라에는 [이런 컬럼이 더
있습니다](#이전-버전에서-다르게-동작하는-것).

**타입을 바꾼 PostgreSQL 컬럼.** CDC 사전 점검 *Every column's type can be carried by CDC*가 이런 컬럼을 알려
줍니다. 컬럼이 기본 키의 일부라면 그 테이블을 막습니다.

| 소스 컬럼 | Aurora DSQL 타입 | 대신 고를 타입 |
|---|---|---|
| `time with time zone` | `text`, `varchar`, `char`, `time` | `time with time zone` |
| `money`(소스가 `$1,234.50` 형태로 출력하지 않을 때) | `text`, `varchar`, `char` | `numeric(23,4)`, 또는 [소스의 설정 변경](#money-값) |

**PostgreSQL `time with time zone` 값.** CDC는 이 값을 UTC로 씁니다. `12:00:00+09`는 `03:00:00+00`이 됩니다.
`time with time zone` 컬럼이라면 Validation은 두 값을 같다고 봅니다.

**`text`로 저장되는 PostgreSQL `interval[]` 컬럼.** CDC는 값을 소스의 `IntervalStyle` 형식으로 씁니다. Full Load는
항상 `postgres` 형식을 쓰므로, 소스에도 이 형식을 설정하세요.

**PostgreSQL의 `NaN`과 `Infinity`.** 마이그레이션하기 전에 소스에서 이 값을 다른 값으로 바꾸세요.

- **`real`과 `double precision` 컬럼:** CDC가 이 값 대신 0을 씁니다. dead letter가 되지 않지만, CHECKSUM이 그
  행을 차이로 표시합니다.
- **`numeric` 컬럼:** CDC가 이 값 대신 NULL을 씁니다. 컬럼이 `NOT NULL`이면 소스 커넥터가 멈추고 **모든
  테이블의 CDC가 중단됩니다**. 정밀도 없는 `numeric`을 `text`로 바꾼 컬럼에서는 이 값이 유지됩니다.

**`text`로 저장되는 PostgreSQL 컬럼이 아주 많을 때.** Start CDC는 Aurora DSQL에 `text`로 저장되는 일부 컬럼의 이름을
CDC에 넘깁니다. `bit varying`, 배열, `money`, 정밀도 없는 `numeric`, `hstore`의 도메인입니다. 이 목록에는
4,096바이트까지만 들어갑니다. 목록이 가득 차면 Start CDC는 일부 컬럼을 빼고, 뺀 컬럼을 활동 로그(*columns sent as
text*)에 남깁니다.

- **길이 없는 `bit varying`, `bytea[]`, `timetz[]`, `numeric[]`, 그리고 `interval[]` 같은 `NOT NULL` 배열:** 이
  컬럼에 값이 있는 insert와 update가 모두 dead letter가 됩니다. `NOT NULL`인 `bit(n)[]` 컬럼은 모든 테이블의 CDC를
  멈춥니다. CDC 인프라를 삭제하고 [컬럼을 제외](13-excluding-tables-and-columns.md)한 뒤, 다시 배포하고 CDC를
  시작하세요.
- **나머지 컬럼:** CDC가 값을 다른 형태나 NULL로 쓰며, CHECKSUM이 이를 차이로 표시합니다.

**백슬래시가 있는 MySQL `ENUM`과 `SET` 멤버.** CDC가 실행되는 동안에는 `NO_BACKSLASH_ESCAPES`를 쓰는 세션에서
`ALTER TABLE`로 이런 컬럼의 정의를 바꾸지 마세요. CDC가 멤버를 바뀐 값으로 저장하거나 그 행을 dead letter로
보내게 됩니다.

### 새 타입에 값이 다 담기지 않는 기본 키

소스에서는 키가 다른 두 행이라도, Aurora DSQL의 타입에서 키가 같아지면 한 행이 됩니다. Schema Conversion에서
기본 키 컬럼의 타입을 값의 일부만 저장하는 타입으로 바꾸면 이런 일이 생길 수 있습니다. **이를 피하려면 변환된
타입을 그대로 쓰세요.**

| 소스 컬럼 | 값의 일부만 저장하는 타입 |
|---|---|
| `DATETIME`이나 `timestamptz` 같은 날짜와 시각 | `date`, 또는 `timestamp(0)`처럼 초의 소수 자릿수가 더 적은 타입 |
| 시각 | `time(0)`처럼 초의 소수 자릿수가 더 적은 타입 |
| 정수, `DECIMAL`, `numeric`, `DOUBLE`, `double precision` | `real` |
| `FLOAT`, `real`, `DOUBLE`, `double precision` | `numeric(p,s)` |

CDC 사전 점검 *The primary key keeps its whole value on Aurora DSQL*이 이런 컬럼을 알려 줍니다.

- **Full Load**는 이런 두 행이 있는 테이블의 적재를 멈춥니다.
- **CDC**는 마지막에 쓴 행을 남깁니다. Dead letter는 생기지 않습니다.
- 이런 테이블의 **Kafka 토픽**은 파티션이 하나여야 합니다. **Deploy CDC infrastructure**가 그렇게 만듭니다. 그
  뒤에 타입을 바꾸면 [Start CDC가 시작을 거부할 수
  있습니다](04-cdc-and-dsql-constraints.md#그-밖의-start-cdc-메시지).
- **많은 행의 키를 다른 행이 쓰던 키로 바꾸는 `UPDATE`** 뒤에는 행이 없어질 수 있습니다. 싱크 태스크 하나가 쓰는
  이런 테이블의 키가 모두 합해 100만 개를 넘을 때 그렇습니다. `date`로 저장되는 키에 하루를 더하는 `UPDATE`가 그
  예입니다. 이런 `UPDATE`를 실행했다면 CHECKSUM으로 Validation을 실행하세요.

다음 키에서는 **삭제된 행이 Aurora DSQL에 남을 수 있습니다.** Cut over 전에 Validation에서 행 수를 비교하세요.
삭제된 행이 남아 있으면 Aurora DSQL의 행 수가 소스보다 많습니다.

- 정밀도 없는 PostgreSQL `numeric` 키의 값이 소수점 아래 6자리를 넘는 경우. 컬럼에 소수 자릿수가 충분한
  `numeric(p,s)` 타입을 지정하세요.
- `timestamp(0)`처럼 값의 일부만 저장하는 타입으로 바꾼 텍스트 키.

### MySQL의 0 날짜와 잘못된 날짜

MySQL은 Aurora DSQL에 없는 날짜를 저장할 수 있습니다. Evaluation은 `ZERO_DATES` 항목에 날짜 컬럼과,
해당하는 행을 세는 쿼리를 보여 줍니다. Full Load와 CDC는 이런 값을 다음과 같이 바꿔 씁니다.

| 소스 값 | 컬럼 | 쓰는 값 |
|---|---|---|
| `0000-00-00`, 또는 연·월·일 중 하나가 0인 날짜(`2024-00-15`) | NULL을 허용하는 `DATE`나 `DATETIME` | NULL |
| 위와 같음 | `DEFAULT`가 날짜인 `NOT NULL` 컬럼 | 그 `DEFAULT` |
| 위와 같음 | 그 밖의 `NOT NULL` 컬럼 | `1970-01-01` |
| 0 `TIMESTAMP` | 모든 컬럼 | `1970-01-01 00:00:00` UTC |
| 그 달에 없는 날(`2024-02-31`, `ALLOW_INVALID_DATES`에서 저장됨) | 모든 컬럼 | Full Load는 `1970-01-01`을 씁니다. **CDC는 여기서 멈춥니다**(아래 참고). |

`DATETIME` 컬럼에서는 `1970-01-01`을 `1970-01-01 00:00:00`으로 씁니다.

활동 로그에는 테이블마다 WARNING 줄이 하나 남고, 컬럼별 개수가 나옵니다. Validation은 비교하기 전에 같은
규칙을 적용하므로, 이런 값만 다른 테이블은 일치로 판정됩니다.

**다음 경우는 마이그레이션 전에 소스에서 바로잡으세요.**

#### 그 달에 없는 날

커넥터(Debezium)는 이런 날짜가 있는 행의 변경을 만나면 멈춥니다. 서버의 어느 테이블이든 마찬가지입니다.
재시작할 때마다 같은 곳에서 다시 멈춥니다.

값을 바로잡는 것도 그런 변경입니다. 그러므로 시작 지점보다 먼저 바로잡으세요.

- **Full load + CDC:** Full Load 전.
- **CDC only:** **Start CDC** 전.

CDC가 이미 이런 값에서 멈췄거나 그보다 늦게 바로잡았다면 [CDC를 새 시작 지점으로
옮기세요](#cdc를-새-시작-지점으로-옮기기).

#### 이런 날짜가 있는 기본 키나 고유 키

- **Full Load**는 값을 저장된 그대로 둡니다. 고정된 날짜로 바꾸면 서로 다른 두 키가 같아질 수 있기
  때문입니다. Aurora DSQL이 그 값을 거부하므로(`22008`) 행은 격리되고, Validation이 차이를 보고합니다.
- **CDC**는 고정된 날짜를 씁니다. 기본 키라면 다른 행을 덮어쓰거나 삭제할 수 있습니다. 고유 키라면 다른
  행에 그 값이 있을 때 변경이 dead letter가 됩니다(`23505`).

#### 애플리케이션의 SQL

Aurora DSQL은 `INSERT`, `UPDATE`, `WHERE`에 있는 이런 날짜를 거부합니다(`22008`). 날짜와 숫자 0의 비교도
거부합니다(`42883`).

`deleted_at = '0000-00-00 00:00:00'`이나 `deleted_at = 0`은 `IS NULL`이나 위 표의 값과 비교하도록
바꾸세요. 이런 비교를 하는 뷰는 Schema Conversion이, SQL 문은 Query Converter가 알려 줍니다.

### PostgreSQL 관련 사항

#### CDC가 옮기지 못하는 확장 타입

CDC가 옮기는 확장 타입은 `citext`, `hstore`, `ltree`, `isbn`, PostGIS의 `geometry`와 `geography`, 그리고
이들의 배열뿐입니다.

그 밖의 확장 타입 컬럼은 빠집니다. pgvector의 `vector`, `halfvec`, `sparsevec`과 `cube`, `seg`,
`lquery`, 그리고 `isbn`이 아닌 `isn` 타입이 그 예입니다. Full Load는 이런 컬럼도 옮깁니다.

| 컬럼 | CDC로 도착한 행에 미치는 영향 |
|---|---|
| NULL을 허용하거나 `DEFAULT`가 있음 | insert는 NULL이나 `DEFAULT`를 저장하고, update는 이전 값을 그대로 둡니다. Dead letter가 생기지 않으므로 CHECKSUM에서만 드러납니다. |
| `DEFAULT` 없는 `NOT NULL` | 모든 insert와 update가 dead letter가 됩니다(`23502`). |
| 기본 키의 일부 | CDC가 나머지 키 컬럼만으로 변경을 적용합니다. 그래서 `DELETE` 하나가 나머지 키 값이 같은 행을 모두 지웁니다. CDC 사전 점검이 그 테이블을 막습니다. |

키 컬럼이 문제라면, **Full load + CDC**에서는 사전 점검이 Full Load 전에 마이그레이션을 막습니다.

Evaluation(`CDC_UNCARRYABLE_COLUMN`)과 사전 점검 *Every column's type can be carried by CDC*가 이런
컬럼을 알려 줍니다. CDC가 옮기지 못하는 내장 타입의 컬럼도 함께 알려
줍니다([§4.2](04-cdc-and-dsql-constraints.md#cdc-중-소스-스키마-드리프트-감지처리)).

**CDC를 배포하기 전에** 다음 중 하나를 하세요.

- 소스에서 컬럼을 `text`처럼 CDC가 옮기는 타입으로 바꿉니다.
- 테이블을 빼고 Full load only로 마이그레이션합니다.
- 컬럼을 제외합니다([13장](13-excluding-tables-and-columns.md)). 소스의 기본 키 컬럼은 제외할 수
  없습니다.
- 차이를 받아들입니다. 그 테이블에 대한 쓰기가 멈춘 뒤, Cut over 전에 **Drop & reload**로 다시
  적재합니다.

키 컬럼이라면 처음 두 방법만 쓸 수 있습니다. 또는 Schema Conversion에서 그 컬럼을 뺀 타깃 키를
지정하세요. 그러면 그 컬럼은 같은 타입의 다른 컬럼과 똑같이 취급됩니다.

#### CDC가 읽지 못하는 컬럼 이름

PostgreSQL CDC는 일부 컬럼 이름을 읽지 못합니다. ASCII가 아닌 문자란 `é`나 한글, 일본어 같은 문자를 말합니다.

| 컬럼 | 영향 | 할 일 |
|---|---|---|
| `"Name"`과 `"name"`처럼 대소문자만 다른 두 컬럼 | 테이블의 첫 변경에서 소스 커넥터가 멈추고 **모든 테이블의 CDC가 중단됩니다**. | 소스에서 둘 중 하나의 이름을 바꾸거나, 테이블을 Full load only로 마이그레이션합니다. |
| 이름에 ASCII가 아닌 문자가 있는 기본 키 컬럼 | CDC가 키의 그 부분을 보지 못합니다. `DELETE`가 다른 행까지 지울 수 있고, 다른 변경은 dead letter가 됩니다. | 소스에서 이름을 바꾸거나, 테이블을 Full load only로 마이그레이션합니다. |
| 이름에 ASCII가 아닌 문자가 있는 그 밖의 컬럼 | 싱크 플러그인 v62 이상인 CDC 인프라에서는 영향이 없습니다. 이전 플러그인은 테이블의 모든 insert와 update를 dead letter로 보냅니다. | **Delete CDC infrastructure**를 실행하고 다시 배포합니다. |

사전 점검 *CDC can read every column name*은 처음 두 경우의 컬럼을 알려 주고 그 테이블을 막습니다. 세 번째 경우의
컬럼은 배포된 싱크 플러그인이 v62보다 오래되었거나 그 컬럼을 제외했을 때만 알려 줍니다. 컬럼을 제외해도 CDC가 그
컬럼을 계속 받으므로 해결되지 않습니다.

#### `money` 값

CDC는 PostgreSQL `money` 값을 소스가 출력하는 텍스트에서 읽습니다. 그 형태는 소스의 `lc_monetary` 설정이 정합니다.

| 소스가 1234.50을 출력하는 형태 | CDC에 주는 영향 |
|---|---|
| `$1,234.50`(`C`와 `en_US`) | 없습니다. |
| 한 글자 통화 기호와 천 단위 쉼표를 쓰고, 소수가 있으면 점으로 구분하는 형태(`£1,234.50`이나 `₩1,235`) | `text`, `varchar`, `char`로 바꾼 `money` 컬럼에 통화 기호와 쉼표가 빠진 숫자(`1234.50`)만 들어갑니다. 다른 타입에는 영향이 없습니다. |
| 그 밖의 형태(`1.234,50 €`나 `HK$1,234.50`) | `money` 값이 있는 첫 변경에서 소스 커넥터가 멈추고 **모든 테이블의 CDC가 중단됩니다**. Aurora DSQL의 타입과 관계없이 생기며, 컬럼을 제외해도 생깁니다. |

사전 점검 *Every column's type can be carried by CDC*가 이런 컬럼을 알려 줍니다. 마지막 형태라면 마이그레이션을
막습니다.

**통화의 소수 자릿수가 2자리일 때 두 영향을 모두 피하려면** Full Load 전에 `lc_monetary`를 `C`로 설정하세요. 또는
테이블을 Full load only로 마이그레이션하세요.

> [!WARNING]
> 원이나 엔처럼 소수 자릿수가 2자리가 아닌 통화에는 이 설정을 쓰지 마세요. PostgreSQL이 금액을 소수 2자리로 읽게
> 되어 `₩1,235`가 두 경로 모두에서 `12.35`가 되고, Validation도 이를 찾아내지 못합니다. 이런 컬럼은
> `numeric(23,4)`로 두세요. 소스가 표의 마지막 형태로 출력한다면 테이블을 Full load only로 마이그레이션하세요.

1. 소스에서 다음 문을 실행합니다. 사용자 이름에는 도구와 CDC가 접속할 때 쓰는 사용자를 넣습니다.

   ```sql
   ALTER ROLE migration_user SET lc_monetary = 'C';
   ```

2. Evaluation을 다시 실행합니다. Evaluation이 이 형태를 읽으므로, 도구를 0.1.611 이하에서 업그레이드한 뒤에도 다시
   실행하세요.

그러면 두 경로 모두 `text` 컬럼에 `$1,234.50`을 씁니다.

**CDC only**에서는 테이블을 처음 복사할 때 15자리를 넘는 `money` 값이 반올림됩니다. 모든 자릿수를 유지하려면
**Full load + CDC**를 사용하세요.

#### `UPDATE`가 바꾸지 않은 큰 값

PostgreSQL은 행이 약 2 KB를 넘으면 그 행의 큰 값부터 행 바깥에 저장합니다. 그 값을 바꾸지 않는 `UPDATE`는
값을 CDC로 보내지 않습니다. 대부분의 타입은 CDC가 소스에서 값을 다시 읽지만, 다음 컬럼은 다시 읽지 못합니다. 이
표의 배열은 Aurora DSQL에 `jsonb`로 저장되는 배열입니다.

| 컬럼 | 이런 `UPDATE`의 영향 |
|---|---|
| `real[]`, `double precision[]`, `numeric(p,s)[]`, `smallint[]`, `boolean[]`, `timestamp[]` 등 그 밖의 배열, 배열에 대한 도메인, PostGIS `geometry`와 `geography` | CDC가 Aurora DSQL의 값을 NULL로 덮어씁니다. |
| `bytea`, `uuid[]` | Aurora DSQL이 값을 그대로 유지합니다. `UPDATE`가 기본 키를 바꾸면 그 행의 값은 NULL이 될 수 있습니다. |
| `NOT NULL`인 `bytea`나 `uuid[]` | Aurora DSQL이 그 `UPDATE`를 거부하고(`23502`), CDC가 이를 dead letter로 보냅니다. |
| 첫 번째 행의 컬럼이 `NOT NULL`인 경우 | 소스 커넥터가 멈추고 **모든 테이블의 CDC가 중단됩니다**. |

`text`, `varchar`, `json`, `jsonb`, `integer[]`, `bigint[]`, `text[]`, `varchar[]`, `date[]`, `json[]`,
`jsonb[]` 컬럼은 영향을 받지 않습니다. `text`, `varchar`, `char`로 바꾼 배열도 모두 영향을 받지 않습니다. 단, 다음
경우에는 `bytea`처럼 동작합니다.

- 기본 키에 `timestamp`, `date`, `time`, `bit`, `bytea`, `hstore` 컬럼, 정밀도 없는 `numeric` 컬럼, 또는 Aurora DSQL에서
  `text`, `varchar`, `char`가 아닌 `bit varying` 컬럼이 있는 경우.
- 기본 키 컬럼의 타입이 소스 사용자의 `search_path`에 없는 스키마에 있는 경우.
- CDC 플러그인이 v63보다 오래되었고, 기본 키에 `bit varying` 컬럼이 있거나 `"orderId"`나 `"order"`처럼 컬럼이나
  타입의 이름을 SQL에서 따옴표로 감싸야 하는 경우. 새 플러그인을 쓰려면 CDC 인프라를 삭제하고 다시 배포하세요.
- 이 중 한 컬럼의 [이름에 ASCII가 아닌 문자](#cdc가-읽지-못하는-컬럼-이름)가 있고, 같은 `UPDATE`가 그 컬럼의
  큰 값을 바꾸지 않은 경우. `text`로 바꾼 배열이라면 그 컬럼만 영향을 받습니다.

`UPDATE`가 여러 행의 키를 다른 행이 쓰던 키로 바꾸면, 한 행에 다른 행의 큰 값이 들어갈 수도 있습니다.

Full Load는 모든 값을 옮깁니다. 값이 NULL이 되어도 dead letter는 생기지 않으며, CHECKSUM에서 차이가
드러납니다.

테이블에 이미 큰 값이 저장되어 있으면 사전 점검 *Every column's type can be carried by CDC*가 이런
컬럼을 알려 줍니다. 첫 번째 행의 `NOT NULL` 컬럼에서 큰 값을 찾았을 때만 마이그레이션을 막습니다.
그 밖의 `NOT NULL` 컬럼은 테이블의 처음 1,000개 행에 이런 값이 없으면(예: 비밀번호 해시) 참고 정보로만
표시합니다.

**이 값을 지키려면** Full Load 전에(CDC only는 **Start CDC** 전에) 소스에서 다음 문을 실행하세요. 툴이 대신
실행하지 않습니다. `bytea`처럼 동작하고 NULL을 허용하는 컬럼이라면, `UPDATE`가 이런 행의 기본 키를 바꿀 때만
필요합니다.

```sql
ALTER TABLE items REPLICA IDENTITY FULL;
```

- 파티션된 테이블이면 파티션마다 실행하세요.
- 소스가 WAL을 더 많이 씁니다. `UPDATE` 하나에 이전 행과 새 행이 모두 들어가고, 둘 다 [변경 이벤트의 4 MiB
  상한](04-cdc-and-dsql-constraints.md#45-1-mib-값당-한도-그리고-dlq)에 포함됩니다.
- PostgreSQL 18 이상에서는 생성 컬럼이 있는 테이블에 실행하지 마세요. 그 테이블의 모든 `UPDATE`와
  `DELETE`가 실패합니다. [컬럼을 제외](13-excluding-tables-and-columns.md)하거나, 테이블을 Full load only로
  마이그레이션하세요.

**값이 이미 없어졌다면** 지금 이 문을 실행하세요. Cut over에서 CDC를 멈춘 뒤 **Drop & reload**로 테이블을
다시 적재합니다.

**소스 커넥터가 멈췄다면**(*a change arrived without the value of a NOT NULL column*) 다음 순서로
진행하세요.

1. 소스와 Aurora DSQL에서 컬럼의 `NOT NULL`을 제거합니다
   (`ALTER TABLE … ALTER COLUMN … DROP NOT NULL`).
2. 소스에서 위의 문을 실행합니다.
3. **Stop CDC**, **Start CDC**를 차례로 선택합니다.
4. Cut over에서 CDC를 멈춘 뒤 **Drop & reload**로 테이블을 다시 적재합니다.

#### 네트워크 주소 컬럼

`inet`, `cidr`, `macaddr`, `macaddr8` 컬럼은 버전 0.1.592 이상이 배포한 CDC 인프라(싱크 플러그인
v58)에서만 스트리밍됩니다.

더 오래된 인프라에서는 Start CDC와 Retry CDC가 그 테이블을 거부합니다(*This CDC infrastructure cannot
stream network-address columns*). Full Load 단계는 경고합니다.

거부된 테이블은 **Delete CDC infrastructure**를 실행하고 다시 배포하거나, CDC에서 빼세요. 적재한 뒤에
다시 배포하면 스트림 위치를 잃습니다([§13.7](13-excluding-tables-and-columns.md#집합이-잠기는-이유)).

**해당하는 컬럼**

- CDC가 보내는 컬럼만 해당합니다. 제외한 컬럼이나 STORED 생성 컬럼은 해당하지 않습니다.
- Start CDC와 Retry CDC는 Aurora DSQL에 있는 컬럼의 타입으로 판단합니다. 이전 버전은 이런 컬럼을
  `text`로 만들었습니다. `text` 컬럼은 **Drop & reload** 전까지 어떤 플러그인에서도 스트리밍됩니다. 단,
  `inet` 기본 키는 예외입니다.

**그 밖의 메시지**

- *Start CDC will check network-address columns*는 경고일 뿐입니다. 도구가 아직 그 테이블을 읽지
  않았다는 뜻입니다. Start CDC가 거부하지 않는 한 할 일은 없습니다.
- *Could not check network-address columns on Aurora DSQL*은 읽기가 실패했고 아무것도 바뀌지 않았다는
  뜻입니다. Aurora DSQL을 읽을 수 있게 되면 Start CDC를 다시 실행하세요.

#### `text`로 저장된 `inet` 기본 키

이런 키에는 버전 0.1.602 이상이 배포한 CDC 인프라가 필요하며, 키의 타입이 `inet`의 도메인이면 0.1.612
이상이어야 합니다. 이런 키가 있으면 Start CDC가 알려 줍니다.

Full Load는 키를 `1.2.3.4/32`처럼 넷마스크를 붙여 씁니다. 더 오래된 CDC 스택은 `1.2.3.4`처럼 넷마스크
없이 씁니다. 그러면 update는 행을 하나 더 만들고, delete는 행을 지우지 못합니다.

**해결하려면** 다음 중 하나를 하세요.

- 키를 `inet`으로 해서 테이블을 다시 만듭니다.
- **Delete CDC infrastructure**를 실행하고 다시 배포합니다. 이전 CDC 실행이나 다른 도구가 `1.2.3.4`
  형태로 쓴 행이 있으면, CDC를 시작하기 전에 테이블을 **Drop & reload**로 다시 적재하세요.

**CDC only에서는** Aurora DSQL에 이미 있는 행이 CDC가 쓰는 형태와 같아야 합니다. CDC only에는 Full Load
단계가 없고, 처음 시작할 때 모든 행을 다시 복사합니다. 형태가 다른 행은 그때 바로 하나씩 더 생깁니다.
이전 Full load + CDC 실행의 복제 슬롯에서 이어 가는 Start는 예외입니다.

그러므로 Start CDC 전에 다음과 같이 하세요.

| Aurora DSQL의 행 | CDC가 쓰는 형태 | 할 일 |
|---|---|---|
| `1.2.3.4`. `pg_dump`나 `COPY`처럼 다른 도구가 썼습니다. | `1.2.3.4/32` | 키에 넷마스크를 붙여 고치거나, 넷마스크를 붙여 테이블을 다시 적재합니다. CDC가 모든 행을 다시 복사한다면 테이블을 먼저 비우는 것으로 충분합니다. |
| `1.2.3.4/32`. 이 도구의 Full Load가 썼습니다. | `1.2.3.4`(더 오래된 인프라) | 위의 해결 방법을 적용합니다. 테이블을 다시 만들어 적재하려면 마이그레이션 유형을 Full load + CDC로 바꾸세요. |

#### CDC 스냅샷의 오래된 날짜

테이블에 1582-10-15 이전 날짜가 있으면 **Full load + CDC**로 마이그레이션하세요. 이 유형은 스냅샷을 뜨지
않습니다. 그런 다음 CHECKSUM으로 검증하세요.

**CDC only** 마이그레이션의 Start, 다시 뜨는 스냅샷, **Manual** 시작은 CDC 커넥터를 통해 테이블을
복사합니다. 이렇게 복사하면 일부 오래된 날짜가 바뀝니다.

| 소스 값 | 저장되는 값 |
|---|---|
| 1582-10-05부터 1582-10-14까지의 `date`나 `timestamp` | 열흘 뒤 |
| 기원전(BC) `date`나 `timestamp` | BC 표시가 없어집니다. `0044-03-15 BC`는 `0044-03-15`가 됩니다. |
| 1582-10-15 이전의 `timestamptz` | 며칠 어긋납니다. `1000-01-01`은 닷새 뒤, `0001-01-01`은 이틀 앞이 됩니다. |

#### PostgreSQL 17과 18

PostgreSQL 13부터 18까지 지원합니다. 17과 18에서는 네 가지를 더 고려해야 하지만, 마이그레이션을 막는
것은 없습니다.

**무한 interval(17 이상).** Aurora DSQL의 `interval`에는 `infinity`와 `-infinity` 값이 없습니다.

- **영향:** Full Load는 그 행을 격리합니다. CDC는 `time` 컬럼에서도 오류 없이 0 interval(`00:00:00`)을 쓰며,
  CHECKSUM에서만 드러납니다. `date`나 `timestamp`의 무한 값은 그대로 저장됩니다.
- **할 일:** 마이그레이션 전에 유한한 값으로 바꾸세요.

**VIRTUAL 생성 컬럼(18).** 버전 18에서 생성 컬럼의 기본 종류입니다. STORED 컬럼은 유지됩니다.

- **영향:** 일반 컬럼이 됩니다(**Review needed**). Full Load가 계산된 값을 저장하지만, 그 뒤로는 값을
  갱신하는 것이 없고 CDC도 이 컬럼을 옮기지 않습니다.
- **할 일:** 애플리케이션에서 계산하세요. 키 컬럼이 아니라면 적용하기 전에 타깃 DDL에 `STORED` 식을
  추가해도 됩니다. Aurora DSQL은 나중에 식을 추가할 수 없습니다.

**`NOT NULL … NOT VALID`(18).** Aurora DSQL은 나중에 컬럼에 `NOT NULL`을 추가할 수 없습니다.

- **영향:** 컬럼을 `NOT NULL` 없이 만들므로 기존 NULL도 적재됩니다(`PG_NOT_NULL_NOT_VALID`, **Review
  needed**).
- **할 일:** 규칙을 유지하려면 소스에서 행을 고치고 `ALTER TABLE … VALIDATE CONSTRAINT`를 실행하세요.
  Evaluation을 다시 실행한 뒤 테이블을 적용하세요.

**CDC 커넥터의 지원 범위(17과 18).** CDC는 두 버전에서 모두 처음부터 끝까지 테스트했습니다. 번들된 Debezium
커넥터가 자체적으로 테스트한 버전은 16까지입니다.

- **할 일:** 18에서는 `idle_replication_slot_timeout`이 `0`인지 확인하세요. 그래야 변경이 없는 기간에
  슬롯이 무효화되지 않습니다.

### 이전 버전이 배포한 CDC 인프라

도구를 업그레이드해도 CDC 스택은 배포할 때의 CDC 플러그인과 설정을 그대로 씁니다. 스택의 CDC
플러그인이 오래되었으면 CDC 단계가 알려 줍니다. 0.1.618 이상 버전이 배포한 스택은
[플러그인을 업데이트](04-cdc-and-dsql-constraints.md#오래된-cdc-플러그인을-쓰는-cdc-인프라)할 수 있습니다.
그보다 이전 스택은 **Delete CDC infrastructure**를 실행하고 다시 배포하세요. Full Load 전에 하는 것이 가장
좋습니다.

#### 적재한 뒤 다시 배포하는 대가

스택을 삭제하면 스트림 위치도 삭제됩니다.
[§13.7](13-excluding-tables-and-columns.md#집합이-잠기는-이유)의 "삭제 후 다시 CDC 시작"을 참고하세요.

- **MySQL, Full load + CDC:** Start CDC가 Full Load 워터마크부터 binlog를 다시 읽습니다.
- **MySQL, CDC only:** Start CDC가 소스의 현재 위치에서 시작합니다. Aurora DSQL이 마지막으로 적용한 변경
  이후의 변경은 복제되지 않습니다.
- **PostgreSQL:** 복제 슬롯이 삭제되므로 다음 Start가 모든 테이블을 다시 복사합니다. 그동안 소스에서
  삭제된 행은 Aurora DSQL에 남습니다. **Full load + CDC**에서는 Start CDC 대화 상자에 **"Re-snapshot
  every table instead"** 옵션이 나오면 선택하세요.

#### 이전 버전에서 다르게 동작하는 것

스택을 배포하거나 처음 시작한 버전을 찾으세요. 모두 다시 배포하면 해결됩니다.

| 스택 | 영향 | 추가로 할 일 |
|---|---|---|
| 0.1.565 이하, `gtid_mode=ON`인 소스 | Start할 때마다 보관 중인 binlog 전체를 다시 보냅니다. | [아래](#gtid_modeon과-01565-이하)를 보세요. |
| 0.1.566 이하 | `gtid_mode`에 맞지 않는 시작 지점을 Start CDC가 거부하지 못할 때가 있습니다. | `gtid_mode`가 `ON`이 아니라면 cut over까지 켜지 마세요. |
| 0.1.580 이하 | 선택한 이름과 대소문자만 다른 테이블도 캡처합니다. | [아래](#대소문자와-01580-이하)를 보세요. |
| 0.1.589 이전 | 이름에 `.`이 있는 테이블을 거부합니다. | 없습니다. |
| 0.1.592 이전 | 네트워크 주소 컬럼이 스트리밍되지 않습니다. | [네트워크 주소 컬럼](#네트워크-주소-컬럼)을 참고하세요. |
| 0.1.602 이전 | `text`로 저장된 `inet` 키를 다른 형태로 씁니다. | [이 키에 관한 절](#text로-저장된-inet-기본-키)을 참고하세요. |
| 싱크 플러그인 v51 이전 | 컬럼이 정확히 담을 수 없는 값을 거부하지 않고 바꿔서 씁니다. | 해당하는 테이블을 다시 적재하고 CHECKSUM으로 검증하세요. |
| 싱크 플러그인 v53 이전 | 고유 값 충돌이 5분 대기 없이 바로 dead letter가 됩니다. | Dead letter가 생긴 테이블을 다시 적재하세요. |
| 싱크 플러그인 v54 이전 | 오래된 날짜가 바뀐 값으로 저장됩니다. [아래](#싱크-플러그인-v54-이전의-날짜)를 보세요. | 해당하는 테이블을 다시 적재하고 CHECKSUM으로 검증하세요. |
| 싱크 플러그인 v61 이전 | Schema Conversion에서 타입을 바꾼 컬럼의 변경이 dead letter가 될 수 있습니다. | [해당하는 컬럼](04-cdc-and-dsql-constraints.md#타입을-바꾼-컬럼)을 참고하세요. |
| 싱크 플러그인 v62 이전 | 일부 값을 Full Load와 다른 형태로 쓰거나 dead letter로 보냅니다. | 아래의 설명을 보세요. |
| 0.1.612 이전(CDC 플러그인 v63 이전) | `JSON`, `bit varying`, 배열, `interval` 값이 있는 일부 행이 빠집니다. 다른 일부 값은 바꿔서 씁니다. | 아래의 0.1.612 설명을 보세요. |
| 0.1.617 이전(CDC 플러그인 v64 이전) | 기본 키에 `INCLUDE` 컬럼이 있는 PostgreSQL 테이블이 복제되지 않습니다. insert와 update는 dead letter가 되고, delete는 빠질 수 있습니다. | 이런 테이블을 다시 적재하세요. |
| 0.1.617 이전(CDC 플러그인 v64 이전) | 일부 PostgreSQL 소스에서 모든 테이블의 CDC가 멈추거나, `bytea` 값이 바뀌어 저장됩니다. | 아래의 0.1.617 설명을 보세요. |
| 0.1.618 이전(CDC 플러그인 v65 이전) | `gtid_mode=ON`인 MySQL 8.4에서 CDC를 시작할 수 없습니다. | 없음. |
| 0.1.618 이전(CDC 플러그인 v65 이전) | 소스를 재부팅하거나 페일오버하면 CDC가 멈출 수 있고, 멈추면 CDC를 정지했다가 다시 시작해야 합니다. | 없음. |
| 0.1.618 이전(CDC 플러그인 v65 이전) | CDC가 실행되는 동안 PostgreSQL 소스에서 CDC의 복제 슬롯이 없어지면, CDC가 새 슬롯을 만들고 그 사이의 변경을 오류 없이 건너뜁니다. | Cut over 전에 CHECKSUM으로 검증하세요. |
| 0.1.619 이전 버전이 배포 | Kafka 토픽이 변경을 30일이 아니라 7일 동안, 파티션당 최대 250 GiB까지만 보존합니다. | CDC를 7일 넘게 정지해 두지 마세요. 플러그인을 업데이트해도 그대로입니다. |

- **0.1.566 이하.** 스택에 마지막으로 실행했을 때의 `gtid_mode` 기록이 없습니다. 0.1.565 이하가 기록한
  시작 지점에도 없습니다.
- **싱크 플러그인 v51 이전.** 재키잉된 테이블에서 맨 앞 키 컬럼의 값이 바뀌면 행이 없어질 수 있습니다.
  새 키의 insert가 dead letter가 된 뒤 이전 키의 delete가 적용되기 때문입니다.
- **싱크 플러그인 v54 이전.** PostgreSQL의 무한 date나 timestamp 값이 잘못 저장되거나 싱크를 멈출 수
  있습니다.
- **싱크 플러그인 v61 이전.** `text` 컬럼의 일부 값을 Full Load와 다른 형태로 씁니다. MySQL
  `TIMESTAMP`(`2024-01-02 03:04:05+00`), MySQL `BIT(1)`(`true`), PostGIS 값(`\x0101…`)이 그렇습니다. 큰
  `uuid[]` 값을 바꾸지 않은 `UPDATE`는 그 값을 소스에 없는 UUID로 덮어씁니다. 해당하는 테이블을 다시
  적재하세요.
- **싱크 플러그인 v62 이전.** 다음은 Full Load와 다른 값이 되거나 dead letter가 될 수 있습니다. 해당하는
  테이블을 다시 적재하세요.
  - **MySQL:** 쉼표, 백슬래시, 줄바꿈이 있는 `ENUM`과 `SET` 멤버. `numeric`으로 바꾼 `FLOAT`, `DOUBLE`,
    `BIT(1)` 컬럼. `text`로 바꾼 `FLOAT` 키로 찾는 delete.
  - **PostgreSQL:** `bit(1)` 컬럼. 배열 안의 텍스트 배열. `text`로 바꾼 `hstore`와 `char(n)` 컬럼. 숫자
    타입으로 바꾼 `real`, `double precision`, `bit`, `boolean` 컬럼. `text`로 바꾼 `real` 키로 찾는 delete.
    [컬럼 이름에 ASCII가 아닌 문자](#cdc가-읽지-못하는-컬럼-이름)가 있는 테이블.
  - **`bytea`로 바꾼 텍스트 컬럼:** v61에서는 잘못된 값 하나 때문에, 같은 태스크가 쓰는 모든 테이블의 CDC가
    멈춥니다.
- **0.1.612 이전.** 해당하는 테이블을 다시 적재하세요. 기본 키에 이런 컬럼이 있는 테이블은 다시 적재하지 않으면
  이전 형태의 행이 새 행과 함께 남습니다.
  - **MySQL `JSON`:** 부호 없는 컬럼으로 `JSON_OBJECT('n', n)`을 만들 때처럼 SQL이 문서에 넣은 부호 없는 정수.
    2,147,483,648 이상의 값은 음수가 될 수 있고, 문서가 64 KB를 넘으면 그 행이 dead letter가 됩니다. 날짜와 시각,
    `BINARY`와 `BIT` 값, 일부 `DOUBLE` 숫자는 MySQL의 출력과 다른 형태가 됩니다.
  - **PostgreSQL `bit varying`:** 길이 없는 컬럼은 dead letter가 됩니다. 길이가 있는 컬럼은 값 앞에 0이 더
    붙고, `bit varying(1)`은 `true`나 `false`가 됩니다.
  - **`text`로 바꾼 PostgreSQL 배열:** `bytea[]`, `timetz[]`, `numeric[]` 컬럼은 dead letter가 됩니다. `interval[]`과
    `money[]` 같은 그 밖의 배열은 NULL이나 JSON(`[1, 2]`)이 됩니다.
  - **`text`로 바꾼 그 밖의 PostgreSQL 컬럼:** 정밀도 없는 `numeric`은 끝의 0이, `money`는 통화 기호와 쉼표가
    빠집니다. `bit(1)`, `char(n)`, `inet`, `hstore`의 도메인은 다른 형태가 됩니다.
  - **`time`으로 바꾼 PostgreSQL `interval` 컬럼:** 이 컬럼에 값이 있는 insert와 update가 모두 dead letter가 됩니다.
  - **[새 타입에 값이 다 담기지 않는 기본 키](#새-타입에-값이-다-담기지-않는-기본-키):** 삭제된 행이 Aurora DSQL에
    남을 수 있습니다.
- **0.1.617 이전, PostgreSQL 소스의 `bytea_output`이 `escape`인 경우.** CDC가 바뀐 `bytea` 값을 잘못 쓰거나, 모든
  테이블의 CDC가 멈춥니다. `bytea` 컬럼이 있는 테이블을 다시 적재하세요.
- **0.1.617 이전.** PostgreSQL 소스가 다음 중 하나에 해당하면 모든 테이블의 CDC가 멈춥니다.
  - `_`를 아무 문자 하나로 볼 때 선택한 테이블의 이름이 다른 테이블이나 뷰의 이름과도 맞고(예: `t_1`과 `t11`),
    둘에 이름이 같은 컬럼이 있는 경우.
  - `12:00:00+08:27:52`처럼 오프셋에 초가 있는 `time with time zone` 값이 있는 경우.
  - Enum 타입의 도메인이 있는 경우. 이 도메인을 쓰는 테이블이 없어도 같습니다.
  - `NOT NULL` 컬럼에 저장된 enum 배열에 NULL 원소가 있는 경우. NULL을 허용하는 컬럼이면 CDC가 배열 전체를
    NULL로 씁니다. 그 테이블을 다시 적재하세요.

#### `gtid_mode=ON`과 0.1.565 이하

Start할 때마다, 그리고 커넥터가 재시작할 때마다 보관 중인 binlog 전체를 다시 보냅니다. 그래서 이전 값이
다시 적용되고, 고유 값 충돌이 dead letter가 될 수 있습니다. CDC가 파싱하지 못하는 DDL 문이 있으면 시작
지점보다 오래된 것이라도 모든 Start가 멈춥니다.

**해결하려면**

1. 다음 중 하나를 하세요.
   - **Stop CDC**를 선택하고, cut over까지 소스의 `gtid_mode`를 `ON_PERMISSIVE`로 설정한 뒤 **Start CDC**를
     선택합니다. CDC가 멈춘 곳에서 이어 갑니다. 아직 적용하지 않은 변경이 CDC 토픽에 남아 있는 동안에는
     빈틈이 없습니다([§4.3](04-cdc-and-dsql-constraints.md#43-무손실-full-load--cdc-핸드오프)).
   - **Delete CDC infrastructure**를 선택하고 다시 배포합니다.
     [적재한 뒤 다시 배포하는 대가](#적재한-뒤-다시-배포하는-대가)을 먼저 읽으세요.
2. Cut over 전에 CHECKSUM으로 검증합니다.

그 뒤에 0.1.566부터 0.1.617 사이의 버전이 이 CDC를 시작한 적이 있으면 필요 없습니다. 그 Start가 이미
고쳤습니다.

이런 버전이 저장한 Manual 시작 지점은 GTID 셋 없이 복원됩니다. **Fetch current position**을 다시
선택하세요.

#### 대소문자와 0.1.580 이하

`shop.users`를 선택하면 스택이 `shop.Users`도 캡처합니다. MySQL에서 `lower_case_table_names`가 0이면
`SHOP.users`도 캡처합니다. 이런 변경은 아무도 읽지 않는 토픽으로 갑니다.

PostgreSQL에서는 커넥터가 테이블을 직접 복사할 때만 이런 일이 생깁니다. CDC only, Full load only 뒤의
CDC, **Re-snapshot every table instead**가 그 경우입니다. 이때는 추가로 캡처한 테이블도 전체를 읽고
publication에 추가합니다. 이런 스택을 계속 쓴다면 다음을 확인하세요.

- **키.** 추가로 캡처한 테이블에 기본 키를 추가하거나 `REPLICA IDENTITY FULL`을 설정하세요. 그렇지
  않으면 소스에서 그 테이블의 모든 `UPDATE`와 `DELETE`가 실패합니다.
- **소유자.** CDC 데이터베이스 사용자가 그 테이블의 소유자인지 확인하세요. 아니면 소스 커넥터가
  실패합니다.

#### 싱크 플러그인 v54 이전의 날짜

Dead letter도 없고 행 수도 일치하므로 CHECKSUM에서만 드러납니다. Full Load는 이런 날짜를 모두 그대로
저장합니다.

| 소스 값 | 오래된 스택이 저장한 값 |
|---|---|
| 1582-10-15 이전의 `DATETIME`, `timestamp`, `timestamptz` | 며칠 어긋납니다. `1000-01-01`은 `0999-12-27`, `0001-01-01`은 `0001-01-03`이 됩니다. |
| 1582-10-05부터 1582-10-14까지의 `DATE` | 열흘 뒤가 됩니다. `1582-10-10`은 `1582-10-20`이 됩니다. |
| MySQL의 0–99년 | 2000–2069년이나 1970–1999년이 됩니다. `0001-01-01`은 `2001-01-01`이 됩니다. |

## 6.3 배포 한계 (AWS 호스팅 형태)

- **태스크는 하나만.** 도구는 ECS Fargate 태스크 하나로 실행됩니다. 태스크 수를 늘리지 마세요. 앱은
  태스크 둘이 동시에 쓰도록 만들어지지 않았습니다.
- **태스크가 교체되면 작업은 중단되지만 진행 상태는 유지됩니다.** 작업과 세션 상태는 관리형 S3 버킷에
  저장됩니다. CDC는 태스크 밖에서 실행되므로 계속됩니다. 중단된 Full Load는 실패로 표시되고, 끝난
  테이블은 유지됩니다. **Retry unfinished tables**를 선택하면 나머지 테이블을 처음부터 다시 적재합니다.
- **앱에는 자체 로그인이 없습니다.** 기본값인 Session Manager에서는 누가 열 수 있는지를 IAM이 제어합니다.
  로드 밸런서를 쓰면 허용된 주소 범위가 제어하며, Amazon Cognito 로그인을 선택적으로 쓸 수 있습니다. 배포
  템플릿은 허용 범위가 `0.0.0.0/0`일 때만 Cognito를 요구합니다. 그 밖의 인터넷 노출 배포에서는 Cognito를
  켜거나, 허용 범위를 자신의 주소로 제한하세요.
- **비밀번호는 메모리에만 보관됩니다.** 재시작한 뒤에는 Connect 단계에서 소스와 타깃을 다시 연결하세요.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [5. Validation 동작 방식](05-validation.md) | [7. 성능, 튜닝, 그리고 이 설계의 이유](07-performance-and-tuning.md) |
