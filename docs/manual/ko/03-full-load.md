# 3. Full Load 동작 방식

[사용자 매뉴얼](README.md) › 3. Full Load 동작 방식

_언어: [English](../en/03-full-load.md) | **한국어** | [日本語](../ja/03-full-load.md)_

> **테이블이나 컬럼을 빼려면** [13. 테이블과 컬럼 제외](13-excluding-tables-and-columns.md)를 보세요. 제외한 컬럼은 Aurora DSQL에 NULL로 적재됩니다.

Full Load는 소스 데이터베이스(MySQL 또는 PostgreSQL)에 이미 있는 행을 Aurora DSQL로 복사합니다. 스키마를
적용한 뒤 **Data Migration** 단계에서 실행합니다. 소스 테이블은 읽기만 하며, 다시 시도해도 중복 행이 생기지
않습니다.

**이 페이지의 내용**

- [Full Load 실행하기](#full-load-실행하기)
- [3.1 큰 그림](#31-큰-그림)
- [3.2 스트리밍 export — 테이블이 커도 메모리 사용량은 일정하게](#32-스트리밍-export--테이블이-커도-메모리-사용량은-일정하게)
- [3.3 행을 읽어 들이면서 타입 변환](#33-행을-읽어-들이면서-타입-변환)
- [3.4 다시 실행해도 안전한 병렬 배치 적재](#34-다시-실행해도-안전한-병렬-배치-적재)
- [3.5 워터마크 — Full Load와 CDC를 잇는 시작 지점](#35-워터마크--full-load와-cdc를-잇는-시작-지점)
- [3.6 실패를 격리하는 방식과 한 가지 예외](#36-실패를-격리하는-방식과-한-가지-예외)
- [3.7 재개 가능성](#37-재개-가능성)
- [3.8 병렬 적재](#38-병렬-적재)

## Full Load 실행하기

### 시작하기 전에

- 변환한 스키마를 먼저 적용하세요([2장](02-evaluation-and-schema-conversion.md)). 타깃 테이블이 있어야
  적재할 수 있습니다.
- **Full load only**에서 모든 변경이 복사본에 들어가야 한다면 소스에 대한 쓰기를 멈추세요. Full Load는
  테이블마다 한 시점의 데이터를 복사하며, 그 뒤의 변경은 복사하지 않습니다.
- 소스가 부하가 많은 프로덕션 데이터베이스라면
  [§7.3](07-performance-and-tuning.md#73-소스-부하-최소화)을 먼저 읽으세요.

### 적재를 시작하고 지켜보기

**Full Load를 시작하려면**

1. **Data Migration** 단계를 엽니다. 마이그레이션 유형을 고르고 테이블을 선택합니다.
2. **Prerequisites**에서 사전 점검을 실행합니다. 실패한 필수 항목을 모두 해결한 뒤 **Full Load**로
   넘어갑니다.
3. **Start Full Load**를 선택합니다. 도구가 타깃을 확인하고 확인 대화 상자를 엽니다.
4. 선택한 테이블에 이미 행이 있으면 그 행을 어떻게 할지 고릅니다.

   | 선택지 | 일어나는 일 | 언제 쓰나 |
   |---|---|---|
   | **Append**(기본값) | 기존 행은 그대로 두고, 없는 행만 추가합니다. | 이전 복사를 이어서 할 때. |
   | **Drop & reload** | 테이블을 삭제하고, 적용한 스키마로 다시 만든 뒤 처음부터 적재합니다. | 새로 복사하고 싶을 때, 또는 이 적재에서 CDC를 시작할 때. |

5. 타깃의 트리거([§3.4](#타깃-테이블의-트리거)) 등 대화 상자에 나온 다른 알림을 읽습니다. Full load +
   CDC라면 적재가 끝난 뒤 도구가 CDC를 시작하게 할 수도 있습니다([§4.3](04-cdc-and-dsql-constraints.md#cdc-시작하기)).
   그런 다음 확인합니다.

> [!WARNING]
> **Drop & reload**는 Aurora DSQL에 있는 그 테이블의 행을 영구히 삭제합니다. 그 테이블의 트리거와 외래 키도
> 함께 삭제됩니다.

비어 있는 테이블이라도 기본 키가 Schema Conversion에서 적용한 것과 다르면, 어느 쪽을 고르든 다시 만듭니다.
대화 상자가 그런 테이블을 알려 줍니다.

**적재를 지켜보려면**

1. 진행 표 위에서 전체 행 기준 진행률을 보고, 표에서 테이블별 행을 확인합니다. 문제가 있는 테이블이
   맨 위에 나옵니다.

   | 컬럼 | 보여 주는 내용 |
   |---|---|
   | **Status** | *Pending*, *In progress*, *Done*, *Failed* 중 하나입니다. 주황색 *N dropped* 표시는 격리(quarantine)된 행이 있다는 뜻입니다([§3.6](#36-실패를-격리하는-방식과-한-가지-예외)). |
   | **Rows (target / source est.)** | 타깃의 행 수와 소스 행 수의 추정치입니다. 적재가 다 끝나도 두 값이 다를 수 있습니다. |
   | **Time** | 적재 중에는 남은 시간, 끝난 뒤에는 전체 소요 시간입니다. |
   | **Attempts** | 그 테이블을 시도한 횟수입니다. |

2. 멈추려면 **Stop Full Load**를 선택합니다. 이미 쓰고 있는 배치는 끝까지 처리합니다. 적재한 테이블은
   그대로 남으며, 나머지는 나중에 다시 시도할 수 있습니다.

마지막에 *Updating identity sequences*가 표시됩니다. 테이블이 수백 개면 1분 정도 걸릴 수 있습니다.

### 적재가 끝난 뒤

| 결과 | 다음에 할 일 |
|---|---|
| 모든 테이블이 *Done*, **Full load only** | 단계에 **Apply foreign keys**가 표시되면 선택합니다([2장](02-evaluation-and-schema-conversion.md#외래-키)). 그런 다음 Validation을 실행합니다([5장](05-validation.md)). |
| 모든 테이블이 *Done*, **Full load + CDC** | **Continue to CDC**를 선택합니다([4장](04-cdc-and-dsql-constraints.md)). 외래 키는 cut over에서 적용합니다. |
| 실패한 테이블이나 격리된 행이 있음 | [대처 방법](#대처-방법)을 따릅니다. |
| identity 시퀀스가 아직 갱신되지 않았다는 알림이 있음 | 계속 진행해도 됩니다. Cut over 전에 Validation을 실행하거나, **Cut over**에서 **Sync identity sequences**를 선택하세요. |

### 테이블 다시 적재하기

| 동작 | 적재하는 테이블 | CDC 시작 지점 |
|---|---|---|
| **Retry unfinished tables** | 끝나지 않은 테이블만. 대화 상자에서 일부를 뺄 수 있습니다. | 유지 |
| **Reload specific tables** | 적재한 테이블 중 체크한 것. 모든 테이블을 적재한 뒤에 버튼이 나타납니다. | 유지 |
| 격리된 행이 있는 테이블의 **Reload** | 그 테이블. | 유지 |
| **Re-run Full Load**. 끝나지 않은 테이블이 남은 실행 뒤에는 **Re-run all tables** | 선택한 모든 테이블. | 새로 기록 |

CDC 스택이 이미 스트리밍한 마이그레이션에서 시작 지점을 새로 기록하려면 추가 단계가 필요합니다.
[새 시작 지점에는 새 CDC 토픽이 필요합니다](#새-시작-지점에는-새-cdc-토픽이-필요합니다)를 보세요.

### 명령줄에서 적재하기 (선택)

MySQL 소스라면 `scripts/run_full_load.py`로 웹 UI 없이 같은 적재를 실행할 수 있습니다. 자동화할 때
유용합니다. 스크립트는 먼저 계획만 출력하고, `--yes`를 붙이면 적재합니다. 자세한 내용은
[`scripts/README.ko.md`](../../../scripts/README.ko.md)에 있습니다.

- **`--clean`**: 적재하기 전에 타깃 테이블을 삭제하고 다시 만듭니다.
- **`--watermark-out`**: CDC 시작 지점을 파일에 저장합니다. 이때는 Full load + CDC 적재가 되므로 소스에
  `FLUSH BINARY LOGS`를 실행할 수 있습니다([§3.1](#도구가-소스에-쓰는-것)).

## 3.1 큰 그림

Full Load는 다음 순서로 진행됩니다.

1. **워터마크**를 기록합니다. 워터마크는 소스의 변경 스트림에서 나중에 CDC가 시작할 지점입니다.
2. 각 테이블을 기본 키 순서로 한 페이지씩 읽습니다.
3. 각 값을 Aurora DSQL의 형식으로 변환합니다.
4. 행을 작은 배치로 나누어, 여러 배치를 동시에 Aurora DSQL에 씁니다. 이때 테이블에는 보조 인덱스가 이미
   있습니다.

### 도구가 소스에 쓰는 것

Full Load는 소스 데이터를 절대 바꾸지 않습니다. 도구가 소스에 쓰는 것은 다음 표에 있는 것뿐입니다.

| 실행 | 도구가 소스에 쓰는 것 |
|---|---|
| MySQL **Full load + CDC**, 소스가 `gtid_mode=ON`이 아님 | **`FLUSH BINARY LOGS`** 문을 한 번 실행합니다. `RELOAD` 권한이 필요하며, 데이터를 쓰거나 테이블을 잠그지 않습니다. binlog가 새 파일로 넘어갑니다([§3.5](#mysql-시작-지점을-정확하게-맞추기)). |
| PostgreSQL **CDC** | 논리 복제 슬롯과, 마이그레이션하는 테이블만 담은 publication을 만듭니다. CDC 인프라를 삭제할 때 둘 다 삭제합니다. |
| PostgreSQL **CDC**, 일부 경우 | [재키잉된 테이블](04-cdc-and-dsql-constraints.md#이-페이지에서-쓰는-용어)에 `REPLICA IDENTITY FULL`을 설정합니다. publication의 `publish_via_partition_root` 설정이 잘못되어 있으면 바로잡습니다. Full Load 후에 선택한 테이블은 publication에 추가합니다. |
| 그 밖의 실행 | 없습니다. |

### PostgreSQL: 처음 쓰기 전의 확인

**Full load + CDC**에서 도구는 publication이나 슬롯을 만들기 전에 소스를 확인합니다. 다음 경우에는 실행을
멈추고 해결 방법을 알려 줍니다.

- **테이블에 사용할 수 있는 `REPLICA IDENTITY`가 없습니다.** PostgreSQL 18에서는 생성 컬럼이 있는 재키잉된
  테이블도 실행을 멈춥니다.
- **복제 슬롯 이름을 쓸 수 없습니다.** 같은 이름의 슬롯이 사용 중이거나, 다른 데이터베이스의 것이거나, 논리
  `pgoutput` 슬롯이 아닌 경우입니다. CDC 스택 이름이 같은 다른 마이그레이션의 슬롯일 수 있습니다. 이
  데이터베이스에 있는 비활성 슬롯은 새 슬롯으로 교체합니다.
- **CDC 스택 이름을 다른 마이그레이션이 쓰고 있습니다.** 그 이름의 스택이 다른 Aurora DSQL 클러스터에 씁니다.
  사전 점검이나 CDC 단계에서 다른 이름을 입력합니다
  ([§4.3](04-cdc-and-dsql-constraints.md#cdc-스택-이름을-다른-마이그레이션이-쓰고-있는-경우)). 타깃 연결을
  아직 테스트하지 않았다면 먼저 Connect 단계에서 테스트합니다.
- **파티션된 테이블에 `publish_via_partition_root`를 설정할 수 없습니다.** 메시지에 나온
  `ALTER PUBLICATION` 문을 publication 소유자로 실행하세요.

비슷하지만 작업을 멈추지 않는 경우가 두 가지 있습니다.

- Start CDC에서는 `publish_via_partition_root`를 바로잡지 못해도 Start가 계속됩니다. 실행할 SQL 문은 로그에
  나옵니다. 세션에 소스 비밀번호가 없을 때도 바로잡기가 실패합니다.
- Full Load 후에 선택한 테이블은 `REPLICA IDENTITY`를 따로 확인합니다. 확인에 실패하면 그 테이블만 적재하지
  않으며, 이유는 그 테이블의 행에 표시됩니다
  ([§13.7](13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)).

## 3.2 스트리밍 export — 테이블이 커도 메모리 사용량은 일정하게

Full Load는 각 테이블을 기본 키 순서로 한 페이지씩 읽고, 읽은 행을 바로 씁니다. 그래서 테이블이 커도 메모리
사용량은 늘지 않습니다.

소스가 계속 바뀌어도 각 테이블은 **하나의 일관된 스냅샷**으로 복사됩니다. 예외는 부분으로 나누어 읽는 MySQL
테이블뿐입니다([§3.8](#38-병렬-적재)).

### 기본 키 요구 사항

**모든 테이블에 기본 키가 필요합니다.** 컬럼이 하나여도, 여러 개여도 됩니다. 기본 키가 없는 테이블은 적재를
거부하며, Evaluation에서도 **Unsupported**로 표시됩니다. Aurora DSQL에는 기본 키 없는 테이블도 만들 수
있습니다. 하지만 이 도구가 테이블을 읽고 변경을 적용하려면 기본 키가 필요합니다. 기본 키 값이 항상 증가하는
테이블이라면 복합 키를 고려하세요
([§7.1](07-performance-and-tuning.md#기본-키-전략--핫-파티션-회피)).

MySQL의 일부 `ENUM`과 `SET` 키 컬럼은 안전한 순서로 읽을 수 없습니다. 이때 도구는 행을 빠뜨리는 대신 그
테이블의 적재를 멈춥니다.

| MySQL 키 컬럼 | 테이블이 멈추는 경우 | 할 일 |
|---|---|---|
| `ENUM`, `SET` | 멤버를 정확히 읽을 수 없습니다. 또는 소스가 두 멤버를 같다고 비교합니다. 대소문자를 구분하지 않는 collation이 그 예입니다. | 메시지에 나온 대로 고친 뒤 테이블을 다시 시도합니다. |

`TIME`과 `BIT` 키 컬럼은 다른 컬럼과 똑같이 동작합니다. 소스에 `ENUM`이나 `SET` 멤버를 추가했다면
Evaluation과 Schema Conversion을 다시 실행하세요. 그래야 타깃의 `CHECK`에 새 멤버가 들어갑니다.

### MySQL 소스에 미치는 영향

Full Load는 소스가 `READ-COMMITTED`로 설정되어 있어도 MySQL을 `REPEATABLE READ`로 읽습니다. 이 설정은 도구가
여는 세션에만 적용됩니다. 서버의 `transaction_isolation`은 바뀌지 않으며, 별도 권한도 필요 없습니다.

테이블을 읽는 동안에는 InnoDB read view 하나가 끝까지 열려 있습니다. 그래서 쓰기가 많은 소스에서 큰 테이블을
읽으면 그동안 History List Length가 늘어납니다
([§7.3](07-performance-and-tuning.md#쓰기-많은-소스의-대형-테이블)).

## 3.3 행을 읽어 들이면서 타입 변환

Full Load는 각 값을 Schema Conversion에서 적용한 컬럼 타입으로 변환합니다
([전체 매핑](02-evaluation-and-schema-conversion.md#23-타입-매핑-참조)).

**PostgreSQL 소스.** 지원되는 값은 그대로 복사됩니다. 예외는 [§3.6](#테이블-전체-실패table-fatal)에서 설명하는
반올림뿐입니다. 지원되지 않는 타입은 적재하기 전에 Schema Conversion에서 해결합니다.

**MySQL 소스.** 다음 표는 값의 모습이 달라지는 변환입니다.

| MySQL 타입 | Aurora DSQL 타입 | 값의 변화 |
|---|---|---|
| `TINYINT(1)` | `boolean` | `0`은 `false`, `1`은 `true`가 됩니다. 그 밖의 값이 있으면 테이블이 멈춥니다([§3.6](#테이블-전체-실패table-fatal)). |
| `BIT(n)` | 정수 타입 | 숫자가 그대로 유지됩니다. |
| `DATETIME` | `timestamp` | 저장된 날짜와 시각을 그대로 복사하며, 시간대를 옮기지 않습니다. [2장](02-evaluation-and-schema-conversion.md)의 `SOURCE_TIME_ZONE`을 참고하세요. |
| `TIMESTAMP` | `timestamptz` | 같은 시점이 유지됩니다. |
| `BLOB`, `BINARY`, `VARBINARY` | `bytea` | 바이트가 그대로 유지됩니다. |
| `BINARY(16)`, `VARBINARY(16)` | `uuid`(직접 고른 경우) | 바이트가 그대로 유지됩니다. 값이 16바이트가 아닌 행은 격리됩니다. |

### MySQL의 0 날짜와 잘못된 날짜

`0000-00-00`, `2024-00-15`, `2024-02-31` 같은 날짜는 Aurora DSQL에 없는 값입니다. Full Load는 그 대신 NULL,
컬럼의 `DEFAULT`, `1970-01-01` 중 하나를 씁니다. 자세한 규칙은
[§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)에 있습니다.

- **경고가 남습니다.** 활동 로그에 테이블마다 WARNING 줄이 하나 남고, 바뀐 값의 개수가 컬럼별로 나옵니다.
- **키 컬럼은 바꾸지 않습니다.** 기본 키나 고유 키에 있는 이런 날짜는 저장된 그대로 둡니다. Aurora DSQL이 그
  값을 거부하므로 그 행은 격리됩니다.
- **CDC의 동작이 다른 경우가 하나 있습니다.** `2024-02-31`처럼 그 달에 없는 날이면 Full Load는
  `1970-01-01`을 씁니다. CDC는 그런 값에서 멈춥니다.

## 3.4 다시 실행해도 안전한 병렬 배치 적재

Full Load는 작은 배치 여러 개를 동시에 씁니다. 배치 크기를 직접 정할 필요는 없습니다. 도구가 Aurora DSQL의
트랜잭션 한도와 연결 한도에 맞춥니다. 쓰기 충돌, 끊긴 연결, 일시적인 "server unavailable" 오류가 나면 그
배치를 자동으로 다시 시도합니다. 기본적으로 한 배치를 최대 20번까지 시도합니다.

### 다시 시도해도 중복이 생기지 않습니다

테이블에 이미 행이 있을 수 있으면, 도구는 타깃에 없는 기본 키의 행만 추가합니다. 기존 행은 절대 덮어쓰지
않습니다. 그래서 CDC가 쓴 더 새로운 값도 바뀌지 않습니다.

키 컬럼의 타입을 바꾸면, 새 타입이 키를 다른 형태로 저장해서 어떤 행이 이미 있는지 알 수 없는 경우가 있습니다.
이때 Full Load는 그 테이블을 멈추며, **Drop & reload**로 다시 적재해야 합니다. 텍스트를 숫자로, `DOUBLE`을
`text`로, `TIME`을 `interval`로, 시각이 있는 날짜를 `date`로, PostgreSQL `timestamptz`를 `timestamp`로,
`2026-01-31`과 다른 형태의 텍스트를 `date`로 바꾼 경우가 그 예입니다.

다만 CDC가 어떤 행을 삭제했다는 사실은 알 수 없으므로, 그 행을 다시 추가하게 됩니다. 그래서 CDC가 스트리밍하는
동안에는 Full Load를 실행할 수 없고, Start CDC는 실행 중인 Full Load가 끝나기를 기다립니다.
[다른 세션에서 시작한](04-cdc-and-dsql-constraints.md#다른-세션에서-cdc를-시작한-경우) 파이프라인도 마찬가지입니다.

두 개의 Full Load가 같은 테이블에 동시에 쓰는 일은 없습니다. 다른 브라우저에서 시작한 적재가 내 테이블 중 하나에
쓰고 있으면, 그 테이블에 대한 **Start**, **Retry**, **Reload**, **Replace**는 거부되고 메시지에 테이블 이름이
나옵니다. 그 적재를 지켜보려면 적재를 시작한 브라우저에서 앱을 여세요. **Start CDC**도 그 적재가 끝나기를
기다립니다([§4.3](04-cdc-and-dsql-constraints.md#start-cdc가-테이블을-기다리는-경우)).

### Identity 컬럼

키를 identity 컬럼으로 변환했다면, 도구가 그 시퀀스를 적재된 가장 큰 키 다음으로 옮깁니다. 그래서 cut over
후의 새 insert가 적재된 키와 충돌하지 않습니다. 이 작업은 적재가 완전히 끝났거나, 격리된 행을 받아들이기로 했을
때만 합니다.

### 보조 인덱스

보조 인덱스는 행을 적재하기 전에 만들어 둡니다. 빈 테이블에서 훨씬 빨리 빌드되기 때문입니다. Schema
Conversion이 테이블과 함께 인덱스를 만듭니다. **Drop & reload**는 인덱스를 다시 만들고, 빌드가 끝나기를 최대
10분 기다린 뒤 행을 적재합니다.

그래서 고유 인덱스는 적재 중에도 동작합니다. 고유 인덱스에 어긋나는 행은 격리되고, 나머지 행은 적재됩니다.

Aurora DSQL은 인덱스를 백그라운드에서 빌드하므로, 적재가 끝난 뒤에도 빌드가 진행 중일 수 있습니다. 단계에는
다음 메시지 중 하나가 표시됩니다.

| 메시지 | 의미 | 할 일 |
|---|---|---|
| *Waiting for Aurora DSQL to build the secondary indexes of N recreated table(s) before loading* | 인덱스가 다 빌드되거나 10분이 지나면 적재를 시작합니다. | 없습니다. |
| *Aurora DSQL is building secondary indexes: n of m built* | 데이터는 적재되었습니다. 아직 빌드 중인 인덱스가 필요한 쿼리는 당분간 느립니다. | 다음 단계로 넘어갑니다. 단, 알림에 이름이 나온 고유 인덱스는 cut over 전에 빌드가 끝나야 합니다. |
| *Secondary indexes built: all m* | 모든 인덱스가 준비되었습니다. | 없습니다. |
| *UNIQUE index build failed: a constraint is missing*, *UNIQUE index not created: a constraint is missing* 또는 *Secondary index builds failed* | Aurora DSQL이 인덱스를 빌드하거나 만들지 못했습니다. 고유 인덱스라면 제약이 빠진 상태입니다. | cut over 전에, 표 아래의 절차대로 고칩니다. |
| *Secondary indexes not created yet (N table(s))* | 이 인덱스를 만들기 전에 실행이 끝났습니다. 빠진 데이터는 없습니다. | **Retry unfinished tables**를 선택합니다. 데이터를 다시 적재하지 않고 인덱스만 만듭니다. |
| 인덱스가 **not confirmed**로 표시됨 | 인덱스를 만드는 중에 연결이 끊겼습니다. 인덱스가 이미 있을 수 있습니다. | Aurora DSQL에서 테이블을 확인하고, 인덱스가 없을 때만 만듭니다. |

**실패한 인덱스 빌드를 고치려면**

1. 알림에 나온 원인을 해결합니다. 고유 인덱스라면 중복된 행을 없앱니다.
2. 테이블에 그 인덱스가 아직 남아 있으면 삭제합니다.
3. 인덱스를 다시 만듭니다.

이 알림은 인덱스가 유효해질 때까지 남아 있습니다. 도구를 다시 시작하거나 **Append**로 다시 실행해도 없어지지
않습니다. 고유 인덱스는 **Cut over** 화면에서 한 번 더
확인합니다([§10.4](10-cut-over.md#고유-인덱스-확인하기)).

### 타깃 테이블의 트리거

도구는 트리거를 만들지 않습니다. 하지만 Aurora DSQL에 직접 만든 트리거가 있으면 Full Load가 쓰는 행마다
실행됩니다. 복사된 행에는 소스의 트리거가 한 일이 이미 들어 있습니다. 그래서 타깃의 트리거는 같은 일을 한 번 더
하게 되고, 트리거가 바꾼 행은 CHECKSUM 검증에서 소스와 일치하지 않습니다.

시작 대화 상자에는 체크한 테이블의 트리거가 나옵니다.

| 대화 상자의 알림 | 의미 | 할 일 |
|---|---|---|
| *N enabled triggers on tables this load writes* | 적재하는 동안 실행될 트리거입니다. | 시작하기 전에, 목록에 있는 `ALTER TABLE … DISABLE TRIGGER …` 문을 한 번에 하나씩 실행합니다. 나중에 트리거를 다시 활성화합니다. |
| *N triggers are dropped with their tables* | 이 실행이 테이블을 삭제하고 다시 만들기 때문에 트리거가 없어집니다. | 목록에 있는 `CREATE TRIGGER` 문을 저장해 두었다가 나중에 실행합니다. |
| *N triggers are dropped with their tables and views* | 삭제하는 테이블을 읽는 뷰도 함께 삭제하고 다시 만들기 때문에 뷰의 트리거도 없어집니다. 이름에 대소문자가 섞인 뷰를 v0.1.570 이하 버전이 소문자 이름으로 만들어 둔 사본이 있으면, 그 사본의 트리거도 목록에 나옵니다. | 위와 같습니다. |

여기서 "나중에"는 **Full load only**라면 적재가 끝난 뒤입니다. **Full load + CDC**라면 cut over에서 CDC의
최종 드레인이 끝난 뒤입니다. CDC의 쓰기도 트리거를 실행시키기 때문입니다.

### 페이지 헤더에서 시작하기

Full Load가 있는 마이그레이션 유형에서는 페이지 헤더의 **Start migration**(첫 실행 뒤에는 **Re-run
migration**)이 같은 대화 상자를 엽니다. **Drop & reload** 선택은 확인한 그 실행에만 적용됩니다. 다음 대화
상자는 다시 **Append**로 시작합니다.

적재되지 않은 테이블이 남았으면 헤더 버튼은 **Retry unfinished tables (N)** 입니다. 모든 테이블을 다시 적재하려면
Full Load 단계의 **Re-run all tables**를 사용하세요.

**CDC only**에는 Full Load 단계가 없으므로 헤더 버튼은 **Continue to CDC**입니다. 도구로 테이블을 적재하려면
마이그레이션 유형을 **Full load + CDC**로 바꾸세요.

## 3.5 워터마크 — Full Load와 CDC를 잇는 시작 지점

**워터마크**는 소스의 변경 스트림에서 CDC가 시작하는 지점입니다. 도구는 어떤 테이블도 읽기 전에 워터마크를
기록합니다. 그래서 CDC는 적재 중과 적재 후에 일어난 변경을 모두 재생할 수 있습니다. Full Load와 CDC 양쪽에 들어
있는 변경은 문제가 되지 않습니다. CDC가 모든 변경을 기본 키 기준으로 적용하기 때문입니다
([§4.3](04-cdc-and-dsql-constraints.md#43-무손실-full-load--cdc-핸드오프)).

| 소스 | 워터마크에 기록하는 내용 |
|---|---|
| **MySQL** | binlog 파일과 위치, GTID 셋, `gtid_mode`. `gtid_mode=ON`이면 CDC는 그 GTID 셋 다음부터 시작합니다. 아니면 그 파일과 위치에서 시작합니다. |
| **PostgreSQL** | WAL(write-ahead log)의 위치(LSN)와, 도구가 그 위치에서 만든 복제 슬롯 및 publication. 슬롯은 그 지점부터의 WAL을 붙잡아 두므로 소스의 디스크 사용량을 지켜보세요. |

워터마크에는 테이블별 행 수도 표시됩니다. 소스를 스캔하지 않으려고 **추정치**를 씁니다. 정확한 비교는
Validation이 합니다([5장](05-validation.md)).

### MySQL: 시작 지점을 정확하게 맞추기

binlog 위치에는 아직 커밋되지 않은 트랜잭션이 포함될 수 있습니다. Full Load는 그 트랜잭션을 보지 못하고, CDC는
그 뒤에서 시작합니다. 그대로 두면 그 트랜잭션은 사라집니다. **Full load + CDC**에서 도구는 이 손실을 다음과 같이
막습니다.

| 소스 | 도구가 하는 일 | 필요한 것 |
|---|---|---|
| `gtid_mode=ON` | 없습니다. GTID 셋에는 커밋된 트랜잭션만 들어갑니다. | 없습니다. |
| `gtid_mode`가 `ON`이 아님 | 어떤 테이블도 읽기 전에 `FLUSH BINARY LOGS`를 한 번 실행합니다. 그러면 MySQL은 binlog에 있는 트랜잭션이 모두 커밋될 때까지 기다립니다. 보통 수 밀리초이며, 그동안 새 커밋도 기다립니다. | `RELOAD` 권한. |
| enhanced binlog를 쓰는 Aurora MySQL, `gtid_mode`가 `ON`이 아님 | 실행을 멈춥니다. | `gtid_mode=ON`으로 설정하거나 enhanced binlog를 끕니다. |

**XA 트랜잭션.** 워터마크 전에 `XA PREPARE`로 준비된 트랜잭션도 빠질 수 있습니다. 도구는 발견한 트랜잭션이 끝나기를
최대 30초 기다리고, 그래도 준비 상태인 것이 있으면 실행을 멈춥니다. MySQL 8.0.19 이상에서 이를 확인하려면
`XA_RECOVER_ADMIN` 권한이 필요합니다. 권한이 없으면 경고를 기록하고 계속합니다.

사전 점검 항목 **CDC start point can be made exact**가 권한과 enhanced binlog를 확인합니다. 시작 지점을 정확하게
맞출 수 없으면, 도구는 테이블을 읽기 전에 실행을 멈추고 해결 방법을 알려 줍니다.

### Full load only로 실행하고 나중에 CDC를 쓰려면

Full load only 실행도 가능하면 워터마크를 기록합니다. 바이너리 로깅이 꺼져 있는 것처럼 소스가 CDC를 쓸 준비가
되지 않았어도 적재는 정상적으로 됩니다. 그 지점에서 CDC를 시작할 수 없을 뿐입니다.

- **`gtid_mode=ON`이 아닌 MySQL:** 도구가 `FLUSH`를 실행하지 않으므로 워터마크가 정확하지 않습니다. 나중에
  Start CDC에 *This start point was recorded without waiting for in-flight commits*가 표시됩니다. 정확한 시작
  지점이 필요하면 **Full load + CDC**로 Full Load를 다시 실행하세요.
- **PostgreSQL:** 이 실행은 복제 슬롯을 만들지 않습니다. 그래서 새 CDC 스택은 선택한 모든 테이블을 먼저 다시
  복사합니다.

### 새 시작 지점에는 새 CDC 토픽이 필요합니다

CDC 스택이 **스트리밍한 적이 있으면** 새 워터마크를 바로 기록할 수 없습니다. 스택에 남아 있는 이전 변경이 다시
적재한 테이블을 덮어쓰고, 더 새로운 변경 중 일부는 건너뛰기 때문입니다. 이런 손상은 CHECKSUM 검증에서만
드러납니다.

그래서 도구는 시작 지점을 새로 기록하는 동작을 모두 거부합니다. **Start Full Load**, **Re-run Full Load**,
**Re-run all tables**, 그리고 페이지 헤더의 **Re-run migration**입니다. **Full load + CDC**에서 스택이 Start 후에
멈춰 있거나, CloudFormation이 그 Start를 롤백한 경우에 해당합니다.

**CDC가 스트리밍한 뒤에 새 시작 지점을 기록하려면**

1. CDC가 실행 중이면 **Stop CDC**를 선택합니다.
2. **Delete CDC infrastructure**를 선택하고 다시 배포합니다. 새 스택의 토픽은 비어 있습니다.
3. **Drop & reload**로 **Re-run Full Load**를 실행합니다.
4. **Start CDC**를 선택합니다.

다음 표는 CDC 상태별로 실행할 수 있는 동작입니다. "시작 지점을 유지하는 동작"은 **Retry unfinished tables**,
**Reload specific tables**, 테이블의 **Reload**, **Change & reload**입니다.

| CDC 상태 | 시작 지점을 새로 기록하는 동작 | 시작 지점을 유지하는 동작 |
|---|---|---|
| 아직 스트리밍한 적 없음 | 가능합니다. | 가능합니다. |
| 스트리밍 중 | 비활성화됩니다. 위 절차를 따릅니다. | 비활성화됩니다. CDC를 멈추고 동작을 실행한 뒤 CDC를 다시 시작합니다. |
| Start, Stop, Delete가 진행 중 | 비활성화됩니다. 끝나기를 기다립니다. | 비활성화됩니다. 끝나기를 기다립니다. |
| 스트리밍한 뒤 멈춤 | 거부됩니다. 위 절차를 따릅니다. | 가능합니다. 그 뒤에 CDC를 다시 시작합니다. |

> [!IMPORTANT]
> Stop CDC 후에는 CDC 토픽의 보존 기간이 끝나기 전에 CDC를 다시 시작하세요. 토픽에는 Aurora DSQL이 아직 받지
> 못한 변경이 있습니다. 보존 기간이 지나면 그 변경은 사라집니다.

앱을 재시작한 직후처럼 도구가 CDC 상태를 아직 읽지 못했으면 시작 지점을 새로 기록할 수 없습니다. CDC 단계에서
**Re-check CDC state**를 선택하세요. 상태를 읽지 못했다면 먼저 AWS 접근 권한을 고치세요.

### Start CDC가 더 새로운 시작 지점을 거부할 때 (MySQL)

마이그레이션 유형을 바꿔도 이 규칙을 피할 수 없습니다. MySQL에서 Start CDC는 스택이 마지막으로 시작한 지점보다 더
새로운 시작 지점을 거부합니다. 나중에 실행한 Full load only의 워터마크나 더 뒤의 **Manual** 지점이 그 예입니다.
마지막 시작 지점과 같거나 그보다 이전인 지점은 받아들이며, 스트림을 이어 갑니다.

| 메시지 | 원인 |
|---|---|
| *This CDC stack cannot start from a newer start point* | 스택이 스트리밍한 적이 있거나 CloudFormation이 첫 Start를 롤백했는데, 새 지점이 그보다 뒤입니다. 멈춘 스택의 마지막 Start에 시작 지점이 없었다면 모든 지점을 거부합니다. |
| *This CDC stack's last start point is not known* | CloudFormation이 첫 Start를 롤백했고, 도구가 그때 쓴 시작 지점을 찾을 수 없습니다. 모든 시작 지점을 거부합니다. |

계속하려면 앞 절의 절차를 따르세요. **CDC only**라면 Full Load는 건너뜁니다. CDC 인프라를 삭제하고 다시 배포한
뒤 CDC를 시작하세요.

**Append로 실행한 Full Load 뒤의 CDC only.** 그 Full Load가 타깃에 이미 있던 행을 그대로 두었다면, 그 행은 오래된
값일 수 있습니다. CDC는 이를 바로잡지 않습니다. CDC를 시작하기 전에 **Full load + CDC**로 바꾸고 **Drop &
reload**로 다시 적재하세요.

**PostgreSQL**에는 이런 거부가 없습니다. 나중에 실행한 적재의 워터마크가 무엇이든, Start CDC는 스택 자체의 복제
슬롯에서 이어 갑니다. 스택의 소스 커넥터가 한 번도 스트리밍하지 않았다면 선택한 모든 테이블을 먼저 다시
복사합니다.

## 3.6 실패를 격리하는 방식과 한 가지 예외

잘못된 행 하나가 테이블을 멈추지 않고, 실패한 테이블 하나가 다른 테이블을 멈추지 않습니다. 예외가 하나 있습니다.
오류 없이 바뀌어 버릴 값이 있으면 그 테이블 전체를 멈춥니다.

### 행 단위 quarantine (테이블은 계속 적재)

Aurora DSQL이 어떤 행을 거부하면, 도구는 그 행을 건너뛰고 나머지를 적재합니다. 건너뛴 행은
**격리(quarantine)** 상태가 됩니다. 타깃에는 없고 오류 로그에 나온다는 뜻입니다. 흔한 이유는 1 MiB 한도를 넘는
값, 고유 인덱스의 중복 값, MySQL 텍스트 값에 든 NUL 문자(`0x00`)입니다. PostgreSQL 텍스트에는 NUL 문자를 담을 수
없습니다.

- **로그에 나오는 내용.** 테이블, 이유, 기본 키가 나오며 다른 값은 나오지 않습니다. 키 값도 정수, boolean,
  UUID일 때만 표시합니다. 이메일 주소 같은 다른 타입이면 `<withheld>`로 표시합니다.
- **한도.** 격리된 행이 약 1,000개가 되면 테이블이 실패합니다. 테이블의 메시지에 첫 번째 행의 이유가 나오고, 오류
  로그에는 처음 몇 행이 나옵니다. 공통 원인을 해결한 뒤 테이블을 다시 시도하세요. 여러 worker가 읽는 테이블은 더
  일찍 한도에 닿을 수 있습니다.
- **일시적인 오류로는 행을 격리하지 않습니다.** 배치가 재시도 횟수를 다 쓰면 테이블이 실패하며, 다시 시도할 수
  있습니다. 이 때문에 격리되는 행은 없습니다.

### 테이블 전체 실패(table-fatal)

컬럼 타입에 맞지 않는 값 중에는 Aurora DSQL이 오류 없이 바꿔 버리는 것이 있습니다. 도구는 이런 값을 쓰지 않고
테이블을 멈춥니다. 메시지에는 컬럼과 타입이 나오며, 값은 나오지 않습니다.

| 소스 값 | 예 |
|---|---|
| `boolean`이 된 컬럼의 0과 1이 아닌 숫자(예: MySQL `TINYINT(1)`) | `2` |
| `boolean`으로 바꾼 MySQL 텍스트 컬럼의 값 중 불리언 단어(`true`, `false`, `yes`, `no`, `on`, `off`, `1`, `0`)가 아닌 텍스트 | `maybe` |
| 타깃의 `numeric(p,s)`가 담을 수 있는 것보다 소수 자릿수가 많은 값. 숫자 컬럼은 물론, `numeric`으로 바꾼 텍스트 컬럼도 해당합니다. | `numeric(10,2)`에 `1.2345` |
| 정수 컬럼에 들어가는 소수 | `bigint`에 `1.5` |
| 00:00:00보다 작거나 24:00:00보다 큰 MySQL `TIME` | `-01:00:00` |

소수 자릿수가 많은 값과 정수 컬럼의 소수는, Evaluation 후에 소스 타입이 바뀌었거나 Schema Conversion에서 더 좁은
타입을 골랐을 때 생깁니다.

> [!IMPORTANT]
> 두 종류의 숫자는 여전히 오류 없이 반올림됩니다. 하나는 소수 자릿수가 더 적은 `numeric` 컬럼에 적재하는
> `FLOAT`나 `DOUBLE` 값입니다. 다른 하나는 정밀도 없이 선언한 PostgreSQL `numeric` 값으로, 기본 타입인
> `numeric(18,6)` 컬럼에 적재할 때 반올림됩니다. 직접 고른 타입에서도 값의 일부가 오류 없이 빠질 수 있습니다.
> 예를 들어 `date` 컬럼에서는 시각이 없어집니다.

### 실행 수준 판정

실패한 테이블이나 격리된 행이 있으면 실행은 완료된 것이 아닙니다. 단계에는 *2 tables not loaded*나 *Loaded - 3
rows dropped*처럼 무엇이 빠졌는지 표시됩니다. 완료하는 방법은 두 가지입니다.

- 원인을 해결하고 해당 테이블을 다시 적재합니다.
- 격리된 행만 문제라면 **Accept quarantined rows & continue**를 선택합니다. 그 행은 계속 빠져 있으며,
  Validation도 계속 차이로 보고합니다. 나중에 다시 적재하거나 재시도해서 빠진 행이 더 늘어나거나 다른 테이블의
  행이 빠지면 도구가 다시 묻습니다.

### 대처 방법

| 증상이나 메시지 | 원인 | 할 일 |
|---|---|---|
| 테이블에 *N dropped* | Aurora DSQL이 그 행을 거부했습니다. | [격리된 행 해결하기](#격리된-행-해결하기)를 봅니다. |
| 재시도 후에도 테이블이 *Failed* | Aurora DSQL의 일시적인 오류가 너무 오래 이어졌습니다. | **Retry unfinished tables**를 선택합니다. |
| *Failed*: 컬럼 "cannot be loaded without changing its values", 또는 컬럼이 `boolean`이나 `time`에 매핑됨 | 값이 컬럼 타입에 맞지 않습니다. | [맞지 않는 컬럼 해결하기](#맞지-않는-컬럼-해결하기)를 봅니다. |
| *Failed*: "two source rows … have the same primary key" 또는 "Aurora DSQL already has the primary key of a source row" | 키 컬럼에 고른 타입에서는 소스의 키 두 개가 같은 값이 됩니다. 또는 다른 프로그램이 테이블에 썼습니다. 또는 이전 적재가 이미 그 행을 썼는데, 도구가 새 타입의 키를 알아보지 못합니다. | 메시지에 나온 대로 고칩니다. 보통은 키 컬럼에 값이 서로 구별되는 타입을 지정하고 **Replace**로 테이블을 다시 적용한 뒤, **Retry unfinished tables**를 선택합니다. 이전 적재가 채운 테이블이라면 **Drop & reload**를 선택합니다. |
| *Failed*: "quarantine cap … reached" | 거부된 행이 너무 많습니다. 보통 공통된 이유가 하나 있습니다. 메시지에 첫 번째 행의 이유가 나옵니다. | 그 이유를 해결하거나 컬럼을 제외한 뒤 **Retry unfinished tables**를 선택합니다. |
| "a load worker process ended unexpectedly" | 대개 태스크의 메모리가 부족했습니다. | *Tables in parallel*이나 *Batches per table*을 낮추거나, [태스크 메모리를 늘립니다](07-performance-and-tuning.md#태스크-크기-정하기ecs-fargate). 그런 다음 **Retry unfinished tables**를 선택합니다. |
| "apply this view again in Schema Conversion", "these views" 또는 "3 views again (see the activity log)" | 적재가 도중에 끝났습니다. 테이블을 읽는 뷰는 적재 전에 삭제했는데, 그 뷰가 읽는 테이블이 모두 적재되지는 않았습니다. | 메시지에 고칠 내용이 있으면 먼저 고칩니다. **Retry unfinished tables**를 선택합니다. 그런 다음 Schema Conversion에서 각 뷰의 **Apply to target**을 선택합니다. Full load + CDC 마이그레이션에서는 CDC를 시작하기 전에 하세요. CDC가 실행되는 동안에는 Schema Conversion에서 아무것도 적용할 수 없습니다. 뷰 이름은 활동 로그에 있습니다. |
| 정지, 크래시, 재시작 뒤에 테이블이 *Pending* 또는 *Failed* | 실행이 중단되었습니다. | 단계가 요청하면 **Connect**에서 두 연결을 확인합니다. 그런 다음 **Retry unfinished tables**를 선택합니다. |
| *N selected tables do not exist on the target* | 스키마를 적용하지 않았거나 테이블이 삭제되었습니다. | 그 테이블의 Schema Conversion을 적용한 뒤 적재합니다. |
| *Full Load finished — counts differ from the pre-load estimate* | 소스 행 수가 추정치이기 때문입니다. | 없습니다. 정확한 비교는 Validation으로 합니다. |

#### 격리된 행 해결하기

**격리된 행을 적재하려면**

1. **Download Full Load error log**를 선택하고, 행마다 이유를 읽습니다.
2. 원인을 해결합니다. 소스 값을 고치거나, Schema Conversion에서 컬럼 타입을 바꾸고 테이블을 다시 적용합니다.
3. 그 테이블에서 **Reload**를 선택합니다.

도저히 맞출 수 없는 컬럼이라면 대신 **Exclude column & reload**를 선택하세요. 그 컬럼의 값 없이 테이블을 다시
적재합니다([§13.7](13-excluding-tables-and-columns.md#격리-또는-dead-letter에서)).

#### 맞지 않는 컬럼 해결하기

**컬럼 타입을 바꾸고 다시 시도하려면**

1. 소스 타입이 바뀌었으면 Evaluation을 다시 실행합니다.
2. Schema Conversion에서 값을 담을 수 있는 타입을 컬럼에 지정합니다. 예를 들어 `boolean` 대신 `smallint`를,
   `time` 대신 `interval`을 씁니다.
3. **Replace**로 테이블을 다시 적용합니다.
4. **Retry unfinished tables**를 선택합니다.

소스 데이터를 고치거나 그 컬럼을 제외해도 됩니다.

## 3.7 재개 가능성

Full Load가 중단되면 **Retry unfinished tables**로 이어 갈 수 있습니다. 이어 가는 단위는 테이블입니다.

- **끝난 테이블은 그대로 유지됩니다.** 다시 적재하지 않습니다.
- **끝나지 않은 테이블은 첫 행부터 다시 적재합니다.** 아주 큰 테이블이 거의 끝날 때 멈췄더라도 전체를 다시
  읽습니다.
- **원래 워터마크가 유지됩니다.** 그래서 여전히 그 지점에서 CDC를 시작할 수 있습니다.

### 적재한 뒤 다른 테이블 선택하기

적재한 뒤에도 테이블 선택을 바꿀 수 있습니다. **Full load + CDC**에서는 CDC를 처음 시작하기 전까지만 바꿀 수
있습니다. 전체 규칙은 [§13.7](13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)에 있습니다.

- **테이블의 체크를 해제하면** Aurora DSQL에 그대로 남고, 이 마이그레이션은 그 테이블을 더 이상 다루지
  않습니다.
- **새 테이블을 체크했으면** **Retry unfinished tables**를 선택해 적재하세요.

원래 워터마크는 나중에 추가한 테이블을 포함하지 않습니다.

- **Full load only:** CDC 유형으로 바꿀 수 없습니다. 이 잠금을 풀려면 그 테이블의 체크를 해제하거나, **Drop &
  reload**로 **Re-run Full Load**를 실행하세요.
- **Full load + CDC:** CDC가 그 테이블을 빈틈없이 캡처할 수 있게 되면 재시도가 테이블을 적재합니다. MySQL에서는
  시작 지점의 기록이 없는 테이블을 재시도가 거부합니다. 그런 테이블은 **Drop & reload**로 **Re-run all
  tables**를 실행하세요.

이런 재실행에는 **Append**를 쓰지 마세요. 이전 행을 그대로 두므로, 그 뒤에 소스에서 일어난 update와 delete가
빠집니다.

## 3.8 병렬 적재

Full Load는 여러 테이블을 동시에 복사하고, 큰 테이블은 나누어서 더 빨리 적재합니다. 대규모 마이그레이션이라면
*Tables in parallel*을 높이세요. 다른 설정은 기본값을 바꿀 일이 거의 없습니다.

### 튜닝

- **대규모 마이그레이션:** *Tables in parallel*을 태스크의 vCPU 수(최대 16)에 맞추세요. Full Load는 태스크의
  vCPU를 최대 16개까지 쓸 수 있습니다.
- **프로덕션 소스:** 2–4에서 시작하세요
  ([§7.3](07-performance-and-tuning.md#73-소스-부하-최소화)).

값은 **Settings → Full Load**에서 바꿉니다. 모든 설정과 한도는
[§7.2](07-performance-and-tuning.md#72-병렬수-튜닝)에, 측정 결과는 [부록](12-performance-test-results.md)에
있습니다.

### 동작 방식

*Tables in parallel*(`TABLE_PARALLELISM`)은 동시에 적재하는 테이블 또는 테이블 부분의 수입니다. 행이 가장 많은
것부터 시작합니다.

큰 테이블은 여러 기본 키 범위로 나누어 읽고 씁니다. Aurora DSQL은 테이블의 키 범위 하나를 약 20,000 rows/s로
쓰므로, 범위가 여러 개면 더 빠릅니다. 이 값은 Aurora DSQL의 2026년 11월 스토리지 업그레이드 이전인 2026년 10월에
측정했습니다. AWS에 따르면 이 업그레이드는 쓰기 처리량을 높이며, 기본 키가 항상 증가하는 테이블에서 효과가 가장
큽니다.

테이블은 다음 조건을 모두 만족할 때만 나눕니다.

- 기본 키의 첫 컬럼이 정수입니다.
- 추정 행 수가 충분히 많습니다. 기준은 다음 표에 있습니다.
- *Tables in parallel*이 1보다 큽니다.

범위 수는 *Reader shards per large table*(`FULL_LOAD_READER_SHARDS`)이 정합니다.

| 값 | 일어나는 일 |
|---|---|
| `0`(자동, 기본값) | 5,000,000행 이상인 테이블을 2,500,000행마다 범위 하나씩, 최대 32개로 나눕니다. 예를 들어 1,000만 행이면 범위가 4개입니다. |
| `1` | 어떤 테이블도 나누지 않습니다. |
| `2`–`32` | 행 수가 `SHARD_MIN_ROWS` 이상인 테이블을 정확히 그 수의 범위로 나눕니다. |

행 수는 추정치입니다. MySQL 8.0 이상(Aurora MySQL 3)에서는 InnoDB에서 직접 읽습니다. MySQL이 기본적으로 하루 동안
캐시하는 사본(`information_schema_stats_expiry`)은 쓰지 않습니다.

**범위를 읽는 방식:**

- **PostgreSQL:** 여러 worker가 한 테이블의 범위를 나누어 맡을 수 있습니다. 모두 같은 스냅샷을 공유합니다.
- **MySQL:** 세션 하나가 스냅샷 하나에서 모든 범위를 읽습니다. 그래서 테이블은 연결 하나와 worker 하나만 씁니다.
  값을 2 이상으로 직접 지정하면 달라질 수 있으며, 다음 절에서 설명합니다.

**소스 연결이 끊기면** 도구가 그 테이블이나 범위를 다시 읽습니다. 부분으로 나누어 읽는 MySQL 테이블은 예외입니다.
그 테이블은 이유(*range 2 of 4*)와 함께 *Failed*가 됩니다. **Retry unfinished tables**를 선택하세요.

### 나누어 읽은 테이블에는 CDC의 재생이 필요합니다(MySQL)

기본 설정에서는 MySQL 테이블을 부분으로 나누어 읽지 않으므로, 이 절을 건너뛰어도 됩니다. MySQL 테이블은 다음
조건을 모두 만족할 때만 부분으로 나누어 읽습니다.

- *Reader shards per large table*이 2 이상입니다.
- 마이그레이션 유형이 **Full load + CDC**이고, 시작 지점에 binlog 파일과 위치가 있습니다.
- Aurora DSQL에 있는 그 테이블의 모든 고유 키에 기본 키의 첫 컬럼이 들어 있습니다.

이때는 부분마다 별도의 worker가 자신의 스냅샷에서 읽습니다. 더 빠르지만, 읽는 동안 키가 바뀐 행은 두 번 복사되거나
아예 복사되지 않을 수 있습니다. CDC가 워터마크부터의 변경을 재생하기 전까지는 **복사본이 일관되지 않습니다**.
진행 표에는 테이블 이름 아래에 *read in K parts*가 표시됩니다.

도구는 이 재생을 건너뛰게 만드는 동작을 모두 거부합니다.

| 거부하는 동작 | 할 일 |
|---|---|
| 테이블의 체크를 해제하거나 테이블 규칙으로 선택 해제 | CDC를 시작하기 전에 리더 하나로 다시 적재합니다. CDC를 시작한 뒤에는 테이블 집합이 고정됩니다. |
| **Full load only**로 전환 | 리더 하나로 다시 적재하거나, CHECKSUM 검증으로 복사본이 소스와 일치함을 증명합니다. |
| 워터마크보다 나중인 **Manual** 지점에서 Start CDC | **Automatic**이나, 워터마크와 같거나 그보다 이전인 지점을 씁니다. 이런 지점은 거부하지 않습니다. 더 나중의 지점을 쓰려면 먼저 **Full load only**의 경우처럼 테이블을 다시 적재하거나 일치함을 증명합니다. |

**리더 하나로 테이블을 다시 적재하려면**

1. **CDC only**라면 먼저 마이그레이션 유형을 **Full load + CDC**로 바꿉니다.
2. **Settings → Full Load**에서 *Reader shards per large table*을 0이나 1로 설정합니다.
3. 단계에 **Retry unfinished tables**가 있으면 선택합니다. 없으면 **Reload specific tables**를 선택하고 그
   테이블을 체크합니다. **Append**를 골라도 도구는 그 테이블을 삭제하고 다시 적재합니다.

**CHECKSUM 검증으로 복사본이 일치함을 증명하려면**

1. 시작 지점을 **Automatic**으로 두고 CDC를 시작한 뒤, CDC가 따라잡을 때까지 기다립니다.
2. *Fast sweep*을 끄고 **Row count + checksum**으로 Validation을 실행합니다. 테이블이 일치하면 거부가 끝납니다.

Start CDC만으로는 거부가 끝나지 않습니다. CDC가 그 테이블을 재생했는지 도구가 알 수 없기 때문입니다. Start가
스트리밍하기 전에 실패했다면 시작 지점을 **Automatic**으로 두고 CDC를 다시 시작하세요.

**Re-run Full Load**, **Re-run all tables**, **Re-run migration**은 시작 지점을 새로 기록하므로 이런 테이블을 항상
삭제하고 다시 적재합니다.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [2. Evaluation과 Schema Conversion](02-evaluation-and-schema-conversion.md) | [4. CDC 동작 방식과 DSQL 제약 처리](04-cdc-and-dsql-constraints.md) |
