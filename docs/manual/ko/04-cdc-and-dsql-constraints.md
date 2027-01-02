# 4. CDC 동작 방식과 DSQL 제약 처리

[사용자 매뉴얼](README.md) › 4. CDC 동작 방식과 DSQL 제약 처리

_언어: [English](../en/04-cdc-and-dsql-constraints.md) | **한국어** | [日本語](../ja/04-cdc-and-dsql-constraints.md)_

**CDC**(변경 데이터 캡처)는 Full Load 후에 소스에서 일어나는 모든 insert, update, delete를 Aurora
DSQL로 스트리밍합니다. CDC는 선택 사항입니다.

- **CDC가 맞는 경우**: 데이터베이스가 크거나 쓰기가 많아서, 다운타임을 최소로 줄여 cut over하려는 경우.
- **Full Load만으로 충분한 경우**: 쓰기를 잠시 멈춰도 되는 경우.

CDC에서 컬럼을 빼려면 [13.8 CDC 캡처 목록](13-excluding-tables-and-columns.md#138-cdc-캡처-목록)을
보세요.

**이 페이지의 내용**

- [이 페이지에서 쓰는 용어](#이-페이지에서-쓰는-용어)
- [4.1 파이프라인](#41-파이프라인)
- [4.2 CDC는 스키마가 아니라 데이터를 복제 — 중요](#42-cdc는-스키마가-아니라-데이터를-복제--중요)
- [4.3 무손실 Full Load → CDC 핸드오프](#43-무손실-full-load--cdc-핸드오프)
- [4.4 싱크가 데이터 경로에서 DSQL 제약을 처리하는 방식](#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)
- [4.5 1 MiB 값당 한도, 그리고 DLQ](#45-1-mib-값당-한도-그리고-dlq)
- [4.6 CDC 진행 모니터링 (마이그레이션 모니터)](#46-cdc-진행-모니터링-마이그레이션-모니터)

## 이 페이지에서 쓰는 용어

- **Full load + CDC**와 **CDC only**: CDC를 쓰는 두 가지 마이그레이션 유형입니다. **CDC only**에는 Full
  Load 단계가 없습니다.
- **싱크(sink)**: 변경을 Aurora DSQL에 쓰는 커넥터입니다.
- **Dead letter**: 싱크가 적용할 수 없어서 따로 빼 둔 변경입니다. 싱크는 이 변경을 dead letter
  큐(**DLQ**)로 보내고 나머지 변경을 계속 적용합니다.
- **워터마크**: 소스의 변경 로그에서 CDC가 시작하는 위치입니다.
- **Stream lag**: Aurora DSQL이 소스보다 얼마나 뒤처져 있는지를 시간으로 나타낸 값입니다.
- **Drop & reload**: Full Load의 선택지입니다. 타깃 테이블을 삭제하고 다시 만든 뒤 모든 행을
  적재합니다.
- **CHECKSUM**: Validation의 **Row count + checksum** 모드입니다. 행 수만이 아니라 값까지 비교합니다.
- **재키잉된 테이블**: Aurora DSQL의 기본 키에 소스 기본 키에 없는 컬럼이 들어 있는 테이블입니다. Schema
  Conversion에서 **Composite key**를 선택하면 이렇게 됩니다.
- **`42703`, `23505` 등**: Aurora DSQL이 반환하는 오류 코드(SQLSTATE)입니다.

## 4.1 파이프라인

<p align="center">
  <img src="../../images/architecture-cdc-pipeline.png" alt="CDC 파이프라인: 소스 변경 로그(MySQL binlog / PostgreSQL의 논리 복제 슬롯을 통한 WAL) → Debezium 소스 커넥터 → Amazon MSK(PK로 키잉한 테이블별 토픽 + DLQ) → 커스텀 DSQL 싱크 커넥터 → Aurora DSQL" width="900">
</p>

변경은 세 부분을 차례로 거칩니다. 도구가 이 세 부분을 사용자의 AWS 계정에 배포하고 모니터링합니다.

1. **소스 커넥터**가 소스의 변경 로그를 읽습니다. 소스 커넥터는 Debezium이며 MSK Connect에서 실행됩니다.
   - **MySQL:** 변경 로그는 바이너리 로그(binlog)입니다.
   - **PostgreSQL:** 변경 로그는 WAL(write-ahead log)이며, 논리 복제 슬롯을 통해 읽습니다.
2. **Amazon MSK**(Kafka)가 변경을 저장합니다. 테이블마다 **토픽**이 따로 있고, 한 행의 변경은 순서가
   유지됩니다.
3. **싱크 커넥터**가 변경을 Aurora DSQL에 적용합니다. 이 커넥터도 MSK Connect에서 실행됩니다.

쓰기 충돌(`SQLSTATE 40001`)이 나면 싱크는 그 **트랜잭션**을 재시도합니다. Aurora DSQL이 영구적으로
거부하는 행은 **dead letter로** 보냅니다. Dead letter는 CDC 단계에서 볼 수
있습니다([§4.5](#dlq-들여다보기)).

### 도구가 소스에 쓰는 것

소스는 읽기 전용으로 유지됩니다. 예외는 다음과 같습니다.

- **PostgreSQL:** 도구가 논리 복제 슬롯을 만들고, 마이그레이션하는 테이블만 담은 publication을 만듭니다.
  CDC 인프라를 삭제할 때 둘 다 삭제합니다.
- **PostgreSQL의 일부 경우:** 재키잉된 테이블에 `REPLICA IDENTITY FULL`을 설정합니다. Full Load 뒤에
  선택한 테이블을 추가하는 경우처럼, 도구가 만든 publication을 수정하기도 합니다. `REPLICA IDENTITY` 설정은
  CDC 인프라를 삭제한 뒤에도 남습니다.
- **`gtid_mode=ON`이 아닌 MySQL:** Full load + CDC 실행이 시작 지점을 기록한 직후 `FLUSH BINARY LOGS`를
  한 번 실행합니다([§3.5](03-full-load.md#35-워터마크--full-load와-cdc를-잇는-시작-지점)).

## 4.2 CDC는 스키마가 아니라 데이터를 복제 — 중요

CDC는 행의 변경을 복제하며 DDL은 복제하지 않습니다. 소스의 `ALTER TABLE`, `CREATE`, `DROP`은 Aurora
DSQL에 전달되지 않습니다. CDC가 실행되는 동안 소스 스키마를 바꾸면 Aurora DSQL에서도 대응하는 변경을 직접
하세요.

양쪽이 일치할 때까지 Aurora DSQL이 받을 수 없는 행은 dead letter가 되고, 다시 시도되지 않습니다. 이런
테이블이 있으면 Cut over가 잠깁니다. 잠금을 풀려면, 마지막 dead letter 이후에 시작한 CHECKSUM을 그
테이블이 통과해야 합니다([§5.5](05-validation.md#55-cdc-dead-letter와-cut-over)).

> [!TIP]
> NULL을 허용하는 컬럼을 추가할 때는 소스보다 Aurora DSQL에 **먼저** 추가하세요. 이 순서는 안전하며 dead
> letter가 생기지 않습니다.

**소스 스키마 변경에 대처하려면**

1. CDC 단계에서 **Source schema change detected** 배너나 **Source schema changed on N captured
   table(s)** 알림을 읽습니다. 줄마다 테이블 이름과 바뀐 내용이 나옵니다.
2. Aurora DSQL에서 테이블의 정의를 고칩니다.
   - **추가되거나 이름이 바뀐 컬럼:** **Fix target schema…** 버튼을 선택하고, SQL 문을 검토한 뒤 **Apply
     N statement(s)** 버튼을 선택합니다. 그런 다음 Validation이 그 컬럼을 비교하도록 1단계(Evaluation)를
     다시 실행합니다.
   - **그 밖의 변경:** 먼저 1단계를 다시 실행합니다. 그런 다음 고칠 것이 있는지 [아래
     표](#cdc-중-소스-스키마-드리프트-감지처리)에서 찾습니다. 테이블을 다시 만들거나 컬럼을 삭제해야
     한다면, 3번에서 CDC를 멈춘 뒤에 합니다.
3. 테이블의 행을 최신 상태로 맞춥니다. 이미 따로 빼 둔 행은 다시 적용되지 않습니다.
   - **Full load + CDC:** 아래의 **CDC를 멈추고 테이블을 다시 적재하려면** 절차를 따릅니다.
   - **CDC only:** [행을 직접 바로잡습니다](#cdc-only에서-테이블-복구하기).
4. 빨간 알림이 아직 남아 있으면 **Check again**을 선택합니다.
5. 테이블을 CHECKSUM으로 검증합니다.

2번 대신 소스에서 변경을 되돌려도 됩니다.

**CDC를 멈추고 테이블을 다시 적재하려면** (Full load + CDC)

1. [CDC가 따라잡을](#46-cdc-진행-모니터링-마이그레이션-모니터) 때까지 기다린 뒤 **Stop CDC**를 선택합니다. CDC가
   멈춘 동안에는 마이그레이션하는 테이블에 DDL을 실행하지 마세요.
2. 테이블을 다시 만들거나 컬럼을 삭제해야 한다면 지금 합니다.
3. 테이블을 **Drop & reload**로 다시 적재합니다.
4. **Start CDC**를 선택합니다.

> [!WARNING]
> CDC가 스트리밍하는 동안에는 Schema Conversion으로 테이블을 고칠 수 없습니다. **Replace**를 포함해
> Apply가 모두 차단됩니다. Replace는 적재된 행까지 테이블을 삭제하며, 그 행은 **Drop & reload**로만
> 되살릴 수 있습니다.

### CDC 중 소스 스키마 드리프트 감지·처리

Dead letter를 보고 소스의 구조가 바뀐 것을 알 수 있으면, CDC 단계에 **Source schema change detected**
배너가 표시됩니다. 도구가 타깃 데이터를 스스로 삭제하거나 다시 쓰는 일은 없습니다.

배너에 나온 코드를 이 표에서 찾으세요.

| 배너의 행 | 코드 | Aurora DSQL에서 할 일 |
|---|---|---|
| Column added or renamed at the source | `42703` | [**Fix target schema…**](#fix-target-schema) 버튼을 선택합니다. |
| A NOT NULL column got no value | `23502` | [컬럼이나 컬럼의 `NOT NULL`을 삭제합니다](#값이-오지-않는-not-null-컬럼). |
| A NULL sent for a NOT NULL column | `23502` | [컬럼의 `NOT NULL`을 삭제합니다](#값이-오지-않는-not-null-컬럼). |
| A column's type does not accept the value | `42804`(delete에서는 `42883`) | 소스에서 타입이 바뀌었다면 [테이블을 다시 만듭니다](#테이블-다시-만들기). Schema Conversion에서 직접 고른 타입이라면 [타입을 바꾼 컬럼](#타입을-바꾼-컬럼)을 참고하세요. |
| A value does not fit its column | `22001`, `22003`, 또는 싱크의 거부 | [값을 담을 수 있는 타입](#컬럼이-담을-수-없는-값)으로 테이블을 다시 만듭니다. |
| A CHECK constraint rejected the row | `23514` | [`CHECK`를 바꿉니다](#새-enum-값). |
| The key no longer matches the Aurora DSQL primary key | `42P10` | [키를 되돌리거나 테이블을 다시 만듭니다](#바뀐-기본-키). |

#### 테이블 다시 만들기

Aurora DSQL은 다음 변경을 기존 테이블에서 할 수 없습니다. 그래서 테이블을 다시 만들어야 합니다.

- 컬럼의 타입
- 기본 키
- 컬럼을 `NOT NULL`로 바꾸는 것

**테이블을 다시 만들려면** (Full load + CDC)

1. [CDC가 따라잡을](#46-cdc-진행-모니터링-마이그레이션-모니터) 때까지 기다린 뒤 **Stop CDC**를 선택합니다.
2. Schema Conversion에서 새 정의를 확인하고 **Replace**로 적용합니다.
3. 테이블을 **Drop & reload**로 적재합니다.
4. **Start CDC**를 선택합니다.

CDC only라면 [CDC only에서 테이블 복구하기](#cdc-only에서-테이블-복구하기)를 보세요.

#### 값이 오지 않는 NOT NULL 컬럼

코드는 `23502`입니다. 원인에 따라 고치는 방법이 다릅니다.

| 원인 | Aurora DSQL에서 할 일 |
|---|---|
| 소스가 컬럼을 삭제했습니다. | `DROP COLUMN`을 실행한 뒤 **Drop & reload**를 합니다. |
| 제외 설정으로 컬럼이 빠져 있습니다. | `ALTER COLUMN … DROP NOT NULL`을 실행합니다. |
| PostgreSQL: update가 큰 값을 바꾸지 않았습니다. | `ALTER COLUMN … DROP NOT NULL`을 실행합니다. |
| 소스 컬럼이 이제 NULL을 허용합니다. | `ALTER COLUMN … DROP NOT NULL`을 실행합니다. |

- 삭제한 `NOT NULL`은 나중에 다시 추가할 수 없습니다.
- 소스가 삭제한 컬럼은 다시 적재하기 전에 `DROP COLUMN`으로 삭제하세요. 타깃에 그 컬럼이 남아 있으면
  **Drop & reload**가 실행을 거부합니다.
- 기본 키 컬럼은 삭제할 수 없습니다. 테이블을 다시 만드세요.

#### 새 enum 값

MySQL `ENUM`과 PostgreSQL enum은 모두 `text`와 `CHECK`로 저장됩니다. 소스가 값을 추가하면 `CHECK`가 그
값을 거부합니다(`23514`). 새 값이 들어 있는 `CHECK`로 바꾸세요. 제약 조건의 이름은 배너에 나옵니다.

예를 들어 `refunded`를 허용하려면 다음 SQL 문을 각각 별도의 트랜잭션으로 실행합니다.

```sql
ALTER TABLE orders DROP CONSTRAINT orders_status_check;
ALTER TABLE orders ADD CONSTRAINT orders_status_check
  CHECK (status IN ('new', 'paid', 'refunded')) NOT VALID;
```

#### 바뀐 기본 키

코드는 `42P10`입니다. 소스의 기본 키가 바뀌었거나, 테이블을 다른 키로 다시 적용한 경우입니다. 고칠 때까지
그 테이블의 모든 insert와 update가 dead letter가 됩니다.

- **Full load + CDC:** [테이블을 다시 만들거나](#테이블-다시-만들기), 키를 되돌리고 테이블을 다시
  적재합니다. **재키잉된 테이블**을 다시 만들었다면 Start CDC 전에 **Delete CDC infrastructure**를 하고
  새로 배포해야 합니다.
- **CDC only:** **Start over**를 사용하거나, 키를 되돌리고 [행을 직접
  바로잡습니다](#cdc-only에서-테이블-복구하기).

#### Fix target schema

**Fix target schema…** 버튼은 실행할 SQL 문을 그대로 보여 주고, 승인할 때만 실행합니다. 그러면 그 테이블의
CDC가 다시 진행됩니다.

- **새 컬럼**은 NULL을 허용하고 기본값이 없는 컬럼으로 추가됩니다. **ENUM** 컬럼은 `CHECK` 없이 `text`로
  추가됩니다. 그 `CHECK`를 추가하는 SQL 문은 대화 상자의 경고에 나옵니다.
- **이름이 바뀐 컬럼**은 이름 변경으로 보일 때 값을 유지한 채 이름만 바뀝니다. 예를 들어 1단계 인벤토리의
  같은 위치에 타입이 같은 이전 이름이 있을 때입니다. 그 컬럼이 `text`로 저장되는 배열이나 `bit varying`처럼 [CDC가
  텍스트로 보내는 PostgreSQL 컬럼](06-limitations.md#cdc가-full-load와-다르게-쓰는-컬럼)이면, 1단계를 다시 실행한 뒤
  **Stop CDC**와 **Start CDC**를 차례로 선택하세요. 그때까지는 새 값이 dead letter가
  되거나, 다른 형태나 NULL로 저장됩니다.
- **도구가 알아보지 못한 이름 변경**은 새 컬럼으로 제안되고, 이전 컬럼에 대한 경고가 함께 나옵니다. 대화
  상자의 짐작이 틀렸으면 취소하고 직접 바꾸세요.

대화 상자는 다음 컬럼을 추가하지 않으며, 대신 할 일을 알려 줍니다.

- 생성 컬럼
- Aurora DSQL이 담을 수 없는 타입의 컬럼. PostgreSQL 배열을 직접 `text`로 추가했다면, 1단계를 다시 실행한 뒤
  **Stop CDC**와 **Start CDC**를 차례로 선택하세요.
- 제외 설정으로 뺀 컬럼([§13.8](13-excluding-tables-and-columns.md#138-cdc-캡처-목록)). 캡처 목록이 바뀔
  때까지 그 행은 dead letter가 됩니다.

이름이 바뀌거나, 없어지거나, 변경된 **기본 키 컬럼과 CDC 키 컬럼**도 건드리지 않습니다. 대신 테이블을 다시
만드는 단계를 알려 줍니다.

#### CDC only에서 테이블 복구하기

CDC only에는 다시 적재할 Full Load 단계가 없습니다. 이 장에서 **Drop & reload**라고 한 곳에서는 다음 중
하나를 하세요.

- Aurora DSQL에서 **테이블을 직접 바로잡습니다**. 트랜잭션당 최대 3,000행입니다.
- **Start over**로 테이블을 다시 마이그레이션합니다.

**바로잡을 행을 찾으려면** dead letter 큐 카드를 사용하세요. 카드는 레코드마다 기본 키를 알려 주지만, 키
값은 정수나 UUID일 때만 보여 줍니다. 키 값이 표시되지 않는 테이블에는 Start over를 사용하세요.

**컬럼의 타입을 직접 바꾸려면**

1. 새 타입의 컬럼을 추가합니다.
2. 값을 새 컬럼으로 복사합니다.
3. 이전 컬럼을 삭제합니다.
4. 새 컬럼의 이름을 이전 이름으로 바꿉니다.

#### 배너에 나올 수 있는 다른 테이블

이 표의 거부도 배너에 행으로 나옵니다. 그 아래의 알림은 마이그레이션 유형에 따라 다릅니다.

- **Full load + CDC:** *Stop CDC and reload these tables*
- **CDC only:** *Stop CDC and repair these tables*

| 거부 | 할 일 |
|---|---|
| 타깃 테이블이 더 이상 없습니다(`42P01`). | Schema Conversion에서 테이블을 다시 적용한 뒤 다시 적재합니다. CDC only라면 **Start over**를 사용합니다. |
| 고유 키가 충돌합니다(`23505`). | 테이블을 다시 적재하거나 바로잡습니다. 행에 나온 고유 인덱스를 소스가 삭제했다면 Aurora DSQL에서도 삭제합니다([§4.4](#기본-키-외의-고유-인덱스)). |
| 싱크가 보낼 수 없는 값입니다(`07006`). | 테이블을 다시 적재하거나 바로잡습니다. |

CDC only에서 테이블이 없어졌을 때 **Start over**가 필요한 이유는, 삭제되기 전에 적용된 행도 함께 없어졌기
때문입니다. 그 행을 알려 주는 dead letter는 없습니다.

#### 배너 행이 없는 dead letter

다음 dead letter는 dead letter 큐 카드에만 나옵니다.

- Aurora DSQL에 너무 큰 값([§4.5](#45-1-mib-값당-한도-그리고-dlq))
- 싱크가 변환할 수 없는 값. Aurora DSQL에 `jsonb`로 저장되는 PostgreSQL의 `timetz[]`, `bytea[]`, 제약 없는
  `numeric[]` 컬럼이 그 예입니다.
- 키가 없는 변경. MySQL이나 PostgreSQL에서 소스의 기본 키를 삭제한 뒤에 생깁니다. 소스 스키마 재확인은
  이를 "primary key changed at the source"로 보고합니다.
- 그 밖의 모든 거부. `22P02`, `22007`, `22008`, `22021`, `23503`, `54000`이 그 예입니다.

CDC가 옮길 수 없는 컬럼은 Evaluation이 `CDC_UNCARRYABLE_COLUMN`으로 미리 알려 줍니다. NULL로 도착하는
컬럼도 함께 알려 줍니다. `interval[]`, `money[]`, `tsvector`, pgvector의 `vector`가 그
예입니다([§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)). 배열이라면 Schema Conversion에서 `text`를 고르세요.
그러면 CDC가 Full Load와 똑같이 씁니다(CDC 플러그인 v63 이상).

#### 컬럼이 담을 수 없는 값

CDC는 값을 컬럼에 맞추려고 반올림하거나 바꾸지 않습니다. 아래의 세 경우만 예외입니다. 대신 그 행을 dead
letter로 보내고, **Rows set aside: a value does not fit its Aurora DSQL column** 배너에 테이블과 컬럼을
표시합니다.

흔한 경우는 다음과 같습니다.

- **`boolean` 컬럼에 들어온 0이나 1이 아닌 숫자.** MySQL `TINYINT(1)`은 소스에서 `ALTER`를 하지 않아도 이런
  숫자를 담을 수 있습니다.
- 컬럼에 담을 수 있는 것보다 **소수 자릿수가 많은 숫자.**
- **너무 긴 문자열**(`22001`)이나 **범위를 벗어난 숫자**(`22003`).

소스의 타입이 넓어졌거나, Schema Conversion에서 더 좁은 타입을 골랐을 때도 생깁니다.

**할 일:** 값을 담을 수 있는 타입으로 [테이블을 다시 만드세요](#테이블-다시-만들기). 예를 들어
`TINYINT(1)`에는 `smallint`를 씁니다.

> [!NOTE]
> 다음 세 경우에는 dead letter 없이 값이 바뀝니다.
>
> - 소수 자릿수가 더 적은 `numeric` 컬럼에 들어가는 `FLOAT`나 `DOUBLE` 값
> - 정밀도 없이 선언된 PostgreSQL `numeric`. `numeric(18,6)`으로 저장됩니다.
> - 값의 일부만 저장하는 타입을 직접 고른 경우. `date` 컬럼에 들어가는 날짜와 시각, `real` 컬럼에 들어가는
>   숫자가 그 예입니다.

배너 행에는 이런 컬럼이 최대 여섯 개까지 나옵니다. 0.1.600(싱크 플러그인 v59) 이전 버전이 배포한 CDC
인프라에서는 `22001`과 `22003`의 컬럼 이름이 나오지 않습니다.

#### 소스 TRUNCATE

`TRUNCATE`는 복제되지 않습니다. 그래서 소스가 지운 행이 타깃에 그대로 남습니다. 이 이벤트는 dead letter가
되고, CDC 단계에 **Source TRUNCATE was not replicated**가 표시됩니다. 이후의 변경은 계속 스트리밍되지만, 그
테이블이 CHECKSUM을 통과할 때까지 Cut over가 잠깁니다.

**TRUNCATE된 테이블을 복구하려면**

1. **Stop CDC**를 선택합니다.
2. 남은 행을 지웁니다.
   - **Full load + CDC:** 테이블을 **Drop & reload**로 다시 적재합니다. **Append**로는 행을 지울 수
     없습니다.
   - **CDC only:** 소스에 더 이상 없는 행을 트랜잭션당 최대 3,000행씩 삭제합니다.
3. **Start CDC**를 선택한 뒤 테이블을 CHECKSUM으로 검증합니다.

단일 컬럼 정수 키를 쓰는 테이블이라면 Validation의 **Reconcile every record**로 남은 행을 찾을 수 있습니다.
남은 행의 수를 세고 그 키의 일부를 보여 줍니다.

애플리케이션이 스테이징 테이블처럼 주기적으로 TRUNCATE하는 테이블이 있고 그 데이터가 필요 없다면,
마이그레이션에서 빼세요.

#### 파티션 관리 작업

**파티션 관리 작업은 cut over까지 멈추세요.** 일부 파티션 명령은 변경 이벤트 없이 행을 바꾸므로 CDC가
아무것도 보고하지 않습니다. 남거나 빠진 행은 Validation에서만 드러납니다.

- **MySQL:** `TRUNCATE PARTITION`, `DROP PARTITION`.
- **PostgreSQL:** 파티션의 drop, detach, truncate, 그리고 행이 들어 있는 파티션의 attach.

이미 이런 명령을 실행했다면 `TRUNCATE`와 같은 방법으로 테이블을 복구하세요.

#### 드리프트 중의 느린 적용

테이블의 정의가 맞지 않는 동안, 싱크는 그 테이블의 변경을 트랜잭션당 한 행씩 적용합니다. 그래서 그
테이블뿐 아니라 다른 테이블의 Stream lag도 늘어날 수 있습니다. 다음 경우에 그렇습니다.

- 없는 컬럼이나 테이블
- 키나 타입의 변경
- 값이 오지 않는 `NOT NULL` 컬럼
- 생성 컬럼으로 온 값

고친 뒤에는 다시 배치로 적용합니다. 늦어도 마지막 거부 후 60초가 지나면 돌아갑니다. 고유 제약이나 `CHECK`
위반처럼 값이 거부된 경우에는 그 값이 든 배치만 느려집니다.

### Dead letter를 남기지 않는 변경: 소스 스키마 재확인

일부 소스 변경은 거부를 일으키지 않습니다. 그래서 dead letter도 배너도 나타나지 않습니다.

| 소스 변경 | Aurora DSQL에 미치는 영향 |
|---|---|
| 타깃에서 NULL을 허용하거나 DEFAULT가 있는 컬럼의 삭제 | 새 행에는 NULL이나 DEFAULT가 들어갑니다. 갱신된 행은 이전 값을 유지합니다. |
| 타깃이 여전히 받아들이는 더 넓은 `VARCHAR`나 정수 | 값이 그대로 유지됩니다. |
| 타깃이 `numeric(p,s)`인 컬럼을 `FLOAT`나 `DOUBLE`로 변경 | 소수 자릿수가 더 많은 값은 반올림됩니다. |
| 테이블의 삭제, 이름 변경, 다른 스키마로의 이동 | 타깃 테이블이 더 이상 바뀌지 않습니다. |
| PostgreSQL: 생성 컬럼, 또는 `tsvector`처럼 CDC가 변환할 수 없는 타입의 컬럼 | 그 컬럼의 값이 도착하지 않습니다. |
| NULL 규칙이나 기본 키의 변경 | 아직 거부된 행이 없어도 정의가 서로 다릅니다. |

이런 변경을 찾기 위해, 도구는 소스에서 캡처하는 테이블의 정의를 다시 읽습니다. 그리고 1단계(Evaluation)
인벤토리와 비교합니다.

- **시점:** CDC 모니터, Validation, Cut over 중 하나가 열려 있는 동안 최대 5분에 한 번 읽습니다. 테이블
  데이터는 읽지 않습니다.
- **비교하는 것:** 테이블이 있는지, 그리고 컬럼 이름, 타입, NULL 규칙, 기본 키.
- **비교하지 않는 것:** 제외한 컬럼, CDC가 캡처하지 않는 생성 컬럼, 기본값, 주석, collation, 인덱스.

차이가 있으면 CDC 단계에 표시되고([§4.6](#소스-스키마-재확인)), 그 테이블 때문에 Cut over가 보류됩니다.
보류를 풀려면 [변경에 대처한 뒤](#42-cdc는-스키마가-아니라-데이터를-복제--중요) CHECKSUM을 통과해야
합니다([§5.7](05-validation.md#57-소스-스키마-변경과-cut-over)).

> [!NOTE]
> **Fix target schema…** 버튼으로 추가한 컬럼은 정의의 일부로 봅니다. 이름을 바꾼 컬럼은 그렇지 않으므로,
> 이름을 바꾼 뒤에는 1단계를 다시 실행하세요.

#### 이름이 바뀌거나 삭제된 테이블

이런 테이블은 그 자리에서 복구할 수 없습니다. CDC가 배포될 때의 테이블 이름으로 캡처하기 때문입니다. 다음 중
하나를 고르세요.

- **이름이 바뀐 경우:** 소스에서 이름을 되돌리거나, **Start over**로 새 이름으로 마이그레이션합니다.
- **의도적으로 삭제한 경우:** 1단계를 다시 실행합니다. 그러면 Cut over가 확인을 요청합니다.

이후의 변경은 엔진에 따라 다르게 처리됩니다.

- **MySQL:** 이전 이름으로 다시 만든 테이블은 같은 타깃 테이블로 스트리밍됩니다.
- **PostgreSQL:** 이름이 바뀐 테이블의 변경은 커넥터가 재시작될 때까지만 이전 타깃에 도달합니다.

## 4.3 무손실 Full Load → CDC 핸드오프

**Full load + CDC**에서는 Full Load가 행을 복사하고, CDC가 Full Load를 시작한 뒤의 모든 변경을 적용합니다.
빠지는 변경도, 중복되는 변경도 없습니다.

### 동작 방식

1. **Full Load가 시작할 때 워터마크를 기록합니다**([§3.5](03-full-load.md#35-워터마크--full-load와-cdc를-잇는-시작-지점)).
   - **MySQL:** binlog `file:position`, GTID 셋, 소스의 `gtid_mode`.
   - **PostgreSQL:** 적재가 만드는 복제 슬롯의 위치.
2. **CDC가 그 워터마크에서 시작합니다.** 그 뒤의 변경만 읽고, 행을 다시 읽지 않습니다.
3. **모든 변경을 기본 키 기준으로 적용합니다.** 같은 변경이 두 번 와도 결과는 한 행입니다.

이 워터마크가 **Automatic** 시작 지점입니다. MySQL에서는 **Manual** 시작 지점을 대신 고를 수 있습니다.

### CDC를 시작하기 전에

**두 엔진 공통**

- **Full Load가 끝날 때까지 기다리세요.** 그때까지 CDC 단계에는 *Start CDC waits for the Full Load to
  finish*가 표시됩니다. 반대로 CDC가 스트리밍하는 동안에는 Full Load 단계가 아무것도 실행하지 않습니다.
- **Full Load 후에 테이블 집합을 바꾸려면** [§13.7](13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)을 보세요.

**MySQL: binlog를 보존하세요.** CDC를 시작할 때 워터마크 위치의 binlog가 남아 있어야 합니다. 보존 기간을
설정하지 않으면 Aurora MySQL은 보통 하루 안에 binlog를 지우고, RDS for MySQL은 binlog를 보존하지 않습니다.
Full Load 전에 보존 기간을 설정하세요([§1.6](01-setup.md#16-cdc를-위한-소스-준비)).

binlog가 이미 없어졌다면 **Drop & reload**로 Re-run Full Load를 실행해 새 워터마크를 기록하세요. 스트리밍한
적이 있는 스택이라면 먼저 CDC 인프라를 삭제하고 다시 배포하세요.

**PostgreSQL: 슬롯을 지켜보세요.** 소스에 `wal_level=logical`이 필요합니다. 슬롯은 CDC에 아직 필요한 WAL을
붙잡아 두므로, 쓰지 않는 슬롯이 소스의 디스크를 가득 채울 수 있습니다. 슬롯이 너무
뒤처지면(`wal_status='lost'`) Start CDC가 차단됩니다.

#### Full Load가 append한 경우

**할 일:** Start CDC 전에 **Drop & reload**로 Re-run Full Load를 실행하세요. CDC only라면 그 실행 동안
마이그레이션 유형을 Full load + CDC로 바꾸세요.

**이유:** 기본값인 *Append*는 타깃에 이미 있던 행을 그대로 둡니다. 그 행이 소스와 다르면 계속 다른 채로
남습니다.

**표시되는 내용:**

- Full Load 대화 상자가 미리 경고합니다. *CDC from this run's new start point needs 'Drop & reload' …*
- 그런 다음 시작 지점 카드에 *Gapless only if this Full Load did not append*가 표시됩니다. 이 알림은 Start
  CDC를 막지 않습니다. append하지 않은 복사 뒤에도 나타날 수 있습니다. Drop & reload를 하면 사라집니다.

### CDC 시작하기

먼저 인프라를 배포하고, 그다음 커넥터를 시작합니다. 배포하면 MSK Serverless 클러스터, VPC 안의 네트워크
구성, 커넥터 플러그인, IAM 역할이 만들어집니다.

> [!IMPORTANT]
> CDC 인프라는 배포할 때부터 삭제할 때까지 비용이 듭니다. CDC를 멈춘 동안에도 마찬가지입니다. 배포 대화
> 상자에 예상 비용이 나옵니다.

**CDC 인프라를 배포하려면**

1. Data Migration 단계에서 CDC 사전 점검을 실행합니다.
2. 점검 아래의 **CDC streaming infrastructure**를 펼치거나 CDC 단계를 엽니다. Full load + CDC라면 Full
   Load가 실행되는 동안에도 배포할 수 있습니다.
3. VPC ID를 입력하고 나머지 값을 확인합니다.
4. **Deploy CDC infrastructure**를 선택하고 알림과 비용을 검토합니다. 대화 상자에 **Start CDC when …**
   확인란이 있고 CDC를 직접 시작하고 싶다면 선택을 해제합니다.
5. **Deploy**를 선택합니다. 보통 2–5분이 걸리지만 20분까지 잡아 두세요. CDC가 시작되기 전에는 아무것도
   스트리밍하지 않습니다.

> [!TIP]
> Full load + CDC라면 Full Load를 시작할 때 인프라를 배포하세요. 그러면 적재가 끝났을 때 인프라가 준비되어
> 있습니다. CDC를 시작하기 전까지는 CDC가 실행될 때의 절반 정도만 비용이 듭니다.

**Full Load가 끝난 뒤 CDC가 자동으로 시작되게 하려면** (Full load + CDC)

1. Start Full Load 대화 상자에서 **Start CDC when the load is done**을 선택된 그대로 두고 확인합니다.
2. 인프라를 아직 배포하지 않았고 도구가 VPC를 알고 있으면 배포 대화 상자가 열립니다. 값을 확인하고 **Deploy**를
   선택합니다. 열리지 않으면 위의 방법으로 배포합니다.
3. 이제 브라우저를 닫아도 됩니다. 모든 테이블이 적재되고 인프라가 준비되면 CDC가 시작됩니다.

도구는 먼저 Start CDC 대화 상자와 같은 점검을 합니다. 점검이 하나라도 실패하거나 경고하면 CDC를 시작하지 않고,
CDC 단계와 활동 로그에 *CDC did not start by itself*와 그 이유를 표시합니다. 원인을 해결한 뒤 직접 시작하세요.
CDC가 시작되기 전에 앱이 재시작된 경우에도 직접 시작하세요. 도구는 이 선택을 저장하지 않습니다.

**CDC를 직접 시작하려면**

1. Full Load가 끝나면 페이지 헤더에서 **Continue to CDC**를 선택합니다. CDC를 시작하기 전까지 헤더에는 *Full
   Load done - CDC not started*가 표시됩니다.
2. **CDC start point** 카드에서 **Automatic**을 그대로 둡니다.
3. **Ready to start CDC** 아래의 테이블 목록을 확인하고 **Start CDC**를 선택합니다.
4. 대화 상자에 빨간 알림이 있으면 모두 해결합니다. 예를 들어 이 마이그레이션의 외래 키가 이미 Aurora
   DSQL에 있으면 **Remove foreign keys**를 선택합니다. 외래 키는 Cut over에서 다시 추가합니다.
5. **Start CDC**를 선택합니다. 커넥터가 시작되는 데 보통 5–6분이 걸립니다.
6. 헤더에 *CDC is streaming*이 나올 때까지 기다린 뒤 **Stream lag**를
   지켜봅니다([§4.6](#46-cdc-진행-모니터링-마이그레이션-모니터)). 시작 직후에는 *CDC state not read yet*가 나오는
   것이 정상입니다. Amazon CloudWatch가 커넥터 상태를 보고하기까지 몇 분이 걸립니다. 나중에 커넥터가 실패하면
   헤더에 *CDC stopped - action needed*가 표시됩니다.

**Start 후에 커넥터가 하나만 있으면** **Retry CDC**를 선택해 빠진 커넥터를 만드세요. 계속 실패하면 **Clean
up leftover connector**를 선택한 뒤 다시 시작하세요.

#### Start CDC가 테이블을 기다리는 경우

CDC는 시작 지점 이후의 변경만 씁니다. CDC를 시작할 때 테이블이 비어 있거나 일부만 적재되어 있으면 그 이전의 행은
계속 빠져 있습니다. 그래서 **Start CDC**와 자동 시작은 앱이 각 테이블에 대해 아는 내용을 먼저 확인합니다.

| 표시되는 내용 | 할 일 |
|---|---|
| *Wait until it ends* 또는 *Wait until that load ends*. 지금 적재나 **Replace**가 내 테이블에 쓰고 있습니다. 다른 브라우저에서 실행한 작업일 수도 있습니다. | 기다립니다. 그 작업이 테이블을 삭제한 뒤 끝까지 적재하지 않았다면, CDC를 시작하기 전에 그 테이블을 다시 적재합니다. |
| *Reload the re-created tables first*. 마지막으로 끝까지 적재한 뒤에 **Replace**나 끝나지 않은 적재가 테이블을 삭제하고 다시 만들었습니다. | 메시지에 나온 테이블을 Full Load 단계에서 다시 적재한 뒤 CDC를 시작합니다. |
| *Check that these tables are loaded*. 주로 **CDC only**에서 나옵니다. 테이블에 행이 있는지 앱이 알 수 없습니다. | 다른 방법으로 적재했다면 CDC를 시작합니다. 아니라면 먼저 적재합니다. 도구로 적재하려면 **Full load + CDC**로 바꿉니다. |

#### CDC 인프라가 다른 소스를 읽는 경우

CDC 인프라는 배포할 때 연결되어 있던 소스를 읽습니다. CDC 단계에 *Source of this pipeline*으로 표시됩니다.
지금 다른 소스에 연결되어 있으면 **Start CDC**와 **Retry CDC**가 차단되고, 그 스택을 연결(Attach)하는
버튼도 나오지 않습니다.

| 표시되는 내용 | 할 일 |
|---|---|
| *This CDC infrastructure reads a different source database*. 엔진, 포트 또는 PostgreSQL 데이터베이스가 다릅니다. | 이 파이프라인을 쓰려면 Connect 단계에서 그 소스에 연결합니다. 지금 소스를 그대로 쓰려면 알림 아래에 다른 CDC 스택 이름을 입력하고 **Use this name**을 선택한 뒤, 두 번째 파이프라인을 배포합니다. |
| *Check that this CDC infrastructure reads your source database*. 호스트 이름만 다릅니다. | writer 엔드포인트와 클러스터 엔드포인트처럼 두 이름이 같은 데이터베이스라면 **Both names are the same database**를 선택합니다. 아니라면 위와 같이 합니다. |

#### CDC 스택 이름을 다른 마이그레이션이 쓰고 있는 경우

모든 세션은 같은 CDC 스택 이름을 기본으로 제안합니다. 그래서 다른 Aurora DSQL 클러스터로 마이그레이션하는 스택이
이미 그 이름을 쓰고 있을 수 있습니다. 도구는 이 세션에서 그 스택을 시작, 중지, 변경, 삭제하지 않습니다.

| 표시되는 내용 | 할 일 |
|---|---|
| *The CDC stack … belongs to another migration* | 이 마이그레이션에는 알림 아래에 다른 CDC 스택 이름을 입력하고 **Use this name**을 선택한 뒤 인프라를 배포합니다. 기존 스택을 다루려면 Connect 단계에서 그 클러스터에 연결합니다. |
| *Test the target connection first: the CDC stack … writes to another cluster* | Connect 단계에서 **Test target connection**을 선택한 뒤 다시 시도합니다. 스택을 연결(Attach)할 때도 같습니다. |
| 중지나 삭제를 선택한 뒤 나오는 *cdc-stack '…' belongs to another migration: it writes to the Aurora DSQL cluster …*. 아무것도 중지하거나 삭제하지 않았습니다. | 지금은 다른 마이그레이션의 스택이 이 이름을 쓰고 있습니다. CloudFormation 콘솔에서도 삭제하지 말고 그대로 두세요. |

#### 다른 세션에서 CDC를 시작한 경우

파이프라인을 직접 시작하지 않은 세션에는 그 파이프라인의 기록이 없습니다. 그래도 도구는 지금 타깃에 쓰고 있는
파이프라인을 찾아, 그 파이프라인이 쓰는 테이블을 보호합니다.

| 표시되는 내용 | 할 일 |
|---|---|
| Full Load 대화 상자 또는 **Change & reload**의 *A CDC pipeline is writing to these tables now*. 모든 마이그레이션 유형에서 이 테이블의 Start, Retry, Reload가 차단됩니다. Schema Conversion의 **Replace**도 차단됩니다. | 파이프라인을 시작한 세션에서 **Stop CDC**를 선택합니다. 그 세션이 없으면 마이그레이션 유형을 **Full load + CDC**로 바꾸고, 메시지에 나온 스택을 연결(Attach)한 뒤, CDC 단계에서 **Stop CDC**를 선택합니다. 스택의 마지막 업데이트가 실패했다는 메시지가 나오면, 먼저 메시지에 나온 명령으로 그 업데이트를 되돌립니다. 이 세션에서 그 스택을 연결할 수 없다는 메시지가 나오면 [새 세션을 사용합니다](#이-세션에서-연결할-수-없는-파이프라인-중지하기). |
| Data Migration 단계의 *The load did not start*. 도구는 로드를 시작할 때 다시 확인하며, 그때 파이프라인이 실행 중이었습니다. | 읽거나 쓴 데이터가 없으므로 이전 로드와 검증 결과는 그대로 유효합니다. 위와 같이 파이프라인을 중지한 뒤 로드를 다시 시작합니다. |
| *The tool could not check whether a running CDC pipeline writes to these tables*. 도구가 이 리전의 CloudFormation을 읽을 수 없거나, CDC 스택의 마지막 업데이트가 실패해 CDC가 실행 중인지 알 수 없습니다. | 계속 진행할 수 있습니다. 이 클러스터에서 CDC를 쓴다면 먼저 CDC가 중지되어 있는지 확인하세요. |

##### 이 세션에서 연결할 수 없는 파이프라인 중지하기

다른 소스를 읽는 스택, 다른 Aurora DSQL 클러스터에 쓰는 스택, 선택한 테이블을 모두 스트리밍하지는 않는 스택은 이
세션에 연결할 수 없습니다. 연결하려고 선택을 줄이지 마세요. 한번 연결하면 테이블 목록이 그 테이블로 잠깁니다.
대신 새 세션에서 파이프라인을 중지합니다.

1. 브라우저의 비공개(시크릿) 창에서 도구를 엽니다. 새 세션이 시작되고, 원래 세션의 선택은 그대로 남습니다.
2. 스택이 읽는 소스와, 스택이 쓰는 타깃에 연결합니다.
3. Evaluation을 실행합니다. 실행하기 전에는 Data Migration에 스택이 표시되지 않습니다.
4. Data Migration에서 **Full load + CDC**를 선택합니다. 테이블은 선택하지 않고 스택을 연결합니다.
5. CDC 단계에서 **Stop CDC**를 선택합니다.

##### 세션이 파이프라인에서 가져오는 테이블

CDC가 포함된 마이그레이션 유형에서 Full Load 기록도 테이블 선택도 없는 세션은, 파이프라인이 스트리밍하는
테이블을 자동으로 선택합니다. 그러면 Validation과 Cut over도 그 테이블만 다룹니다. 이 선택은 스택을 연결했을 때,
또는 이 세션이 쓰는 이름의 스택이 지금 타깃에 쓰고 있을 때 이루어집니다. 테이블 목록에 어느 스택에서 가져온
선택인지 표시됩니다.

다른 테이블을 마이그레이션하려면, 그 CDC 인프라를 쓰는 다른 마이그레이션이 없는지 확인한 뒤 CDC 단계에서 인프라를
삭제합니다. 그러면 Schema Conversion에서 변환한 테이블이 다시 선택됩니다. 계속하기 전에 사전 점검을 다시
실행하세요. 이 세션의 Data Migration이 이미 완료된 상태라면 대신 **Start over**를 선택합니다.

#### Manual 시작 지점 사용하기 (MySQL)

2번에서 **Manual**을 선택합니다. **Fetch current position**을 선택하거나 위치를 직접 입력한 뒤, **Use this
start point**를 선택합니다.

> [!NOTE]
> 버전 0.1.565 이하에서 저장한 Manual 시작 지점에는 GTID 셋이 없습니다. `gtid_mode=ON`인 소스라면 정확히
> 그 위치까지 실행된 GTID 셋을 입력하세요. 또는 **Fetch current position**을 다시 선택하세요. 그러면 시작
> 지점이 현재 위치로 바뀝니다.

### Full load only 실행 후에 CDC 시작하기

나중에 CDC를 시작해도 변경을 잃지 않습니다. 먼저 다음을 확인하세요.

- **이전 적재의 행이 있는 상태에서 append했다면:** **Drop & reload**로 Re-run Full Load를 실행합니다.
- **`gtid_mode=ON`이 아닌 MySQL이라면:** 워터마크를 기록하는 순간 커밋 중이던 트랜잭션이 빠질 수 있습니다.
  CDC가 따라잡은 뒤 **Row count + checksum**으로 검증하세요. 정확한 시작 지점이 필요하면 Full Load를 Full load + CDC로
  다시 실행하세요.

그다음 Start CDC의 동작은 엔진에 따라 다릅니다.

- **PostgreSQL:** 소스 커넥터가 자체 슬롯을 만들고 **선택한 모든 테이블의 스냅샷을 먼저 다시 뜹니다**.
  그래서 소스를 한 번 더 읽습니다. 과거 위치에는 슬롯을 만들 수 없기 때문입니다.
- **MySQL:** CDC가 워터마크에서 시작하며, 소스를 다시 읽지 않습니다.

**스트리밍한 적이 있는 스택의 MySQL:** Start CDC가 더 새로운 시작 지점을 거부합니다.

1. 마이그레이션 유형을 CDC only로 바꿉니다.
2. CDC 단계에서 CDC 인프라를 삭제하고 다시 배포합니다.
3. CDC를 시작합니다.

마이그레이션 유형을 비교하려면 [0장](00-before-you-begin.md#마이그레이션-유형-선택하기)을 참고하세요.

### 다시 시작하기

**Stop CDC**는 두 커넥터를 삭제합니다. MSK, 네트워크 구성, 기록된 위치는 그대로 두므로, 다음 Start는 그
위치에서 이어 갑니다. 행은 다시 읽지 않습니다.

**CDC를 멈추고 다시 시작하려면**

1. CDC 단계에서 **Stop CDC**를 선택하고 확인합니다.
2. 다시 적재하기처럼 CDC를 멈춰야 하는 작업을 합니다.
3. 카드에 **Ready to resume CDC**가 표시되면 **Start CDC**를 선택하고, 대화 상자에서 다시 **Start CDC**를
   선택합니다.

> [!WARNING]
> CDC를 오래 멈춰 두지 마세요. 싱크가 아직 적용하지 않은 변경은 MSK 토픽에만 있습니다. 그래서 토픽이 그
> 변경을 보존하는 동안에만 빈틈 없이 다시 시작할 수 있습니다. 토픽은 변경을 30일 동안 보존합니다.
> 0.1.618 이하에서 배포한 스택은 7일 동안, 파티션당 최대 250 GiB까지 보존합니다. Start CDC는 이를 확인하지
> 않습니다.
>
> 싱크가 7일 넘게 실행되지 않았다면, 다음 Start가 보존된 변경을 모두 다시 적용할 수 있습니다. CDC가 따라잡으면
> **Row count + checksum**으로 검증하세요.

다음 사항도 주의하세요.

- **PostgreSQL:** CDC를 멈춘 동안에는 슬롯 때문에 소스가 WAL을 계속 보관하므로, 소스의 디스크 사용량이
  늘어납니다.
- **MySQL:** 다시 시작할 때 기록된 위치의 binlog가 남아 있어야 합니다.
- **잦은 재시작:** 재시작할 때마다 MSK 파티션 용량을 더 쓰며, 그 용량은 해제되지 않습니다. 여러 번
  재시작했다면 CDC 인프라를 삭제하고 다시 배포해야 할 수 있습니다.
- **[새 타입에 기본 키의 값이 다 담기지 않는](06-limitations.md#새-타입에-값이-다-담기지-않는-기본-키) 테이블과,
  기본 키 타입의 초 소수 자릿수가 6자리보다 적은 테이블:** 시작한 뒤 싱크가 그 테이블의 이전 변경을 최대 300만
  개까지 먼저 다시 읽을 수 있습니다. 테스트에서는 100만 개에 22초가 걸렸습니다. 그동안 그 테이블의 새 변경은
  기다리고, **Stream lag**는 갱신되지 않습니다.

#### 다음 Start가 하는 일

Stop CDC 후, 또는 CloudFormation이 롤백한 Start 후의 다음 Start는 기록된 위치에서 이어 갑니다.
PostgreSQL에서는 슬롯의 위치입니다. 아직 적용되지 않은 변경을 토픽이 보존하는 동안에는 할 일이 없습니다.

다음 상황은 다릅니다.

| 상황 | Start CDC가 하는 일 | 할 일 |
|---|---|---|
| 토픽의 보존 기간이 지났습니다. | 만료된 변경을 오류 없이 건너뜁니다. | 아래와 같이 새 토픽으로 옮깁니다. |
| MySQL: 스트리밍한 적이 있는 스택에서 더 새로운 시작 지점을 씁니다. | 거부합니다. *This CDC stack cannot start from a newer start point* | 아래와 같이 새 토픽으로 옮깁니다. |
| MySQL: 새 시작 지점에서 처음 시작합니다. | 캡처하는 테이블이 그 지점 이후 바뀌지 않았는지 확인합니다([6장](06-limitations.md)). 행은 다시 읽지 않습니다. | 없습니다. |
| PostgreSQL: 소스 커넥터가 첫 스냅샷을 끝내지 못했습니다. | 선택한 모든 테이블의 스냅샷을 다시 뜹니다. | 없습니다. |

**새 토픽으로 옮기려면**

1. Manual 시작 지점을 쓰거나 MySQL에서 CDC only를 쓴다면, 먼저 [CDC를 새 시작 지점으로
   옮기기](06-limitations.md#cdc를-새-시작-지점으로-옮기기)를 읽습니다.
2. **Delete CDC infrastructure**를 선택하고 다시 배포합니다. 새 스택의 토픽은 비어 있습니다.
3. **Full load + CDC**라면 **Drop & reload**로 Re-run Full Load를 실행합니다. **CDC only**라면 이 단계를
   건너뜁니다.
4. **Start CDC**를 선택합니다. PostgreSQL의 CDC only라면 이때 선택한 모든 테이블의 스냅샷을 뜹니다.

### Start CDC가 차단될 때 (PostgreSQL 소스)

Start CDC는 커넥터를 만들기 전에 publication, 복제 슬롯, 상속 자식 테이블을 확인합니다. 표시된 메시지를
아래에서 찾으세요.

**다음 메시지는 아래 경로만 따르면 됩니다.**

- *Replication slot invalidated*
- *CDC's replication slot is not at this Full Load's start point*
- publication이나 슬롯이 없음
- publication에 선택한 테이블이 빠져 있음

**다음 메시지는 먼저 할 일이 있습니다.**

| 표시되는 내용 | 먼저 할 일 | 그다음 |
|---|---|---|
| *CDC's publication does not publish every change type* | 소스에서 publication의 소유자로 `ALTER PUBLICATION … SET (publish = 'insert, update, delete')`를 실행합니다. | 아래 경로를 따릅니다. 그동안 빠진 변경은 이 경로로만 되살릴 수 있습니다. |
| 같은 이름의 슬롯이 다른 데이터베이스의 것이거나, 논리 `pgoutput` 슬롯이 아닙니다. | 그 슬롯을 삭제하거나, 이 마이그레이션에 별도의 CDC 스택 이름을 지정합니다. | 아래 경로를 따릅니다. CDC only라면 대신 CDC를 다시 시작합니다. |
| *CDC cannot snapshot a table that has inheritance child tables* | Full load + CDC: 없습니다. CDC only: 마이그레이션 유형을 Full load + CDC로 바꿉니다. | 아래 경로를 따릅니다. 또는 테이블 선택을 아직 바꿀 수 있는 동안 부모 테이블의 체크를 해제합니다. |

**다음 메시지는 Start CDC를 막지 않습니다.** *CDC's publication and replication slot could not be checked*.
위의 확인이 실행되지 않은 상태입니다. Connect 단계에서 소스 연결을 테스트한 뒤 Start CDC를 다시 여세요.

**경로.** 스택의 커넥터를 시작한 적이 있는지에 따라 다릅니다. CloudFormation이 롤백한 Start도 시작한 것으로
봅니다.

**시작한 적이 없다면:**

- **Full load + CDC:** **Drop & reload**로 Re-run Full Load를 실행합니다. 그러면 슬롯이 다시 만들어집니다.
  그런 다음 **Start CDC**를 선택합니다.
- **CDC only:** 먼저 마이그레이션 유형을 Full load + CDC로 바꾼 뒤 똑같이 합니다.
- **Full Load를 다시 하지 않으려면:** Start CDC 대화 상자에서 **Re-snapshot every table instead**를
  선택합니다. 이 선택지는 그 Start가 확인을 통과할 수 있을 때만 나옵니다. 그렇지 않으면 *Re-snapshot every
  table is not offered here: a Start that re-snapshots is refused too.* 메시지가 나옵니다. 이때는 위의 경로
  중 하나를 따르세요.

**시작한 적이 있다면:** 어떤 싱크도 적용하지 않은 변경이 CDC 토픽에 남아 있을 수 있습니다. 그래서 스냅샷을
다시 뜨는 선택지는 나오지 않습니다.

- **Full load + CDC:** **Delete CDC infrastructure**를 선택하고 다시 배포한 뒤, **Drop & reload**로 Re-run
  Full Load를 실행합니다. 그런 다음 **Start CDC**를 선택합니다.
- **CDC only:** **Delete CDC infrastructure**를 선택하고 다시 배포한 뒤 **Start CDC**를 선택합니다. 선택한
  모든 테이블의 스냅샷을 뜹니다. 그 사이에 소스에서 삭제된 행은 Aurora DSQL에 남으며, Validation이 EXTRA
  행으로 보고합니다.

**기록된 재스냅샷을 취소하려면**(*Manual re-snapshots instead of resuming from this load's slot*) 시작 지점
카드에서 **Resume from the Full Load's slot instead**를 선택합니다.

> [!IMPORTANT]
> 한 AWS 계정과 리전에서 여러 마이그레이션을 한다면 마이그레이션마다 다른 CDC 스택 이름을 쓰세요. PostgreSQL에서는
> 슬롯의 이름도 CDC 스택 이름에서 만들어집니다.

### 그 밖의 Start CDC 메시지

다음 메시지가 나오면 Start CDC는 아무것도 바꾸지 않고 멈춥니다.

| 메시지 | 할 일 |
|---|---|
| *A table needs a Kafka topic with one partition* | [새 타입에 값이 다 담기지 않는 기본 키](06-limitations.md#새-타입에-값이-다-담기지-않는-기본-키)가 있는 테이블인데 토픽의 파티션이 둘 이상입니다. CDC 인프라를 배포한 뒤에 타입을 바꿨거나 테이블을 추가한 경우입니다. **Delete CDC infrastructure**를 선택하고 다시 배포하세요. 또는 Schema Conversion에서 컬럼을 변환된 타입으로 되돌려 적용하고, **Drop & reload**로 테이블을 다시 적재하세요. |
| *The column types on Aurora DSQL could not be read* | **Start CDC**를 다시 선택하세요. 또 실패하면 Connect 단계에서 타깃 연결을 테스트하세요. |
| *The MySQL version of the source could not be read* | Connect 단계에서 소스 연결을 테스트한 뒤 **Start CDC**를 다시 선택하세요. |
| *Too many key columns to send as text* (PostgreSQL) | Aurora DSQL에 `text`로 저장되는 `bit varying`, `numeric`, `money`, 배열 기본 키 컬럼이 너무 많아, 그 이름이 CDC 구성에 다 들어가지 않습니다. Schema Conversion에서 일부 컬럼의 타입을 바꾸고 테이블을 다시 만드세요. 또는 **Start over**를 선택해 이런 테이블을 더 적게 마이그레이션하세요. |

## 4.4 싱크가 데이터 경로에서 DSQL 제약을 처리하는 방식

Aurora DSQL의 제약은 대부분 싱크가 대신 처리합니다. 이 표는 눈에 띌 수 있는 동작을 정리한 것입니다.

| Aurora DSQL 제약 | 싱크가 하는 일 |
|---|---|
| **IAM 인증, 비밀번호 없음** | 수명이 짧은 토큰으로 로그인하고, 만료되기 전에 갱신합니다. |
| **쓰기 충돌(`SQLSTATE 40001`)** | 간격을 늘려 가며 **트랜잭션** 전체를 최대 10회 재시도합니다. 그 뒤에도 계속 시도합니다. |
| **일시적인 상태(`XX000`, "server unavailable")** | Aurora DSQL이 응답할 때까지 같은 방식으로 재시도합니다. 그 행은 **dead letter가 되지 않습니다**. |
| **트랜잭션당 최대 3,000행, 10 MiB** | 변경을 더 작은 트랜잭션으로 나눕니다. |
| **끊기거나 거부된 연결** | 새 토큰으로 다시 연결하고 같은 변경을 다시 적용합니다. 아무것도 dead letter가 되지 않습니다. |
| **고유 인덱스** | 충돌하는 변경을 최대 5분 동안 보류합니다. [아래](#기본-키-외의-고유-인덱스)를 보세요. |

`XX000`이 이어지면 CDC 단계에 싱크가 변경을 적용하지 못하고 있다고 표시됩니다. 스트림은 저절로 다시
진행됩니다. 오류가 계속 반복되면 AWS Support에 문의하세요.

### 기본 키 외의 고유 인덱스

보통은 할 일이 없습니다. 싱크가 기다리면 충돌이 저절로 풀립니다.

Aurora DSQL은 고유 인덱스를 즉시 검사합니다. 그래서 다른 행이 아직 같은 값을 갖고 있으면 변경을 거부할 수
있습니다(`23505`). 소스의 두 가지 변경이 원인입니다.

- **기본 키의 `UPDATE`.** CDC는 이를 delete와 insert로 복제하며, 둘은 어느 순서로든 도착할 수 있습니다.
- **한 행에서 다른 행으로 넘어가는 고유 값.** 예를 들어 한 사용자가 쓰던 이메일 주소를 다른 사용자가 이어서
  쓰는 경우입니다.

**싱크가 하는 일.** 값을 비워 주는 변경이 적용될 때까지, 충돌한 변경과 같은 파티션의 이후 변경을
보류합니다. 다른 파티션은 계속 적용합니다. 기다리는 시간은 그 테이블의 Stream lag로 나타납니다.

**기다리는 시간.** 최대 5분입니다. 5분은 보류된 변경마다 따로 적용됩니다. Aurora DSQL 장애로 대기가 끊기면 더
길어집니다. 그 뒤에는 변경이 인덱스 이름과 함께 dead letter가 됩니다(*a unique constraint rejected the
row*).

**변경을 건너뛰는 경우.** 재키잉되지 않은 테이블에서 같은 행의 이후 변경이 보류된 변경을 완전히 대체하면,
싱크는 보류된 변경을 건너뜁니다. 그 이후 변경이 적용될 때까지 행은 이전 값을 유지합니다. 재키잉된(Composite
key) 테이블에서는 아무것도 건너뛰지 않습니다.

같은 고유 값을 기다리는 변경은 그래도 dead letter가 될 수 있습니다. 해당하는 경우와 복구 방법은
[§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)에 있습니다.

### 외래 키 (드레인 후 cut over에서 적용)

**CDC가 스트리밍하는 동안 Aurora DSQL에는 외래 키가 없어야 합니다.** 서로 다른 테이블의 변경은 부모가 먼저
오는 순서로 도착하지 않습니다. 그래서 외래 키가 있으면 자식 행이 거부됩니다(`23503`). 외래 키를 제거할
때까지 Start CDC가 차단됩니다.

**외래 키는 cut over에서,** 마지막 변경이 적용된 뒤에 추가합니다.

1. 각 외래 키를 `NOT VALID`로 바로 추가합니다. 그때부터 모든 새 쓰기에 외래 키가 강제됩니다.
2. 그런 다음 이미 적재된 행은 Aurora DSQL이 백그라운드에서
   검증합니다([2장](02-evaluation-and-schema-conversion.md)).

> [!IMPORTANT]
> **MySQL:** `ON DELETE`나 `ON UPDATE` 동작이 자식 행에 한 변경은 binlog에 없으므로 Aurora DSQL에 도달하지
> 않습니다. 그래서 그 행 때문에 검증이 실패할 수 있습니다. **I've cut over to DSQL** 버튼은 이런 외래 키가
> 검증되거나, 그 검사 없이 cut over하기로 선택할 때까지 기다립니다.

### 트리거와 루틴

**트리거는 cut over에서,** 마지막 변경이 적용된 뒤에 만드세요. 도구는 트리거와 루틴을 만들지 않습니다.

CDC가 쓰는 변경에는 소스 트리거가 한 일이 이미 들어 있습니다. CDC가 스트리밍하는 동안 Aurora DSQL에서 같은
트리거가 실행되면 같은 일을 두 번 하게 됩니다. 트리거가 쓰는 행도 트랜잭션당 3,000행 한도에 포함됩니다.

- **트리거를 미리 준비하려면** 아무것도 그 테이블에 쓰지 않을 때 만드세요. 만든 즉시
  `ALTER TABLE … DISABLE TRIGGER …`로 비활성화하고, cut over에서 `ENABLE TRIGGER`로 활성화하세요.
- **루틴**은 무언가가 호출하기 전이라면 언제 만들어도 됩니다.
- **다시 적재한 뒤에는** 그 테이블의 트리거를 다시 만드세요. **Drop & reload**와 Schema Conversion의
  Replace는 트리거도 함께 삭제합니다.

Start CDC의 대화 상자는 CDC의 쓰기로 실행될 활성 트리거를 하나씩 경고합니다(*N enabled triggers on tables
CDC writes*). 트리거를 비활성화하는 SQL 문도 함께 보여 줍니다. Retry CDC는 대화 상자를 열지 않으므로, 이 경고를
활동 로그에 남깁니다.

### 오래된 CDC 플러그인을 쓰는 CDC 인프라

CDC 인프라는 도구를 업그레이드해도 배포될 때의 CDC 플러그인(소스 커넥터와 싱크)을 계속 씁니다. 이때 CDC
단계에 *This CDC infrastructure runs older CDC plugins*가 표시됩니다.

최신 플러그인으로 바꾸는 방법은 CDC 인프라를 배포한 버전에 따라 다릅니다.

- **0.1.618 이상, CDC가 실행 중일 때:** 안내에 있는 **Update CDC plugins**를 선택하세요. 도구가 먼저 Start
  CDC의 확인을 모두 한 뒤, CDC를 정지하고 최신 플러그인으로 다시 시작합니다. 멈춘 위치부터 이어 가므로
  변경을 잃지 않습니다. 새 변경은 8–10분 뒤부터 다시 Aurora DSQL에 반영됩니다. 브라우저는 닫아도 됩니다.
- **0.1.618 이상, CDC가 정지되어 있을 때:** **Start CDC**를 선택하세요. 플러그인도 함께 업데이트됩니다.
- **0.1.618 이전:** **Delete CDC infrastructure**를 선택하고 다시 배포하세요. 무엇이 다른지, 삭제하면 무엇을
  잃는지는 [§6.2](06-limitations.md#이전-버전이-배포한-cdc-인프라)에 있습니다.

확인에서 문제가 나오면 **Update CDC plugins**는 아무것도 정지하지 않고 그 문제를 보여 줍니다. 그래도 CDC가
다시 시작되지 않으면 CDC 단계에 이유가 표시됩니다. 문제를 해결하고 **Start CDC**를 선택하세요. CDC가 다시
실행되기 전에 앱이 재시작된 경우에도 **Start CDC**를 선택하세요.

새 플러그인으로 시작하다가 실패하면 스택은 이전 플러그인을 그대로 가지고 있고, 다음 **Start CDC**가 그것을
씁니다. 업데이트를 다시 시도하려면 CDC가 실행 중일 때 **Update CDC plugins**를 선택하세요.

#### PostgreSQL 네트워크 주소

Aurora DSQL에서 타입이 `inet`, `cidr`, `macaddr`, `macaddr8`인 컬럼에는 0.1.592 이상 버전이 배포한 CDC
인프라(싱크 플러그인 v58)가 필요합니다.

그보다 오래된 스택에서는 Start CDC와 Retry CDC가 그 테이블을 거부합니다(*This CDC infrastructure cannot
stream network-address columns*). Full load + CDC라면 Full Load 단계가 적재 전에 경고합니다.

다음 컬럼에는 영향이 없습니다.

- `text`로 저장된 컬럼
- 제외 설정으로 뺀 컬럼
- STORED 생성 컬럼

#### 타입을 바꾼 컬럼

오래된 CDC 플러그인을 쓰는 CDC 인프라는 다음 컬럼에 쓰지 못합니다.

| 컬럼 | CDC 플러그인 | Dead letter가 되는 변경 |
|---|---|---|
| Schema Conversion에서 타입을 `uuid`, `jsonb`, `date`, `numeric` 등으로 바꾼 텍스트 컬럼 | v61 이전 | 테이블의 모든 insert와 update |
| `TIME`이나 `INT` 같은 다른 타입을 `text`로 바꾼 기본 키 컬럼 | v61 이전 | 모든 delete |
| `text`로 바꾼 MySQL `FLOAT`나 PostgreSQL `real` 기본 키 컬럼 | v62 이전 | 모든 delete |
| `uuid`로 바꾼 MySQL `BINARY`나 `VARBINARY` 컬럼 | v62 이전 | 그 컬럼에 값이 있는 모든 변경 |

CDC 단계가 이런 컬럼을 알려 줍니다(*This CDC infrastructure cannot write a column whose type was
changed*). Full load + CDC라면 Full Load 단계가 적재 전에 알려 줍니다. Start CDC는 그대로 선택할 수 있으니,
먼저 다음 중 하나를 하세요.

- **Delete CDC infrastructure**를 선택하고 다시 배포합니다.
- Schema Conversion에서 컬럼을 변환된 타입으로 되돌린 뒤, **Drop & reload**로 테이블을 다시 적재합니다.
  `BINARY`나 `VARBINARY` 기본 키 컬럼에는 이 방법을 쓸 수 없습니다. Aurora DSQL이 키에 있는 `bytea`를 거부하기
  때문입니다.

플러그인 버전과 관계없이, 바꾼 타입 중 일부는 CDC가 Full Load와 다르게 씁니다.
[§6.2](06-limitations.md#cdc가-full-load와-다르게-쓰는-컬럼)를 참고하세요.

## 4.5 1 MiB 값당 한도, 그리고 DLQ

Aurora DSQL은 **1 MiB보다 큰 단일 값**을 거부합니다. 크기를 재는 방법은 타입에 따라 다릅니다.

- **`bytea`:** 원래 크기.
- **`text`, `json`, `jsonb`:** Aurora DSQL이 압축한 뒤의 크기. 그래서 더 큰 값도 저장될 수 있습니다.

결과는 값의 크기와, 그 값을 담은 변경 이벤트 전체의 크기에 따라 달라집니다.

| 크기 | 결과 |
|---|---|
| **1 MiB 이하의 값** | 적용됩니다. |
| **1 MiB를 넘는 `bytea` 값** | 싱크가 **쓰기 전에** 거부하고 그 행을 dead letter로 보냅니다. |
| **1 MiB를 넘는 `text`나 JSON 값** | Full Load와 마찬가지로 Aurora DSQL로 보냅니다. 압축해서 1 MiB 아래가 되면 저장되고, 아니면 그 행이 dead letter가 됩니다. |
| **4 MiB를 넘는 변경 이벤트** | 소스 커넥터가 멈추고 **모든 테이블의 CDC가 중단됩니다**. 아무것도 dead letter가 되지 않습니다. |

크기 때문에 거부된 행은 초대형 값으로 dead letter가 되고, 나머지 변경은 계속 흐릅니다.

> [!WARNING]
> 변경 이벤트를 이만큼 키울 수 있는 컬럼은 CDC 인프라를 배포하기 **전에** 제외하세요. MySQL의 `UPDATE`에는
> 이전 행과 새 행이 모두 들어가므로, 약 2 MiB인 값만으로도 변경 이벤트가 4 MiB에 이를 수 있습니다.
> `REPLICA IDENTITY FULL`인 PostgreSQL 테이블도 마찬가지입니다. MySQL `JSON` 값은 MySQL이 출력하는 텍스트의
> 크기로 계산하며, 저장된 값보다 클 수 있습니다.

**큰 컬럼을 제외하려면**

1. Data Migration 단계의 테이블 목록 아래에서 **Exclude tables & columns...** 버튼을 선택합니다.
2. *Oversized-LOB candidates* 섹션을 확인합니다. Evaluation이 `OVERSIZED_LOB`로 표시한 컬럼이 나옵니다.
3. 컬럼에 대한 규칙을 추가하고 저장합니다.

키 컬럼과, 도메인이 `NOT NULL`인 컬럼은 제외할 수
없습니다([§13.5](13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)).

도구가 쓰는 행에서 제외한 컬럼은 NULL입니다. CDC를 시작하기 전에 Aurora DSQL에 있던 행은 그 값을 유지하며,
Validation이 그 행을 셉니다.

### DLQ로 가는 것

싱크는 두 종류의 변경을 dead letter로 보냅니다.

- **Aurora DSQL이 영구적으로 거부하는 변경.** 초대형 값, 없는 컬럼, 타입 불일치, `CHECK`나 고유 제약 위반이
  그 예입니다.
- **컬럼이 정확히 담을 수 없는 값**([§4.2](#컬럼이-담을-수-없는-값)).

일시적인 실패는 재시도하며 dead letter로 보내지 않습니다.

Dead letter는 **다시 시도되지 않습니다**. 스트림의 나머지는 계속 진행됩니다. 싱크가 어떤 변경을 적용할 수도,
dead letter로 보낼 수도 없으면 건너뛰지 않고 커넥터를 멈춥니다.

### DLQ 들여다보기

CDC 단계의 **Dead-letter queue (poison records)** 카드에서 따로 빼 둔 변경을 볼 수 있습니다. 레코드 수는
카드 제목 옆에 나옵니다.

**Dead letter를 확인하려면**

1. CDC 단계에서 **Dead-letter queue (poison records)** 카드를 엽니다. 새로 고침 아이콘을 선택하면 최신
   레코드를 읽습니다.
2. 카드 위쪽에 배너가 있으면 읽습니다. 원인과 복구 방법이
   나옵니다([§4.2](#cdc-중-소스-스키마-드리프트-감지처리)).
3. **By table**에서 영향받은 테이블을 확인합니다.
4. 레코드의 **Time**, **Table**, **SQLSTATE**, **Reason**을 살펴봅니다. 목록에는 최근 200개가 나옵니다.
   범위를 좁히려면 **Filter records**에 입력하세요.
5. 레코드를 저장하려면 **Download CDC error log**를 선택합니다. 파일은 JSON입니다.
6. 테이블을 하나씩 복구한 뒤 CHECKSUM으로 검증합니다.

**카드에 나오는 내용**

- **행 값은 절대 표시되지 않습니다.** 사유에는 `?` 자리 표시자를 쓴 SQL 문이 나오며, 자격증명은 나오지
  않습니다.
- **초대형 값**에는 **Exclude column…** 버튼이 있습니다. 이 버튼은 제외 규칙을 준비해 두며, 규칙을 바꿀 수
  있게 되면 적용됩니다.

**카드의 내용이 완전하지 않을 때**

- **앱을 재시작하면** 레코드 목록은 비지만 테이블별 건수는 남습니다. Cut over는 이 건수를
  사용합니다([§5.5](05-validation.md#55-cdc-dead-letter와-cut-over)).
- **Dead letter가 10,000개를 넘으면** 목록과 다운로드 파일에는 최신 10,000개만 있습니다. 건수에는 모든
  레코드가 포함됩니다.
- **"This count is a minimum, not a total" 문구**는 도구가 로그 전체를 읽지 못했다는 뜻입니다.

세 경우 모두 전체 기록은 CloudWatch 로그 그룹 `/msk-connect/<stack>-cdc`에 있습니다. 싱크는 dead letter마다
이 로그 그룹에도 기록하며, 로그 그룹은 기록을 30일 동안 보관합니다.

### Full Load가 격리한 행이 이후 변경되면 CDC는 어떻게 처리하는가

Full Load도 행을 따로 빼 둘 수 있습니다(**격리**, quarantine). 그 행은 소스에는 있지만 Aurora DSQL에는
없습니다. 나중에 그 행이 바뀌면 다음과 같이 됩니다.

| 소스의 변경 | Aurora DSQL에서의 결과 |
|---|---|
| `DELETE` | 삭제할 것이 없습니다. 양쪽 모두에 행이 없으므로 올바른 상태입니다. |
| 값을 충분히 작게 줄이는 `UPDATE` | 행이 삽입됩니다. 빈틈이 메워집니다. |
| 값이 여전히 너무 큰 `UPDATE` | 행이 dead letter가 됩니다. 빈틈은 남지만 눈에 보입니다. |
| 변경 없음 | 빈틈이 남고 CDC는 아무것도 보고하지 않습니다. **Validation**에서만 드러납니다. |

**Cut over 전에 빈틈을 메우려면**

1. 소스에서 값을 고칩니다.
2. **Stop CDC**를 선택합니다.
3. 테이블을 **다시 적재**합니다.
4. **Start CDC**를 선택합니다.

또는 그 컬럼을 제외하세요.

## 4.6 CDC 진행 모니터링 (마이그레이션 모니터)

CDC가 실행되는 동안 Data Migration 단계에 실시간 모니터가 표시됩니다. 모니터는 자동으로 갱신되며, 소스에서
`COUNT(*)`를 실행하지 않습니다. 행 수 컬럼 두 개를 갱신하려면 **Refresh source/target counts**를 선택하세요.

| 컬럼 | 의미 |
|---|---|
| **Full Load rows** | Full Load가 적재한 행. |
| **Inserts**, **Updates**, **Deletes** | CDC가 스트리밍을 시작한 뒤 적용된 변경. |
| **Source rows (est.)** | 소스 카탈로그의 추정치. |
| **Target rows** | Aurora DSQL의 정확한 행 수. |
| **Stream lag** | 타깃이 소스보다 뒤처진 시간. |
| **Quarantined** | Dead letter가 된 변경. |
| **Consistency** | 테이블의 전체 상태. 아래 표를 보세요. |

| Consistency | 의미 |
|---|---|
| *consistent*(초록) | 이상이 보이지 않습니다. 일치가 증명된 것은 아닙니다. |
| *replicating…*(노랑) | 타깃이 아직 따라잡는 중입니다. |
| *rows missing*(빨강) | 최신 행은 도착했지만 이전 행 일부가 빠져 있습니다. |
| *data quarantined*(빨강) | Dead letter가 된 변경이 있습니다. |
| *refresh to check* | 행 수를 아직 읽지 않았거나, 읽은 뒤에 변경이 더 적용되었습니다. **Refresh source/target counts**를 선택합니다. |
| *validate to check* | 지연을 읽을 수 없거나 싱크가 멈춘 적이 있습니다. Validation으로만 확인할 수 있습니다. |

소스와 타깃이 일치함을 증명하는 것은 Validation뿐입니다.

### Stream lag — 행 수가 아니라 실제 시간 척도

**Stream lag**는 소스에서 커밋된 때부터 Aurora DSQL에 적용된 때까지의 시간입니다. 싱크는 변경을 적용하는
동안에만 이 값을 보고합니다. 가장 큰 지연의 추이는 차트로 볼 수 있습니다. 싱크가 아무것도 적용하지 않으면 차트의
선이 거기서 멈춥니다. 0으로 내려가지 않습니다.

| Stream lag | 의미 |
|---|---|
| `8.5s behind`, `2m 10s behind` | 가장 최근 변경이 적용되기까지 걸린 시간. |
| `caught up` | 가장 최근 변경이 1초 안에 적용되었거나, 마지막으로 행 수를 새로 고쳤을 때 양쪽의 가장 큰 기본 키가 같았습니다. |
| `no change applied for 9 min (last one was 2.5s late)` | 그 뒤로 이 테이블에 적용된 변경이 없습니다. 기다리는 변경이 없거나, 싱크가 멈춘 것입니다. |
| `N behind (PK)` | 마지막으로 행 수를 새로 고쳤을 때 Aurora DSQL의 가장 큰 기본 키가 소스보다 N만큼 뒤처져 있었습니다. 단일 컬럼 정수 키에서만 동작합니다. |
| `—` | 도구가 아직 적용된 변경을 보지 못했습니다. |
| `unknown` | 도구가 지연을 읽을 수 없습니다. 도구의 IAM 역할에 `cloudwatch:ListMetrics`와 `cloudwatch:GetMetricData` 권한이 있는지 확인하세요. |

- **`caught up`만으로는 증명이 되지 않습니다.** 첫 스냅샷이 아직 그 테이블에 이르지 않았을 때도 이렇게 표시될
  수 있습니다. 증명은 Validation뿐입니다.
- **싱크가 고유 인덱스 때문에 보류한 변경**은 기다리는 동안 그 테이블의 지연으로 집계됩니다.

다음 두 가지가 모두 맞으면 **CDC가 따라잡은 것입니다**.

- Stream lag가 몇 초 이내이거나, 5분 이상 `no change applied`로 표시됩니다.
- **Pipeline health**에 두 커넥터가 모두 실행 중으로 나오고, 싱크가 멈췄다는 표시가 없습니다.

**Cut over 전에**

1. 소스에 대한 쓰기를 멈춥니다.
2. 마지막 쓰기 후 최소 5분을 기다립니다. 싱크가 변경을 그만큼 오래 보류할 수 있습니다.
3. **Refresh source/target counts**를 선택합니다. 뒤처진 테이블이 없는지, **Pipeline health**에 싱크가
   멈췄다는 표시가 없는지 확인합니다.
4. [Cut over 순서](10-cut-over.md#103-cdc를-쓰는-cut-over)를 따릅니다.

### 파이프라인 헬스와 change flow

**Pipeline health** 카드는 각 커넥터의 상태와 두 가지 속도를 보여 줍니다. 소스 커넥터가 읽는 속도와 싱크가
쓰는 속도입니다. **Change flow** 줄의 의미는 다음과 같습니다.

| Change flow | 의미 |
|---|---|
| *Streaming — changes are flowing* | CDC가 정상으로 동작하고 있습니다. |
| *At or below the idle floor* | 트래픽이 거의 없거나 전혀 없습니다. 모든 변경이 적용되었다는 증명은 아닙니다. |
| **Sink stalled — changes are NOT reaching DSQL** | 소스에 변경이 들어온 시간이 모두 합쳐 약 3분인데 싱크가 아무것도 적용하지 않았습니다. Cut over하지 마세요. |

싱크가 멈춘 동안 소스가 조용해지면(예: 쓰기를 멈춘 경우) 알림이 **The sink had stopped applying changes, and
nothing shows that it resumed**로 바뀝니다. 아직 기다리는 변경이 있을 수 있습니다.

1. **Refresh source/target counts**를 선택합니다.
2. 모든 테이블을 **Row count + checksum**으로 검증합니다. 모두 일치하면 기다리는 변경이 없는 것이고, 알림도
   사라집니다.
3. 일치하지 않는 테이블이 있으면 **Stop CDC**를 선택한 뒤 **Start CDC**를 선택합니다.

싱크가 멈췄다면 CloudWatch 로그 그룹 `/msk-connect/<stack>-cdc`에서 싱크 커넥터 로그를 열고, 반복되는 줄을
찾으세요.

**`Commit of offsets timed out` 줄**은 싱크가 스트림에서 자기 위치를 잃었다는 뜻입니다. **Stop CDC**를 선택한 뒤
**Start CDC**를 선택하세요.

**`DSQL apply failed (transient sqlstate=…)`** 줄에는 코드가 들어 있습니다. 그 코드를 이 표에서 찾으세요.

| 코드 | 의미 | 할 일 |
|---|---|---|
| `XX000` | Aurora DSQL의 일시적인 상태입니다. | 기다립니다. 싱크가 저절로 다시 진행합니다. 오래가면 AWS Support에 문의합니다. |
| `08xxx`, `57xxx`, `null` | 싱크가 클러스터에 연결할 수 없습니다. | [연결을 확인합니다](#싱크와-aurora-dsql의-연결-확인하기). |
| `28xxx` | Aurora DSQL이 IAM 토큰을 거부했습니다. | 커넥터의 IAM 역할이 아직 연결할 수 있는지 확인합니다. |
| `53300` | 클러스터에 열린 연결이 너무 많습니다. | 다른 곳의 유휴 연결을 닫거나 쿼터를 올립니다. |
| `53400` | 연결을 여는 속도가 너무 빠릅니다. | 기다리거나, 다른 곳에서 여는 연결을 줄입니다. |
| `40001` | 다른 무언가가 Aurora DSQL의 같은 행에 쓰고 있습니다. | Cut over까지 그 쓰기를 멈춥니다. |

#### 싱크와 Aurora DSQL의 연결 확인하기

1. 클러스터가 아직 있는지 확인합니다.
2. 커넥터 서브넷에서 클러스터 엔드포인트의 5432 포트에 연결할 수 있는지 확인합니다. 보안 그룹을 보고, NAT
   게이트웨이 또는 Aurora DSQL VPC 엔드포인트와 그 DNS를 봅니다.
3. 커넥터의 IAM 역할이 아직 연결할 수 있는지 확인합니다.

연결할 수 있게 되면 싱크가 다시 진행합니다.

#### 멈춘 커넥터

커넥터가 멈추면 그 행이 빨간색으로 바뀝니다. **Retry CDC**로는 다시 시작할 수 없습니다.

1. 원인을 읽습니다. 도구가 아는 원인이면 행에 *Stopped —* 뒤에 원인이 표시되고, 오류 알림이 할 일을 알려
   줍니다. 그렇지 않으면 행에 *Stopped — a task is not running. Restart required.* 메시지가 표시되며, 자세한
   내용은 위의 로그 그룹에 있습니다.
2. 원인을 해결합니다.
3. **Stop CDC**를 선택한 뒤 **Start CDC**를 선택합니다. 그때까지 Start CDC 카드에 원인이 남아 있습니다.

**Column values are arriving empty** 알림이 나타나면, 소스 커넥터가 알림에 나온 컬럼을 변환하지 못해 NULL을
보낸 것입니다. 행은 적용되었으므로 dead letter가 없습니다. 알림의 안내를 따르세요.

### 재키잉된 PostgreSQL 테이블: REPLICA IDENTITY 재확인

이 절은 CDC가 **재키잉**하는 PostgreSQL 테이블에만 해당합니다. Aurora DSQL의 복합 키에 소스 기본 키에 없는
컬럼이 추가된 테이블입니다. 소스 테이블과 모든 파티션의 `REPLICA IDENTITY`가 **FULL**이어야 합니다.

> [!WARNING]
> FULL이 아니면 `DELETE`가 오류도 dead letter도 없이 Aurora DSQL에 행을 남길 수 있습니다. 추가된 컬럼만
> 바꾸는 `UPDATE`는 dead letter가 되고(*a unique constraint rejected the row*), 이전 행이 남습니다.

CDC가 실행되는 동안 도구는 최대 2분에 한 번 `REPLICA IDENTITY`를 다시 읽고, 다음 알림을 표시합니다.

**Deletes on re-keyed tables can be lost** (빨강)

- **의미:** 테이블이나 그 파티션 중 하나가 FULL이 아닙니다. Cut over가 보류됩니다.
- **할 일:** 아래 절차를 따릅니다.

**REPLICA IDENTITY is FULL again** (노랑)

- **의미:** 설정은 고쳤지만, 그 전의 delete가 빠져 있을 수 있습니다.
- **할 일:** CHECKSUM을 실행합니다. 고친 뒤에 시작한 CHECKSUM이 일치할 때까지 Cut over가
  기다립니다([§5.6](05-validation.md#56-재키잉된-postgresql-테이블과-cut-over)).

**REPLICA IDENTITY was below FULL on re-keyed tables** (노랑)

- **의미:** 위와 같지만, CDC가 더 이상 재키잉하지 않는 테이블입니다. **Keep source PK**로 되돌리고 CDC를 다시
  배포했거나, 소스 기본 키가 이제 복합 키를 포함합니다.
- **할 일:** 위와 같이 CHECKSUM을 실행합니다.

**Can't re-check REPLICA IDENTITY on the source**

- **의미:** 앱을 재시작해서 도구에 소스 비밀번호가 없거나, 마지막 읽기가 실패했습니다.
- **할 일:** Connect 단계에서 다시 연결하거나, 2분 뒤의 다음 읽기를 기다립니다. 그동안 테이블을 FULL로
  유지하세요.

**FULL이 아닌 테이블을 복구하려면**

1. 소스에서 테이블과 각 파티션에 다음 SQL 문을 실행합니다.

   ```sql
   ALTER TABLE orders REPLICA IDENTITY FULL;
   ```

   파티션은 이 설정을 물려받지 않으며, 새 파티션은 `DEFAULT`로 시작합니다.
2. CDC 단계에서 **Check again**을 선택합니다.
3. Validation을 실행합니다. 이 테이블은 CHECKSUM으로 비교됩니다.
4. 테이블이 다르면 행을 바로잡습니다.
   - **Full load + CDC:** CDC가 따라잡게 둔 뒤 **Stop CDC**를 선택합니다. 테이블을 **Drop & reload**로 다시
     적재하고 **Start CDC**를 선택합니다.
   - **CDC only:** 남은 행을 Aurora DSQL에서 직접 삭제합니다.
5. 행을 바로잡았다면 테이블을 다시 검증합니다.

**PostgreSQL 18:** 생성 컬럼이 있는 테이블에는 알림이 FULL 대신 **Keep source PK**를
안내합니다([6장](06-limitations.md)).

### 소스 스키마 재확인

CDC가 실행되는 동안 도구는 캡처하는 테이블의 정의를 1단계 인벤토리와
비교합니다([§4.2](#dead-letter를-남기지-않는-변경-소스-스키마-재확인)). 다음 알림은 dead letter 큐 카드 옆에
표시됩니다.

**Source schema changed on N captured table(s)** (빨강)

- **의미:** 테이블마다 한 줄씩, 무엇이 바뀌었고 그것이 행에 어떤 영향을 주는지 알려 줍니다. Cut over가
  보류됩니다. Dead letter 배너가 이미 보고하는 변경은 그 배너에만 나옵니다.
- **할 일:** [소스 스키마 변경에 대처하는 절차](#42-cdc는-스키마가-아니라-데이터를-복제--중요)를 따른 뒤
  **Check again**을 선택합니다.

**The source schema changed while CDC ran** (노랑)

- **의미:** 정의는 다시 일치하지만, 그동안 쓴 값이 다를 수 있습니다.
- **할 일:** CHECKSUM을 실행합니다. 그 시각 이후에 시작한 CHECKSUM이 일치할 때까지 Cut over가
  기다립니다([§5.7](05-validation.md#57-소스-스키마-변경과-cut-over)).

**Can't re-check the source schema**

- **의미:** 앱을 재시작해서 도구에 소스 비밀번호가 없거나, 마지막 읽기가 실패했거나, 테이블을 하나도 찾지
  못했습니다.
- **할 일:** Connect 단계에서 같은 데이터베이스에 다시 연결하거나, 5분 뒤의 다음 읽기를 기다립니다. 그동안
  마이그레이션하는 테이블에 DDL을 실행하지 마세요.

1단계 인벤토리에 더 이상 없는 테이블은 비교할 수 없습니다. Cut over 단계에서 **Continue without this
check**를 선택해 확인하세요.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [3. Full Load 동작 방식](03-full-load.md) | [5. Validation 동작 방식](05-validation.md) |
