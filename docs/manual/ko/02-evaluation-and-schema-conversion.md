# 2. Evaluation과 Schema Conversion

[사용자 매뉴얼](README.md) › 2. Evaluation과 Schema Conversion

_언어: [English](../en/02-evaluation-and-schema-conversion.md) | **한국어** | [日本語](../ja/02-evaluation-and-schema-conversion.md)_

Evaluation은 소스 데이터베이스에서 무엇이 Aurora DSQL로 옮겨지고 무엇이 옮겨지지 않는지, 객체마다
작업이 얼마나 필요한지 알려 줍니다. 그다음 Schema Conversion이 Aurora DSQL DDL을 생성합니다. 이 DDL은
편집한 뒤 타깃에 적용할 수 있습니다. 데이터를 옮기기 전에 두 단계를 모두 실행하세요.

```
Connect → [ 1. Evaluation → 2. Schema Conversion ] → 3. Data Migration → 4. Validation → 5. Cut over
```

두 단계 모두 소스는 읽기만 합니다. 타깃은 DDL을 적용할 때만 바뀝니다. 노트나 표에 따로 적은 곳이
아니면 MySQL 소스와 PostgreSQL 소스의 절차는 같습니다.

**이 페이지의 내용**

- [2.1 Evaluation — 호환성 평가](#21-evaluation--호환성-평가)
- [2.2 Schema Conversion — DSQL DDL 생성·적용](#22-schema-conversion--dsql-ddl-생성적용)
- [2.3 타입 매핑 (참조)](#23-타입-매핑-참조)
- [2.4 Evaluation 항목 참조](#24-evaluation-항목-참조)
- [2.5 AI 어시스트 (선택)](#25-ai-어시스트-선택)

## 2.1 Evaluation — 호환성 평가

Evaluation은 소스 스키마와 타깃에 이미 있는 객체를 읽어 호환성 리포트를 보여 줍니다. 소스와 타깃
어느 쪽도 바꾸지 않으며, 테이블을 스캔하지도 않습니다.

소스에서 읽는 범위는 엔진에 따라 다릅니다.

- **MySQL**: **Connect**에서 지정한 데이터베이스. 비워 두었다면 모든 데이터베이스입니다.
- **PostgreSQL**: 연결한 데이터베이스의 모든 비시스템 스키마.

시간대처럼 애플리케이션에 영향을 주는 서버 설정도 읽습니다. 읽은 설정은 화면의 소스 객체 수 아래
**Source server settings**에 나옵니다. MySQL에서는 `0000-00-00` 같은 0 날짜를 소스가 담을 수 있는지가
`sql_mode`에 달려 있습니다. Aurora DSQL에는 이런 날짜에 해당하는 값이 없습니다(`ZERO_DATES`, [§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)).

**Evaluation을 실행하려면**

1. 마이그레이션 사용자에게 [§1.1](01-setup.md#11-사전-요구사항)의 권한을 부여하세요.
2. **Evaluation** 단계를 여세요. 첫 평가는 저절로 시작됩니다. 실행이 실패했거나 취소했다면 **Run
   evaluation**을, 리포트를 새로 만들려면 **Re-run evaluation**을 선택하세요.
3. [리포트를 읽고](#리포트-읽기) 필요한 조치를 하세요([리포트 활용법](#리포트-활용법)).

실행을 멈추려면 **Cancel evaluation**을 선택하세요. 읽고 있던 테이블까지만 읽고 멈춥니다. Evaluation을
다시 실행하면 새 실행이 성공할 때까지 이전 리포트가 화면에 남아 있습니다.

### 모든 객체가 하나의 분류를 받음

분류는 그 객체에 사람의 작업이 얼마나 필요한지 알려 줍니다. 화면에는 레이블이 나오고, 내보낸
리포트에는 괄호 안의 값이 나옵니다.

| 분류 | 의미 | 할 일 |
|---|---|---|
| **Automatic** (`AUTO`) | 아무 조치 없이 변환됩니다. | 없음. |
| **Review needed** (`MANUAL`) | 변환되지만 일부를 잃거나 다르게 동작합니다. `ENUM` 컬럼이 그 예입니다. | 항목마다 어떻게 할지 결정하세요. |
| **Unsupported** (`UNSUPPORTED`) | 그대로는 옮길 수 없습니다. 기본 키가 없는 테이블이나 예약 이벤트가 그 예입니다. | 마이그레이션하기 전에 소스를 바꾸거나, 그 객체를 데이터베이스 밖에 다시 만드세요. |

트리거, 함수, 프로시저도 대개 **Review needed**입니다. 다만 도구가 이들을 마이그레이션하지는 않으므로
타깃에 직접 다시 만들어야 합니다.

객체 하나에 여러 항목이 있을 수 있으며, 모두 그 객체 아래에 나열됩니다. 객체의 분류는 그중 가장
엄격한 분류를 따릅니다. 항목이 없는 객체는 **Automatic**입니다.

항목이 **Recommended** 노트일 수도 있습니다. Aurora DSQL에서 잘 운영하기 위한 조언이며, 따르지 않아도
변환은 정확합니다. 노트는 객체의 분류, 작업량, 준비도 점수에 영향을 주지 않습니다.

### 리포트 읽기

리포트는 다음과 같이 구성됩니다.

| 구성 요소 | 보여 주는 내용 |
|---|---|
| **Migration readiness** | 객체별 작업을 평가한 0~100점의 점수와 그 점수에 붙는 *등급*. |
| **Compatibility by object kind** | 객체 종류별 **Automatic**, **Review needed**, **Unsupported** 객체 수. |
| **Findings** | 항목마다 그 항목이 나온 객체 수. 항목을 선택하면 해당 객체만 나열됩니다. |
| **Objects by importance (most critical first)** | 종류별로 묶은 모든 객체. 객체를 펼치면 항목과 작업량이 보입니다. |
| **Classification** 필터, **Estimated manual effort** 필터, 검색 상자 | 조건에 맞는 객체만 보여 줍니다. 검색 상자에는 객체 이름이나 규칙 ID를 입력합니다. |
| **Target analysis (Aurora DSQL)** | **Objects already exist on target**과 **Names held on the target by another object**. 이미 있는 객체를 건너뛸지 교체할지는 적용할 때 선택합니다. |
| **Export:** **HTML**, **JSON**, **Text** | 모든 객체와 타깃 분석을 담은 파일. 서버 설정과 AI 출력은 들어가지 않습니다. |

펼친 객체에는 다음이 나옵니다.

- 항목마다 **Risk**와 **Recommendation**. 조언에는 **Risk** 대신 **Note**가 나옵니다.
- 작업량: **Simple (< 2h)**, **Medium (2–6h)**, **Significant (> 6h)** 중 하나.

내보낸 파일은 호환성에 관한 것입니다. 변환이 각 객체를 어떻게 처리하는지는
[변환 리포트 다운로드](#변환-리포트-다운로드)를 참고하세요.

**Evaluation이 볼 수 없는 것.** 애플리케이션이나 드라이버는 `SET sql_mode`나 `SET TIME ZONE` 등으로
자기 세션의 설정을 바꿀 수 있습니다. 이런 설정은 직접 확인하세요.

#### 준비도 점수

점수는 작업의 우선순위를 정하고 계획을 세우는 데 쓰세요. 소요 시간을 뜻하지는 않습니다. 100점은 모든
객체가 자동으로 변환된다는 뜻입니다. 검토나 작업이 필요한 객체가 하나라도 있으면 100점이 되지 않습니다.

그런 객체에는 가중치가 있습니다. Simple은 1, Medium은 3, Significant는 7입니다. 추정치가 없는
**Unsupported** 객체는 Significant로 계산합니다. 점수는 가중치의 합을 최악의 경우, 즉 모든 객체가
Significant인 경우와 비교한 값입니다.

예를 들어 객체 10개 중 1개가 Medium이고 나머지가 **Automatic**이면 합은 3이고 최악의 경우는 70입니다.
따라서 점수는 96입니다.

등급은 대개 점수를 따르지만, 다음 표의 처음 두 등급은 예외입니다.

| 등급 | 조건 |
|---|---|
| **Blocked** (빨강) | 점수와 관계없이, 타깃 데이터베이스가 한도를 넘게 되는 경우. 한도는 테이블 1,000개, 스키마 1,000개, 뷰 5,000개이며 타깃에 이미 있는 객체도 셉니다. |
| **Unsupported objects** (앰버) | **Unsupported** 객체가 하나 이상 있고 점수가 70 이상. |
| **Ready** (초록) | 점수가 90 이상이고 **Unsupported** 객체가 없음. |
| **Low effort** (초록) | 점수가 70~89이고 **Unsupported** 객체가 없음. |
| **Moderate effort** (앰버) | 점수가 45~69. |
| **Significant effort** (앰버) | 점수가 1~44. |
| **High effort** (빨강) | 점수가 0. |

### 리포트 활용법

등급이 **Blocked**라면 그 데이터베이스 한도 문제부터 해결하세요. 그런 다음 순서대로 진행하세요.

1. 모든 **Unsupported** 항목(`UNSUPPORTED`)을 해결하세요. 이 항목은 마이그레이션을 가로막습니다. 소스를
   바꾸거나, 객체를 데이터베이스 밖에 다시 만들 계획을 세우세요.
2. 모든 **Review needed** 항목(`MANUAL`)을 결정하세요. 차이를 받아들이거나, Schema Conversion에서 타깃
   DDL을 바꾸거나, cut over 전에 애플리케이션을 바꿉니다. 트리거와 루틴은 타깃에 직접 다시 만들 계획을
   세우세요.
3. 리포트에 `OVERSIZED_LOB` 항목이 있다면, 무언가를 바꾸기 전에 해당 대형 텍스트·바이너리(LOB)·JSON
   컬럼의 크기를 먼저 확인하세요. Data Migration의 사전 점검이나 **Check sizes**를
   사용합니다([§13.5](13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)).

한도를 넘는 값이 있으면 다음 중 하나를 하세요. 없으면 이 항목에 대해 할 일은 없습니다.

- 그 내용을 Amazon S3 같은 외부 스토리지로 옮깁니다.
- 컬럼을 제외합니다. 그러면 도구가 그 컬럼에 NULL을 씁니다.

항목별로 할 일은 [§2.4](#24-evaluation-항목-참조)에 있습니다.

> [!TIP]
> 한 가지 수정이 여러 객체에 적용되는 경우가 많습니다. 해당 객체를 모두 보려면 **Findings**에서 그 항목을
> 선택하세요.

## 2.2 Schema Conversion — DSQL DDL 생성·적용

**스키마를 변환하려면**

1. **Object browser**에는 처음에 모든 객체가 선택되어 있습니다. 타깃에 만들지 않을 객체는 선택을
   해제하세요.
2. **Preserve foreign keys**를 켠 채로 둘지, 끌지 정하세요([외래 키](#외래-키)).
3. **Generate DDL for selected**를 선택하세요.
4. 테이블마다 기본 키 전략을 고르세요([기본 키 전략 선택](#기본-키-전략-선택)). Aurora DSQL에 테이블이
   만들어진 뒤에는 키를 바꿀 수 없습니다.
5. 각 객체의 DDL과 **Conversion warnings**를 검토하고, 항목이 요구하는 곳은 DDL을 편집하세요.
6. DDL을 적용하세요([검토, 편집, 적용](#검토-편집-적용)).

다음 작업도 할 수 있습니다.

- **새로 선택해서 다시 시작하려면** **Reset all**을 선택하세요. 생성한 DDL과 편집 내용이 사라집니다.
- **타깃 테이블이 이미 있다면** **Skip conversion & continue to Data Migration**을 선택하세요. 이 경우
  Data Migration은 타깃 테이블이 있는 테이블만 적재합니다.
- **테이블이나 컬럼의 데이터를 빼려면** Data Migration의 **Exclude tables & columns...** 버튼을
  쓰세요([13장](13-excluding-tables-and-columns.md)). 제외한 컬럼은 Aurora DSQL에 그대로 있고, 도구가 쓰는
  모든 행에서 값이 NULL입니다.

### 변환이 대신 해 주는 것

MySQL 스키마는 Aurora DSQL이 받아들이는 PostgreSQL 문법으로 번역됩니다. PostgreSQL 스키마는 거의 그대로
유지됩니다. 컬럼 타입은 [§2.3](#23-타입-매핑-참조)을 참고하세요.

**두 엔진 공통:**

| 스키마 요소 | 처리 방식 |
|---|---|
| 기본값 | 그대로 옮깁니다. Aurora DSQL에 대응하는 것이 없는 기본값은 빼고 보고합니다(`DEFAULT_DROPPED`). |
| `CURRENT_TIMESTAMP`처럼 시계를 읽는 기본값 | 소스의 시간대로 씁니다([소스 시간대와 서버 설정](#소스-시간대와-서버-설정)). |
| 인덱스 | 행을 적재하기 전에 테이블과 함께 만들고, 백그라운드에서 빌드합니다. |
| 외래 키 | 유지하며, 적재 후에 적용합니다([외래 키](#외래-키)). |
| `CHECK` 제약 조건 | 옮기지 않습니다(`CHECK_CONSTRAINT_DROPPED`). |
| 파티셔닝 | 제거합니다. 파티션들은 테이블 하나가 됩니다. |
| 이름 | 따옴표로 감싸 철자 그대로 유지합니다(`MIXED_CASE_IDENTIFIERS`). |
| 트리거, 루틴, 이벤트 | 마이그레이션하지 않습니다. |

**MySQL만 해당:**

| 스키마 요소 | 처리 방식 |
|---|---|
| 여러 데이터베이스 | 하나뿐인 Aurora DSQL 데이터베이스 안에서 각각 스키마 하나가 됩니다. |
| `ON UPDATE CURRENT_TIMESTAMP` | 옮기지 않습니다. |
| 생성 컬럼 | 일반 컬럼이 됩니다. 값은 복사되지만, cut over 후에는 아무것도 그 값을 계산하지 않습니다. |
| FULLTEXT 인덱스와 SPATIAL 인덱스 | 만들지 않습니다. |
| 시계를 읽는 뷰 | 소스 시간대의 시계를 읽습니다. |

**PostgreSQL만 해당:**

| 스키마 요소 | 처리 방식 |
|---|---|
| `STORED` 생성 컬럼 | 유지하며, Aurora DSQL이 값을 계산합니다. 쓰기에서는 이 컬럼을 빼야 하며, Full Load와 CDC도 그렇게 합니다. |
| `VIRTUAL` 생성 컬럼 | 일반 컬럼이 됩니다. 값은 복사되지만, cut over 후에는 아무것도 그 값을 계산하지 않습니다. |
| GIN 인덱스와 GiST 인덱스 | btree 인덱스가 되며, 원래의 검색에는 더 이상 쓰이지 않습니다. |
| `UNIQUE … NULLS NOT DISTINCT` 인덱스 | `NULLS NOT DISTINCT`를 유지합니다. |

#### MySQL 생성 컬럼이 계속 계산되게 하기

적용하기 전에, 번역한 식을 타깃 DDL에 `GENERATED ALWAYS AS (…) STORED`로 추가하세요. 나중에는 할 수
없습니다. Aurora DSQL은 생성 컬럼을 일반 컬럼으로 바꿀 수는 있지만, 이미 있는 컬럼을 생성 컬럼으로 만들
수는 없습니다.

#### 뷰

표시된 뷰는 적용하기 전에 소스와 나란히 놓고 비교하세요.

**MySQL 뷰**는 MySQL의 날짜, 문자열, 숫자, JSON 동작까지 포함해 번역됩니다.

- 도구가 재현할 수 없는 뷰(`VIEW_NOT_CONVERTED`)와 결과가 달라지는 뷰는 표시됩니다.
- 컬럼 목록, 체크 옵션, `SQL SECURITY INVOKER`는 유지됩니다.
- Aurora DSQL이 뷰를 통해 쓸 수 없으면 `WITH CHECK OPTION`을 빼고 그 뷰를 표시합니다. 조인, `GROUP BY`,
  `DISTINCT`, 집계를 쓰거나 그런 뷰를 읽는 경우 등입니다. 이런 뷰는 Aurora DSQL에서 읽기 전용입니다.

**PostgreSQL 뷰**는 PostgreSQL이 저장한 그대로 복사됩니다.

- `check_option`, `security_invoker`, `security_barrier` 옵션은 유지됩니다.
- `FOR SHARE`나 `FOR NO KEY UPDATE`는 `FOR UPDATE`로 바뀝니다(`VIEW_ROW_LOCK_REWRITTEN`).
- 타입이 바뀐 컬럼을 읽는 뷰는 표시됩니다(`VIEW_REMODELLED_COLUMN`).
- `COLLATE "en_US"`처럼 Aurora DSQL에 없는 collation을 쓰는 뷰는 표시됩니다(`VIEW_UNSUPPORTED_SQL`).
  적용하기 전에 타깃 DDL에서 `COLLATE`를 빼세요.

### 기본 키 전략 선택

적용하기 전에 각 테이블 카드에서 **Primary key** 전략을 고르세요. 나중에 키를 바꾸려면 CDC를 멈추고
**Replace**를 실행한 뒤 테이블을 다시 적재해야 합니다([최종 상태](#최종-상태)).

전략을 새로 고르면 테이블의 DDL이 다시 생성됩니다. 그 DDL을 편집했다면 도구가 편집 내용을 버리기 전에
확인을 요청합니다.

| 전략 | Aurora DSQL에서 키를 생성하는 주체 | 제공되는 경우 |
|---|---|---|
| **Server-generated (IDENTITY)** | Aurora DSQL | 소스가 생성하는 단일 컬럼 키일 때. 키가 `bigint`에 들어가면 기본값입니다. |
| **Keep source PK** | 없음 | 항상. 그 밖의 모든 키의 기본값입니다. |
| **Composite key** | 없음 | 키 앞에 둘 만큼 서로 다른 값이 많은 컬럼이 테이블에 있을 때. |

#### Server-generated (IDENTITY)

MySQL `AUTO_INCREMENT` 키, 또는 PostgreSQL `serial` 키나 identity 키에 쓰는 전략입니다. 키는 캐시를 쓰는
`bigint` identity가 됩니다. Full Load는 소스의 id를 그대로 유지합니다. 새 id에는 빈 번호가 생기고, 순서도
대략적으로만 지켜집니다.

**이 키를 참조하는 `numeric`이나 `boolean` 컬럼도 `bigint`가 됩니다.** Aurora DSQL은 `numeric`이나 `boolean`
컬럼에서 `bigint` 컬럼으로 가는 외래 키를 거부합니다. MySQL `BIGINT UNSIGNED`와 `TINYINT(1)` 컬럼,
PostgreSQL `numeric` 컬럼이 여기에 해당합니다.

- 바뀌는 컬럼은 카드와 **Conversion warnings**에 표시됩니다. 값이 9,223,372,036,854,775,807보다 큰 행은
  적재되지 않습니다.
- 이 키를 참조하는 테이블도 다시 적용하세요. Aurora DSQL에 이미 있다면 **Replace**를 쓰세요. **Replace**는
  테이블의 행을 삭제합니다. 이미 적재한 테이블이라면 대신 **Reload specific tables**에서 **Drop & reload**를
  선택하세요.
- 직접 편집한 DDL은 도구가 바꾸지 않습니다. 카드에 표시된 컬럼을 DDL에서 `bigint`로 바꾸세요.

외래 키의 타입이 서로 맞지 않으면 사전 점검이 실패하고 적재가 시작되지 않습니다. Aurora DSQL에 외래 키가 필요
없다면 타입을 바꾸는 대신 **Preserve foreign keys**를 끄세요. 이 설정은 모든 외래 키에 적용됩니다.

Full Load로 이미 적재한 테이블이라면 사전 점검은 경고만 합니다. DDL에서 타입을 고친 다음, **Reload specific
tables**에서 **Drop & reload**를 선택해 테이블을 다시 적재하세요. **Full load + CDC**에서는 CDC를 시작하기 전에
하세요.

**CDC only**에서는 사전 점검이 Aurora DSQL에 있는 타입을 확인하고, 경고만 합니다. 이때는 **Replace**를 쓰지
마세요. 테이블의 행이 삭제되는데, CDC only에는 다시 적재할 Full Load 단계가 없습니다. 마이그레이션 유형을
**Full load + CDC**로 바꾸고 **Drop & reload**로 테이블을 적재하세요.

도구는 Full Load가 완전히 끝난 뒤, 그리고 cut over 때 한 번 더 각 identity를 적재된 id 다음으로 옮깁니다.
그래서 cut over 후 애플리케이션의 첫 insert는 기존 id와 충돌하지
않습니다([§3.4](03-full-load.md#34-다시-실행해도-안전한-병렬-배치-적재),
[§10.4](10-cut-over.md#시퀀스-옮기기)).

**MySQL 소스에서는** insert 방식 세 가지가 더 이상 예전처럼 동작하지 않습니다. 애플리케이션을 바꾸세요.

- 키에 `NULL`이나 `0`을 명시해도 id가 생성되지 않습니다.
- `LAST_INSERT_ID()`가 없습니다. 대신 `RETURNING`을 쓰세요.
- 애플리케이션이 직접 지정한 id는 identity를 진행시키지 않습니다.

#### Keep source PK

키의 타입은 그대로이고, Aurora DSQL에서는 아무것도 키를 생성하지 않습니다. 소스가 생성하던 키라면 이제
애플리케이션이 insert마다 값을 지정해야 합니다.

MySQL `BIGINT UNSIGNED` `AUTO_INCREMENT` 키도 이 전략이 기본값입니다. `bigint`가 그 값을 모두 담을 수 없기
때문입니다.

#### Composite key

**Leading column (high-cardinality)** 목록에서 고른 컬럼이 키의 맨 앞에 옵니다. 예를 들어 키 `id`는
`(customer_id, id)`가 됩니다. 그러면 쓰기가 여러 파티션에
분산됩니다([§7.1](07-performance-and-tuning.md#기본-키-전략--핫-파티션-회피)).

- 애플리케이션의 쿼리, 조인, upsert는 전체 키를 써야 합니다. 원래 키의 유일성은 UNIQUE 인덱스가
  지켜 줍니다.
- 값이 절대 바뀌지 않는 컬럼을 고르세요. 도구는 이를 확인할 수 없습니다.
- CDC를 쓴다면 키에 속한 컬럼은 하나도 제외하지 마세요.

### 외래 키

Aurora DSQL은 외래 키를 강제하며, 도구는 기본적으로 외래 키를 유지합니다(**Preserve foreign keys**).
**Schema Apply 직후 타깃에 외래 키가 없는 것은 정상입니다.** 도구가 데이터 적재 후에 적용하기 때문입니다.
적재 중에는 자식 행이 부모 행보다 먼저 도착할 수 있는데, 외래 키가 있으면 그런 행이 거부됩니다.

각 테이블의 키는 읽기 전용 창 **Foreign keys — applied by a separate action, not at Schema Apply**에
나옵니다.

**언제 적용하는가:**

- **Full load only**: 적재가 끝난 뒤 Data Migration 단계에서 **Apply foreign keys**를 직접 실행하세요.
  적재가 자동으로 적용해 주지 않습니다.
- **CDC**: Cut over 단계에서 적용하세요. 최종 드레인 후, 애플리케이션의 연결을 전환하기
  전입니다([§10.4](10-cut-over.md#외래-키-적용하기)). 다시 실행해도 안전합니다.

**먼저 추가하고, 나중에 검증합니다.** 도구는 각 키를 Aurora DSQL이 받아들이는 유일한 형태인 `NOT VALID`로
추가합니다. 자식 테이블의 크기와 상관없이 몇 초면 끝납니다. 이때부터 키는 새로운 쓰기를 모두 검사합니다.
그다음 Aurora DSQL이 이미 적재된 행을 백그라운드에서 검증합니다.

**추가하기 전에 행을 세는 키.** 다음 두 경우에는 부모 행이 없는 자식 행의 수를 먼저 셉니다.

- 키가 참조하는 컬럼이 제외된 경우
- 키의 부모 테이블이나 자식 테이블이 마이그레이션되지 않는 경우

그런 행이 있으면 그 키는 건너뜁니다. 이유와 행 수는 노트에 나옵니다.

**검증이 실패하면.** 적재된 행 중 일부가 Aurora DSQL에 없는 부모 행을 참조한다는 뜻입니다. 키는
`NOT VALID` 상태로 남아 있으며, 키에 어긋나는 새 쓰기를 계속 거부합니다. 행을 고치려면 다음과 같이 하세요.
1. 화면에서 키에 어긋나는 행 수를 확인하고, 그 행을 나열하는 쿼리를 실행하세요.
2. Aurora DSQL에서 그 행을 고치세요. 트랜잭션당 최대 3,000행입니다. 없는 부모 행을 추가하거나, 실제로 있는
   부모 행이나 NULL을 가리키게 하거나, 행을 삭제합니다.
3. **Validate again**을 선택하세요.

#### 외래 키를 쓸 때 고려할 점

- **비용.** 강제되는 키는 관련 테이블의 모든 쓰기에 읽기를 더합니다. 쓰기가 많은 테이블은 먼저
  벤치마크하세요. 충돌이 나면 `40001` 오류가 돌아오므로, 애플리케이션이 트랜잭션을 재시도하게 하세요.
- **Cascade.** `CASCADE`, `SET NULL`, `SET DEFAULT` 동작이 바꾸는 행은 트랜잭션당 3,000행 한도에 포함되며,
  한도를 넘으면 실패합니다. 부모 하나에 딸린 자식 행 수에 제한이 없다면 `NO ACTION`이나 `RESTRICT`를
  쓰세요.
- **직접 추가하거나 이름을 바꾼 키.** 편집한 DDL에 있는 키도 다른 키와 똑같이 적용하고 검증합니다. Aurora
  DSQL은 따옴표 없는 이름을 소문자로 저장합니다. `FK_Orders_Cust`는 `fk_orders_cust`가 됩니다.
- **PostgreSQL 소스.** 키는 선언한 절을 유지합니다. `MATCH FULL`, `DEFERRABLE`, `ON DELETE SET NULL (…)`의
  컬럼 목록 등입니다.
- **PostgreSQL 18 소스.** `NOT ENFORCED`나 `PERIOD`로 선언한 키는 만들지
  않습니다(`PG_FK_NOT_ENFORCED`, `PG_FK_PERIOD`).
- **무결성을 애플리케이션에서 강제하려면** **Preserve foreign keys**를 끄세요. 그러면 도구가 외래 키를
  만들지 않습니다. 그래도 Validation은 고아 행, 즉 부모 행이 없는 자식 행을 계속 검사합니다. 이 선택은
  다시 연결해도 유지됩니다.

#### CDC를 쓸 때의 MySQL cascade

CDC는 MySQL cascade가 바꾼 자식 행을 복제하지 않습니다. 그래서 타깃에 고아가 되거나 값이 오래된 자식 행이
남을 수 있습니다(`FK_CASCADE_CDC_GAP`, **Review needed**).

`ON DELETE`와 `ON UPDATE`의 `CASCADE`, `SET NULL`, `SET DEFAULT`가 여기에 해당합니다. MySQL은 이 동작을 엔진
내부에서 수행하고, 자식 행의 변경을 바이너리 로그에 남기지 않습니다. 다음 중 하나를 하세요.

- 이 동작 대신 자식 행을 바꾸는 SQL 문을 명시적으로 실행합니다.
- 최종 비교 전에 소스 쓰기를 멈춥니다.

#### Cut over를 보류시키는 키

MySQL 소스에서 CDC를 쓰면 **I've cut over to DSQL**은 다음 키가 검증될 때까지 기다립니다. 이 검사 없이 cut
over하기로 직접 선택할 수도 있습니다([§10.4](10-cut-over.md#외래-키-적용하기)).

- 위에서 설명한 cascade 동작이 있는 키.
- MySQL이 Aurora DSQL보다 느슨하게 비교하는 텍스트 컬럼의 키. 대소문자 무시 collation이거나, 뒤쪽 공백을
  무시하는 PAD SPACE collation인 컬럼입니다. `VARCHAR`의 `utf8mb4_bin`이 그 예입니다.

### 검토, 편집, 적용

DDL을 생성하면 화면에 다음이 나옵니다.

- **객체마다**: 객체를 열면 소스 DDL과 Aurora DSQL DDL이 나란히 나오고 바뀐 부분이 강조됩니다.
  **Conversion warnings**와 **Recommendations**도 함께 나옵니다.
- **긴 목록**: 테이블과 뷰는 한 페이지에 50개씩 나옵니다. **Expand all on this page**는 그 페이지의
  객체를 모두 엽니다. 객체를 찾으려면 필터에 이름이나 상태를 입력하세요. 예를 들어 *Review needed*나
  *failed*를 입력합니다. 필터를 써도 적용되는 객체는 달라지지 않습니다.
- **Export report:** **HTML** / **JSON**: **Expand all** 옆에 있으며,
  [변환 리포트](#변환-리포트-다운로드)를 내려받습니다.

CDC가 타깃으로 스트리밍하는 동안에는 적용할 수 없습니다([최종 상태](#최종-상태)).

**타깃 DDL을 편집하려면**

1. 객체에서 **Edit**를 선택하고 타깃 DDL을 바꾸세요. 예를 들어 `TINYINT(1)` 컬럼은 `boolean`이 됩니다. 이
   컬럼에 0과 1 이외의 숫자가 있다면 `smallint`로 바꾸세요.
2. **Done**을 선택하세요. 편집 내용을 버리려면 **Reset to generated**를 선택하세요.

AI 어시스트를 켰다면 AI DBA가 변경 초안을 작성해 줄 수 있습니다([§2.5](#25-ai-어시스트-선택)).

**생성된 모든 객체를 적용하려면**

1. **Apply generated DDL to target** 카드의 **When an object already exists on the target**에서 처리 방법을
   고르세요.
   - **Skip if the object already exists**(기본값)는 객체를 그대로 둡니다.
   - **Replace existing objects (destructive)** 옵션은 객체를 삭제하고 다시 만듭니다.
2. **Apply all N generated objects to target**을 선택하세요.
3. 교체를 골랐다면 삭제할 객체 목록을 읽은 뒤 **Confirm replace**를 선택하세요.
4. **Apply results**를 읽으세요. 적용이 진행되는 동안 객체마다 생성됨, 건너뜀, 실패 중 하나로 나옵니다.
   결과가 50개를 넘으면 실패한 객체가 먼저 나옵니다. 실패한 객체의 DDL을 고친 뒤 **Retry failed (N)** 버튼을
   선택하세요.

**객체 하나만 적용하려면** 그 객체에서 **Apply to target**을 선택하세요. 객체가 이미 있으면 도구가
**Replace**, **Skip**, **Cancel** 중 하나를 묻습니다. DDL을 바꾼 테이블을 다시 적용하려면 **Replace**를
쓰세요.

> [!WARNING]
> Replace는 테이블의 행을 삭제합니다. 교체하는 테이블과 뷰의 트리거도 함께 삭제합니다.

확인 창에는 삭제될 트리거와 각각의 `CREATE TRIGGER`가 나오므로 복사해 둘 수 있습니다. 이 SQL 문은 데이터
적재가 끝난 뒤에 실행하세요. CDC 마이그레이션이라면 최종 드레인 후 cut over 시점에 실행합니다.

**v0.1.570 이하 버전이 이름에 대문자가 있는 뷰를 만들었다면** 같은 뷰의 소문자 사본도 있을 수 있습니다.
예를 들어 `shop."V_Orders"` 옆에 `shop.v_orders`가 있습니다. Replace는 이 사본을 삭제하고 다시 만들지
않습니다. 나열된 트리거 중 사본의 트리거는 `ON` 뒤에 뷰의 원래 이름을 쓰세요.

### 변환 리포트 다운로드

**Generate DDL for selected** 후에는 변환이 생성된 각 테이블과 뷰를 어떻게 처리하는지 담은 리포트를
내려받을 수 있습니다. 리포트에는 DDL 편집 내용과 선택한 기본 키 전략이 반영됩니다.

**Generated DDL** 행의 **Export report:** 옆에서 고르세요. **HTML**은 읽고 공유하기 위한 것이고, **JSON**은
도구에서 쓰기 위한 것입니다. 적용이 실행되는 동안에는 버튼을 쓸 수 없습니다.

리포트에는 다음이 들어 있습니다.

- **테이블마다:** 소스 이름과 타깃 이름, DDL, **Conversion warnings**, **Recommendations**. 테이블을 만들지
  않는다면 그 이유도 나옵니다.
- **기본 키:** 값이 생성되는 방식과, 그 전략을 직접 골랐는지 여부.
- **컬럼:** 소스와 타깃의 타입, NULL 허용 여부, 기본값, 그리고 기본값이 빠진 이유. 생성 컬럼이 생성
  컬럼으로 남는지, 어떤 collation이 비교 방식을 바꾸는지도 나옵니다. MySQL의
  `ON UPDATE CURRENT_TIMESTAMP`는 옮기지 않는 것으로 나옵니다.
- **인덱스:** 각 인덱스와, 만들지 않는 인덱스의 이유.
- **외래 키:** 각 키와 그 동작, 적재 후 추가하는지 여부, 만들지 않는 키의 이유.
- 소스의 **CHECK 제약 조건**.
- **뷰:** 생성된 각 뷰.
- **마이그레이션되지 않는 객체(소스 전체):** 트리거, 루틴, 이벤트. PostgreSQL에서는 확장, 독립 시퀀스, 행
  수준 보안, 데이터베이스 collation도 포함합니다.
- **Data Migration에서 제외한 컬럼**([13장](13-excluding-tables-and-columns.md)): 생성된 테이블은 내보내는
  시점의 상태로 나열하고, 다른 테이블은 개수만 보여 줍니다.

리포트의 헤더는 적용이 어디까지 진행됐는지 알려 줍니다.

| 헤더 | 의미 |
|---|---|
| **Not applied yet** (`NOT_APPLIED`) | 리포트는 Apply가 실행할 DDL을 보여 줍니다. |
| **Applied in this session** (`APPLIED`) | 객체마다 생성됨, 건너뜀, 실패 중 하나의 결과가 나옵니다. **changed since applied**는 적용한 뒤 DDL이 바뀌었다는 뜻입니다. |
| **Applied before the app restarted** (`APPLIED_BEFORE_RESTART`) | 이 단계는 적용됐지만, 객체별 결과는 앱을 재시작하면 남지 않습니다. |
| **Schema Conversion was skipped** (`STEP_SKIPPED`) | **Skip conversion & continue to Data Migration**을 선택했습니다. 리포트는 도구가 적용했을 DDL을 보여 줍니다. |

**건너뜀**(skipped)은 Apply가 바꾸지 않은 객체입니다. 리포트가 그 이유를 알려 줍니다.
- 타깃에 이미 있었습니다. 리포트는 그 객체가 아니라 도구의 DDL을 설명합니다.
- Apply가 DDL을 실행하지 않았습니다. 도구가 만들지 않는 테이블이거나, 확인하지 않은 Replace입니다.

**적용하기 전에도** 이미 있는 객체에 대해서는 도구의 DDL을 설명합니다. **Skip if the object already
exists**를 고른 상태에서 모든 객체를 적용하면 그 객체는 그대로 남습니다. 그 객체의 DDL을 편집했다면, 객체의
**Apply to target**이 확인을 받은 뒤 교체합니다.

**JSON의 최상위 키**는 다음과 같습니다.

- 리포트에 관한 키: `format`, `format_version`, `metadata`, `source`, `target`, `options`, `apply`,
  `scope`, `summary`.
- 객체에 관한 키: `tables`, `views`, `additional_views`, `not_migrated`, `column_exclusions`.
  `additional_views`는 편집한 DDL이 만드는 뷰입니다.
- 없는 키는 null, false 또는 빈 값을 뜻합니다. `exists_on_target`만 예외로, 이 키가 없으면 도구가 알 수
  없다는 뜻입니다.

리포트는 AI 출력, 자격증명, 행 데이터를 담지 않습니다. 파일 이름은
`schema_conversion_report_<database>_<YYYYMMDD-HHMMSS>.html`(또는 `.json`)입니다. 소스 데이터베이스(또는
호스트) 이름과 내보낸 시각(UTC)으로 만듭니다.

### 최종 상태

Schema Conversion이 끝나면 타깃 스키마가 고정됩니다. Full Load가 이 스키마에 쓰고, CDC가 행 변경을 여기로
스트리밍합니다. 이후 소스에서 일어난 스키마 변경은 CDC가 옮기지 **않습니다**.

- **CDC가 실행되는 동안 소스 스키마가 바뀌면** 같은 변경을 Aurora DSQL에 직접 적용하세요. CDC가 스트리밍하는
  동안에는 Apply와 **Replace**가 차단되므로, 여기서 다시 적용할 수 없습니다. 어느 브라우저에서 시작했든 Full
  Load가 그 테이블에 쓰는 동안에도 **Replace**가 차단됩니다.
- **타입이나 키를 바꾸려면** CDC를 멈추고 여기서 **Replace**를 실행한 뒤, 그 테이블을 **Drop & reload**로
  다시 적재하세요([§4.2](04-cdc-and-dsql-constraints.md#42-cdc는-스키마가-아니라-데이터를-복제--중요)).

### 애플리케이션 쿼리 확인

Schema Conversion은 스키마를 변환할 뿐, 애플리케이션이 보내는 SQL은 변환하지 않습니다. 소스의 쿼리를
변환하거나 타깃에서 읽기 전용으로 테스트하려면 사이드바의
**Query Converter**를 쓰세요([9장](09-query-validation.md)). AI 어시스트를 켰다면 쿼리 튜닝도 할 수 있습니다.

어느 엔진이든 `SELECT … FOR UPDATE` 문은 확인하세요. Aurora DSQL은 낙관적 동시성 제어를 쓰므로 다르게
동작합니다.

## 2.3 타입 매핑 (참조)

Schema Conversion이 소스 컬럼 타입마다 어떤 타입을 쓰는지 보여 주는 표입니다. 소스 엔진에 맞는 절을
보세요: [MySQL](#mysql--aurora-dsql) 또는 [PostgreSQL](#postgresql--aurora-dsql).

**분류** 열은 내보낸 리포트의 값입니다. AUTO는 **Automatic**, MANUAL은 **Review needed**, UNSUPPORTED는
**Unsupported**입니다([§2.1](#모든-객체가-하나의-분류를-받음)). 그 뒤에 항목의 규칙 ID가 나옵니다.

키, 인덱스, 컬럼, 값 크기의 한도는
[§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)을 참고하세요.

### MySQL → Aurora DSQL

Full Load와 CDC는 값을 같은 방식으로 저장하며, CDC는 모든 MySQL 타입을 옮깁니다.

**값이 새 타입에 맞지 않으면** Full Load는 그 테이블을 실패로 처리합니다. CDC는 그 행을 *dead letter*로
보냅니다. 즉, 그 변경을 따로 빼 두고 타깃에는 쓰지 않습니다. `2`가 들어 있는 `TINYINT(1)`이나 음수 `TIME`이
그 예입니다.

MySQL의 표시 폭(`INT(11)`)과 `ZEROFILL`은 MySQL이 숫자를 출력하는 방식만 바꾸므로 제거합니다.

#### 정수

<!-- type-map: mysql -->
| MySQL 타입 | Aurora DSQL 타입 | 분류 | 알아 둘 점 |
|---|---|---|---|
| `TINYINT`, `TINYINT UNSIGNED` | `smallint` | AUTO | PostgreSQL에는 1바이트 정수가 없습니다. |
| `TINYINT(1)` (`BOOL`, `BOOLEAN`) | `boolean` | MANUAL `TINYINT_BOOLEAN` | `0`과 `1`은 `false`와 `true`가 됩니다. 그 밖의 값은 거부됩니다. **Server-generated (IDENTITY)** 키이거나 그 키를 참조하는 컬럼은 대신 `bigint`가 되고 숫자를 그대로 유지합니다. `TINYINT(1) UNSIGNED`는 일반 `smallint`입니다. |
| `SMALLINT` | `smallint` | AUTO | |
| `SMALLINT UNSIGNED`, `MEDIUMINT`, `MEDIUMINT UNSIGNED`, `INT` (`INTEGER`) | `integer` | AUTO | 필요하면 더 넓은 타입을 쓰므로 모든 값이 들어갑니다. |
| `INT UNSIGNED`, `BIGINT` | `bigint` | AUTO | |
| `BIGINT UNSIGNED` | `numeric(20,0)` | AUTO | 18,446,744,073,709,551,615까지 모든 값을 담습니다. |
| `BIT(n)` | `smallint`, `integer`, `bigint`, `numeric(20,0)` 중 하나 | MANUAL `BIT_TYPE` | 모든 값을 담는 가장 작은 타입입니다. 아래 *비트 컬럼*을 참고하세요. |

**다른 숫자가 들어 있는 `TINYINT(1)` 컬럼.** 적용하기 전에 컬럼 타입을 `smallint`로 바꾸세요. 그러면
`WHERE flag`처럼 이 컬럼을 조건으로 쓰는 쿼리는 `flag <> 0`으로 바꿔야 합니다. Query Converter가 이 부분을
대신 고쳐 줍니다.

**비트 컬럼.** 타깃은 비트가 나타내는 숫자를 저장합니다. `b'101'`은 `5`입니다. 비트 연산자나 `b'…'`
리터럴을 쓰는 쿼리는 [Query Converter](09-query-validation.md#mysql-비트-연산자와-리터럴)로 변환하세요. 타입은
길이에 따라 정해집니다. `BIT(15)`까지 `smallint`, `BIT(31)`까지 `integer`, `BIT(63)`까지 `bigint`,
`BIT(64)`는 `numeric(20,0)`입니다. 애플리케이션이 `BIT(1)` 컬럼을 플래그로
쓴다면, 적용하기 전에 타입을 `boolean`으로 바꿀 수 있습니다.

**자동 증가 키.**

- 기본 키 전체를 이루는 `AUTO_INCREMENT` 컬럼은 `bigint GENERATED BY DEFAULT AS IDENTITY`가 됩니다. Aurora
  DSQL이 값을 계속 생성합니다.
- 복합 키에 속한 컬럼은 타입을 유지하고, 아무것도 값을 생성하지 않습니다. 애플리케이션이 값을 지정해야
  합니다.
- `BIGINT UNSIGNED` 키는 `numeric(20,0)`이 되며, 마찬가지로 값이 생성되지 않습니다. 대신
  **Server-generated (IDENTITY)** 전략을 고를 수 있습니다. 그러면 키와 그 키를 참조하는 컬럼이 `bigint`가
  되고, 키가 9,223,372,036,854,775,807보다 큰 행은 적재되지 않습니다.

[기본 키 전략 선택](#기본-키-전략-선택)을 참고하세요.

#### 고정소수점과 부동소수점

<!-- type-map: mysql -->
| MySQL 타입 | Aurora DSQL 타입 | 분류 | 알아 둘 점 |
|---|---|---|---|
| `DECIMAL(p,s)`, `DECIMAL(p,s) UNSIGNED` (`NUMERIC`, `DEC`, `FIXED`) | `numeric(p,s)` | AUTO | 정밀도와 스케일이 유지됩니다. `UNSIGNED`는 제거되므로 타깃은 음수도 받아들입니다. |
| `FLOAT`, `FLOAT(M,D)`, `FLOAT UNSIGNED` | `real` | AUTO | 값은 정확히 복사됩니다. `(M,D)`와 `UNSIGNED`는 제거됩니다. 그래서 새 값은 소수 `D`자리로 반올림되지 않으며, 음수도 받아들입니다. |
| `DOUBLE`, `DOUBLE(M,D)`, `DOUBLE UNSIGNED` (`REAL`, `DOUBLE PRECISION`) | `double precision` | AUTO | `FLOAT`과 같습니다. |

**`numeric`으로 바꾼 `FLOAT`.** 여덟 자리 이상인 수는 끝자리가 바뀔 수 있습니다. 예를 들어 `123456792`는
`123456790`으로 저장됩니다. 정확한 수를 유지하려면 컬럼을 `double precision`으로 바꾸세요.

#### 날짜와 시간

<!-- type-map: mysql -->
| MySQL 타입 | Aurora DSQL 타입 | 분류 | 알아 둘 점 |
|---|---|---|---|
| `DATE` | `date` | AUTO | 아래 *0 날짜와 잘못된 날짜*를 참고하세요. |
| `DATETIME`, `DATETIME(fsp)` | `timestamp` | AUTO | 날짜와 시각이 그대로입니다. 시간대를 적용하지 않습니다. 소수 초는 유지됩니다. |
| `TIMESTAMP`, `TIMESTAMP(fsp)` | `timestamptz` | AUTO | 같은 시점을 UTC로 담습니다. 소수 초는 유지됩니다. |
| `TIME`, `TIME(fsp)` | `time` | MANUAL `TIME_TYPE` | Aurora DSQL의 `time`은 하루 중의 시각입니다. `00:00:00`보다 작거나 `24:00:00`보다 큰 값은 거부됩니다. |
| `YEAR` | `smallint` | MANUAL `YEAR_TYPE` | 연도 숫자(`2024`)로 저장됩니다. `0000`은 `0`으로 저장됩니다. |

**0 날짜와 잘못된 날짜.** `0000-00-00`과 `2024-02-30`에 해당하는 값은 Aurora DSQL에 없습니다. `DATE`,
`DATETIME`, `TIMESTAMP`가 모두 해당합니다. 소스가 이런 날짜를 담을 수 있다면, Full Load와 CDC가 대신 무엇을
쓰는지 `ZERO_DATES` 항목이 알려 줍니다.

**기간을 담는 `TIME` 컬럼.** MySQL `TIME`은 `-838:59:59`부터 `838:59:59`까지 담을 수 있습니다. 컬럼이 기간을
담는다면 적재하기 전에 타입을 `interval`로 바꾸세요. 키나 인덱스가 그 컬럼을 쓴다면 대신 `text`로 바꾸세요.

#### 문자열, 바이너리, 구조화

<!-- type-map: mysql -->
| MySQL 타입 | Aurora DSQL 타입 | 분류 | 알아 둘 점 |
|---|---|---|---|
| `CHAR(n)` | `char(n)` | AUTO | |
| `VARCHAR(n)` | `varchar(n)` | AUTO | |
| `TINYTEXT`, `TEXT` | `text` | AUTO | |
| `MEDIUMTEXT`, `LONGTEXT` | `text` | MANUAL `OVERSIZED_LOB` | 압축된 크기로 1 MiB를 넘는 값은 저장할 수 없습니다. |
| `BINARY(n)`, `VARBINARY(n)`, `TINYBLOB`, `BLOB` | `bytea` | AUTO | 바이트가 정확히 복사됩니다. |
| `MEDIUMBLOB`, `LONGBLOB` | `bytea` | MANUAL `OVERSIZED_LOB` | 1 MiB를 넘는 값은 저장할 수 없습니다. Aurora DSQL은 `bytea`를 압축하지 않습니다. |
| `ENUM('a','b',…)` | `text`, 값을 제한하는 CHECK 포함 | MANUAL `ENUM_SET_TYPE` | CHECK가 허용 값을 유지합니다. 정렬과 비교는 선언 순서가 아니라 알파벳순이 됩니다. MySQL의 빈 문자열 오류 값(`''`)은 거부됩니다. |
| `SET('a','b',…)` | `text` | MANUAL `ENUM_SET_TYPE` | 멤버를 쉼표로 이어(`'a,b'`) 저장합니다. CHECK가 없으므로 허용 값이 더 이상 강제되지 않습니다. |
| `JSON` | `json` | MANUAL `OVERSIZED_LOB` | 같은 JSON 텍스트입니다. 압축된 크기로 1 MiB를 넘는 문서는 저장할 수 없습니다. |

**초대형 값.** 1 MiB 한도를 넘는 값이 있는 행을 Full Load는 *격리(quarantine)* 처리합니다. 즉, 그 행을 적재에서
빼고 보고합니다. CDC는 그 행을 dead letter로 보냅니다. Data Migration의 사전 점검이 적재 전에 이런 값을 찾아
줍니다.

**대소문자 무시 collation.** 모든 값은 정확히 마이그레이션되지만, Aurora DSQL은 텍스트를 비교할 때
대소문자를 구분합니다. 예를 들어 `bob`이 있을 때 `Bob`을 거부하던 `UNIQUE` 컬럼이 이제 둘 다 받아들입니다.

대부분의 MySQL 텍스트 컬럼이 이런 collation을 씁니다. MySQL 8의 기본값도 `utf8mb4_0900_ai_ci`입니다.
Evaluation은 이런 테이블을 MANUAL로 분류합니다. `_bin`이나 `_cs` collation은 이미 대소문자를 구분하므로
표시하지 않습니다.

이 항목(`CI_COLLATION`)이 있으면 다음의 결과가 달라질 수 있습니다.
- `=`, `LIKE`, `ORDER BY`, `UNIQUE`.
- `REGEXP`, `RLIKE`, `REGEXP_REPLACE`, 그리고 일치 유형을 주지 않은 `REGEXP_LIKE`.

#### 기타

<!-- type-map: mysql -->
| MySQL 타입 | Aurora DSQL 타입 | 분류 | 알아 둘 점 |
|---|---|---|---|
| `GEOMETRY`, `POINT`, `LINESTRING`, `POLYGON`, `MULTIPOINT`, `MULTILINESTRING`, `MULTIPOLYGON`, `GEOMETRYCOLLECTION` | `bytea` | MANUAL `SPATIAL_TYPE` | SRID 없이 WKB 바이트로 유지됩니다. 공간 함수와 `SPATIAL` 인덱스는 쓸 수 없습니다. |

**Aurora DSQL이 인덱싱할 수 없는 컬럼.** `bytea` 컬럼과 `interval` 컬럼은 기본 키나 인덱스에 넣을 수
없습니다(`BYTEA_KEY`). `BINARY`, `VARBINARY`, `BLOB`, 공간 컬럼은 `bytea`가 됩니다.

- 이런 컬럼이 **기본 키**에 있으면 테이블이 UNSUPPORTED가 됩니다.
- 이런 컬럼의 **인덱스**는 만들지 않습니다.

컬럼이 16바이트 값을 담는 `BINARY(16)`이나 `VARBINARY(16)`이라면 `uuid`로 바꾸세요.

**바이너리 UUID를 `uuid`로 저장하려면** Schema Conversion에서 컬럼의 타입을 바꾸세요. 이 컬럼을 참조하는
컬럼도 모두 바꾸세요.

- **인덱스.** 도구가 만들지 않은 인덱스는 변환 노트에 나오는 문을 추가하세요.
- **기본값.** `UUID_TO_BIN(UUID())` 대신 `DEFAULT gen_random_uuid()`를 쓰세요.
- **바이트 순서.** 바이트의 순서는 그대로입니다. 그래서 `UUID_TO_BIN(x, 1)`이 저장한 값은 `x`와 다른
  UUID로 읽힙니다.
- **다른 길이.** 16바이트가 아닌 값은 거부됩니다.

### PostgreSQL → Aurora DSQL

대부분의 타입은 그대로 유지됩니다. Aurora DSQL에 없는 타입은 다음 두 방식 중 하나로 처리합니다.

- **MANUAL**: 같은 데이터를 담는 타입으로 바꿉니다. 애플리케이션이 새 타입에 맞춰야 합니다.
- **UNSUPPORTED**: 대체할 타입이 없어 컬럼을 그대로 둡니다. 적용하기 전에 Schema Conversion에서 타입을
  바꾸세요.

**CDC 열.** CDC로 복제할 때만 보면 됩니다. Full Load는 변환된 컬럼의 모든 값을 옮기며, 이 열은 CDC가 그와
다르게 동작하는 곳을 알려 줍니다. Evaluation은 이런 컬럼을 `CDC_UNCARRYABLE_COLUMN`으로 보고합니다.

| CDC | 어떻게 되는가 |
|---|---|
| — | CDC가 Full Load와 똑같이 옮깁니다. |
| *NULL로 도착* | CDC가 컬럼의 값을 받지 못합니다. insert는 NULL이나 컬럼의 기본값을 씁니다. update는 이전 값을 그대로 둡니다. 컬럼이 기본값 없는 `NOT NULL`이면 이런 변경은 실패합니다. |
| *dead letter로 보냄* | 이 컬럼을 설정하는 변경은 모두 따로 빼 두며 타깃에 도달하지 않습니다. |

검증 방법 중 CHECKSUM만 *NULL로 도착*의 차이를 찾아냅니다. 우회 방법은
[4장](04-cdc-and-dsql-constraints.md)과 [§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)를 참고하세요.

#### 정수

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `smallint`, `integer`, `bigint` (`int2`, `int4`, `int8`) | `smallint`, `integer`, `bigint` | AUTO | — | 같은 타입입니다. |

**serial 컬럼과 identity 컬럼.** `smallserial`, `serial`, `bigserial`, 그리고 identity 컬럼입니다.

- **기본 키 전체를 이루면** 컬럼은 `bigint GENERATED BY DEFAULT AS IDENTITY`가 됩니다. Aurora DSQL이 값을
  계속 생성합니다([기본 키 전략 선택](#기본-키-전략-선택)).
- **복합 키에 속하거나 키가 아닌 컬럼이면** 시퀀스를 옮기지 않습니다. 애플리케이션이 값을 지정해야 합니다.
  키가 아닌 컬럼은 Evaluation이 알려 줍니다(`NON_KEY_SEQUENCE`).

#### 고정소수점과 부동소수점

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `numeric(p,s)` (`decimal(p,s)`) | `numeric(p,s)` | AUTO | — | 정밀도 1000까지, 정밀도와 스케일이 유지됩니다. |
| `numeric` (`decimal`), 정밀도 없음 | `numeric` | MANUAL `PG_UNCONSTRAINED_NUMERIC` | — | Aurora DSQL은 `numeric(18,6)`으로 저장합니다. 아래 *정밀도 없는 숫자*를 참고하세요. |
| `real`, `double precision` (`float4`, `float8`) | `real`, `double precision` | AUTO | — | 같은 타입입니다. |
| `money` | `numeric(23,4)` | MANUAL `PG_UNSUPPORTED_TYPE` | — | 금액이 정확히 유지됩니다. 통화 형식 지정과 `money` 연산은 애플리케이션으로 옮겨야 합니다. CDC를 쓰면 소스의 `lc_monetary` 설정에 따라 CDC가 멈출 수 있습니다. [`money` 값](06-limitations.md#money-값)을 참고하세요. |

**정밀도 없는 숫자.** `numeric(18,6)`은 소수 6자리를 넘는 값을 반올림합니다. 정수부가 12자리를 넘는 값은
들어가지 않습니다. 컬럼에 이런 값이 있다면 적용하기 전에 `numeric(p,s)`를 명시하세요.

#### 날짜와 시간

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `date`, `time without time zone`, `timestamp without time zone`, `timestamp with time zone` (`time`, `timestamp`, `timestamptz`) | `date`, `time`, `timestamp`, `timestamptz` | AUTO | — | 타입과 정밀도가 같습니다. |
| `time with time zone` (`timetz`) | `timetz` | AUTO | — | 기본 키나 인덱스에 넣을 수 없습니다(`PG_UNINDEXABLE_COLUMN`). CDC를 쓴다면 아래 *`timetz` 값*을 참고하세요. |
| `interval`, 필드나 정밀도 유무와 관계없음 (`interval day to second`, `interval(3)`) | `interval` | AUTO | — | 필드는 유지됩니다. 정밀도는 선언에서만 빠지고 값은 그대로입니다. 기본 키나 인덱스에 넣을 수 없습니다(`PG_UNINDEXABLE_COLUMN`). |

**`24:00:00+00`인 `timetz` 값.** Full Load는 이 값을 그대로 복사하지만, CDC는 `00:00:00+00`으로 씁니다.
Validation은 두 값을 같다고 보므로 이 차이를 보고하지 않습니다. CDC가 모든 변경을 적용한 뒤, cut over 전에
Aurora DSQL에서 이런 행을 업데이트하세요.

#### 문자열, 바이너리, 구조화

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `character varying(n)`, `character(n)`, `text` (`varchar(n)`, `char(n)`) | `varchar(n)`, `char(n)`, `text` | AUTO | — | 같은 타입입니다. `text` 컬럼은 Evaluation이 크기 확인을 권장합니다(`OVERSIZED_LOB`). |
| `character varying` (`varchar`), 길이 없음 | `text` | AUTO | — | PostgreSQL은 둘을 똑같이 다루며, `text`가 더 긴 값을 담습니다. Evaluation이 크기 확인을 권장합니다(`OVERSIZED_LOB`). |
| `character varying(n)`에서 n이 65535 초과, `character(n)`에서 n이 4096 초과 | `text` | MANUAL `PG_CHARACTER_LENGTH` | — | Aurora DSQL은 이런 선언 길이를 거부합니다. 애플리케이션이 길이 제한에 의존한다면 `CHECK (length(col) <= n)`을 추가하세요. |
| `bytea` | `bytea` | MANUAL `OVERSIZED_LOB` | — | 바이트가 정확히 복사됩니다. 1 MiB를 넘는 값은 저장할 수 없으며, Aurora DSQL은 `bytea`를 압축하지 않습니다. 기본 키나 인덱스에 넣을 수 없습니다(`BYTEA_KEY`). |
| `boolean`, `uuid` (`bool`) | `boolean`, `uuid` | AUTO | — | 같은 타입입니다. |
| `json`, `jsonb` | `json`, `jsonb` | MANUAL `OVERSIZED_LOB` | — | 압축된 크기로 1 MiB를 넘는 문서는 저장할 수 없습니다. 기본 키나 인덱스에 넣을 수 없습니다(`PG_UNINDEXABLE_COLUMN`). |
| `xml` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | 문서 텍스트는 유지됩니다. `xpath()` 같은 XML 함수는 더 이상 쓸 수 없습니다. |

**값의 크기.** Aurora DSQL에서 값 하나의 최대 크기는 `varchar`가 65,535바이트, `char`가 4,096바이트,
`text`가 1 MiB입니다.

**길이 없는 `varchar`를 반환하는 함수.** 컬럼이 이제 `text`입니다. 이 컬럼을 `RETURN QUERY`로 읽어
`varchar`로 반환하는 PL/pgSQL 함수에는 `::varchar` 캐스트가 필요합니다.

#### 사용자 정의 타입

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| 사용자 정의 enum (`CREATE TYPE … AS ENUM`) | `text`, 값을 제한하는 CHECK 포함 | MANUAL `PG_UNSUPPORTED_TYPE` | — | CHECK가 허용 값을 유지하고, 기본값은 텍스트로 유지됩니다. 정렬은 enum의 순서가 아니라 알파벳순이 됩니다. |
| 복합(composite) 타입 (`CREATE TYPE … AS (…)`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL로 도착 | 컬럼을 `text`로 바꾸세요. 그러면 Full Load가 `(1,abc)` 같은 값의 텍스트 형태를 복사합니다. |
| 도메인 (`CREATE DOMAIN`) | 소스와 같음 | MANUAL `PG_UNSUPPORTED_TYPE` | — | 도구는 도메인을 만들지 않습니다. 도메인을 직접 만들거나, 컬럼을 기본 타입으로 바꾸세요. [도메인](#도메인)을 참고하세요. 크기 확인(`OVERSIZED_LOB`)은 기본 타입을 따릅니다. |
| Aurora DSQL에 없는 타입의 도메인 (`CREATE DOMAIN … AS money`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | 컬럼의 타입을 바꾸세요. 예를 들어 `money`의 도메인이면 `numeric(23,4)`로, 그 밖에는 `text`로 바꿉니다. [도메인](#도메인)을 참고하세요. |

##### 도메인

**도메인을 유지하려면** 적용하기 전에 Aurora DSQL에 만드세요.

1. 소스에서 `\dD+`로 도메인의 정의를 복사하세요.
2. 도메인의 스키마가 아직 Aurora DSQL에 없다면 `CREATE SCHEMA IF NOT EXISTS`를 실행하세요.
3. 도메인을 만드세요.

**대신 기본 타입을 쓰려면** Schema Conversion에서 컬럼을 그 타입으로 바꾸고 도메인의 CHECK를 추가하세요.

다음 경우에는 더 주의하세요.

- **다른 도메인을 기반으로 한 도메인**은 최종적으로 기반이 되는 타입에 따라 분류됩니다. 안쪽 도메인부터
  차례로 만들거나, 컬럼을 그 최종 타입으로 바꾸고 모든 도메인의 CHECK를 다시 추가하세요.
- **길이 없는 `character varying`의 도메인**은 `text`를 기반으로 만드세요. Aurora DSQL에서 `varchar` 값은
  최대 65,535바이트, `text` 값은 1 MiB입니다.
- **65535보다 긴 `varchar(n)`이나 4096보다 긴 `char(n)`의 도메인**은 Aurora DSQL이 거부하므로
  UNSUPPORTED입니다. 컬럼을 `text`로 바꾸세요.
- **크기.** 적용한 뒤 Data Migration의 크기 확인은 Aurora DSQL에 있는 도메인의 타입에 맞는 한도를 씁니다.
- **CDC**는 컬럼을 기본 타입으로 다룹니다. `cube`처럼 *NULL로 도착*으로 표시된 타입의 도메인도 NULL로
  도착합니다.
- **CDC와 안쪽 도메인의 `NOT NULL`.** 다른 도메인을 기반으로 한 도메인을 유지할 때 해당합니다. Evaluation은
  안쪽 도메인에 선언된 `NOT NULL`을 보지 못합니다. Data Migration의 CDC 검사(*Every column's type can be
  carried by CDC*)는 적용한 DDL을 읽으므로 이를 봅니다.

#### 범위와 기하

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `int4range`, `int8range`, `numrange`, `tsrange`, `tstzrange`, `daterange` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | 텍스트 형태(`[1,5)`)로 유지됩니다. range 연산자(`@>`, `&&`)와 함수(`lower()`, `upper()`)는 더 이상 쓸 수 없습니다. |
| `int4multirange`, `int8multirange`, `nummultirange`, `tsmultirange`, `tstzmultirange`, `datemultirange` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL로 도착 | range와 같습니다(텍스트 형태 `{[1,3),[5,7)}`). |
| 사용자 정의 range (`CREATE TYPE … AS RANGE`) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL로 도착 | 컬럼을 `text`로 바꾸세요. |
| `point` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | 텍스트 형태(`(1,2)`)로 유지됩니다. 기하 연산자는 더 이상 쓸 수 없습니다. |
| `line`, `lseg`, `box`, `path`, `polygon`, `circle` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL로 도착 | `point`와 같습니다. |

#### 네트워크 주소, 비트 문자열, 전문 검색

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `inet`, `cidr`, `macaddr`, `macaddr8` | `inet`, `cidr`, `macaddr`, `macaddr8` | AUTO | — | 같은 타입이며 연산자, 함수, 인덱스도 그대로 쓸 수 있습니다. `inet` 키 컬럼은 `inet`으로 두세요. CDC를 쓴다면 [CDC를 쓸 때의 네트워크 주소](#cdc를-쓸-때의-네트워크-주소)를 참고하세요. |
| `bit(n)` (`bit`), `bit varying(n)` (`varbit(n)`), `bit varying` (`varbit`) | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | — | 비트 문자열(`'10101010'`)로 유지됩니다. 비트 연산자는 더 이상 쓸 수 없습니다. |
| `tsvector`, `tsquery` | `text` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL로 도착 | 전문 검색 연산자와 인덱스는 더 이상 쓸 수 없습니다. |

##### CDC를 쓸 때의 네트워크 주소

네트워크 주소 컬럼을 스트리밍하려면 0.1.592 이상 버전이 배포한 CDC 인프라가 필요합니다.

**Aurora DSQL에 `text`로 저장된 `inet` 기본 키에는 더 새로운 인프라가 필요합니다.** 0.1.602 이상 버전이
배포한 인프라여야 하고, 키의 타입이 `inet`의 도메인이면 0.1.612 이상이어야 합니다. 더 오래된 인프라에서는
update가 같은 행을 하나 더 만들고, delete는 행을 지우지 못합니다.

0.1.591 이하 버전은 `inet` 키를 `text`로 만들었습니다. 이런 키가 있으면 Start CDC가 알려 줍니다(*An inet
primary key is stored as text on Aurora DSQL*).

이런 키는 다음 중 한 방법으로 고치세요. 전체 절차는
[PostgreSQL 관련 사항](06-limitations.md#postgresql-관련-사항)에 있습니다.

- 키를 `inet`으로 해서 테이블을 다시 만듭니다([최종 상태](#최종-상태)).
- CDC 인프라를 삭제하고 다시 배포합니다.

#### 배열

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `integer[]`, `text[]`와 그 밖의 배열 | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | — | JSON 배열로 저장됩니다. `{1,2}`는 `[1, 2]`가 됩니다. 배열 연산자와 첨자는 JSON 연산자로 바꾸세요. CDC를 쓰면 일부 배열 타입은 소스에 설정을 해야 [`UPDATE`가 바꾸지 않은 큰 값](06-limitations.md#update가-바꾸지-않은-큰-값)이 유지됩니다. |
| `numeric[]` (정밀도 없음), `time with time zone[]`, `bytea[]` | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | dead letter로 보냄 | 다른 배열과 같습니다. |
| `interval[]`, `money[]`, `xml[]`, `point[]`, `bit(n)[]`, `bit varying(n)[]` | `jsonb` | MANUAL `PG_UNSUPPORTED_TYPE` | NULL로 도착 | 다른 배열과 같습니다. |

CDC 열과 아래의 CDC 설명은 `jsonb`일 때의 동작입니다. Schema Conversion에서 배열을 `text`로 바꾸면 CDC가 Full
Load와 똑같이 씁니다(CDC 플러그인 v63 이상).

- **키로 쓰는 배열.** 기본 키에 배열 컬럼이 있는 테이블은 적용에 실패합니다(`PG_UNINDEXABLE_COLUMN`). 컬럼을 `text`로 바꾸면 적용됩니다.
- **CDC에서 NULL로 도착하는 그 밖의 배열.** *NULL로 도착*으로 표시된 다른 모든 타입의 배열과, 모든 도메인의
  배열입니다. Evaluation은 도메인의 배열을 보고하지 않지만, Data Migration의 CDC 검사는 보고합니다.
- **CDC와 비트 배열.** `bit(n)[]`나 `bit varying(n)[]` 컬럼, 또는 그 도메인 컬럼에는 insert와 update 모두
  NULL을 씁니다. 컬럼의 기본값은 쓰지 않습니다. 컬럼이 `NOT NULL`이면 이런 변경은 모두 실패합니다.
- **CDC와 배열 안의 배열.** 텍스트, `uuid`, `inet` 값의 배열이면 CDC가 그 행을 dead letter로 보냅니다. 숫자나
  날짜 같은 다른 타입이면 안쪽 배열이 null로 도착합니다.

#### 시스템 타입과 확장 타입

<!-- type-map: postgres -->
| PostgreSQL 타입 | Aurora DSQL 타입 | 분류 | CDC | 알아 둘 점 |
|---|---|---|---|---|
| `"char"`, `name`, `oid` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | PostgreSQL 시스템 타입입니다. 컬럼을 각각 `char(1)`, `varchar(63)`, `bigint`로 바꾸세요. |
| `jsonpath`, `pg_lsn`, `xid`, `regclass` (와 `regtype`, `regproc`, …) | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL로 도착 | PostgreSQL 시스템 타입입니다. 컬럼을 `text`로 바꾸세요. |
| 확장 타입: `citext`, `ltree`, PostGIS `geometry`, `geography` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | Aurora DSQL에는 확장이 없습니다. 컬럼을 `text`로 바꾸면 Full Load가 값의 텍스트 형태를 복사합니다. 이때 `citext` 컬럼의 비교는 대소문자를 구분하게 됩니다. CDC를 쓰면 `geometry`와 `geography`는 소스에 설정을 해야 [`UPDATE`가 바꾸지 않은 큰 값](06-limitations.md#update가-바꾸지-않은-큰-값)이 유지됩니다. |
| 확장 타입: `hstore` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | — | 컬럼을 `text`로 바꾸세요. 값의 텍스트 형태(`"color"=>"red"`)가 유지됩니다. 또는 `jsonb`로 바꾸면 값이 JSON(`{"color": "red"}`)으로 저장됩니다. |
| 확장 타입: pgvector `vector`, `halfvec`, `sparsevec`, 그리고 `cube` | — | UNSUPPORTED `PG_UNSUPPORTED_TYPE` | NULL로 도착 | 컬럼을 `jsonb`나 `text`로 바꾸세요(`sparsevec`은 `text`). 어떤 타입을 골라도 CDC는 이 컬럼을 옮기지 못합니다. |

#### Collation과 인덱싱할 수 없는 컬럼

**Collation.** 모든 값은 정확히 마이그레이션되지만, Aurora DSQL은 텍스트를 `C` collation으로만 비교합니다.
그래서 옮긴 뒤에는 텍스트의 정렬과 비교 결과가 달라질 수 있습니다. Evaluation은 다음을 보고합니다.

- 다른 collation을 쓰는 컬럼(`PG_COLLATION_DROPPED`).
- 기본 collation이 `C`가 아닌 데이터베이스(`PG_DATABASE_COLLATION`).

**Aurora DSQL이 인덱싱할 수 없는 컬럼.** `bytea`, `json`, `jsonb`, `interval`, `time with time zone` 컬럼과 이
타입들의 도메인, 그리고 배열입니다(`BYTEA_KEY`, `PG_UNINDEXABLE_COLUMN`).

- 이런 컬럼이 **기본 키**에 있으면 테이블 적용이 실패합니다.
- 이런 컬럼의 **인덱스**는 만들지 않습니다.

## 2.4 Evaluation 항목 참조

리포트에 나온 규칙 ID로 항목을 찾아보세요. 표에는 자주 만나는 항목을 실었습니다. 화면에는 관련된 객체와
값, 그리고 전체 조언도 나옵니다.

각 엔진의 표는 항목이 어떤 영향을 주는지에 따라 나뉩니다.

| 그룹 | 리포트의 분류 |
|---|---|
| 마이그레이션을 가로막음 | **Unsupported** |
| 데이터를 바꾸거나 거부함 | **Review needed** |
| Cut over 전에 애플리케이션 변경이 필요함 | **Review needed** |

다음 항목은 다른 곳에 있습니다.

- **Recommended** 노트와 불완전한 리포트에 관한 항목은
  [조언, 그리고 불완전한 리포트](#조언-그리고-불완전한-리포트)에 있습니다.
- `SOURCE_TIME_ZONE`, `SQL_MODE`, `EXPLICIT_DEFAULTS_FOR_TIMESTAMP`, `AUTO_INCREMENT_STEP`은
  [소스 시간대와 서버 설정](#소스-시간대와-서버-설정)에 있습니다.

### 자주 나오는 항목과 대처 방법

[두 엔진 공통](#두-엔진-공통)을 먼저 읽고, 이어서 [MySQL 전용](#mysql-전용)이나
[PostgreSQL 전용](#postgresql-전용)을 읽으세요.

#### 두 엔진 공통

**마이그레이션을 가로막음** (Unsupported)

| 항목 | 할 일 |
|---|---|
| 기본 키 없음(`NO_PRIMARY_KEY`) | 소스에서 기본 키를 추가하세요. 기본 키로 승격할 수 있는 고유 키가 있으면 항목이 알려 줍니다. |
| 예약 이벤트(`EVENT_UNSUPPORTED`) | 마이그레이션되지 않습니다. 스케줄을 데이터베이스 밖으로 옮기세요. 예를 들어 Amazon EventBridge Scheduler가 이벤트의 SQL을 실행하는 AWS Lambda 함수를 시작하게 할 수 있습니다. |
| PostgreSQL materialized view와 foreign table(`PG_UNSUPPORTED_RELATION`) | 마이그레이션되지 않습니다. materialized view는 작업(job)이 갱신하는 테이블로 다시 만드세요. foreign table의 데이터 접근은 애플리케이션으로 옮기세요. |
| Aurora DSQL이 인덱싱할 수 없는 컬럼의 기본 키(`BYTEA_KEY`, `PG_UNINDEXABLE_COLUMN`) | MySQL `BINARY(16)` 키는 `uuid`로 바꾸세요([방법](#기타)). 다른 타입이라면 소스에서 테이블의 키를 바꾸세요. 예를 들어 값의 텍스트 형태나 해시를 키로 씁니다. 해당 타입은 [§2.3](#23-타입-매핑-참조)에 있습니다. 인덱스의 경우는 이 표 다음을 보세요. |
| Aurora DSQL 데이터베이스 한도 초과(`TABLE_COUNT_LIMIT`, `SCHEMA_COUNT_LIMIT`, `VIEW_COUNT_LIMIT`) | 타깃에 이미 있는 것을 포함해 테이블 1,000개, 스키마 1,000개, 뷰 5,000개 중 하나를 넘게 됩니다. 마이그레이션을 여러 클러스터로 나누세요. |
| 테이블 한도 초과(`TOO_MANY_COLUMNS`, `TOO_MANY_KEY_COLUMNS`) | 테이블의 컬럼이 255개를 넘거나, 기본 키의 컬럼이 8개를 넘습니다. 소스에서 바꾸세요. |
| MySQL에서 63바이트를 넘어 서로 충돌하는 이름(`IDENTIFIER_LENGTH`, `NAME_COLLISION`) | 이름의 앞 63바이트가 같습니다. 소스에서 이름을 바꾸세요. 컬럼 둘이 이러면 테이블 적용이 실패합니다. 테이블이나 뷰 둘이 이러면 둘 다 만들지 않습니다. |
| 데이터베이스나 스키마 이름 안의 `.`(`DOTTED_SCHEMA_NAME`) | 그 안의 테이블과 뷰는 하나도 마이그레이션할 수 없습니다. 소스에서 `.`이 없는 이름으로 바꾸거나, 그 테이블과 뷰를 빼세요. 절차는 이 표 다음에 있습니다. |

**Aurora DSQL이 인덱싱할 수 없는 컬럼의 인덱스**는 Unsupported가 아니라 **Review needed**입니다. 인덱스를
만들지 않으며, `UNIQUE` 인덱스였다면 Aurora DSQL에서는 유일성이 강제되지 않습니다.

**`.`이 들어 있는 데이터베이스나 스키마의 이름을 바꾸려면**

- **MySQL**은 데이터베이스 이름을 바꿀 수 없으므로 내용을 옮깁니다. 새 데이터베이스를 만들고, 테이블의
  트리거를 삭제한 뒤, `RENAME TABLE`로 각 테이블을 옮기세요. 그다음 새 데이터베이스에 뷰와 트리거를 다시
  만드세요.
- **PostgreSQL**에서는 `ALTER SCHEMA … RENAME TO …`를 실행하세요.

**데이터를 바꾸거나 거부함** (Review needed)

| 항목 | 할 일 |
|---|---|
| 1 MiB 한도를 넘는 값(`OVERSIZED_LOB`) | 적재 전에 크기를 확인하세요([리포트 활용법](#리포트-활용법)의 3단계). 이런 값이 있는 행을 Full Load는 격리하고, CDC는 dead letter로 보냅니다. |
| Aurora DSQL에 없는 타입이 바뀜(`PG_UNSUPPORTED_TYPE`, `ENUM_SET_TYPE`, `BIT_TYPE`, `YEAR_TYPE`, `SPATIAL_TYPE`, `PG_CHARACTER_LENGTH`) | 데이터는 다른 타입으로 마이그레이션됩니다. 예를 들어 배열은 `jsonb`가 됩니다. 애플리케이션을 [§2.3](#23-타입-매핑-참조)의 타입에 맞추세요. |
| 텍스트 비교가 달라짐(`CI_COLLATION`, `PG_COLLATION_DROPPED`, `PG_DATABASE_COLLATION`) | Aurora DSQL은 텍스트를 바이트로 비교합니다(`C` collation). 소스의 collation에 의존하는 쿼리와 키를 검토하세요. MySQL은 [대소문자 무시 collation](#문자열-바이너리-구조화)을 참고하세요. |

**Cut over 전에 애플리케이션 변경이 필요함** (Review needed)

| 항목 | 할 일 |
|---|---|
| 빠진 기본값(`DEFAULT_DROPPED`) | 그 컬럼을 생략한 `INSERT`는 NULL을 저장하며, `NOT NULL` 컬럼이면 거부됩니다. 애플리케이션이 값을 설정하게 하거나, 적용한 뒤 기본값을 추가하세요. |
| MySQL `ON UPDATE CURRENT_TIMESTAMP`(`ON_UPDATE_TIMESTAMP`) | update가 더 이상 타임스탬프를 갱신하지 않습니다. 애플리케이션이 값을 설정하게 하거나 트리거를 쓰세요. 이 표 다음을 보세요. |
| 일반 컬럼이 되는 생성 컬럼(`GENERATED_COLUMN`) | Cut over 후에는 아무것도 값을 계산하지 않습니다. 애플리케이션에서 계산하거나, 적용하기 전에 식을 다시 추가하세요([변환이 대신 해 주는 것](#변환이-대신-해-주는-것)). |
| 소스의 `CHECK` 제약 조건(`CHECK_CONSTRAINT_DROPPED`) | 옮기지 않습니다. Aurora DSQL이 받아들이는 제약 조건은 적재 후에 변환 노트의 SQL 문으로 다시 추가하세요. 또는 애플리케이션에서 규칙을 강제하세요. |
| 도구가 재현할 수 없는 뷰(`VIEW_NOT_CONVERTED`, `VIEW_UNSUPPORTED_SQL`, `VIEW_REMODELLED_COLUMN`) | 변환된 그대로는 적용에 실패하거나 다른 결과를 돌려줍니다. 적용하기 전에 타깃 DDL을 편집하거나, 적재 후 직접 다시 만드세요. |
| 트리거, 저장 프로시저, 함수(`TRIGGER_UNSUPPORTED`, `PROC_PLPGSQL`) | 마이그레이션되지 않습니다. 필요한 것은 타깃에 다시 만드세요([트리거와 루틴](#트리거와-루틴)). |
| 전문 검색, 공간, GIN, GiST 인덱스(`UNSUPPORTED_INDEX_TYPE`, `PG_INDEX_NOT_PRESERVED`) | 이런 검색은 Amazon OpenSearch Service 등 데이터베이스 밖으로 옮기세요. |
| 식 인덱스(`EXPRESSION_INDEX`) | 적재 후 `CREATE INDEX ASYNC`로 인덱스를 다시 만드세요. |
| 너무 많은 인덱스(`TOO_MANY_INDEXES`) | 보조 인덱스를 테이블당 23개 이하로 유지하세요. |

**트리거로 타임스탬프를 갱신하려면** 그 컬럼을 설정하는 `BEFORE UPDATE` 트리거를
만드세요(`NEW.col := CURRENT_TIMESTAMP`). 반드시 데이터 적재가 끝난 뒤에 만드세요. CDC 마이그레이션이라면 cut
over 시점에 만듭니다. 그보다 일찍 만들면 트리거가 복사된 값을 덮어씁니다.

#### MySQL 전용

**데이터를 바꾸거나 거부함** (Review needed)

| 항목 | 할 일 |
|---|---|
| `TINYINT(1)`이 `boolean`이 됨(`TINYINT_BOOLEAN`) | 0과 1 이외의 값은 거부됩니다. 컬럼에 다른 숫자가 있다면 적용하기 전에 타깃 타입을 `smallint`로 바꾸세요. |
| 기간을 담는 `TIME`(`TIME_TYPE`) | 00:00:00보다 작거나 24:00:00보다 큰 값은 거부됩니다. 기간이라면 적재하기 전에 컬럼의 타깃 타입을 `interval`로 바꾸세요. |
| 0 날짜와 잘못된 날짜(`ZERO_DATES`) | Full Load와 CDC는 대신 NULL, 컬럼의 기본값, `1970-01-01` 중 하나를 씁니다([§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)). 항목에 나온 쿼리로 이런 날짜를 세고, 적재 전에 소스에서 고치세요. |

**Cut over 전에 애플리케이션 변경이 필요함** (Review needed)

| 항목 | 할 일 |
|---|---|
| 대소문자가 섞인 이름(`MIXED_CASE_IDENTIFIERS`) | Aurora DSQL은 따옴표 없는 이름을 소문자로 읽습니다. 그래서 따옴표 없이 쓴 `CustomerId`로는 아무것도 찾지 못합니다. 애플리케이션의 SQL에서 이런 이름을 따옴표로 감싸거나, 이 표 다음을 보세요. |
| CDC를 쓸 때의 외래 키 cascade 동작(`FK_CASCADE_CDC_GAP`) | CDC는 MySQL의 cascade를 복제하지 않습니다. [CDC를 쓸 때의 MySQL cascade](#cdc를-쓸-때의-mysql-cascade)를 참고하세요. |

**따옴표로 감싸지 않고 소문자 이름을 쓰려면** Schema Conversion 전에 소스에서 이름을 바꾸세요. Cut over 전에는
타깃에서 절대 이름을 바꾸지 마세요.

#### PostgreSQL 전용

**마이그레이션을 가로막음** (Unsupported)

| 항목 | 할 일 |
|---|---|
| 행 수준 보안(`PG_ROW_LEVEL_SECURITY`) | 모든 행을 읽는 사용자로 마이그레이션하고, 정책은 애플리케이션에서 강제하세요. 이 표 다음을 보세요. |
| 대체 타입이 없는 컬럼 타입(`PG_UNSUPPORTED_TYPE`) | 적용하기 전에 컬럼의 타깃 타입을 바꾸세요(예: `text`). 타입별로 쓸 타입은 [§2.3](#postgresql--aurora-dsql)에 있습니다. |
| 사용자 정의 집계 함수나 윈도 함수(`PROC_PLPGSQL`) | Aurora DSQL에는 없습니다. 기본 제공 함수를 쓰는 쿼리나 애플리케이션에서 값을 계산하세요. |
| SQL이나 PL/pgSQL이 아닌 언어로 작성한 루틴(`PROC_PLPGSQL`) | Aurora DSQL은 C, `internal`, PL/Perl, PL/Python, PL/v8 등 다른 언어를 모두 거부합니다. 루틴을 PL/pgSQL로 다시 작성하거나, 그 로직을 애플리케이션으로 옮기세요. |

**행 수준 보안.** Cut over 후에는 테이블에 접근하는 모든 역할이 모든 행에 접근할 수 있습니다. 애플리케이션이 대신
강제해야 할 정책은 항목에 나열됩니다.

마이그레이션 중에는 마이그레이션 사용자가 모든 행을 읽어야 합니다. 그렇지 않으면 그 테이블에서 적재가
멈춥니다. 다음 중 하나인 사용자를 쓰세요.

- 슈퍼유저.
- `BYPASSRLS` 속성이 있는 역할.
- 테이블의 소유자. 단, 테이블이 `FORCE ROW LEVEL SECURITY`가 아니어야 합니다.

**데이터를 바꾸거나 거부함** (Review needed)

| 항목 | 할 일 |
|---|---|
| 정밀도 없는 `numeric`(`PG_UNCONSTRAINED_NUMERIC`) | `numeric(18,6)`으로 저장됩니다. 소수 6자리나 정수부 12자리를 넘는 값이 있다면 적용하기 전에 컬럼에 `numeric(p,s)`를 명시하세요. |
| CDC가 옮길 수 없는 컬럼(`CDC_UNCARRYABLE_COLUMN`) | CDC를 쓰면 값이 NULL이나 바뀐 값으로 도착하거나, 행이 dead letter로 갑니다. CDC를 배포하기 전에 소스에서 컬럼의 타입을 바꾸거나, 컬럼을 제외하거나, 그 테이블을 Full load only로 옮기세요. |

**Cut over 전에 애플리케이션 변경이 필요함** (Review needed)

| 항목 | 할 일 |
|---|---|
| 키가 아닌 `serial` 컬럼이나 identity 컬럼(`NON_KEY_SEQUENCE`) | 타깃에서는 아무것도 값을 생성하지 않습니다. 애플리케이션이 값을 지정하게 하거나, 생성 기능을 유지하세요. 이 표 다음을 보세요. |
| 어떤 컬럼도 소유하지 않는 시퀀스(`PG_STANDALONE_SEQUENCE`) | Cut over 전에 항목에 나온 SQL 문으로 만드세요. Cut over 때는 소스의 마지막 값 다음으로 직접 옮기세요. 도구는 이 시퀀스를 동기화하지 않습니다([§10.4](10-cut-over.md#시퀀스-옮기기)). |
| 도메인 컬럼(`PG_UNSUPPORTED_TYPE`) | 적용하기 전에 각 도메인을 Aurora DSQL에 만들거나, 컬럼을 기본 타입으로 바꾸세요([도메인](#도메인)). |
| Aurora DSQL이 선언대로 강제할 수 없는 규칙(`PG_EXCLUSION_CONSTRAINT`, `PG_TEMPORAL_KEY`, `PG_FK_PERIOD`) | `EXCLUDE` 제약 조건, `WITHOUT OVERLAPS` 키, `FOREIGN KEY … PERIOD`는 cut over 후 강제되지 않습니다. 애플리케이션에서 규칙을 강제하거나 설계를 바꾸세요. |
| `DEFERRABLE` 기본 키나 고유 키(`PG_DEFERRABLE_KEY`) | Aurora DSQL은 키를 즉시 검사하며, 검사를 미룰 수 없습니다. CDC를 쓰면 기본 키 때문에 소스를 바꿔야 할 수도 있습니다. 이 표 다음을 보세요. |
| 설치된 확장(`PG_EXTENSION_UNSUPPORTED`) | Aurora DSQL에는 확장이 없습니다. 애플리케이션이 확장을 호출하는 부분을 바꾸세요. `gen_random_uuid()`는 내장되어 있습니다. |
| `FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 뷰(`VIEW_ROW_LOCK_REWRITTEN`) | `FOR UPDATE`로 만들어집니다. `40001`이 나면 트랜잭션 전체를 재시도하세요. `FOR SHARE`의 목적이 행과 키가 그대로 있게 하는 것뿐이라면, 뷰의 타깃 DDL에 `FOR KEY SHARE`를 쓰세요. |
| `TRUNCATE` 때 실행되는 트리거, 또는 소스에서 비활성화되었거나 replica 전용인 트리거(`TRIGGER_UNSUPPORTED`) | 다시 작성하거나 만들지 마세요. [트리거와 루틴](#트리거와-루틴)을 참고하세요. |

**키가 아닌 `serial` 컬럼이나 identity 컬럼.** 이 컬럼을 생략한 `INSERT`는 거부됩니다(`23502`). NULL을
허용하는 컬럼이면 NULL을 저장합니다. 생성 기능을 유지하려면 다음과 같이 하세요.

1. 적용하기 전에 타깃 DDL에서 컬럼을 `bigint GENERATED BY DEFAULT AS IDENTITY`로 선언하세요. 타입은 나중에
   바꿀 수 없습니다.
2. Cut over 전에 identity가 적재된 값 다음부터 시작하도록 재시작하세요.

**`DEFERRABLE` 기본 키나 고유 키**(`PG_DEFERRABLE_KEY`).

- **애플리케이션:** 두 행이 잠시라도 같은 키 값을 갖게 되는 쓰기는 실패합니다. 키 값을 맞바꾸거나 번호를 다시
  매길 때 이런 일이 생깁니다.
- **CDC:** `DEFERRABLE` 기본 키는 `REPLICA IDENTITY`가 될 수 없습니다. `REPLICA IDENTITY DEFAULT`인 테이블은
  사전 점검에서 실패합니다. 소스에서 키를 `NOT DEFERRABLE`로 다시 만들거나 `REPLICA IDENTITY FULL`을
  설정하세요.

**`WITHOUT OVERLAPS` 기본 키가 있는 큰 테이블은 적재하기 전에** 소스에서 키 컬럼에 btree 인덱스를
추가하세요.

#### 트리거와 루틴

Aurora DSQL은 PL/pgSQL 트리거 함수를 쓰는 트리거와, SQL·PL/pgSQL로 작성한 함수와 프로시저를 지원합니다.
하지만 도구가 이들을 마이그레이션하지는 않습니다.

**트리거와 루틴을 다시 만들려면**

1. MySQL의 트리거와 루틴은 PL/pgSQL로 다시 작성하세요. PostgreSQL의 것은 대개 원래 정의로 다시 만들 수
   있습니다.
2. `EXCEPTION` 블록, 명시적 커서, `RAISE LOG`/`DEBUG`가 필요한 로직은 애플리케이션으로 옮기세요. Aurora
   DSQL의 PL/pgSQL에는 이런 기능이 없습니다. `FOR … IN` 쿼리 루프는 쓸 수 있습니다.
3. 루틴은 이를 호출하는 객체보다 먼저 만드세요.
4. 트리거는 데이터 적재가 끝난 뒤에만 만드세요. CDC 마이그레이션이라면 최종 드레인 후 cut over 시점에
   만듭니다. 복사된 행에는 소스 트리거가 한 일이 이미 들어 있습니다. 더 일찍 만든 트리거는 같은 일을 한 번 더
   합니다([§4.4](04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)).

**Drop & reload**, 그리고 Schema Conversion의 **Replace**는 테이블의 트리거를 삭제합니다. 확인 창에 트리거
이름과 정의가 나오므로 나중에 다시 만들 수 있습니다.

**`TRUNCATE` 때 실행되는 PostgreSQL 트리거.** Aurora DSQL에는 `TRUNCATE`가 없으며, 이런 트리거를 거부합니다.

- 트리거가 `TRUNCATE`를 막기만 한다면 대신할 것이 필요 없습니다.
- 다른 이벤트에서도 실행된다면 `OR TRUNCATE`를 빼세요.
- 로직을 유지하려면 같은 타이밍(`BEFORE`나 `AFTER`)의 문장 단위 `DELETE` 트리거(`FOR EACH STATEMENT`)에
  넣으세요.

`DELETE` 트리거는 `TRUNCATE` 트리거와 똑같이 동작하지는 않습니다.

- 애플리케이션은 한 트랜잭션에 최대 3,000행씩 삭제하므로, 트리거가 배치마다 한 번 실행됩니다.
- `DELETE`는 테이블의 행 단위 `DELETE` 트리거도 실행합니다. `TRUNCATE`는 그러지 않았습니다.
- 이 트리거는 다른 모든 `DELETE`에서도 실행됩니다. 테이블을 비우는 삭제에서만 로직이 동작하게 하세요. 예를 들어
  `AFTER` 트리거라면 테이블이 이제 비었는지 확인할 수 있습니다. 또는 애플리케이션이 테이블을 비우는 곳에서 그
  로직을 실행하세요.

**소스에서 비활성화되었거나 replica 전용인 PostgreSQL 트리거.** 만들지 마세요. 소스에서도 애플리케이션의
쓰기로는 실행되지 않는 트리거입니다.

- replica 전용 트리거(`ENABLE REPLICA TRIGGER`)는 Aurora DSQL에서 절대 실행되지 않습니다.
- 비활성화된 트리거를 나중을 위해 남겨 두려면 데이터 적재가 끝난 뒤에 만드세요. CDC 마이그레이션이라면 cut over
  시점에 만듭니다. 트리거는 활성화된 상태로 만들어지므로, 만든 직후 `ALTER TABLE … DISABLE TRIGGER`를 실행하세요.
- `TRUNCATE` 때도 실행되는 트리거는 만들 수 없습니다.

#### 조언, 그리고 불완전한 리포트

**조언만** (Recommended). 표의 행에 CDC 관련 조치가 적혀 있지 않다면, 마이그레이션을 위해 따로 할 일은
없습니다.

| 항목 | 알려 주는 내용 |
|---|---|
| `AUTO_INCREMENT` | Aurora DSQL이 키를 계속 생성합니다([기본 키 전략 선택](#기본-키-전략-선택)). 키를 생성하는 것이 없게 되면 이 항목은 대신 **Review needed**가 됩니다. |
| `FK_PRESERVED` | 외래 키를 유지하며, 적재 후에 적용합니다([외래 키](#외래-키)). |
| `PARTITIONED_TABLE` | 파티션들이 테이블 하나가 되며, 데이터는 잃지 않습니다. CDC는 파티션 관리 작업(drop, truncate, detach, attach)을 옮기지 못하므로, CDC를 쓴다면 cut over까지 이 작업을 멈추세요. |
| `CDC_TOPIC_NAME` | 이름 때문에 CDC가 그 테이블을 스트리밍할 수 없습니다. 이 표 다음을 보세요. |
| `MULTIPLE_DATABASES` (MySQL) | 데이터베이스마다 스키마가 하나씩 생깁니다. 애플리케이션이 스키마로 한정한 이름을 쓰게 하거나, `search_path`를 설정하세요. |
| `NAME_COLLISION` (인덱스) | 같은 스키마의 다른 테이블, 뷰, 인덱스가 이미 쓰는 이름의 인덱스는 `<table>_<index>`로 만듭니다. |
| `PG_FK_NOT_ENFORCED` (PostgreSQL 18) | 소스가 강제하지 않는 키이므로 만들지 않습니다. Aurora DSQL이 강제하게 할 수도 있습니다. 이 표 다음을 보세요. |

**`NOT ENFORCED` 키를 Aurora DSQL이 강제하게 하려면** 그 키의
`ALTER TABLE … ADD CONSTRAINT … NOT VALID`를 테이블의 타깃 DDL에 추가하세요. `PERIOD`로 선언한 키에는 쓸 수
없습니다.

**CDC가 스트리밍할 수 없는 테이블 이름.** Full load only 마이그레이션에는 영향이 없습니다. 이 항목은 다음 중
하나를 뜻합니다.

- 이름에 ASCII 영문자, 숫자, `.`, `_`, `-` 이외의 문자가 있습니다.
- 다른 테이블과 이름이 `.`과 `_`만 다릅니다. CDC는 둘 중 하나만 스트리밍할 수 있습니다.

소스에서 테이블 이름을 바꾸세요. 또는 그 테이블을 CDC 파이프라인에서 빼고, 쓰기가 멈춘 뒤 Full load only
마이그레이션으로 복사하세요([§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)).

**리포트가 불완전하면** 리포트가 그렇다고 알려 줍니다. Evaluation이 보지 못한 객체는 평가하지도,
마이그레이션하지도 않습니다.

| 항목 | 원인 | 할 일 |
|---|---|---|
| `SOURCE_VISIBILITY` (MySQL) | 마이그레이션 사용자에게 `TRIGGER`, `EVENT`, `SHOW_ROUTINE` 권한 중 일부가 없어 해당 객체를 나열할 수 없습니다. | 빠진 권한을 부여하거나, 관리자로서 그 객체를 검토하세요. `TRIGGER`와 `EVENT` 권한은 그 객체의 변경도 허용합니다. |
| `VIEW_DEFINITION_UNREADABLE` (MySQL) | 마이그레이션 사용자에게 `SHOW VIEW` 권한이 없습니다. | 권한을 부여하거나, 관리자로서 뷰를 검토하세요. |
| `PG_CATALOG_UNREAD` (PostgreSQL) | 카탈로그 읽기가 실패했습니다. | 빠진 권한을 부여하거나, Evaluation을 다시 실행하세요. |
| `CATALOG_CHANGED_DURING_READ` (두 엔진) | Evaluation이 카탈로그를 읽는 동안 테이블이 사라졌습니다. | Evaluation을 다시 실행하세요. |

### 소스 시간대와 서버 설정

소스가 UTC로 실행된다면 이 절의 시간대 부분은 건너뛰어도 됩니다.

Aurora DSQL 세션은 다른 시간대를 설정하지 않는 한 UTC로 실행됩니다. 소스의 `DATETIME`
컬럼(PostgreSQL에서는 `timestamp`)은 소스의 현지 시각을 기록된 그대로 담고 있습니다. 예를 들어 서울이 정오일 때
소스는 `12:00`을 쓰지만, Aurora DSQL의 `now()`는 `03:00`을 읽습니다.

소스의 시간대가 UTC가 아니면 Evaluation은 `SOURCE_TIME_ZONE` 항목(**Review needed**)으로 관련 컬럼과 뷰를
보고합니다.

**도구가 하는 일.** Schema Conversion은 시계를 읽는 기본값과 MySQL 뷰에 소스의 시간대를 써 넣습니다.

- `DATETIME`(`timestamp`) 기본값은 `DEFAULT (now() AT TIME ZONE 'Asia/Seoul')`이 됩니다.
- MySQL 뷰의 `NOW()`는 그 시간대의 시계를 읽습니다.
- PostgreSQL 뷰는 시간대 없이 그대로 복사됩니다. 시계를 읽는 뷰는 항목에 나열되므로 검토하세요.

**직접 할 일.** 애플리케이션이 세션 시간대에 의존하는지 확인하세요. 이런 컬럼에 `NOW()`나 `CURRENT_DATE`를
쓰거나, 둘을 비교한다면 의존하는 것입니다. 그렇다면 다음 중 하나를 하세요.

- 새 Aurora DSQL 연결마다 `SET TIME ZONE 'Asia/Seoul'`을 실행합니다. 고정 오프셋이면
  `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE`를 실행합니다. `'+09:00'`만 쓰지는 마세요. PostgreSQL은 이를
  UTC 서쪽으로 읽습니다.
- 애플리케이션의 SQL에 시간대를 직접 씁니다.

Cut over 단계는 *Before you repoint: set the session time zone* 아래에 이 구문을 다시 보여 줍니다.

**Evaluation이 시간대를 알 수 없으면** 권고 항목이 그렇다고 알려 주며, 변환은 UTC를 가정합니다. 소스가 UTC가
아니라면 Schema Conversion에서 그 기본값을 편집하고, 애플리케이션에서 시간대를 설정하세요.

MySQL 소스라면 행을 적재한 뒤에도 그 기본값을 바꿀 수 있습니다. 방법은 Cut over 단계에
나옵니다(`ALTER TABLE … ALTER COLUMN … SET DEFAULT`. 행은 그대로 유지됩니다).

**Evaluation이 읽는 시간대.** Evaluation은 애플리케이션 세션이 기본으로 받는 시간대를 읽습니다.

- **MySQL**: GLOBAL `time_zone`, 또는 파라미터 그룹의 `init_connect`가 설정하는 값.
- **PostgreSQL**: 기본 `TimeZone`. `ALTER DATABASE`나 `ALTER ROLE` 기본값은 포함하지만, 마이그레이션 사용자
  자신의 기본값은 포함하지 않습니다.

**그 밖의 MySQL 설정.** 각각 데이터베이스 수준의 **Review needed** 항목입니다.

| 소스의 설정 | 항목 | Aurora DSQL에서의 의미 |
|---|---|---|
| `ONLY_FULL_GROUP_BY`가 없는 `sql_mode` | `SQL_MODE` | `GROUP BY`와 집계 함수 밖에서는 기본 키 전체가 `GROUP BY`에 있는 테이블의 컬럼만 쓸 수 있습니다. 다른 컬럼을 쓰는 뷰나 쿼리는 Aurora DSQL이 거부합니다(`42803`). 이런 뷰는 Evaluation이, 이런 쿼리는 Query Converter가 검토 대상으로 표시합니다. |
| `ANSI_QUOTES`나 `PIPES_AS_CONCAT`이 있는 `sql_mode` | `SQL_MODE` | Query Converter에 붙여 넣는 SQL이 다른 뜻이 됩니다. |
| `explicit_defaults_for_timestamp=OFF` | `EXPLICIT_DEFAULTS_FOR_TIMESTAMP` | MySQL은 `NOT NULL` `TIMESTAMP` 컬럼에 NULL을 쓰면 현재 시각을 저장합니다. Aurora DSQL은 그 쓰기를 거부합니다. 애플리케이션이 시각을 쓰게 하거나, `INSERT`에서 그 컬럼을 빼세요. |
| 1보다 큰 `auto_increment_increment` | `AUTO_INCREMENT_STEP` | Aurora DSQL의 identity는 1씩 증가합니다. writer별 키 범위처럼 증가폭에 의존하는 로직은 애플리케이션으로 옮기세요. |

소스가 0 날짜를 담을 수 있게 하는 `sql_mode`는 `ZERO_DATES`로 보고합니다([MySQL 전용](#mysql-전용)).

## 2.5 AI 어시스트 (선택)

AI 어시스트는 변환 중 사람의 판단이 필요한 부분을 돕습니다. 기본적으로 꺼져 있으며, 도구의 AWS 자격증명으로
Amazon Bedrock에서만 실행됩니다. 호출할 때마다 Bedrock 비용과 약간의 지연이 더해집니다.

- AI 어시스트가 없어도 작업 흐름은 같습니다.
- AI 어시스트가 작성한 내용은 직접 적용하기 전에는 타깃에 반영되지 않습니다.
- AI 어시스트는 스키마, DDL, 오류를 봅니다. 도구는 오류를 보내기 전에 행의 값을
  지웁니다([§9.5](09-query-validation.md#95-ai-dba--앱-전역-어시스턴트)).

### 선택적 AI 어시스트 (Amazon Bedrock)

| 위치 | 선택하는 것 | 하는 일 |
|---|---|---|
| Evaluation | 항목 옆의 **Ask AI about this finding** 아이콘 | 그 항목에 대한 **AI DBA** 패널을 엽니다. |
| Schema Conversion | 변환 경고 옆의 AI 아이콘, 또는 **Ask AI DBA about converting this object** | 그 객체에 대한 AI DBA를 엽니다. 답변에 DDL이 있으면 **Use as target DDL**이 이를 객체의 타깃 DDL로 복사합니다. 다른 편집과 마찬가지로 검토한 뒤 적용하세요. |
| Schema Conversion | **Ask AI DBA how to re-create these** | 트리거, 루틴, 이벤트를 각각 다시 만드는 방법을 알려 줍니다. |

**AI 어시스트를 켜려면**

1. 도구의 AWS 자격증명이 모델에 대해 `bedrock:InvokeModel`과 `bedrock:InvokeModelWithResponseStream`을 호출할 수
   있게 허용하세요. AWS에 호스팅한 배포에서는 스택에서
   켭니다([AI 어시스트 변환 활성화 (Optional)](../../../deploy/REFERENCE.ko.md#ai-어시스트-변환-활성화-optional)).
2. **Connect** 화면에서 **AI Assist**를 펼치고 **Enable AI Assist**를 켜세요. API 키 입력란은 없습니다.
3. 모델이나 리전을 바꾸려면 **Bedrock settings**를 여세요. 기본 모델은
   `global.anthropic.claude-sonnet-5`입니다.
4. **Verify AI access**를 선택하세요. 이 자격증명으로 모델을 호출해 봅니다.

Bedrock이 모델을 사용할 수 없다고 거부하거나 모델 약관 외의 이유로 거부하면, 이 점검은 대체(fallback) 모델을
시도합니다. 대체 모델이 응답하면 Model ID가 그 모델로 바뀌고, 두 모델의 이름을 밝히는 경고가 나옵니다.

#### 모델이 계정에서 활성화되지 않았다면

Bedrock의 Anthropic 모델을 쓰려면 AWS 계정마다 한 번 AWS Marketplace 약관(agreement)에 동의해야 합니다.
동의하지 않았다면 AI DBA 패널과 Connect 화면의 AI Assist 상태에 *the configured model is not enabled for this
AWS account yet* 메시지가 나옵니다. 최초 사용(first-time use) 양식을 제출하지 않았다면 대신 *not enabled or not
available* 메시지가 나올 수 있습니다.

**모델을 활성화하려면**

1. AWS Marketplace 권한이 있는 사람이 Amazon Bedrock 콘솔에서 모델 약관에 동의하고, 양식을 요구하면 제출하게
   하세요. 명령은 [배포 참고 문서](../../../deploy/REFERENCE.ko.md#ai-어시스트-변환-활성화-optional)에 있습니다.
2. 약 2분 기다린 뒤 **Verify AI access**를 다시 실행하세요.

새 계정에서는 약관에 동의하지 않아도 최대 약 15분 동안 호출이 성공할 수 있습니다. 그동안 **Verify AI access**가
통과했더라도 나중에 호출이 멈출 수 있습니다.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [1. 설정](01-setup.md) | [3. Full Load 동작 방식](03-full-load.md) |
