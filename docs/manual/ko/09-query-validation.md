# 9. Query Converter와 AI DBA

_언어: [English](../en/09-query-validation.md) | **한국어** | [日本語](../ja/09-query-validation.md)_

> **이전:** [8. 테스트 및 검증](08-testing-and-verification.md)

스키마와 데이터를 옮기는 것만으로는 끝이 아닙니다 — 애플리케이션의 **쿼리**도 Aurora DSQL에서
돌아가야 하고, *잘* 돌아가야 합니다. **Query Converter**(사이드바의 선택적 도구)는 소스의 쿼리 하나를
Aurora DSQL로 변환하고, 타깃에서 읽기 전용으로 테스트하며, AI 보조를 켜면 **AI DBA**가 DSQL에 맞게
효율적으로 재작성하고 그 개선을 증명하는 곳입니다.

이 장은 그 흐름을 다룹니다. 소스에는 절대 쓰지 않고, 타깃에 DML을 실행하지도 않습니다.

---

## 9.1 쿼리 변환

소스용으로 작성한 문을 붙여넣으면 스키마 변환과 동일한 규칙 기반(deterministic-first) 엔진으로
Aurora DSQL(PostgreSQL)로 변환하고 분류합니다 — Convert 단계는 입력을 소스의 방언(Connect에서 고른
**MySQL** 또는 **PostgreSQL**)으로 파싱합니다:

- **AUTO** — 규칙 기반으로 변환 완료; 바로 테스트 가능.
- **MANUAL** — 변환은 됐으나 검토 필요(DSQL에서 주의점이 있는 관용구).

또한 MySQL 관용구를 **재작성**하고 DSQL에서 문제가 되는 것을 **표시**합니다 — 예:
`ON DUPLICATE KEY UPDATE` → `INSERT ... ON CONFLICT DO UPDATE`(MANUAL — 충돌 타깃을 직접 확인),
`JSON_UNQUOTE(JSON_EXTRACT(...))` → `JSON_EXTRACT_PATH_TEXT`, MySQL `HAVING`-별칭 참조 인라인화,
그리고 행 잠금: `SELECT ... FOR UPDATE`는 그대로 두되, Aurora DSQL은 쿼리가 반환한 행만 커밋 시점에
검사하므로 애플리케이션이 SQLSTATE 40001에서 트랜잭션을 재시도해야 하고, 확인 후 삽입(check-then-insert)에는
고유 키가 필요하다는 안내를 붙입니다(MySQL의 갭 락이 더 이상 다른 트랜잭션의 삽입을 막지 않음).
Aurora DSQL이 지원하지 않는 `FOR SHARE`(`LOCK IN SHARE MODE`)와 `FOR NO KEY UPDATE`는 `FOR UPDATE`로
바뀝니다. `SKIP LOCKED`와 `NOWAIT`는 그대로 두고 표시합니다. 아무것도 잠기지 않으므로 `SKIP LOCKED`는
건너뛰는 행이 없어 워커들이 같은 행을 받고, `NOWAIT`는 실패하는 일이 없기 때문입니다. 그리고 Aurora DSQL이
작성된 그대로는 거부하는 잠금(집계, `GROUP BY`, `DISTINCT`, 윈도 함수 또는 `UNION`과 함께 쓰거나, 외부 조인에서
`OF` 없이 쓴 경우)은 대신 쓸 형태와 함께 표시합니다. Aurora DSQL에 없는 테이블 잠금(`LOCK TABLES`,
PostgreSQL의 `LOCK`), `DECLARE ... CURSOR`, advisory lock 호출(`pg_advisory_lock()`)은 작성된 그대로 두고
대신 할 일과 함께 표시합니다. MySQL은 따옴표 없이 받지만 PostgreSQL이 예약한 이름(`user`, `end`, `offset`,
`do` 등)은 따옴표로 감싸 소문자로 씁니다(`"user"` — 소스가 `user`로 쓴 컬럼에 Schema Conversion이 붙이는 이름).
Evaluation을 실행했다면 Evaluation이 나열한 테이블과 그 컬럼은 소스의 표기 그대로 쓰고, 결과 컬럼은 쿼리가 붙인
이름을 그대로 유지합니다(`SELECT user`는 `SELECT "User" AS user`가 됩니다). `AS` 뒤의 레이블은 작성된 그대로 둡니다.
`SET time_zone = '+09:00'`은 `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE`이 됩니다(시간대 이름이면
`SET TIME ZONE 'Asia/Seoul'`). 변환할 수 없는 것(가리키는 시간대를 Evaluation이 알아내지 못했을 때의 `SYSTEM`이나
`DEFAULT`, `SET GLOBAL`, 식)은 대신 쓸 문과 함께 표시합니다. 트랜잭션 안에서 설정하는 것도 표시합니다.
트랜잭션이 롤백되거나 40001로 실패하면 Aurora DSQL은 그 설정을 되돌리므로, 시간대는 트랜잭션 밖에서
새 연결마다 설정하세요.
`COMMIT AND CHAIN`과 `ROLLBACK AND CHAIN`(`WORK`가 붙은 형태도)은 Aurora DSQL이 거부하므로
`COMMIT; BEGIN`, `ROLLBACK; BEGIN`이 되어 소스의 체인처럼 다음 트랜잭션을 시작합니다. 아무것도 바꾸지
않는 `AND NO CHAIN`과 MySQL의 `NO RELEASE`는 빼고, 연결까지 닫는 MySQL의 `RELEASE`는 표시합니다.
저장 프로그램 본문 안의 `COMMIT`과 `ROLLBACK`은 쓴 그대로 둡니다.
MySQL의 세션 `SET`은 Aurora DSQL에 같은 설정이 있으면 바꿔 씁니다: `SET NAMES utf8mb4`(또는 `utf8`,
`SET CHARACTER SET`)는 `SET client_encoding = 'UTF8'`,
`SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`(또는
`SET transaction_isolation = 'REPEATABLE-READ'`)는
`SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ`가 됩니다. 그 밖의 MySQL
설정은 작성된 그대로 두고 대신 할 일과 함께 표시합니다. Aurora DSQL에는 `sql_mode`, `autocommit`,
`foreign_key_checks`, `unique_checks` 같은 MySQL 시스템 변수가 없고, 모든 트랜잭션을 `REPEATABLE READ`로
실행하며, 서버 전체(`SET GLOBAL`) 설정도 없습니다. 여러 설정을 한 번에 지정하는
`SET`(`SET NAMES utf8mb4, time_zone = '+00:00'`)은 설정마다 하나씩의 `SET`으로 나뉘며, 각각 따로
변환되거나 표시됩니다. 저장 프로그램 본문 안의 이런 `SET`은 쓴 그대로 두고, 설정마다 따로 실행할
문장과 함께 표시합니다.
MySQL의 비트 연산자(`^`, `|`, `&`, `<<`, `>>`, `~`)는 Aurora DSQL이 다르게 읽을 곳에서 괄호로
묶어, MySQL이 읽는 방식을 유지합니다(`2 * 3 ^ 1`은 `2 * (3 # 1)`이 됩니다). Aurora DSQL이 거부하는
이어진 비교(`x = y < z`)나 더 큰 식 안의 `!`(`!x = y`)도 MySQL이 읽는 방식을 유지합니다: 안쪽의
비교나 `!`를 괄호로 묶거나, 다른 피연산자가 숫자이면 정수로 캐스트합니다(Evaluation이 열의 타입을
읽은 뒤에는 `x = y < z`가 `CAST(x = y AS INT) < z`가 됩니다). 그 전에는 타입을 모르는 값과 비교한
비교식을 표시합니다.
비트 연산은 MySQL처럼 64비트로 계산되도록 씁니다: `1 << 40`은 `CAST(1 AS BIGINT) << 40`이 되고,
`BIGINT UNSIGNED`나 `DECIMAL` 피연산자는 `BIGINT`로 캐스트하며, `FLOAT`이나 `DOUBLE` 피연산자는 표시합니다. Aurora DSQL의 `BIGINT`는 부호가 있으므로
최상위 비트가 켜진 결과는 음수가 됩니다(`~0`은 MySQL에서 18446744073709551615, Aurora DSQL에서 -1).
그래서 `~`, 음수 피연산자, 부호를 뒤집은 시프트 횟수(`1 << -n`)는 MySQL의 수를 내는 식과 함께 표시합니다. 다음은 데이터에 따라 달라져
표시하지 않으므로 직접 확인하세요: `|`, `^`, `>>`에 쓰인 음수가 든 컬럼, 컬럼 값을 최상위 비트까지
밀어 올리는 시프트, 음수이거나 64 이상이 될 수 있는 시프트 횟수,
9223372036854775808 이상의 값이 든 `BIGINT UNSIGNED`나 `DECIMAL` 컬럼(이때는 문장이 범위 초과 오류로
실패합니다). MySQL의 비트 값 리터럴이나 16진 리터럴(`b'101'`, `x'1F'`, `0x1F`)은 Aurora
DSQL이 거부하는 비트 문자열이 되므로, 대신 쓸 숫자나 `bytea` 문자열과 함께 표시합니다.
`REGEXP_LIKE(s, p, 'i')`는 `s ~* p`가 되는데, 이 연산자는 A부터 Z까지의 글자만 대소문자를 무시합니다:
다른 글자가 든 패턴은 표시하고, MySQL이 다른 글자를 접어서 맞추던 값(패턴 `strasse`에 대한
`Straße`)은 더 이상 일치하지 않습니다.
MySQL이 조건으로 검사하는 숫자(`WHERE qty`, `NOT qty` 또는 `!qty`, `qty AND …`, `qty IS TRUE`,
`IF(qty, …)`)는 Evaluation이 컬럼 타입을 읽은 뒤에는 `qty <> 0`으로 씁니다. Aurora DSQL에서 boolean인 `TINYINT(1)` 컬럼은
그대로 두고(Schema Conversion에서 타입을 바꿨다면 그 타입으로 읽습니다), 타입을 모르는 컬럼이나 숫자가 아닌 값(문자열, 날짜, JSON)은 대신 쓸 조건과 함께 표시합니다. MySQL 5.7은 조건으로 홀로 쓰인
소수를 반올림하지만(`WHERE v`는 0.4에서 거짓) MySQL 8.0과 Aurora DSQL은 그러지 않으므로, MySQL 5.7
소스에서는 Evaluation을 실행한 뒤 그런 조건을 표시합니다.
MySQL의 `CREATE PROCEDURE`, `CREATE FUNCTION`, `CREATE TRIGGER`, `CREATE EVENT`는 표시합니다.
루틴이나 트리거는 PL/pgSQL로 다시 작성하고, 본문의 문은 여기에서 하나씩 변환하세요.
이런 발견은 모두 **MANUAL**로 분류됩니다.
애플리케이션 코드 전반의 안티패턴 스캔(단조 증가 키 — `AUTO_INCREMENT`,
serial / `IDENTITY` — 와 미지원 함수)은 [2장](02-evaluation-and-schema-conversion.md)
참조.

어느 소스에서든 `CREATE INDEX`는 Aurora DSQL이 받는 유일한 형태인 `CREATE INDEX ASYNC`로 쓰고, 시작되는 작업에 대한 안내를 붙입니다(`CALL sys.wait_for_job('<job id>')`로 기다립니다). Aurora DSQL이 거부하지만 인덱스에 필요 없는 부분은 뺍니다: pg_dump의 `USING btree`, `ASC` / `DESC`, `CONCURRENTLY`, `COLLATE "C"`, operator class, `WITH (...)`, `TABLESPACE`, `ON ONLY`, MySQL의 `USING BTREE`, `ALGORITHM`, `LOCK`. Aurora DSQL이 다른 방식으로 만들거나 거부하는 인덱스는 해야 할 일과 함께 표시합니다: 다른 인덱스 방식, 키 컬럼 8개 초과, 인덱싱할 수 없는 타입의 키(Evaluation이 컬럼 타입을 읽은 뒤), MySQL prefix 키, `FULLTEXT` / `SPATIAL`, 스키마가 붙은 인덱스 이름, C가 아닌 키 collation. 저장 프로그램 본문 안의 `CREATE INDEX`는 쓴 그대로 둡니다.

> **PostgreSQL 소스.** Convert는 **MySQL** 관용구를 트랜스파일하므로 위
> 재작성(`ON DUPLICATE KEY UPDATE`, `JSON_UNQUOTE`/`JSON_EXTRACT`, MySQL `HAVING`-별칭 인라인화)은
> PostgreSQL 소스에는 해당하지 않습니다 — PostgreSQL 소스에서는 애플리케이션 SQL이 이미
> PostgreSQL이고 Aurora DSQL에서 거의 그대로 (PG → DSQL은 거의 동일한 방언) 실행되므로 대부분의
> 쿼리가 이미 유효한 DSQL입니다. 엔진 중립적인 **Test on target**과 **AI DBA**로 바로 넘어가세요.
> Convert는 PostgreSQL 쿼리의 행 잠금도 위와 같이 표시합니다: 낙관적 동시성 제어에서의 `FOR UPDATE`, 그리고
> `FOR UPDATE`로 바뀌는 `FOR SHARE` / `FOR NO KEY UPDATE`. `COMMIT AND CHAIN` / `ROLLBACK AND CHAIN`(그리고
> `END AND CHAIN` / `ABORT AND CHAIN`)은 MySQL과 같이 `COMMIT; BEGIN` / `ROLLBACK; BEGIN`으로 씁니다.
> Aurora DSQL이 거부하는 `SET`이나 `BEGIN`(세션이 설정할 수 없는 파라미터, 예를 들어
> `session_replication_role`이나 `work_mem`, 모든 `SET TRANSACTION`, `REPEATABLE READ`가 아닌 격리
> 수준), 그리고 그런 파라미터의 `set_config()`는 작성된 그대로 두고 대신 할 일과 함께 표시합니다.
> 문자열 리터럴은 작성한 그대로 유지됩니다. 이스케이프 문자열(`E'...'`)과 유니코드 이스케이프
> 문자열(`U&'...'`)은 `LIKE`·`ILIKE`·`SIMILAR TO`의 `ESCAPE` 문자로 쓰일 때와 다음 줄의 `'...'`로
> 이어질 때(두 부분 사이에 `--` 주석이 있어도)에도 바뀌지 않고 복사되며(줄바꿈도 그대로 둡니다:
> PostgreSQL은 이어진 부분도 같은 이스케이프 문자열로 읽습니다), 다음 줄로 이어진 일반 문자열과
> `N'...'`·`B'...'`·`X'...'` 문자열은 PostgreSQL이 읽는 하나의 문자열(`'2024-01-'`와 `'01'`은
> `'2024-01-01'`)이 됩니다. 루틴 본문 밖의 달러 인용 문자열은 값이 같은 일반 따옴표 문자열이 됩니다.
> `CREATE FUNCTION`, `CREATE PROCEDURE`, `CREATE TRIGGER`는 쓴 그대로 두고, Aurora DSQL이 거부하는
> 종류는 대신 할 일과 함께 표시합니다. 비트
> 문자열(`B'...'`, `X'...'`)은 Aurora DSQL에 비트 타입이 없으므로 표시됩니다: 비트를
> 텍스트(`'10101'`)나 숫자로 쓰세요. 유니코드 이스케이프 식별자(`U&"..."`)는 수동 검토로 표시되므로,
> 이스케이프 대신 실제 문자로 이름을 적어 주세요.

원본과 변환된 SQL을 나란히 보여줘 무엇이 바뀌었는지 정확히 확인할 수 있습니다.

---

## 9.2 타깃에서 테스트 (읽기 전용)

변환된 **SELECT**는 **Test on target**으로 검증된 DSQL 타깃에서 `EXPLAIN`으로 계획을 세웁니다 —
쿼리를 **실행하지 않고** 계획만 세우므로 행을 읽지 않습니다. **EXPLAIN ANALYZE** 토글을 켜면 실제로
(읽기 전용) 쿼리를 실행해 실제 시간·행 수와 Aurora DSQL의 문장별 **DPU 비용 추정**을 캡처합니다.

무엇을 테스트할 수 있고 없는지:

- **SELECT** → `EXPLAIN`(계획만) 또는 `EXPLAIN ANALYZE`(읽기 전용 실행).
- **DDL** → 트랜잭션 안에서 dry run 후 **롤백**(커밋하지 않음).
- **DML**(INSERT/UPDATE/DELETE) → 타깃에 **절대 실행하지 않음**.

판정에는 DSQL이 문을 받아들였는지, 아니라면 정확한 에러(SQLSTATE 포함), 캡처된 쿼리 플랜, 그리고
ANALYZE일 때 DPU 비용이 표시됩니다.

**어느 스키마로 테스트되는가.** 스키마 없이 쓴 테이블명(`FROM orders`)은 세션 `search_path`로
스키마에 해석됩니다. **MySQL** 소스에서는 — 데이터베이스가 곧 스키마이므로 — 도구가 연결된
데이터베이스의 동일 이름 DSQL 스키마를 자연스러운 기본값으로 씁니다. **PostgreSQL** 소스에서는
데이터베이스 하나가 여러 스키마를 담고 테이블이 스키마로 한정되므로(예: `public.orders`) 동일 이름
데이터베이스 기본값이 보통 해석되지 않습니다 — **Test against schema** 피커로 실제 타깃 스키마(예:
`public`)를 고르세요. `relation "…" does not exist`(SQLSTATE **42P01**)는 그 테이블이 테스트 대상
스키마에 없다는 뜻일 뿐 — 올바른 스키마를 골라 다시 테스트하세요.

> **DSQL 플랜 읽기:** Aurora DSQL은 *분산* PostgreSQL 호환 엔진이라 플랜이 조금 다르게 읽힙니다 —
> §9.4 참조.

---

## 9.3 AI DBA로 쿼리 튜닝

**AI 보조가 켜져 있으면**(Connect 화면; 기본 꺼짐) **Tune with AI DBA** 버튼이 나타납니다 — 단,
변환된 SELECT가 **Test on target을 통과한 뒤에만** 보입니다. AI가 추측이 아니라 근거 기반으로
조언하려면 이 쿼리의 실제 실행 플랜이 필요하므로, 먼저 테스트하는 것이 필수입니다. 테스트를
**EXPLAIN ANALYZE**로 돌려 **DPU 기준값**을 캡처하면, 버튼에 현재 비용(예: *now ≈ 0.03 DPU*)이
표시되고, 이후 AI가 재작성으로 얼마나 절약되는지 증명할 수 있습니다.

버튼을 누르면 앱 전역의 상시 AI 패널이 열리며 범위가 이 쿼리로 설정되고, **이 쿼리의 실제 EXPLAIN
플랜과 DPU** + Aurora DSQL 실행 모델에 근거해 AI가:

- 재작성 쿼리를 코드 블록으로 제안하고,
- **무엇을 바꿨고 왜 DSQL에서 더 저렴한지**(어떤 스캔 유형(scan type)이나 필터 계층(filter layer)이
  개선됐고, 왜 storage에서 compute로 넘어가는 바이트가 줄어드는지) 설명하며,
- 쿼리의 **결과는 동일하게 유지**합니다 — 빠르게 만들려고 의미를 바꾸지 말라고 지시받습니다.

DSQL에 맞지 않는 일반 PostgreSQL 튜닝 조언(`VACUUM`/`REINDEX`, fillfactor, 플래너 GUC, "`cost=`
숫자를 낮춰라" 같은)은 명시적으로 배제됩니다.

### 증명: 재작성 재테스트

각 재작성 제안 아래에는 **Test rewrite on target** 액션이 있습니다. 도구가 답변에서 정확한 SELECT를
추출해 타깃에서 `EXPLAIN ANALYZE`로 읽기 전용 재실행하고, 측정한 **개선 전/후 DPU**를 같은 채팅에
되먹입니다 — 그래서 **AI가 실제 개선폭을 보고**합니다(개선이 없으면 솔직히 말합니다). 증거는 모델의
설명이 아니라 실측 DPU입니다.

> **권고 전용.** 자동 적용되지 않습니다. 재작성을 편집기에 직접 복사해 Convert / Test를 다시 돌리는
> 것이 사람의 검토(human-review) 게이트 역할을 합니다. AI 보조는 선택적으로 켜는 기능(opt-in)이며
> 컨트롤 플레인에만 있고 데이터 경로에는 절대 관여하지 않습니다.

### AI DBA로 쿼리 검토/수정

Tune(*비용* 관점)과 별개로 **Review with AI DBA** 버튼이 있습니다 — 타깃이 변환된 문을 *거부*하면
**Fix with AI DBA**로 바뀝니다. 이는 *정확성* 액션으로, 변환이 맞는지, 거부됐다면 왜
거부됐는지(정확한 에러 + SQLSTATE 기반)와 어떻게 고칠지를 AI에게 묻습니다. Tune과 달리 **통과한
테스트가 필요 없어서**, 변환이 이상해 보이거나 Test on target이 실패한 즉시 쓸 수 있습니다. Tune과
마찬가지로 권고 전용입니다.

---

## 9.4 DSQL 쿼리 튜닝이 PostgreSQL과 다른 이유

Aurora DSQL은 와이어 프로토콜 수준에서는 PostgreSQL과 호환되지만 *분산* 엔진으로 쿼리를 실행하므로,
쿼리를 효율적으로 만드는 방법이 몇 가지 달라집니다. AI DBA는 이 사실들에 근거하며, 직접 플랜을 읽을
때도 알아 두면 유용합니다.

- **기본 키가 곧 테이블입니다.** 모든 테이블은 기본 키로 정렬된 B-tree이며 별도 heap이 없습니다.
  술어에 쓸 인덱스가 없는 테이블은 **Full Scan**(“Seq Scan”이 아님)으로 읽힙니다. 기본 키에 대한
  범위/동등 필터는 물리적으로 순차 읽기라 본질적으로 저렴하므로, **기본 키 선택이 PostgreSQL보다
  훨씬 중요합니다.**
- **compute와 storage가 분리돼 있습니다.** storage에서 compute로 넘어오는 모든 행이 지연 시간과
  **DPU** (Distributed Processing Unit — DSQL의 비용 단위, `EXPLAIN ANALYZE VERBOSE`에 표시;
  PostgreSQL의 `cost=` 숫자는 목표가 아님)를 유발합니다. 옮겨지는 바이트를 줄이도록 **필터를 아래로
  미는 것**이 핵심 지렛대입니다.
- **필터 3단계, 좋은 것부터:** (1) *Index Condition* — 인덱스 키 컬럼에 대한 동등/범위 술어; (2)
  *Storage Filter* — 비-키 컬럼을 인덱스 `INCLUDE`에 넣어 storage가 전송 전에 걸러 냄; (3) *Query
  Processor Filter* — 상단 `Filter:` 줄로 나타나며, 걸러지지 않은 데이터가 이미 네트워크를 건넌 상태
  (최악). 술어를 3 → 2 → 1 방향으로 미세요.
- **스캔 유형, 저렴한 순으로 마지막이 최선:** **Full Scan**(PK나 인덱스 추가) → **Index
  Scan**(`Storage Lookup` 노드는 커버링 인덱스가 불완전하다는 뜻 — 빠진 컬럼을 `INCLUDE`에 추가) →
  **Index Only Scan** (이상적).

AI DBA가 제안할 DSQL 적합 재작성: `SELECT *` 대신 필요한 컬럼만 투영; 선행 와일드카드 `LIKE '%x%'`
회피(인덱스 사용 불가); 옵티마이저가 조인 너머로는 추론하지 못하는 **중복 조인 술어(redundant join
predicate)** 추가; `ORDER BY … LIMIT`에는 **CTE 지연 구체화(late materialization)**; 인덱스를
커버링으로 만드는 `INCLUDE` 컬럼; 핫 파티션을 만드는 단조 증가 키(auto-increment, serial /
`IDENTITY` / 시퀀스 `nextval`, 타임스탬프)보다 무작위 분포 키(UUID) 선호.

---

## 9.5 AI DBA — 앱 전역 어시스턴트

위의 **Tune** / **Review** 액션이 여는 어시스턴트는 **모든** 단계에 있는 바로 그것 — **AI DBA** 패널
(헤더 **AI DBA** 버튼)입니다. Connect에서 켜는 그 Bedrock 전용 AI 보조(**기본 꺼짐**)를 상시
세션-기반 우측 패널로 노출한 것으로, 대화와 스코프가 단계 이동·브라우저 새로고침·앱 재시작을
견딥니다.

챗봇 이상인 이유:

- **이 마이그레이션에 대해 무엇이든 질문.** 일반 챗 모드가 일반 문서가 아니라 실제 실행 데이터를
  근거로 답합니다.
- **read-only 진단 툴.** 답하기 위해 모델이 마이그레이션의 실제 상태를 끌어오는 툴을 호출합니다 — 행
  값도 자격증명도 절대 보지 않습니다. **Full Load** 실패(어떤 테이블이 왜 실패했는지) 진단, **CDC
  미스트리밍/ 배포 실패** 원인 설명과 **DLQ 트리아지**(테이블·SQLSTATE별 데드레터 샘플), **사전점검
  판정**(무엇이 CDC를 막고 어떻게 고치는지), **Validation** 불일치 설명, **타깃 DSQL** 카탈로그
  조회(테이블·스키마·행 수)를 할 수 있습니다.
- **단계 교차 컨텍스트.** 주요 동작이 활동 피드로 패널에 미러링되고, **라이브 Full Load 진행 카드가
  고정된 채 다른 화면에서도 계속 갱신**되며, 최근 동작이 각 답변의 근거가 됩니다.
- **"What's next?" 브리핑.** 헤더 액션이 툴 기반으로 다음에 할 일과 현재 최상위 리스크를 알려줍니다.
- **스코프 딥링크.** Cut over를 제외한 각 단계에 "이거 물어보기" 원클릭 진입이 있습니다 — Full
  Load의 실패 테이블별/격리별 도움, CDC의 드리프트+DLQ 트리아지, Validation의 "이 불일치 설명".

**안전(모든 AI 보조와 동일 모델):** 기본 꺼짐; Bedrock 전용(API 키 입력 없음); 툴은 엄격히
read-only이며 **스키마/상태/DDL/플랜 메타데이터만 보고 Full Load·CDC 행 데이터나 자격증명은 절대
보지 않습니다**; 제안한 어떤 것도 사용자의 명시적 동작 없이는 적용되지 않습니다. 권한 모델과 켜는
법은 [§2.1](02-evaluation-and-schema-conversion.md) 참조.

---

## 9.6 다음으로

- **데이터 경로 튜닝(병렬수):** [7장 — 성능과 튜닝](07-performance-and-tuning.md).
- **결론과 컷오버:** [10장 — 결론](10-conclusion.md).
- **자주 묻는 질문:** [11장 — 고객 FAQ](11-customer-faq.md).

---

**다음:** [10. 결론 →](10-conclusion.md)
