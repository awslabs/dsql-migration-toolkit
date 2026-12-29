# 9. Query Converter와 AI DBA

[사용자 매뉴얼](README.md) › 9. Query Converter와 AI DBA

_언어: [English](../en/09-query-validation.md) | **한국어** | [日本語](../ja/09-query-validation.md)_

**Query Converter**는 소스에서 쓰던 애플리케이션 쿼리를 한 번에 하나씩 Aurora DSQL용으로 변환하고,
타깃에서 테스트합니다. AI 어시스트를 켜면 **AI DBA**가 변환 결과를 검토하고 비용이 더 적은 쿼리를
제안합니다. 꼭 써야 하는 도구는 아닙니다. **Connect**에서 두 연결을 모두 확인한 뒤, 사이드바의
**Optional tools**에서 여세요.

변환과 테스트는 소스에 연결하지 않습니다. 타깃에서 `INSERT`, `UPDATE`, `DELETE`를 실행하는 일도
없습니다.

**이 페이지의 내용**

- [9.1 쿼리 변환](#91-쿼리-변환)
- [9.2 타깃에서 테스트 (읽기 전용)](#92-타깃에서-테스트-읽기-전용)
- [9.3 AI DBA로 쿼리 튜닝](#93-ai-dba로-쿼리-튜닝)
- [9.4 DSQL 쿼리 튜닝이 PostgreSQL과 다른 이유](#94-dsql-쿼리-튜닝이-postgresql과-다른-이유)
- [9.5 AI DBA — 앱 전역 어시스턴트](#95-ai-dba--앱-전역-어시스턴트)
- [9.6 다음으로](#96-다음으로)

## 9.1 쿼리 변환

Query Converter는 입력한 SQL 문을 소스의 방언(Connect에서 고른 **MySQL** 또는 **PostgreSQL**)으로 읽고,
Aurora DSQL에 맞게 고쳐 씁니다.

**쿼리를 변환하려면**

1. 먼저 Evaluation을 실행하세요([2장](02-evaluation-and-schema-conversion.md)). 그러면 Query Converter가
   컬럼 타입, 기본 키, 이름의 정확한 표기를 알게 되어 SQL 문을 더 자세히 검사합니다. Schema
   Conversion에서 타입을 바꾼 컬럼은 바꾼 타입으로 읽습니다. 기본 키를 바꿨다면 바꾼 키를 씁니다.
2. **Query Converter**를 열고 **MySQL SQL** 또는 **PostgreSQL SQL** 입력란에 SQL 문 하나를 붙여 넣으세요.
3. **Convert**를 선택하세요. 원래 SQL 문과 변환된 SQL 문이 나란히 나옵니다.
4. 그 아래에 나온 결과를 읽으세요.

   | 결과 | 의미 | 할 일 |
   |---|---|---|
   | **Converted cleanly** (`AUTO`) | 바로 테스트할 수 있습니다. 노트가 있다면 참고용입니다. | 테스트하세요([9.2](#92-타깃에서-테스트-읽기-전용)). |
   | **Manual review** (`MANUAL`) | Aurora DSQL에서 다르게 동작하거나 변환할 수 없는 부분이 있습니다. | 노트를 하나씩 읽으세요. 무엇을 확인하고 무엇으로 바꿔 쓸지 알려 줍니다. |

이 절의 나머지는 자주 쓰는 SQL 문이 어떻게 변환되는지 보여 줍니다. *검토 대상*이란 결과가
**Manual review**로 나오고, 할 일을 알려 주는 노트가 붙는다는 뜻입니다. 소스에 맞는 부분부터 보세요.

- **MySQL**: [자주 쓰는 구문](#mysql-자주-쓰는-구문), [세션 설정](#mysql-세션-설정),
  [조건과 비교](#mysql-조건과-비교), [비트 연산자](#mysql-비트-연산자와-리터럴)
- **PostgreSQL**: [검토 대상이 되는 구문](#postgresql-소스)
- **공통**: [락과 커서](#락과-커서-두-소스-공통), [트랜잭션](#트랜잭션-두-소스-공통),
  [인덱스](#create-index-두-소스-공통)

### MySQL: 자주 쓰는 구문

자주 쓰는 MySQL 구문이 Aurora DSQL에서 어떤 형태가 되는지 보여 주는 표입니다.

| MySQL | Aurora DSQL | 할 일 |
|---|---|---|
| `ON DUPLICATE KEY UPDATE` | `INSERT ... ON CONFLICT DO UPDATE`. 검토 대상입니다. | 충돌 대상(conflict target)으로 기본 키나 고유 키의 컬럼을 넣으세요. |
| `JSON_UNQUOTE(JSON_EXTRACT(...))` | `JSON_EXTRACT_PATH_TEXT`를 쓰는 식 | 없음. |
| `SELECT` 별칭을 쓰는 `HAVING`이나 `ORDER BY n IS NULL` 같은 `ORDER BY` 식 | 별칭 자리에 원래 식이 들어갑니다. | 없음. |
| `REGEXP_LIKE(s, p, 'i')` | `s ~* p`. A부터 Z까지의 글자만 대소문자를 구분하지 않습니다. | 패턴에 영문자가 아닌 다른 언어의 글자가 있으면 검토 대상입니다. 데이터도 확인하세요. 예를 들어 값 `Straße`는 이제 패턴 `strasse`와 일치하지 않습니다. |
| `SUBSTRING(s, -4)` | MySQL과 같이 마지막 4글자입니다. | 없음. `LOCATE('@', s)`처럼 0이나 음수가 될 수 있는 계산된 위치는 검토 대상입니다. 위치를 먼저 확인하는 조건을 넣으세요. |
| 문자열 앞의 문자 집합(`_utf8mb4'x'`, `N'x'`) | 뺍니다. Aurora DSQL은 UTF-8로 저장합니다. | 없음. 빼면 값이 달라지는 경우에는 검토 대상입니다. |
| `COLLATE utf8mb4_bin`, `COLLATE utf8mb4_unicode_ci` | 뺍니다. 대소문자 무시 collation은 검토 대상입니다. | 대소문자를 무시하고 비교하거나 정렬하려면 양쪽에 `LOWER()`를 쓰세요. |
| `GROUP BY a, b WITH ROLLUP` | `GROUP BY ROLLUP (a, b)`. 검토 대상입니다. | 결과를 확인하세요. 행의 순서가 중요하면 `ORDER BY`를 추가하세요. `GROUP BY`에 없는 컬럼은 `ANY_VALUE(...)`로 쓰세요. |
| `GROUP BY`에 없는, 조인한 테이블의 컬럼. `SELECT o.id, u.name ... GROUP BY o.id`의 `u.name`이 그 예입니다. | 검토 대상입니다. Aurora DSQL이 거부합니다(`42803`). | 그 컬럼을 `GROUP BY`에 추가하거나 `ANY_VALUE(...)`로 쓰세요. |
| Evaluation 실행 후: 같은 테이블의 다른 컬럼은 `GROUP BY`에 있지만 자신은 없는 컬럼. `SELECT name, COUNT(*) FROM users GROUP BY country`의 `name`이 그 예입니다. | 검토 대상입니다. 테이블의 기본 키 전체가 `GROUP BY`에 있지 않으면 Aurora DSQL이 거부합니다(`42803`). 파생 테이블, CTE, 뷰에는 기본 키가 없습니다. | 그룹마다 컬럼 값이 하나뿐이면 그 컬럼을 `GROUP BY`에 추가하세요. 그렇지 않으면 `ANY_VALUE(name)`으로 쓰세요. |
| `GROUP BY` 없이 집계와 함께 쓴 컬럼. `SELECT id, COUNT(*) FROM orders WHERE id = 5`의 `id`가 그 예입니다. | 검토 대상입니다. Aurora DSQL이 거부합니다(`42803`). | `ANY_VALUE(id)`로 쓰세요. 그 컬럼이 `ORDER BY`에 있으면 `ORDER BY`를 빼세요. 이 쿼리는 한 행만 반환합니다. |
| 선택하지 않은 컬럼으로 `ORDER BY`하는 `SELECT DISTINCT` | 검토 대상입니다. Aurora DSQL이 거부합니다(`42P10`). | 선택한 컬럼으로 정렬하거나 바깥 쿼리에서 정렬하세요. |
| Evaluation 실행 후: 문자열 컬럼의 `CAST(s AS SIGNED)`, `CAST(s AS DECIMAL(10,2))` | MySQL처럼 문자열 앞부분의 숫자를 읽는 식이 됩니다. `'12abc'`는 12, `'abc'`는 0입니다. | 없음. `ENUM`이나 `SET` 컬럼의 캐스트는 검토 대상입니다. |
| `CAST(x AS DECIMAL)` | `CAST(x AS DECIMAL(10,0))`. MySQL(`DECIMAL(10,0)`)처럼 정수로 반올림합니다. Evaluation 실행 후에는 `BIGINT` 컬럼처럼 이미 정수인 값은 `CAST(x AS DECIMAL)`로 그대로 둡니다. | 10자리를 넘는 값이 있는지 확인하세요. 그런 값에 MySQL은 9999999999를 반환합니다. Aurora DSQL에서 `DECIMAL(10,0)`이면 문장이 실패하고(`22003`), `DECIMAL`이면 모든 자릿수를 반환합니다. |
| Evaluation 실행 후: `BLOB`, `BINARY`, `VARBINARY` 컬럼에 쓴 `LEFT`, `RIGHT`, `REPLACE`, `REGEXP` 같은 문자열 함수나 패턴 비교 | 검토 대상입니다. Aurora DSQL의 이 함수는 문자열만 받습니다(`42883`). | 앞의 n바이트가 필요하면 `SUBSTRING(x FROM 1 FOR n)`으로 쓰세요. 바이트가 문자열이면 먼저 `CONVERT_FROM(x, 'UTF8')`로 디코딩하세요. |
| Evaluation 실행 후: `BLOB`, `BINARY`, `VARBINARY` 컬럼의 `MIN`이나 `MAX`, 또는 이런 컬럼을 숫자로 쓴 식(`SUM(b)`, `b + 1`, `CAST(b AS SIGNED)`) | 검토 대상입니다. Aurora DSQL이 거부합니다(`42883`, `42846`). | `MAX(b)`는 `MAX(ENCODE(b, 'hex'))`로 쓰세요. 바이트가 숫자를 적은 문자열이면 `CAST(CONVERT_FROM(b, 'UTF8') AS NUMERIC)`으로 쓰세요. |
| Evaluation 실행 후: `BLOB`, `BINARY`, `VARBINARY` 컬럼을 문자열로 잇는 `CONCAT`이나 `GROUP_CONCAT` | `CONVERT_FROM`으로 바이트를 UTF-8 문자열로 디코딩하고, 검토 대상으로 표시합니다. | 컬럼에 문자열만 들어 있는지 확인하세요. 다른 바이트가 있으면 문장이 실패합니다. |
| Evaluation 실행 후: `uuid`로 바꾼 `BINARY(16)` 컬럼의 `BIN_TO_UUID(uid)`, `UUID_TO_BIN(?)`, `UUID_TO_BIN(UUID())` | `CAST(uid AS TEXT)`, `CAST(? AS UUID)`, `GEN_RANDOM_UUID()` | 이 컬럼의 값은 16바이트가 아니라 UUID 텍스트로 바인딩하세요. |
| Evaluation 실행 후: 이런 컬럼의 `HEX(uid)`, `UNHEX(?)`, 또는 `BIN_TO_UUID(uid, 1)`처럼 두 번째 인수가 1인 호출 | 검토 대상입니다. | UUID를 36자 텍스트로 쓰세요. 방법은 노트에 나옵니다. |
| Evaluation 실행 후: 날짜 컬럼에 쓰는 `'0000-00-00'`이나 달력에 없는 날짜 | 검토 대상입니다. Aurora DSQL이 거부합니다(`22008`). | `NULL`이나 실제 날짜를 쓰세요. [MySQL의 0 날짜와 잘못된 날짜](06-limitations.md#mysql의-0-날짜와-잘못된-날짜)를 참고하세요. |
| `MATCH ... AGAINST` | 검토 대상입니다. Aurora DSQL에는 전문 검색이 없습니다. | 검색을 데이터베이스 밖으로 옮기세요. 예를 들어 Amazon OpenSearch Service를 쓸 수 있습니다. |
| `CREATE PROCEDURE`, `CREATE FUNCTION`, `CREATE TRIGGER`, `CREATE EVENT` | 검토 대상입니다. | 루틴과 트리거는 PL/pgSQL로 다시 작성하세요. 본문에 있는 SQL 문은 여기서 하나씩 변환할 수 있습니다. |

저장 프로그램 본문 안의 `COMMIT`, `ROLLBACK`, `SET`, `CREATE INDEX`는 쓴 그대로 둡니다.

**이름**

- `user`, `end`, `offset`, `do`처럼 PostgreSQL이 예약한 이름은 소문자로 바꾸고 따옴표로 감쌉니다.
  예를 들면 `"user"`입니다. Schema Conversion도 그 컬럼에 같은 이름을 붙입니다.
- Evaluation을 실행한 뒤에는 테이블과 컬럼 이름을 소스에 있는 표기대로 씁니다. 결과 컬럼의 이름은
  쿼리에 쓴 그대로입니다. 컬럼이 `User`라면 `SELECT user`는 `SELECT "User" AS user`가 됩니다.
- `AS` 뒤의 레이블은 쓴 그대로 둡니다.

**파라미터**

- `?`와 `:name`은 쓴 그대로 둡니다.
- 변환된 SQL 문이 `?` 값을 다른 순서로 받으면 검토 대상이 되고, 노트가 순서를 알려 줍니다. 예를 들어
  `LIMIT ?, ?`는 `LIMIT ? OFFSET ?`가 되므로 행 수를 먼저, 오프셋을 나중에 바인딩하세요.
- `GREATEST(a, ?)`처럼 변환된 SQL 문이 값 하나를 두 번 이상 쓰면, 그 값을 쓰는 횟수만큼 바인딩하세요. 어떤
  값인지는 노트가 알려 줍니다.

### MySQL: 세션 설정

Aurora DSQL에 대응하는 형태가 있는 `SET` 문은 다음과 같습니다.

| MySQL | Aurora DSQL |
|---|---|
| `SET NAMES utf8mb4`(또는 `utf8`), 같은 이름을 쓴 `SET CHARACTER SET` | `SET client_encoding = 'UTF8'` |
| `SET time_zone = '+09:00'` | `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE` |
| `SET time_zone = 'Asia/Seoul'` | `SET TIME ZONE 'Asia/Seoul'` |
| `SET [SESSION] TRANSACTION ISOLATION LEVEL REPEATABLE READ`, `SET transaction_isolation = 'REPEATABLE-READ'` | `SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ` |

`SET NAMES utf8mb4, time_zone = '+00:00'`처럼 여러 설정을 한 번에 지정하는 `SET`은 설정마다 하나의
`SET`으로 나눕니다. 나뉜 `SET`은 각각 따로 변환되거나 검토 대상이 됩니다. 저장 프로그램 본문 안에서는
나누지 않고 SQL 문 하나로 두며, 검토 대상입니다. 설정마다 실행할 SQL 문은 노트가 알려 줍니다.

다음은 쓴 그대로 두며, 검토 대상입니다.

- **그 밖의 MySQL 설정.** Aurora DSQL에는 `sql_mode`, `autocommit`, `foreign_key_checks`,
  `unique_checks` 같은 MySQL 시스템 변수가 없습니다.
- **다른 문자 집합.** `latin1`이 그 예입니다. 클라이언트가 UTF-8로 보내게 하세요.
- **다른 격리 수준.** Aurora DSQL은 모든 트랜잭션을 `REPEATABLE READ`로 실행합니다.
- **`SET GLOBAL`.** Aurora DSQL에는 서버 전체에 적용되는 설정이 없습니다.
- **Query Converter가 알 수 없는 시간대.** 식으로 쓴 시간대, 그리고 Evaluation이 소스의 시간대를 읽지
  못했을 때의 `SYSTEM`과 `DEFAULT`입니다.

트랜잭션 안에서 설정한 시간대는 변환되지만 검토 대상입니다. 트랜잭션이 롤백되거나 SQLSTATE 40001로
실패하면 Aurora DSQL이 이 설정을 되돌리기 때문입니다. 시간대는 새 연결을 맺을 때마다 트랜잭션 밖에서
설정하세요.

### MySQL: 조건과 비교

MySQL은 숫자를 조건으로 쓸 수 있지만 Aurora DSQL은 그렇지 않습니다. Evaluation을 실행한 뒤에는 Query
Converter가 비교식을 대신 써 줍니다. 예를 들어 `WHERE qty`는 `WHERE qty <> 0`이 됩니다. `NOT qty`,
`!qty`, `qty AND …`, `qty IS TRUE`, `IF(qty, …)`도 마찬가지입니다.

- **`TINYINT(1)` 컬럼**은 Aurora DSQL에서 boolean이므로 그대로 둡니다. identity 키이거나 그 키를 참조하는
  컬럼은 `bigint`가 되므로 비교식을 씁니다.
- **타입을 모르는 컬럼이나 숫자가 아닌 값**(문자열, 날짜, JSON)은 검토 대상입니다. 노트가 어떤 비교식을
  쓸지 알려 줍니다.
- **MySQL 5.7 소스에서 소수 값 하나만 조건으로 쓴 경우**에는 Evaluation을 실행한 뒤 검토 대상이 됩니다.
  MySQL 5.7은 이 값을 반올림하므로, 값이 0.4이면 `WHERE v`가 거짓입니다. MySQL 8.0과 Aurora DSQL은
  반올림하지 않습니다.

Aurora DSQL은 연달아 쓴 비교(`x = y < z`)와 더 큰 식 안에 있는 `!`(`!x = y`)를 거부합니다. Query
Converter는 괄호나 캐스트를 넣어 MySQL과 같은 의미를 유지합니다. Evaluation을 실행한 뒤라면
`x = y < z`는 `CAST(x = y AS INT) < z`가 됩니다. Evaluation을 실행하기 전에는, 비교 결과를 타입을 모르는
값과 함께 쓴 부분이 검토 대상이 됩니다.

MySQL은 문자열도 숫자로 읽지만 Aurora DSQL은 그렇지 않습니다. Evaluation을 실행한 뒤에는 문자열 컬럼을
숫자로 쓴 부분이 검토 대상이 됩니다. `name = 5`, `meta_value + 1`, `SUM(amount)`가 그 예입니다. 고치지
않으면 SQL 문이 실패합니다(`42883`, `42804` 또는 `22P02`).

- **문자열을 정수와 비교할 때**는 숫자를 문자열로 쓰세요. 예를 들면 `name = '5'`입니다.
- **문자열로 계산할 때**는 `CAST(amount AS NUMERIC)`으로 쓰세요. 숫자가 아닌 값이 있으면 노트에 나온
  `CASE` 식을 쓰세요.
- **`ENUM`과 `SET` 컬럼**은 MySQL에서 목록 안의 순서를 숫자로 가집니다. 비교할 때도 저장할 때도
  `status = 'paid'`처럼 값 자체를 쓰세요. Schema Conversion에서 컬럼 타입을 바꾼 경우에도 마찬가지입니다.
- **날짜나 시간을 숫자로 쓴 부분**도 검토 대상입니다. `created > 20240101`, `NOW() + 0`,
  `CAST(day AS UNSIGNED)`이 그 예입니다. 날짜는 `created > '2024-01-01'`처럼 문자열로 쓰세요. 숫자가
  필요하면 `CAST(TO_CHAR(created, 'YYYYMMDDHH24MISS') AS NUMERIC)`으로 쓰세요.

`points = '3'`처럼 숫자 컬럼을 따옴표로 감싼 숫자와 비교하는 식은 바꾸지 않아도 실행됩니다.

### MySQL: 비트 연산자와 리터럴

- **순서.** MySQL의 비트 연산자(`^`, `|`, `&`, `<<`, `>>`, `~`)를 Aurora DSQL이 다른 순서로 계산할
  곳에는 괄호를 넣습니다. 예를 들어 `2 * 3 ^ 1`은 `2 * (3 # 1)`이 됩니다.
- **크기.** 비트 연산은 MySQL처럼 64비트로 계산합니다. 그래서 `1 << 40`은 `CAST(1 AS BIGINT) << 40`이
  됩니다. `BIGINT UNSIGNED`나 `DECIMAL` 피연산자는 `BIGINT`로 캐스트합니다. `FLOAT`이나 `DOUBLE`
  피연산자는 검토 대상입니다.
- **부호.** Aurora DSQL의 `BIGINT`에는 부호가 있어서, 최상위 비트가 켜진 결과는 음수가 됩니다. 예를 들어
  `~0`은 MySQL에서 18446744073709551615이고 Aurora DSQL에서 -1입니다. `~`, 음수 피연산자, 부호를 뒤집은
  시프트 횟수(`1 << -n`)는 검토 대상입니다. 노트가 MySQL과 같은 수를 내는 식을 알려 줍니다.
- **리터럴.** Aurora DSQL에는 비트 타입이 없습니다. Evaluation을 실행한 뒤에는 숫자와 함께 쓴 비트 값
  리터럴과 16진 리터럴(`b'101'`, `x'1F'`, `0x1F`)이 숫자가 됩니다. 예를 들어 `BIT(1)` 컬럼의
  `active = b'1'`은 `active = 1`이 됩니다. `BINARY`, `VARBINARY`, `BLOB` 컬럼과 함께 쓰면 `bytea` 문자열이
  됩니다. 그 밖의 리터럴은 검토 대상이며, 노트가 대신 쓸 숫자나 `bytea` 문자열을 알려 줍니다.

> [!IMPORTANT]
> 데이터에 따라 결과가 달라지는 다음 경우는 **검토 대상으로 나오지 않습니다**. 직접 확인하세요.
>
> - 음수가 들어 있는 컬럼에 쓴 `|`, `^`, `>>`.
> - 컬럼 값을 최상위 비트까지 밀어 올리는 시프트.
> - 음수이거나 64 이상이 될 수 있는 시프트 횟수.
> - 9223372036854775808 이상의 값이 들어 있는 `BIGINT UNSIGNED`나 `DECIMAL` 컬럼에 쓴 비트 연산자. 이때는
>   SQL 문이 범위 초과(out-of-range) 오류로 실패합니다.

### PostgreSQL 소스

PostgreSQL 쿼리는 대부분 Aurora DSQL에서 그대로 실행됩니다. 그래서 바로
[타깃에서 테스트](#92-타깃에서-테스트-읽기-전용)해도 되는 경우가 많습니다. 바꿀 부분이 없는 SQL 문은 쓴 그대로
돌려줍니다. Query Converter가 검토 대상으로 알리거나 고쳐 쓰는 구문은 다음과 같습니다.

| PostgreSQL | 처리 결과 | 할 일 |
|---|---|---|
| `session_replication_role`, `work_mem`처럼 세션에서 설정할 수 없는 파라미터의 `SET`이나 `set_config()` | 검토 대상입니다. | 대개는 빼면 됩니다. 노트가 할 일을 알려 줍니다. |
| 모든 `SET TRANSACTION`, 그리고 `REPEATABLE READ`가 아닌 격리 수준을 쓴 `BEGIN` | 검토 대상입니다. | 격리 수준을 빼세요. |
| 비트 문자열(`B'...'`, `X'...'`) | 검토 대상입니다. Aurora DSQL에는 비트 타입이 없습니다. | 비트를 텍스트(`'10101'`)나 숫자로 쓰세요. |
| `C`, `POSIX`, `default`가 아닌 collation을 쓴 `COLLATE` | 검토 대상입니다. Aurora DSQL에 없는 collation입니다. `CREATE TABLE`과 `ADD COLUMN`에서는 뺍니다. | `COLLATE`를 빼세요. 그러면 텍스트를 코드 포인트 순서로 비교하고 정렬합니다. |
| 유니코드 이스케이프 식별자(`U&"..."`) | 변환하지 않으며, 검토 대상입니다. | 이름을 실제 문자로 쓰세요. |
| `CREATE FUNCTION`, `CREATE PROCEDURE`, `CREATE TRIGGER` | 쓴 그대로 둡니다. Aurora DSQL이 거부하는 종류는 검토 대상입니다. | 노트를 따르세요. |

SQL 문에서 바꿀 부분이 하나라도 있으면 문 전체를 다시 쓰므로 공백과 대소문자도 달라질 수 있습니다. 문자열
리터럴의 값은 바뀌지 않지만, 표기가 달라지는 경우가 있습니다.

- 이스케이프 문자열(`E'...'`, `U&'...'`)은 그대로 복사합니다. `LIKE`, `ILIKE`, `SIMILAR TO`의 `ESCAPE`
  뒤에서도 같습니다. 다음 줄의 `'...'`로 이어지면 그 사이의 줄바꿈과 주석도 남깁니다.
- 그 밖의 문자열이 다음 줄로 이어지면 하나로 합칩니다. 예를 들어 `'2024-01-'` 다음 줄에 `'01'`이 있으면
  `'2024-01-01'`이 됩니다.
- 루틴 본문 밖의 달러 인용 문자열은 일반 따옴표 문자열이 됩니다.

리터럴, 파라미터, 함수 호출이 원래와 달라지면 검토 대상이 됩니다. 두 SQL 문을 비교해서 변환된 SQL 문을 바로잡은
뒤에 쓰세요.

Query Converter가 읽지 못하는 SQL 문이라도 `SELECT`나 DDL 하나라면 **Test on target**으로 쓴 그대로 보낼 수
있습니다. `SELECT`는 실행하지 않고 실행 계획만 세웁니다.

### 락과 커서 (두 소스 공통)

Aurora DSQL은 락을 잡지 않으므로 기다리는 SQL 문이 없습니다. 대신 트랜잭션을 커밋할 때, 그 트랜잭션이
쓰거나 `FOR UPDATE`로 조회한 행을 검사합니다. 다른 트랜잭션이 그중 하나라도 먼저 바꿨다면 커밋이
SQLSTATE 40001로 실패합니다. 이때는 애플리케이션이 트랜잭션을 다시 시도해야 합니다. 아래 표의 SQL 문은 모두
검토 대상입니다.

| 원래 SQL 문 | 처리 결과 | 할 일 |
|---|---|---|
| `SELECT ... FOR UPDATE` | 그대로 둡니다. | SQLSTATE 40001이 나면 트랜잭션을 다시 시도하세요. 행이 없는지 확인한 뒤 insert하는 로직이라면 고유 키를 추가하세요. Aurora DSQL은 조회된 행만 검사하며, 다른 트랜잭션의 insert를 막는 갭 락이 없습니다. |
| `FOR SHARE`, `LOCK IN SHARE MODE`, `FOR NO KEY UPDATE` | `FOR UPDATE`로 바꿉니다. | 충돌이 늘어날 수 있으니 재시도로 처리하세요. |
| `SKIP LOCKED` | 그대로 두지만, 건너뛰는 행이 없습니다. | 워커들이 같은 행을 받게 되므로 작업을 나누는 방식을 바꾸세요. |
| `NOWAIT` | 그대로 두지만, 실패하는 일이 없습니다. | `NOWAIT`의 오류가 날 것으로 기대하는 로직을 두지 마세요. |
| 집계, `GROUP BY`, `DISTINCT`, 윈도 함수, `UNION`과 함께 쓴 행 락, 또는 외부 조인에서 `OF` 없이 쓴 행 락 | 그대로 두지만, Aurora DSQL이 거부합니다. | 노트에 나온 형태로 바꾸세요. |
| `LOCK TABLES`, `LOCK`, `pg_advisory_lock()` | 그대로 두지만, 실행하면 실패합니다. | 노트를 따르세요. |
| `DECLARE ... CURSOR` | 그대로 두지만, 실행하면 실패합니다. | 커서 없이 쿼리만 실행하세요. 결과가 크면 키를 기준으로 페이지를 나눠 읽으세요. |

### 트랜잭션 (두 소스 공통)

- `COMMIT AND CHAIN`은 `COMMIT; BEGIN`이 되고, `ROLLBACK AND CHAIN`은 `ROLLBACK; BEGIN`이 됩니다. `WORK`가
  있어도 같습니다. PostgreSQL의 `END AND CHAIN`과 `ABORT AND CHAIN`도 같은 방식으로 바꿉니다.
- `AND NO CHAIN`과 MySQL의 `NO RELEASE`는 동작에 영향이 없으므로 뺍니다.
- MySQL의 `RELEASE`는 연결까지 닫습니다. 이 부분은 빼며, 검토 대상입니다. 연결은 애플리케이션에서
  닫으세요.

### CREATE INDEX (두 소스 공통)

`CREATE INDEX`는 Aurora DSQL이 받는 유일한 형태인 `CREATE INDEX ASYNC`가 됩니다. 이 SQL 문은 바로 작업 ID를
돌려주고, 인덱스는 백그라운드에서 만들어집니다. 완료를 기다리려면
`CALL sys.wait_for_job('<job id>')`를 실행하세요.

다음은 Aurora DSQL이 거부하고 인덱스에도 필요하지 않으므로 뺍니다.

- **PostgreSQL**: `USING btree`, `ASC` / `DESC`, `CONCURRENTLY`, `COLLATE "C"`, 연산자 클래스(operator
  class), `WITH (...)`, `TABLESPACE`, `ON ONLY`
- **MySQL**: `USING BTREE`, `ALGORITHM`, `LOCK`

다음은 검토 대상입니다.

- B-tree가 아닌 인덱스 방식, `FULLTEXT` 인덱스, `SPATIAL` 인덱스.
- 8개를 넘는 키 컬럼.
- Aurora DSQL이 인덱싱할 수 없는 타입의 키 컬럼. Evaluation을 실행해야 확인할 수 있습니다.
- MySQL의 접두사(prefix) 키.
- 스키마가 붙은 인덱스 이름.
- C가 아닌 키 collation.

## 9.2 타깃에서 테스트 (읽기 전용)

**Test on target**은 변환된 SQL 문을 Aurora DSQL이 받아들이는지 확인합니다. SQL 문의 종류에 따라 하는 일이
다릅니다.

| SQL 문 | 테스트가 하는 일 |
|---|---|
| `SELECT` | `EXPLAIN`으로 실행 계획만 세웁니다. 쿼리는 실행하지 않습니다. |
| **Run EXPLAIN ANALYZE (+ DPU cost)** 옵션을 켠 `SELECT` | 쿼리를 실행합니다. 실제 소요 시간, 행 수, DPU 비용을 보여 줍니다. DPU(Distributed Processing Unit)는 Aurora DSQL의 과금 단위입니다. |
| DDL | 트랜잭션 안에서 실행하고 항상 롤백합니다. |
| `INSERT`, `UPDATE`, `DELETE`, 그리고 `SET` 같은 그 밖의 SQL 문 | 테스트하지 않습니다. |

> [!WARNING]
> `EXPLAIN ANALYZE`는 타깃에서 쿼리를 실행하며 DPU를 사용합니다. `SELECT`가 `nextval()`이나 직접 만든
> 함수처럼 데이터를 바꾸는 함수를 호출하면 그 변경이 남습니다. 이런 쿼리에서는 옵션을 꺼 두세요.

**쿼리를 테스트하려면**

1. 쿼리를 변환하세요.
2. 쿼리에 스키마 없이 쓴 테이블(`FROM orders`)이 있으면 **Test against schema**를
   확인하세요([스키마 선택](#스키마-선택)).
3. 실제 소요 시간과 DPU 비용을 보려면 **Run EXPLAIN ANALYZE (+ DPU cost)** 옵션을 켜세요.
4. **Test on target**을 선택하고 결과를 읽으세요.
   - **Runs on Aurora DSQL**: 아래에 실행 계획이 나옵니다. 읽는 방법은
     [9.4](#94-dsql-쿼리-튜닝이-postgresql과-다른-이유)에 있습니다.
   - **Aurora DSQL rejected the statement**: 아래에 오류와 SQLSTATE가 나옵니다.
   - **Could not connect to Aurora DSQL**: SQL 문을 테스트하지 못했습니다.

### 스키마 선택

**Test against schema**에는 테이블이 있는 타깃 스키마가 나옵니다. 스키마 없이 쓴 테이블은 여기서 고른
스키마에서 먼저 찾고, 없으면 `public`에서 찾습니다.

- **MySQL 소스**: 기본값은 연결한 데이터베이스와 이름이 같은 스키마입니다. Schema Conversion이 테이블을
  만드는 곳이므로 바꿀 일이 거의 없습니다.
- **PostgreSQL 소스**: `public`처럼 테이블이 있는 스키마를 고르세요. 기본값은 데이터베이스 이름이며, 타깃에
  스키마가 하나뿐이면 그 스키마입니다.

SQLSTATE **42P01**(`relation "…" does not exist`)은 테스트한 스키마에 그 테이블이 없다는 뜻입니다. 맞는
스키마를 골라 다시 테스트하세요. 어느 스키마에도 테이블이 없다면 Schema Conversion을 먼저 적용하세요.

## 9.3 AI DBA로 쿼리 튜닝

AI DBA는 비용이 더 적은 쿼리를 제안하고, 얼마나 줄었는지 타깃에서 측정합니다. 이 기능에는 AI 어시스트가
필요합니다. AI 어시스트는 기본적으로 꺼져 있습니다. 켜는 방법은
[§2.5](02-evaluation-and-schema-conversion.md#25-ai-어시스트-선택)에 있습니다.

**쿼리를 튜닝하려면**

1. `SELECT`를 변환하세요. 그런 다음 **Run EXPLAIN ANALYZE (+ DPU cost)** 옵션을 켜고 **Test on target**을
   선택하세요. 이 옵션이 꺼져 있으면 비교할 비용이 없습니다.
2. 테스트를 통과하면 **Tune with AI DBA**를 선택하세요. 버튼에는 *now ≈ 0.03 DPU*처럼 현재 비용이 나옵니다.
   **AI DBA** 패널이 열리고, 고쳐 쓴 쿼리와 바뀐 점, 비용이 줄어드는 이유가 나옵니다.
3. 답변 아래의 **Test rewrite on target**을 선택하세요. 도구가 고쳐 쓴 쿼리를 `EXPLAIN ANALYZE`로 실행하고,
   AI DBA가 전후 DPU를 알려 줍니다. 효과가 없었다면 다른 쿼리를 요청하세요.
4. 고쳐 쓴 쿼리가 원래 쿼리와 같은 행을 돌려주는지 확인하세요. AI DBA는 결과를 바꾸지 말라는 지시를
   받지만, 테스트가 측정하는 것은 비용뿐입니다.
5. 고쳐 쓴 쿼리를 애플리케이션에 복사하세요. 여기서 다시 테스트하려면 편집기에 붙여 넣으세요.

AI DBA가 인덱스를 제안하기도 합니다. **Test rewrite on target**은 그 인덱스를 만들지 않으므로, 측정한
비용은 인덱스가 없을 때의 값입니다.

### AI DBA로 쿼리 검토/수정

변환이 올바른지 물어보는 버튼입니다. 테스트를 통과하지 않아도 쓸 수 있습니다.

- **Review with AI DBA**는 변환된 SQL 문이 맞는지 묻습니다.
- 타깃이 SQL 문을 거부하면 이 버튼이 **Fix with AI DBA**로 바뀝니다. 오류의 원인을 설명하고 고친 쿼리를
  제안합니다.

AI DBA가 제안한 내용은 자동으로 적용되지 않습니다.

## 9.4 DSQL 쿼리 튜닝이 PostgreSQL과 다른 이유

Aurora DSQL은 컴퓨트와 스토리지가 분리되어 있습니다. 스토리지가 컴퓨트로 보내는 행이 많을수록 지연 시간과
DPU 비용이 늘어납니다. 따라서 빠른 쿼리는 **데이터를 적게 옮기는** 쿼리입니다. 비교할 때는 `cost=` 숫자가
아니라 `EXPLAIN ANALYZE`에 나오는 DPU를 보세요.

### 실행 계획 읽기

필터를 어디서 처리하느냐에 따라 옮기는 데이터의 양이 달라집니다. 좋은 것부터 정리하면 다음과 같습니다.

| 실행 계획에 나오는 항목 | 의미 | 개선 방법 |
|---|---|---|
| `Index Cond` | 스토리지가 조건에 맞는 키 범위만 읽습니다. | 목표로 삼을 형태입니다. |
| 스토리지 노드 아래의 `Filters` | 스토리지가 행을 읽되, 조건에 맞는 행만 보냅니다. | 그 컬럼을 인덱스 키로 만드세요. |
| 스캔 맨 위의 `Filter` | 행이 컴퓨트로 넘어온 뒤에야 조건을 검사합니다. | 그 컬럼을 인덱스의 키나 `INCLUDE`에 추가하세요. |

스캔 유형은 테이블을 어떻게 읽는지 보여 줍니다.

| 스캔 | 의미 | 개선 방법 |
|---|---|---|
| **Index Only Scan** | 쿼리에 필요한 컬럼이 모두 인덱스에 있습니다. | 가장 좋은 유형입니다. 다만 `Index Cond`가 없으면 인덱스 전체를 읽으므로, 필터에 맞는 인덱스를 추가하세요. |
| **Index Scan** | 인덱스에 없는 컬럼을 **Storage Lookup** 노드가 테이블에서 가져옵니다. | 그 컬럼을 인덱스의 `INCLUDE`에 추가하세요. |
| **Full Scan** | 테이블 전체를 읽습니다. 대개 테이블에 기본 키가 없는 경우입니다. | 필터에 맞는 인덱스를 추가하세요. |

테이블은 기본 키 순서로 저장되며, 기본 키 인덱스에 모든 컬럼이 들어 있습니다. 그래서 기본 키의 앞쪽
컬럼으로 거르는 필터는 비용이 적습니다. 기본 키를 무엇으로 정하느냐도 PostgreSQL에서보다 더 중요합니다.

### 비용을 줄이는 일반적인 방법

- `SELECT *` 대신 필요한 컬럼만 조회하세요.
- 인덱스를 쓸 수 없는 `LIKE '%x%'`는 피하세요. 앞부분이 정해진 패턴(`LIKE 'x%'`)은 인덱스를 쓸 수 있습니다.
- `INCLUDE` 컬럼을 추가해, 쿼리에 필요한 컬럼이 모두 인덱스에 있게 하세요.
- 조인에서 한 테이블의 필터가 다른 테이블에도 성립한다면, 그 테이블에도 같은 필터를 쓰세요.
- `ORDER BY … LIMIT`에서는 CTE에서 인덱스 컬럼만으로 행을 먼저 찾고, 나머지 컬럼은 그 뒤에 조인해서
  가져오세요.
- UUID처럼 무작위로 분산되는 키를 쓰는 편이 좋습니다. `AUTO_INCREMENT`, `IDENTITY`, 시퀀스, 타임스탬프처럼
  계속 증가하는 키는 모든 insert를 한곳으로 몰리게 합니다.

`VACUUM`, `REINDEX`, `fillfactor` 같은 PostgreSQL 유지 관리 작업은 필요하지 않습니다. `ANALYZE`는 Aurora
DSQL이 백그라운드에서 실행합니다. 실행 계획의 예상 행 수가 실제와 크게 다르면 그 테이블에 `ANALYZE`를 직접
실행하세요.

## 9.5 AI DBA — 앱 전역 어시스턴트

AI 어시스트를 켜면([§2.5](02-evaluation-and-schema-conversion.md#25-ai-어시스트-선택)) 모든 화면에서 같은
**AI DBA** 패널을 쓸 수 있습니다. 페이지 헤더의 **AI DBA**로 열고, 마이그레이션에 대해 무엇이든 물어보세요.
현재 상태를 바탕으로 답합니다.

| 알고 싶은 것 | 선택할 것 |
|---|---|
| 다음에 할 일과 가장 큰 위험 | 페이지 헤더의 **What's next?** |
| 특정 항목, 실패한 테이블, CDC 오류, 불일치에 대한 도움말 | 그 옆의 AI 버튼. **Ask AI DBA**나 **Explain with AI**가 그 예입니다. Cut over를 제외한 모든 단계에 있습니다. |

AI DBA가 조회할 수 있는 정보는 다음과 같습니다.

- Full Load에서 실패한 테이블과 그 이유
- CDC가 스트리밍하지 않는 이유, 또는 CDC 배포가 실패한 이유
- CDC가 적용하지 못한 변경의 오류(테이블과 SQLSTATE별)
- 진행을 막는 사전 요구사항과 해결 방법
- Validation이 불일치를 보고한 이유
- 타깃의 테이블, 컬럼, 행 수

패널에는 최근에 한 작업과 실행 중인 Full Load의 진행 상황도 나옵니다. 단계를 옮기거나, 브라우저를 새로
고치거나, 앱을 다시 시작해도 대화는 남아 있습니다. 새로 고치거나 다시 시작한 뒤에 특정 쿼리나 테이블에
대한 대화를 이어 가려면 그 항목의 버튼으로 다시 여세요. 그 전까지 패널은 일반 대화로 이어집니다.

**AI DBA가 볼 수 있는 것과 할 수 있는 것**

- Amazon Bedrock에서만 실행되며, 도구의 AWS 자격증명을 씁니다. API 키는 없습니다.
- 조회는 읽기 전용입니다. 스키마, 상태, DDL, 오류를 돌려주며 자격증명은 절대 돌려주지 않습니다.
- 오류에는 Aurora DSQL이 거부한 값이 들어 있을 수 있습니다. 화면에는 그 값이 보이지만, 도구는 오류를 AI
  DBA에 보내기 전에 값을 지웁니다.
- Validation에서는 일치하지 않는 테이블의 누락된 키와 초과된 키도 각각 최대 5개씩 받습니다. 이 키는 항상
  정수입니다.
- Query Converter에서는 쿼리와 실행 계획, 오류도 받습니다. 쿼리에 민감한 값이 있으면 먼저 다른 값으로
  바꾸세요.
- 변경을 스스로 적용하는 일은 없습니다.

## 9.6 다음으로

- 데이터를 더 빨리 적재하려면: [7장 — 성능과 튜닝](07-performance-and-tuning.md)
- 마이그레이션을 마무리하고 cut over하려면: [10장 — Cut over](10-cut-over.md)
- 자주 묻는 질문: [11장 — 고객 FAQ](11-customer-faq.md)

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [8. 테스트 및 검증](08-testing-and-verification.md) | [10. Cut over](10-cut-over.md) |
