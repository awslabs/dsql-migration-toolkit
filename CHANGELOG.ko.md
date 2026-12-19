# 변경 이력 (Changelog)

_언어: [English](CHANGELOG.md) | **한국어** | [日本語](CHANGELOG.ja.md)_

이 프로젝트의 주요 변경 사항을 기록합니다. [유의적 버전(semver)](https://semver.org/)을
따르며, 버그 수정은 패치 릴리스로 올립니다.

## v0.1.594

Query Converter를 거쳐도 쿼리의 의미가 더 많이 유지되고, 뷰, PostgreSQL domain, 루틴, 트리거의 평가를 바로잡은 릴리스입니다. Query Converter는 PostgreSQL이 예약한 MySQL 이름(`user`, `end`, `offset` 등)을 따옴표로 감싸고, PostgreSQL의 `E'...'`나 `U&'...'` 문자열을 작성된 그대로 두며, MySQL의 `SET time_zone`을 `SET TIME ZONE`으로 쓰고, `savepoint`라는 이름의 세이브포인트에 대한 `RELEASE`와 `ROLLBACK TO`를 유지하며, 산술이나 흔한 함수가 외부 조인을 내부 조인으로 만들 때 더 이상 행 잠금을 거부된다고 표시하지 않습니다. MySQL 뷰는 컬럼 목록을 유지하고 가질 수 없는 행 잠금으로 더 이상 표시되지 않으며, PostgreSQL 뷰의 `FOR SHARE`나 `FOR NO KEY UPDATE`는 `FOR UPDATE`로 씁니다. 다른 domain을 기반으로 한 PostgreSQL domain은 최종적으로 기반으로 하는 타입으로 평가되고, domain 컬럼은 기본 타입의 크기 검사를 받으며, Validation은 정수 타입을 기반으로 한 domain인 키를 대조합니다. 길이가 없는 PostgreSQL `varchar`는 `text`로 만들어집니다. SQL이나 PL/pgSQL이 아닌 언어로 작성된 PostgreSQL 루틴은 **Unsupported**이며, `TRUNCATE`에서 실행되는 트리거는 `DELETE` 트리거로 바꾸는 방법을 안내받습니다. ECS Fargate 앱 스택은 이미지만 업데이트하면 되고, CDC 인프라는 다시 배포할 것이 없습니다.

### 변경

- **길이가 없는 PostgreSQL `character varying`은 `text`로 만들어집니다.** PostgreSQL은 두 타입을 똑같이 다루지만 Aurora DSQL은 그런 `varchar`의 값을 65,535바이트로, `text`의 값을 1 MiB로 제한하므로, 그 사이 크기의 값은 소스에 있는데도 Full Load에서 격리되고 CDC에서 데드레터가 되었습니다. 이제 Schema Conversion은 그 컬럼을 `text`로 만들고, 그런 컬럼의 이름을 밝히는 노트를 테이블마다 하나 붙입니다(권고이며, 테이블의 평가는 바뀌지 않습니다). 쿼리에서는 차이가 없지만, 타입을 다시 읽는 도구(`information_schema`, ORM의 스키마 덤프)는 `text`로 보고하며, 그 컬럼을 `RETURN QUERY`로 `character varying` 결과로 돌려주는 PL/pgSQL 함수에는 `::varchar` 캐스트가 필요합니다. Evaluation의 `OVERSIZED_LOB`은 그런 컬럼에 *created as text*라는 표시와 1 MiB 한도를 붙이고(예전에는 65,535바이트라고 했습니다), Fix target schema도 그런 컬럼을 `text`로 추가하며 그 노트를 정보로 보여 줍니다. 길이를 선언한 컬럼(`varchar(20)`), 배열, 길이 없는 `bpchar`, 길이 없는 `varchar`를 기반으로 한 domain은 그대로입니다. PostgreSQL 13, 16, 18 소스에서 도구의 Evaluation, Schema Conversion, Apply로 라이브 검증했습니다: 길이가 없는 `varchar`는 `text`로 만들어져 200 KB 값을 받았고, `varchar(20)`은 타입을 유지했으며, PostgreSQL 16 소스에서 Full Load가 그런 컬럼의 200 KB 값을 적재했습니다. Aurora DSQL에서 길이가 없는 `varchar`는 67,200바이트의 무작위 값을 거부했습니다(54000).
- **`dsql_migrator`를 import하는 프로그램을 위한 새 공개 이름**(기존 시그니처는 그대로 동작합니다. 없어진 이름은 업그레이드 참고에 있습니다):
  - `dsql_migrator.core.query_converter`: `CODE_TIME_ZONE`. 그리고 `QueryConverter`는 선택적 키워드 인자 `server_settings`(Evaluation이 읽는 소스의 서버 설정)를 받으며, 이를 바탕으로 `SET time_zone = SYSTEM`이나 `DEFAULT`를 그것이 가리키는 시간대로 씁니다. `dsql_migrator.core.source_time_zone`: `SourceZone.set_statement()`와 `SourceZone.set_clause()`. `dsql_migrator.core.pg_names`: `PG_RESERVED_WORDS`와 `pg_quote_if_needed(name)`.
  - `dsql_migrator.core.converter`: PostgreSQL 뷰의 텍스트를 각 `FOR SHARE` / `FOR NO KEY UPDATE`를 `FOR UPDATE`로 쓴 형태로, 다시 쓴 절들과 함께 돌려주는 `pg_view_lock_rewrite(definition)`, 그리고 `pg_view_lock_note(clause)`. `dsql_migrator.core.assessor_postgres`: `PgViewRowLockRule`.
  - `dsql_migrator.core.models.ColumnDef.inner_domains`(컬럼 자신의 domain 아래에 있는 domain들, 가장 안쪽부터)와 `ColumnDef.domain_not_null`. 둘 다 비어 있으면 저장하는 페이로드에서 빠집니다. `dsql_migrator.core.converter_postgres`: `pg_value_limit_type(column)`과 `pg_is_unbounded_varchar(pg_type)`. `dsql_migrator.core.prerequisites`: `value_limit_type(column, applied="")`. `dsql_migrator.core.assessor`: `pg_not_null_domain_sentence(names)`. `dsql_migrator.core.column_exclusion`에는 거부 사유 `B5`(*NOT NULL domain*)와 함께 `not_null_domain_blocks(column, applied="")`, `ExclusionContext.applied_types`가 있고, `dsql_migrator.ui.data_migration.lob_exclusion_candidates`는 선택적 키워드 전용(keyword-only) 인자 `offerable`(기본값 `True`. `False`면 NOT NULL domain 컬럼을 포함해 측정할 컬럼을 돌려줍니다)과 `applied`(테이블별 적용된 변환)를 받으며, `dsql_migrator.core.cdc_schema_evolve.AddColumnStep`에는 `informational`이 있습니다.
  - `dsql_migrator.core.assessor`: `trigger_finding_parts(trigger, *, is_postgres)`와 `truncate_trigger_finding_texts()`. AI DBA의 `list_unsupported_objects` 도구에 `triggers_without_dsql_form`이 더해졌고, `get_source_object_detail`은 루틴이나 트리거의 `unsupported_kind`를 알려 줍니다.

### 수정

- **`savepoint`라는 이름의 세이브포인트가 `RELEASE`와 `ROLLBACK TO`를 유지합니다.** PostgreSQL의 `RELEASE savepoint`는 Aurora DSQL에서 구문 오류인 `RELEASE AS savepoint`가 되었습니다. 더 나쁘게는, `ROLLBACK [WORK | TRANSACTION] TO savepoint`와 따옴표로 감싼 형태(PostgreSQL의 `ROLLBACK TO "savepoint"`, MySQL의 ``ROLLBACK TO `savepoint` ``)가 그냥 `ROLLBACK`이 되어, 세이브포인트로 돌아가는 대신 트랜잭션 전체를 되돌렸습니다. 모두 Automatic으로 평가되었습니다. 이제 붙여 넣은 블록 안에서도 `RELEASE SAVEPOINT savepoint`와 `ROLLBACK TO savepoint`(따옴표로 감쌌던 경우 `ROLLBACK TO "savepoint"`)로 쓰며 Automatic입니다. v0.1.593은 `ROLLBACK TO [SAVEPOINT]`가 원래 그대로 통과한다고 했는데, 다른 이름에서는 실제로 그랬습니다. 라이브 검증했습니다: `savepoint`라는 세이브포인트가 있는 MySQL과 PostgreSQL 블록을 Query Converter가 변환한 결과가 Aurora DSQL에서 실행되었고, `ROLLBACK TO savepoint` 뒤에는 세이브포인트 전에 삽입한 행만 남았습니다.
- **PostgreSQL의 이스케이프 문자열이 Query Converter에서 더 이상 값이 바뀌지 않습니다.** `E'a\\b'`(세 문자 `a\b`)는 `e'a\b'`(`a`와 백스페이스)로 쓰이고 Automatic으로 평가되었습니다: 경로, 정규식(`E'^\\d+$'`), `LIKE` 패턴은 다른 행과 일치했고, `INSERT`는 다른 데이터를 썼으며, `E'\\'`는 끝나지 않는 문자열이 되었습니다. 이제 `E'...'` 문자열은 작성된 그대로 둡니다(`E'it\'s'`도 그렇습니다. 예전에는 같은 값인 `e'it''s'`로 썼습니다). 유니코드 이스케이프 문자열(`UESCAPE`가 있든 없든 `U&'d\0061t'`)도 마찬가지입니다: 예전에는 `U & '...'`, 즉 컬럼 `u`와 문자열로 쓰여 Automatic으로 평가되었는데도 Aurora DSQL에서 실패했고, `UESCAPE`가 있으면 아예 읽지 못했습니다. 같은 식으로 잘못 읽던 유니코드 이스케이프 식별자(`U&"d\0061t"`)는 이제 Review needed이며, 이름을 그 문자들로 쓰라고 안내합니다. **Test rewrite on target**이 AI DBA의 대화에 돌려주는 내용은 실행한 쿼리를 리터럴이 작성된 그대로인 채로 보여 줍니다. 라이브 검증했습니다: `E'a\\b'`, `E'it\'s'`, `E'C:\\dir'`, `E'^\\d+$'`, `E'\\x4142'::bytea`와 `U&'...'`(`UESCAPE`가 있는 것도)를 Query Converter가 변환한 결과가 Aurora DSQL에서 실행되어 소스와 같은 값을 냈습니다. Aurora DSQL은 `standard_conforming_strings`가 켜져 있고 바꾸는 것을 거부합니다(0A000).
- **Query Converter가 PostgreSQL이 예약한 MySQL 이름(`user`, `end`, `offset`, `do`, `only`, `session_user` 등)을 따옴표로 감쌉니다.** 그런 이름은 그대로 Automatic으로 변환되었습니다. 그러면 Aurora DSQL이 구문 오류(42601)로 거부하거나, `user`, `session_user`, `current_schema`라면 SQL 함수로 읽었습니다: `SELECT user FROM accounts`는 컬럼 대신 롤의 이름을 돌려주었고, **Test on target**도 이를 통과시켰습니다. MySQL 소스에서 PostgreSQL은 예약했지만 MySQL은 예약하지 않은 단어인, 따옴표 없는 테이블, 컬럼, 별칭, `WITH` 이름은 컬럼 목록, `USING`, `FOR UPDATE OF`, 점 뒤에서도 이제 소문자로 따옴표로 감싸 씁니다(`"user"`. 소스가 `user`로 쓰는 컬럼에 Schema Conversion이 붙이는 이름입니다). Evaluation을 실행한 뒤에는, Evaluation이 나열한 테이블의 컬럼은 그 이름이 그 컬럼만 가리킬 수 있는 곳에서 소스의 철자대로 쓰고, 결과 컬럼은 MySQL이 레이블을 붙이는 것처럼 쿼리가 준 이름을 유지합니다(`User` 컬럼에 대한 `SELECT user`는 `SELECT "User" AS user`가 됩니다). Aurora DSQL이 작성된 그대로 받아들이는 `AS` 뒤의 레이블(`SELECT id AS user`)은 그대로 두며, 대문자가 들어간 이름은 `MIXED_CASE_NAME` 노트를 유지합니다. `ROW_LOCK_REFUSED` 노트가 제안하는 `OF` 목록도 그런 이름을 따옴표로 감쌉니다(`OF "end"`). 선택 목록에 있는 MySQL 5.7의 이름 `intersect`, `except`, `lateral`은 다른 쿼리로 Automatic 변환되었는데(`SELECT id, intersect FROM t`가 `SELECT id INTERSECT SELECT * FROM t`가 되었습니다), 이제 Review needed이며 노트가 백쿼트로 감싸 쓰라고 안내합니다. PostgreSQL 소스는 그대로입니다. 라이브 검증했습니다: 컬럼 `user`, `end`, `offset`, `do`, `ORDER BY`의 별칭 `user`, 테이블 별칭 `do`, `FOR UPDATE`와 함께 쓴 테이블 별칭 `end`, `WITH user`, `UPDATE … SET user`가 있는 MySQL 쿼리를 Query Converter가 변환한 결과가 Aurora DSQL에서 실행되었고, Aurora DSQL에서 따옴표 없는 `SELECT user FROM t`는 컬럼이 아니라 롤 이름을 돌려줍니다.
- **MySQL의 `SET time_zone`을 Aurora DSQL의 `SET TIME ZONE`으로 씁니다.** `SET time_zone = '+09:00'`(그리고 `SET SESSION`, `SET LOCAL`, `@@time_zone`, `@@session.time_zone`, 백쿼트로 감싸거나 대문자로 쓴 이름, `:=`)은 그대로 Automatic으로 변환되었고, `time_zone` 파라미터가 없는 Aurora DSQL에서 실패했습니다(42704). mysqldump의 철자인 `SET TIME_ZONE`은 잘못된 `MIXED_CASE_NAME` 노트도 받았습니다.
  - 고정 오프셋은 이제 `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE`으로 씁니다(`'+9:00'`은 자릿수를 채웁니다). PostgreSQL은 `SET TIME ZONE '+09:00'`을 POSIX 시간대, 즉 UTC-09:00으로 읽기 때문입니다. UTC나 0 오프셋은 `SET TIME ZONE 'UTC'`입니다. 시간대 이름은 `SET TIME ZONE 'Asia/Seoul'`이며, tzdata가 링크로 정의한 이름은 Schema Conversion이 소스의 시간대를 쓰는 것처럼 그 링크가 가리키는 시간대로 쓰고(`US/Eastern`은 `America/New_York`), tzdata의 `posix/` 사본은 그 시간대 자체로 씁니다. 이들은 Automatic이며, 주석과 붙여 넣은 블록 안의 위치를 유지합니다. MySQL의 `SET LOCAL time_zone`은 세션의 시간대를 설정하므로, 트랜잭션이 끝날 때까지만 유지되는 PostgreSQL의 `SET LOCAL`로는 결코 쓰지 않습니다.
  - 작성된 그대로 두고 새 코드 `TIME_ZONE`과 함께 Review needed로 평가하며, 각각 써야 할 문장을 알려 주는 경우: 가리키는 시간대를 모르는 `SYSTEM`이나 `DEFAULT`, 변수나 그 밖의 식, 범위를 벗어난 오프셋, tzdata에 없는 이름(`'foo'`), `SET GLOBAL`, `PERSIST`, `PERSIST_ONLY`, `@@global.time_zone`(Aurora DSQL에는 서버 전체 설정이 없으므로, 애플리케이션이 새 연결마다 시간대를 설정합니다), 그리고 다른 변수도 함께 설정하는 `SET`입니다. Evaluation이 소스의 서버 설정을 읽은 뒤에는, `SYSTEM`은 서버의 시간대가 UTC일 때 그 시간대로, `DEFAULT`는 전역 `time_zone`으로 씁니다.
  - 붙여 넣은 블록의 트랜잭션 안에 있는 `SET time_zone`은 여전히 `SET TIME ZONE`으로 쓰지만, 이제 Review needed 노트가 붙습니다: MySQL은 트랜잭션이 롤백되어도 시간대를 유지하지만, Aurora DSQL은 PostgreSQL처럼 커밋되지 않은 트랜잭션(`ROLLBACK`, 또는 40001로 실패한 `COMMIT`)에서 한 `SET`을 되돌리므로, 시간대는 트랜잭션 밖에서, 새 연결마다 설정하세요.

  라이브 검증했습니다: `SET time_zone = '+09:00'`, `'-05:30'`, `'Asia/Seoul'`, `'posix/Asia/Seoul'`과 `SET @@session.time_zone = 'UTC'`를 Query Converter가 변환한 결과가 Aurora DSQL에서 실행되어 소스가 지정한 시간대를 설정했습니다. Aurora DSQL은 `SET TIME ZONE 'posix/Asia/Seoul'`과 `'foo'`를 거부하며(22023), `'foo'`는 `TIME_ZONE`으로 표시되었습니다.
- **조인을 내부 조인으로 만드는 `WHERE` 조건이 산술이나 흔한 함수를 거칠 때, Query Converter가 외부 조인의 MySQL 행 잠금을 더 이상 거부된다고 표시하지 않습니다**(v0.1.593의 알려진 문제). NULL 쪽에 건 `b.x + 1 = 2`, `ABS(b.x) = 1`, `LOWER(b.s) = 'a'`, `LENGTH(b.s) > 0`, `SUBSTR(b.s, 1, 1) = 'A'`, `YEAR(b.d) = 2026`, `ROUND(b.x, 1) = 1`, `MOD(b.x, 2) = 1`, `b.x / 2 = 1`, `b.x DIV 2 = 1`, `CONCAT(b.s, 'x') = 'Ax'`, `(b.x = 1) IS TRUE`, `b.flag IS FALSE` 같은 조건은 일치하는 행이 없을 때 그쪽이 받는 NULL 행에서 결코 참이 되지 않으므로, PostgreSQL은, 따라서 Aurora DSQL도 그 조인을 내부 조인으로 계획하고 잠금을 작성된 그대로 실행합니다. 내부 조인의 `ON`에 있는 그런 조건(`JOIN v c ON c.k = b.x + 1`)도 마찬가지입니다. 그런 쿼리는 대신 쓸 형태와 함께 `ROW_LOCK_REFUSED` 노트를 받았지만, 이제 `ROW_LOCK_OCC`를 받습니다. `COALESCE`, `IFNULL`, `NULLIF`, `CASE`, `IF`, `GREATEST`, `LEAST`, `CONCAT_WS`, `<=>`, `IS NULL`, `IS NOT TRUE`는 Aurora DSQL에서처럼 여전히 조인을 외부 조인으로 남기고 잠금은 거부되며, 외부 조인 자신의 `ON`에 있는 그런 조건도 마찬가지입니다. 변환된 SQL은 그대로입니다.
  - **NULL 쪽에 건 일부 잠금은 PostgreSQL의 규칙이, 따라서 Aurora DSQL이 거부하는데도 실행할 수 있다고 표시되었습니다. 이제 대신 쓸 형태와 함께 `ROW_LOCK_REFUSED`를 받습니다:** `= ALL (SELECT …)`이나 `<> ALL (SELECT …)`, 또는 `NOT (… = ANY (SELECT …))`가 있는 조건, `b.x = 1 IS NULL`처럼 괄호 없이 `IS NULL`이나 `IS NOT` 검사 앞에 쓴 비교(MySQL과 Aurora DSQL 모두 `(b.x = 1) IS NULL`로 읽습니다), 그리고 `b.x = NULL`, `b.x IN (NULL)`, `b.x BETWEEN NULL AND 2`, `b.x = 10 / 0` 같은 `NULL`이나 0으로 나눈 값과의 비교(PostgreSQL이 조인을 판단하기 전에 NULL로 접습니다)입니다.

  라이브 검증했습니다: 행 잠금과 외부 조인이 있는 MySQL 쿼리 112개(도구 자체 테스트의 쿼리)를 Query Converter로 변환해 Aurora DSQL에서 실행했습니다. 판정(작성된 그대로 거부되는지 여부)은 106개에서 Aurora DSQL과 일치했고, 실행된다고 판정한 쿼리 중 거부된 것은 없었습니다. Aurora DSQL이 실행한 4개는 거부된다고 판정했고(`TRIM`, `REGEXP`, `DATE_ADD`, 상관 `EXISTS`를 거치는 조건으로, 알려진 문제에 있습니다), 2개는 다른 이유로 실패했습니다(42804, 정수를 `IS NOT TRUE`로 검사; 그중 하나는 `IS NOT` 알려진 문제입니다).
- **MySQL 뷰가 가질 수 없는 행 잠금으로 더 이상 표시되지 않습니다.** 뷰 안에 잠금 절처럼 읽히는 문자열이나 컬럼 이름(`select 'wait for update'`, `'lock in share mode'`, `for update`라는 이름의 컬럼)이 있으면 그 뷰는 Review needed(`VIEW_UNSUPPORTED_SQL`)가 되었고, 있지도 않은 잠금을 유지하라는 안내를 받았습니다. MySQL은 깊이에 상관없이 행 잠금을 빼고 뷰를 저장하므로, Evaluation은 MySQL 뷰에서 더 이상 잠금을 찾지 않으며 그런 뷰는 Automatic입니다. 뷰의 다른 항목(`LAST_INSERT_ID()`, 트리거나 루틴 호출)은 그대로입니다. 라이브 검증했습니다: MySQL 5.7, 8.0, 8.4는 `FOR UPDATE`나 `LOCK IN SHARE MODE`를 붙여 작성한 뷰를(최상위, 파생 테이블, `IN` 서브쿼리, `WITH` 안에서) 잠금 없이 저장했고, MySQL 8.0 소스에서 도구의 Evaluation, Schema Conversion, Apply로 잠금처럼 보이는 텍스트가 있는 뷰와 잠금 없이 저장된 뷰가 Automatic으로 평가되어 Aurora DSQL에 만들어졌습니다.
- **MySQL 뷰의 컬럼 목록이 유지됩니다.** `CREATE VIEW v (a, b) AS SELECT id, x FROM t`는 Aurora DSQL에서 컬럼이 `id`와 `x`인 뷰가 되었고 Automatic으로 평가되었습니다: 뷰 자신의 컬럼 이름으로 하는 쿼리가 실패했고(42703), 그 이름으로 그 뷰를 읽는 뷰의 Apply도 실패했습니다. 이제 목록을 MySQL이 선언한 대로, 뷰 이름 뒤와 `WITH (…)` 옵션 앞에 씁니다(`CREATE VIEW "d"."v" ("a", "b") AS …`). 도구가 만드는 모든 컬럼처럼 각 이름은 철자대로 따옴표로 감쌉니다. 처음 63바이트가 같은 두 이름이 있는 목록은 Aurora DSQL이 한 이름으로 잘라 버리므로(42701), 그 뷰는 Review needed(Evaluation에서 `VIEW_NOT_CONVERTED`)가 되며, 뷰의 타깃 DDL에서 이름을 바꾸라고 안내합니다. MySQL 8.0 소스에서 도구의 Evaluation, Schema Conversion, Apply로 라이브 검증했습니다: 컬럼 목록이 있는 뷰(이름에 `Mixed Name`과 `user`가 포함)가 Aurora DSQL에 만들어져 선언된 이름으로 조회되었고, 한 뷰의 `check_option`과 다른 뷰의 `security_invoker`도 유지되었습니다.
- **정의에 `FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 PostgreSQL 뷰는 `FOR UPDATE`로 변환되고 Review needed로 평가됩니다**(`VIEW_ROW_LOCK_REWRITTEN`, Evaluation과 Schema Conversion에서. v0.1.593의 알려진 문제). 예전에는 작성된 그대로 복사되어 Automatic으로 평가되었습니다: Aurora DSQL은 그 뷰를 만들지만 그 뷰에서 하는 모든 `SELECT`가 실패합니다(0A000). 그런 절은 서브쿼리 안에 있어도 각각 `OF` 목록과 `NOWAIT`이나 `SKIP LOCKED`를 유지한 채 `FOR UPDATE`로 씁니다. Aurora DSQL이 실행하는 `FOR KEY SHARE`와 `FOR UPDATE`는 그대로 두며, 정의의 나머지 부분은 여전히 PostgreSQL이 저장한 대로 복사합니다. 노트는 Query Converter의 노트처럼 `FOR UPDATE`로 달라지는 점을 알려 줍니다: `FOR SHARE`라면 같은 행을 뷰를 통해 읽는 두 트랜잭션이 이제 충돌하고, 그 행을 외래 키로 참조하는 행을 동시에 삽입하거나 갱신해도 충돌합니다(같은 키를 가진 행이 존재하는지만 중요하다면 뷰의 타깃 DDL에 대신 `FOR KEY SHARE`를 쓰세요). `FOR NO KEY UPDATE`라면 이제 다른 트랜잭션이 그 행에 건 `FOR KEY SHARE`와도 충돌하며, 그 행을 참조하는 외래 키에 대해 Aurora DSQL이 커밋 시점에 하는 검사도 여기에 포함됩니다. `NOWAIT`이나 `SKIP LOCKED`가 있으면 Aurora DSQL에서는 아무것도 바꾸지 않는다는 내용이 더해집니다. PostgreSQL 13, 16, 18 소스에서 도구의 Evaluation, Schema Conversion, Apply로 라이브 검증했습니다: `FOR SHARE`와 `FOR NO KEY UPDATE`가 있는 뷰(`OF` 목록, `NOWAIT`, `SKIP LOCKED`, 절 두 개, 서브쿼리 안)는 Review needed로 평가되어 `FOR UPDATE`로 쓰였고, `FOR KEY SHARE` 뷰와 `SUBSTRING(… FOR …)`이 있는 뷰는 Automatic으로 작성된 그대로 복사되었으며, 여덟 뷰 모두 Aurora DSQL에서 행을 돌려주었습니다. Aurora DSQL에서 `FOR NO KEY UPDATE`를 작성된 그대로 둔 뷰는 모든 `SELECT`가 실패합니다(0A000).
- **PostgreSQL domain 컬럼이 Aurora DSQL의 1 MiB 값 한도를 기본 타입으로 검사받습니다.** `text`, `bytea`, `json`, `jsonb`를 기반으로 한 domain은 `OVERSIZED_LOB` 항목도, Schema Conversion 노트도, Data Migration 제외 팝업의 제안도, 크기 검사도 없었으므로, 1 MiB를 넘는 값은 격리되거나 데드레터가 된 행으로만 드러났습니다. 이제 네 가지를 모두 받으며, 기본 타입의 컬럼처럼 평가되고 domain과 함께 표시됩니다(`body (app.big_text, a domain over text, limit 1 MiB)`). `json`이나 `jsonb`를 기반으로 한 domain은 텍스트로 측정하고, 길이 없는 `varchar`를 기반으로 한 domain은 65,535바이트 한도를 유지합니다. 이제 Schema Conversion 노트도 `OVERSIZED_LOB` 항목처럼 각 컬럼을 그 한도와 함께 표시합니다. 예전에는 모든 컬럼에 1 MiB라고 했으며, 4,096바이트까지만 담는 길이 없는 `bpchar`도 그랬습니다. 자신의 domain이나 그 domain이 기반으로 하는 domain이 `NOT NULL`인 컬럼은 사전 점검의 크기 검사로 측정하지만 제외 대상으로 제안하지 않으며, 그 컬럼의 제외는 거부됩니다(*NOT NULL domain*): 직접 입력한 `exclude` 규칙은 차단된 것으로 표시되고 저장되지 않으며, 그 컬럼에 대해 저장된 항목은 데이터가 옮겨지기 전에 적재 시작을 막습니다. 제외는 domain의 NOT NULL이 아니라 컬럼 자신의 NOT NULL을 없애므로 모든 행이 실패하기 때문입니다(23502). `OVERSIZED_LOB` 항목, Schema Conversion 노트, 크기 검사의 안내도 이를 알려 주며, Schema Conversion의 타깃 DDL에서 컬럼 타입을 domain이 기반으로 하는 타입으로 바꾸면 제외할 수 있다고 안내합니다: 제외 제안, 거부, 크기 검사의 안내는 적용된 DDL을 따릅니다. 라이브 검증했습니다: Aurora DSQL은 `text`나 `bytea`를 기반으로 한 domain에서 1 MiB를 넘는 값을 거부했습니다(54000). PostgreSQL 13, 16, 18 소스에서 도구로, domain이 `NOT NULL`인 컬럼은 제외 대상으로 제안되지 않으면서도 크기 점검에서는 측정되었고, 같은 테이블의 그렇지 않은 컬럼은 제안되었습니다.
- **최종적으로 기반으로 하는 타입을 Aurora DSQL이 지원하면, 다른 domain을 기반으로 한 PostgreSQL domain은 Unsupported가 아니라 Review needed입니다.** Evaluation은 domain의 기본 타입을 한 단계만 읽었으므로, `app.work_email`(`app.email`을 기반으로 한 domain이고, `app.email`은 `text`를 기반으로 한 domain) 컬럼은 도구가 읽지 못한 타입(Unsupported)으로 판정되었고, Schema Conversion은 그 컬럼에 걸린 인덱스를 빼 버렸으며, Full Load는 domain이 결국 `jsonb`나 `interval`에 이르는 컬럼을 네이티브로 읽어 JSON `null`이 SQL NULL이 되고 개월이 일로 바뀌었습니다. 이제 Evaluation은 소스에서 체인 전체를 16단계까지 읽습니다: 항목은 체인을 밝히고(*a domain over app.email, itself a domain over text*), `CREATE SCHEMA IF NOT EXISTS`와 `CREATE DOMAIN` 문을 안쪽부터 알려 주거나, 컬럼을 domain들이 기반으로 하는 타입으로 바꾸고 모든 domain의 CHECK를 다시 더하라고 안내합니다. 키, 인덱스, Full Load는 그 타입을 따릅니다. Aurora DSQL에 없는 타입(`money` 등)을 기반으로 한 체인은 여전히 Unsupported이고, 도구가 아는 타입까지 따라갈 수 없는 체인(enum을 기반으로 하거나 16단계보다 깊은 경우)도 마찬가지이며, 컬럼의 타입을 바꾸라고 안내합니다. PostgreSQL 13, 16, 18 소스에서 도구의 Evaluation, Schema Conversion, Apply로 라이브 검증했습니다: 2단계와 3단계 domain 체인(CHECK가 있는 `varchar(20)` domain 기반, `jsonb` 기반, `text`를 기반으로 한 `NOT NULL` domain 기반)을 끝까지 읽었고, domain을 안쪽부터 만든 뒤 테이블이 적용되었으며, 안쪽 domain의 CHECK가 바깥 domain을 통해서도 적용되었고(23514), `NOT NULL` domain은 NULL을 거부했습니다(23502). PostgreSQL 16 소스에서 Full Load는 `jsonb`와 `interval`을 기반으로 한 2단계 domain 컬럼에서 JSON `null`과 개월(`1 mon`, `2 mons 3 days`)을 유지했고, CHECKSUM Validation이 일치했습니다.
- **기본 키가 정수 타입을 기반으로 한 PostgreSQL domain인 테이블에서 Validation이 키를 대조하므로,** 불일치가 있으면 빠진 키와 남는 키가 나열됩니다. 예전에는 그런 테이블을 대조하지 않았고, 보고서는 대상이 아니라고 했습니다. 다른 타입을 기반으로 한 domain은 여전히 행 수와 체크섬으로만 비교합니다. PostgreSQL 16 소스에서 라이브 검증했습니다: `bigint`를 기반으로 한 domain이 키인 테이블의 행 하나를 Aurora DSQL에서 지운 뒤, Validation이 불일치와 함께 누락된 키를 보고했습니다.
- **SQL이나 PL/pgSQL이 아닌 언어로 작성된 PostgreSQL 함수나 프로시저는 Unsupported(`PROC_PLPGSQL`, 작업량 Significant)이며, 그 언어를 밝힙니다.** PL/Perl, PL/Python, PL/v8, C, `internal` 루틴은 PL/pgSQL 루틴처럼 Review needed(작업량 Medium)로 평가되어 그대로 다시 만들라는 안내를 받았지만, Aurora DSQL은 함수와 프로시저를 `LANGUAGE sql`과 `LANGUAGE plpgsql`로만 만들고 다른 언어는 거부하므로, 준비도 점수가 마이그레이션을 실제보다 낫게 보여 주었습니다. 이제 Evaluation이 각 루틴의 언어를 읽습니다: 그런 루틴은 *This LANGUAGE plperl function has no Aurora DSQL form*을 받고, PL/pgSQL로(쿼리 하나라면 `LANGUAGE sql`로) 다시 작성하고 그 언어 자체가 필요한 로직(C 라이브러리, Python이나 Perl 모듈)은 애플리케이션으로 옮기라고 안내받습니다. 집계 함수와 윈도 함수는 예전처럼 평가됩니다. PostgreSQL 13, 16, 18 소스에서 라이브 검증했습니다: `LANGUAGE internal` 함수는 Unsupported(Significant), SQL과 PL/pgSQL 함수는 Review needed(Medium)로 평가되었고, 집계 함수는 이전과 같이 평가되었습니다.
- **`TRUNCATE`에서 실행되는 PostgreSQL 트리거는 대신할 방법을 안내받습니다(`TRIGGER_UNSUPPORTED`, Review needed, 작업량 Medium).** 예전에는 다른 트리거처럼 평가되어(작업량 Simple) 정의대로 다시 만들라는 안내를 받았고, `TRUNCATE` 트리거는 Aurora DSQL에 해당하는 형태가 없다는 말이 끝에 덧붙었을 뿐이었지만, Aurora DSQL에는 `TRUNCATE`가 없어 그런 트리거를 거부합니다. 이제 Evaluation이 각 트리거의 `TRUNCATE` 이벤트를, 단독이든 다른 이벤트와 함께든 읽습니다. `TRUNCATE`를 거부하기만 하는 트리거는 대신할 것이 필요 없습니다. 그렇지 않으면 항목은 그 로직을 같은 타이밍의 문장 수준 `DELETE` 트리거에 넣으라고 안내합니다(다른 이벤트에서도 실행되는 트리거는 `OR TRUNCATE` 없이 그 이벤트들에 대해 다시 만듭니다): 애플리케이션은 한 트랜잭션에 최대 3,000행씩 `DELETE`로 행을 지우므로 트리거는 배치마다 한 번 실행되고, `DELETE`는 테이블의 행 수준 `DELETE` 트리거도 실행하며, 트리거는 다른 모든 `DELETE`에서도 실행되므로, 그 로직은 테이블을 비우는 삭제에서만 동작하게 하거나(`AFTER` 트리거는 테이블이 이제 비었는지 확인할 수 있습니다) 애플리케이션에서 실행해야 합니다. 라이브 검증했습니다: Aurora DSQL은 `AFTER TRUNCATE`와 `AFTER INSERT OR TRUNCATE` 트리거를 거부했고(0A000, *TRUNCATE triggers not supported*) 문장 수준 `BEFORE DELETE` 트리거는 만들었으며, PostgreSQL 13, 16, 18 소스에서 두 `TRUNCATE` 트리거는 Review needed(Medium), 행 수준 트리거는 Review needed(Simple)로 평가되었습니다.
- **다른 PostgreSQL 트리거의 안내가 그 트리거 함수를 밝힙니다.** 예전에는 함수가 PL/pgSQL이 아닌 트리거는 Aurora DSQL에 해당하는 형태가 없다고 했습니다. 이제 Evaluation이 그 함수를 언어 때문에 Unsupported로 평가하면 먼저 트리거 함수를 PL/pgSQL로 다시 작성하라고 안내하고, PostgreSQL의 기본 제공 트리거 함수(`suppress_redundant_updates_trigger()` 등)는 Aurora DSQL에 있지만 목록에 없는 다른 함수(확장의 함수, 또는 이 마이그레이션에 포함되지 않은 스키마의 함수)는 없다고 알려 줍니다: PL/pgSQL로 작성해 먼저 만들거나, 그 로직을 애플리케이션으로 옮기세요. 라이브 검증했습니다: `tsvector_update_trigger()`와 `suppress_redundant_updates_trigger()`는 Aurora DSQL에 있습니다.
- **Schema Conversion의 노트와 변환 리포트가 이 루틴과 트리거를 Evaluation과 같게 평가하고 표현하며, 생성된 DDL 위의 *Some source objects are not migrated* 배너와 AI DBA도 마찬가지입니다**(AI DBA의 변환 요약, `list_unsupported_objects` 도구, 객체를 다시 만들 때 전달받는 내용). 배너는 정의대로 다시 만드는 트리거와 따로 *TRUNCATE trigger(s)*를, 그리고 *routine(s) with no Aurora DSQL form*(집계 함수나 윈도 함수, 또는 다른 언어로 작성된 루틴)을 세고, 각각 어떻게 해야 하는지 알려 줍니다.

### 알려진 문제

- **여전히 이전 버전부터: Aurora DSQL에서 `text`로 저장한 PostgreSQL `inet` 기본 키는 CDC와 함께 쓸 수 없습니다**(v0.1.592의 알려진 문제). 도구가 Full load + CDC에서 이를 경고하지만(v0.1.593부터), 그런 키를 바꾸지는 않습니다: 키는 `inet`으로 두고, 이전 버전이 그 키를 `text`로 만든 테이블은 다시 만드세요(**Drop & reload**가 이 버전의 DDL로 만듭니다). CDC가 그 테이블을 스트리밍한다면 0.1.592 이상 버전이 배포한 CDC 인프라에서 하세요.
- **Query Converter는 여전히 Aurora DSQL이 실행하는 외부 조인의 MySQL 행 잠금을 거부된다고 표시할 수 있습니다.** 조인을 내부 조인으로 만드는 `WHERE` 조건이 `TRIM(b.s) = 'a'`, `b.s REGEXP '^A'`, `DATE_ADD(b.d, INTERVAL 1 DAY) > …`처럼 도구가 세지 않는 함수를 거치거나, 상관 `EXISTS`를 거치는 경우입니다. 그런 쿼리는 대신 쓸 형태와 함께 `ROW_LOCK_REFUSED` 노트를 받습니다. 어느 쪽이든 SQL은 작성된 그대로 두므로, NULL 쪽에 건 조건이 NULL이 아닌 값에서만 참이 될 수 있다면 그 노트는 무시하세요.
- **Evaluation을 실행하기 전에는(또는 Evaluation이 나열하지 않은 테이블이거나, 그 이름이 둘 이상의 컬럼을 가리킬 수 있는 곳에서는), 소스가 대문자로 쓰는 예약어가 소문자로 쓰입니다.** `User` 컬럼에 대한 `SELECT user`는 `SELECT "user"`로 쓰이고, Aurora DSQL은 이를 거부합니다(42703. 예전에는 아무 말 없이 롤의 이름을 돌려주었습니다). Evaluation을 먼저 실행하거나, 스키마의 철자대로 이름을 따옴표로 감싸세요.
- **Query Converter는 여전히 MySQL의 `x = y IS NOT NULL`(또는 `IS NOT TRUE`, `IS NOT FALSE`)을 `x = NOT y IS NULL`로 쓰고 Automatic으로 평가합니다.** Aurora DSQL은 이를 MySQL의 `(x = y) IS NOT NULL`이 아니라 `x = (NOT (y IS NULL))`로 읽고, `t.x > 1 IS NOT FALSE`는 실패하는 `t.x > NOT 1 IS FALSE`가 됩니다. 비교를 괄호로 묶으세요: `(x = y) IS NOT NULL`.
- **`ROLLBACK AND CHAIN`은 여전히 `ROLLBACK`으로 쓰이고 Automatic으로 평가되므로,** 그 뒤에 새 트랜잭션이 시작되지 않습니다: 이어지는 `BEGIN`을 직접 쓰세요.
- **그 밖의 MySQL 세션 `SET`(`sql_mode`, `NAMES`, `autocommit`, `foreign_key_checks`)은 여전히 그대로 Automatic으로 변환됩니다.** Aurora DSQL에는 `sql_mode`, `autocommit`, `foreign_key_checks` 설정이 없고 MySQL의 문자 집합 이름(`utf8mb4`)도 모르며, 대문자 형태(`SET SQL_MODE`)는 잘못된 `MIXED_CASE_NAME` 노트를 받습니다. 애플리케이션의 연결 설정에서 이들을 빼세요.
- **길이 없는 `varchar`를 기반으로 한 PostgreSQL domain은 Aurora DSQL에서 `varchar`의 65,535바이트 한도를 유지합니다.** domain을 소스에서처럼 만들기 때문입니다. 값이 그보다 길 수 있다면 Aurora DSQL에서 그 domain을 `text`를 기반으로 만드세요.
- **Data Migration 단계의 PostgreSQL CDC 사전 점검은 소스의 카탈로그를 domain 한 단계까지만 읽습니다.** CDC가 전달할 수 없는 타입을 기반으로 한 다른 domain 위에 만든 domain의 컬럼은 표시하지 않습니다. 체인 전체를 읽는 Evaluation의 CDC 검사는 표시합니다.
- **PostgreSQL의 `LIKE … ESCAPE E'\\'`와 다음 줄로 이어지는 `E'...'` 문자열은 여전히 Query Converter가 읽지 못합니다**(예전처럼 Review needed).

### 문서

- **매뉴얼이 이 변경 사항을 따릅니다:** [§9.1](docs/manual/ko/09-query-validation.md#91-쿼리-변환)은 PostgreSQL이 예약한 MySQL 이름을 따옴표로 감싼다는 것(Evaluation을 실행한 뒤에는 소스의 철자대로, 결과 컬럼은 이름을 유지한 채), `SET time_zone`을 어떻게 쓰고 언제 표시하는지, PostgreSQL 문자열 리터럴은 작성된 그대로 두고 유니코드 이스케이프 식별자는 표시한다는 것을 설명합니다. 2장에서 뷰 항목은 MySQL 뷰의 컬럼 목록이 유지되고 PostgreSQL 뷰의 `FOR SHARE`나 `FOR NO KEY UPDATE`는 `FOR UPDATE`로 쓴다는 것을 설명하고, 요약 표와 타입 매핑([§2.3](docs/manual/ko/02-evaluation-and-schema-conversion.md#23-타입-매핑-참조))에는 길이 없는 `varchar`(`text`로 만들어짐) 행이 생겼으며, domain 행은 다른 domain을 기반으로 한 domain이 최종적으로 기반으로 하는 타입으로 평가되고(domain은 안쪽부터 만듭니다) 기본 타입의 크기 검사를 받는다고 설명합니다. [§2.4](docs/manual/ko/02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)에는 `VIEW_ROW_LOCK_REWRITTEN`, 다른 언어로 작성된 루틴, `TRUNCATE` 트리거 행이 생겼고 domain 행은 체인을 밝히며, *소스 시간대와 서버 설정*은 고정 오프셋의 `INTERVAL` 형태를 알려 줍니다. 5장은 정수 타입을 기반으로 한 domain인 키도 대조한다고 설명합니다. [§6.1](docs/manual/ko/06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)과 FAQ Q20은 다른 언어로 작성된 루틴과 `TRUNCATE` 트리거를, FAQ Q19는 길이 없는 `varchar`를 밝힙니다. 13장의 §13.4는 *NOT NULL domain* 거부를 나열하고, [§13.5](docs/manual/ko/13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)는 후보에 큰 타입을 기반으로 한 domain이 들어가고 키 컬럼과 domain이 `NOT NULL`인 컬럼은(타깃 DDL이 다른 타입을 주지 않는 한) 빠진다고 설명하며, 이제 §4.5와 FAQ Q24가 그곳으로 링크합니다.
- 영어·한국어·일본어 모두 반영했습니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이미지만 업데이트하면 됩니다. `ContainerImageUri`를 0.1.594 이미지로 설정하세요.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다. 이 릴리스의 이미지로 ECS Fargate에서 라이브 검증했습니다: MySQL 8.0 소스에서 Evaluation, Schema Conversion, Apply, Full Load와 테이블을 삭제하고 다시 적재한 두 번째 Full Load, 엄격한 CHECKSUM Validation을, PostgreSQL 17 소스에서 네트워크 타입을 포함해 같은 단계와 적재된 행 위에 추가하는 두 번째 Full Load(모든 행을 건너뜀), 엄격한 CHECKSUM Validation을 실행했습니다.
- **단일 EC2 호스트: 할 일이 없습니다.** `deploy/cloudformation-ec2.yaml`은 그대로입니다. 호스트는 처음 부팅할 때 받은 코드를 계속 쓰므로, 이 릴리스로 시작한 호스트에서만 이 릴리스가 동작합니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 싱크 플러그인은 여전히 v58이고, CDC 스택 템플릿은 그대로입니다.
- **Evaluation과 Schema Conversion을 다시 실행하세요.** 저장된 세션은 복원할 때 이 버전의 규칙으로 다시 평가되므로 MySQL 뷰의 잠금처럼 보이는 텍스트, PostgreSQL 뷰의 잠금, 한 단계짜리 domain의 크기 검사는 바로 반영되지만, 루틴의 언어, 트리거의 `TRUNCATE` 이벤트, domain 체인, domain이 `NOT NULL`인지는 소스에서 읽는 것이라 Evaluation을 다시 실행해야 나타납니다(그 전까지는 다른 domain을 기반으로 한 domain이 여전히 Unsupported이고, domain이 `NOT NULL`인 컬럼이 여전히 제외 대상으로 제안됩니다). MySQL 뷰의 컬럼 목록과 `text`로 만드는 길이 없는 PostgreSQL `varchar`는 Schema Conversion을 다시 실행하면 DDL에 나타납니다.
- **이 릴리스가 DDL을 바꾸는 곳에서는 이전 버전이 적용한 것을 다시 적용하세요.** Apply는 **Replace existing objects**를 고르지 않으면 Aurora DSQL에 이미 있는 객체를 그대로 둡니다. 이전 버전이 적용한, 컬럼 목록이 있는 MySQL 뷰는 선택 목록의 컬럼 이름을 유지합니다: 그 뷰를 읽는 뷰들과 함께 골라 **Replace existing objects**로 적용하세요. 이전 버전이 적용한, `FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 PostgreSQL 뷰는 Aurora DSQL에서 여전히 모든 `SELECT`가 실패합니다: **Replace existing objects**로 다시 적용하세요. 이전 버전이 길이 없는 `varchar`로 만든 테이블은 테이블을 다시 만들 때까지(**Drop & reload**, 또는 **Replace existing objects**를 고른 Apply) 그 타입을 유지합니다. 그때까지는, Schema Conversion을 다시 실행한 뒤라면 크기 검사와 제외 팝업이 그런 컬럼을 `text`(1 MiB)로 다루지만 Aurora DSQL의 테이블은 여전히 `varchar`(65,535바이트)이므로, 검사에 의지하기 전에 테이블을 다시 만드세요.
- **`dsql_migrator`를 import하는 프로그램:**
  - v0.1.593의 `VIEW_LOCK_REWRITTEN_NOTE`와 `view_lock_refused_note`가 `dsql_migrator.core.mysql_view_sql`과 `dsql_migrator.core.converter`에서 없어졌습니다: 실제 MySQL 뷰는 이에 이르지 않았습니다. `rewrite_unsupported_lock_strength`와 `row_lock_refusal`은 남아 있습니다.
  - Query Converter는 PostgreSQL이 예약한 MySQL 이름을 따옴표로 감싸 쓰고(`"user"`), PostgreSQL의 `E'...'` 문자열을 작성된 그대로 두며(`E'it\'s'`는 `E'it\'s'` 그대로입니다. 예전에는 같은 값인 `e'it''s'`였습니다), MySQL의 `SET time_zone`을 `SET TIME ZONE …`으로 쓰거나 새 코드 `TIME_ZONE`으로 표시하고, 조인을 내부 조인으로 만드는 위의 조건에는 `ROW_LOCK_REFUSED` 대신 `ROW_LOCK_OCC`를(그리고 `ALL`, `IS`, `NULL` 조건에는 `ROW_LOCK_OCC` 대신 `ROW_LOCK_REFUSED`를) 줍니다. 선택 목록에 따옴표 없는 `intersect`, `except`, `lateral`이 있는 MySQL 쿼리는 파싱 오류입니다.
- **따로 옮길 것이 없고, v0.1.593으로 되돌릴 수 있습니다.** v0.1.593은 같은 Full Load 기록, 저장된 세션, 버킷을 읽습니다. 이 버전이 저장한 세션은 `inner_domains`와 `domain_not_null` 없이 복원되므로(앱 로그가 그 필드 이름을 남깁니다), v0.1.593은 다른 domain을 기반으로 한 domain을 이 버전이 읽은 타입으로 평가해, 그곳에서 Evaluation을 다시 실행해 다시 Unsupported로 평가할 때까지 컬럼 자신의 domain에 대한 `CREATE DOMAIN` 문만 안내하는 Review needed로 둡니다. 다른 언어로 작성된 루틴에는 집계 함수의 문구를 주고, `TRUNCATE` 트리거는 다른 트리거처럼 평가하며, 길이 없는 `varchar`는 `varchar`로 만들고, 새 노트나 거부는 하나도 주지 않습니다.

## v0.1.593

도구가 만드는 SQL을 지금의 Aurora DSQL이 실행하는 방식에 맞춘 릴리스입니다. Query Converter의 행 잠금 노트가 Aurora DSQL의 낙관적 동시성 제어를 따릅니다: `SELECT ... FOR UPDATE`는 어떤 `WHERE` 절이든, 조인을 거쳐도 그대로 두고, Aurora DSQL이 거부하는 `FOR SHARE`(MySQL의 `LOCK IN SHARE MODE`)와 `FOR NO KEY UPDATE`는 `FOR UPDATE`로 씁니다. `SAVEPOINT`와 `RELEASE SAVEPOINT`는 Query Converter를 그대로 통과합니다. PostgreSQL의 domain 컬럼은 **Unsupported** 대신 **Review needed**(먼저 Aurora DSQL에 domain을 만듭니다)이며, 그 컬럼에 걸린 인덱스도 만들어집니다. `WITH CHECK OPTION`이 붙은 MySQL 뷰는 더 이상 Automatic으로 평가되면서 적용에 실패하는 DDL이 되지 않으며, 뷰의 체크 옵션과 `SQL SECURITY INVOKER`(PostgreSQL에서는 그 옵션)가 유지됩니다. PostgreSQL 소스의 Full load + CDC는 `inet` 기본 키가 Aurora DSQL에서 `text`이면 경고합니다. Cut over의 롤백 안내는 애플리케이션을 전환하기 전에 특정 시점 복구를 켜라고 알려 줍니다. ECS Fargate 앱 스택은 이미지만 업데이트하면 되고, CDC 인프라는 다시 배포할 것이 없습니다.

### 변경

- **Query Converter의 행 잠금 노트가 Aurora DSQL의 낙관적 동시성 제어를 따릅니다.** 예전에는 모든 `SELECT ... FOR UPDATE`를 Aurora DSQL에 이제는 없는 규칙(`FOR UPDATE`는 기본 키 전체가 같음 조건으로 걸린 테이블 하나에만)으로 표시했고, Aurora DSQL이 거부하는 `FOR SHARE`와 MySQL의 `LOCK IN SHARE MODE`는 Automatic으로 변환했으며, 괄호로 묶은 쿼리나 `UNION`에 걸린 잠금은 살펴보지 않았습니다. 이제 잠금 절마다 Review needed 노트가 하나씩 붙습니다.
  - `FOR UPDATE`와 `FOR KEY SHARE`는 그대로 둡니다(`ROW_LOCK_OCC`). Aurora DSQL은 잠금을 걸지 않으므로 아무것도 기다리지 않습니다: 커밋 시점에 선택한 행을 검사해, 충돌하는 변경이 먼저 커밋되었으면 트랜잭션을 SQLSTATE 40001로 실패시키므로(`FOR KEY SHARE`라면 그 행의 삭제, 키 컬럼 변경, `FOR UPDATE`만 충돌합니다), 애플리케이션이 트랜잭션 전체를 재시도합니다. MySQL 소스라면 노트에 쿼리가 반환한 행만 검사한다는 내용이 더해집니다: MySQL의 갭 락이 더 이상 다른 트랜잭션의 삽입을 막지 않으므로, 확인 후 삽입(check-then-insert)에는 고유 키나, 두 트랜잭션이 모두 `FOR UPDATE`로 선택하는 행이 필요합니다.
  - `FOR SHARE`, `LOCK IN SHARE MODE`, `FOR NO KEY UPDATE`는 `FOR UPDATE`로 쓰고(`ROW_LOCK_REWRITTEN`), 노트가 그로써 달라지는 점을 알려 줍니다. `FOR SHARE`와 `LOCK IN SHARE MODE`라면 같은 행을 이렇게 선택하는 두 트랜잭션이 이제 충돌하고, 그 행을 외래 키로 참조하는 행을 동시에 삽입하거나 갱신해도 충돌합니다. 같은 키를 가진 행이 존재하는지만 중요하다면 대신 `FOR KEY SHARE`를 쓰세요. `FOR NO KEY UPDATE`라면 이제 다른 트랜잭션이 그 행에 건 `FOR KEY SHARE`와도 충돌하며, 그 행을 외래 키로 참조하는 행을 삽입하거나 갱신할 때 Aurora DSQL이 커밋 시점에 하는 검사도 여기에 포함됩니다.
  - `SKIP LOCKED`(`SKIP_LOCKED`)와 `NOWAIT`는 그대로 두며, 커밋 전에는 아무것도 잠기지 않으므로 둘 다 아무 효과가 없다고 노트가 알려 줍니다: `SKIP LOCKED`는 이 방식으로 큐에서 행을 가져가는 모든 워커에게 같은 행을 넘기고, `FOR UPDATE`와 함께라면 처음 커밋한 워커 말고는 모두 40001로 실패합니다(대신 워커마다 자기 키를 주세요). `NOWAIT`는 실패하는 일이 없습니다. `OF` 목록은 그대로 둡니다.
  - MySQL 소스에서는 PostgreSQL의 규칙이, 따라서 Aurora DSQL이 작성된 그대로는 거부하는 잠금을 대신 쓸 형태와 함께 표시하고, SQL은 그대로 둡니다(`ROW_LOCK_REFUSED`): `UNION`, `INTERSECT`, `EXCEPT` 안의 잠금, 집계, `GROUP BY`, `HAVING`, `DISTINCT`, 윈도 함수와 함께 쓴 잠금, 이런 것이나 `UNION` 또는 외부 조인이 있는 파생 테이블 위에 `OF` 목록 없이 건 잠금, 그리고 외부 조인의 NULL 쪽에 건 잠금(`OF` 목록이 없거나 그쪽을 지정한 경우)입니다. 다만 `WHERE` 조건이 그 조인을 내부 조인으로 만들면 거부되지 않습니다(`NOT`은 PostgreSQL이 읽는 대로 읽습니다: `NOT (b.x = 1 AND a.y = 2)`는 내부 조인으로 만들지 않습니다). 괄호로 묶은 조인은 (MySQL이 뷰의 조인을 쓰는 방식처럼) 얼마나 깊이 중첩되어도, 그 안의 파생 테이블과 함께 판단합니다. 노트는 실행되는 `OF` 목록을 알려 주거나(`WITH` 쿼리는 넣지 않습니다. PostgreSQL은 그것을 거부하고, `OF` 목록이 없으면 그것을 잠그지 않습니다), 행을 서브쿼리나 별도의 `SELECT ... FOR UPDATE`에서 잠그라고 안내합니다.

  Aurora DSQL에서 문장 자체를 실행해 라이브 검증했습니다: 키가 아닌 `WHERE`, 조인, `OF` 목록과 함께 쓴 `FOR UPDATE`가 실행되었고, `FOR KEY SHARE`도 실행되었습니다. `FOR SHARE`와 `FOR NO KEY UPDATE`는 거부되었습니다(0A000). 두 세션에서, `SKIP LOCKED`는 다른 세션이 `FOR UPDATE`로 선택한 행을 돌려주었고, `NOWAIT`는 오류 없이 그 행을 돌려주었으며, 두 번째로 커밋한 트랜잭션이 40001을 받았습니다. 집계, `GROUP BY`, `DISTINCT`, 윈도 함수, `UNION`, 집계하는 파생 테이블, `LEFT JOIN`을 `OF` 없이 쓴 형태는 거부되었고(0A000), 노트가 제안하는 형태(서브쿼리 안의 잠금, `OF` 목록)는 실행되었습니다. 이어서 행 잠금이 있는 MySQL 쿼리 35개를 Query Converter로 변환해 Aurora DSQL에서 실행했습니다: 작성된 그대로 거부되는지에 대한 도구의 판정이 34개에서 Aurora DSQL과 일치했고, 그 가운데에는 `WHERE` 조건이 내부 조인으로 만드는 `LEFT JOIN`, `AND`에 건 `NOT`, 이중 괄호 안의 조인, 괄호로 묶은 조인 안의 파생 테이블, `WITH` 쿼리가 있습니다. 나머지 하나는 알려진 문제에 있습니다.
- **AI DBA도 같은 규칙을 전달받습니다.** AI DBA가 Aurora DSQL에 대해 전달받는 내용에 위의 행 잠금과 세이브포인트가 더해졌습니다: `SAVEPOINT`, `RELEASE SAVEPOINT`, `ROLLBACK TO SAVEPOINT`는 지원되지만, `ROLLBACK TO SAVEPOINT`는 40001을 해소하지 않으므로 트랜잭션 전체를 재시도합니다.
- **Aurora DSQL이 domain의 기본 타입을 지원하면, PostgreSQL의 domain 컬럼은 Unsupported가 아니라 Review needed(`PG_UNSUPPORTED_TYPE`, `MANUAL`)입니다.** 예전에는 Unsupported였고, 노트는 그 `CREATE`가 거부된다는 말과 Aurora DSQL이 `CREATE DOMAIN`을 지원한다는 말을 함께 했으며, 그 컬럼에 걸린 인덱스는 모두 건너뛰었습니다. 도구는 여전히 domain을 만들지 않습니다: 컬럼은 domain을 타입으로 그대로 유지하며, 항목(작업량 Simple, 같은 테이블에 타입이 바뀌는 컬럼이 있으면 Medium)은 적용하기 전에 소스의 정의(psql의 `\dD+`로 볼 수 있습니다)로 각 domain을 Aurora DSQL에 만들거나(Aurora DSQL에 아직 없는 스키마의 domain은 `CREATE SCHEMA IF NOT EXISTS` 뒤에 만듭니다. Apply는 스키마를 그 테이블과 함께 만들므로, 그 전에는 그 스키마에서 `CREATE DOMAIN`이 실패합니다), 컬럼을 domain의 기본 타입으로 바꾸고 그 CHECK를 컬럼에 더하라고 안내합니다. 안내의 예에는 그 domain 자신의 기본 타입이 들어갑니다. domain에 걸린 키와 인덱스는 그 기본 타입으로 판단합니다: `text`를 기반으로 한 domain에 걸린 인덱스는 이제 만들어지고, `bytea`, `json`, `jsonb`, `interval`, `time with time zone`을 기반으로 한 domain에 걸린 인덱스는 여전히 만들어지지 않으며, 그런 컬럼은 기본 키에도 들어갈 수 없습니다(`BYTEA_KEY`. 이제 노트가 domain의 이름을 밝힙니다. 또는 `PG_UNINDEXABLE_COLUMN`). 기본 타입은 길이와 함께 읽으므로(`varchar(20)`을 기반으로 한 domain), 그런 키에 잘못된 키 크기 노트가 붙지 않고 복합 키의 첫 컬럼이 될 수 있으며, Evaluation의 CDC 검사도 Start CDC 자신의 검사처럼 그 길이의 기본 타입으로 판단하고, Full Load는 `bigint`나 `integer`를 기반으로 한 domain을 키로 가진 큰 테이블을 `bigint` 키 테이블처럼 키 범위로 나누어 읽습니다. 여전히 **Unsupported**이며 그 이유를 알려 주는 것: Aurora DSQL에 없는 타입을 기반으로 한 domain(`money`, `cube`, `citext`, `oid` 등. Schema Conversion에서 컬럼의 타입을 바꾸세요), 65535보다 긴 `varchar(n)`이나 4096보다 긴 `char(n)`을 기반으로 한 domain(Aurora DSQL이 그런 컬럼처럼 거부합니다. 컬럼을 `text`로 바꾸세요), 그리고 도구가 한 단계만 읽는 다른 domain을 기반으로 한 domain(안쪽 domain의 기본 타입을 Aurora DSQL이 지원하면, 적용하기 전에 두 domain을 모두 만드세요)입니다. Aurora DSQL에 `CREATE TYPE`이 없다는 안내는 이제 enum, composite, range 타입에만 붙습니다. Aurora DSQL에서 문장 자체를 실행해 라이브 검증했습니다: `CHECK`, `NOT NULL`, `DEFAULT`, 이름 붙은 제약 조건이 있는 domain과 다른 domain을 기반으로 한 domain이 만들어졌고 그 제약이 적용되었습니다(23514). domain 타입의 기본 키, domain 타입 행에 대한 `INSERT … ON CONFLICT DO UPDATE`, `text`를 기반으로 한 domain에 건 고유 인덱스가 동작했습니다. `jsonb`나 `bytea`를 기반으로 한 domain에 건 인덱스와 `bytea`를 기반으로 한 domain의 기본 키는 기본 타입에서처럼 거부되었습니다(0A000). PostgreSQL 16 소스에서 도구의 Evaluation, Schema Conversion, Apply로도 라이브 검증했습니다: domain 컬럼이 있는 테이블은 `CREATE SCHEMA IF NOT EXISTS`와 `CREATE DOMAIN` 안내와 함께 Review needed로 평가되었고, 클러스터에 아직 없는 스키마에서 한 `CREATE DOMAIN`은 실패했으며(3F000), 스키마와 domain을 만든 뒤에는 테이블이 적용되어 컬럼이 domain을 유지했고, domain이 거부하는 값은 거부되었습니다(23514). `varchar(70000)`과 `char(5000)`을 기반으로 한 domain은 Unsupported로 평가되었고, Aurora DSQL은 그 domain을 만들기를 거부했습니다(54000).
- **`dsql_migrator`를 import하는 프로그램을 위한 새 공개 헬퍼**(기존 시그니처는 그대로 동작합니다. 이름이 바뀐 Query Converter의 코드는 업그레이드 참고에 있습니다):
  - `dsql_migrator.core.mysql_view_sql`(`dsql_migrator.core.converter`에서도 import 가능): `rewrite_unsupported_lock_strength(lock)`, `VIEW_LOCK_REWRITTEN_NOTE`, `view_check_option_note(kind, *, over_view=False)`, 타입 인덱스와 Aurora DSQL이 그 뷰를 통해 쓸 수 없는 뷰들을 돌려주는 `mysql_view_index(tables, views=(), zone=None)`, Aurora DSQL이 MySQL 행 잠금을 작성된 그대로는 거부하는 이유를 돌려주는(거부하지 않으면 `None`) `row_lock_refusal(lock)`, 그리고 `view_lock_refused_note(refusal, *, rewritten=False)`. `SchemaConverter.convert_view`는 선택적 키워드 전용(keyword-only) 인자 `read_only_views`를, `pg_view_ddl`은 선택적 키워드 전용 인자 `options`(기본값 `()`)를 받습니다. `dsql_migrator.core.models.ViewDef.options`는 PostgreSQL 뷰의 옵션을 담습니다(비어 있으면 저장하는 페이로드에서 빠집니다).
  - `dsql_migrator.core.converter_postgres`: `pg_domain_verdict(column)`(`creatable`, `base_unsupported`, `base_unknown`), `pg_storage_type(column)`, `pg_domain_base_clause(column)`, `pg_domain_reason(column)`.
  - `dsql_migrator.core.cdc`: `CDC_INET_TEXT_KEY_HEADER`, `inet_text_key_warning(entries, *, before_load=False, text_in="target")`, `network_type_reload_sentence(tables, *, sink_plugin=None, opening=False, inet_keyed=())`. `dsql_migrator.core.target_introspector.target_column_types(columns, *, connection_factory)`는 요청한 컬럼의 타입을 읽습니다.
  - `dsql_migrator.ui.data_migration`: `pre_load_inet_text_key_warning`, `cdc_pre_load_inet_text_key_warning`, `cdc_inet_text_key_tables`. `cdc_pre_load_network_type_warning`은 선택적 키워드 전용 인자 `inventory`를 받습니다.
  - `dsql_migrator.core.query_converter`: `CODE_TABLE_LOCK`, `CODE_ADVISORY_LOCK`, `CODE_DECLARE_CURSOR`.

### 수정

- **`WITH CASCADED CHECK OPTION`이나 `WITH LOCAL CHECK OPTION`이 붙은 MySQL 뷰가 더 이상 Automatic으로 평가되면서 적용에 실패하는 DDL이 되지 않습니다.** 그 정의를 원시 명령으로 읽어서, 변환이 `CREATE VIEW … AS CREATE ALGORITHM=…`을 썼습니다. 이제 Aurora DSQL이 변환된 뷰를 통해 쓸 수 있는 경우, 즉 `FROM`에 테이블이 하나이고, 조인이나 `WITH`가 없으며, 테이블에서 그대로 읽는 컬럼이 하나 이상 있고, `DISTINCT`, `GROUP BY`, `HAVING`, `LIMIT`, 집합 연산, 집계, 윈도 함수가 없으면 체크 옵션을 `WITH (check_option=cascaded)`(또는 `local`. 아무것도 붙지 않은 `WITH CHECK OPTION`은 MySQL에서처럼 `cascaded`)로 유지합니다. 그 밖의 뷰와, Aurora DSQL이 그 뷰를 통해 쓸 수 없는 뷰를 읽는 뷰에서는 체크 옵션을 빼고 Review needed 노트(`VIEW_NOT_CONVERTED`)를 붙입니다: 그 뷰는 Aurora DSQL에서 읽기 전용이므로, 애플리케이션이 뷰의 테이블에 직접 쓰고 규칙도 직접 검사합니다. 도구가 쿼리로 읽을 수 없는 정의를 가진 MySQL 뷰(MySQL의 `TABLE t` 등)는 Automatic으로 평가된 깨진 DDL 대신 변환하지 못했다는 자리 표시자(`VIEW_NOT_CONVERTED`)를 받습니다. MySQL 8.0 소스에서 도구의 Evaluation, Schema Conversion, Apply로 라이브 검증했습니다: `WITH CASCADED CHECK OPTION`, `WITH LOCAL CHECK OPTION`, 아무것도 붙지 않은 `WITH CHECK OPTION`이 붙은 뷰와, 그런 뷰 위의 cascaded 뷰가 체크 옵션과 함께 Aurora DSQL에 만들어졌고, 각 뷰를 통해 그 `WHERE`(또는 안쪽 뷰의 `WHERE`)를 어기는 삽입은 거부되었으며(44000) 지키는 삽입은 성공했습니다. `WITH CHECK OPTION`이 붙은 조인 뷰는 노트를 받고 체크 옵션 없이 적용되었으며, 예전처럼 읽힙니다.
- **뷰의 `SQL SECURITY INVOKER`와 PostgreSQL 뷰의 옵션이 유지됩니다.** MySQL의 `SQL SECURITY INVOKER`는 아무 노트 없이 빠져서, Aurora DSQL에서는 뷰가 소유자의 권한으로 테이블을 읽었습니다. 이제는 `security_invoker=TRUE`가 됩니다(Aurora DSQL의 뷰는 기본적으로 소유자의 권한으로 읽으므로 `SQL SECURITY DEFINER`는 아무것도 더하지 않습니다). PostgreSQL 뷰는 소스가 돌려주는 뷰 정의에 쿼리만 담겨 있어서 `check_option`, `security_invoker`, `security_barrier`를 잃었습니다. 이제 Evaluation이 이를 소스의 카탈로그에서 읽고(스키마마다 쿼리 하나), Schema Conversion이 `WITH (…)`로 쓰며 소스 창에도 보여 줍니다. Aurora DSQL에서 문장 자체를 실행해 라이브 검증했습니다: `WITH (check_option=cascaded)`와 `local`, 뒤에 붙는 `WITH CASCADED CHECK OPTION`과 `WITH LOCAL CHECK OPTION`, `security_invoker`, `security_barrier`가 받아들여져 뷰의 옵션에 남았고, 뷰의 `WHERE`를 어기는 뷰를 통한 삽입은 거부되었으며(44000), 조인 뷰나 일반 컬럼이 없는 뷰의 체크 옵션은 거부되었습니다(0A000, *WITH CHECK OPTION is supported only on automatically updatable views*). MySQL 8.0 소스와 PostgreSQL 16 소스에서 도구로도 라이브 검증했습니다: MySQL의 `SQL SECURITY INVOKER` 뷰는 Aurora DSQL에 `security_invoker=true`로(체크 옵션이 있던 뷰는 `check_option`과 함께) 만들어졌고, PostgreSQL 뷰는 `check_option`(`cascaded`와 `local`), `security_invoker`, `security_barrier`를 유지했으며, 체크 옵션을 어기는 삽입은 거부되었습니다(44000).
- **`SAVEPOINT`와 `RELEASE [SAVEPOINT]`가 Query Converter를 그대로 통과합니다.** 예전에는 `SAVEPOINT AS sp1`과 `RELEASE AS sp1`이 되어 Automatic으로 평가되었고(MySQL 소스에서 키워드를 대문자로 쓰면 잘못된 `MIXED_CASE_NAME` 노트와 함께 Review needed), `RELEASE SAVEPOINT sp1`은 아예 읽지 못했으며, 붙여 넣은 `BEGIN; … COMMIT` 블록 안에서도 마찬가지였습니다. 이제 `ROLLBACK TO [SAVEPOINT]`가 원래 그랬듯 `SAVEPOINT sp1`과 `RELEASE SAVEPOINT sp1`로 쓰이며 Automatic입니다. MySQL은 세이브포인트 이름을 대소문자 구분 없이 비교하므로, MySQL 소스에서는 세 문장 모두에서 세이브포인트 이름을 소문자로 쓰고(``SAVEPOINT `Sp1` ``은 `SAVEPOINT "sp1"`이 되어, 뒤에 오는 `RELEASE SAVEPOINT sp1`과 같은 세이브포인트입니다), PostgreSQL이 예약한 이름(`end`, `user`, `do` 등)은 따옴표로 감쌉니다. PostgreSQL 소스는 PostgreSQL의 규칙을 그대로 따릅니다. Aurora DSQL에서 라이브 검증했습니다: `SAVEPOINT`, `SAVEPOINT`가 있거나 없는 `RELEASE`, `ROLLBACK [WORK | TRANSACTION] TO [SAVEPOINT]`, 따옴표로 감싼 이름이 받아들여졌고, `ROLLBACK TO SAVEPOINT`가 세이브포인트 뒤의 삽입을 되돌렸습니다. MySQL의 `SAVEPOINT Sp_One`, `ROLLBACK TO SAVEPOINT sp_one`, `ROLLBACK TO sp_ONE`, `RELEASE SAVEPOINT SP_ONE`과 공백이 든 백쿼트 이름을 Query Converter가 변환한 결과도 Aurora DSQL에서 한 트랜잭션으로 실행되었고, 세이브포인트까지 되돌린 삽입은 남지 않았습니다.
- **Query Converter가 Aurora DSQL에 아예 없는 잠금을 표시하고, 작성된 그대로 둡니다.** MySQL의 `LOCK TABLES`와 `UNLOCK TABLES`, PostgreSQL의 `DECLARE ... CURSOR`, PostgreSQL advisory lock 호출(`pg_advisory_lock()`, `pg_try_advisory_xact_lock()` 등)은 Automatic으로 변환되었고, PostgreSQL의 `LOCK t`는 쿼리 `LOCK AS t`가 되었으며, `LOCK TABLE t READ`, `LOCK TABLE … IN … MODE`, MySQL의 커서는 읽지 못했습니다. 이제 붙여 넣은 블록 안에서도 각각 Review needed 노트가 붙습니다: 테이블 잠금(`TABLE_LOCK`)에는 그 문장을 빼고, 트랜잭션이 의존하는 행(또는 그런 트랜잭션이 모두 선택하는 보호용 행)을 `FOR UPDATE`로 선택하고 40001에서 재시도하라는 노트가, 커서(`DECLARE_CURSOR`)에는 그 쿼리를 따로 실행하고 큰 결과는 키 기준 페이지로 나누어 읽으라는 노트가, advisory lock(`ADVISORY_LOCK`)에는 보호용 행을 `FOR UPDATE`로 선택하거나, 고유 키 때문에 한 세션만 커밋할 수 있는 행을 삽입하라는 노트가 붙습니다. Aurora DSQL이 지원하는 SQL에는 `LOCK`도 `DECLARE`도 없고, advisory lock도 없습니다. `lock`이라는 이름의 컬럼은 예전처럼 읽습니다.
- **PostgreSQL 소스의 Full load + CDC는 `inet` 기본 키가 Aurora DSQL에서 `text`이면 경고합니다**(*An inet primary key is stored as text on Aurora DSQL*). Full Load는 그런 키의 호스트 주소를 `1.2.3.4/32`로, CDC는 `1.2.3.4`로 쓰므로 CDC가 Full Load가 쓴 행을 찾지 못합니다: 갱신은 그 행의 두 번째 사본을 넣고 삭제는 그 행을 남겨 두는데, 이를 알려 주는 것이 없었습니다. 적재 전에는 선택한 테이블의 키가 Aurora DSQL이나 Schema Conversion의 DDL에서 `text`이면 Full Load 단계가 경고합니다. 적재 후에는 도구가 마지막으로 읽은 Aurora DSQL과 Schema Conversion의 DDL이 일치하는 경우 Start CDC 섹션이 경고하고, Start CDC 대화 상자는 그 시점의 Aurora DSQL에서 키 컬럼의 타입을 읽습니다. 경고는 Schema Conversion의 DDL에서 키를 `inet`으로 두고, 0.1.592 이상 버전이 배포한 CDC 인프라에서 **Drop & reload**로 적재하라고(적재 후라면 Full Load 단계에서 그 테이블을 **Drop & reload**로 다시 적재하라고) 안내합니다. 모든 싱크 플러그인에서 나오는 경고일 뿐 아무것도 막지 않습니다. Full Load 행이 없는 CDC 전용 마이그레이션에는 경고하지 않습니다.
- **싱크 플러그인 v58보다 오래된(또는 플러그인을 알 수 없는) CDC 인프라에서 네트워크 주소 검사의 두 빈틈:**
  - Full load + CDC의 적재 전에, Full Load 단계는 테이블을 지금 Aurora DSQL에 있는 컬럼으로만 판단했습니다. 이전 버전이 `inet`, `cidr`, `macaddr`, `macaddr8` 컬럼을 `text`로 만든 테이블은 언급되지 않았는데, Full Load의 **Drop & reload**나, **Replace existing objects**를 고른 Apply는 Schema Conversion의 DDL로 그 테이블을 네트워크 주소 타입과 함께 다시 만들고, 그러면 그 스택에서 Start CDC가 그 테이블을 거부합니다. 이제 경고가 그런 테이블을 밝히고, 다시 만들지 말고 적재하라고 안내합니다. 다만 그곳에서 `inet` 기본 키가 `text`인 테이블은 예외입니다: 그대로 두면 CDC가 적재한 행을 찾지 못하므로, 경고는 그 테이블에 `inet` 키 경고가 요구하는 **Drop & reload**가 필요하며 적재 전에 CDC 인프라를 다시 배포해야 한다고 안내합니다.
  - 소스에서 *이름이 바뀐 것으로 보이는(looks renamed)* 컬럼에 대한 Fix target schema의 노트는 새 컬럼을 그 네트워크 주소 타입으로 추가하는 문을 보여 주었는데, 바로 그런 스택에서 수정이 보류하는 컬럼입니다. 이제 `ALTER TABLE … ADD COLUMN … text`를 보여 주고 그 이유를 알려 줍니다.
- **키 컬럼 항목(`TOO_MANY_KEY_COLUMNS`)이 Aurora DSQL의 오류 54011을 문서대로 인용합니다: *more than 8 column keys in an index are not supported*** (예전에는 *… column keys are not allowed*). 라이브 검증: 컬럼 9개짜리 기본 키가 정확히 이 메시지를 받습니다.
- **Cut over의 *Keep the source as your rollback anchor* 안내가 이제 애플리케이션을 전환하기 전에 Aurora DSQL 클러스터의 특정 시점 복구(point-in-time recovery)를 켜거나**(기본값은 꺼져 있고, 복구할 수 있는 기간은 켠 시점부터 시작됩니다) AWS Backup으로 클러스터를 백업해 두라고 알려 줍니다: 복원하면 새 엔드포인트를 가진 새 클러스터가 만들어지므로, Aurora DSQL에서의 잘못된 변경은 되돌릴 수 있지만 소스로 돌아가게 해 주지는 않습니다.

### 알려진 문제

- **여전히 이전 버전부터: Aurora DSQL에서 `text`로 저장한 PostgreSQL `inet` 기본 키는 CDC와 함께 쓸 수 없습니다**(v0.1.592의 알려진 문제). 이제 도구가 Full load + CDC에서 이를 경고하지만(수정 참고), 그런 키를 바꾸지는 않습니다: 키는 `inet`으로 두고, 이전 버전이 그 키를 `text`로 만든 테이블은 다시 만드세요(**Drop & reload**가 이 버전의 DDL로 만듭니다). CDC가 그 테이블을 스트리밍한다면 0.1.592 이상 버전이 배포한 CDC 인프라에서 하세요.
- **정의에 `FOR SHARE`나 `FOR NO KEY UPDATE`가 있는 PostgreSQL 뷰는 여전히 작성된 그대로 변환되고 Automatic으로 평가됩니다.** Aurora DSQL은 그 뷰를 만들지만 그 뷰에서 하는 모든 `SELECT`가 실패하므로(0A000), 적용하기 전에 뷰의 타깃 DDL에서 잠금을 `FOR UPDATE`로 바꾸세요(같은 키를 가진 행이 존재하는지만 중요하다면 `FOR KEY SHARE`로).
- **Query Converter는 Aurora DSQL이 실행하는 외부 조인의 MySQL 행 잠금을 거부된다고 표시할 수 있습니다.** NULL 쪽에 건 `WHERE` 조건은 조인을 내부 조인으로 만들어 잠금을 허용하지만, 도구는 이를 컬럼 자체에 건 조건(`WHERE b.x = 1`)에서만 알아보고, 산술이나 함수를 거친 조건(`WHERE b.x + 1 = 2`)에서는 알아보지 못합니다: 그런 쿼리는 Aurora DSQL이 작성된 그대로 실행하는데도(라이브 검증) 대신 쓸 형태와 함께 `ROW_LOCK_REFUSED` 노트를 받습니다. 어느 쪽이든 SQL은 작성된 그대로 두므로, NULL 쪽에 건 `WHERE` 조건이 NULL이 아닌 값에서만 참이 될 수 있다면 그 노트는 무시하세요.

### 문서

- **매뉴얼이 이 변경 사항을 따릅니다:** [§9.1](docs/manual/ko/09-query-validation.md#91-쿼리-변환)은 PostgreSQL 소스의 쿼리를 포함해 행 잠금 노트와, 테이블 잠금·커서·advisory lock 노트를 설명합니다. [§2.4](docs/manual/ko/02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)에는 domain 컬럼에 대한 행이 생겼습니다. 2장의 뷰 항목은 뷰의 체크 옵션과 `SQL SECURITY INVOKER`(PostgreSQL에서는 그 옵션)가 유지된다는 것, MySQL의 체크 옵션이 빠지는 경우, 그리고 MySQL은 뷰를 저장할 때 행 잠금을 빼므로 Aurora DSQL에는 행 잠금이 전해지지 않는다는 것을 설명합니다. 타입 매핑([§2.3](docs/manual/ko/02-evaluation-and-schema-conversion.md#23-타입-매핑-참조))에는 domain 행(*As on the source*, Review needed. Aurora DSQL에 그 스키마가 없으면 스키마부터 만듭니다)과 Aurora DSQL에 없는 타입(또는 너무 긴 `varchar(n)`/`char(n)`)을 기반으로 한 domain의 새 행이 있고, 2장의 요약 표와 Aurora DSQL이 인덱싱할 수 없는 컬럼에 대한 문단, 0장, 6장, 8장, FAQ도 이에 맞췄습니다. §2.3의 `inet` 행과 6장의 [PostgreSQL 관련 사항](docs/manual/ko/06-limitations.md#postgresql-관련-사항)은 `inet` 키 경고를 밝힙니다.
- **Cut over와 설정:** [§10.3](docs/manual/ko/10-conclusion.md#103-cut-over-애플리케이션을-dsql로-전환)의 롤백 앵커와 FAQ Q28은 애플리케이션을 전환하기 전에 특정 시점 복구를 켜라고 안내하며, §10.3의 도입부와 두 런북에는 도구가 마이그레이션하지 않는 또 다른 객체인, 애플리케이션이 호출하는 함수와 프로시저가 더해졌습니다(루틴은 그것을 호출하는 쪽보다 먼저라면 언제든, 트리거의 함수는 그 트리거보다 먼저). [§1.1](docs/manual/ko/01-setup.md#11-사전-요구사항)은 Aurora DSQL의 정식 출시(GA) 버전(PostgreSQL 16, `MVR.2025.1`) 클러스터를 쓰라고 안내합니다: PostgreSQL 18 프리뷰(`MVR.2026.1`)는 임시(ephemeral) 클러스터에서만 실행되며, 이 클러스터에는 백업도 특정 시점 복구도 없고 7일 이내에 데이터와 함께 삭제되므로, 시험 실행에만 쓰고 마이그레이션의 타깃으로는 쓰지 않습니다.
- **Aurora DSQL이 테이블의 키 범위 하나에 쓰는 약 20,000행/초라는 수치에, 그 수치가 나오는 모든 곳에서 측정 시점을 밝혔습니다:** 3장, 7장, 11장, 12장, README의 `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` 행, 그리고 Settings > Full Load(실행 중인 배치에 대한 안내와 *Reader shards per large table* 도움말)입니다. 이 수치는 2026년 10월, AWS가 쓰기 처리량을 높인다고 밝힌 Aurora DSQL의 2026년 11월 스토리지 업그레이드 전에 측정한 것입니다.
- **이전 버전이 네트워크 주소 컬럼을 `text`로 만든 테이블에 대한 v0.1.592의 업그레이드 참고에서 `inet` 기본 키를 예외로 밝혔습니다**(알려진 문제 참고).
- 영어·한국어·일본어 모두 반영했습니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이미지만 업데이트하면 됩니다. `ContainerImageUri`를 0.1.593 이미지로 설정하세요.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **단일 EC2 호스트: 할 일이 없습니다.** `deploy/cloudformation-ec2.yaml`은 그대로입니다. 호스트는 처음 부팅할 때 받은 코드를 계속 쓰므로, 이 릴리스로 시작한 호스트에서만 이 릴리스가 동작합니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 싱크 플러그인은 여전히 v58이고, CDC 스택 템플릿은 그대로입니다.
- **Evaluation과 Schema Conversion을 다시 실행하세요.** 저장된 세션은 복원할 때 이 버전의 규칙으로 다시 평가되므로 domain 등급과 MySQL 뷰의 노트는 바로 바뀌지만, PostgreSQL 뷰의 옵션과 domain 기본 타입의 길이는 소스에서 읽는 것이라 Evaluation을 다시 실행해야 나타납니다. Apply는 **Replace existing objects**를 고르지 않으면 Aurora DSQL에 이미 있는 객체를 그대로 두므로, 이전 버전이 적용한 뷰나 테이블은 적용했을 때의 DDL을 그대로 유지합니다(옵션이 없는 PostgreSQL 뷰, 이제 domain 컬럼에 만들어지는 인덱스가 없는 테이블). 특히 `SQL SECURITY INVOKER`인 MySQL 뷰는 그 뷰만 골라 **Replace existing objects**로 적용하세요: 이전 버전이 적용한 그 뷰는 소유자의 권한으로 테이블을 읽습니다.
- **컬럼이 쓰는 PostgreSQL domain은 각각 그 테이블을 적용하기 전에 Aurora DSQL에 만드세요**(정의는 소스에서 복사하세요. psql의 `\dD+`로 볼 수 있습니다): domain이 그곳에 생기기 전까지 그 테이블의 `CREATE TABLE`은 실패합니다. Aurora DSQL에 아직 없는 스키마의 domain은 스키마부터 만드세요(`CREATE SCHEMA IF NOT EXISTS`).
- **`dsql_migrator`를 import하는 프로그램: Query Converter의 코드 `FOR_UPDATE_MULTI_TABLE`, `FOR_UPDATE_NO_EQUALITY_PREDICATE`, `FOR_UPDATE_VERIFY_PK`와 그 상수(`CODE_FOR_UPDATE_MULTI_TABLE`, `CODE_FOR_UPDATE_NO_EQUALITY`, `CODE_FOR_UPDATE_VERIFY_PK`)가 없어졌습니다.** 대신 `ROW_LOCK_OCC`, `ROW_LOCK_REWRITTEN`, `SKIP_LOCKED`, `ROW_LOCK_REFUSED`(`dsql_migrator.core.query_converter`의 `CODE_ROW_LOCK_OCC`, `CODE_ROW_LOCK_REWRITTEN`, `CODE_SKIP_LOCKED`, `CODE_ROW_LOCK_REFUSED`)를 씁니다.
- **Query Converter는 MySQL의 세이브포인트 이름을 소문자로 씁니다.** 따옴표로 감싼 이름이나 PostgreSQL이 예약한 이름은 따옴표로 감쌉니다: ``SAVEPOINT `Sp1` ``은 `SAVEPOINT "sp1"`이 되며, Aurora DSQL에서 따옴표 없는 `sp1`이나 `Sp1`과 같은 세이브포인트를 가리킵니다.
- **따로 옮길 것이 없고, v0.1.592로 되돌릴 수 있습니다.** v0.1.592는 같은 Full Load 기록, 저장된 세션, 버킷을 읽습니다. 이 버전이 저장한 세션은 저장된 그대로 복원되며, PostgreSQL 뷰의 옵션만 빠집니다(앱 로그가 그 필드 이름을 남깁니다). v0.1.592는 domain 컬럼을 다시 Unsupported로 평가하고, 체크 옵션이 있는 MySQL 뷰를 적용에 실패하는 DDL로 변환하며, `FOR SHARE`와 `LOCK IN SHARE MODE`를 그대로 두고, 새 경고는 하나도 보여 주지 않습니다.

## v0.1.592

Aurora DSQL이 새로 지원하게 된 기능을 반영한 릴리스입니다. Aurora DSQL이 트리거와 SQL·PL/pgSQL 함수·프로시저를 실행하므로, Evaluation은 트리거와 루틴을 **Unsupported** 대신 **Review needed**로 평가합니다. 도구는 여전히 이를 마이그레이션하지 않으며, 각 항목이 직접 다시 만드는 방법을 알려 줍니다: 트리거는 데이터 적재가 끝난 뒤에, CDC라면 cut over 시점에 만듭니다. PostgreSQL의 `inet`, `cidr`, `macaddr`, `macaddr8` 컬럼은 이제 Aurora DSQL에서 자기 타입을 유지하며, 이 버전이 배포한 CDC 인프라(싱크 플러그인 v58)가 이를 스트리밍합니다. Evaluation과 Apply는 데이터베이스당 스키마 1,000개라는 Aurora DSQL의 새 한도를 씁니다(예전에는 10개). 그 밖에 CDC가 `text` 컬럼에 쓴 `inet` 호스트 주소에서 생기던 잘못된 CHECKSUM 불일치와, CDC가 소스 트리거가 한 일을 복제하지 않는다는 AI DBA의 잘못된 설명을 고쳤습니다. ECS Fargate 앱 스택은 이미지만 업데이트하면 되고, CDC 인프라는 PostgreSQL 네트워크 주소 컬럼을 스트리밍하려는 경우에만 Delete CDC infrastructure 후 다시 배포하면 됩니다.

### 변경

- **트리거(`TRIGGER_UNSUPPORTED`)와 함수·저장 프로시저(`PROC_PLPGSQL`)가 이제 Unsupported가 아니라 Review needed(`MANUAL`)입니다. 규칙 ID는 그대로입니다.** Aurora DSQL은 트리거(PL/pgSQL 트리거 함수 사용)와 SQL·PL/pgSQL 함수·프로시저(`CALL`, `DO` 포함)를 지원합니다. ECS Fargate에서 PostgreSQL 소스로 라이브 검증했습니다(PL/pgSQL 트리거 하나와 함수 둘이 Review needed로 평가되었고, Aurora DSQL에는 하나도 생성되지 않음). 도구는 여전히 이를 마이그레이션하지 않으므로, 각 항목이 할 일을 알려 주고, 그 객체에 대한 Schema Conversion의 노트도 같은 내용을 말합니다.
  - MySQL의 트리거나 루틴은 PL/pgSQL로 다시 작성합니다(`SET NEW.col = …`은 `NEW.col := …`과 `RETURN NEW`로, `SIGNAL`은 `RAISE EXCEPTION`으로, 커서 루프는 `FOR … IN` 쿼리 루프로 바뀝니다). PostgreSQL의 것은 그 정의(`pg_get_triggerdef()`, `pg_get_functiondef()`)로 다시 만들며, 대개 그대로 동작합니다.
  - Aurora DSQL의 PL/pgSQL에는 `EXCEPTION` 블록, 명시적 커서와 커서 `FOR` 루프, `RAISE LOG`/`DEBUG`, 시스템 예약 오류 코드가 없으므로, 이것이 필요한 로직은 애플리케이션으로 옮깁니다. 3,000행이 넘게 쓰는 프로시저는 나누어 `COMMIT`해야 하는데, 이는 명시적 트랜잭션 블록 안이 아니라 최상위에서 `CALL`했을 때만 할 수 있습니다. 루틴은 무언가가 호출하기 전에 만드세요.
  - 트리거는 데이터 적재가 끝난 뒤에, CDC 마이그레이션이라면 최종 드레인 후 cut over 시점에 타깃에 만드세요. Full Load와 CDC가 복사하는 행에는 소스 트리거가 한 일이 이미 담겨 있으므로(MySQL의 행 기반 binlog와 PostgreSQL의 논리 디코딩이 트리거가 바꾼 행도 싣습니다), 이들이 쓰는 동안 트리거가 있으면 같은 일을 한 번 더 하고, 트리거 자신의 쓰기도 각 배치의 3,000행 트랜잭션 한도에 포함됩니다. **Drop & reload**나 Schema Conversion의 Replace는 테이블의 트리거도 함께 삭제하니, 그 뒤에 다시 만드세요.

  작업량 등급은 이제 다음과 같습니다.

  | 객체 | MySQL 소스 | PostgreSQL 소스 |
  |---|---|---|
  | 트리거 | Medium | Simple(트리거 함수는 따로 평가) |
  | 함수, 저장 프로시저 | Significant | Medium |

  준비도 점수가 오르고, 이 객체들 때문에 등급이 **Unsupported objects**에 묶이지 않습니다. 예를 들어 문제없는 테이블 50개와 MySQL 트리거 5개는 91점(*Unsupported objects*)이었지만 이제 96점(*Ready*)이며, PostgreSQL 트리거와 그 함수는 작업량 가중치에 14 대신 4를 더합니다. 여전히 **Unsupported**인 것: MySQL의 예약 이벤트(`EVENT_UNSUPPORTED`. 권장 사항에 이벤트 본문을 PL/pgSQL 프로시저로 다시 만들어 `CALL`하는 Lambda 함수라는 방법이 더해졌습니다)와, PostgreSQL에서 Aurora DSQL이 담을 수 없는 사용자 정의 집계 함수나 윈도 함수(`PROC_PLPGSQL`. 쿼리나 애플리케이션에서 계산하라는 별도의 권장 사항이 붙습니다)입니다.
- **Schema Conversion, AI DBA, 애플리케이션 코드 스캔도 같은 내용을 말합니다.** 생성된 DDL 위의 배너는 *Some source objects are not migrated*(여전히 warning)로 바뀌었고, 소스 엔진에 맞춰 다시 만드는 방법을 알려 줍니다. 버튼은 이제 **Ask AI DBA how to re-create these**이며, 첫 질문도 엔진에 맞춥니다(PostgreSQL 소스에는 이벤트를 묻지 않습니다). 변환 리포트의 *Objects not migrated* 표가 이제 트리거, 루틴, 이벤트에 *What to do*를 채우고, JSON에서는 그런 객체마다 `classification`(`MANUAL` 또는 `UNSUPPORTED`. `format_version`은 1 그대로)이 붙으며, Unsupported가 하나도 없으면 *Needs attention* 목록은 이들을 고칠 것이 아니라 검토할 것으로 셉니다. AI 패널의 변환 막대는 *Converted*, *Re-create by hand*, *Not supported*로 나뉩니다. AI DBA가 Aurora DSQL에 대해 전달받는 내용, `TRIGGER_OR_ROUTINE_USAGE` 권장 사항, Data Migration 테이블 선택기의 툴팁도 이에 맞췄습니다.
- **MySQL의 `ON UPDATE CURRENT_TIMESTAMP`에 대한 권장 사항(`ON_UPDATE_TIMESTAMP`, 여전히 Review needed, Simple)이 이제 `BEFORE UPDATE` 트리거(`NEW.col := CURRENT_TIMESTAMP`)를 제안합니다.** 이 트리거는 적재가 끝난 뒤에(CDC라면 cut over 시점에) 만들어야 합니다: 그보다 먼저 만들면 CDC가 적용하는 갱신마다 복사된 값에 타임스탬프를 다시 찍습니다. Evaluation과 Schema Conversion 모두 같습니다.
- **PostgreSQL의 `inet`, `cidr`, `macaddr`, `macaddr8` 컬럼이 Aurora DSQL에서 자기 타입을 유지하며, Automatic으로 평가됩니다.** 예전에는 `text`가 되었고 `PG_UNSUPPORTED_TYPE` 항목(Review needed, Medium)이 붙었습니다. 이제 타깃에서도 그 연산자, 함수, 인덱스가 동작하고, 키, DEFAULT(`'10.0.0.0/8'::cidr` 등), 부분 인덱스 조건식도 그대로 옮겨집니다. 이런 컬럼에 걸린 키나 인덱스는 그 타입의 고정 크기로 계산하므로 키 크기 노트가 붙지 않으며, CDC가 도는 동안 소스가 이런 타입의 컬럼을 추가하면 Fix target schema가 그 타입 그대로 추가합니다. 이런 타입의 배열은 여전히 `jsonb`입니다. Full Load는 타깃 타입과 상관없이 네 타입을 텍스트로 읽으므로, Aurora DSQL이 각 값을 그 컬럼의 타입으로 해석하며, 이전 버전이 이런 컬럼을 `text`로 만든 테이블은 예전과 똑같이 적재됩니다. Full Load가 Aurora DSQL에 이미 있는 행을 확인할 때(기존 행을 건너뛰거나, 커밋 응답을 받지 못한 배치를 다시 시도할 때)는 `inet`과 `cidr` 키를 값으로 비교하므로, 키가 원래 타입으로 저장된 행도 찾아냅니다. `PG_UNSUPPORTED_TYPE`의 위험 설명은 네트워크 연산자 대신 기하 연산자를 예로 듭니다. ECS Fargate에서 PostgreSQL 소스로 라이브 검증했습니다(Aurora DSQL에 컬럼이 자기 타입으로 생성됨; Full Load가 모든 행을 적재; 적재된 행 위로 다시 실행한 Full Load는 `inet` 키 테이블을 포함해 모든 행을 건너뜀; CHECKSUM Validation 일치).
- **이 버전이 배포한 CDC 인프라의 싱크 플러그인은 v58이며, 이런 컬럼을 스트리밍합니다.** 그런 값을 타입 없이 보내므로 Aurora DSQL이 그 컬럼의 타입으로 해석합니다. v57은 이를 `varchar`로 보냈고, Aurora DSQL은 이 타입들에 대해 그것을 거부하므로(42804, 그런 키로 하는 삭제라면 42883) 이런 컬럼의 변경을 모두 스키마 드리프트 배너와 함께 데드레터로 보냈습니다. `text` 컬럼, MySQL 테이블, 그 밖의 모든 값은 예전과 같이 씁니다. 타입 불일치 오류(42804 또는 42883)가 나도 이제 싱크가 다음 배치에서 그 테이블의 컬럼 타입을 다시 읽습니다. 없는 컬럼이나 테이블에서는 이미 그렇게 했습니다. ECS Fargate에서 PostgreSQL 소스로 라이브 검증했습니다(`inet` 키 테이블과 네 타입을 모두 가진 테이블의 insert, 모든 네트워크 컬럼의 update, 기본 키 변경, delete와 재삽입이 DLQ 없이 스트리밍됨; CHECKSUM Validation 일치). 이전 버전이 배포한 CDC 인프라에서는:
  - Start CDC와 Retry CDC가 무엇이든 바꾸기 전에 이런 컬럼이 있는 테이블을 거부합니다(*This CDC infrastructure cannot stream network-address columns*. 테이블과 배포된 플러그인을 밝힙니다). 테이블은 도구가 읽어 둔 Aurora DSQL의 컬럼 타입으로 판단하므로 `text`로 만든 테이블은 거부되지 않으며, CDC가 보내는 컬럼만 셉니다(캡처에서 제외한 컬럼과 STORED 생성 컬럼은 세지 않습니다). Start CDC는 시작 직전에 타깃의 네트워크 주소 컬럼도 한 번 읽습니다(PostgreSQL 소스만). 그래서 PostgreSQL 소스에서는 도구가 Aurora DSQL에서 읽어 두지 않은 테이블을 DDL만으로 거부하지 않습니다. Start CDC 섹션은 경고(*Start CDC will check network-address columns*)만 보이고, 판단은 이 읽기가 합니다. Start CDC가 이를 읽지 못하면 마지막으로 읽은 카탈로그로 테이블을 판단하고, 그 카탈로그에 없는 테이블이 있으면 아무것도 바꾸지 않고 멈춥니다(*Could not check network-address columns on Aurora DSQL*: Aurora DSQL을 읽을 수 있게 되면 Start CDC를 다시 실행하세요).
  - Full load + CDC에서는 Full Load 단계가 적재 전, 아직 다시 배포해도 스트림 위치를 잃지 않을 때 경고하지만 적재를 막지는 않습니다.
  - Fix target schema는 소스가 추가한 이런 컬럼을 보류하고, 대신 `text`로 추가하는 문을 보여 줍니다.
  - CDC 단계의 오래된 플러그인 안내에 그런 스택은 이런 컬럼을 스트리밍할 수 없다는 내용이 더해집니다.
- **`dsql_migrator`를 import하는 프로그램을 위한 새 공개 헬퍼**(기존 시그니처는 그대로 동작합니다):
  - `dsql_migrator.core.dsql_limits.DSQL_MAX_SCHEMAS_PER_DATABASE`(1000). assessor와 schema applier가 이 값을 씁니다.
  - `dsql_migrator.core.assessor`: Evaluation과 Schema Conversion이 함께 쓰는 텍스트인 `trigger_finding_texts(*, is_postgres)`, `routine_finding_texts(noun, *, is_postgres)`, `routine_finding_parts(routine, *, is_postgres)`, `unsupported_routine_finding_texts(kind)`, `event_finding_texts()`, `routine_noun(routine)`, `TRIGGER_TIMING`, `ON_UPDATE_TRIGGER_ADVICE`. `TriggerRule`과 `ProcedureRule`은 선택적 키워드 전용(keyword-only) 인자 `is_postgres`를 받습니다(기본값 `False`, MySQL의 문구와 등급).
  - `dsql_migrator.core.models.ObjectRef.unsupported_kind`: Aurora DSQL이 담을 수 없는 PostgreSQL 루틴이면 `aggregate` 또는 `window function`, 그 밖에는 `None`(저장하는 페이로드에서는 빠집니다). `dsql_migrator.core.conversion_report.NotMigratedRecord.classification`(기본값 `UNSUPPORTED`).
  - `dsql_migrator.core.cdc`: `NETWORK_TYPE_MIN_PLUGIN_VERSION`(`v58`), `NETWORK_COLUMN_TYPES`, `is_network_column_type`, `plugin_streams_network_types`, `network_type_plugin_refusal(tables, *, sink_plugin=None)`, `network_type_unconfirmed_notice(tables, *, sink_plugin=None)`, `network_type_unread_refusal(tables, *, sink_plugin=None, error=None)`, `deployed_sink_plugin_sentence`, `CDC_NETWORK_TYPE_REDEPLOY`, `CDC_NETWORK_TYPE_REMEDY`. `dsql_migrator.core.cdc_schema_evolve.plan_target_fix`는 선택적 키워드 전용 인자 `hold_network_types`(기본값 `False`)를 받으며, `HELD_NETWORK_PLUGIN`이 새 보류 사유입니다. `dsql_migrator.core.target_introspector.target_network_columns(*, connection_factory)`는 타깃의 네트워크 주소 컬럼을 읽습니다.
  - `dsql_migrator.ui.data_migration`: `live_target_column_types_of(target_inventory)`, `ExclusionInputs.live_column_types`(마지막 필드, 기본값 `None`), `DataMigrationState.live_target_column_types()`, `pre_load_network_type_warning`, `cdc_pre_load_network_type_warning`. `dsql_migrator.ui.schema_conversion`: `not_migrated_notice(inventory, *, is_postgres)`와 `not_migrated_seed_question(source_engine)`. `generate_ddl_event_data`에는 `unsupported_routines`가 더해지고, `routines`는 더 이상 이를 세지 않습니다. `dsql_migrator.ui.ai_tools.unsupported_objects_note(*, is_postgres)`. AI DBA의 `list_unsupported_objects`는 `routines_without_dsql_form`을 더해 돌려줍니다.

### 수정

- **Aurora DSQL이 이제 데이터베이스당 스키마를 1,000개까지 허용하며, Evaluation과 Apply가 이 한도를 씁니다(예전에는 10개).** Evaluation의 `SCHEMA_COUNT_LIMIT` blocker는 마이그레이션이 만드는 스키마와 타깃 클러스터에 이미 있는 스키마를 합쳐 1,000개를 넘을 때만 나오므로, 데이터베이스가 11~1,000개인 MySQL 소스(데이터베이스마다 스키마 하나)는 더 이상 **Blocked**가 아니고 `MULTIPLE_DATABASES` 노트만 받습니다. 이 blocker는 서비스의 새 메시지(*creating more than 1000 schemas is not allowed*)를 인용하고 클러스터에 이미 있는 스키마는 최대 열 개만 밝히며(*… and 990 more*), 여러 데이터베이스 노트도 데이터베이스를 최대 열 개만 밝히고, 둘 다 천 단위 구분 기호를 씁니다(*1,001 schemas*). 한도에 걸렸을 때 Apply의 오류는 타깃에 이미 스키마가 1,000개 있다고 알려 주며, Apply는 예전 메시지처럼 새 메시지도 그 한도로 알아봅니다. 오류에서 SQLSTATE가 사라졌을 때도 마찬가지입니다.
- **CDC가 `text` 컬럼에 쓴 PostgreSQL `inet` 호스트 주소에 대해 Validation이 더 이상 CHECKSUM 불일치를 보고하지 않습니다.** Full Load는 그런 값을 `1.2.3.4/32`로, CDC는 `1.2.3.4`로 씁니다. Validation은 이제 양쪽을 `inet`으로 읽습니다. 소스와 Aurora DSQL의 `inet` 컬럼에서는 비교가 달라지지 않습니다.
- **이런 객체를 다시 만드는 일을 돕는 AI DBA가 더 이상 CDC가 소스 트리거가 한 일을 복제하지 않는다고 말하지 않습니다.** CDC는 복제합니다: 소스 트리거가 바꾼 행은 binlog와 논리 디코딩 스트림에 실리므로, 적재 전에 타깃에 만든 트리거는 같은 일을 한 번 더 합니다. InnoDB 캐스케이드(CDC가 보지 못함)와 이벤트는 MySQL 소스의 프롬프트에만 나오고, PostgreSQL 소스의 프롬프트는 MySQL을 언급하지 않습니다.
- **Data Migration 테이블 선택기의 툴팁이 더 이상 Schema Conversion이 트리거와 루틴을 만든다고 말하지 않습니다.** Schema Conversion은 뷰를 만들고, 트리거와 루틴은 직접 다시 만들며, 트리거는 적재가 끝난 뒤에(CDC 마이그레이션이라면 cut over 시점에) 만듭니다.

### 알려진 문제

- **이전 버전부터: Aurora DSQL에서 `text`로 저장한 PostgreSQL `inet` 기본 키는 CDC와 함께 쓸 수 없습니다.** 이 버전 이전에는 모든 `inet` 컬럼을 `text`로 만들었고, 지금도 Schema Conversion에서 `text`로 바꿀 수 있습니다. Full Load는 호스트 주소를 `1.2.3.4/32`로, CDC는 `1.2.3.4`로 쓰므로 CDC가 Full Load가 쓴 행을 찾지 못합니다: 갱신은 그 행의 두 번째 사본을 넣고, 삭제는 그 행을 남겨 둡니다. 그런 키는 `inet`으로 두세요. 이전 버전이 `text`로 만든 테이블을 `inet`으로 옮기려면 테이블을 다시 만드세요(**Drop & reload**가 이 버전의 DDL로 만듭니다). CDC가 그 테이블을 스트리밍한다면 이 버전이 배포한 CDC 인프라에서 하세요.

### 문서

- **매뉴얼이 Aurora DSQL이 새로 지원하는 것과 도구가 여전히 마이그레이션하지 않는 것을 설명합니다:** 트리거와 루틴은 Review needed이며 직접 다시 만들고, 루틴은 호출하는 쪽보다 먼저, 트리거는 데이터 적재가 끝난 뒤에(CDC 마이그레이션이라면 cut over 시점에) 만듭니다([§2.4](docs/manual/ko/02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조), 그리고 0, 6, 8~11장과 README). [§4.4](docs/manual/ko/04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)에는 CDC에서의 트리거 행이 생겼습니다: 최종 드레인 후 cut over에서 다시 만들거나, 아무것도 쓰지 않을 때 만들어 그때까지 비활성화해 두세요(`ALTER TABLE … DISABLE TRIGGER`). [§10.3](docs/manual/ko/10-conclusion.md#103-cut-over-애플리케이션을-dsql로-전환)의 cut over 런북에는 Cut over 단계가 안내하지 않는 작업이 더해졌습니다: 애플리케이션을 전환하기 전에 트리거를 다시 만드세요. CDC라면 최종 드레인 뒤에(또는 비활성화해 만들어 둔 트리거를 활성화), 그리고 트리거를 함께 삭제하는 Drop & reload 뒤에 다시 만듭니다. FAQ는 Evaluation이 MySQL 이벤트는 표시하지만 `pg_cron` 같은 PostgreSQL 스케줄러가 실행하는 작업은 표시하지 않는다는 것(`pg_cron` 자체는 마이그레이션하는 데이터베이스에 설치되어 있을 때 설치된 확장으로만 나열됩니다)과, PostgreSQL의 집계 함수나 윈도 함수는 Unsupported라는 것을 설명합니다. 타입 매핑([§2.3](docs/manual/ko/02-evaluation-and-schema-conversion.md#23-타입-매핑-참조))은 네 네트워크 주소 타입을 유지하고 위의 `inet` 키 주의 사항을 담았으며, 4장과 6장([PostgreSQL 관련 사항](docs/manual/ko/06-limitations.md#postgresql-관련-사항))은 어떤 CDC 인프라가 이를 스트리밍하는지와 Start CDC가 테이블을 판단하는 방식(시작하기 전에 읽는 Aurora DSQL의 컬럼 타입으로, CDC가 보내는 컬럼만 셉니다)을 설명하며, [13장](docs/manual/ko/13-excluding-tables-and-columns.md)은 CDC가 캡처할 수 없는 다른 테이블들과 함께 그 거부를 나열하고, 2장과 6장의 한도 행은 스키마 1,000개로 바뀌었습니다. 도구가 `text`로 매핑하는 타입 목록에서는 네트워크 타입과 `inet`이 모두 빠졌습니다. 영어·한국어·일본어 모두 반영했습니다. 싱크 커넥터의 README는 플러그인 v58이 이런 컬럼을 쓰는 방식을 설명합니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이미지만 업데이트하면 됩니다. `ContainerImageUri`를 0.1.592 이미지로 설정하세요.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **단일 EC2 호스트: 할 일이 없습니다.** `deploy/cloudformation-ec2.yaml`은 그대로입니다. 호스트는 처음 부팅할 때 받은 코드를 계속 쓰므로, 이 릴리스로 시작한 호스트에서만 이 릴리스가 동작합니다.
- **CDC 인프라: PostgreSQL 소스가 원래 타입의 `inet`, `cidr`, `macaddr`, `macaddr8` 컬럼을 스트리밍하지 않는다면 다시 배포할 것이 없습니다.** CDC 스택 템플릿과 Debezium 플러그인은 그대로입니다. 이전 버전이 배포한 CDC 인프라는 그 싱크 플러그인을 그대로 쓰며(Start CDC는 새 플러그인을 등록하지 않습니다), MySQL을 포함해 다른 모든 테이블을 예전처럼 스트리밍합니다. 이런 컬럼을 스트리밍하려면 **Delete CDC infrastructure**를 실행하고 이 버전으로 다시 배포하세요. 그러면 싱크 플러그인 v58이 등록됩니다. Full load + CDC에서 적재 전에 하면 스트림 위치를 잃지 않습니다. Full Load나 Start CDC가 복제 슬롯을 만든 뒤라면, teardown이 슬롯과 퍼블리케이션을 삭제하고 다음 Start CDC가 이를 다시 만듭니다. 그 슬롯이 Full Load의 것이었다면 Start CDC 대화 상자에서 *Re-snapshot every table instead*를 고르거나 Full Load를 Drop & reload로 다시 실행하세요(매뉴얼 13장의 *삭제 후 다시 CDC 시작*). 그때까지 Start CDC와 Retry CDC는 그런 테이블을 거부하고, Full load + CDC는 적재 전에 경고합니다.
- **이전 버전이 이런 컬럼을 `text`로 만든 테이블은 그대로 동작합니다(`inet` 기본 키는 예외, 알려진 문제 참고):** Full Load는 예전처럼 적재하고, CDC는 어느 싱크 플러그인에서든 스트리밍합니다. Schema Conversion은 이제 그 컬럼에 원래 타입을 생성하며, Apply는 **Replace existing objects**를 고르지 않으면 기존 테이블을 그대로 둡니다. Replace나 Drop & reload는 원래 타입으로 테이블을 다시 만듭니다: 이전 버전이 배포한 CDC 인프라에서는 그 뒤 Start CDC가 그 테이블을 거부하므로, 먼저 다시 배포하거나, 지금처럼 두려면 Schema Conversion에서 그 컬럼을 `text`로 바꾸세요(키라면 알려진 문제를 보세요).
- **저장된 세션은 복원할 때 이 버전의 규칙으로 다시 평가되므로,** 복원한 Evaluation에 새 등급과 점수가 나옵니다. 이전 버전이 저장한 세션의 PostgreSQL 집계 함수나 윈도 함수는 Evaluation을 다시 실행하기 전까지 함수(Review needed)로 평가됩니다. 이전 버전은 루틴의 종류를 기록하지 않았기 때문입니다.
- **따로 옮길 것이 없고, v0.1.591로 되돌릴 수 있습니다.** v0.1.591은 같은 Full Load 기록, 저장된 세션, 버킷을 읽습니다. 이 버전이 저장한 세션은 저장된 그대로 복원되며, PostgreSQL 집계 함수나 윈도 함수가 있는 세션만 v0.1.591이 모르는 필드 하나(그 루틴의 `unsupported_kind`. 앱 로그가 그 이름을 남깁니다)가 빠진 채 복원됩니다. 트리거와 루틴은 다시 Unsupported로 평가됩니다. 네트워크 주소 컬럼은 다시 `text`로 변환되고, 이전 버전이 배포한 CDC 인프라에서도 그런 테이블을 거부하지 않으므로, 그 싱크가 그 테이블의 변경을 모두 데드레터로 보냅니다.

## v0.1.591

Schema Conversion 기능 릴리스입니다. **Generate DDL for selected** 후에 **Export report: HTML / JSON**으로 변환 리포트를 내려받을 수 있습니다. 변환이 생성된 각 테이블과 뷰를 어떻게 처리하는지를, 도구가 적용하는 DDL에서 읽어 기록합니다. 그 밖에 편집한 DDL에서 컬럼 DEFAULT를 읽는 화면 표시용 판독, 다운로드 오류 메시지 하나의 문구, 복원된 PostgreSQL 세션에서 AI DBA가 읽는 변환된 DDL을 고쳤습니다. ECS Fargate 앱 스택은 이미지만 업데이트하면 되고, CDC 인프라는 다시 배포할 것이 없습니다.

### 추가

- **Schema Conversion에서 생성된 테이블과 뷰의 변환 리포트를 내려받을 수 있습니다. *Generate DDL for selected* 후 *Generated DDL* 행의 *Expand all* 옆에 있는 *Export report: HTML / JSON*입니다.** 리포트는 Apply가 실행하고 Full Load가 데이터를 넣는 DDL에서 읽으므로, 여러분이 편집한 DDL과 여러분이 고른 기본 키 전략을 따릅니다. 테이블마다 다음을 보여 줍니다.
  - 소스 이름과 타깃 이름, 그리고 생성되지 않는다면 그 이유
  - 기본 키, 키 값이 생성되는 방식, 그리고 그 전략을 여러분이 골랐는지 여부
  - 각 컬럼의 소스와 Aurora DSQL에서의 타입, NULL 허용 여부, 기본값, 기본값이 버려진 이유, 일반 컬럼이 되는 생성 컬럼, MySQL의 `ON UPDATE CURRENT_TIMESTAMP`(옮겨지지 않음), 텍스트를 비교하는 방식을 바꾸는 collation, 그리고 Data Migration에서 고른 컬럼 제외(내보내는 시점의 상태)
  - 각 인덱스와 생성되지 않는 인덱스의 이유, 각 외래 키와 그 동작, 그리고 로드 후 추가되는지 빠지는지 생성되지 않는지 여부, CHECK 제약 조건과 그 밖의 제약 조건
  - 화면의 **Conversion warnings**와 **Recommendations**로 나누고 화면과 같은 방식으로 평가한 노트, 그리고 DDL

  그다음에 뷰와, 소스 전체에서 마이그레이션되지 않는 객체가 나옵니다: 트리거, 루틴, 이벤트, 그리고 PostgreSQL에서는 확장, 어떤 컬럼도 소유하지 않는 시퀀스, 행 수준 보안, 데이터베이스 collation도 있습니다. 헤더는 Apply가 어디까지 진행됐는지 알려 줍니다: 아직 적용 전, 이 세션에서 적용됨(객체마다 결과(생성됨, 건너뜀, 실패)와 그 뒤 DDL이 바뀌었는지 여부), 앱이 재시작되기 전에 적용됨(객체별 결과는 남지 않음), 또는 Schema Conversion을 건너뜀입니다. HTML은 따로 열 수 있는 파일 하나로, 한눈에 보는 개수, *Needs attention* 목록, 검색·필터 막대, 테이블마다 접힌 섹션이 있습니다. JSON(`format` `dsql-migration-toolkit/schema-conversion-report`, `format_version` 1)은 같은 사실을 도구용으로 담습니다: 없는 키는 null, false 또는 빈 값을 뜻하며, `exists_on_target`은 도구가 모를 때만 빠집니다. 파일 이름은 `schema_conversion_report_<database 또는 host>_<YYYYMMDD-HHMMSS>.html`(또는 `.json`)입니다. 리포트는 진행 알림을 띄운 채 백그라운드에서 만들어지며, 데이터베이스를 호출하지 않고, 소스나 타깃에서 아무것도 바꾸지 않으며, AI 출력, 자격증명, 행 데이터를 담지 않습니다. 적용이 실행되는 동안에는 버튼을 쓸 수 없으므로, 리포트에는 적용 결과가 들어갑니다. 파일은 페이지의 기존 연결로 브라우저에 전달되므로, 새 경로(route), 포트, 설정은 없습니다. MySQL과 PostgreSQL 소스 모두 해당합니다.
- **`dsql_migrator`를 import하는 프로그램을 위한 새 공개 헬퍼**(기존 시그니처는 그대로 동작합니다):
  - 새 모듈: `dsql_migrator.core.conversion_report`에는 리포트의 레코드와 `table_record`, `view_record`, `foreign_key_statement_facts`, 그리고 레코드를 iterable로 받아 하나씩 렌더링하는 `render_report_json` / `render_report_html`이 있습니다. `dsql_migrator.ui.schema_conversion_report`(NiceGUI를 import하지 않음)에는 `ConversionReportInputs`와, `ReportDownload`를 돌려주는 `conversion_report_download(inputs, fmt)`(`fmt`는 `html` 또는 `json`)가 있습니다.
  - `dsql_migrator.core.converter`: `parse_target_column_texts(create_ddl)`는 CREATE TABLE의 각 컬럼을 쓰인 그대로 읽습니다. 타입, NOT NULL, 인라인 키, 기본값, identity 절, 생성 식, collation, CHECK와 테이블의 CHECK를 담으며(`TargetTableText`, `TargetColumnText`, `TargetCheckText`), DDL을 읽을 수 없으면 `None`입니다. `secondary_index_plan(table, *, is_postgres=False, reserved_secondary=0, index_names=None)`은 소스 인덱스마다 `IndexPlan`을 주며, 여기에는 `CREATE INDEX ASYNC` 문이나 문이 없는 이유인 `IndexSkip`(`EXPRESSION_INDEX`, `FULLTEXT_OR_SPATIAL`, `MORE_THAN_8_COLUMNS`, `UNINDEXABLE_COLUMN`, `UNCARRIABLE_UNIQUE_PREDICATE`, `OVER_INDEX_LIMIT`)이 들어 있습니다. `loss_severity(notes)`는 화면의 캡션처럼 손실 노트만으로 테이블을 평가합니다. `collation_changes_behaviour(column, *, is_postgres)`는 두 collation 노트가 함께 쓰는 규칙입니다. `split_conversion_notes`는 `dsql_migrator.ui.schema_conversion`에서 이곳으로 옮겨졌고, 원래 모듈도 계속 다시 내보냅니다(re-export).
  - `dsql_migrator.core.ddl_text`: `primary_key_strategy_from_ddl(table, target_ddl)`은 DDL이 담은 기본 키 전략을 돌려주며(해당하는 전략이 없으면 `None`이며, 편집한 DDL이 생성 키를 어느 전략도 만들지 않는 형태(`uuid` 키나 `DEFAULT`가 있는 키 등)로 선언한 경우도 그렇습니다. `CONVERT_TO_UUID`는 돌려주지 않음), `PRIMARY_KEY_STRATEGY_LABELS`는 선택기 타일의 제목입니다. 둘 다 `dsql_migrator.ui.schema_conversion_apply`에서도 import할 수 있습니다.
  - `dsql_migrator.ui.schema_conversion_apply`: `ObjectApplyResult.ddl_digest`는 객체를 적용할 때 쓴 DDL의 다이제스트이며(기본값 `""`, 결과의 동등 비교와 해시에는 들어가지 않음), `apply_unit_digest(ddls)`가 이를 계산합니다.
  - `dsql_migrator.ui.evaluation`: `report_filename_stem`이 선택적 키워드 전용(keyword-only) 인자 `prefix`를 받으며(기본값이 `compatibility_assessment`이므로 Evaluation의 파일 이름은 바뀌지 않음), `report_identity_lines(result, *, exported_at)`는 내보내는 두 리포트가 모두 맨 앞에 두는 Source, Target, Assessed, Exported, Tool version 줄을 돌려줍니다.
  - `dsql_migrator.ui.schema_conversion`: `effective_table_notes`는 저장된 스크립트의 기본 키 전략에 맞춰 화면이 노트를 바꾼 뒤의 테이블 노트를 돌려주며, `build_schema_conversion_screen`은 선택적 키워드 전용 인자 `data_migration_state`를 받습니다.
  - `dsql_migrator.core.assessor.PG_EXTENSION_UNSUPPORTED_RULE_ID`와 `PG_DATABASE_COLLATION_RULE_ID`, 그리고 변환 리포트가 함께 쓰는 Evaluation HTML 리포트의 스타일시트 `dsql_migrator.core.assessment_report.REPORT_BASE_CSS`(Evaluation 리포트는 그대로임).

### 변경

- **내부 변경으로 동작은 바뀌지 않습니다:** 보조 인덱스 DDL과 테이블별 인덱스 한도는 이제 하나의 인덱스 계획(`secondary_index_plan`)에서, 두 collation 노트는 `collation_changes_behaviour`에서, Schema Conversion 화면의 노트 교체, 캡션의 평가, 기본 키 전략 타일은 위의 공용 헬퍼에서 나옵니다. 생성되는 DDL, 노트, Evaluation 리포트는 그대로이며, 테스트 코퍼스에서 v0.1.590의 출력과 대조해 고정했습니다.

### 수정

- **편집한 DDL에 쓰인 그대로 읽는 컬럼의 DEFAULT가 더 이상 그 뒤의 절까지 끌어오지 않습니다.** Data Migration에서 컬럼 제외에 대한 노트가 이 텍스트를 인용합니다(*DEFAULT … is dropped for the migration and restored at Cut over*, 그리고 omit-only 항목의 *Aurora DSQL fills its DEFAULT …*). `id INT DEFAULT 0 PRIMARY KEY`는 기본값 `0 PRIMARY KEY`로 읽혔고, `ARRAY[1, 2]` 안의 쉼표는 기본값을 `ARRAY[1`로 잘랐으며, 인라인 외래 키의 `ON DELETE SET DEFAULT ON UPDATE CASCADE`에 있는 `SET DEFAULT`는 컬럼의 DEFAULT(`ON UPDATE CASCADE`)로 읽혔습니다. 화면 표시에만 해당합니다: Apply, 제외 오버레이, Cut over는 이 텍스트를 쓴 적이 없습니다. 도구가 생성하는 DDL에는 이런 형태가 없으므로, DDL을 편집한 테이블만 영향을 받았습니다.
- **Evaluation 리포트 다운로드(`dsql_migrator.ui.evaluation`)의 형식 검사가 이제 세 형식을 모두 밝힙니다: `(use 'json', 'text', or 'html')`.** 예전에는 HTML 내보내기가 추가된 지 한참 뒤에도 `(use 'json' or 'text')`라고 했습니다. 이 문구는 평가 리포트 렌더러의 것이며, 렌더러가 이 검사보다 먼저 알 수 없는 형식을 거부하므로, 화면에도 `assessment_download`에도 예전 문구가 나온 적은 없습니다.
- **AI DBA가 테이블이나 뷰의 변환된 DDL을 조회할 때, 복원된 PostgreSQL 세션에는 이제 Schema Conversion처럼 PostgreSQL 규칙을 씁니다.** PostgreSQL 소스는 기록했지만 그 주소는 기록하지 않은 스냅샷(v0.1.413 이하가 저장한 것)에서 복원한 세션에서는, 소스를 다시 연결하기 전까지 이 조회가 소스를 MySQL로 보았으므로, AI DBA는 Apply가 실행하지 않는 DDL을 놓고 답했습니다: `text[]` 컬럼은 Apply가 `JSONB`로 쓰는데 `TEXT[]`로 남았고, `int4range` 컬럼은 Apply가 `TEXT`로 쓰는데 `INT4RANGE`로 남았으며, 소스 DDL은 MySQL의 백틱 형식으로 나왔습니다. AI DBA의 답변에만 해당합니다: 화면, Apply, Full Load는 이미 세션의 엔진을 읽었습니다.

### 문서

- **매뉴얼 2장이 변환 리포트를 설명합니다:** 새 하위 절 [변환 리포트 다운로드](docs/manual/ko/02-evaluation-and-schema-conversion.md#변환-리포트-다운로드)가 리포트가 기록하는 것, 헤더의 적용 상태가 뜻하는 것, JSON의 최상위 키, 파일 이름을 설명하고, *검토, 편집, 적용*이 버튼을 나열하며, §2.1의 내보내기 항목이 이 절을 가리킵니다. 영어, 한국어, 일본어 모두 같습니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이미지만 업데이트하면 됩니다. `ContainerImageUri`를 0.1.591 이미지로 설정하세요.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **단일 EC2 호스트: 할 일이 없습니다.** `deploy/cloudformation-ec2.yaml`은 그대로입니다. 호스트는 처음 부팅할 때 받은 코드를 계속 쓰므로, 이 릴리스로 시작한 호스트에만 변환 리포트가 있습니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 싱크 플러그인은 여전히 v57이고, CDC 스택 템플릿은 그대로입니다.
- **따로 옮길 것이 없고, v0.1.590으로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.590과 같은 Full Load 기록, 저장된 세션, 버킷을 읽고 쓰며 같은 설정을 받아들이고, 새로 추가한 것은 저장하지 않습니다. v0.1.590의 Schema Conversion에는 *Export report* 버튼이 없습니다.

## v0.1.590

이름을 바꾸고 S3 버킷 거부 메시지를 다듬은 릴리스입니다. 배포 이름(distribution)과 명령 이름이 이제 `dsql-migration-toolkit`이고, 앱의 제목은 *Aurora DSQL Migration Toolkit*입니다. `mysql-dsql-migrator` 명령도 계속 동작하며 AWS 리소스 이름은 하나도 바뀌지 않으므로, 기존 스택, 저장된 세션, CDC 파이프라인은 할 일이 없습니다. 관리형 버킷이나 상태 S3 버킷의 거부는 이제 각자의 경우에 맞는 해결 방법을 알려 줍니다. ECS Fargate 앱 스택은 이미지만 업데이트하면 되고, CDC 인프라는 다시 배포할 것이 없습니다.

### 변경

- **배포 이름과 명령 이름이 이제 `dsql-migration-toolkit`입니다(이전 `mysql-dsql-migrator`). 앱은 `uv run dsql-migration-toolkit ui`로 실행합니다.** `mysql-dsql-migrator` 명령은 같은 프로그램의 두 번째 이름으로 영구히 남으므로, 스크립트, 셸 별칭, 단일 EC2 호스트의 systemd 유닛(여전히 `mysql-dsql-migrator ui`를 실행합니다)은 바꿀 것이 없습니다. 어느 이름으로 실행하든 `--version`과 `--help`는 이제 `dsql-migration-toolkit`을 출력합니다. 컨테이너 이미지의 ENTRYPOINT는 이제 `dsql-migration-toolkit`이며, 명령(`ui` 등)만 덮어쓰는 ECS 태스크는 예전처럼 실행됩니다. Python 패키지는 `dsql_migrator` 그대로이므로 이름 변경은 이를 import하는 프로그램에 영향을 주지 않습니다.
- **앱의 헤더와 브라우저 탭 제목이 이제 *Aurora DSQL Migration Toolkit*입니다**(이전 *Aurora DSQL Migration Tool*과 *DSQL Migration Tool*). README, 매뉴얼, 배포 가이드, `NOTICE`, `THIRD-PARTY-NOTICES.md`도 같은 이름을 씁니다.
- **바뀌지 않는 것: 모든 AWS 리소스 이름.** 컨테이너 이미지 리포지토리(`public.ecr.aws/z0q0i9j0/mysql-dsql-migrator`), 관리형 버킷(`mysql-dsql-migrator-plugins-<account>-<region>`, 새 버킷은 `-an`이 붙음), CDC 소스 시크릿(`mysql-dsql-migrator/cdc/<stack>/source`), CDC 메트릭 네임스페이스 `MysqlDsqlMigrator/CDC`, 앱의 로그 그룹(`/ecs/<stack>-mysql-dsql-migrator`), 배포 가이드의 예시 스택 이름, `DSQL_MIGRATOR_` 설정은 이름이 그대로입니다.
- **내부 변경으로 동작은 바뀌지 않습니다: 오프셋 시더의 빌드를 `deploy/cdc-stack/lambda/requirements.lock`이 고정합니다.** 이 파일은 `connectors/plugins/offset-seeder-lambda.zip`에 포함된 배포 패키지 10개의 정확한 버전(kafka-python 3.0.10과 aws-msk-iam-sasl-signer-python 1.0.2, 그리고 서명기의 의존성)이며, 테스트가 클론할 때마다 커밋된 zip과 `THIRD-PARTY-NOTICES.md`를 이 파일과 대조합니다. zip은 바뀌지 않았습니다.
- **`dsql_migrator.core.s3_provision.state_bucket`이 키워드 전용(keyword-only) 필수 인자 `setting`을 받습니다:** 버킷 이름을 정하는 설정(`DSQL_MIGRATOR_JOB_STATE_BUCKET` 등)으로, 버킷이 거부되면 거부 메시지가 운영자에게 이 설정을 바꾸라고 합니다. 이 인자 없이 호출하면 `TypeError`가 발생합니다. 거부 메시지의 해결 방법을 위해 새로 생긴 것: `dsql_migrator.core.s3_ownership`에 `Remedy`(거부가 운영자에게 알려 주는 할 일)와 `DELETE_OR_SUPPORT`(이전 버전이 준 유일한 해결 방법이며 여전히 기본값)가 추가되었고, `OwnedBucket`, `not_owned_message`, `already_exists_message`는 선택적 키워드 전용 인자 `remedy`를 받으며, `OwnedBucket`에는 `remedy` 속성이 생겼습니다. `dsql_migrator.core.s3_provision`에는 관리형 버킷의 이전 이름이 거부될 때의 해결 방법을 돌려주는 `managed_bucket_remedy(name, owner, region)`이 추가되었습니다(다른 이름이면 `None`).

### 수정

- **관리형 버킷이나 상태 버킷의 거부가 이제 각자의 경우에 맞는 할 일을 알려 줍니다.** v0.1.587부터 v0.1.589까지는 거부된 버킷에 "If the bucket is yours in another AWS account, empty and delete it there (S3 cannot rename a bucket), then retry; otherwise, contact AWS Support"라는 해결 방법 하나만 주었는데, v0.1.589의 `-an` 버킷 이후로 이 방법은 도구에 다른 이름이 없는 곳에서만 맞습니다. 이제는 다음과 같습니다.
  - **me-south-1과 me-central-1에서** 다른 계정이 관리형 버킷 이름의 버킷을 소유한 경우: 거부 메시지가 먼저 그 리전에는 S3 계정 리전 네임스페이스가 없어 도구가 그곳에서 쓸 다른 이름이 없다고 밝히고, 그다음 위의 해결 방법을 줍니다.
  - **`DSQL_MIGRATOR_JOB_STATE_BUCKET`이나 `DSQL_MIGRATOR_SESSION_STATE_BUCKET`을 직접 정한 버킷 이름으로 설정했는데** 다른 계정이 그 버킷을 소유한 경우: 그 설정이 내 계정이 소유한 버킷을 가리키게 하거나, 도구가 관리형 버킷으로 읽는 `mysql-dsql-migrator-plugins-<account>-<region>`(ECS Fargate 템플릿이 설정하는 값)으로 바꾼 뒤 앱을 재시작하라고 합니다. 도구가 그 이름을 정했다거나 CDC가 그 버킷에서 실행되었을 수 있다는 말은 더 이상 하지 않습니다.
  - **쓸 수 있는 관리형 버킷이 없는 경우**(v0.1.589보다 오래된 앱 스택 템플릿, SCP, 권한 경계 때문에 이 자격 증명이 `-an` 버킷을 만들 수 없고, 이전 이름은 다른 계정의 것이거나 그것도 만들 수 없는 경우): 해결 방법은 하나뿐입니다. 이 자격 증명에 `s3:x-amz-bucket-namespace`가 `account-regional`인 요청에 대해 `-an` 이름의 `s3:CreateBucket`을, 그리고 그 버킷의 `s3:ListBucket`을 허용하라고 하며, 이 버전의 앱 스택 템플릿이 이를 부여합니다. 그 안에 들어간 이전 이름의 거부는 더 이상 위의 해결 방법이나, 다른 계정이 가져갈 수 있는 이름인 이전 이름의 버킷을 직접 만들라는 말을 덧붙이지 않습니다.
  - **기존 배포가 유지해 온 이전 이름의 버킷이 앱 실행 중에 거부된 경우**(소유자가 버킷을 삭제했고 다른 계정이 그 이름을 만든 경우): 다시 시도하라고 하며(작업·세션 상태는 다음 저장 때 다시 시도합니다), 그러면 도구가 `-an` 버킷으로 옮겨 갑니다. 거부된 버킷의 내용은 그곳으로 복사되지 않습니다. 이 자격 증명이 `-an` 이름을 쓸 수 없으면(이미지만 업데이트한 앱 스택은 이전 이름만 허용하는 예전 템플릿을 유지합니다), 다시 시도만으로는 두 이름이 모두 거부되므로, 거부 메시지가 S3의 응답과 함께 그렇다고 밝히고 먼저 그 이름을 허용하라고 합니다.

### 문서

- **README, 매뉴얼, 배포 가이드가 앱을 `uv run dsql-migration-toolkit ui`로 실행하며,** README와 매뉴얼 [§1.2](docs/manual/ko/01-setup.md#12-로컬에서-실행)가 이전 명령도 계속 동작한다고 밝힙니다. 영어, 한국어, 일본어 모두 같습니다. AWS 리소스(관리형 버킷, CDC 시크릿, 로그 그룹, 이미지 리포지토리, 스택 이름)를 가리키는 문장은 그 실제 이름을 그대로 씁니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이미지만 업데이트하면 됩니다. `ContainerImageUri`를 0.1.590 이미지로 설정하세요.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없으며, 이미지는 같은 리포지토리에 있습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **단일 EC2 호스트: 할 일이 없습니다.** `deploy/cloudformation-ec2.yaml`은 주석만 바뀌었고, 호스트의 사용자 데이터는 그대로입니다. 이 릴리스로 시작한 호스트나 스택 업데이트가 교체한 호스트(리포지토리를 다시 클론합니다)는 `dsql-migration-toolkit`을 설치하고, 그 systemd 유닛은 이 릴리스가 유지하는 `mysql-dsql-migrator ui`를 계속 실행합니다. 호스트는 처음 부팅할 때 받은 코드를 계속 씁니다. 실제 호스트에서는 테스트하지 않았습니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 싱크 플러그인은 여전히 v57이고, CDC 스택 템플릿은 그대로입니다.
- **로컬 실행(리포지토리의 `.venv`): `uv run`만 하지 말고 `uv sync`를 한 번 실행하세요.** `uv sync`는 설치된 `mysql-dsql-migrator` 배포 패키지를 `dsql-migration-toolkit`으로 바꿉니다. 반면 `uv run`은 `dsql-migration-toolkit`을 이전 배포 패키지 옆에 설치하며, 그러면 다음 `uv sync`가 이전 배포 패키지를 지울 때 `mysql-dsql-migrator` 명령도 함께 지웁니다. `uv sync --reinstall-package dsql-migration-toolkit`을 실행하면 그 명령이 돌아옵니다. **직접 만든 가상환경**(`uv sync`는 이를 그대로 둡니다): 프로젝트를 그 가상환경에 다시 설치하세요. `pip uninstall mysql-dsql-migrator` 다음에 `pip install -e .`를 실행하거나, `uv sync --active`를 실행합니다(`uv.lock`에 없는 패키지도 지웁니다). 그 전까지 이 릴리스 이전에 설치한 가상환경에는 `mysql-dsql-migrator` 명령만 있고, 설치할 때의 버전을 표시합니다. 이름 변경은 `dsql_migrator`를 import하는 프로그램에 영향을 주지 않습니다.
- **따로 옮길 것이 없고, v0.1.589로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.589와 같은 Full Load 기록, 저장된 세션, 버킷을 읽고 쓰며 같은 설정을 받아들입니다. v0.1.589는 예전 제목과 거부 메시지를 다시 보여 줍니다.

## v0.1.589

관리형 S3 버킷을 강화한 CDC 기능 릴리스입니다. 이 버전이 배포한 CDC 인프라(싱크 플러그인 v57)는 테이블 이름에 `.`이 들어간 테이블을 스트리밍하며, 그 싱크는 더 이상 Debezium 톰스톤을 적용하지 않습니다. Evaluation은 이제 Kafka 토픽 이름 때문에 CDC가 스트리밍할 수 없는 테이블을 표시합니다. 아직 관리형 버킷이 없는 계정과 리전에서는 이제 도구가 그 버킷을 내 계정의 S3 계정 리전 네임스페이스(account regional namespace)에 `mysql-dsql-migrator-plugins-<account>-<region>-an`으로 만들며, 다른 계정은 이 버킷을 만들 수 없습니다(me-south-1과 me-central-1은 이전 이름을 유지합니다). 이전 이름의 버킷이 이미 있는 계정과 리전은 그 버킷을 계속 씁니다. ECS Fargate 앱 스택은 이 릴리스의 템플릿(그 IAM 역할이 새 이름에 대한 권한을 부여합니다)과 0.1.589 이미지로 업데이트하세요. CDC 인프라는 그런 테이블을 스트리밍하거나 새 싱크와 오프셋 시더를 받으려는 경우에만 Delete CDC infrastructure 후 새로 배포하면 됩니다. 나머지는 CDC 모니터, Start CDC, Validation 수정, 두 가지 외관 변경, 문서, 그리고 내부 리팩터링입니다.

### 보안

- **새 관리형 버킷은 이제 내 계정의 S3 계정 리전 네임스페이스에 있는 `mysql-dsql-migrator-plugins-<account>-<region>-an`이며, 그곳에서는 내 계정만 그 이름의 버킷을 만들 수 있습니다.** v0.1.587과 v0.1.588은 다른 AWS 계정이 소유한, 이전 이름 `mysql-dsql-migrator-plugins-<account>-<region>`의 버킷을 거부하지만, 내 계정 ID를 아는 사람은 누구나 그 이름을 먼저 만들어 도구가 쓸 버킷을 없앨 수 있습니다(v0.1.587의 알려진 문제). 이제 도구는 `-an` 버킷이 있으면 그 버킷을 씁니다. 없으면 이전 이름의 버킷이 있고 내 계정이 그 버킷을 소유하는 동안에는 그 버킷과 그 안의 상태를 계속 쓰므로(아무것도 복사하거나 옮기지 않습니다) 기존 배포는 자기 버킷을 유지합니다. 그것도 아니면 `-an` 버킷을 만들며, 다른 계정이 이전 이름을 가지고 있는 동안에도 그렇습니다. 이 자격 증명이 `-an` 버킷을 만들 수 없고(이 버전보다 오래된 앱 스택 템플릿, 또는 이를 금지하는 SCP나 권한 경계) 이전 이름의 버킷도 없을 때에만, 이전 버전처럼 대신 이전 이름으로 버킷을 만들고 활동 로그에 경고를 남깁니다. 계정 리전 네임스페이스가 없는 me-south-1과 me-central-1은 이전 이름을 유지합니다. Deploy CDC infrastructure, Start CDC, Retry CDC, 그리고 ECS Fargate에서는 작업·세션 상태와 컬럼 제외가 제거하는 DEFAULT의 기록이 모두 같은 버킷을 쓰며, 활동 로그의 *S3 bucket in use* 항목이 그 버킷과 그 이유를 밝힙니다. `DSQL_MIGRATOR_JOB_STATE_BUCKET`이나 `DSQL_MIGRATOR_SESSION_STATE_BUCKET`을 ECS Fargate 템플릿이 설정하는 것처럼 앱이 실행되는 계정과 리전의 이전 이름으로 설정하면 관리형 버킷을 뜻하며, 그 밖의 값은 주어진 그대로 씁니다. 버킷을 만드는 요청을 빼고 버킷에 보내는 모든 요청은 여전히 내 계정을 예상 소유자로 지정합니다. 도구의 버킷 코드를 실행하는 프로브로 라이브 검증했고(배포가 없는 리전에서 계정 리전 네임스페이스에 `-an` 버킷을 만들었고 us-east-1에서도 마찬가지였으며, 다른 계정을 예상 소유자로 지정한 요청은 거부되었습니다), 네임스페이스 조건은 IAM 정책 시뮬레이션으로 검증했습니다. ECS Fargate에서 v0.1.588의 템플릿으로(이미지만 업데이트한 경우와 같이) 실행한 MySQL과 PostgreSQL CDC는 기존의 이전 이름 버킷을 계속 사용했습니다. 이 릴리스의 템플릿과 이미지로 업데이트한 뒤에도 ECS Fargate 앱은 기존의 이전 이름 버킷을 계속 사용했고(*S3 bucket in use* 항목이 그렇게 기록합니다), `-an` 버킷은 만들지 않았습니다.
- **앱 템플릿의 IAM 역할이 이제 관리형 버킷의 두 이름 모두에 권한을 부여하며, `-an` 이름은 내 계정의 S3 계정 리전 네임스페이스에서만 만들 수 있습니다.** `deploy/cloudformation.yaml`(태스크 역할, CDC 배포 역할)과 `deploy/cloudformation-ec2.yaml`(호스트 역할, CDC 배포 역할)에서 `s3:CreateBucket`을 뺀 버킷의 모든 권한이 `-an` 이름과 이전 이름을 지정하며, 각각 여전히 `s3:ResourceAccount` = 내 계정 ID 조건(v0.1.588)이 붙습니다. `-an` 이름에 대한 `s3:CreateBucket`에는 `s3:x-amz-bucket-namespace` = `account-regional`이 필요합니다. 이전 이름에 대한 `s3:CreateBucket`은 그 조건 없이 남으며, 이는 이전 앱 버전, me-south-1과 me-central-1, 그리고 두 버킷이 모두 아직 없는 곳에서 `-an` 이름을 만들 수 없는 자격 증명을 위한 것입니다. ECS Fargate 템플릿의 작업·세션 상태 설정은 이전 이름을 유지하며, 이 버전은 그 이름을 관리형 버킷으로 읽고 오래된 이미지는 예전처럼 씁니다. CDC 스택 템플릿(`deploy/cdc-stack/cdc-stack.yaml`)은 주석만 바뀝니다.

### 추가

- **이 버전이 배포한 CDC 인프라(싱크 플러그인 v57)에서 CDC가 이제 MySQL `shop`.`orders.v2`나 PostgreSQL `app."orders.v2"`처럼 테이블 이름에 `.`이 들어간 테이블을 스트리밍합니다.** Start CDC는 그런 테이블의 캡처 항목을 각 `.`을 이스케이프해 쓰므로, `shop.orders_v2`나 `shop.ordersXv2`처럼 이름이 비슷한, 선택하지 않은 테이블은 캡처되지 않습니다(MySQL에서는 이름에 `.`이 들어간 데이터베이스의 테이블은 여전히 캡처될 수 있습니다: 알려진 문제 참조). 싱크는 다른 모든 단계처럼 정규화된 이름을 첫 `.`에서 나누어 읽으며, 데이터베이스(MySQL)나 스키마(PostgreSQL) 이름에 `.`이 들어간 변경이나 소스 테이블을 밝히지 않는 변경은, 나눈 이름에서 읽어 낸 테이블에 쓰는 대신 dead-letter합니다. 그런 테이블의 dead letter, stream lag, 적용된 작업, 값 변환 실패는 그 테이블 자신의 이름으로 표시됩니다. 이전 버전이 배포한 CDC 인프라에서는, 인프라를 삭제하고 다시 배포할 때까지 Start CDC와 Retry CDC가 무엇이든 바꾸기 전에 그런 테이블을 거부하고(*Table names CDC cannot stream*, 그 인프라의 싱크 플러그인을 밝힘), Full load + CDC에서는 Full Load 단계가 로드 전에 경고합니다(업그레이드 참고 참조). 어느 CDC 인프라에서든 여전히 거부되는 것은 `shop.orders.v2`와 `shop.orders_v2`처럼 이름이 `.`과 `_`만 다른 두 테이블(둘 중 하나만 캡처하세요), Kafka가 토픽 이름에 허용하지 않는 문자, 그리고 어느 단계도 지원하지 않는, 이름에 `.`이 들어간 데이터베이스나 스키마의 테이블(Evaluation이 Unsupported, `DOTTED_SCHEMA_NAME`으로 보고합니다)과 함께, 다른 곳에 있으면서 정규화된 이름이 그 테이블 중 하나와 같은 테이블입니다(데이터베이스 `shop`의 테이블 `orders.v2`와 데이터베이스 `shop.orders`의 테이블 `v2`는 둘 다 `shop.orders.v2`). Data Migration은 마지막 두 가지를 Evaluation 리포트에서 가져오며, 리포트가 없으면 싱크가 최후의 방어선이 되어 그런 변경을 dead-letter합니다. ECS Fargate에서 MySQL과 PostgreSQL 소스로 라이브 검증했습니다(insert, update, 기본 키 변경, delete와 재삽입; 선택하지 않은 비슷한 이름의 테이블은 캡처되지 않음; CHECKSUM Validation 일치).
- **Evaluation이 이제 Kafka 토픽 이름 때문에 CDC가 스트리밍할 수 없는 테이블마다 `CDC_TOPIC_NAME`(Recommended, 조언만)을 보고합니다:** 이름에 ASCII 영문자, 숫자, `.`, `_`, `-` 이외의 문자가 있거나, 다른 테이블의 이름과 `.`과 `_`만 다른 경우입니다(CDC는 둘 중 하나만 스트리밍할 수 있습니다). 예전에는 Evaluation이 아무것도 알리지 않았고, Data Migration 단계만 그런 테이블을 표시했습니다: Full Load 단계의 경고와, Deploy CDC infrastructure, Start CDC, Retry CDC의 거부입니다. 이 발견 항목은 작업량을 더하지 않고 테이블의 분류도 바꾸지 않으며, Full load only 마이그레이션에는 영향이 없습니다. Evaluation은 이 버전이 배포한 CDC 인프라와 같은 기준으로 이름을 판단하므로, 테이블 이름 안의 `.`에는 발견 항목이 붙지 않습니다. 다만 이전 버전이 배포한 CDC 인프라는 그런 테이블을 거부합니다. 이름에 `.`이 들어간 데이터베이스나 스키마의 테이블은 `DOTTED_SCHEMA_NAME` 발견 항목만 받으며, 다른 어떤 테이블의 쌍둥이로도 세지 않습니다. MySQL과 PostgreSQL 소스 모두에 해당합니다.

### 변경

- **이 버전이 배포한 CDC 인프라에서는 싱크가 delete 뒤에 오는 Debezium 톰스톤을 더 이상 적용하지 않습니다: 그 앞의 delete 이벤트(op=d)가 곧 삭제입니다.** 이제 소스의 delete 하나마다 Aurora DSQL에서 `DELETE`가 한 번 실행되며, 예전에는 재키잉하지 않은 테이블에서 아무것도 바꾸지 않는 두 번째 `DELETE`가 실행됐습니다. `DeletesApplied`는 예전과 같게 세며, `d (tombstone)`이라고 적힌 dead letter는 더 이상 생기지 않습니다. 톰스톤은 싱크가 Kafka 토픽 이름에서 테이블을 알아내는 유일한 레코드였는데, 테이블 이름 안의 `.`은 그 토픽 이름을 모호하게 만듭니다. 잃는 것은 없습니다: 두 소스 커넥터 모두 모든 delete 이벤트를 내보내며, 데이터 토픽은 압축(compaction)되지 않습니다. MySQL과 PostgreSQL 소스로 라이브 검증했습니다(`DeletesApplied`가 소스의 삭제 수와 같았습니다). 이전 버전이 배포한 CDC 인프라는 삭제하고 다시 배포할 때까지 자신의 싱크를 유지합니다.
- **Schema Conversion의 REPLACE 확인 창이 이제 삭제할 대상을 *This cannot be undone* 제목의 경고 알림으로 보여 줍니다.** 예전에는 따로 놓인 빨간 텍스트였습니다. 제목, 본문, 빨간 확인 버튼은 그대로입니다. 사이드바에서 현재 항목의 강조 표시는 앱의 표준 연한 파란색을 쓰고, CDC 단계의 카탈로그 드리프트(catalog drift) 알림과 스키마 드리프트(schema drift) 배너는 표준 알림 간격을 씁니다. 바뀐 것은 외관뿐입니다.
- **동작을 바꾸지 않는 내부 리팩터링:** 큰 모듈 분할(변환기, 평가기(assessor), AI DBA의 프롬프트, CDC 배포기, PostgreSQL 슬롯 코드, 스키마 적용기(schema applier), Schema Conversion 적용 코드, Data Migration 화면 포함), 중복된 규칙 통합, 그리고 CDC 싱크의 재시도 코드 통합(여전히 싱크 플러그인 v57). 옮긴 이름은 예전 모듈에서도 그대로 import할 수 있습니다. 예외는 컬럼 제외 오버레이와 cut over의 DEFAULT 복원으로, `dsql_migrator.core.schema_applier`에서 `dsql_migrator.core.exclusion_overlay`로 옮겨졌고 그곳에서만 import할 수 있습니다: `apply_exclusion_overlay`, `build_overlay_statements`, `ddl_column_facts`, `OverlayStatement`, `OverlayOutcome`, `OverlayRefusedError`와 `OverlayVerifyError`(여전히 `SchemaApplyError`의 하위 클래스), `restore_column_default`, `restore_default_statement`, `RestoreOutcome`, `is_single_sql_expression`.
- **관리형 버킷 변경에 따라 `dsql_migrator.core.s3_provision.plugin_bucket_name`이 없어졌습니다:** `earlier_plugin_bucket_name(account_id, region)`은 그 함수가 반환하던 이름을, `regional_plugin_bucket_name(account_id, region)`은 `-an` 이름을, `managed_bucket_name(s3_client, account_id, region)`은 도구가 쓰는 버킷(없으면 만듦)을 반환합니다. `ensure_plugin_bucket`과 `ensure_and_upload_plugins`는 시그니처를 유지하며 이제 그 버킷을 쓰므로, `-an` 버킷을 반환할 수 있습니다.
- **선택적 키워드 전용(keyword-only) 인자가 추가되었습니다:** `dsql_migrator.core.cdc.topic_name_refusal`과 `topic_name_refused_tables`는 `sink_plugin`과 `dotted_schema_tables`를 받으며(기본값 `None`은 가장 오래된 싱크 플러그인 기준으로 판단하므로, 테이블 이름 안의 `.`은 새 문구와 함께 여전히 거부됩니다), `dsql_migrator.core.cdc_value_conversion.parse_value_conversion_failure`와 `MskConnectController.value_conversion_failures`는 `tables`를 받습니다.

### 수정

- **Deploy CDC infrastructure 뒤에 관리형 버킷이 삭제되었어도 Start CDC와 Retry CDC가 더 이상 멈추지 않습니다:** cdc-stack 템플릿을 스테이징하기 전에, Deploy CDC infrastructure처럼 앱 자신의 자격 증명으로 관리형 버킷을 고르고 없으면 만듭니다(me-south-1과 me-central-1 밖에서는 `-an` 버킷이며, 삭제된 버킷이 이전 이름이었어도 그렇습니다). 이전 버전은 멈추고 CDC 인프라를 삭제한 뒤 다시 배포하라고 했는데, 그러면 스트림이 도달한 위치를 잃습니다.
- **CDC 모니터가 아직 싱크 메트릭을 게시하지 않은 테이블을, 다른 데이터베이스나 스키마에 있는 같은 이름의 테이블의 stream lag와 적용된 작업으로 더 이상 표시하지 않습니다**(`orders`라는 이름으로 게시된 테이블이 `b.orders`뿐일 때 `a.orders`를 `b.orders`의 값으로). 그런 테이블은 자신의 메트릭이 도착할 때까지 행 수 수치를 보여 줍니다.
- **Aurora DSQL이 키를 읽기 커서와 다르게 비교할 때, Validation의 고아 검사(Full Load나 Cut over가 외래 키를 추가하기 전에도 실행됩니다)와 단일 컬럼 키에 대한 정확한 타깃 행 수 세기가 더 이상 같은 페이지를 끝없이 읽지 않습니다:** 다른 페이지 단위 읽기가 이미 그랬듯 오류(*A keyset page of the target did not move past the key it was read after*)와 함께 멈추므로, 그 테이블은 비교되지 않고 그 외래 키는 추가되지 않습니다.
- **이 버전이 배포한 CDC 인프라에서, Kafka가 토픽을 거부해 롤백된 Start CDC는 이제 활동 로그에 그 토픽과 할 일을 밝힙니다**(*Kafka refused to create the CDC topic …*; CDC 인프라를 삭제하고 다시 배포하세요). Kafka는 허용하지 않는 이름과, 이전 Start CDC가 클러스터에 남긴 토픽과 `.`과 `_`만 다른 이름을 거부합니다. 예전에는 스택 이벤트가 CloudWatch 로그 스트림을 보라고만 했습니다. 이는 Lambda 경로(ECS Fargate나 로컬에서 실행하는 MySQL)의 경우이며, External 경로(PostgreSQL 소스, 또는 단일 EC2 호스트의 MySQL)는 이미 토픽을 밝혔습니다.

### 알려진 문제

- **S3 계정 리전 네임스페이스가 없는 me-south-1과 me-central-1에서는 v0.1.587의 알려진 문제가 남아 있습니다:** 다른 계정이 이전 이름의 버킷을 가지고 있는 동안에는 도구가 그곳에서 쓸 수 있는 버킷이 없습니다. 그 버킷이 다른 계정에 있는 내 버킷이라면 그 계정에서 버킷을 비우고 삭제하세요. 그렇지 않다면 AWS Support에 문의하세요. 다른 리전에서도 SCP나 권한 경계가 `-an` 버킷 생성을 금지하고 다른 계정이 이전 이름을 가지고 있으면 마찬가지이며, 그때 오류가 두 버킷과 허용해야 할 권한을 밝힙니다.
- **MySQL에서 이 버전이 배포한 CDC 인프라를 쓰면, 테이블 이름에 `.`이 들어간 테이블은 이름에 `.`이 들어간 데이터베이스의 테이블과 테이블 id가 같고(`shop`의 테이블 `orders.v2`와 `shop.orders`의 테이블 `v2`), 둘 다 있으면 소스 커넥터가 둘 다 캡처합니다.** Evaluation이 그 데이터베이스를 찾았다면 Deploy CDC infrastructure, Start CDC, Retry CDC가 그 캡처를 거부합니다. Evaluation이 그 데이터베이스를 읽지 않았다면(Connect 단계에서 데이터베이스를 지정하면 그 데이터베이스만 읽습니다) 싱크가 다른 테이블의 변경을 dead-letter하며, 그 변경은 캡처한 테이블의 dead letter로 표시됩니다. 싱크는 그 변경을 어떤 테이블에도 쓰지 않습니다.

### 문서

- **매뉴얼이 테이블 이름에 `.`이 들어간 테이블의 스트리밍을 설명합니다:** [§6.2](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)는 어떤 CDC 인프라가 그런 테이블을 스트리밍하는지, 무엇이 여전히 거부되는지, 그리고 Lambda 경로에서 롤백된 Start가 거부된 토픽을 밝힌다는 것을 설명하고, [§2.4](docs/manual/ko/02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)는 `CDC_TOPIC_NAME`을 나열하며, 13장의 CDC가 스트리밍할 수 없는 이름에 대한 행도 같은 범위로 바뀌었고, 4장의 싱크 표에는 더 이상 톰스톤이 없습니다. 영어·한국어·일본어 모두 반영했습니다. 싱크 커넥터의 README는 더 이상 톰스톤을 적용한다고 말하지 않습니다.
- **배포 가이드의 [보안 노트](deploy/DEPLOYMENT.ko.md#보안-노트)가 `-an` 버킷을 밝힙니다:** *관리형 버킷 소유권*은 배포가 어떤 버킷을 쓰는지 알려 주고 v0.1.587의 알려진 문제 문구를 뺐으며, *이 계정에서 이전 버전을 실행했다면?*은 이전 이름에만 해당합니다. 두 teardown(ECS Fargate와 단일 EC2 호스트)은 이름마다 소유자를 확인하는 삭제를 한 번씩 실행하고, 롤백 노트는 오래된 이미지가 `-an` 버킷을 보지 못한다고 알려 줍니다. 매뉴얼 [Q31](docs/manual/ko/11-customer-faq.md)과 README의 상태 버킷 설정은 두 이름을 모두 밝힙니다. 모두 영어·한국어·일본어로 반영했습니다. cdc-stack README의 수동 배포는 앱이 쓰는 버킷에 템플릿을 스테이징합니다.
- **README, 매뉴얼, scripts README, 커넥터 README의 모든 셸 블록이 이제 대화형 zsh(macOS의 기본 셸)에 붙여 넣어도 bash에서와 똑같이 실행됩니다.** v0.1.587이 배포 가이드에 한 것과 같습니다. 대화형 zsh에서는 줄 끝의 `#` 주석이 인자로 명령에 전달되었습니다: `deploy/build_in_codebuild.sh`는 `#`을 이미지 태그로 받았고, 매뉴얼의 설정 블록은 주석 줄에 있는, 백쿼트로 감싼 `aws cloudformation deploy`를 명령으로 실행했습니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이 릴리스의 `deploy/cloudformation.yaml`로 스택을 업데이트하고 `ContainerImageUri`를 0.1.589 이미지로 지정하세요**(게시된 이미지, 이 템플릿의 새 기본값, 또는 직접 빌드한 이미지). `aws cloudformation deploy`는 넘기지 않은 파라미터를 모두 유지하므로, 지정하기 전까지 스택은 이전 이미지를 그대로 씁니다. v0.1.588의 템플릿에서 업데이트하면 태스크 역할, CDC 배포 역할, 태스크 정의만 바뀝니다. 실행 중인 작업은 먼저 끝내거나 중지하세요: 태스크가 교체되면 작업이 끝납니다. 이전 버전이 시작한 배포에는 이전 이름의 버킷이 있으며, 저장된 세션과 Full Load 기록과 함께 그 버킷을 계속 씁니다. 다른 계정이 이전 이름을 가지고 있어 v0.1.587이나 v0.1.588에서 버킷이 없던 배포는 `-an` 버킷을 받습니다. 이미지만 업데이트하면 이전 이름만 허용하는 이전 IAM 정책이 남습니다: 그러면 앱은 기존의 이전 이름 버킷은 계속 쓰지만, 버킷이 없으면 이전 이름으로 만들고(활동 로그에 경고) 다른 계정이 그 이름을 가지고 있는 동안에는 버킷이 없습니다.
- **단일 EC2 호스트: 이 릴리스의 `deploy/cloudformation-ec2.yaml`로 스택을 업데이트하면 IAM만 바뀌어 호스트 역할과 CDC 배포 역할에 `-an` 이름의 권한이 부여되며,** 호스트는 다시 시작되지 않습니다. 다만 더 새로운 Amazon Linux 2023 이미지가 있으면 업데이트가 호스트를 교체할 수 있습니다(그 결과는 v0.1.587의 참고에 있습니다). 실제 호스트에서는 테스트하지 않았습니다. 호스트는 처음 부팅할 때 받은 코드를 계속 쓰므로, 가이드의 [단일 EC2 호스트 노트](deploy/DEPLOYMENT.ko.md#3-배포)대로 이 릴리스로 시작한 호스트에서만 이 릴리스가 실행됩니다. 그런 호스트는 이 계정과 리전에 이전 이름의 버킷이 이미 있으면 그 버킷을 씁니다.
- **CDC 인프라: 테이블 이름에 `.`이 들어간 테이블을 스트리밍하려는 경우가 아니면 다시 배포할 것이 없습니다.** 이전 버전이 배포한 CDC 인프라는 자신의 싱크 플러그인과 오프셋 시더를 유지하며(Start CDC는 새 것을 절대 등록하지 않습니다), Start CDC와 Retry CDC는 그 밖의 모든 테이블에 대해 v0.1.588과 같은 파라미터를 보내므로 실행 중인 파이프라인은 바뀌지 않습니다. 그런 테이블을 스트리밍하고, 톰스톤 건너뛰기와 거부된 토픽을 밝히는 시더를 받으려면 **Delete CDC infrastructure** 후 이 버전으로 다시 배포하세요. 그러면 스트림 위치가 사라집니다: MySQL에서는 시작 지점이 Automatic인 Start CDC가 Full Load의 시작 지점(그 binlog가 아직 남아 있어야 합니다)이나 직접 지정한 Manual 시작 지점부터 다시 시작하고, CDC only에서는 소스의 현재 위치에서 시작하므로 Aurora DSQL이 마지막으로 적용한 변경 이후의 변경은 복제되지 않습니다. PostgreSQL에서는 teardown이 복제 슬롯과 publication을 삭제하고, 다음 Start CDC가 그것들을 다시 만들며, Delete 확인 창이 그 Start에 필요한 것을 알려 줍니다(매뉴얼 13장의 *삭제 후 다시 CDC 시작*과 *CDC only 스택을 삭제하는 대가*). Debezium 플러그인은 그대로입니다.
- **마이그레이션할 것은 없습니다. ECS Fargate에서 v0.1.588로 되돌리려면 `ContainerImageUri`만 바꾸고 이 릴리스의 템플릿은 유지하세요. 이 템플릿은 v0.1.588에 필요한 권한을 부여합니다.** 오래된 이미지는 이전 버킷 이름만 압니다: 관리형 버킷이 `-an` 버킷인 배포(활동 로그의 *S3 bucket in use* 항목이 알려 줍니다)에서는 이전 이름의 버킷을 만들어 쓰므로, 다시 연결하는 모든 브라우저가 처음부터 시작하고, 중단된 Full Load는 재개할 수 없으며, 그 이미지가 저장한 것은 다시 이 버전 이상으로 올린 뒤에는 보이지 않습니다. 단일 EC2 호스트나 로컬 실행에서는 이전 버킷이 없으므로 이전 버전의 Start CDC가 멈추고 CDC 인프라를 삭제하라고 안내합니다: 그러면 스트림 위치를 잃으므로 삭제하지 말고, 대신 이 버전을 실행하세요. 테이블 이름에 `.`이 들어간 테이블이 스트리밍되는 동안에는 되돌리지 마세요: v0.1.588은 그 테이블에 대해 Start CDC와 Retry CDC를 거부하고, 그 dead letter를 다른 이름으로 분류합니다(Stop CDC는 여전히 동작합니다). v0.1.586 이하로는 되돌리지 마세요(이유는 v0.1.587의 참고에 있습니다).

## v0.1.588

보안 강화 릴리스로, v0.1.587의 버킷 소유자 확인을 한 겹 더 보강합니다: 이제 배포 템플릿의 IAM 역할은 다른 AWS 계정이 소유한, 관리형 버킷 이름의 버킷을 거부합니다. 바뀌는 것은 IAM 정책과 이미지 버전뿐이며, 앱 스택을 템플릿 전체로 업데이트해야 적용됩니다(이미지만 업데이트하면 이전 정책이 그대로 남습니다).

### 보안

- **관리형 버킷 `mysql-dsql-migrator-plugins-<account>-<region>`에 대한 모든 IAM 권한에 이제 `s3:ResourceAccount` = 내 계정 ID 조건이 붙어, 요청이 무엇을 내세우든 다른 계정이 소유한 그 이름의 버킷에는 S3가 역할을 거부합니다.** v0.1.587부터 앱이 보내는 모든 요청은 내 계정을 버킷의 예상 소유자로 지정합니다. 이 조건은 그렇게 하지 않는 요청도 막으며, AWS 서비스가 이 역할들의 자격 증명으로 하는 읽기(cdc-stack 템플릿, 커넥터 플러그인, 오프셋 시더의 코드)도 여기에 포함됩니다. 적용 대상은 앱 스택의 태스크 역할과 CDC 배포 역할(`deploy/cloudformation.yaml`), 단일 EC2 호스트의 호스트 역할과 CDC 배포 역할, 그리고 `SourceMode=s3`일 때 호스트 역할이 소스 tarball을 읽는 권한(`deploy/cloudformation-ec2.yaml`), CDC 스택의 커넥터 역할(`deploy/cdc-stack/cdc-stack.yaml`)입니다. `s3:CreateBucket`은 조건이 없는 별도 문장으로 옮겨졌습니다: 다른 계정이 소유한 이름으로 버킷을 만드는 것은 정책과 상관없이 실패합니다.

### 문서

- **배포 가이드의 [보안 노트](deploy/DEPLOYMENT.ko.md#보안-노트) 중 *관리형 버킷 소유권*에 IAM 조건이 추가되었습니다**(영어, 한국어, 일본어).

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이 릴리스의 `deploy/cloudformation.yaml`로 스택을 업데이트하고 `ContainerImageUri`를 0.1.588 이미지로 지정하세요**(게시된 이미지, 이 템플릿의 새 기본값, 또는 직접 빌드한 이미지). `aws cloudformation deploy`는 넘기지 않은 파라미터를 모두 유지하므로, 지정하기 전까지 스택은 이전 이미지를 그대로 씁니다. v0.1.587의 템플릿에서 업데이트하면 태스크 역할, CDC 배포 역할, 태스크 정의만 바뀝니다. 실행 중인 작업은 먼저 끝내거나 중지하세요: 태스크가 교체되면 작업이 끝납니다. 이미지만 업데이트하면 이전 IAM 정책이 그대로 남고, 그때는 v0.1.587에서 앱에 들어간 소유자 확인이 계속 적용됩니다.
- **단일 EC2 호스트: 이 릴리스의 `deploy/cloudformation-ec2.yaml`로 스택을 업데이트하면 호스트 역할과 CDC 배포 역할에 조건이 붙으며,** 호스트는 다시 시작되지 않습니다. 다만 더 새로운 Amazon Linux 2023 이미지가 있으면 업데이트가 호스트를 교체할 수 있습니다(그 결과는 v0.1.587의 참고에 있습니다). 실제 호스트에서는 테스트하지 않았습니다. 호스트는 처음 부팅할 때 받은 코드를 계속 쓰므로, CDC 스택의 커넥터 역할에는 이 릴리스로 시작한 호스트에서만 조건이 붙습니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 0.1.588 앱에서 다음에 Start CDC를 실행하면, 앱에 들어 있는 템플릿으로 CDC 스택이 업데이트되면서 커넥터 역할에 조건이 붙습니다. 그 전까지 커넥터 역할은 이전 권한을 유지하며, 앱은 여전히 다른 계정이 소유한 버킷에는 아무것도 올리지 않습니다. 싱크 플러그인은 여전히 v56입니다.
- **마이그레이션할 것은 없습니다. v0.1.587로 되돌리면 앱의 소유자 확인은 유지되지만 그 템플릿에는 IAM 조건이 없습니다.** v0.1.586 이하로는 되돌리지 마세요(이유는 v0.1.587의 참고에 있습니다).

## v0.1.587

보안 릴리스입니다. 이제 앱은 관리형 S3 버킷 `mysql-dsql-migrator-plugins-<account>-<region>`을 내 계정이 소유할 때만 사용하며, 이전 버전은 다른 AWS 계정이 소유한 그 이름의 버킷도 사용할 수 있었습니다. 배포 가이드의 템플릿 버킷에는 무작위 접미사와 소유자 확인이 더해집니다. 업그레이드 참고에 있는 확인을 먼저 실행한 다음 모든 배포와 로컬 체크아웃을 업데이트하세요: ECS Fargate 앱 스택은 이미지만 업데이트하면 수정되고, 단일 EC2 호스트는 이 릴리스로 시작했을 때만 수정이 적용됩니다. 나머지는 `.env` 따옴표 처리 수정, 앱 시작 시의 `DB_PORT` 처리 수정, AI Assist 문구 수정, 그리고 내부 리팩터링입니다.

### 보안

- **앱이 더 이상 다른 AWS 계정이 소유한, 관리형 버킷과 같은 이름의 버킷을 사용하지 않습니다.** 그 이름은 계정 ID와 리전으로 정해지므로, 내 계정 ID를 아는 사람은 누구나 내 계정에 그 이름의 버킷이 없는 동안(도구가 처음 만들기 전이나, 내가 삭제한 뒤) 자기 계정에 그 이름의 버킷을 만들고 버킷 정책으로 내 계정의 IAM 자격 증명(identity)에 접근을 허용할 수 있었습니다. 그러면 이전 버전은 그 버킷을 CDC 커넥터 플러그인, 오프셋 시더 Lambda, cdc-stack 템플릿에 썼고, ECS Fargate에서는 작업·세션 상태와, 컬럼 제외가 제거하는 DEFAULT의 기록에도 썼습니다(모든 ECS Fargate 앱 스택이 그 버킷을 썼고, 로컬 실행이나 단일 EC2 호스트는 상태 버킷 설정이 그 버킷을 지정하지 않았다면 CDC를 배포하고 시작할 때만 썼습니다). 버킷 소유자는 이것들을 읽을 수 있었고(저장된 상태에는 비밀번호가 없습니다), 쓰이기 전에 바꿀 수도 있었습니다: 커넥터는 소스 시크릿을 읽고 Aurora DSQL 클러스터에 `admin`으로 연결할 수 있는 역할로 실행되고, 템플릿은 배포하는 주체의 권한(IAM 역할과 Lambda 함수를 만들 수 있는 앱 스택의 CDC 배포 역할, 또는 로컬에서 실행할 때는 내 권한)으로 배포되므로 바뀐 템플릿은 내 계정에 대한 추가 접근 권한을 가진 역할과 함수를 만들 수 있었으며, 복원된 상태는 Full Load가 적용하는 DDL과 Cut over가 복원하는 DEFAULT를 제공합니다.
- **버킷을 만드는 요청을 빼고 앱이 버킷에 보내는 모든 요청은 이제 내 계정을 예상 소유자로 지정하며, S3는 다른 계정이 소유한 버킷에 대해서는 그런 요청을 거부합니다.** 그러면 Deploy CDC infrastructure는 무엇이든 업로드하거나 스택을 만들기 전에, Start CDC는 무엇이든 바꾸기 전에, 각각 버킷 이름과 해야 할 일을 밝히는 오류와 함께 멈춥니다. 작업·세션 상태 저장소는 그 버킷에 아무것도 저장하지 않고 그 버킷에서 아무것도 복원하지 않으며, 모든 화면 위의 오류 알림과 활동 로그가 이를 알립니다. ECS Fargate에서는 제외된 컬럼이 있는 테이블을 포함한 Full Load가 시작되지 않습니다. `DSQL_MIGRATOR_JOB_STATE_BUCKET`이나 `DSQL_MIGRATOR_SESSION_STATE_BUCKET`으로 지정한 버킷, 그리고 내 버킷이 삭제된 뒤 앱이 실행되는 동안 다른 계정이 만든 버킷도 마찬가지입니다.
- **배포 가이드의 템플릿 버킷에 이제 무작위 접미사가 붙고, 그 버킷에서 하는 모든 배포는 같은 명령 안에서 소유자 확인을 거친 뒤에만 실행됩니다**(`aws s3api head-bucket --expected-bucket-owner … && …`). 영어·한국어·일본어 모두 반영했습니다. 이전 가이드는 그 버킷의 이름을 `mysql-dsql-migrator-templates-<account>-<region>`으로 정하고 `aws s3 mb`의 실패를 숨겼으므로, 버킷 정책이 나를 허용했다면 다른 계정이 그 이름의 버킷에 넣어 둔 템플릿이 내 자격 증명과, 가이드의 배포가 부여하는 IAM capability로 배포될 수 있었습니다. 가이드의 플러그인 버킷 teardown도 같은 방식으로 확인합니다.
- **`SourceMode=s3`인 단일 EC2 호스트에서, 시작 스크립트가 이제 내 계정이 소유한 버킷에서만 소스 tarball을 내려받습니다**(소유자를 확인할 수 없는 `aws s3 cp` 대신 `aws s3api get-object --expected-bucket-owner`). 이제 호스트 역할에는 가이드의 예시에 필요한, 그 객체 하나에 대한 `s3:GetObject`가 부여되며, `SourceS3Uri`는 `s3://bucket/key` URI여야 합니다.

### 수정

- **로컬 `.env`에서 따옴표로 묶은 값을 이제 따옴표 없이 읽습니다:** 따옴표로 묶은 `DB_PASSWORD`는 따옴표가 붙은 채로 시도되어 거부됐고, 따옴표로 묶은 `DB_PORT`는 무시됐습니다. 값을 감싼, 짝이 맞는 작은따옴표나 큰따옴표 한 쌍을 제거하며(값 자체가 같은 따옴표로 시작하고 끝난다면 따옴표 한 쌍으로 한 번 더 감싸야 합니다), `KEY=""`는 설정하지 않은 것으로 간주합니다. 환경 변수는 예전처럼 읽습니다.
- **`.env`나 환경 변수의 `DB_PORT`가 `²` 같은 값이어도 더 이상 앱이 시작할 때 멈추지 않습니다:** ASCII 숫자만 포트로 간주하므로, v0.1.586이 3307로 읽던 `３３０７` 같은 전각 숫자는 이제 무시됩니다.
- **Connect 화면의 AI Assist 설명이 더 이상 GO/HOLD 판정을 곁들인 cut over 재지정(repoint) 레시피를 약속하지 않습니다.** 그 레시피는 v0.1.479가 없앤 *Ask AI DBA about cut over* 채팅에서 나온 것입니다. 바뀐 것은 문구뿐입니다.

### 변경

- **동작을 바꾸지 않는 내부 리팩터링:** 죽은 코드 삭제(한 번도 호출되지 않던 AI 보고서 코드와, 제거된 *Ask AI DBA about cut over* 채팅의 프롬프트 포함). `dsql_migrator.core`를 import하는 프로그램에서는 다음이 없어졌습니다: `AiAssessment*` 클래스, `AssessmentStrategist`의 `generate`, `try_generate`, `*_object_guidance` 메서드, `build_assessment_prompt`, `build_object_guidance_prompt`, `build_cutover_chat_system`, `load_ai_assist_config`, `MAX_SUGGESTION_CHARS`, `ENV_BEDROCK_*` 상수, 그리고 `render_html_report`의 `ai_report` 인자(`BEDROCK_MODEL_ID`와 `BEDROCK_REGION` 설정은 여전히 동작합니다).
- **버킷 소유자 확인을 위해 `dsql_migrator.core.s3_provision.upload_plugin`이 키워드 전용(keyword-only) 필수 인자 `expected_owner`를 받습니다**(호출자 자신의 AWS 계정 ID). 이 인자 없이 호출하면 `TypeError`가 발생합니다.

### 알려진 문제

- **다른 계정이 관리형 버킷과 같은 이름의 버킷을 가지고 있는 동안에는, 도구가 내 계정과 리전에서 그 이름을 쓸 수 없고 다른 이름을 고르는 설정도 없습니다.** 그 버킷이 다른 계정에 있는 내 버킷이라면 그 계정에서 버킷을 비우고 삭제하세요. 그렇지 않다면 AWS Support에 문의하세요.

### 문서

- **배포 가이드의 [보안 노트](deploy/DEPLOYMENT.ko.md#보안-노트)에 *관리형 버킷 소유권*과 *이 계정에서 이전 버전을 실행했다면?*이 더해졌습니다.** 영어·한국어·일본어 모두 반영했습니다.
- **배포 가이드(영어·한국어·일본어)와 cdc-stack README의 모든 셸 블록이 이제 대화형 zsh(macOS의 기본 셸)에 붙여 넣어도 bash에서와 똑같이 실행됩니다.** 대화형 zsh에서는 기본적으로 `#`이 주석을 시작하지 않으므로, AWS CLI 배포의 환경 블록이 주석 처리된 줄에서 `deploy/create_test_cert.sh`를 실행했습니다. 이 스크립트는 self-signed 인증서를 ACM으로 가져옵니다. 그 블록을 zsh에 붙여 넣었다면, 그 인증서를 쓰는 곳이 없는 한 삭제하세요.
- **cdc-stack README의 수동 배포가 이제 소유자 확인을 거쳐 템플릿을 플러그인 버킷에 스테이징합니다**(예전 README의 명령 그대로는 템플릿이 CloudFormation의 51,200바이트 인라인 한도를 넘었습니다).
- **매뉴얼 [§9.5](docs/manual/ko/09-query-validation.md#95-ai-dba--앱-전역-어시스턴트)가 더 이상 Cut over의 GO / HOLD 딥링크를 나열하지 않으며, README의 Evaluation 행은 앱이 한 번도 만든 적 없는 보고서인 *AI 전략* 대신 *항목별 AI DBA 안내*라고 말합니다.** 영어·한국어·일본어 모두 반영했습니다.

### 업그레이드 참고

- **업데이트하기 전에, 이전 버전이 다른 계정이 소유한 버킷을 썼는지 확인하세요**(ECS Fargate에서는 업데이트된 앱이 처음 시작할 때 플러그인 버킷이 없으면 만들므로, 확인 결과가 달라집니다). 가이드의 [보안 노트](deploy/DEPLOYMENT.ko.md#보안-노트)에 있는 *이 계정에서 이전 버전을 실행했다면?*을 따르세요. 도구를 사용한 각 리전에서, 관리자 권한으로 `mysql-dsql-migrator-plugins-<account>-<region>`과 `mysql-dsql-migrator-templates-<account>-<region>`에 대해 `aws s3api head-bucket --bucket <name> --expected-bucket-owner <account>`를 실행하세요. 후자는 가이드의 이전 버전에 있던 AWS CLI 배포(ECS Fargate와 단일 EC2 호스트)가 만든 템플릿 버킷입니다. 403은 다른 계정이 그 버킷을 소유한다는 뜻입니다. 200이나 404만으로는, 다른 계정이 그 사이에 가지고 있다가 삭제했을 수 있는 이름을 안전하다고 할 수 없습니다(그 응답으로 안전하다고 할 수 있는 경우는 가이드가 알려 줍니다). 안전하다고 확인할 수 없는 이름이라면, 거기서 온 것을 신뢰하지 말고 가이드를 따르세요: CDC 인프라를 삭제하고, 스택의 리소스(무엇보다 IAM 역할과 Lambda 함수)와 CloudTrail 기록을 검토하고, 소스 데이터베이스 자격 증명을 교체하고, 타깃을 확인한 다음(스키마와 DEFAULT는 Schema Conversion 출력과 대조하고, 데이터는 CHECKSUM Validation으로), 내 계정이 소유한 버킷에서 이 버전으로 다시 배포하세요.
- **앱 스택(ECS Fargate): 이미지만 업데이트하면 수정이 적용됩니다. `ContainerImageUri`를 0.1.587 이미지로 설정하세요**(이 템플릿의 새 기본값인 게시된 이미지, 또는 직접 빌드한 이미지). `aws cloudformation deploy`는 넘기지 않은 파라미터를 모두 그대로 유지하므로, 이 릴리스의 템플릿으로 배포하더라도 그 값을 설정할 때까지 스택은 예전 이미지를 유지합니다. `deploy/cloudformation.yaml`은 그 기본값 말고는 그대로이고 IAM 변경은 없습니다: 앱은 권한이 필요 없는 `sts:GetCallerIdentity`로 계정 ID를 읽습니다. 이제 작업·세션 상태를 위해 시작할 때도 계정 ID를 읽으므로, VPC 엔드포인트를 통해서만 AWS에 접근하는 태스크에는 `sts` 엔드포인트가 필요합니다(가이드의 문제 해결 목록에 들어 있습니다). 가이드의 AWS CLI 업데이트에서 내 계정이 `$TEMPLATE_BUCKET`을 소유하지 않는 것으로 확인되면, 가이드가 보여 주는 대로 새 버킷에서 배포하고, 예전 버킷에서 배포한 스택은 첫 번째 항목대로 다루세요. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **단일 EC2 호스트: 호스트는 첫 부팅 때 코드를 받으므로, 이 릴리스로 시작한 호스트만 수정을 받습니다.** 먼저 위의 확인을 실행한 다음, 가이드의 [단일 EC2 호스트 노트](deploy/DEPLOYMENT.ko.md#3-배포)대로 이 릴리스로 새 스택을 배포하세요(새 스택은 비어 있는 새 상태 볼륨으로 시작합니다). 바뀐 `deploy/cloudformation-ec2.yaml`로 하는 스택 업데이트는 호스트를 멈췄다가 다시 시작해 진행 중인 Full Load나 Validation을 끝내며, 호스트를 예전 코드 그대로 둡니다. 다만 더 새로운 Amazon Linux 2023 이미지 때문에 업데이트가 호스트를 교체하는 경우는 다릅니다(호스트를 시작한 지 몇 주가 지났다면 그럴 가능성이 높으며, 테스트되지 않았습니다): 새 호스트는 `SourceRepoRef`(기본값 `main`)나 `SourceS3Uri`에서 코드를 다시 가져오고 상태 볼륨을 유지합니다. 어떤 업데이트든 하기 전에, v0.1.579보다 이전 버전으로 시작한 호스트라면 상태 볼륨을 UUID로 지정하세요(그 절의 경고). 또한 스택의 `SourceS3Uri`가 비어 있지도 않고 버킷 이름이 소문자인 `s3://bucket/key` URI도 아니면, `SourceMode=git`이라도 업데이트가 실패합니다(`SourceMode=s3`에는 그런 URI가 필요합니다). 확인으로 안전하다고 할 수 없는 버킷에서 `SourceMode=s3`로 시작한 호스트는 그 tarball을 root로 실행했으므로, 그 호스트를 신뢰하지 마세요.
- **CDC 인프라: 이 릴리스 때문에 다시 배포할 것은 없습니다.** 싱크 플러그인은 여전히 v56이고 CDC 스택 템플릿은 그대로입니다. 위의 확인으로 안전하다고 할 수 없는 CDC 인프라만 다시 배포하세요.
- **`DSQL_MIGRATOR_JOB_STATE_BUCKET`이나 `DSQL_MIGRATOR_SESSION_STATE_BUCKET`을 다른 계정의 버킷으로 설정했다면, 내가 제어하는 버킷이라도 더 이상 쓰이지 않습니다:** 앱이 실행되는 계정의 버킷을 지정하세요.
- **로컬 `.env`에서 따옴표로 묶은 `DSQL_MIGRATOR_STORAGE_SECRET`은 이제 따옴표가 빠지므로, 업그레이드 후 처음 시작할 때 세션이 복원되지 않습니다.** 세션을 유지하려면 값을 따옴표 한 쌍으로 한 번 더 감싸세요(`'"…"'`는 v0.1.586이 쓰던 `"…"`로 읽힙니다). `DSQL_MIGRATOR_STORAGE_SECRET=""`는 이제 설정하지 않은 것으로 간주하므로, 값을 줄 때까지 세션이 복원되지 않습니다.
- **따로 옮길 것은 없습니다. v0.1.586 이하로 되돌리지 마세요:** 그 버전들은 관리형 버킷과 같은 이름의 버킷을 누가 소유하는지 확인하지 않고 사용하므로, 되돌리면 이 문제가 다시 생깁니다. (v0.1.586은 같은 Full Load 기록과 저장된 세션을 읽고 쓰지만, 로컬 `.env`에서 따옴표로 묶은 값을 따옴표째 읽습니다.)

## v0.1.586

새 기능이 없는 유지보수 릴리스입니다. AI DBA의 실패 메시지와 Schema Conversion의 두 문구는 앱이 한 번도 제시한 적 없는, 승인할 AI 변환 제안을 더 이상 언급하지 않습니다: 이제 각 메시지는 무엇이 실패했고 다음에 무엇을 할지 알려 주며, 거부된 요청에 대한 메시지는 AI DBA에 필요한 Amazon Bedrock 권한 두 가지를 모두 밝힙니다. README의 AI 보조 항목은 이제 AI DBA가 하는 일을 밝힙니다. 나머지는 동작을 바꾸지 않는 내부 리팩터링입니다.

### 수정

- **AI DBA의 실패 메시지가 더 이상 승인할 AI 변환 제안을 언급하지 않습니다: 이제 각 메시지는 무엇이 실패했고 다음에 무엇을 할지 알려 주며, 거부된 요청에 대한 메시지는 AI DBA에 필요한 Amazon Bedrock 권한 두 가지를 모두 밝힙니다.** 이 메시지들은 **What's next?**를 포함한 모든 채팅에서 AI DBA 패널에 나오는 *AI reply unavailable* 알림의 본문입니다. 이제 각 메시지는 *The deterministic workflow is unaffected.*라고 말한 뒤(예전에는 그중 네 메시지가 이 문장 대신 *The deterministic conversion result and its MANUAL/UNSUPPORTED flag are kept.*라고 했습니다) 할 일을 알려 줍니다:
  - 거부된 요청: 설정된 모델에 대한 `bedrock:InvokeModel`과 `bedrock:InvokeModelWithResponseStream`을 부여하거나, AWS 자격 증명이나 세션이 만료되었다면 다시 인증한 다음, Connect 화면에서 **Verify AI access**를 실행해 AI Assist를 다시 켜라고 안내합니다(예전에는 `bedrock:InvokeModel`만 밝혔지만, AI DBA는 응답 일부를 스트리밍하며 그러려면 두 번째 권한이 필요합니다. **Verify AI access**는 `bedrock:InvokeModel`만 확인하므로, 스트리밍 권한이 없어도 통과합니다);
  - 스로틀된 요청: *Ask again later.*라고 안내합니다(예전에는 *Retry later to get an AI suggestion.*이라고 했습니다);
  - Bedrock이 응답하지 않은 요청: 다시 질문하고, 계속 실패하면 Bedrock 엔드포인트로의 연결을 확인하라고 안내합니다(예전에는 시간이 초과된 경우에도 Bedrock *could not be reached (network error)*라고 했습니다);
  - 그 밖의 실패한 요청: 다시 질문하고, 계속 실패하면 Connect 화면에서 **Verify AI access**를 실행해 설정된 모델과 리전을 확인하라고 안내합니다(예전에는 *The workflow continues without an AI suggestion.*이라고 했습니다);
  - 빈 응답: 응답이 *came back empty*라고 알리고, 다시 질문하거나 질문을 다른 말로 바꿔 보라고 안내합니다(예전에는 응답이 *could not be parsed*라고 하고, *the deterministic result above is complete and authoritative*라고 했습니다).

  거부된 뒤에는 AI Assist가 *Unavailable*로 표시되며, 거부 메시지는 Connect 화면의 *AI Assist unavailable* 알림, AI DBA 패널의 질문 입력창 아래, 그리고 **What's next?**가 띄우는 토스트 알림에도 나옵니다. 바뀐 것은 문구뿐입니다: 어떤 실패에 어떤 메시지가 나오는지, 그리고 어떤 실패가 AI Assist를 사용할 수 없는 상태로 표시하는지는 예전과 같습니다. 매뉴얼과 배포 가이드가 인용하는, AWS Marketplace 약관이 수락되지 않은 모델에 대한 메시지는 바뀌지 않았으며, **Verify AI access**가 보고하는 내용도 마찬가지입니다.
- **Schema Conversion의 두 문구가 더 이상 AI 제안을 언급하지 않습니다: *Apply generated DDL to target* 카드의 범위 안내 문구와, Generate DDL for selected 버튼과 같은 줄에 있는 Reset all 버튼의 툴팁입니다.** 카드의 범위 안내 문구는 이제 *Applies the <n> objects from the Generated DDL list above, with your edits (including DDL adopted from AI DBA with "Use as target DDL") — not the whole schema.*라고 표시됩니다. 예전에는 편집 내용을 밝히는 대신 *(plus any approved AI suggestions)*라고 했습니다. **Reset all** 툴팁은 이제 *Discard the generated DDL, your edits (including DDL adopted from AI DBA) and the apply results, and start fresh.*라고 표시되며, 예전에는 지우는 항목에 *AI suggestions*가 들어 있었습니다. 바뀐 것은 문구뿐입니다: 카드는 예전과 같은 객체를 적용하고, **Reset all**은 예전과 같은 것들을 지우며 AI DBA 대화는 그대로 둡니다.

### 변경

- **동작을 바꾸지 않는 내부 리팩터링:** 죽은 코드 삭제(쓰이지 않던 AI 제안·검토·적용 코드 포함), 여러 곳에서 각자 풀어 쓰던 로직을 한 곳에서 정의(격리된 행 메시지, Full Load의 컬럼 규칙, Validation의 CDC 점검, Start CDC와 Deploy CDC infrastructure가 보내는 테이블·토픽 파라미터 등), 그리고 큰 모듈 분할(별도 모듈로 옮긴 부분에 Full Load의 외래 키 패스와 Cut over 단계 포함).

### 문서

- **README의 AI 보조(AI assist) 항목이 이제 영어·한국어·일본어 모두에서 AI DBA가 하는 일을 밝힙니다:** AI 보조를 켜면 Amazon Bedrock이 모든 단계의 AI DBA 패널을 구동하며, 변환·쿼리 튜닝 조언, **What's next?** 브리핑, 그리고 Full Load 실패·CDC dead letter·Validation 불일치 진단을 제공합니다. 예전에는 Bedrock이 변환 제안, CDC 준비도 평가, DLQ 분류를 더한다고 했습니다. AI DBA가 하던 일 중 없어지는 것은 없습니다: 그 항목이 언급한 CDC 준비도 평가는 한 번도 표시된 적이 없고, dead letter는 여전히 AI DBA의 CDC dead-letter 채팅에서 진단됩니다. 그 항목의 나머지는 그대로입니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 싱크 플러그인은 여전히 v56이고, CDC 스택 템플릿은 그대로입니다.
- **따로 옮길 것이 없고, v0.1.585로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.585와 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다. v0.1.585는 예전의 AI DBA 실패 메시지와 Schema Conversion 문구를 다시 보여 줍니다.

## v0.1.585

새 기능이 없는 유지보수 릴리스입니다. Full Load가 끝날 때 트레이스백이 붙은 거짓 경고를 더 이상 남기지 않으며, 효과가 전혀 없던 `DSQL_MIGRATOR_STAGING_BUCKET` 설정을 더 이상 읽지 않습니다. 나머지는 동작을 바꾸지 않는 내부 리팩터링입니다.

### 수정

- **Full Load가 끝날 때 `ValueError` 트레이스백과 함께 *Full Load final progress drain could not apply a message; continuing*을 더 이상 남기지 않습니다.** 로드가 끝나는 시점에 생존 신호(heartbeat)가 아직 큐에 남아 있으면, 진행 큐를 마지막으로 비우는 단계가 그것을 알아보지 못하고 앱 로그에 이 WARNING을 남겼습니다. 행 수와 작업 상태는 맞았고, 경고만 거짓이었습니다.

### 변경

- **`DSQL_MIGRATOR_STAGING_BUCKET`을 더 이상 읽지 않습니다.** 이 설정은 원래 효과가 없었습니다. Full Load는 S3나 로컬 파일 스테이징 없이 행을 Aurora DSQL로 바로 스트리밍합니다. 이 값을 설정한 배포는 지워도 되고, 그대로 두어도 달라지는 것은 없습니다. README에서도 이 설정과 S3 / 로컬 CSV 스테이징 경로에 대한 설명을 뺐습니다.
- **동작을 바꾸지 않는 내부 리팩터링:** 죽은 코드 삭제(쓰이지 않던 CSV 내보내기 경로 포함), 변환기가 검사하는 Aurora DSQL 타입 한도를 한 곳에서 정의, 읽기 전용 소스 연결을 만드는 빌더 하나와 PostgreSQL 복제 슬롯·publication 쓰기용 빌더 하나로 통합, MySQL 뷰·쿼리 표현식 변환기를 별도 모듈로 분리, 그리고 CDC 싱크의 CloudWatch 지표를 앱의 읽기 쪽과 IAM 권한에 고정하는 테스트 추가. CloudFormation 템플릿은 주석만 바뀌었습니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지와 주석 말고는 그대로이고 IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **CDC 인프라: 다시 배포할 것이 없습니다.** 싱크 플러그인은 여전히 v56이고, CDC 스택 템플릿은 주석만 바뀌었습니다.
- **따로 옮길 것이 없고, v0.1.584로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.584와 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들입니다(v0.1.584는 `DSQL_MIGRATOR_STAGING_BUCKET`을 읽지만 아무 데도 쓰지 않습니다).

## v0.1.584

CDC는 이제 Aurora DSQL이 저장할 수 있는 1 MiB 초과 `text` 값을 dead-letter하지 않습니다: 싱크 플러그인 v56은 1 MiB를 넘는 값을 쓰기 전에 거부하는 것을 그 값이 `bytea`일 때로만 한정하고, `text`와 JSON 값은 Full Load가 이미 그랬듯 Aurora DSQL로 보내며, Aurora DSQL은 그 값을 압축한 뒤의 크기로 제한합니다. 그 한도를 넘는 값에 대한 Aurora DSQL 자신의 거부를 담은 dead letter는 이제 v28(v0.1.313) 이후의 모든 싱크 플러그인에서 초대형 값의 해법(**Exclude column…**)을 받으며, v56에서는 행이 어느 컬럼인지 보여 줄 때 그 컬럼을 밝힙니다. 기존 CDC 스택은 Delete CDC infrastructure 후 Deploy CDC infrastructure로만 v56을 받으며, 이 릴리스는 테이블에 1 MiB를 넘는 텍스트 값이 있는 마이그레이션에 그 재배포를 권장합니다: 그때까지 스택의 싱크는 1 MiB를 넘는 모든 `text` 값을 계속 dead-letter하므로, CDC는 그런 행의 변경을 잃습니다. 매뉴얼은 이제 Aurora DSQL이 각 타입을 어떻게 제한하는지 밝힙니다.

### 수정

- **CDC가 이제 Aurora DSQL이 저장하는 1 MiB 초과 `text` 값을 적용합니다. 예전에는 싱크가 그 값을 dead-letter했습니다**(싱크 플러그인 v56). Aurora DSQL은 `text` 값을 `json`이나 `jsonb` 값처럼 압축한 뒤 저장되는 크기로 제한하므로, 압축해서 1 MiB 아래가 되는 더 큰 값은 저장됩니다. v55까지의 싱크(v0.1.583과 그 이전 릴리스)는 UTF-8로 1 MiB를 넘는 `text` 값을 모두 쓰기 전에 거부하고 초대형 값으로 dead-letter했습니다. 그런 값을 그대로 보내 Aurora DSQL이 판단하게 하는 Full Load는 그 값을 저장했지만, CDC에서는 변경이 사라졌습니다: 행은 Aurora DSQL에 변경 전 그대로 남았고(insert라면 행이 없었습니다), 그래서 테이블은 CHECKSUM으로 소스와 더 이상 일치하지 않았으며, 그 dead letter는 행을 그대로 저장할 수 없다고 했고, CDC 단계는 그 컬럼을 제외하자고 제안했습니다. MySQL `MEDIUMTEXT`나 `LONGTEXT` 컬럼, 또는 PostgreSQL `text` 컬럼이 그런 값을 담을 수 있습니다. 이제 싱크는 1 MiB를 넘는 값을 쓰기 전에 거부하는 것을 그 값이 `bytea`일 때로만 한정하며(Aurora DSQL이 `bytea`를 원래 크기로 제한하기 때문입니다), `text`, `json`, `jsonb` 값은 Full Load처럼 보냅니다. Aurora DSQL은 그 값을 저장하거나 거부합니다(`54000 datatype limit greater than 1048576 bytes not supported for <type>`). 거부된 값은 자기 변경 배치를 실패시키고, 그 배치는 거부된 JSON 값의 배치가 이미 그랬듯 롤백되어 트랜잭션당 한 행씩 다시 적용되며, 자기 행만 초대형 값으로 dead-letter됩니다. Aurora DSQL 테스트 클러스터에서 측정했습니다: JSON 형태의 텍스트 1.5 MiB는 저장되고(압축 후 약 0.77 MiB), 무작위 문자 1.05 MiB는 거부되며, `bytea`로 보낸 0으로 채운 1.5 MiB도 거부됩니다. `INSERT … ON CONFLICT DO UPDATE`에서도 일반 `UPDATE`에서도 같습니다. Aurora DSQL의 [지원 데이터 타입](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/working-with-postgresql-compatibility-supported-data-types.html) 페이지는 압축 후 크기 규칙을 `json`과 `jsonb`에 대해서만 문서화하며, `text`의 규칙은 실측입니다. v56을 실행하는 새 CDC 스택으로 ECS Fargate에서, Full load + CDC의 Aurora MySQL로 검증했습니다: 1,572,870바이트의 JSON 형태 `text` 값으로 바꾼 update가 적용됐고(MD5가 소스와 일치했습니다), 1,101,004바이트의 무작위 `text` 값으로 바꾼 update는 컬럼을 밝힌 초대형 값으로 dead-letter됐으며, 그 행의 다음 변경은 적용됐습니다.
- **Aurora DSQL의 값당 1 MiB 한도를 넘는 값에 대한 Aurora DSQL 자신의 거부를 담은 dead letter가 이제 v28(v0.1.313) 이후의 모든 싱크 플러그인에서 초대형 값의 해법을 받습니다.** Aurora DSQL은 그런 값을 `SQLSTATE 54000`과 *datatype limit greater than 1048576 bytes not supported for <type>*으로 거부하며, v28 이후의 싱크 플러그인은 `json`이나 `jsonb` 값에 대해, v56은 `text` 값에 대해서도 그 SQLSTATE로 dead-letter하는데, 앱은 그 레코드를 다른 `54000`과 똑같이 다뤘습니다: CDC 단계의 dead-letter queue 카드는 그 레코드에 **Exclude column…**을 제안하지 않았고, Cut over의 *CDC dead-letter check*는 그 테이블을 보류하면서도 *a value over Aurora DSQL's per-value limit*으로 나열하지 않았으며, 그런 값은 절대 저장될 수 없다고(다시 로드하기 전에 그 컬럼을 제외하거나 소스 값을 줄이라고) 단계에서 말하지도 않았습니다. 이제 싱크가 쓰기 전에 한 자체 거부에 이미 그랬듯 카드는 **Exclude column…**을 제안하고 점검은 그 값과 해법을 밝히며, CDC의 AI DBA 채팅은 그 레코드를 초대형 값으로 셉니다. 레코드 목록의 SQLSTATE 컬럼과 다운로드의 `error_code`는 이제 싱크의 자체 거부처럼 그런 레코드에 `OVERSIZED_VALUE`로 나옵니다. 사유에는 `sqlstate=54000`과 Aurora DSQL의 메시지가 그대로 남으며, 그 밖의 `54000`(트랜잭션·행·키 크기, `varchar`의 65,535바이트 한도)은 예전처럼 처리됩니다. 앱은 이를 dead letter에서 읽으므로 재배포가 필요 없고, 더 오래된 싱크를 실행하는 스택에도 v28부터 적용됩니다(그보다 오래된 싱크의 dead letter에는 `sqlstate=` 태그가 없습니다).
- **Aurora DSQL의 거부를 담은 dead letter가 이제 행의 값 중 거부된 값일 수 있는 것이 정확히 하나일 때 컬럼을 밝히므로**(싱크 플러그인 v56), 싱크의 자체 거부에서처럼 **Exclude column…**이 그 컬럼에 대한 규칙을 기록합니다. Aurora DSQL의 메시지는 타입만 밝힙니다. 싱크는 행의 값 중 정확히 하나가 그 타입이고(`json`이나 `jsonb`라면 아무 JSON 값) 1 MiB를 넘을 때 *Value for column '<name>' (<type>, <n> bytes sent) exceeds DSQL's 1048576-byte limit as stored*를 덧붙이며, 그 밖의 경우에는 컬럼을 밝히지 않습니다. 테이블의 dead letter 중 일부는 컬럼을 밝히고 일부는 밝히지 않으면(더 오래된 싱크의 것이거나, 그런 값이 여러 개인 행), dead-letter queue 카드는 *Dropped over DSQL's 1 MiB per-value limit — column <name>; for <n> row(s) the column could not be determined. This row cannot be stored as-is and is never retried.*로 나오며, **Exclude column…**은 밝혀진 각 컬럼에 대한 규칙을 기록하고, 규칙을 바꿀 수 있으면 Exclude tables & columns를 그 테이블로 필터링된 *Oversized-LOB candidates* 섹션과 함께 열어 나머지를 고르게 합니다. 테이블의 dead letter 중 어느 것도 컬럼을 밝히지 않으면, 같은 방식으로 그 섹션을 열고 규칙은 기록하지 않습니다.

### 문서

- **매뉴얼 [§4.5](docs/manual/ko/04-cdc-and-dsql-constraints.md#45-1-mib-값당-한도-그리고-dlq)와 [§6.1](docs/manual/ko/06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)이 이제 Aurora DSQL이 각 타입을 어떻게 제한하는지, 그리고 CDC 싱크가 1 MiB를 넘는 값을 쓰기 전에 거부하는 것은 그 값이 `bytea`일 때뿐이라는 것을 밝힙니다**: `bytea` 값은 원래 크기로, `text`, `json`, `jsonb` 값은 Aurora DSQL이 압축한 뒤의 크기로 제한되므로, 압축해서 1 MiB 아래가 되는 더 큰 값은 저장됩니다(`text`는 실측이며, §6.1이 그 측정을 제시합니다: JSON 형태의 1.5 MiB `text` 값은 저장되고, 무작위 문자 1.05 MiB는 저장되지 않습니다). §4.5의 1–8 MiB 구간은 이제 `text`나 JSON 값이 Full Load에서처럼 Aurora DSQL로 가고, Aurora DSQL이 거부한 값은 초대형 값으로 dead-letter되며 알아낼 수 있으면 컬럼이 함께 밝혀진다고 말하고, 값이 여전히 초대형인 `UPDATE`에 대한 행은 `bytea` 값은 싱크가 쓰기 전에, `text`나 JSON 값은 Aurora DSQL이 거부한다고 말합니다. §6.1의 1 MiB 행은 또한 거부된 값에 대해 Aurora DSQL이 돌려주는 메시지 `54000 datatype limit greater than 1048576 bytes not supported for <type>`을 인용하며, 이 메시지는 컬럼이 아니라 타입을 밝힙니다. 두 절 모두 영어·한국어·일본어로 반영했습니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없으며, CDC 스택 템플릿도 그대로입니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **CDC 인프라: 싱크 플러그인 v56에는 Delete CDC infrastructure 후 Deploy CDC infrastructure가 필요하며, 테이블에 1 MiB를 넘는 텍스트 값이 있는 마이그레이션에는 이를 권장합니다**(예를 들어 MySQL `MEDIUMTEXT`나 `LONGTEXT` 컬럼, 또는 PostgreSQL `text` 컬럼). 스택을 다시 배포할 때까지 그 싱크는 Aurora DSQL이 저장할 수 있든 없든 1 MiB를 넘는 모든 `text` 값을 쓰기 전에 계속 거부하므로, CDC는 그런 행의 변경을 계속 잃습니다. Start CDC는 플러그인을 절대 다시 등록하지 않으므로, 0.1.583이 배포한 CDC 스택은 v55 싱크를 유지하고(더 오래된 스택은 자신의 싱크를 유지합니다), 이제 CDC 단계가 다른 오래된 스택에서처럼 그 스택에 그 플러그인과 v56을 밝히는 경고 *This CDC infrastructure runs an older sink plugin*을 보여 줍니다. 이 경고는 아무것도 막지 않으며 스택을 다시 배포할 때까지 남습니다.
- **CDC 인프라를 삭제하는 대가.** 삭제하면 스택의 스트림 위치와 CDC 토픽, PostgreSQL에서는 복제 슬롯과 publication도 사라지므로, 새 스택의 CDC에는 다시 시작점이 필요합니다(경로는 v0.1.568의 업그레이드 참고에 나와 있고, [§13.7](docs/manual/ko/13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)의 "삭제 후 다시 CDC 시작"이 자세한 내용을 더합니다).
- **그런 값이 없는 파이프라인은 v56으로 급히 얻을 것이 없으며** cut over까지 스택을 유지해도 됩니다: v55는 v56과 같은 행을 dead-letter하며, 거부된 JSON 값의 dead letter에 컬럼 이름이 없다는 점만 다르고, 위에서 설명한 Aurora DSQL 자체 거부의 처리는 재배포가 필요 없습니다. 다른 이유로 스택을 삭제할 때 다시 배포하세요. 이 릴리스의 다른 변경은 재배포가 필요 없습니다.
- **재배포 전까지, `text` 변경이 dead-letter된 행은 저절로 치유되지 않습니다.** MySQL에서는 그 행의 이후 모든 update가 그 값을 담으므로, 값이 1 MiB를 넘는 동안에는 그 update도 dead-letter됩니다. PostgreSQL에서는 그 값을 건드리지 않는 이후 update는 그 값 없이 적용될 수 있습니다. 값을 1 MiB 아래로 줄이는 update는 그 행을 복구하며, 테이블을 다시 로드해도 복구됩니다. dead letter는 컬럼을 밝히고(*Value for column '<name>' exceeds DSQL's 1048576-byte limit…*), CDC 단계는 그 컬럼에 **Exclude column…**을 제안합니다. `text` 컬럼이라면 그런 dead letter에 **Exclude column…**을 쓰기 전에 v56으로 다시 배포하세요: Aurora DSQL은 압축해서 1 MiB 아래가 되는 값을 저장하며, Aurora DSQL이 거부하는 값일 때만 여전히 컬럼을 제외하거나 소스 값을 줄여야 합니다.
- **`text` 변경이 dead-letter된 테이블을 다시 확인하세요.** CDC 단계의 dead-letter queue 카드가 그 테이블을 나열합니다(*Dropped over DSQL's 1 MiB per-value limit — column <name>.*). 스택을 삭제하기 전에 확인하세요. 스택의 dead-letter 로그도 함께 사라집니다. 밝혀진 컬럼이 `text` 컬럼인 테이블에는 그 행들의 변경이 빠져 있습니다. `bytea` 컬럼의 dead letter는 그대로 유효한데, v56도 그 값을 거부하기 때문입니다. CDC가 v56을 실행하면 그런 테이블을 각각 CHECKSUM 모드(Fast sweep 끔)로 검증하고, 일치하지 않는 테이블은 다시 로드(**Drop & reload**)하세요: Full Load는 Aurora DSQL이 판단하게 하므로, 압축해서 1 MiB 아래가 되는 값을 저장합니다. Cut over의 *CDC dead-letter check*는 마지막 dead letter 이후에 시작한 CHECKSUM이 일치할 때까지 이 테이블들을 보류하며, 그 점검이 안내하는 단계는 컬럼을 제외하거나 소스 값을 줄이라고 말합니다: `text` 컬럼이라면 먼저 다시 로드하고, Aurora DSQL이 여전히 그 값을 거부하는 컬럼만 제외하세요.
- **따로 옮길 것이 없고, v0.1.583으로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.583과 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다. v56으로 배포한 CDC 스택은 v0.1.583에서도 v56 싱크를 유지하며, v0.1.583은 그 스택을 다른 스택처럼 시작하고 멈추고 삭제하며 그 스택에 플러그인 경고를 보여 주지 않습니다(v0.1.583의 그 경고는 그 버전에 들어 있는 v55보다 오래된 플러그인에만 나옵니다). v0.1.583은 Aurora DSQL 자체 거부의 dead letter를 다시 일반 `SQLSTATE 54000` 레코드로 보여 주며, v56이 컬럼을 밝혔더라도 dead-letter queue 카드에 **Exclude column…**이 없고, 다른 dead letter처럼 여전히 Cut over를 보류합니다.

## v0.1.583

Aurora DSQL이 생성 컬럼 값을 담았다는 이유로 어떤 테이블의 변경을 거부하면, 싱크 플러그인 v55는 한동안 그 테이블의 변경을 트랜잭션당 한 행씩 적용하고 다른 테이블은 계속 배치로 적용하며, 게시하지 못한 CloudWatch 메트릭에 대한 싱크의 경고는 싱크가 내보내는 메트릭을 밝힙니다. 기존 CDC 스택은 Delete CDC infrastructure 후 Deploy CDC infrastructure로만 v55를 받으며, 이 릴리스의 어떤 변경도 그 재배포를 요구하지 않습니다: v54도 같은 행을 적용하고 dead-letter합니다. 매뉴얼의 값당 1 MiB 한도는 이제 `json`과 `jsonb`가 Aurora DSQL이 압축한 뒤의 크기로 제한된다고 밝힙니다.

### 수정

- **Aurora DSQL이 생성 컬럼 값을 담았다는 이유로 어떤 테이블의 변경을 거부하면(`SQLSTATE 428C9`), 이제 싱크는 그 테이블의 이후 변경을 트랜잭션당 한 행씩 적용하고 다른 모든 테이블은 계속 배치로 적용합니다**(싱크 플러그인 v55). 타깃에 컬럼, 테이블 또는 그 스키마가 없을 때, 키가 바뀌었거나 컬럼의 타입이 바뀌었을 때, `NOT NULL` 컬럼에 값이 오지 않았을 때 이미 그랬던 것과 같습니다. 그러면 Aurora DSQL은 그 테이블의 모든 insert와 update를 거부하는데, 싱크가 이 거부를 그런 경우처럼 다루지 않았으므로, 테이블을 복구할 때까지 그 테이블의 insert나 update를 하나라도 담은 변경 배치는 모두 실패해 롤백되었고, 그 안의 다른 테이블 행까지 포함해 트랜잭션당 한 행씩 다시 적용되었습니다(코드로 확인했고, 라이브로 겪지는 않았습니다). 그 테이블은 자신의 insert나 update가 하나라도 적용되는 즉시(적용된 delete는 세지 않습니다), 또는 마지막 거부 후 60초가 지나면 배치로 돌아갑니다. 어떤 행이 어떤 사유로 dead-letter되는지는 바뀌지 않습니다: 각 변경은 여전히 Aurora DSQL에서 시도되며, 자기 문장이 실패할 때만 dead-letter됩니다. 매뉴얼 [§4.2](docs/manual/ko/04-cdc-and-dsql-constraints.md#cdc-중-소스-스키마-드리프트-감지처리)(*드리프트 중의 지연*)가 이제 이 경우를 나열합니다. 영어·한국어·일본어 모두 반영했습니다.
- **CloudWatch 메트릭을 게시하지 못할 때의 싱크 경고가 이제 싱크가 내보내는 메트릭을 밝힙니다**(싱크 플러그인 v55): 커넥터 로그 그룹 `/msk-connect/<stack>-cdc`에 *Could not emit CDC monitor metrics (InsertsApplied / UpdatesApplied / DeletesApplied / ReplicationLagMs; best-effort; replication unaffected)*로 나옵니다. 예전에는 *net-rows / replication-lag*라고 하여, 싱크가 더 이상 내보내지 않는 net-rows 메트릭을 가리켰습니다(InsertsApplied, UpdatesApplied, DeletesApplied가 그 메트릭을 대신했습니다). 바뀐 것은 문구뿐입니다.

### 문서

- **매뉴얼 [§6.1](docs/manual/ko/06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함): 값당 1 MiB 한도에, `json`과 `jsonb`에서는 Aurora DSQL이 압축한 뒤의 크기에 한도가 적용된다는 내용이 더해졌습니다.** 그래서 1 MiB보다 크더라도 압축하면 1 MiB 미만이 되는 문서는 저장됩니다. 이 항목은 Aurora DSQL의 지원 데이터 타입 페이지도 링크합니다. 영어·한국어·일본어 모두 반영했습니다. 로드는 이미 이렇게 동작했고 바뀌지 않았습니다: Full Load와 CDC 싱크는 1 MiB를 넘는 `json`이나 `jsonb` 값(MySQL `JSON` 문서 포함)을 그대로 보내 Aurora DSQL이 판단하게 하며, 싱크는 1 MiB를 넘는 `text`나 `bytea` 값을 쓰기 전에 계속 거부합니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없으며, CDC 스택 템플릿도 그대로입니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **CDC 인프라: 싱크 플러그인 v55에는 Delete CDC infrastructure 후 Deploy CDC infrastructure가 필요하며, 서두를 필요는 없습니다.** Start CDC는 플러그인을 절대 다시 등록하지 않으므로, 0.1.571–0.1.582가 배포한 CDC 스택은 v54 싱크를 유지하고(더 오래된 스택은 자신의 싱크를 유지합니다), 이제 CDC 단계가 그 스택에 v54와 v55를 밝히는 경고 *This CDC infrastructure runs an older sink plugin*을 보여 줍니다. 이 경고는 아무것도 막지 않으며 스택을 다시 배포할 때까지 남습니다. v54는 계속 올바르게 동작합니다: v55와 같은 행을 적용하고 dead-letter하며, 위의 두 v55 변경은 테이블의 생성 컬럼에 값이 오는 동안의 처리량 개선(어느 플러그인에서든 그 지연은 테이블을 복구하면 끝납니다)과 로그 문구 수정입니다. 그러므로 이미 진행 중인 파이프라인은 cut over까지 v54를 유지해도 되며, 다른 이유로 스택을 삭제할 때 다시 배포하세요. 스택을 삭제하면 스트림 위치와 CDC 토픽, PostgreSQL에서는 복제 슬롯과 publication도 사라지므로, 새 스택의 CDC에는 다시 시작점이 필요합니다(경로는 v0.1.568의 업그레이드 참고에 나와 있고, [§13.7](docs/manual/ko/13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)의 "삭제 후 다시 CDC 시작"이 자세한 내용을 더합니다). 이 릴리스의 다른 변경은 재배포가 필요 없습니다.
- **따로 옮길 것이 없고, v0.1.582로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.582와 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다. v55로 배포한 CDC 스택은 v0.1.582에서도 v55 싱크를 유지하며, v0.1.582는 그 스택을 다른 스택처럼 시작하고 멈추고 삭제하며 그 스택에 플러그인 경고를 보여 주지 않습니다(v0.1.582의 그 경고는 그 버전에 들어 있는 v54보다 오래된 플러그인에만 나옵니다).

## v0.1.582

소스 연결 테스트는 드라이버 오류가 소스 비밀번호를 그대로 담으면 그 비밀번호를 가립니다. Start over와 CDC teardown 배너의 Retry cleanup은 이제 Stop CDC와 Delete CDC infrastructure처럼 CDC를 정리합니다: PostgreSQL에서는 세션 자신의 자격 증명으로 복제 슬롯과 publication을 드롭하며, 그 자격 증명은 세션 자신의 스택과 소스에만 쓰이고, 활동 로그에는 각 teardown이 어떻게 끝났는지 기록됩니다. v0.1.413 이하가 저장한 스냅샷에서 복원한 PostgreSQL 세션은 Cut over, 외래 키 카드, Query Converter에서 더 이상 MySQL로 변환되거나 세어지거나 기술되지 않으며, 서버가 Aurora DSQL 세션을 끝낸 Full Load 배치는 분할되지 않고 재시도됩니다(분할은 정상 행을 격리할 수 있었습니다).

### 보안

- **Connect의 소스 연결 테스트가 실패하면, Connect가 보여 주고 활동 로그가 기록하는 사유에서 데이터베이스 드라이버의 오류가 되풀이한 소스 비밀번호가 이제 모두 `***`로 바뀝니다.** 마스킹은 도구가 한 번도 채우지 않는 연결 설정에서 비밀번호를 찾았으므로, Connect가 실행하는 경로에서는 비밀번호를 입력했든 Secrets Manager에서 읽었든 아무것도 가리지 않았습니다. 비밀번호를 되풀이하는 드라이버 오류는 지금까지 관측되지 않았습니다. 그런 오류에 비밀번호가 나타난 적이 있다면 활동 로그에도 남아 있을 수 있으니 그 비밀번호를 바꾸세요.

### 수정

- **Start over와 CDC teardown 배너의 Retry cleanup이 이제 CDC 단계의 Stop CDC와 Delete CDC infrastructure처럼 CDC를 정리합니다.** PostgreSQL 소스에서 Start over의 **Delete all CDC infrastructure**와, 실패한 삭제(Start over의 삭제 또는 CDC 단계의 Delete CDC infrastructure로 한 삭제)에 대한 배너의 Retry cleanup이, Delete CDC infrastructure가 이미 그랬듯 세션이 가진 소스 사용자 이름과 비밀번호로 복제 슬롯과 publication을 드롭합니다. Start over는 세션을 비우기 전에 그것들을 읽으며, 그것들은 teardown이 끝날 때까지만 메모리에 보관됩니다. 예전에는 Start over와 Retry cleanup이 자격 증명을 넘기지 않아 드롭이 저장된 시크릿을 읽을 수 있느냐에 달려 있었고, 소스 WAL을 계속 붙잡는 슬롯을 드롭하지 못했을 때 그 사실을 남기는 지속적인 기록이 없었습니다. 이제 활동 로그는 각 teardown이 어떻게 끝났는지(완료, 실패, 또는 완료했지만 *LEFT BEHIND on the source*이며 그 뒤에 소스에 남은 것)를 **Remove connectors, keep infrastructure**에 대해서도 기록하고, 삭제가 소스에 한 쓰기(슬롯과 publication 드롭)도 기록합니다. 자격 증명은 세션 자신의 CDC 스택(이름을 바꾼 스택 포함)과 그 소스에만 쓰입니다: Start over가 정리하는 다른 CDC 스택은 예전처럼 자기 시크릿을 읽고, Retry cleanup은 세션이 teardown을 시작했을 때의 소스(같은 호스트, 포트, 데이터베이스)에 연결되어 있는 동안에만 자격 증명을 넘깁니다. 그래서 Start over 후의 Retry는 그 소스에 다시 연결하면 자격 증명을 쓰고, 다른 소스를 연결한 뒤의 Retry는 스택 자신의 시크릿을 읽습니다. CDC only의 Aurora PostgreSQL로 ECS Fargate에서, Start over가 실행하는 방식대로(자격 증명을 읽은 뒤 세션 초기화) 정리해 검증했습니다: 복제 슬롯과 publication이 드롭됐고, 활동 로그에 결과와 소스 쓰기가 기록됐습니다.
- **서버가 Aurora DSQL 세션을 끝낸 Full Load 배치(서버가 종료 중이거나 아직 연결을 받지 않을 때처럼 SQLSTATE `57P01`, `57P02`, `57P03`)는 이제 분할되지 않고 새 연결로 재시도되므로, 더 이상 정상 행을 격리하지 않습니다.** 이런 오류를 잘못된 행의 오류로 여겨, 배치를 반으로 나눠 그 행을 가려내려 했고, 한 행짜리 반쪽이 또 그런 오류를 만나면(재시작이 아직 진행 중일 때) 그 정상 행이 격리되어 로드되지 않았습니다. 이제 배치는 연결이 끊긴 뒤처럼 배치별 재시도 예산(`DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS`, 기본값 20) 안에서 재시도합니다. 예산보다 오래가면 행이 아니라 배치가 실패해 Retry unfinished tables의 대상이 되며, 취소된 문장(`57014`)은 여전히 재시도하지 않습니다. 로드 후 인덱스 단계도 그런 인덱스 빌드를 재시도하며(예전에는 그 인덱스를 즉시 실패로 처리했습니다), 재시도가 실패한 인덱스는 그래도 만들어졌을 수 있다고 알립니다. PostgreSQL 소스에서는 앞서 끊긴 연결 때문에 연결을 쓸 수 없게 되어 실패한 읽기를 이제 MySQL에서처럼 끊긴 연결로 다룹니다: `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS` 안에서 다시 읽고 끊긴 연결로 설명합니다(예전에는 테이블이 즉시 실패했습니다). 두 경우 모두 코드로 확인했고, 라이브로 겪지는 않았습니다.
- **CDC 단계의 *Connector configuration (hand to cdc-stack)* 아래 *cdc-stack parameter file (JSON)*이 이제 재키잉한 테이블의 레코드 키를 `MessageKeyColumns`에 넣습니다.** 이 파일은 키를 한 번도 넘기지 않는, Start CDC 빌드 과정의 두 번째 사본으로 만들어졌으므로, Schema Conversion에서 재키잉한 테이블(**Composite key**, 편집한 키)에 대해 `MessageKeyColumns`와 `SinkKeyColumns`를 모두 비워 두었고, 이 파일로 손수 배포한 cdc-stack은 그 테이블의 변경 레코드를 소스 기본 키만으로 키잉했습니다. Start CDC는 영향을 받지 않았습니다. 이제 파일과 Start CDC가 한 곳에서 파라미터를 만듭니다: 파일은 모든 싱크 플러그인이 적용하는 라우팅인 `MessageKeyColumns`에 키를 두고, Start CDC는 그 파라미터를 읽는 싱크 플러그인(v51 이상, 들어 있는 플러그인은 v54)의 스택에서는 여전히 키를 `SinkKeyColumns`로 옮길 수 있습니다.
- **PostgreSQL CDC에서, Start over를 클릭했을 때 아직 소스를 읽고 있던 REPLICA IDENTITY 재확인이 더 이상 새 마이그레이션에 발견 항목을 만들지 않습니다.** 그 결과가 새 마이그레이션에 들어가, 약한 REPLICA IDENTITY 발견 항목이 다음 Start over까지 Cut over를 막았고, 이전 읽기가 끝나면 새 마이그레이션의 재확인이 동시에 두 번 실행될 수 있었습니다. 백그라운드 읽기를 시작하지 못한 재확인은 더 이상 시간 초과될 때까지 다음 재확인을 막지 않습니다.
- **Connect에서 소스나 타깃 사용자 이름만 바꾼 것도 이제 저장되며, CDC 단계가 추적하는 CDC 커넥터 이름도 저장됩니다.** 세션은 추적하는 값이 바뀔 때 저장되는데 이 세 가지는 추적되지 않았으므로, 함께 바뀐 다른 값이 없으면 재연결이나 task 교체 후 이전 값이 돌아왔습니다: Connect는 예전 사용자 이름을 미리 채웠고, CDC 단계는 예전 커넥터 이름으로 파이프라인을 판단했습니다.
- **PostgreSQL 소스는 기록했지만 그 주소는 기록하지 않은 스냅샷(v0.1.413 이하가 저장한 것)에서 복원한 세션은, 소스를 다시 연결하기 전에도 더 이상 MySQL로 변환되지 않으며, 저장과 재시작을 거쳐도 PostgreSQL을 유지합니다.** 예전에는 다시 연결하기 전까지:
  - Cut over가 외래 키 단계와 identity 및 외래 키 입력에 MySQL 규칙으로 스키마를 변환했고(PostgreSQL `timestamp`가 `timestamptz`가 됐습니다), Finish는 MySQL CDC 스트림이 깨뜨릴 수 있는 외래 키를 Aurora DSQL이 검증하기를 기다렸습니다.
  - Data Migration 외래 키 카드가 외래 키를 0개로 세어, 아직 적용할 키를 모두 가렸습니다.
  - Query Converter가 붙여 넣은 SQL을 MySQL 방언으로 변환했습니다.
  - CDC 단계의 커넥터 구성과 cdc-stack 파라미터 파일이 MySQL 소스를 기술했습니다.

  그런 복원 후의 첫 저장은 스냅샷에서 엔진도 지웠으므로, 그다음 재시작은 세션을 모든 곳에서 MySQL로 되돌렸습니다. 이전 버전이 이미 다시 연 스냅샷은 그 버전의 첫 저장에서 엔진을 잃었으며 복구되지 않습니다: Connect에서 PostgreSQL을 다시 고르세요.
- **같은 복원된 세션은 이제 MySQL이 아니라 PostgreSQL로 기술되고 논의됩니다:** 모든 페이지의 여정 다이어그램, Cut over 런북, Full load only 다음 단계(MySQL의 경로인, Full Load의 워터마크부터 CDC를 스트리밍하는 방법을 제시했습니다), CDC 단계의 start-point 카드, Start CDC 옆의 알림과 최소 권한 사용자 안내, What's next?, 그리고 이제 *Paste a PostgreSQL statement*라고 안내하는 Query Converter입니다. 앱 전체 AI DBA 채팅과 Schema Conversion, Full Load, CDC, Query Converter의 AI DBA 채팅은 PostgreSQL을 기준으로 추론합니다. Evaluation 보고서의 객체나 발견 항목에 대한 AI DBA 채팅은 이제 그 보고서의 엔진으로 추론하며, 보고서가 연결된 소스와 다른 소스를 기술할 때도 그렇습니다.
- **앱이 작업 기록을 잃은 Schema Conversion 적용이나 Evaluation이 이제 세션이 끝날 때까지 돌기만 하지 않고 결론이 납니다.** 단계가 진행 중으로 남아 컨트롤이 잠겨 있었습니다(Schema Conversion에서는 재시작할 때까지). 이제 Schema Conversion은 적용을 실패로 보여 줍니다: *The apply job record was lost, so this screen cannot tell whether the apply finished. Objects it created are already on the target. Re-run the apply to finish the rest; with "Skip if exists" it leaves existing objects untouched.* Evaluation은 재시작 후 보여 주는 상태로 돌아갑니다: 보고서가 있으면 보고서를, 없으면 시작 전 상태를 보여 줍니다.
- **Refresh source/target counts와, Full Load 전에 한 CDC 배포의 파티션 수 산정이 이제 읽기가 끝나면 성공하든 실패하든 소스 연결을 닫습니다.** 예전에는 각각 풀의 소스 연결 하나를 가비지 컬렉션 때까지 열어 두었습니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **따로 옮길 것이 없고, 소스 주소가 없는 스냅샷에서 복원한 PostgreSQL 세션을 빼면 v0.1.581로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.581과 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다. v0.1.581은 그런 세션을 처음 저장할 때 PostgreSQL 엔진을 지우므로, 재시작 후 그 세션은 MySQL로 돌아옵니다: 이 버전으로 다시 올린 뒤 Connect에서 PostgreSQL을 다시 고르세요.

## v0.1.581

첫 Start CDC를 이 버전에서 실행한 CDC 스택은 선택한 테이블만 대소문자까지 정확히 캡처합니다. 이전 버전이 시작한 스택은 Delete CDC infrastructure 전까지, 선택한 `shop.users` 옆의 `shop.Users`처럼 이름이 대소문자만 다른, 선택하지 않은 테이블도 캡처하며, 이 버전이 배포했거나 시작한 CDC 스택은 이전 버전이 시작할 수 없습니다: 업그레이드 참고를 읽어 보세요.

### 수정

- **첫 Start CDC를 이 버전에서 실행하는 CDC 스택에서는, 이전 버전이 배포했지만 한 번도 시작하지 않은 스택을 포함해, CDC가 선택한 테이블만 대소문자까지 정확히 캡처합니다.** Debezium은 `table.include.list`의 각 항목을 ASCII 대소문자를 구분하지 않고 맞추므로, `shop.users`를 캡처하면 선택하지 않은 `shop.Users`도 캡처했습니다. `lower_case_table_names`가 0인 MySQL에서는(그런 테이블은 이름이 대소문자만 다른 데이터베이스에 있는 `SHOP.users`일 수도 있습니다) 그 테이블의 변경이 싱크가 읽지 않는 별도의 Kafka 토픽으로 갔습니다(MSK Serverless는 토픽의 레코드를 기본 7일 동안 보관합니다). PostgreSQL에서는 소스 커넥터가 테이블을 직접 스냅샷하는 경우(CDC only, Full load only 뒤의 CDC, 또는 **Re-snapshot every table instead**) 따옴표로 묶은 대소문자 혼용 이름의 그런 테이블이 캡처됐습니다: 커넥터는 그 테이블의 모든 행도 읽고 그 테이블을 publication에 추가했습니다(나중에 만든 테이블은 커넥터가 다음에 다시 시작할 때). 그 테이블에 replica identity가 없는 동안에는 소스 애플리케이션이 그 테이블에 하는 `UPDATE`와 `DELETE`가 실패했고, 커넥터의 데이터베이스 사용자가 그 테이블의 소유자가 아니면 대신 소스 커넥터가 실패했습니다. 이 예전 캡처는 도구에 들어 있는 Debezium 2.7.4의 코드로 확인했고, 라이브로 겪지는 않았습니다. cdc-stack 템플릿에 `true`이면 각 항목 앞에 `(?-i)`를 붙이는 새 파라미터 `ExactTableIncludeList`(기본값 `false`)가 생겼고, Start CDC는 한 번도 시작한 적이 없는 스택에서만 이를 `true`로 설정합니다. 그때 Start CDC 로그에는 *The source connector captures exactly the selected tables, letter case included (ExactTableIncludeList): this stack has not been started before.*라고 나옵니다. 이 버전이 처음 시작한 CDC 스택으로 ECS Fargate에서, `lower_case_table_names`가 0인 Aurora MySQL 3과 CDC only의 Aurora PostgreSQL 17에서 검증했습니다: Debezium은 선택한 테이블과 이름이 대소문자만 다른, 선택하지 않은 테이블을 캡처하지 않았고 Kafka는 그 테이블의 레코드를 하나도 받지 않았으며, 선택한 테이블은 소스와 일치했습니다. PostgreSQL에서는 publication에 선택한 테이블만 정확히 들어 있었고, 기본 키가 없는 그 대소문자만 다른 테이블은 CDC가 스트리밍하는 동안에도 `UPDATE`와 `DELETE`를 계속 받아들였습니다. 이전 버전이 시작한 스택은 예전 방식대로 맞춥니다: 업그레이드 참고를 보세요.

### 문서

- **매뉴얼 [§6.2](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)가 어떤 CDC 스택이 선택한 테이블과 이름이 대소문자만 다른 테이블도 캡처하는지 밝히고**, 그것이 MySQL과 PostgreSQL에서 각각 어떤 결과를 낳는지, 그런 스택은 Delete CDC infrastructure 전까지 그렇게 동작한다는 것을 설명합니다. 영어·한국어·일본어 모두 반영했습니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)입니다. cdc-stack 템플릿은 이미지에 들어 있고 Start CDC가 그 템플릿을 보내므로 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **이전 버전이 시작한 CDC 스택은 Delete CDC infrastructure 전까지 선택한 이름을 대소문자를 구분하지 않고 맞춥니다.** 실행 중인 커넥터는 업데이트되지 않으며, Stop CDC, Start CDC, Retry CDC도 그 맞춤 방식을 그대로 유지합니다. 이것이 문제가 되는 것은 선택하지 않은 테이블의 이름이 선택한 테이블의 이름과 대소문자만 다를 때뿐입니다(MySQL에서는 `lower_case_table_names`가 0일 때, PostgreSQL에서는 소스 커넥터가 테이블을 직접 스냅샷하는 경로에서): PostgreSQL에서는 그때까지 그런 테이블에 기본 키나 `REPLICA IDENTITY FULL`을 주세요. Delete CDC infrastructure 후 다시 배포한 스택은 정확히 캡처하지만, 이전 스택을 삭제하면 그 스트림 위치도 삭제됩니다([§13.7](docs/manual/ko/13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)의 "삭제 후 다시 CDC 시작" 참고).
- **따로 옮길 것이 없고, v0.1.580으로 되돌리는 것은 이 버전이 배포하거나 시작하지 않은 CDC 스택에만 안전합니다.** 이 버전의 Deploy CDC infrastructure와 Start CDC는 스택에 `ExactTableIncludeList` 파라미터를 주는데, v0.1.580 이하의 템플릿은 이 파라미터를 선언하지 않으므로 그 버전들의 Start CDC나 Retry CDC는 스택 업데이트에 실패합니다(Stop CDC와 Delete CDC infrastructure는 여전히 동작합니다). 그 밖에는 이 버전이 v0.1.580과 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다.

## v0.1.580

Fargate 성능 측정 스크립트가 더 이상 소스 비밀번호를 태스크에 보내지 않고, 단일 EC2 호스트 가이드의 시크릿 교체는 새 시크릿을 어떤 명령줄에도 올리지 않으며, *Table names CDC cannot stream* 거부는 이름에 `.`이 들어간 데이터베이스나 스키마의 테이블에 더 이상 Full load only 복사를 권하지 않습니다.

### 보안

- **`deploy/run_measure_on_fargate.sh`가 더 이상 소스 비밀번호를 측정 태스크에 보내지 않습니다.** 이 스크립트는 `DB_PASSWORD`를 명령줄에 올려 실행 중에 다른 로컬 사용자가 `ps`로 읽을 수 있었고, 태스크의 RunTask 오버라이드에도 넣어 태스크를 조회할 수 있는 누구나 읽을 수 있었습니다. 이제 태스크가 소스 자격 증명을 Secrets Manager에서 직접 읽습니다: `DB_SECRET_ID`를 앱의 태스크 역할이 읽을 수 있는 RDS 형식 시크릿(`username`, `password`), 예를 들어 `mysql-dsql-migrator/cdc/*` 시크릿으로 지정하세요. 지정하지 않으면 스택의 `SourceSecretArn`이 쓰이고, 둘 다 없으면 스크립트는 태스크를 시작하기 전에 오류로 멈춥니다. `DB_USER`의 기본값은 이제 시크릿의 사용자 이름입니다. `scripts/measure_performance.py`도 `DB_PASSWORD`가 없으면 같은 방식으로 `DB_SECRET_ID`를 읽으므로, `.env`로 하는 로컬 실행은 그대로입니다. 이전 버전에 넘긴 비밀번호는 그 태스크의 오버라이드와 셸 히스토리에 남아 있으니, 둘 중 하나라도 공유되었다면 비밀번호를 바꾸세요. 새 명령은 [12장](docs/manual/ko/12-performance-test-results.md#측정-재현)에 있습니다.
- **단일 EC2 호스트 가이드의 내 PC 시크릿 교체가 새 쿠키 서명 시크릿을 `aws secretsmanager put-secret-value --secret-string file:///dev/stdin`으로 파이프합니다.** v0.1.579의 명령은 그 값을 put-secret-value의 명령줄에 올려, 실행 중에 그 PC의 다른 프로그램(Linux에서는 `ps`로 모든 로컬 사용자의 것)이 읽을 수 있었습니다. 혼자 쓰는 PC나 AWS CloudShell에서 교체했다면 다른 사용자에게 노출되지 않았고, 공유 PC에서 교체했다면 새 명령으로 다시 교체하세요([배포 가이드](deploy/DEPLOYMENT.ko.md#3-배포), 영어·한국어·일본어). 호스트 쪽 명령은 그대로입니다.

### 수정

- **Full load + CDC 로드 전의 경고와 *Table names CDC cannot stream* 거부가, 이름에 `.`이 들어간 데이터베이스나 스키마의 테이블에 더 이상 Full load only 복사나 로드 후 선택 해제 경로를 권하지 않습니다.** 그런 테이블은 어느 단계도 지원하지 않습니다(v0.1.579 알려진 문제의 마지막 문장). 정규화된 이름만으로는 그런 테이블과 테이블 이름 안에 `.`이 있는 테이블을 구분할 수 없으므로, 거부된 이름에 `.`이 두 개 이상 있으면 거부 문구가 조치 앞에 한 번 다음을 덧붙입니다: *A '.' inside a database or schema name is not supported at any step, so a table of such a database or schema cannot be copied in a Full load only migration either (Evaluation reports it Unsupported, DOTTED_SCHEMA_NAME): rename that database or schema at the source, or leave its tables out of the migration.* 경고의 경로는 이제 *The Full Load can still load such a table (not one with a '.' inside its database or schema name)*로 읽히고, 매뉴얼 [§6.2](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)는 그 예외를 경로보다 먼저 밝힙니다. 바뀐 것은 문구뿐이며 Deploy, Start, 커넥터, 템플릿 동작은 그대로입니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 말고는 그대로이고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **따로 옮길 것이 없고, v0.1.579로 되돌리는 것도 안전합니다.** 이 버전은 v0.1.579와 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받습니다.

## v0.1.579

단일 EC2 호스트에서 시작 스크립트가 더 이상 UI의 쿠키 서명 시크릿을 모든 로컬 사용자가 읽을 수 있는 로그에 쓰지 않으며, 상태 볼륨은 부팅 때 장치 이름이 바뀌어도 깨지지 않는 파일 시스템 UUID로 지정됩니다. 이전 템플릿으로 시작한 호스트에서는 배포 가이드의 새 절차를 직접 실행해야 합니다. CDC는 스트리밍할 수 없는 테이블 이름을 미리 거부하고(v0.1.578의 알려진 문제), Evaluation은 이름에 `.`이 들어간 데이터베이스나 스키마의 테이블과 뷰를 보고하며, ECS Fargate 앱 스택은 32 vCPU 태스크를 받아들입니다.

### 보안

- **단일 EC2 호스트에서 시작 스크립트가 더 이상 UI의 쿠키 서명 시크릿(`DSQL_MIGRATOR_STORAGE_SECRET`)을 `/var/log/dsql-migrator-userdata.log`에 쓰지 않습니다.** 스크립트는 실행하는 명령을 하나하나 그 로그에 추적해 남기므로(`set -x`), Secrets Manager에서 시크릿을 읽은 줄이 그 값과 함께 로그에 기록됐고, 그 로그는 호스트의 모든 로컬 사용자가 읽을 수 있었습니다. 배포 가이드도 첫 부팅 진행 상황은 이 로그에서 보라고 안내합니다. 단일 EC2 호스트 템플릿의 이전 리비전은 모두 그랬습니다. 이제 시크릿은 추적을 끈 채 읽으며, 로그와, 시크릿을 함께 담는 `/etc/dsql-migrator.env`는 처음부터 root만 읽을 수 있게 만들어집니다(예전에는 그 파일을 다 쓴 뒤에야 root 전용으로 바꿨습니다). 이 수정은 시크릿이 로그와 그 사본에 남지 않게 할 뿐이며, 호스트의 프로세스는 시작 스크립트가 그러듯 여전히 인스턴스의 역할을 통해 시크릿을 읽을 수 있습니다. ECS Fargate 앱 스택은 영향을 받지 않습니다: ECS가 시크릿을 컨테이너에 주입합니다.
- **이 수정은 이 템플릿으로 시작한 호스트에만 적용됩니다.** 시작 스크립트는 인스턴스가 처음 시작될 때만 실행되고, 호스트를 그대로 두는 스택 업데이트는 호스트를 멈췄다가 다시 시작할 뿐 스크립트를 다시 실행하지 않습니다. 이전에 시작한 호스트에서는 `sudo grep -c STORAGE_SECRET= /var/log/dsql-migrator-userdata.log`가 `1`을 출력합니다: 배포 가이드의 [단일 EC2 호스트 배포 절](deploy/DEPLOYMENT.ko.md#3-배포)(영어·한국어·일본어)에 있는 새 절차를 따르세요. 그 줄을 지우고 로그를 root만 읽을 수 있게 한 다음(재시작되는 것은 없습니다), 진행 중인 마이그레이션이 없을 때(마이그레이션을 시작하기 전이나 Cut over 후) 내 컴퓨터나 AWS CloudShell에서 시크릿에 새 값을 넣고(`aws secretsmanager put-secret-value`, 호스트의 역할은 시크릿을 읽기만 할 수 있음), 호스트에서 그 값을 `/etc/dsql-migrator.env`에 쓴 뒤 앱을 재시작하세요. 모두 가이드가 알려 주는 명령으로 하며, 그 명령은 시크릿 값을 출력하지 않습니다.
- **시크릿을 교체하는 대가.** 이 시크릿은 UI의 세션 쿠키에 서명할 뿐이지만(데이터베이스나 AWS 자격 증명이 아님), 로그나 그 사본을 읽은 사람은 시크릿이 바뀔 때까지 그 쿠키를 위조할 수 있습니다. 새 값을 쓰면 모든 브라우저가 새 세션으로 시작하고, 앱이 이전 세션에 저장해 둔 진행 상황은 복원되지 않습니다: Evaluation 리포트, Schema Conversion 선택과 DDL 편집, Data Migration 선택(그래서 중단된 Full Load는 재개할 수 없음), 그리고 CDC와 Cut over가 기록한 내용입니다. 재시작은 진행 중인 Full Load나 Validation을 멈추며, 마이그레이션된 데이터, Aurora DSQL, 배포된 CDC 파이프라인은 건드리지 않습니다.

### 변경

- **ECS Fargate 앱 스택이 32 vCPU 태스크를 받아들입니다:** `ContainerCpu` `32768`에 `ContainerMemory` `61440`, `122880`, `249856` MiB(60, 120, 244 GB) 중 하나를 조합하며, 서비스가 이미 쓰는 Linux 플랫폼 버전 1.4.0 이상이 필요합니다. *Tables in parallel*은 여전히 최대 16이므로, 16 vCPU를 넘어도 Full Load가 동시에 로드하는 테이블이나 부분은 늘지 않습니다(32 vCPU 태스크는 아직 배포하거나 측정한 적이 없습니다). 기본값은 그대로 `512` / `1024`이며, 배포 가이드의 [태스크 사이징](deploy/DEPLOYMENT.ko.md#태스크-사이징--containercpu--containermemory) 표에 새 크기가 나옵니다.

### 수정

- **이제 Deploy CDC infrastructure, Start CDC, Retry CDC가 무엇이든 업로드하거나 만들기 전에, CDC가 스트리밍할 수 없는 이름의 캡처 대상 테이블을 거부합니다**(*Table names CDC cannot stream*, 테이블을 명시). 이로써 v0.1.578의 알려진 문제가 사전 거부로 바뀌었습니다. Full load + CDC에서는 Full Load 단계가 로드 전에 경고하지만 로드를 막지는 않으며, 거부는 Start를 제출하기 전에 일어나므로 테이블 집합을 고정하지 않습니다. 그런 테이블은 CDC 파이프라인에서 빼고(Aurora DSQL에 있는 그대로 남고, CDC와 Validation은 그 테이블을 건너뜁니다) 쓰기가 멈춘 뒤 Full load only 마이그레이션으로 복사하거나, 마이그레이션 전에 소스에서 이름을 바꾸세요. Full load + CDC에서는 그 테이블을 로드한 뒤 CDC를 시작하기 전에 선택을 해제할 수도 있지만([13장](docs/manual/ko/13-excluding-tables-and-columns.md#full-load-후-테이블-집합-바꾸기-full-load--cdc)), 이름에 `.`이 들어간 데이터베이스나 스키마의 테이블은 예외입니다(알려진 문제 참조). 거부되는 이름은 세 종류입니다([§6.2](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)):
  - ASCII 영문자, 숫자, `.`, `_`, `-` 이외의 문자(`$`, 공백, `%`, `:`, 쉼표, 한글 같은 비 ASCII 문자)가 들어간 데이터베이스(MySQL), 스키마(PostgreSQL) 또는 테이블 이름. Kafka는 테이블의 토픽 이름에 그런 문자를 허용하지 않습니다. 예전에는 인프라를 배포한 뒤에야 Start CDC가 실패했고(Lambda 시드 경로에서는 Start가 롤백됐고, External 시드 경로에서는 약 2분 동안 재시도한 뒤 VPC, 보안 그룹 또는 IAM 탓으로 돌리는 오류가 났습니다), 쉼표가 들어간 이름이나 공백 문자로 끝나는 PostgreSQL 테이블 이름은 실패하지도 않았습니다: CDC는 시작했지만 그 테이블을 한 번도 스트리밍하지 않았습니다(코드로 확인했고, 라이브로 테스트하지는 않았습니다);
  - 이 이름들 안에 들어간 `.`(v0.1.578의 알려진 문제는 이를 CDC가 받아들이는 문자로 셌습니다): Kafka는 그 토픽을 받아들이지만, CDC 싱크는 정규화된 이름의 모든 `.`을 데이터베이스나 스키마와 테이블 사이의 `.`으로 읽으므로, 그런 테이블에 대한 변경은 하나하나 실패하거나 다른 테이블에 들어갔고, delete는 다른 테이블에서 같은 키를 가진 행을 지울 수 있었습니다(`public."public.orders"`에 대한 delete가 `public.orders`에서 같은 키를 가진 행을 지웠습니다. 싱크의 코드로 확인했고, 라이브로 테스트하지는 않았습니다);
  - `app.v2_users`와 `app_v2.users`처럼 이름이 `.`과 `_`만 다른 두 캡처 대상 테이블: Kafka가 두 번째 토픽을 거부하므로, 인프라를 배포한 뒤에 Start CDC가 실패했습니다. 둘 중 하나만 캡처하세요.
- **거부 메시지는 보이지 않는 문자를 코드 포인트로 씁니다.** 예를 들어 공백은 `<U+0020>`, 폭 없는 공백은 `<U+200B>`로 씁니다(공백 문자, 제어 문자나 서식 문자, 할당되지 않았거나 사용자 정의 영역의 코드 포인트). 그래서 이름 끝의 공백이나 탭도 보입니다.
- **단일 EC2 호스트에서 `/etc/fstab`이 상태 볼륨을 NVMe 장치 이름이 아니라 파일 시스템 UUID로 지정하고, 앱의 서비스는 그 마운트를 요구합니다**(`RequiresMountsFor`). NVMe 장치 이름은 부팅 때 장치가 응답하는 순서를 따르므로 인스턴스를 시작할 때마다 바뀔 수 있습니다: 그렇게 시작하면 그 줄이 다른 장치를 가리켜 볼륨이 마운트되지 않았고(`nofail` 덕분에 호스트는 부팅됐습니다), 앱은 상태를 열지 못해 5초마다 재시작했습니다(템플릿과 코드로 확인했고, 라이브로 겪지는 않았습니다). 이제 호스트는 여전히 부팅되지만, 앱은 볼륨 없이는 시작하지 않습니다. 이 수정은 이 템플릿으로 시작한 호스트에만 적용됩니다: 업그레이드 참고를 보세요.
- **Evaluation이 이름에 `.`이 들어간 MySQL 데이터베이스나 PostgreSQL 스키마의 테이블과 뷰를 각각 Unsupported(`DOTTED_SCHEMA_NAME`)로 보고합니다.** 예전에는 다른 발견 항목이 해당하지 않으면 Automatic으로 평가했습니다([§2.4](docs/manual/ko/02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)). 모든 단계가 정규화된 이름의 첫 `.`을 구분자로 읽으므로, 데이터베이스 `my.db`의 테이블 `orders`는 데이터베이스 `my`의 테이블 `db.orders`로 읽혀 마이그레이션할 수 없습니다. 이 발견 항목은 MySQL에서 데이터베이스 이름을 바꾸는 방법(새 데이터베이스를 만들고, 각 테이블의 트리거를 먼저 삭제한 뒤 `RENAME TABLE`로 테이블을 그 데이터베이스로 옮기고, 그 뷰와 트리거를 거기에 다시 만듦)이나 PostgreSQL에서 스키마 이름을 바꾸는 방법(`ALTER SCHEMA … RENAME TO …`)을 알려 주거나, 그 테이블과 뷰를 빼라고 안내합니다. `.`이 테이블 이름에만 들어간 경우는 표시하지 않습니다: Full Load는 그런 테이블을 로드하고, CDC는 거부합니다(위 참조). 이 발견 항목은 Step 1의 카탈로그 읽기에서 나오므로, 복원한 세션이나 같은 소스의 새로 고침에서도 Step 1이 표시한 테이블과 뷰에는 그대로 남고, 그 뒤에 추가된 테이블은 Step 1을 다시 실행하면 표시됩니다.
- **External 시드 경로(모든 PostgreSQL Start CDC, 그리고 단일 EC2 호스트의 MySQL)에서는 Kafka가 CDC 토픽 생성을 거부하면 Start CDC와 Retry CDC가 즉시 실패하며**, 오류가 그 토픽과 해결 방법을 알려 줍니다: *Delete CDC infrastructure and deploy it again (its new cluster has no old topics)*. 위의 이름들이 미리 거부되므로, 남는 경우는 이전 Start CDC가 클러스터에 남긴 토픽과 이름이 `.`과 `_`만 다른 토픽입니다. 예를 들어 Start over 전에 쓰던 테이블 집합의 토픽이며, Start over는 기본적으로 CDC 인프라를 유지합니다. 예전에는 약 2분 동안 재시도한 뒤에야 오류가 났고, 그 오류는 VPC, 보안 그룹 또는 IAM 탓으로 돌렸습니다. `cdc-external` extra가 없을 때도 즉시 실패하며, 어느 경우든 커넥터는 만들어지지 않습니다. Lambda 시드 경로(ECS Fargate나 로컬에서 실행하는 MySQL)에서는 그런 Start가 여전히 롤백되며, CloudWatch 로그를 가리키는 안내만 남습니다.
- **Settings → Activity log의 미러 스위치 이름이 앱의 stdout이 가는 곳을 밝힙니다:** 단일 EC2 호스트에서는 *Mirror to the system journal*(journald, `journalctl -u dsql-migrator`), 로컬 실행에서는 *Mirror to the console*, ECS에서는 예전처럼 *Mirror to CloudWatch Logs*입니다. 예전에는 EC2 호스트에서도 *Mirror to CloudWatch Logs*였고, 그 알림, *Log level* 설명, *Download* 툴팁이 CloudWatch Logs와 ECS 태스크 스토리지를 가리켰지만, 그곳에서는 systemd가 서비스의 stdout을 journald로 넘깁니다. ECS가 아닌 곳에서 미러를 끄면 이제 WARNING이 아니라 INFO로 기록됩니다. 로그 파일은 그대로 남기 때문입니다. 호스트는 처음 부팅했을 때의 코드로 실행되므로, 이전에 시작한 호스트에는 예전 문구가 그대로 남습니다.
- **Full Load가 나누어 읽은 테이블을 둘 이상 명시하는 거부 메시지가 *so they cannot be deselected*라고 씁니다**(예전에는 *so them cannot be deselected*).

### 알려진 문제

- **데이터베이스(MySQL)나 스키마(PostgreSQL) 이름 안의 `.`은 어느 단계에서도 지원되지 않습니다.** 도구는 정규화된 이름의 첫 `.`을 구분자로 읽으므로, Schema Conversion, Full Load, Validation은 그 데이터베이스나 스키마의 테이블과 뷰 이름을 엉뚱한 곳에서 나누고(CDC는 이를 거부합니다), 데이터베이스 수 같은 Evaluation의 데이터베이스 단위 노트는 `my.db`를 `my`로 읽습니다. 이제 Evaluation은 그런 테이블과 뷰를 하나하나 보고합니다(`DOTTED_SCHEMA_NAME`): 소스에서 데이터베이스나 스키마의 이름을 바꾸거나, 그 테이블과 뷰를 마이그레이션에서 빼세요. Full load + CDC 로드 전의 *Table names CDC cannot stream* 경고는 여전히 Full Load가 그런 테이블을 로드할 수 있다고 하지만, 실제로는 로드할 수 없습니다.

### 문서

- **배포 가이드의 [단일 EC2 호스트 배포 절](deploy/DEPLOYMENT.ko.md#3-배포)이 호스트는 설정과 코드를 첫 부팅 때만 받는다고 밝힙니다.** `AppPort`, `EnableActivityLogCloudWatch`, `BedrockModelId`, `BedrockRegion`, `SourceSecretArn`, `DsqlClusterArn`을 바꾸는 스택 업데이트는 그 변경을 적용하지 않은 채 호스트를 재시작합니다: 가이드가 알려 주는 명령으로 `/etc/dsql-migrator.env`의 그 파라미터 줄을 파일을 열지 않고 바꾼 뒤(이 파일에는 쿠키 서명 시크릿도 들어 있어서, 편집기나 `cat`으로 열면 시크릿이 화면에 나오고, Session Manager가 세션 로그를 남긴다면 로그에도 남습니다) 서비스를 재시작하세요. `SourceMode`, `SourceS3Uri`, `SourceRepoUrl`, `SourceRepoRef`는 첫 부팅 뒤에는 아무것도 바꾸지 않고, `StateVolumeSizeGiB`를 키우면 `sudo xfs_growfs /var/lib/dsql-migrator`가 필요하며, AWS가 더 새로운 Amazon Linux 2023 이미지를 내놓으면 그 뒤의 모든 업데이트가 인스턴스도 교체하는데, 이는 테스트되지 않았습니다: 먼저 변경 세트를 확인하세요. 가이드의 단일 EC2 호스트 파라미터 표는 `EnableActivityLogCloudWatch`를 설명하며(이 호스트에서 그 미러는 CloudWatch가 아니라 journald로 갑니다), 한국어와 일본어 가이드에서 이 호스트의 스택 이름 경고와 AI 프롬프트는 영어 가이드처럼 `dsql-cdc-`와 `mysql-dsql-cdc-`를 모두 밝힙니다.
- **README와 매뉴얼 3장, 7장, 11장, 12장이 *Tables in parallel*을 태스크의 vCPU 수로, 최댓값인 16까지 설정하라고 안내하며**(16보다 큰 `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM`은 거부되고 앱이 시작하지 않습니다), 3장은 Full Load가 태스크의 모든 vCPU가 아니라 최대 16개까지 쓸 수 있다고 밝힙니다. [성능 부록](docs/manual/ko/12-performance-test-results.md)은 그 실행을 더 이상 가장 큰 태스크라고 하지 않고 *16 vCPU 실행*이라고 부르며, 배포 가이드의 `ContainerCpu` 행과 사이징 권장 사항도 같은 상한을 밝힙니다. CloudFormation `ContainerMemory` 설명도 가이드처럼 Fargate가 `ContainerCpu` `256`(512 MiB, 1 GB, 2 GB)과 `32768`에 조합하는 메모리를 알려 줍니다.
- **매뉴얼 [§6.2](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)와 [§13.7](docs/manual/ko/13-excluding-tables-and-columns.md#137-나중에-제외-설정-바꾸기)이 CDC가 거부하는 테이블 이름과 그 대처 방법을 설명하고, [§2.4](docs/manual/ko/02-evaluation-and-schema-conversion.md#24-evaluation-항목-참조)가 `DOTTED_SCHEMA_NAME`을 나열합니다.** README의 `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` 행과 매뉴얼 7장은 ECS와 EC2 호스트 각각의 미러 스위치 이름을 밝히고, README는 환경 변수 표를 전체 레퍼런스가 아니라 주요 변수라고 부릅니다. 영어·한국어·일본어 모두 반영했습니다.

### 업그레이드 참고

- **앱 스택(ECS Fargate): 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 `ContainerCpu` 파라미터의 허용 값과 `ContainerCpu`·`ContainerMemory` 설명(과 기본 이미지)만 바뀌었고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **32 vCPU 태스크에는 이 템플릿으로 하는 스택 업데이트가 필요하며**, 그 업데이트에서 `ContainerCpu`를 `32768`로, `ContainerMemory`를 `61440`, `122880`, `249856` 중 하나로 함께 설정해야 합니다: 이전 템플릿은 `32768`을 거부하고, Fargate가 실행하지 않는 조합은 태스크 정의를 등록할 때 업데이트를 실패시킵니다.
- **단일 EC2 호스트: 스택 업데이트로는 이 릴리스의 수정이 적용되지 않으므로, 이전에 시작한 호스트에서는 가이드의 명령을 실행하세요.** 이 템플릿으로 스택을 업데이트하면 호스트를 멈췄다가 다시 시작하지만(시작 스크립트가 바뀌었기 때문입니다) 스크립트를 다시 실행하지는 않으므로, 호스트는 처음 부팅했을 때의 설정과 코드를 그대로 유지합니다: 시크릿 수정도 볼륨 수정도 그 호스트에는 닿지 않으며, 이 릴리스의 앱 변경은 이 릴리스로 시작한 호스트에만 적용됩니다. AWS가 더 새로운 Amazon Linux 2023 이미지를 내놓은 뒤라면 업데이트는 그 대신 호스트를 교체하는데, 이는 테스트되지 않았습니다. 이전에 시작한 호스트에서는 호스트가 다음에 멈췄다가 다시 시작하기 전에(업데이트가 그렇게 합니다) 상태 볼륨을 UUID로 지정하고, 그다음 시작 로그에서 시크릿을 지운 뒤 진행 중인 마이그레이션이 없을 때 시크릿을 교체하세요([단일 EC2 호스트 배포 절](deploy/DEPLOYMENT.ko.md#3-배포)).
- **CDC가 이제 거부하는 이름을 캡처하는 CDC 파이프라인은 다음 Start CDC나 Retry CDC에서 거부됩니다.** 이전 버전이 시작한 파이프라인은 계속 실행되지만(멈추게 하는 것은 없습니다) 테이블 집합이 고정되어 있으므로, Start over해야 합니다(CDC only에서는 Delete CDC infrastructure, 테이블 선택 해제, 다시 배포). 여기에는 CDC가 한 번도 스트리밍하지 않은, 쉼표가 들어간 캡처 이름이나 공백 문자로 끝나는 PostgreSQL 테이블 이름이 해당하고, 이름 안에 `.`이 들어간 이름도 해당합니다. 후자는 Start over할 때까지 그 delete가 이름의 마지막 두 부분이 가리키는 테이블(`public."public.orders"`라면 `public.orders`)에서 같은 키를 가진 행을 지울 수 있고, dead letter가 엉뚱한 테이블을 가리킬 수 있습니다: Validation에서 그 테이블을 비교하세요. 첫 Start CDC가 그런 이름 때문에 실패한 Full load + CDC 마이그레이션도 테이블 집합이 고정됩니다: Start over하세요.
- **`DOTTED_SCHEMA_NAME`을 받으려면 Evaluation을 다시 실행하세요.** 이 발견 항목은 Step 1의 카탈로그 읽기에서 나오므로, 이전 버전이 저장한 세션은 Evaluation을 다시 실행할 때까지 그런 데이터베이스나 스키마의 테이블과 뷰를 예전처럼 평가합니다.
- **따로 옮길 것이 없고, 그 발견 항목을 빼면 v0.1.578로 되돌아가도 안전합니다.** 이 버전은 v0.1.578과 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다. v0.1.578은 복원한 Evaluation 리포트를 `DOTTED_SCHEMA_NAME` 없이 다시 평가하므로, 그 버전에서는 이 발견 항목이 표시한 테이블과 뷰가 다른 발견 항목이 해당하지 않는 한 다시 Automatic으로 보이고, 그 버전의 다음 저장이 이 발견 항목을 지웁니다: 다시 이 버전 이상으로 올린 뒤에는 Evaluation을 다시 실행하세요. v0.1.577 이하에서 올라온다면 v0.1.578의 업그레이드 참고도 적용됩니다.

## v0.1.578

Full Load가 키 범위당 동시 진행 배치를 더 적게 두어, 80M 행 테이블을 같은 rows/s로 로드하면서도 Aurora DSQL의 커밋 지연과 컴퓨트 비용은 약 절반이었고, MySQL 리더는 행당 CPU를 약 3분의 1 적게 씁니다. 이제 Validation은 `%`가 들어간 이름을 처리하고(v0.1.577의 알려진 문제), `:`가 들어간 이름은 쓰인 그대로 소스에 도달하며, MySQL 8.0 이상에서는 추정 행 수를 기본 하루 동안 보관되는 캐시가 아니라 InnoDB에서 가져옵니다.

### 변경

- **동시 진행 배치가 키 범위당 4개가 아니라 2개로 제한되며, *Batches per table*이 더 작지 않으면 테이블 또는 부분당 최소 4개를 유지합니다**. 테이블 또는 부분마다 *Batches per table*, 실행당 128개라는 상한은 그대로입니다. 키 범위 k개(k ≥ 2)로 읽는 테이블 또는 부분은 동시 진행 배치를 4k개가 아니라 최대 2k개 유지하고, 키 범위 하나로 읽는 것은 예전처럼 최대 4개입니다: 기본값인 *Batches per table* 8에서는 키 범위가 2개나 3개면 이제 8개가 아니라 4개나 6개를, 1개나 4개 이상이면 각각 4개와 8개를 유지하며, *Tables in parallel*이 기본값 4이고 *Batches per table*이 32이면 키 범위 4개는 16개가 아니라 8개, 8개는 32개가 아니라 16개를 유지합니다. *Batches per table*이 1–3이면 예전처럼 그 수만큼 유지하며, 동시 진행 배치가 줄어드는 곳에서는 실행이 쥐는 Aurora DSQL 연결도 줄어듭니다. 16 vCPU / 120 GB ECS Fargate 태스크 하나에서 `db.r8g.16xlarge`의 Aurora PostgreSQL 17 소스, *Tables in parallel* 16, *Batches per table* 8로 측정하자, 키 범위 31–32개로 나누어 프로세스마다 두 개씩 읽은 80M 행 테이블이 키 범위당 2개일 때(두 번 실행해 150,400과 152,700) 4개일 때(150,000)와 같은 약 150,000 rows/s로 로드됐고, Aurora DSQL의 평균 커밋 지연(1.4–1.6초 대 2.8초)과 `ComputeDPU`는 약 절반, 행당 `TotalDPU`는 약 5% 낮았으며, 어느 실행에서도 OCC 충돌이 없었습니다([§7.5](docs/manual/ko/07-performance-and-tuning.md#75-라이브-인프라-실측--71과-72의-근거)). Settings → Full Load의 알림 문구는 *Batches in flight are capped at 2 per key range (never fewer than 4 per table or part unless Batches per table is lower) and 128 per run*이며(예전에는 *Batches in flight are capped at 4 per key range and 128 per run*), *Batches per table*의 설명은 *Row batches in flight: at most this many per table or part (within that, up to 2 per key range it is read in, never fewer than 4 unless this setting is lower), each on its own Aurora DSQL connection.*입니다.
- **MySQL Full Load 리더가 행당 CPU를 약 3분의 1 적게 씁니다**(일반적인 테이블 기준). 각 페이지의 행을 위치 기준으로 변환하고, 흔한 값 타입에는 직접 경로를 씁니다. 읽기 경로의 CPU만 잰 로컬 벤치마크(PyMySQL이 디코딩한 11개 컬럼 테이블의 100,000행, 7회 중앙값)에서 행 하나에 16.5마이크로초가 아니라 10.9마이크로초가 걸렸습니다. MySQL Full Load는 동시에 로드하는 테이블마다 코어 약 하나를 바쁘게 쓰므로 CPU가 한계인 로드는 더 빨리 읽지만, 드라이버 자신의 디코딩과 쓰기는 그대로이므로 처음부터 끝까지의 개선 폭은 그보다 작습니다. 쓰는 행은 그대로입니다. PostgreSQL 소스의 행도 같은 위치 기준 경로를 거치지만(마이크로벤치마크에서 도구 자신의 행당 비용이 2.1마이크로초에서 0.8마이크로초로 줄었습니다), PostgreSQL Full Load는 태스크의 CPU가 아니라 Aurora DSQL이 한계입니다.

### 수정

- **MySQL 8.0 이상(Aurora MySQL 3)에서는 도구가 읽는 추정 행 수를 MySQL이 캐시해 두는 사본(기본 하루, `information_schema_stats_expiry`)이 아니라 InnoDB의 통계에서 가져옵니다:** Full Load 시작점의 테이블별 행 수, 명시한 *Reader shards per large table* 값이 `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS`와 비교하는 추정치, **Refresh source/target counts**(CDC 모니터의 *Source rows (est.)*), 그리고 Full Load 전에 CDC 인프라를 배포할 때 CDC 배포가 토픽 파티션 수를 정하려고 읽는 테이블별 크기입니다. 예전에는 그 사본을 만든 뒤 커진 테이블이 이전 추정치를 그대로 가졌습니다: 자동 Reader shards는 지금은 5,000,000행을 넘는 테이블을 구간 하나로 읽고 늦게 시작할 수 있었고, 명시한 값은 그 테이블을 나누지 않은 채 둘 수 있었으며, CDC 배포는 그 테이블에 파티션 하나를 줘 싱크 태스크 하나로 스트리밍되게 할 수 있었습니다. 그 뒤로 행을 지운(purge) 테이블은 새로 고친 뒤 *rows missing*으로 보일 수 있었습니다. *Source rows (est.)* 헤더의 툴팁도 이를 알려 줍니다. 도구는 그런 짧은 세션마다 `SET SESSION information_schema_stats_expiry = 0`을 한 번 보냅니다. 권한이 필요 없고, 서버의 설정은 건드리지 않으며, 행을 읽지 않습니다. MySQL 5.7(Aurora MySQL 2)과 PostgreSQL에는 아무것도 보내지 않으며, 서버가 그 SET을 거부하면 예전처럼 캐시된 추정치를 씁니다([§3.8](docs/manual/ko/03-full-load.md#38-병렬-적재), [§7.2](docs/manual/ko/07-performance-and-tuning.md#72-병렬수-튜닝)).
- **Validation이 이름에 `%`가 들어간 테이블, 컬럼, 키를 처리하며**, v0.1.577의 알려진 문제가 해결됐습니다. Aurora DSQL에서는 첫 페이지 다음의 모든 페이지(Validation과 Cut over에서의 행 수·대조 페이지, CHECKSUM 페이지, 외래 키 고아 행 세기)가 그런 이름의 `%`를 자리표시자로 읽었습니다: `pct%off`와 `a%sb`는 테이블을 실패시켰고, `x%%y`는 `x%y`로 전송됐습니다. PostgreSQL 소스에서는 첫 페이지를 포함해 모든 읽기가 그랬습니다. 이제 그런 이름은 쓰인 그대로 데이터베이스에 도달하며, 그 밖의 이름에 대한 문장은 그대로입니다.
- **이름에 공백·구두점·백슬래시 뒤나 맨 앞에 `:`가 들어간 테이블, 컬럼, 키(`a :b`, `:b`, `a\:b`)가 이제 쓰인 그대로 소스에 도달합니다.** 도구가 그런 이름으로 실행한 모든 문장이 그 `:`를 파라미터로 읽어, 문장이 실패하거나(*A value is required for bind parameter 'b'*) 다른 것을 가리켰습니다(`:last`는 읽기의 커서 값을 받았고, `a\:b`는 `a:b`로 전송됐습니다). 그래서 MySQL이나 PostgreSQL에서 그런 테이블의 Full Load가 실패했고, MySQL 소스에서의 그 테이블의 Validation과 그 테이블에 대한 PostgreSQL CDC의 소스 설정(Full load + CDC 실행이 만드는 publication, 나중에 그 publication에 테이블을 추가하는 것, `REPLICA IDENTITY FULL`)도 실패했습니다. CDC 모니터의 소스 high-water 키는 그 테이블에서 빈 채로 남았고, 사전 점검 항목 *No value exceeds the Aurora DSQL per-value limit for its type*은 판정되지 않았습니다(not determined). Evaluation은 만들어지거나 재설정된 뒤 아직 값을 가져간 적이 없는 그런 이름의 PostgreSQL 시퀀스의 다음 값을 읽지 못했고(그 `CREATE SEQUENCE`에 자리표시자가 남았습니다), 그런 이름의 MySQL 활성 역할이 있으면 사용자가 나열할 수 없는 트리거·이벤트·루틴에 대한 항목을 내지 않았습니다. 그 사전 점검 항목은 이제 이름에 백틱(MySQL)이나 큰따옴표(PostgreSQL)가 들어간 테이블이나 컬럼도 측정하며, 예전에는 이를 판정하지 않은 채(not determined) 두었습니다. 그 밖의 이름에 대한 문장은 그대로입니다.

### 알려진 문제

- **데이터베이스(MySQL), 스키마(PostgreSQL) 또는 테이블 이름에 ASCII 영문자, 숫자, `.`, `_`, `-` 이외의 문자가 들어간 테이블은 CDC로 스트리밍할 수 없습니다**(예: `$`, 공백, `%`, `:`, 한글 같은 비 ASCII 문자). 도구가 그 이름으로 테이블의 Kafka 토픽 이름을 짓는데 Kafka가 그 이름을 거부해 Start CDC가 실패합니다. 그런 테이블은 Start CDC 전에 선택을 해제하고(적재된 그대로 Aurora DSQL에 남고, CDC와 Validation은 건너뜁니다) 쓰기가 멈춘 뒤 Full load only 마이그레이션으로 다시 복사하거나, 마이그레이션 전에 소스에서 이름을 바꾸세요.

### 스크립트

- **`scripts/measure_performance.py full-load --range-in-flight N`은 키 범위당 상한만 대체합니다**(이 옵션이 설정하는 `DSQL_MIGRATOR_FULL_LOAD_RANGE_IN_FLIGHT` 변수도 마찬가지입니다). 테이블 또는 부분은 `--batch-parallelism`이 더 작지 않으면 여전히 동시 진행 배치를 최소 4개 유지하므로, `--range-in-flight 1`이면 이제 키 범위 하나로 읽는 테이블이 1개가 아니라 4개를 받습니다. 지정하지 않으면 로더의 값인 2이며(사용법의 A/B 예시는 이제 `4`를 설정합니다), 실행의 로그 줄은 적용된 하한을 밝히고, 리포트의 `in_flight`에는 `unit_floor`가 추가됩니다.

### 문서

- **README의 `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` 행, 매뉴얼 7장, FAQ Q10이 새 동시 진행 상한을 밝히며**, 80M 행 측정은 [§7.5](docs/manual/ko/07-performance-and-tuning.md#75-라이브-인프라-실측--71과-72의-근거)에 있습니다. [FAQ Q10](docs/manual/ko/11-customer-faq.md#b-full-load-벌크-복사)은 이제 범위를 벗어나거나 정수가 아닌 값은 무시되지 않고 거부된다는 것, 바꾼 환경 변수는 재시작한 뒤에야(Fargate에서는 재배포) 반영된다는 것, Settings → Full Load에서 바꾼 값은 재시작 없이 다음 실행에 반영된다는 것을 밝힙니다. 매뉴얼 §3.8과 §7.2는 MySQL 8.0 이상에서 키 범위 분할과 CDC 파티션 사이징의 추정치를 InnoDB에서 읽는다고 설명합니다. 영어·한국어·일본어 모두 반영했습니다.
- **배포:** CloudFormation `ContainerMemory` 설명이 `ContainerCpu` 8192(16–60 GB, 4 GB 단위)와 16384(32–120 GB, 8 GB 단위)에서 Fargate가 허용하는 메모리도 알려 줍니다. 배포 가이드의 [파라미터 레퍼런스](deploy/DEPLOYMENT.ko.md#파라미터-레퍼런스)(영어·한국어·일본어)가 `EnableActivityLogCloudWatch`를 설명하며, 그 `ContainerMemory` 행은 템플릿과 사이징 권장 사항처럼 큰 `TEXT`/`BLOB` 값이나 병렬도를 올릴 때 8192 MiB 이상을 권장합니다(예전에는 4096이었습니다).
- **README의 환경 변수 레퍼런스가 그 변수 중 Settings에서 런타임에 재튜닝할 수 있는 5개의 이름을 밝힙니다**(예전에는 4개라고 했습니다). 영어·한국어·일본어 모두 반영했으며, `docs/README.md`는 더 이상 clone한 리포지토리에 없는 개발자용 폴더로 링크하지 않습니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 `ContainerMemory` 파라미터의 설명(과 기본 이미지)만 바뀌었고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **따로 옮길 것이 없고, v0.1.577로 되돌아가도 안전합니다.** 이 버전은 v0.1.577과 같은 Full Load 기록과 저장된 세션을 읽고 쓰며 같은 설정을 받아들이므로, 어느 버전이든 다른 버전이 쓴 것을 읽습니다. v0.1.576 이하에서 올라온다면 v0.1.577의 업그레이드 참고도 적용됩니다.

## v0.1.577

이제 Full Load는 따로 설정하지 않아도 큰 테이블을 기본 키 구간으로 나누어 읽고 쓰며, 동시 진행 배치를 더 늘려도 Aurora DSQL이 빨라지지 않는 지점에서 제한하고, Drop & reload하는 테이블의 보조 인덱스를 행보다 먼저 만듭니다. 16 vCPU / 120 GB ECS Fargate 태스크 하나에서 `db.r8g.16xlarge`의 Aurora MySQL·Aurora PostgreSQL 소스와 *Tables in parallel* 16(나머지 설정은 모두 기본값)으로 실행하자, 20M 행 테이블 16개가 PostgreSQL에서는 전체 약 336,000 rows/s, MySQL에서는 약 193,000 rows/s(태스크의 16 vCPU가 한계)로 로드됐고, 150M 행 PostgreSQL 테이블 하나는 Aurora DSQL이 키 범위 하나에서 받는 약 20,000 rows/s의 약 10배인 약 205,000 rows/s로 로드됐습니다([§7.5](docs/manual/ko/07-performance-and-tuning.md#75-라이브-인프라-실측--71과-72의-근거)). 새 기본값은 재실행의 동작을 바꾸고, 이 버전이 쓰는 Full Load 기록 중 일부는 이전 버전이 읽지 못합니다: 업그레이드 참고를 읽어 보세요.

### 변경

- **큰 테이블을 따로 설정하지 않아도 기본 키 구간으로 나누어 읽고 씁니다.** *Reader shards per large table*(Settings → Full Load, `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS`)의 기본값이 `1`(꺼짐)에서 `0`(자동)으로 바뀌었습니다. *Tables in parallel*이 1보다 크면, 선행 기본 키 컬럼이 정수이고 추정 행 수가 5,000,000 이상(샤드 최소 행 수가 더 크면 그 이상)인 테이블을 추정 2,500,000행마다 구간 하나씩, 최대 32개로 나눕니다(10M 행: 구간 4개). 구간 수는 시작점의 스캔 없는 추정치로 정하며, 분할 때문에 소스에서 더 읽는 것은 그 컬럼의 `MIN`과 `MAX`뿐입니다. `1`은 분할을 끄고, `2`–`32`(상한은 8이었습니다)는 정확히 그 수의 구간을 주며, 이제 그 값이 그대로 쓰입니다: 32 ÷ *Tables in parallel* 상한은 없어졌습니다([§3.8](docs/manual/ko/03-full-load.md#38-병렬-적재)).
- **MySQL: 분할된 테이블은 리더 세션 하나가 스냅샷 하나에서 읽으며**, Full load only와 Full load + CDC 모두에서 구간마다 한 페이지씩 번갈아 읽습니다. 테이블당 소스 연결 하나와 worker 프로세스 하나를 쓰고, 연결이 끊기면 새 스냅샷에서 테이블 전체를 다시 읽으며, 나누어 읽은 테이블로 표시되지 않으므로 여전히 체크 해제하거나, Full load only로 바꾸거나, 더 나중의 시작점에서 CDC를 시작할 수 있습니다. 2 이상을 명시한 값도 별도 스냅샷을 쓸 수 없는 곳(예: Full load only, binlog 파일과 위치가 없는 시작점, 선행 컬럼을 포함하지 않는 unique 키가 있는 테이블)에서는 같은 방식으로 읽습니다. 예전에는 이런 경우 리더 하나가 테이블의 키 범위 전체를 읽었습니다. binlog 시작점이 있는 Full load + CDC의 별도 스냅샷 부분은 그대로입니다. 150M 행 테이블에서 측정하면 세션 하나는 코어 하나를 바쁘게 쓰며 안정 구간 약 55,500 rows/s를, 별도 스냅샷 부분 16개는 전체 약 164,000 rows/s를 로드했습니다.
- **PostgreSQL: 분할된 테이블은 실행 전체의 추정 행 수 중 그 테이블이 차지하는 몫만큼의 worker 프로세스가 읽습니다**(그 테이블의 구간 수와 *Tables in parallel*을 넘지 않음). 각 프로세스가 공유 스냅샷 하나에서 연속된 구간 묶음을 읽으므로 큰 테이블 여러 개가 나란히 로드됩니다(예전에는 명시한 값이 구간마다 프로세스 하나를 썼으므로 테이블 하나가 worker 풀 전체를 차지할 수 있었습니다). 프로세스를 하나만 받은 테이블은 자신의 스냅샷에서 세션 하나로 구간들을 읽습니다. 공유 스냅샷을 쥔 세션에는 소스의 `idle_in_transaction_session_timeout`의 3분의 1 간격으로(5–60초, 0이거나 읽을 수 없으면 60초) ping을 보내므로 1분 미만의 한도가 더 이상 ping 사이에 스냅샷을 끝내지 않으며, 그 세션은 실행이 끝날 때가 아니라 그 스냅샷을 읽는 마지막 프로세스가 돌아오는 즉시 닫힙니다.
- **동시 진행 배치가 키 범위당 4개, 실행당 128개로 제한되며**, 테이블 또는 부분마다 *Batches per table*로도 제한됩니다. 10M 행 테이블에서 측정하면 기본 키 순서 스트림 하나는 동시 진행 배치가 8개든 32개든 약 20,000 rows/s였고, 동시 진행을 늘리면 같은 rows/s에서 Aurora DSQL의 커밋 지연(8개에서 0.7초, 32개에서 3초)과 컴퓨트 비용(`ComputeDPU`, 약 4배)만 올랐습니다. 그래서 키 범위 하나로 읽는 테이블은 이제 동시 진행 배치를 8개가 아니라 4개 유지하며(그런 테이블에는 4보다 큰 *Batches per table*이 아무것도 바꾸지 않습니다), 실행의 Aurora DSQL 연결 수는 많아야 동시 진행 배치 수에 실행 중인 테이블 또는 부분마다 하나를 더한 수입니다. Settings → Full Load의 알림 문구는 *Batches in flight are capped at 4 per key range and 128 per run*이며(예전에는 *Connections ≈ tables in parallel × batches per table*), *Tables in parallel*, *Batches per table*, *Reader shards per large table*의 설명도 같은 내용을 말하며, 충돌 재시도를 다 쓴 뒤의 힌트는 낮출 설정의 이름을 알려 줍니다(*Lower Tables in parallel or Batches per table and re-run*).
- **읽을 행이 가장 많은 테이블 또는 테이블의 부분부터 시작합니다**(*Tables in parallel*이 1보다 클 때). 순서는 시작점의 스캔 없는 추정치로 정하며, 추정치가 없는 테이블이 맨 먼저이고 분할된 테이블은 부분 하나의 몫으로 셉니다. 큰 테이블이 더 이상 늦게 시작하지 않으며(예전에는 늦게 시작한 큰 테이블이 끝에서 혼자 로드되는 동안 다른 worker가 놀았습니다), 한 번도 ANALYZE되지 않은 PostgreSQL 테이블(소스에 벌크 로드한 직후라면 흔합니다)은 테이블 권한이 필요 없고 잠금을 최대 5초만 기다리는 카탈로그 읽기 한 번으로 데이터 파일 크기에서 추정합니다.
- **테이블 worker가 CPU와 메모리를 훨씬 적게 씁니다.** 벌크 INSERT는 배치 형태마다 한 번만 렌더링되고 예전과 같은 바이트와 값으로 전송되며(마이크로벤치마크에서 2,000–3,000행 배치의 렌더링이 CPU를 22–29배 적게 썼습니다), 로더의 연결은 더 이상 이전 문장의 사본을 보관하지 않습니다(배치 100개 뒤 연결당 약 27 MiB였습니다).
- **충돌 재시도, 그리고 거부된 행을 떼어 내는 배치 분할이 같은 Aurora DSQL 연결에서 이루어집니다.** OCC 충돌(`40001`)이나 데이터·제약 오류를 만난 배치는 새 연결이 아니라 같은 연결에서 재시도하거나 나눕니다. 새 연결은 매번 TLS 핸드셰이크와 인증을 거쳤습니다(2,000행 배치의 거부된 행 하나에 새 연결 11–12개). 끊긴 연결, 만료된 토큰, `XX000`, 세션을 끝냈을 수 있는 오류에는 여전히 새 연결을 쓰며, 어떤 오류를 몇 번 재시도하는지는 그대로입니다.
- **도구의 Aurora DSQL 연결이 프로세스 안에서 자격 증명과 클러스터마다 IAM 토큰 하나를 공유하며**, 토큰을 연결마다가 아니라 한 번만 발급합니다(동시에 32번 연결하면 토큰 32개를 발급했습니다). 토큰은 15분 만료 1분 전에(호스트가 절전 상태였던 경우를 위해 벽시계 시간으로도 판단), 또는 Aurora DSQL이 토큰을 거부하는 즉시 교체되므로, 자격 증명을 고친 뒤의 연결은 새 자격 증명을 씁니다.
- **Drop & reload가 로드 전에 Aurora DSQL 연결 하나에서 모든 테이블을 다시 만듭니다**(*Tables in parallel*이 1보다 클 때. 예전에는 테이블마다 연결 두 개를 열었고, 연결마다 자신의 토큰을 받았습니다). 테이블이나 부분이 *Tables in parallel*보다 많으면 나머지는 이제 0.15초 간격(1,000개면 150초)이 아니라 한꺼번에 대기열에 들어가므로, 첫 결과가 더 빨리 보입니다.
- **MySQL: Full Load의 리더 세션이 `net_write_timeout = 600`을 설정하며**, CDC의 카탈로그 읽기도 마찬가지입니다. 그래서 Aurora DSQL이 느려 리더가 페이지 도중에 멈춰 있으면 소스가 60초 뒤 리더를 끊지 않고 최대 10분 기다립니다. 예전에는 끊긴 뒤 테이블을 처음부터 다시 읽었습니다(나누어 읽던 테이블은 실패했습니다). DBA에게는 그 세션들에서 이 값이 보이며, 파라미터 그룹 값이 더 크면 그 세션들에서는 600으로 낮아집니다.
- **활동 로그가 분할된 테이블마다 읽는 방식을 알려 줍니다:** *read in K primary-key ranges by one reader session (one snapshot)*, *… sharing one snapshot*, *… by G readers sharing one snapshot* 중 하나이며, 테이블 목록은 프로세스 G개가 읽는 PostgreSQL 테이블 아래에 *read in G parts*를 표시합니다. 실행 단위의 *every MySQL table is read with one reader* 줄은 없어졌습니다.
- **Drop & reload가 테이블의 보조 인덱스를, 행을 하나도 로드하기 전에 다시 만든 빈 테이블에 만들고**, Aurora DSQL이 빌드를 마치기를 최대 10분 기다립니다(*Waiting for Aurora DSQL to build the secondary indexes of N recreated table(s) before loading*). 그때까지 끝나지 않은 빌드는 로드와 나란히 계속됩니다. MySQL 8.5M 행에 보조 인덱스 25개로 측정하면 다시 로드가 빌드까지 포함해 512초에 끝났고, 로드 후에 빌드하면 873초였습니다. 인덱스가 있는 테이블에는 행이 더 느리게 로드됐지만(485초 대 262초), 빌드는 빈 테이블에서 13–41초, 로드 후에는 10–11분이 걸렸습니다([§3.4](docs/manual/ko/03-full-load.md#34-배치재적용-안전한정-병렬-적재)).
- **다른 테이블이 로드되는 동안에는 인덱스 문장을 실행하지 않습니다.** 실행이 행보다 먼저 손대지 못한 인덱스(예: 실행 도중에 다시 만드는 테이블의 인덱스)는 모든 테이블의 데이터가 로드된 뒤 한 테이블씩 제출됩니다. 예전에는 테이블마다 자기 행 바로 뒤에 인덱스를 넣어 다른 테이블의 배치 아래에서 스키마를 바꿨고, 그 배치들은 `OC001`로 재시도했습니다. 그 전에 실행이 끝나면(그 단계 도중의 Stop, 앱 재시작, Aurora DSQL이나 자격 증명이 응답하지 않는 경우) 빠진 데이터는 없어도 단계는 *Secondary indexes not created yet (N table(s))* 표시와 함께 Failed로 남으며, **Retry unfinished tables**는 데이터를 다시 로드하지 않고 빠진 인덱스만 제출합니다.
- **Data Migration 단계가 Aurora DSQL의 보조 인덱스 빌드 상황을 보여 주며**, 빌드는 다음 단계로 넘어가도 백그라운드에서 계속됩니다(실행은 Drop & reload가 행을 로드하기 전에만 빌드를 기다리므로, 실행이 끝났다고 보고할 때도 빌드가 아직 진행 중일 수 있습니다): *Aurora DSQL is building secondary indexes: n of m built*, 그다음 마지막 빌드가 끝난 시각과 함께 *Secondary indexes built: all m*, 또는 실패한 빌드를 표시합니다. 실패한 `UNIQUE` 빌드는 빠진 제약으로(*UNIQUE index build failed: a constraint is missing*) cut over 전에 적용할 해결 방법과 함께 표시되고, 직접 다시 만든 인덱스는 유효해지면 빌드된 것으로 표시됩니다.
- **기본 키가 아닌 `UNIQUE` 인덱스가 거부하는 행은 격리됩니다.** PostgreSQL `NULLS NOT DISTINCT` 인덱스가 되풀이를 거부하는 NULL도 마찬가지이며, 사유로 인덱스 이름이 남고(값은 절대 남기지 않음) 테이블의 나머지는 로드됩니다. 예전에는 Drop & reload에서 그런 행이 로드되어 로드 후에 인덱스 빌드가 실패했고, 이미 그 인덱스가 있는 테이블로의 로드는 재시도 끝에 테이블을 실패시켰습니다(*exhausted N attempts due to concurrent unique violations*). 기본 키가 이미 타깃에 있는 행은 예전처럼 건너뜁니다.
- **Evaluation의 `TOO_MANY_INDEXES`·`TOO_MANY_KEY_COLUMNS` 발견 항목과 Schema Conversion의 키 컬럼·키 크기·hash 인덱스 노트가 이 순서를 설명합니다:** 인덱스는 보통 행보다 먼저 빈 테이블에 있으며, 인덱스에 너무 긴 값은 그 행의 INSERT를 실패시킵니다(격리되며, CDC에서는 dead-letter됩니다). 예전에는 Full Load가 모든 행을 쓴 뒤에야 인덱스가 만들어진다고 했습니다. 만들지 못한 인덱스에 대한 컨테이너 로그 줄은 *Post-load index creation failed*에서 *Index creation failed (data is unaffected)* 문구로 바뀌었습니다.

### 수정

- **Full Load가 이름에 `%`가 들어간 테이블과 컬럼을 로드합니다.** 그런 이름은 로드를 실패시키거나(`pct%off`) `%` 하나가 빠진 채 Aurora DSQL에 도달해(`x%%y`가 `x%y`로), 그 행들이 정의되지 않은 컬럼으로 격리됐습니다(`42703`). Validation은 아직 그런 이름을 처리하지 못합니다(알려진 문제 참조).
- **MySQL 8.0+의 `GEOMETRYCOLLECTION` 컬럼을 다른 공간 타입처럼 평가하고 변환합니다.** MySQL 8.0 이상은 이 타입을 `geomcollection`으로 보고하는데, 두 단계 모두 이를 알아보지 못했습니다: Evaluation은 아무 발견 항목도 내지 않았지만 Schema Conversion은 그 테이블을 변환하지 못했습니다(UNSUPPORTED). 이제 이 컬럼은 geometry의 WKB를 담는 `bytea`가 되며(`SPATIAL_TYPE`, MANUAL), Full Load는 그 값을 CDC가 전달하는 형태 그대로 씁니다.

### 알려진 문제

- **테이블 이름이나 컬럼 이름에 `%`가 들어간 테이블은 Validation이 실패할 수 있습니다.** 이제 Full Load는 그런 테이블을 로드하지만, Validation의 페이지 단위 문장은 여전히 `%`를 자리표시자로 읽습니다. cut over 전에 그런 테이블은 직접 비교하세요.

### 스크립트

- **`scripts/measure_performance.py full-load`가 테이블 worker 자신의 쓰기 경로를 셉니다.** OCC 재시도(이제 `OC000`과 `OC001`을 따로 셈)와 `write_rtt_ms`(INSERT마다의 실행 시간)를 worker에서 가져옵니다. 이전 버전의 리포트는 둘 다 측정하지 않았기 때문에 *OCC 0*이었고 `write_rtt_ms`가 없었으므로, 그 수치를 이 버전의 수치와 비교하지 마세요. 리포트에는 분 단위로 맞춘 시간 구간, SQLSTATE별 재시도, 배치와 INSERT의 지연, 새로 연 연결·다시 연결한 연결·오류 뒤에도 유지한 연결, 단계(phase)별 시간, 시작 순서, 동시 진행 상한, 테이블마다의 구간과 작업 단위, 인덱스 빌드 시간과 처음부터 끝까지의 시간이 추가되며, 명령은 실행 후 Aurora DSQL의 인덱스 빌드를 최대 30분 기다립니다(`--wait-index-builds 0`이면 기다리지 않습니다).
- **새 옵션:** `--wait-sys-jobs`는 실행 전에 Aurora DSQL의 백그라운드 작업(예: 이전 사본의 DROP)을 기다리고, `--cdc-mode`는 CDC 스택 없이 Full load + CDC 실행처럼 로드하며(시작점을 기록하고, MySQL 테이블을 별도 스냅샷 부분으로 읽을 수 있습니다), `--inventory-order`, `--range-in-flight`, `--in-flight-budget`, `--indexes-after-load`는 이미지 하나로 A/B 비교 조건을 구성합니다. 이제 `--reader-shards`를 지정하지 않으면 로더의 기본값(자동)을 뜻하고, `--cdc-mode`가 없으면 MySQL 테이블은 세션 하나가 구간별로 읽습니다. `deploy/run_measure_on_fargate.sh`에서는 `off`, `on`, `keep`, `composite` variant가 `--reader-shards 1`을, `shardN`이 `N`을, 새 `auto` variant가 `0`을 넘기며, 사용법에 스크립트가 필요로 하는 `TARGET_ENDPOINT`가 나옵니다.
- **`scripts/release_gate.py --roundtrip`이 벌크 로더로 행도 로드합니다:** NULL, 멀티바이트 텍스트, `pct%off` 컬럼이 있는 5행을 값 하나하나 다시 읽어, 하나라도 다르면 실패합니다.

### 문서

- **매뉴얼이 할 일부터 알려 줍니다.** 영어·한국어·일본어 매뉴얼 모두 각 장이 결론으로 시작하고 그다음에 표나 짧은 목록이 오며, 사용자에게 필요 없는 구현 세부 사항은 삭제했습니다. CDC 소스 사전 요구 사항은 별도의 절이 되었고([§1.6](docs/manual/ko/01-setup.md#16-cdc를-위한-소스-준비)), 13.10 *0.1.561에서 업그레이드*는 삭제했습니다(그 내용은 v0.1.562의 업그레이드 참고 사항에 그대로 있습니다).
- **Full Load 성능과 튜닝에 관한 문서가 새 기본값과 위의 측정을 따릅니다:** 3장과 7장, [성능 부록](docs/manual/ko/12-performance-test-results.md)(16 vCPU 실행이 이전 표를 대신하며, 이전 표의 *OCC 0*은 아무것도 측정하지 않은 값이었습니다), README의 설정 행, 배포 가이드의 태스크 사이징입니다.
- **README, 배포 가이드, 매뉴얼이 Settings → *Activity log*(*Log level*, *Mirror to CloudWatch Logs*)와 `EnableActivityLogCloudWatch` 파라미터를 밝힙니다.** 또한 유효한 Fargate CPU / 메모리 조합을 알려 주고(4096 MiB는 `ContainerCpu` 512, 1024, 2048과 조합할 수 있고, 4096 CPU에는 8 GB 이상이 필요합니다), 제공되지 않는 `.env.example` 대신 리포지토리 루트의 git-ignore된 `.env`를 설명합니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** `deploy/cloudformation.yaml`은 기본 이미지 외에는 바뀌지 않았고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **재실행은 새 기본값을 씁니다.** 다음 Full Load 실행이나 재시도는 정수 선행 키 컬럼이 있는 추정 5,000,000행 이상의 테이블을 기본 키 구간으로 나누어 읽고(*Tables in parallel*이 1보다 클 때) 구간당 동시 진행 배치를 최대 4개로 유지합니다. 예전처럼 모든 테이블을 리더 하나로 읽으려면 *Reader shards per large table*을 `1`로(또는 `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS=1`) 설정하세요. 직접 설정한 값은 이제 지정한 그대로 쓰이며(*Tables in parallel* 16에서 `8`은 구간 2개로 읽었고 이제 8개로 읽습니다), MySQL 소스의 Full load only에서 그 값은 예전에는 테이블 전체를 리더 하나로 읽었지만 이제 세션 하나로 테이블의 구간들을 읽습니다.
- **측정된 속도를 내려면 더 큰 태스크가 필요합니다.** 기본 태스크(`ContainerCpu` 512)는 평가용입니다. 큰 실행이라면 유효한 `ContainerMemory`와 함께 4–16 vCPU를 주고 *Tables in parallel*을 그 vCPU 수로 설정하거나, 프로덕션 트래픽을 처리하는 소스라면 2–4에서 시작하세요([§7.2](docs/manual/ko/07-performance-and-tuning.md#72-병렬수-튜닝)).
- **PostgreSQL: 이제 따로 설정하지 않아도 큰 테이블을 여러 프로세스가 동시에 읽을 수 있습니다.** 프로세스들은 내보낸(exported) 스냅샷 하나를 공유하고 그 스냅샷은 마지막 프로세스가 끝날 때까지 유지되며, 그 테이블에 대한 소스의 읽기 속도는 최대 *Tables in parallel*배까지 오릅니다(리더는 여전히 모두 합쳐 최대 *Tables in parallel*개이고, 여기에 스냅샷을 쥔 세션이 더해집니다). 프로덕션 트래픽을 처리하는 소스라면 *Tables in parallel*을 2–4로 두고 소스를 지켜보세요([§7.3](docs/manual/ko/07-performance-and-tuning.md#73-소스-부하-최소화)).
- **이제 Drop & reload는 보조 `UNIQUE` 인덱스를 깨는 행을 격리합니다.** 그래서 소스에 그런 중복이 있는 테이블은 격리된 행을 남긴 채 끝나며(소스에서 제거하거나 수용하세요), 예전에는 그 행들을 로드하고 인덱스는 빌드되지 않은 채 남았습니다. 또한 첫 행을 로드하기 전에 인덱스 빌드를 최대 10분 기다립니다.
- **`GEOMETRYCOLLECTION` 컬럼이 있는 MySQL 8.0+ 테이블이 이제 변환되며, 복원한 세션에서도 마찬가지입니다:** 이전 버전이 그 테이블을 타깃에 만들지 않았다면 Schema Conversion에서 적용한 뒤 로드하세요([§3.7](docs/manual/ko/03-full-load.md#37-재개-가능성)). 그 테이블에 직접 쓴 타깃 DDL은 유지됩니다.
- **v0.1.576 이하로 되돌아가면 보조 인덱스가 있는 테이블을 다시 만든 Full Load를 잃습니다**(예: Drop & reload). 인덱스를 아직 만들지 못한 테이블을 남긴 Full Load도 마찬가지입니다. 이제 그 기록이 그 빌드, 또는 아직 만들어야 할 인덱스를 담는데, 이전 버전은 이를 읽지 못합니다: Fargate 앱은 그 기록을 건너뛰고(컨테이너 로그에 *Ignoring unreadable job snapshot*) 그와 함께 그 Full Load의 진행 상황, **Retry unfinished tables**, Start CDC에 필요한 시작점도 잃으며, 작업을 로컬 SQLite 파일에 보관하는 앱(단일 EC2 호스트나 로컬 실행)은 그 파일을 다른 곳으로 옮길 때까지 시작하지 않습니다. 이전 버전은 `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS`가 `0`이거나 `8`보다 클 때도 시작하지 않습니다. 저장된 세션은 바뀌지 않았고, 이전 버전의 기록은 이 버전에서 예전처럼 불러오며, 다시 이 버전 이상으로 올리면(그 파일을 제자리에 돌려 둔 채) 기록을 그대로 찾습니다.

## v0.1.576

### 보안

- **transitive 의존성인 `certifi` CA 번들을 2026.10.23으로 올려, Dependabot이 배포 lockfile에 대해 제기한 `GHSA-6q48-6c7w-9gw2`(critical)를 닫았습니다.** 2026.10.19 이전의 certifi는 `emSign ECC Root CA - G3` 루트를 신뢰하는데, 그 아래 중간 CA 8곳의 개인 키가 유출됐습니다(폐기됨). 그런 키를 가진 사람은 어떤 호스트 이름에 대해서든 정상처럼 보이는 인증서를 발급할 수 있어, 경로 중간에 있는 공격자가 이 번들을 신뢰하는 클라이언트의 TLS 트래픽을 읽거나 바꿀 수 있었습니다.
- **이 도구에서는 그 번들이 앱 자신의 HTTPS 호출을 검증합니다:** AWS SDK(`botocore`)는 certifi가 설치돼 있으면 그 번들을 쓰고, `httpx` / NiceGUI도 마찬가지이므로, 앱이 하는 AWS API 호출(Secrets Manager, CloudFormation, MSK, S3, Bedrock, STS)이 그 루트를 신뢰했습니다. 악용하려면 유출된 키와 네트워크 경로상의 위치가 모두 필요하므로 실질적 노출은 낮았지만, 배포 이미지 안의 라이브러리에 대한 critical 권고는 그래도 패치할 가치가 있습니다.
- **lockfile만 변경 — 1st-party 코드 변경 없음.** 싱크 플러그인은 그대로(v54)이고, 앱 스택은 이미지만 업데이트하면 됩니다. v0.1.575의 변경은 모두 그대로 이 릴리즈에 들어 있으며, v0.1.574 이하에서 올라올 때는 v0.1.575의 업그레이드 안내가 그대로 적용됩니다.

## v0.1.575

### 추가

- **Evaluation이 이제 소스의 서버 설정을 읽어 Evaluation 화면의 *Source server settings* 아래에 나열합니다.** MySQL은 `sql_mode`, `time_zone`, `explicit_defaults_for_timestamp`, `auto_increment_increment`를 비롯한 GLOBAL 값 12개와, 파라미터 그룹의 `init_connect`가 애플리케이션 세션에 설정하는 `time_zone`·`sql_mode`를 읽습니다(`init_connect`의 문장 자체는 절대 저장하지 않습니다). PostgreSQL은 새 세션이 받는 `TimeZone`과 `ALTER DATABASE` / `ALTER ROLE`로 설정한 각 `TimeZone` 기본값을 읽으며, 마이그레이션 사용자 자신의 기본값은 따로 표시하고 소스의 기본값으로 삼지 않습니다. 새 권한은 필요 없고 테이블은 읽지 않습니다. PostgreSQL 소스에는 카탈로그를 읽을 때마다(Evaluation, 그리고 Schema Conversion의 소스 새로 고침) 짧은 연결이 하나 더 생깁니다. 내려받는 리포트에는 이 목록이 들어가지 않으며, 대신 각 발견 항목이 자신이 평가하는 값을 인용합니다.
- **새 MySQL 발견 항목(MANUAL): `SQL_MODE`, `EXPLICIT_DEFAULTS_FOR_TIMESTAMP`, `AUTO_INCREMENT_STEP`.** `SQL_MODE`는 `ONLY_FULL_GROUP_BY`가 없는 모드와 `ANSI_QUOTES` / `PIPES_AS_CONCAT`을 표시합니다. `ONLY_FULL_GROUP_BY`가 없으면 뷰나 쿼리가 그룹화하지도 집계하지도 않는 컬럼을 선택할 수 있는데 Aurora DSQL은 이를 거부하고(`42803`), `ANSI_QUOTES` / `PIPES_AS_CONCAT`에서는 애플리케이션 SQL이 Query Converter에서 다른 뜻으로 읽힙니다. `init_connect`가 애플리케이션의 모드를 설정하면 그 모드를 평가하며(`REPLACE(@@sql_mode, 'ONLY_FULL_GROUP_BY', '')`처럼 계산하는 모드 포함), 도구가 계산할 수 없는 모드는 그 식을 밝혀 애플리케이션 사용자로 `SELECT @@SESSION.sql_mode`를 실행해 확인하게 합니다. `EXPLICIT_DEFAULTS_FOR_TIMESTAMP`(`OFF`)는 MySQL이 NULL 쓰기를 현재 시각으로 바꾸고 Aurora DSQL은 거부하는(`23502`) `TIMESTAMP NOT NULL` 컬럼을 나열합니다. `AUTO_INCREMENT_STEP`은 `AUTO_INCREMENT` 키가 있는 소스에서 `auto_increment_increment`가 1보다 크면 표시합니다. Aurora DSQL에서 그 키의 identity 컬럼은 1씩 증가합니다.
- **Aurora DSQL에서 일반 키로 만들어지는 키에 대한 새 PostgreSQL 발견 항목(MANUAL): `PG_DEFERRABLE_KEY`, `PG_TEMPORAL_KEY`.** `DEFERRABLE` 기본 키나 고유 키는 Aurora DSQL에서 즉시 검사되므로, 키 값을 맞바꾸거나 번호를 다시 매기는 트랜잭션이나 여러 행 UPDATE가 그곳에서 실패할 수 있습니다. 이 항목은 CDC에 대해서도 경고합니다: `REPLICA IDENTITY DEFAULT`로 둔 테이블의 `DEFERRABLE` 기본 키는 키를 `NOT DEFERRABLE`로 다시 만들거나 테이블을 `REPLICA IDENTITY FULL`로 설정할 때까지(생성 컬럼이 있는 PostgreSQL 18에서는 불가) CDC 사전 점검에서 실패합니다(Full load + CDC에서는 Full Load 전에). PostgreSQL 18 `WITHOUT OVERLAPS` 키는 같은 컬럼에 겹침 금지 규칙 없이 만들어집니다. 그런 기본 키라면 노트가 큰 테이블을 로드하기 전에 소스에서 그 컬럼에 btree 인덱스를 만들라고 권하고(없으면 Full Load와 Validation의 페이지마다 테이블의 나머지를 스캔하고 정렬합니다), 인덱스를 만든 뒤에는 Schema Conversion이 타깃용으로 쓰는 그 중복 인덱스를 밝혀 테이블의 타깃 스크립트에서 제거하게 합니다.
- **Schema Conversion의 소스 DDL 패널이 이번 릴리스가 읽는 PostgreSQL 절을 소스가 선언한 그대로 보여 줍니다:** `EXCLUDE`, `WITHOUT OVERLAPS`, `NULLS NOT DISTINCT`, `DEFERRABLE`, `MATCH FULL`, `NOT ENFORCED`, `PERIOD`, `NOT NULL ... NOT VALID`. AI 어시스턴트도 이 절들을 보므로, 어시스턴트가 쓰는 타깃 문장도 변환이 유지하는 것을 유지합니다.

### 변경

- **시계 기본값이 이제 소스의 시간대로 계산되고, Evaluation이 UTC가 아닌 소스를 평가합니다(`SOURCE_TIME_ZONE`, MANUAL).** Full Load와 CDC는 MySQL `DATETIME`이나 PostgreSQL `timestamp`의 벽시계 값을 바꾸지 않고 복사합니다(매뉴얼은 `DATETIME`을 UTC로 취급한다고 했지만, 실제로 그렇게 취급한 적은 없습니다). 그런데 Aurora DSQL 세션은 다른 시간대를 설정하지 않는 한 UTC로 실행되므로, Asia/Seoul 소스에서는 변환된 시계 기본값이 새 행에 마이그레이션된 행보다 9시간 뒤처진 값을 넣었습니다. 소스 시간대(MySQL의 `time_zone`이나 `init_connect`가 설정하는 시간대, PostgreSQL의 `TimeZone`)가 UTC가 아니면, 이제 MySQL `DATETIME` / `DATE` / `TIME`과 PostgreSQL `timestamp` / `date` / `time` 컬럼의 시계 기본값을 그 시간대로 씁니다. 기본값은 `now() AT TIME ZONE 'Asia/Seoul'`, 고정 오프셋이면 `(now() AT TIME ZONE 'UTC') + INTERVAL '+09:00'` 형태가 되며, MySQL `TIMESTAMP DEFAULT (CURDATE())`는 MySQL처럼 그 시간대에서 그날이 시작되는 시점을 저장합니다. 그 밖의 `TIMESTAMP` / `timestamptz` 기본값과 `UTC_TIMESTAMP()`는 그대로입니다. `SOURCE_TIME_ZONE`은 그 시간대로 쓴 컬럼과 뷰, 쓰인 그대로 가져온 PostgreSQL 시계 기본값과 뷰(시계 산술 등), 애플리케이션이 실행할 `SET TIME ZONE` 문장을 밝힙니다. 시간대를 판별할 수 없거나, UTC인 PostgreSQL 소스에 자기 시간대가 다른 역할이 있으면 권고 항목이 됩니다.
- **소스 시간대가 UTC가 아니면 MySQL 뷰는 Aurora DSQL 세션이 어느 시간대로 실행되든 MySQL과 같은 행을 돌려줍니다.** `NOW()`, `CURDATE()`, `CURTIME()`, `SYSDATE()`(이제 번역됩니다)는 그 시간대의 시계를 읽고 `TIMESTAMP` 컬럼과는 그 시간대에서 가리키는 시점으로 비교되며, `FROM_UNIXTIME()`과 `TIMESTAMP`의 날짜·시각·텍스트(`DATE()`, `HOUR()`, `DATE_FORMAT()` ...)는 다른 뷰를 거쳐 읽어도 그 시간대로 읽힙니다. `DATETIME` 컬럼이나 날짜 문자열과 비교하는 `TIMESTAMP`는 여전히 세션의 시간대를 따릅니다. PostgreSQL 뷰는 쓰인 그대로 가져옵니다.
- **tzdata가 링크로 정의한 이름의 소스 시간대는 링크가 가리키는 시간대로 씁니다**(`US/Eastern`은 `America/New_York`, `Asia/Calcutta`는 `Asia/Kolkata`, `Japan`은 `Asia/Tokyo`). 시계 기본값, MySQL 뷰, `SET TIME ZONE` 안내 모두 그렇게 쓰고 MySQL 뷰나 Query Converter 문장의 `CONVERT_TZ()`에 리터럴로 쓴 링크 이름도 마찬가지이므로, 타깃이 예전 이름을 몰라도 변환된 SQL이 동작합니다. `SOURCE_TIME_ZONE`은 소스 자신의 이름을 인용합니다. `CONVERT_TZ(..., 'CET')`와 `MET`, `EET`, `WET`는 이제 그 시간대의 서머타임을 유지합니다. 예전에는 Aurora DSQL이 그 이름을 고정된 약어로 읽었습니다(`CET`는 1년 내내 +01:00).
- **Full Load가 이제 MySQL의 0 날짜나 잘못된 날짜가 든 행을 격리하지 않고 그 값을 번들 CDC 커넥터가 쓰는 대로 쓰며, Validation도 소스 값을 같은 방식으로 바꿔 비교합니다.** 0 날짜(`'0000-00-00'`, 또는 연·월·일 중 하나가 0)는 컬럼이 NULL을 허용하면 NULL, 아니면 컬럼의 리터럴 DEFAULT나 `1970-01-01`이 됩니다. 그 달에 없는 날(`ALLOW_INVALID_DATES`에서 저장된 `'2020-02-31'`)은 `1970-01-01`이 되고, 0 `TIMESTAMP`는 `1970-01-01 00:00:00` UTC가 됩니다. 그런 값이 있던 테이블마다 활동 로그에 컬럼별 개수를 담은 WARNING 줄이 하나 남으며, 그런 값만 소스와 다른 테이블은 일치로 검증됩니다. 기본 키나 고유 인덱스 컬럼의 그런 값은 저장된 그대로 두므로(바꿔 쓰면 서로 다른 행이 하나의 키로 겹칩니다) 그 행은 여전히 격리되고(`22008`) Validation이 이를 보고합니다. Full Load 전에 소스에서 그런 행을 고치세요. 새 `ZERO_DATES` 발견 항목(MANUAL)은 `sql_mode`나 0 날짜 DEFAULT 때문에 그런 날짜가 들어올 수 있는 소스를 표시하고, 날짜 컬럼, 키와 고유 인덱스의 컬럼, 테이블마다 그런 행을 세는 쿼리, 바꿔야 할 애플리케이션 SQL(`deleted_at = '0000-00-00 00:00:00'`, `deleted_at = 0`)을 나열합니다.
- **기본 키에 CDC가 나를 수 없는 타입의 컬럼이 있는 PostgreSQL 테이블은 이제 CDC 사전 점검 "Every column's type can be carried by CDC"가 보류합니다**(`isn` 타입, pgvector의 `vector`, `tsvector` ...). Full load + CDC에서는 그 테이블의 Full Load 전에 보류하며, Evaluation의 `CDC_UNCARRYABLE_COLUMN`이 이유를 알려 줍니다. CDC는 각 변경의 키에서 그 컬럼을 뺐습니다. 복합 키라면 DELETE마다 나머지 키 컬럼이 같은 타깃 행을 dead letter 없이 모두 지웠고, insert와 update는 dead-letter됐습니다. 그런 테이블은 빼고 별도의 Full load only 마이그레이션으로 옮기거나, 소스에서 그 컬럼의 타입을 바꾸세요. Schema Conversion에서 그 컬럼이 없는 기본 키로 바꾼 테이블은 보류되지 않습니다.
- **더 새로운 버전이 저장한 세션을 이제 버리지 않고, 이 버전이 모르는 필드만 빼고 복원합니다**(예: 이미지를 롤백한 뒤). 로그는 뺀 필드의 이름을 밝히며 그 값은 절대 남기지 않습니다. v0.1.574 이하는 여전히 그런 세션을 버립니다(업그레이드 참고를 보세요).

### 수정

- **`sql_mode`에 `ANSI_QUOTES`가 있는 MySQL 소스의 뷰가 더 이상 문자열 상수로 변환되지 않습니다.** 도구의 MySQL 소스 세션이 소스의 GLOBAL `sql_mode`를 물려받았습니다. 그래서 `ANSI_QUOTES`에서는 뷰 본문을 큰따옴표로 감싼 이름으로 읽었고 변환은 이를 문자열로 받아들였으며(`"orders"."id"`가 `'orders'.'id'`가 되었고, 경고 없이 AUTO로 평가됐습니다), `SHOW GRANTS`도 잘못 읽었고(`SOURCE_VISIBILITY`가 있지도 않은 갭을 보고할 수 있었습니다), `PAD_CHAR_TO_FULL_LENGTH`에서는 Full Load와 Validation 체크섬의 `CHAR` 값이 공백 패딩됐습니다. 이제 모든 MySQL 소스 세션이 `SET time_zone = '+00:00', sql_mode = 'ALLOW_INVALID_DATES'`를 실행합니다(세션 설정이며, 소스에는 아무것도 쓰지 않습니다). `ALLOW_INVALID_DATES` 덕분에 키에 그 달에 없는 날이 있는 테이블도 읽을 수 있습니다.
- **테이블의 `CREATE TABLE`을 실패시키던 MySQL 시계 기본값이 이제 변환됩니다:** `DATETIME`, `TIMESTAMP`, `DATE`, `TIME`, `CHAR`, `VARCHAR`, `TEXT` 컬럼의 `DEFAULT (CURTIME())`, 그리고 `TIMESTAMP(n)`, `DATE`, `TIME` 컬럼의 `NOW(n)` / `CURRENT_TIMESTAMP(n)`(`+ INTERVAL` 앞에 있어도)입니다. `CHAR`, `VARCHAR`, `TEXT` 컬럼의 시계 기본값은 이제 MySQL이 저장하는 텍스트를 MySQL의 형식과 소스의 시간대로 저장합니다. 예전에는 UTC 시계의 PostgreSQL 텍스트를 저장했는데, 이는 `VARCHAR(20)`에 들어가지 않을 만큼 길었습니다. `DATETIME DEFAULT (CURRENT_TIMESTAMP + INTERVAL 30 DAY)`는 아무 표시 없이 잃던 interval을 유지하며, 복합 단위(`HOUR_MINUTE`)나 소수 값의 시계 산술은 `CREATE TABLE`을 실패시키거나 다른 뜻으로 쓰이는 대신 노트와 함께 제외됩니다.
- **날짜를 0 날짜나 그 달에 없는 날과 비교하는 MySQL 뷰나 Query Converter 문장은 이제 MANUAL입니다**(뷰는 `VIEW_NOT_CONVERTED`). 노트가 그 리터럴을 밝힙니다. 예전에는 Aurora DSQL이 거부하는 SQL을 담은 채 AUTO였습니다(뷰의 `CREATE VIEW`는 적용할 때 `22008`, `deleted_at = 0`이면 `42883`). `=`, `<>`, `<`, `>`, `IN`, `BETWEEN`, `CASE`, `NULLIF`, `GREATEST` / `LEAST`, `DATE '...'` / `TIMESTAMP '...'` 리터럴과 숫자 0을 다루며, 노트는 `IS NULL`이나 Full Load가 쓴 값을 제안합니다.
- **다른 뷰를 읽는 MySQL 뷰가 이제 그 뷰의 컬럼 타입으로 변환됩니다.** 테이블을 읽는 뷰와 마찬가지로, 그 뷰를 거쳐 읽는 바이너리 컬럼의 `LENGTH()`, `CHAR` 컬럼의 공백 패딩, 바이너리 `LIKE`가 테이블에서처럼 변환되며, Evaluation과 Schema Conversion의 MANUAL 노트가 줄어듭니다.
- **Validation이 이제 단일 컬럼 `DATE`나 `DATETIME` 기본 키에 그 달에 없는 날이 있는 MySQL 테이블을 페이지 단위로 읽습니다.** 예전에는 테이블을 첫 페이지부터 다시 읽은 뒤 WARNING을 남기고 테이블 전체를 읽는 한 문장으로 체크섬했는데, 큰 테이블에서는 이 문장이 무진행 한도를 넘길 수 있었습니다.
- **기본 키가 정수나 UUID가 아니거나 기본 키가 없는 테이블에서도 Full Load가 격리된 행을 모두 셉니다.** 그런 테이블에서는 격리된 행이 테이블의 개수에서도, 오류 로그와 활동 로그에서도 모두 하나로 계산됐으므로, 체계적인 데이터 오류가 있는 테이블을 멈추는 격리 상한(1,000행)이 그런 테이블은 한 번도 멈추지 못했습니다. 이제는 멈춥니다.
- **PostgreSQL 외래 키가 `MATCH FULL`, `DEFERRABLE` / `INITIALLY DEFERRED`, 지연 가능한 키의 `RESTRICT`, 그리고 `ON DELETE SET NULL (col, ...)` / `SET DEFAULT (col, ...)`의 컬럼 목록을 유지합니다.** 예전에는 `NOT DEFERRABLE MATCH SIMPLE`로, 그리고 컬럼 목록 없이(v0.1.432부터. 그 이전 버전은 `NO ACTION`으로 썼습니다) 다시 만들었으므로, cut over 후에 부모보다 자식을 먼저 쓰는 트랜잭션이 거부되었고, 소스가 거부하는 일부만 NULL인 키가 받아들여졌으며, 부모 행을 삭제하면 소스는 나열된 컬럼만 설정하는데 타깃에서는 모든 키 컬럼이 설정됐습니다. 이제 고아 행 세기는 일부만 NULL인 `MATCH FULL` 키를 고아로 보고, `FK_PRESERVED`와 Schema Conversion 노트가 유지한 절을 밝히며, 복합 `MATCH FULL` 키의 컬럼 하나를 제외하면 그 키의 검증이 실패하고 이후의 쓰기가 거부된다고(`23503`) 경고합니다. MySQL 키는 그대로입니다.
- **PostgreSQL 18 `NOT ENFORCED` 외래 키를 더 이상 만들지 않으며, `FOREIGN KEY ... PERIOD`가 있는 데이터베이스도 평가할 수 있습니다.** `NOT ENFORCED` 키는 Aurora DSQL에 만들어져 그곳에서 강제되었으므로 소스가 받아들이는 쓰기를 거부했습니다. 이제는 아무 조치도 필요 없는 `PG_FK_NOT_ENFORCED`에 나열됩니다. `PERIOD` 키는 데이터베이스 전체의 Evaluation을 실패시켰습니다. Aurora DSQL에는 `PERIOD`가 없으므로 그런 키는 만들지 않으며, 강제되는 키는 `PG_FK_PERIOD`(MANUAL)로 평가됩니다: 애플리케이션에서 강제하세요.
- **파티션 테이블을 참조하는 PostgreSQL 외래 키는 부모 테이블을 대상으로 한 번만 나열하고 만듭니다.** PostgreSQL이 파티션마다 두는 사본도 `FK_PRESERVED`에 나열되고, Aurora DSQL에는 생기지 않는 파티션을 대상으로 추가되어 외래 키 패스에서 하나하나 실패했습니다.
- **PostgreSQL `UNIQUE ... NULLS NOT DISTINCT`를 유지하고, `EXCLUDE` 제약의 인덱스를 아무것도 강제하지 않는 일반 인덱스로 더 이상 만들지 않습니다.** `NULLS NOT DISTINCT`(PostgreSQL 15+)가 빠진 탓에 타깃은 소스라면 거부하는, NULL 키를 가진 행을 몇 개든 받아들였습니다. 이제 그런 인덱스의 컬럼을 제외하면 NULL끼리 충돌한다고(`23505`) 경고합니다. Aurora DSQL이 거부하는 `EXCLUDE` 제약은 이제 애플리케이션에서 강제하라는 안내와 함께 `PG_EXCLUSION_CONSTRAINT`(MANUAL)로 평가되며, 그 인덱스가 테이블의 인덱스 한도에서 더 이상 한 자리를 차지하지 않습니다.
- **`NOT NULL`을 `NOT VALID`로 추가한 PostgreSQL 18 컬럼은 `NOT NULL` 없이 만들어지므로, 그 컬럼이 NULL인 행이 Full Load마다 격리되지 않고 로드됩니다**(`PG_NOT_NULL_NOT_VALID`, MANUAL). Aurora DSQL은 나중에 `NOT NULL`을 추가할 수 없으므로, 규칙을 유지하려면 Schema Conversion이 그 테이블을 적용하기 전에 소스에서 그 행들에 값을 넣고, 제약을 `VALIDATE`한 뒤 Evaluation을 다시 실행하세요.
- **Evaluation의 `CDC_UNCARRYABLE_COLUMN`과 CDC 사전 점검 "Every column's type can be carried by CDC"가 이제 번들 CDC 커넥터가 변경 이벤트에서 빼는 PostgreSQL 타입을 밝힙니다.** 예전에는 이 타입들을 CDC가 나를 수 있는 것으로 보았습니다. 이제 Evaluation에서는 MANUAL 발견 항목, 점검에서는 경고입니다(키 컬럼은 예외로, 위 항목 참조). 대상은 `citext`, `hstore`, `ltree`, `isbn`, `geometry`, `geography`를 제외한 확장 타입(pgvector의 `vector` / `halfvec` / `sparsevec`, `cube`, `seg`, 그 밖의 `isn` 타입, `lquery` / `ltxtquery`), `pg_lsn`, `jsonpath`, `xid` / `xid8`, `reg*` 타입, `txid_snapshot` / `pg_snapshot`, `cid` / `tid` / `aclitem`, multirange, 직접 만든 composite·range 타입, 그리고 이들의 배열과 이들 위의 domain입니다(점검은 이를 카탈로그에서 읽고, Evaluation은 직접 만든 composite 타입의 배열처럼 몇 가지를 놓칩니다). CDC에서 그런 컬럼은 CDC가 삽입한 모든 행에서 NULL이나 DEFAULT를 받았고 update에서는 이전 값 그대로 남았으며, dead letter도 남지 않았습니다(DEFAULT 없는 `NOT NULL` 컬럼이면 모든 insert와 update가 `23502`로 거부됐습니다). `PG_UNSUPPORTED_TYPE`도 이제 Aurora DSQL에서 어떤 타입이든 CDC가 그런 컬럼을 나를 수 없다고 알려 줍니다.
- **`jsonb`로 재모델링한 pgvector `vector` / `halfvec` 컬럼이 이제 제대로 검증됩니다.** Validation이 그 텍스트(소스의 `[1,2,3]`과 타깃의 `[1, 2, 3]`)를 비교했으므로 NULL이 아닌 모든 행이 불일치였고, CHECKSUM이 cut over를 보류했습니다. `PG_UNSUPPORTED_TYPE`은 이제 `vector` / `halfvec`(`jsonb` 또는 `text`)과 `sparsevec`(`text`)을 이름으로 안내하며, pgvector가 검색 경로 밖의 스키마에 있어도 마찬가지입니다. 예전에는 그런 경우 사용자 정의 타입에 대한 안내를 보여 줬습니다.

### 업그레이드 참고

- **Evaluation을 다시 실행한 뒤 Schema Conversion을 다시 실행하세요.** 저장된 세션은 Evaluation을 다시 실행할 때까지 새 설정과 발견 항목(`SQL_MODE`, `ZERO_DATES`, `EXPLICIT_DEFAULTS_FOR_TIMESTAMP`, `AUTO_INCREMENT_STEP`, `SOURCE_TIME_ZONE`, 그리고 PostgreSQL에서는 `PG_EXCLUSION_CONSTRAINT`, `PG_TEMPORAL_KEY`, `PG_DEFERRABLE_KEY`, `PG_FK_NOT_ENFORCED`, `PG_FK_PERIOD`, `PG_NOT_NULL_NOT_VALID`와 범위가 넓어진 `CDC_UNCARRYABLE_COLUMN`도)을 하나도 보여 주지 않습니다. 이들이 해당하는 곳에서는 준비도 점수가 내려갈 수 있고, CDC 사전 점검이 전에 통과시킨 PostgreSQL 테이블을 보류할 수 있습니다. `sql_mode`에 `ANSI_QUOTES`가 있는 MySQL 소스는 저장된 뷰 본문을 큰따옴표로 감싼 이름으로 읽었으므로 둘 다 다시 실행해야 합니다. 편집한 타깃 스크립트는 시계 기본값과 외래 키를 포함해 자신의 텍스트를 그대로 유지합니다.
- **이전 버전이 적용한 타깃은 그때 만든 것을 그대로 유지하므로, 해당하는 것은 직접 고치세요.** `EXCLUDE` 제약의 일반 인덱스를 삭제하세요(여전히 테이블의 인덱스 한도에 포함됩니다). 소스가 `NULLS NOT DISTINCT`로 선언한 고유 인덱스의 NULL 키를 되풀이하는 행이 타깃에 있는지 확인한 뒤(그런 행이 있으면 인덱스 빌드가 실패합니다) 인덱스를 다시 만드세요. `MATCH FULL`이나 `DEFERRABLE` 절, 또는 `SET NULL (col)` / `SET DEFAULT (col)` 목록이 빠진 외래 키는 삭제한 뒤 Data Migration 단계에서 *Apply foreign keys*를 클릭하세요(CDC 마이그레이션이라면 cut over 때): 이름이 이미 있는 키는 적용된 것으로 간주됩니다. Aurora DSQL이 강제하고 도구는 더 이상 자기 것으로 세지 않는 PostgreSQL 18 `NOT ENFORCED` 키도 삭제하세요. Schema Conversion이 이제 다르게 쓰는 시계 기본값은 `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT`로 하나씩 설정하고, 이제 다르게 쓰는 뷰는 하나씩 다시 적용하세요. UTC가 아닌 소스라면 `SOURCE_TIME_ZONE`이 그 시간대로 썼다고 나열하는 시계 기본값과 시계나 `TIMESTAMP`를 읽는 MySQL 뷰가 대상이고, 어느 소스든 `CHAR`, `VARCHAR`, `TEXT` 컬럼이나 `+ INTERVAL`이 있는 `DATETIME` 컬럼의 시계 기본값, 그리고 `CONVERT_TZ()`가 `CET`, `MET`, `EET`, `WET`를 지정하는 뷰도 대상입니다.
- **이전 버전이 0 날짜나 잘못된 날짜 때문에 행을 격리한 MySQL 테이블은 다시 로드하세요: 업그레이드만으로는 그 행이 로드되지 않습니다.** 기본 키나 고유 인덱스 컬럼에 그런 날짜가 있는 행은 다시 격리됩니다.
- **UTC가 아닌 소스라면 애플리케이션이 모든 Aurora DSQL 연결에서 `SET TIME ZONE`을 실행하거나 시간대를 명시하게 하세요.** `SOURCE_TIME_ZONE`이 그 문장을 알려 줍니다(`SET TIME ZONE 'America/New_York'`, 고정 오프셋이면 `SET TIME ZONE INTERVAL '+09:00' HOUR TO MINUTE`). Aurora DSQL 세션은 UTC로 실행되므로, 그렇게 하지 않으면 애플리케이션 자신의 `NOW()`와 `CURRENT_DATE`, 그리고 변환된 뷰에서 `DATETIME`과 비교하는 `TIMESTAMP`가 UTC를 따릅니다.
- **그 달에 없는 날이 든 MySQL 행은, 마이그레이션 대상이든 아니든 어느 테이블에 있든, 그 행의 첫 변경에서 CDC를 멈추게 하며, 그 행을 고치는 것도 그런 변경입니다.** CDC 시작점이 기록되기 전에 그런 행을 고치세요(Full load + CDC에서는 Full Load 전, CDC only에서는 Start CDC 전). 나중에 고쳤다면 Start CDC 전에 Re-run Full Load에서 Drop & reload를 선택해 다시 로드하세요. 이미 그곳에서 멈춘 CDC에는 더 새로운 시작점이 필요합니다.
- **이미지를 v0.1.574 이하로 롤백하면, 이 버전에서 Evaluation을 실행한 뒤 저장된 세션은 버려집니다.** 모든 MySQL 세션, 그리고 소스의 `TimeZone`이나 새 키·인덱스·컬럼 플래그 중 하나라도 기록한 PostgreSQL 세션이 해당합니다. 이전 버전은 그 세션을 Evaluation, 편집한 타깃 스크립트, 제외 규칙, Full Load 작업과 CDC 스택에 대한 연결 없이 새로 시작하며, 다음 저장이 저장된 세션을 덮어씁니다. 그 버전에서 Evaluation과 Schema Conversion을 다시 실행하세요.
- **앱 스택: 이미지만 업데이트하면 됩니다.** 템플릿은 기본 이미지만 바뀌었고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.

## v0.1.574

### 수정

- **MySQL Full load + CDC 마이그레이션이 CDC 시작점에서 아직 커밋 중이던 트랜잭션을 더 이상 잃지 않습니다.** Full Load는 어떤 테이블도 읽기 전에 CDC 시작점을 기록하고, 그다음 테이블마다 자신의 스냅샷에서 읽으며, CDC는 그 지점 이후의 모든 변경을 다시 적용합니다. `gtid_mode=ON`이 아닌 소스에서 그 지점은 binlog 파일과 위치인데, MySQL은 트랜잭션을 커밋하기 전에 binlog에 먼저 기록합니다. 그 사이에 읽은 위치는 아직 어떤 스냅샷도 볼 수 없던 트랜잭션을 이미 포함했고, 그래서 Full Load도 CDC도 그 트랜잭션을 아무 표시 없이 빠뜨렸습니다(MySQL 8.0, 8.4, Aurora MySQL 3에서 재현). 이제 Full load + CDC 실행은 위치를 기록한 직후, 어떤 테이블도 읽기 전에 `FLUSH BINARY LOGS`를 실행합니다. MySQL은 새 파일로 바꾸기 전에 이미 binlog에 들어간 트랜잭션이 모두 커밋될 때까지 기다립니다(보통 수 밀리초이며, 그동안 새 커밋도 기다립니다). 테이블을 잠그지 않고 데이터를 쓰지 않으며, binlog는 새 파일로 넘어가고 활동 로그가 이를 기록합니다. `gtid_mode=ON` 시작점은 원래 정확하므로 FLUSH를 실행하지 않습니다. `gtid_mode=ON`을 포함한 모든 Full load + CDC 실행은 그 순간 준비 상태인 XA 트랜잭션(`XA RECOVER`)도 최대 30초 기다리고(읽기가 시작된 뒤 커밋되는 트랜잭션은 어느 쪽에도 복사되지 않기 때문입니다), 그래도 남아 있으면 멈춥니다. `XA_RECOVER_ADMIN`이 없으면(MySQL 8.0.19 이상) 경고를 기록하고 계속합니다. Full load only 실행은 둘 다 하지 않습니다.
- **새 사전 점검 항목: "CDC start point can be made exact".** MySQL Full load + CDC 실행마다 확인합니다. `gtid_mode=ON`이거나 `RELOAD` 권한이 있으면 통과하고, 둘 다 없거나, `gtid_mode=ON` 없이 enhanced binlog를 쓰는 Aurora MySQL이면 실패합니다(도구는 그런 소스에서 FLUSH에 의존하지 않습니다). `RELOAD`가 role을 통해 부여되었을 수 있어 일반 `SHOW GRANTS`로 보이지 않으면 경고만 합니다. 이 항목이 실패하면 시작점을 기록하는 Full Load 실행(그리고 *Reload specific tables*)을 보류하며, Deploy나 Start CDC는 보류하지 않습니다.
- **Start CDC는 Automatic 시작점이 그 대기 없이 기록된 경우 이를 알려 줍니다.** `gtid_mode=ON`이 아닌 소스에서 Full load only 실행이나 이전 버전이 기록한 시작점입니다. 시작점 카드와 Start CDC 다이얼로그는 *This start point was recorded without waiting for in-flight commits* 경고와 함께 해결 방법을 알려 줍니다: Full load + CDC에서 Drop & reload를 선택해 Full Load를 다시 실행하거나, CDC가 따라잡은 뒤 CHECKSUM 모드로 검증하는 것입니다. 카드와 활동 로그는 그런 시작점을 더 이상 gapless라고 부르지 않고, Full load only 완료 안내도 경고하며, Full Load 확인 다이얼로그는 FLUSH를 밝힙니다.
- **시작점을 기록하기 전에 끝난 Full load + CDC 실행은 대기 중인 테이블을 남기지 않습니다.** 그래서 *Retry unfinished tables*가 더 이상 그 테이블을 시작점 없이 적재할 수 없습니다.
- **CDC only의 Full Load 재실행은 이제 Full load only가 아니라 Full load + CDC를 거칩니다(MySQL).** 그 Full Load가 시작점을 정확하게 맞춥니다.

### 업그레이드 참고

- **`gtid_mode=ON`이 아닌 소스의 MySQL Full load + CDC에는 이제 `RELOAD` 권한이 필요합니다**(RDS와 Aurora가 데이터베이스를 만들 때 생성하는 관리자 사용자는 갖고 있습니다). 없으면 사전 점검이 실패하고 실행은 어떤 테이블도 읽기 전에 멈춥니다. `RELOAD`를 부여하거나 `gtid_mode=ON`으로 설정하세요.
- **enhanced binlog를 쓰는 Aurora MySQL의 Full load + CDC 실행에는 `gtid_mode=ON`이 필요합니다.** 또는 enhanced binlog를 꺼야 하며, 어느 쪽이든 writer 재부팅이 필요합니다.
- **0.1.573 이하 버전이 `gtid_mode=ON`이 아닌 소스에서 기록한 시작점에는 이제 Start CDC에서 새 경고가 표시됩니다.** 이미 스트리밍 중인 스택은 그대로 계속되고 경고도 표시하지 않습니다. 그런 시작점에서 시작했다면 CDC가 따라잡은 뒤 CHECKSUM 모드로 검증해 그곳에서 잃은 트랜잭션이 없는지 확인하세요.
- **`scripts/run_full_load.py --watermark-out`은 이제 Full load + CDC로 실행됩니다.** 같은 FLUSH, `RELOAD` 요구, 거부 조건이 적용되고, reader shard가 1보다 크면(`DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS`) 큰 테이블을 여러 부분으로 나눠 읽을 수 있으며, 그 결과는 그 워터마크부터 CDC가 다시 적용해야 일관됩니다.
- **`FLUSH BINARY LOGS`를 실행한 실행 뒤에는 쓰기가 없는 소스에서도 Validation의 *No source drift since snapshot* 점검이 경고할 수 있습니다.** FLUSH가 binlog를 새 파일로 넘겼기 때문입니다. 이 점검은 참고용이며 아무것도 보류하지 않습니다.
- **앱 스택: 이미지만 업데이트하면 됩니다.** 템플릿은 기본 이미지만 바뀌었고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.

## v0.1.573

### 수정

- **배포된 앱이 더 이상 하루 약 225 MB씩 커지지 않고, 1 GiB task가 며칠마다 메모리 부족으로 교체되지 않습니다.** 앱 스택의 로드 밸런서는 각 노드에서 15초마다 쿠키 없이 `/`를 확인하는데, 확인마다 새 브라우저로 들어와 앱이 그때마다 세션 전체를 만들었고, 그 세션은 재개를 위해 메모리에 남아 해제되지 않았습니다. 아무도 쓰지 않아도 배포가 하루 약 225 MB씩 커져, 기본 1 GiB(`ContainerMemory=1024`) task는 며칠마다 메모리가 바닥나 ECS가 교체했고 앱 로그에는 아무것도 남지 않았습니다(매번 약 6분간 접속 불가, 그때 실행 중이던 Full Load는 중단). 8 GiB에서는 약 한 달이 걸렸습니다. 로그에는 `The parent slot of the element has been deleted` traceback도 분당 여러 번 찍혔습니다. 이제 페이지는 브라우저의 websocket이 연결될 때만 만들어집니다. health check는 여전히 `200`을 받고 아무것도 남기지 않으며, 브라우저는 이전과 같은 페이지를 받습니다. 페이지를 만들다 실패하면 빈 화면 대신 오류 안내가 표시됩니다.
- **Connect: Port가 고른 소스 엔진을 따릅니다.** PostgreSQL을 고른 뒤 페이지를 새로 고치거나 두 번째 탭을 열면, PostgreSQL 타일은 선택된 채로 Port만 MySQL의 3306으로 돌아갔습니다.
- **이미지에 macOS 폴더 메타데이터가 더 이상 들어가지 않습니다:** 0.1.572 이미지에는 `.DS_Store` 파일 세 개가 있었습니다.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** 0.1.572 이후 템플릿은 주석(과 기본 이미지)만 바뀌었고 IAM 변경은 없으며, 싱크 플러그인도 그대로(v54)라 CDC 인프라 재배포가 필요 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요. task 교체가 작업을 끝냅니다.
- **0.1.572 이하의 앱은 업데이트할 때까지 계속 커집니다.** 늘어난 것은 프로세스 메모리뿐이고 저장되지 않으므로, 재시작이나 task 교체가 모두 비웁니다. 업데이트 전까지는 한가한 때 task를 재시작하면 1 GiB task가 한계에 이르지 않습니다.
- **대상이 healthy라는 것은 이제 앱이 응답한다는 것만 보여 줍니다.** health check가 더 이상 페이지를 만들지 않으므로, 페이지가 만들어지지 않아도 health check는 실패하지 않습니다. 업데이트 후에는 브라우저로 앱을 열어 로드되는지 확인하세요.

## v0.1.572

### 보안

- **transitive 의존성 `aiohttp`를 3.14.5로 올려**(그에 필요한 `yarl`도 1.25.1로), v0.1.571 직후
  Dependabot이 배포 lockfile에 대해 제기한 권고 세 건을 닫았습니다:
  - `GHSA-2g87-pp6c-29x5` — **high**. 조작된 요청이 aiohttp가 메모리나 CPU를 과도하게 또는 제한 없이
    쓰게 만들 수 있었습니다.
  - `GHSA-5wr8-gcqf-gqf3`(CVE-2026-111064) — **high**. aiohttp 서버가 요청의 첫 바이트 전에는 타임아웃을
    적용하지 않아, 유휴 연결을 무기한 열어 둘 수 있었습니다.
  - `GHSA-494j-54xm-rwp3`(CVE-2026-111063) — low. 클라이언트의 공유 쿠키 저장소가 `Secure` 속성을 지키지
    않아, 그런 쿠키가 암호화되지 않은 요청으로 나갈 수 있었습니다.
- **이 프로젝트의 실질적 노출은 낮았고, 그래도 패치했습니다.** `aiohttp`는 NiceGUI와
  `python-socketio`의 asyncio 클라이언트를 통해서만 들어옵니다. 웹 UI는 aiohttp 서버가 아니라 uvicorn이
  서비스하고, 도구는 Socket.IO 클라이언트 연결을 열지 않습니다. 배포 이미지 안의 라이브러리에 대한 high
  권고는 도달 가능성과 관계없이 패치를 낼 가치가 있습니다.
- lockfile만 변경 — 1st-party 코드 변경 없음. 싱크 플러그인은 그대로(v54)이고, 앱 스택은 이미지만
  업데이트하면 됩니다. 전체 테스트 통과, 3.14.5에서 UI를 부팅해 웹 스택에 영향이 없음을 확인했습니다.

## v0.1.571

이제 MySQL `AUTO_INCREMENT` 키는 기본적으로 identity 컬럼이 되고, Cut over는 외래 키를 몇 초 만에 추가한 뒤 검증을 Aurora DSQL에 맡기며, sink 플러그인 v54는 이전 sink가 잘못 쓰던 CDC 값을 바로잡습니다(그중 상당수는 아무 표시 없이 잘못 쓰였습니다). 이미 진행 중인 마이그레이션에는 이 버전 항목 맨 끝의 업그레이드 참고에 있는 단계가 필요합니다.

### Evaluation과 Schema Conversion

- **준비도 점수가 더 이상 blocker를 평균에 묻어 버리지 않습니다.** 테이블 1,001개는 마지막 CREATE TABLE이 적용 시 실패하는데도 100점(*Ready*)을 받았습니다. 이제 데이터베이스 단위 한도(타깃에 이미 있는 것까지 세어 테이블 1,000개, 스키마 10개(`public`은 세지 않음) 또는 뷰 5,000개 초과)는 **Blocked**로 표시되며 그 한도를 밝히고, UNSUPPORTED 객체가 있으면 성공 등급이 *Unsupported objects*로 바뀌며, 작업이 필요한 객체가 하나라도 있는 동안 점수는 99 이하로 유지됩니다.
- **Evaluation이 Schema Conversion과 Schema Apply가 거부하거나 바꿀 것을 보고하며**, Schema Conversion 자신의 검사를 거치므로 두 단계가 더 이상 서로 어긋나지 않습니다: 바이너리 또는 `bytea` 기본 키(`BYTEA_KEY`), 63바이트를 넘는 이름이나 잘리면 충돌하는 이름(`IDENTIFIER_LENGTH`, `NAME_COLLISION`), 제약 없는 PostgreSQL `numeric`(`numeric(18,6)`으로 저장), 식 인덱스, PostgreSQL의 부분 인덱스와 btree가 아닌 인덱스(btree로 만드는 hash·BRIN 인덱스는 권장사항일 뿐) 및 기본값이 아닌 collation, Aurora DSQL이 인덱싱할 수 없는 타입의 인덱스, 변환이 제외하는 DEFAULT(`DEFAULT_DROPPED`, MySQL의 0 날짜 포함), MySQL `TIME` 컬럼(`TIME_TYPE`), 그리고 대소문자가 섞인 이름을 따옴표 없는 애플리케이션 SQL이 더 이상 찾지 못하게 되는 MySQL 데이터베이스(`MIXED_CASE_IDENTIFIERS`: 이름을 따옴표로 감싸거나, Schema Conversion 전에 소스에서 이름을 바꾸세요. 타깃에서는 절대 바꾸지 마세요).
- **Aurora DSQL에서 다른 종류의 객체가 차지한 이름을 적용 전에 보고합니다.** Aurora DSQL은 한 스키마의 테이블·뷰·인덱스를 하나의 네임스페이스에 두므로, 다른 종류의 객체가 그곳에서 그 이름을 차지하고 있는 동안에는 어느 적용 모드로도 테이블이나 뷰를 만들 수 없습니다(이전 적용이 그런 객체를 남겼을 수 있습니다). 이제 Evaluation(*Names held on the target by another object*, 내보내기에도 포함)과 Schema Conversion(*Name held on the target by another object*)이 그 객체를 밝히고 정리하는 방법을 알려 줍니다. 예전에는 Schema Conversion이 통할 수 없는 Skip이나 Replace를 제시했습니다.
- **뷰를 변환이 실제로 하는 일로 평가합니다.** MySQL 뷰는 함수 이름 8개의 목록 대신 변환 자신의 노트(`VIEW_NOT_CONVERTED`)를 담습니다. 그 목록은 변환이 번역하는 호출을 표시하고, 쓰인 그대로 두는 호출은 놓쳤습니다. 변환이 타입을 바꾸는 컬럼을 읽는 PostgreSQL 뷰는 MANUAL(`VIEW_REMODELLED_COLUMN`)이며, 이전 타입과 새 타입을 밝힙니다.
- **PostgreSQL의 행 수준 보안과 독립 시퀀스를 읽습니다.** 행 수준 보안이 있는 테이블은 UNSUPPORTED(`PG_ROW_LEVEL_SECURITY`)입니다: Aurora DSQL에는 이 기능이 없으므로, 발견 항목은 애플리케이션에서 강제할 정책을 보여 주고 소스 사용자가 모든 행을 읽는지 알려 줍니다. 어떤 컬럼도 소유하지 않는 시퀀스는 그 시퀀스를 이어 가는 Aurora DSQL `CREATE SEQUENCE`를 담은 MANUAL 항목(`PG_STANDALONE_SEQUENCE`)이며(다음 값은 시퀀스 자체에서 읽고, `RESTART` 뒤에도 마찬가지입니다), 여러 테이블이 공유하는 시퀀스는 그 시퀀스를 호출하는 곳을 밝힙니다. 실패한 카탈로그 읽기는 "없음"으로 읽지 않고 보고합니다(`PG_CATALOG_UNREAD`).
- **Evaluation이 CDC가 잃거나 거부할 것을 표시합니다:** CDC가 나를 수 없는 PostgreSQL 컬럼(`CDC_UNCARRYABLE_COLUMN`, CDC 단계의 문구 그대로), CDC가 빼는 DEFAULT 없는 `NOT NULL` 컬럼(그러면 그 테이블의 모든 CDC insert와 update가 `23502`로 거부됩니다), 파티션 테이블의 파티션 유지보수(파티션을 삭제·truncate·분리(detach)·연결(attach)하면 변경 이벤트 없이 행이 바뀌므로 cut over까지 멈추세요), 그리고 기간(duration)을 담는 MySQL `TIME`.
- **발견 항목이 변환이 실제로 하는 일을 따릅니다.** Schema Conversion이 타입을 바꾸는 PostgreSQL enum, 배열, `inet`, `money`, `xml`, range, geometric 컬럼은 UNSUPPORTED 대신 MANUAL(이전 타입 → 새 타입)이며, `money`는 이제 모든 금액을 담는 `numeric(23,4)`가 됩니다(`numeric(18,6)`은 10^12 이상의 금액을 거부했습니다). 대체 타입이 없는 타입은 그대로 UNSUPPORTED입니다. FULLTEXT나 SPATIAL 인덱스가 더 이상 테이블을 UNSUPPORTED로 만들지 않습니다: 그 인덱스는 생성하지 않으며(FULLTEXT 인덱스는 어떤 `MATCH … AGAINST`도 처리하지 못하는 btree가 됐습니다), 잃은 검색은 MANUAL 갭입니다. 아무것도 값을 생성하지 않을 키(`BIGINT UNSIGNED`, 복합 키)는 작업량에 포함되는 갭입니다. `NO_PRIMARY_KEY`는 기본 키가 필요한 것이 Aurora DSQL이 아니라 도구라고 말하고 기본 키로 승격할 고유 인덱스를 밝히며, `OVERSIZED_LOB`는 큰 컬럼이 여러 개인 테이블에 Aurora DSQL의 2 MiB 행 한도를 밝힙니다. 여러 데이터베이스에 걸친 MySQL 소스는 MANUAL 작업이 아니라 권장사항입니다: Schema Conversion이 각 데이터베이스를 자기 스키마로 만들고(`db.table`은 `schema.table`이 됨), 스키마가 10개를 넘으면 대신 *Blocked* 한도가 됩니다.
- **실행을 취소할 수 있고, 소스를 가볍게 읽습니다.** **Cancel evaluation**은 다음 테이블에서 읽기를 멈추고(Start over도 실행 중인 평가를 취소합니다), 실행 중에는 두 번째 Run을 거부하며, 실패하거나 취소된 재실행은 이전 리포트를 유지합니다. 진행 상황을 테이블마다 보여 주므로(*Reading the source catalog: n of N tables*) 큰 스키마의 읽기가 더 이상 15분 무진행 한도로 끝나지 않습니다(예전에는 아무 진행 표시 없는 한 단계였습니다). 소스는 잠금 대기를 5초로 제한한 autocommit으로 읽으므로, PostgreSQL 소스에서 더 이상 읽기 내내 뷰가 읽는 모든 테이블에 공유 잠금을 잡고 있지 않으며(MySQL 소스의 메타데이터 잠금도 마찬가지입니다), 시간이 초과된 대기는 명확한 메시지와 함께 실행을 실패시킵니다. 읽는 도중 삭제되고 다시 만들어진 테이블이나 뷰는 다시 읽거나 보고하며(`CATALOG_CHANGED_DURING_READ`), 아무 말 없이 빠뜨리지 않습니다.
- **빠진 권한을 보고합니다.** 소스가 정의를 돌려주지 않은 뷰는 MANUAL(`VIEW_DEFINITION_UNREADABLE`)이고, 사용자가 나열할 수 없는 MySQL 트리거·이벤트·루틴은 `SOURCE_VISIBILITY` 항목이며, MySQL이 적용하는 방식대로 권한을 판단합니다(활성 역할, 부분 회수(partial revoke), 가장 구체적인 데이터베이스 권한).
- **Evaluation은 이 세션에서 테스트한 연결로만 실행됩니다.** 재시작 뒤에는 소스 비밀번호가 없어서, 실행이 몇 분 지나 드라이버 오류로 실패했습니다. 이제 Connect에서 연결이 통과할 때까지 Run이 비활성화되고 알림이 표시됩니다.
- **객체가 수천 개여도 객체 목록이 빠릅니다.** 행의 발견 항목은 그 행을 처음 열 때 만들고, 각 섹션은 페이지당 객체 50개를 보여 줍니다(객체 5,000개짜리 리포트를 그리는 데 25초가 걸렸고, 이제 0.1초 미만입니다). 이름 검색은 규칙 id에도 맞춰지며(`BYTEA_KEY`를 입력하면 한 가지 수정이 적용되는 모든 테이블이 나열됩니다), 내보내기에는 여전히 모든 객체가 들어 있습니다.
- **단계가 끝나면 모든 단계의 헤더에 다음 단계 이름을 단 Next 버튼이 나타나며**, Re-run 옆에 있으므로 페이지 맨 위에서 다음 단계를 열 수 있습니다. 내용 아래의 Next 버튼은 그대로 있습니다.
- **리포트가 무엇을 담은 것인지 밝힙니다.** 모든 내보내기는 소스(엔진과 주소, 자격 증명은 절대 없음), 타깃, 평가 시각과 내보낸 시각, 도구 버전, 준비도 등급으로 시작합니다. 파일 이름에는 데이터베이스와 내보낸 시각이 들어가고, 텍스트·HTML 내보내기는 화면과 같은 순서로 객체를 나열합니다. Connect가 평가한 것과 다른 소스나 Aurora DSQL 클러스터를 가리키면 점수가 그렇게 알려 줍니다(*This report describes another source*, 또는 *Readiness was assessed against another cluster* — 이 경우 데이터베이스 한도는 그 클러스터의 객체를 센 것입니다). 새로 고침은 리포트에 자신이 읽은 소스를 다시 기록하며, 새로 고침이 실행되는 동안 끝난 Evaluation을 덮어쓰지 않습니다.
- **이름에 점이 들어간 PostgreSQL 테이블**(`orders.v2`, 심지어 `public` 안의 `public.orders`)을 이제 그 테이블 자신의 컬럼 타입, identity, 외래 키로 읽습니다(예전에는 `timestamptz`를 `timestamp`로 두었고 identity를 잃었습니다).
- **MySQL 생성 컬럼은 발견 항목과 소스 DDL에 식을 보여 줍니다**(예전에는 발견 항목이 `SHOW CREATE TABLE`을 보라고 했습니다). 타깃 컬럼은 PostgreSQL 식을 추가할 때까지 일반 컬럼으로 남으며, 식을 추가한 뒤에는 모든 마이그레이션 유형에서 Full Load와 CDC가 그 컬럼을 Aurora DSQL에 맡깁니다.
- **MySQL `AUTO_INCREMENT` 키도 기본적으로 계속 값을 생성합니다**(PostgreSQL serial이나 identity 키는 이미 그랬습니다). Full Load와 CDC는 소스 자신의 id를 쓰고, identity 동기화가 시퀀스를 그 값들 다음으로 옮깁니다. `AUTO_INCREMENT`와 다른 점이 세 가지 있으며 변환 노트가 이를 알려 줍니다: 키에 명시적으로 넣는 `NULL`이나 `0`(컬럼을 생략하거나 `DEFAULT`를 쓰세요), `LAST_INSERT_ID()`(`RETURNING`을 쓰세요), 그리고 카운터를 진행시키지 않는, 애플리케이션이 직접 지정한 id입니다. `TINYINT(1)` 키는 `boolean`이 아니라 `bigint` identity가 됩니다. `BIGINT UNSIGNED` 키, 정수가 아닌 키, 복합 키, 그리고 **Composite key**로 바꾼 테이블은 값 생성기가 없으며 갭으로 평가됩니다. **Keep source PK**는 테이블마다 저장됩니다.
- **PostgreSQL 생성 키:** 모든 `serial` 표기(`nextval`을 감싼 캐스트, 늦은 바인딩(late-binding) 형태)가 identity를 유지합니다. 시퀀스로 값을 받는 `numeric` 키(Oracle에서 옮겨 온 스키마)는 값 생성기를 잃는 대신 `bigint` identity가 되며, 값이 들어가지 않을 수 있을 때만 손실로 평가됩니다. 서식을 적용한 `nextval`로 값을 받는 텍스트 키는 타입을 유지하고, DEFAULT는 노트와 함께 제외됩니다(예전에는 Aurora DSQL이 거부하는 텍스트 identity가 됐습니다).
- **Aurora DSQL의 이름.** 뷰는 따옴표로 감싼 이름으로 만들고, 충돌하는 인덱스 이름은 `<table>_<index>`가 됩니다(업그레이드 참고를 보세요). 이름이 바뀐 인덱스는 Schema Conversion, Full Load, 기본 키 선택기에서 모두 같습니다. 처음 63바이트가 같은 이름의 테이블과 뷰는 아무것도 만들거나 로드하지 않는 자리표시자가 됩니다. 스키마 10개 한도에서는 이미 있는 스키마를 만들어진 것으로 세며, **Replace** 확인 다이얼로그는 삭제하는 모든 테이블의 이름을 밝힙니다(63바이트를 넘는 이름이 빠져 있었습니다).
- **PostgreSQL 뷰, 컬럼 DEFAULT, 생성 식이 PostgreSQL이 쓴 그대로 Aurora DSQL에 도달합니다.** SQL 파서로 다시 렌더링하면서 일부가 아무 표시 없이 바뀌거나 깨졌는데(`jsonb` 키 캐스트가 식 전체로 옮겨 갔고, `date_part`와 `CURRENT_TIME`은 구문 오류가 됐으며, 인자가 3개인 `date_trunc`는 시간대를 잃었습니다), 모두 *Automatic*으로 평가됐습니다. 뷰에 남은 유일한 재작성은 변환된 enum 타입으로의 캐스트로, text로의 캐스트가 됩니다(DEFAULT는 그것이 호출하는 대상이 Aurora DSQL에 없는 곳에서는 여전히 바뀝니다. 아래 DEFAULT 항목 참조). 소스 창은 실제 텍스트를 보여 줍니다.
- **뷰는 자신이 읽는 뷰 다음에 만들어지고**, **Replace**는 읽는 쪽을 먼저 삭제합니다(이름 순서상 뒤에 오는 뷰를 읽는 뷰는 두 번째 적용 전까지 실패했습니다).
- **인덱스:** PostgreSQL 부분 인덱스가 조건식을 유지합니다(예전에는 조건식이 빠져서 부분 UNIQUE 인덱스가 모든 행에 강제됐습니다). Aurora DSQL이 인덱싱할 수 없는 타입(`json`, `jsonb`, `interval`, `timetz`)의 인덱스는 더 이상 생성하지 않으며, 그런 타입의 기본 키는 UNSUPPORTED입니다(그 CREATE TABLE이 거부됐습니다). PostgreSQL enum 컬럼의 인덱스는 UNIQUE 인덱스를 포함해 더 이상 빠지지 않습니다.
- **DEFAULT:** `uuid_generate_v4()`와 pgcrypto의 스키마 한정 `gen_random_uuid()`는 같은 버전 4 UUID인 내장 `gen_random_uuid()`가 됩니다(예전에는 CREATE TABLE이 실패했습니다). 다른 `uuid-ossp` 생성 함수와 `pg_catalog` 밖의 함수는 복원 방법을 담은 노트와 함께 제외됩니다. `jsonb`가 되는 컬럼의 배열 기본값은 비어 있으면 `'[]'::jsonb`가 되고 그렇지 않으면 제외됩니다(예전에는 CREATE TABLE이 실패했습니다). 캐스트 DEFAULT는 타입 이름 전체로 판단합니다(`0::double precision`이 제외됐습니다).
- **MySQL 뷰의 함수를 MySQL이 계산하는 대로 다시 쓰며**, 각 형태는 같은 행을 두고 MySQL 8.4와 PostgreSQL 17에서 확인했습니다: `YEAR()`·`HOUR()`와 그 밖의 날짜 부분은 `EXTRACT`로, `STDDEV` / `VARIANCE`는 모집단 형태로(예전에는 표본 형태로 썼습니다), `CAST(x AS CHAR)`는 `text`로(예전에는 `char(1)`), `CAST(x AS UNSIGNED)`는 `numeric(20)`으로, `CONCAT_WS`는 NULL을 건너뛰고 `GREATEST` / `LEAST`는 NULL 인자에 NULL을 돌려주게, `LENGTH`는 바이트 수로, `JSON_ARRAY` / `JSON_ARRAYAGG`는 `JSON_BUILD_ARRAY` / `JSON_AGG`로, `'+hh:mm'` 오프셋의 `CONVERT_TZ`는 그 오프셋만큼(PostgreSQL은 `'+09:00'`을 서쪽으로 9시간인 POSIX 시간대로 읽으므로 `CONVERT_TZ(d, '+00:00', '+09:00')`가 18시간 어긋났습니다), `DATE_FORMAT`·`STR_TO_DATE`·`FROM_UNIXTIME` 형식은 지정자 하나하나 번역해서(`TO_CHAR` / `TO_DATE`), `NOW()`·`CURRENT_TIMESTAMP`·`CURTIME()`은 MySQL처럼 정밀도에 맞춰 자른 세션의 시계로(`DATE_TRUNC('second', LOCALTIMESTAMP)`), 그리고 리터럴 경로에 대한 `->>`. 뷰에 저장된 `SELECT` 수식자(`STRAIGHT_JOIN`, `HIGH_PRIORITY`, …)는 뺍니다(예전에는 그 CREATE VIEW가 실패했습니다). 전체 목록은 [2장](docs/manual/ko/02-evaluation-and-schema-conversion.md)에 있습니다.
- **충실한 형태가 없는 것은 Automatic으로 평가하지 않고 보고합니다:** 번역하지 않고 남긴 호출(`FIND_IN_SET`, `SUBSTRING_INDEX`, `JSON_SET`, 저장 함수), Aurora DSQL 패턴이 없는 형식 지정자(`%U`, `%V`, …), Aurora DSQL이 따라갈 수 없는 JSON 경로, 비교하거나 정렬하는 JSON 값, `FLOAT`의 `MOD`, 컬럼에 대한 `STR_TO_DATE`(MySQL이 NULL을 돌려주는 곳에서 Aurora DSQL은 오류를 냅니다).
- **MySQL 뷰의 숫자가 MySQL이 계산하는 대로 나옵니다.** `/`는 `numeric`으로 계산하는 MySQL의 정확한 나눗셈으로, MySQL이 유지하는 소수 자릿수(잘라서)를 쓰고 0으로 나누면 `%`, `MOD`, `DIV`와 마찬가지로 NULL이며, 정확한 값의 `AVG`는 그 `SUM`을 `COUNT`로 나누는 같은 나눗셈입니다. `FLOAT`은 배정밀도로 더하고 곱합니다. MySQL이 읽는 쿼리에 병합하는 뷰는 그 쿼리에 모든 자릿수를 넘기며, MySQL이 구체화하는 뷰(`ALGORITHM=TEMPTABLE`, 또는 그룹화·집계하거나 `DISTINCT`인 뷰)만 MySQL이 보여 주는 scale로 출력을 저장합니다. `TINYINT(1)`(Aurora DSQL에서는 `boolean`)과 비교식은 산술과 집계에서 숫자이고(`SUM(qty > 2)`는 행을 셉니다), `TINYINT(1)`에 쓰는 숫자(`SET paid = 1`, `INSERT`)는 boolean입니다.
- **MySQL 뷰의 문자열과 날짜가 MySQL이 읽는 대로 나옵니다.** MySQL이 문자열로 만드는 `COALESCE`, `IFNULL`, `CASE`, `IF`는 그것이 놓인 자리에서 읽힙니다(산술에서는 숫자, 날짜 함수에서는 날짜, 표시되는 곳에서는 MySQL의 텍스트). 그래서 `IFNULL(d, '')`가 더 이상 CREATE VIEW에서 실패하지 않습니다. `STR_TO_DATE`는 형식에 따라 `TIME`, `DATE`, `DATETIME`이 되며, 세션의 시간대로 파싱합니다. 타입을 알 수 없는 컬럼(다른 뷰의 컬럼)은 문자열 함수 안에서(`x || ''`)와 `LIKE` / `REGEXP`에서(`CAST(x AS TEXT)`) 텍스트로 읽습니다. 단일 MySQL 데이터베이스에서 읽은 뷰(Connect에서 **Database**를 설정한 MySQL 소스)는 Aurora DSQL에서 그 데이터베이스의 테이블을 읽습니다: MySQL은 그 테이블들을 데이터베이스 없이 저장하므로, 예전에는 뷰가 검색 경로(search path)가 찾는 테이블을 읽었습니다.
- **편집한 타깃 DDL이 쓴 그대로 적용됩니다.** 문장 위의 주석 때문에 그 문장이 Schema Apply가 거부하는 문장으로 바뀌지 않으며(예전에는 그러면 Full Load가 편집의 인덱스가 빠진 생성 DDL로 되돌아갔습니다), 끝에 붙은 `--` 주석이 외래 키 섹션이 덧붙이는 `;`를 삼키지 않고, 문장은 실제 세미콜론에서만 나뉩니다(리터럴, 달러 인용 본문, 주석 안에서는 절대 나뉘지 않음).
- **기본 키 선택기**는 각 테이블의 저장된 CREATE TABLE이 쓰는 전략의 노트를 보여 주고(예전에는 identity 옆에 *kept as a plain integer* 같은 기본값의 노트를 보여 줬습니다), **Composite key**의 선행 컬럼은 Aurora DSQL이 인덱싱할 수 있는 타입이고 1 KiB 키에 들어갈 때만 제시합니다(너무 긴 선행 컬럼은 거부 주석을 테이블의 유일한 DDL로 저장했으며, 이제 복원할 때 그 주석을 버립니다).

### Query Converter

- **문장에도 뷰와 같은 MySQL 식 재작성을 적용하며**, Evaluation이 읽은 컬럼 타입을 쓰므로 둘이 식을 두고 더 이상 어긋나지 않습니다. 번역할 수 없는 호출, Aurora DSQL 패턴이 없는 날짜 지정자, 결과가 달라질 구문은 MANUAL입니다(`UNTRANSLATED_CALL`, `UNMAPPED_DATE_FORMAT`, `MYSQL_SEMANTICS`).
- **Aurora DSQL이 다르게 접거나(fold) 바인딩할 이름을, 각각 자기 범위(scope)에서 읽어 표시합니다.** 새 MANUAL 노트: 따옴표 없이 대소문자가 섞인 테이블·컬럼 이름(`MIXED_CASE_NAME`)이나 소문자로 접혀 돌아오는 결과 레이블(`MIXED_CASE_LABEL`), 대소문자만 다른 별칭(`CASE_ONLY_ALIASES`), 사용하는 곳에서는 따옴표로 감쌌지만 정의한 곳에서는 감싸지 않은 이름(`QUOTE_MISMATCH`), MySQL은 지나쳐 읽는데 Aurora DSQL은 거기서 멈추는 안쪽 별칭(`SHADOWED_ALIAS`), 그리고 컬럼이 대소문자로만 일치할 수 있는 `NATURAL JOIN`(`NATURAL_JOIN_CASE`). 테이블 별칭, CTE 이름, select 목록 별칭은 그것을 정의하는 범위에서 해석하므로 그 자체로는 표시되지 않습니다.
- **MySQL 전용 문장은 MANUAL이며, 노트에 Aurora DSQL 형태가 들어 있습니다.** 대상은 다중 테이블 `UPDATE … JOIN`이나 `DELETE t FROM … JOIN`(`MULTI_TABLE_DML`), `DELETE` / `UPDATE … ORDER BY` / `LIMIT`, `INSERT IGNORE`, `REPLACE`, `PARTITION (p)` 선택(`MYSQL_ONLY_DML`, `MYSQL_ONLY_SELECT`. 파티션을 빼면 모든 행을 건드리게 됩니다), 앞선 할당이 바꾼 컬럼을 `SET`이 읽는 `UPDATE`(MySQL은 왼쪽부터 차례로 할당합니다), `GROUP BY … WITH ROLLUP`(**Test on target**으로 확인하도록 `GROUP BY ROLLUP (…)`으로 씁니다. `WITH_ROLLUP`), `@rn := @rn + 1` 같은 사용자 변수(`USER_VARIABLE`), `EXPLAIN` / `DESCRIBE`, `SET_VAR`입니다. 고유 키를 밀어 옮기는 `UPDATE … ORDER BY`는 노트에 두 단계 재작성을 받고, `INSERT INTO t () VALUES ()`는 `INSERT INTO t DEFAULT VALUES`가 됩니다.
- **MySQL만 조종하는 수식자와 힌트는 뺍니다:** `HIGH_PRIORITY`, `STRAIGHT_JOIN`, `SQL_SMALL_RESULT` / `SQL_BIG_RESULT` / `SQL_BUFFER_RESULT`, `SQL_NO_CACHE`, `LOW_PRIORITY`, `QUICK`, `DELAYED`, 옵티마이저 힌트(예전에는 컬럼 별칭으로 읽히거나 파싱에 실패했습니다). `SQL_CALC_FOUND_ROWS`는 MANUAL이며(`FOUND_ROWS()`에는 Aurora DSQL 형태가 없습니다), `SQL_CACHE`는 MySQL 8이 컬럼 이름으로 읽는 곳에서는 쓰인 그대로 두고 그 밖의 곳에서는 MySQL 5.7의 수식자로 보고합니다.
- **`HAVING`과 `GROUP BY`를 MySQL이 읽는 대로 읽으며**, 뷰에서도 마찬가지입니다: `HAVING`의 별칭은 그 식으로 바꿔 쓰고, `GROUP BY`의 맨 이름은 먼저 `FROM` 컬럼으로 보며, `GROUP BY`도 집계도 없는 `HAVING`은 MySQL에서처럼 행 필터(`WHERE`)이고, 아무것도 그룹화하지 않는 곳의 `ANY_VALUE(x)`는 `x`입니다. MySQL이 이름을 어느 쪽으로든 읽을 수 있는 곳에서는 문장이 MANUAL이며, 노트가 두 해석을 모두 밝힙니다.
- **`SELECT … FROM DUAL`은 `FROM`을 뺍니다**(Aurora DSQL에는 `dual` 테이블이 없습니다). 반면 백쿼트로 감싼 `` `dual` ``은 실제 테이블이므로 `FROM`을 유지합니다.
- **변환기가 더 이상 입력 때문에 실패하지 않습니다.** 예상치 못한 오류는 MANUAL 결과가 되고, 닫히지 않은 문자열이나 백쿼트는 파싱 오류가 됩니다. 예전에는 둘 다 Convert 버튼에서 처리되지 않고 빠져나갔습니다.

### Full Load

- **MySQL `ENUM`·`SET` 기본 키 컬럼을 MySQL이 정렬하는 순서로 페이지를 넘깁니다.** MySQL은 `ENUM`을 멤버 번호로, `SET`을 비트마스크로 정렬하지만 커서는 레이블을 텍스트로 비교했으므로, 페이지 경계에서 행이 오류 없이 건너뛰어졌습니다. 이제 `ENUM`으로 시작하는 키는 멤버를 하나씩 읽고, 뒤쪽 `ENUM`은 커서의 멤버 뒤에 있는 멤버들로, `SET`은 `CAST(col AS UNSIGNED)`로 읽습니다. 멤버는 각 테이블이 시작될 때 라이브 카탈로그에서 읽으며, 정확히 읽을 수 없는 멤버 목록, 그 목록 밖의 값, collation이 같다고 보는 두 멤버가 있으면 행이 빠진 채로 로드하는 대신 테이블을 멈춥니다([§3.2](docs/manual/ko/03-full-load.md#32-스트리밍-export--어떤-크기든-한정된-메모리)).
- **PostgreSQL 복합 키는 기본 키가 처리하는 행 값 비교로 페이지를 넘기므로**, 페이지가 더 이상 키를 처음부터 다시 읽지 않습니다(2M행에 32.8초가 걸렸고 250k행마다 직전보다 느려졌습니다. 이제 5.2초).
- **모든 MySQL 소스 세션이 `REPEATABLE READ`로 읽습니다.** MySQL은 그보다 낮은 수준에서 `START TRANSACTION WITH CONSISTENT SNAPSHOT`을 무시하므로, `READ-COMMITTED` 소스에서는 각 테이블의 읽기, 시작점, Validation의 테이블별 읽기가 하나의 일관된 스냅샷이 아니었습니다: 읽는 도중 키가 바뀐 행이 행 수는 같은 채로 두 번 복사되거나 아예 복사되지 않았습니다. 이제 소스 설정과 관계없이 각각이 하나의 스냅샷입니다(`READ-COMMITTED` 소스에 드는 비용은 업그레이드 참고에 있습니다).
- **MySQL `FLOAT`, `TIME`, `BIT` 키 컬럼.** 뒤에 다른 키 컬럼이 오는 단정밀도 `FLOAT` 키 컬럼은 이제 한 페이지를 넘는 테이블을 해결 방법(소스에서 `DOUBLE`이나 `DECIMAL`로 바꾸거나 다른 기본 키 사용)과 함께 멈춥니다: MySQL은 그 값을 유효숫자 6자리로 반올림해 돌려주므로, 커서가 같은 값의 나머지 행을 지나쳐 버렸습니다(`(f FLOAT, n INT)`가 20행 중 10행을 읽었습니다). 마지막이거나 유일한 키 컬럼인 `FLOAT`은 이전처럼 로드됩니다: 페이지가 커서와 같은 값으로 읽히는 행부터 시작하면 그 행들(이미 로드했거나 Aurora DSQL이 같은 키로 보관할 행)은 건너뜁니다. PostgreSQL `real` 키 컬럼의 커서는 텍스트로 바인딩하고 PostgreSQL이 이를 저장된 값으로 읽으므로, 이런 키도 정확히 페이지를 넘깁니다. 뒤에 다른 키 컬럼이 오는 `real`은 오류 없이 한 값의 나머지 행을 지나칠 수 있었습니다. `TIME` 키(음수 값 포함)와 `BIT` 키는 MySQL이 정확히 비교하는 기간 텍스트와 정수로 바인딩합니다. 예전에는 음수 `TIME`이 한 시간 이르게, `BIT`가 문자열로 전달되어 그런 테이블이 끝없이 반복될 수 있었습니다.
- **라이브 CDC 스트림 옆에서는 로드를 실행하지 않습니다.** CDC가 스트리밍하는 동안 **Retry unfinished tables**, **Reload specific tables**, 테이블의 **Reload**와 그 확인 다이얼로그는 *Stop CDC first (CDC step → Stop CDC), reload, then Start CDC again*이라고 안내하며, 다이얼로그는 더 이상 *Re-run anyway (CDC is live)* 선택지를 제시하지 않습니다. Start CDC, Stop CDC, Delete CDC infrastructure가 실행되는 동안에는 **Re-run all tables**와 Start / Re-run Full Load를 포함한 모든 Full Load 동작이 그것을 기다리고, Full Load가 실행되는 동안에는 Start CDC가 기다립니다. sink 옆에서 실행하는 로드는 타깃에 없는 행만 삽입하므로, 복사하는 동안 소스가 삭제한 행이 CDC가 그 삭제를 적용한 뒤 되살아날 수 있었습니다. COUNT나 CHECKSUM으로만 드러나는 초과 행입니다.
- **Full load + CDC에서 큰 MySQL 테이블을 병렬 구간으로 읽을 수 있습니다.** *Reader shards per large table*과 *Tables in parallel*이 모두 1보다 크고 실행에 binlog 시작점이 있으면, 정수 선행 키 컬럼이 있는 큰 테이블은 기본 키 구간으로 나뉘어 구간마다 자신의 스냅샷에서 읽힙니다: 모든 읽기보다 먼저 잡은 그 시작점부터의 CDC가 모든 변경을 재생해, 스냅샷 사이에 바뀐 행을 바로잡습니다. 선행 컬럼을 포함하지 않는 unique 키(`UNIQUE (email)` 등)가 있는 테이블은 리더 하나를 유지하고, 소스 연결이 끊기면 그 구간을 다시 읽는 대신 실패시키며(**Retry unfinished tables**가 테이블을 다시 로드합니다), 활동 로그와 테이블 목록이 어느 테이블을 나누어 읽었는지 알려 줍니다. 그런 테이블을 CDC의 재생에서 빼내는 경로는 리더 하나로 다시 로드할 때까지 모두 거부되며, 리더 하나로 읽는 Retry나 Reload는 모든 **Re-run Full Load**나 **Re-run all tables**처럼 그 테이블을 삭제 후 다시 로드하므로(Append를 제시하지 않음), 나누어 읽은 행이 CDC의 재생 없이 남는 일은 없습니다([§3.8](docs/manual/ko/03-full-load.md#38-병렬-적재)).
- **Drop & reload가 다시 로드한 테이블 위의 뷰를 유지합니다.** 테이블을 읽는 뷰와 그 뷰를 읽는 뷰를 읽는 쪽부터 삭제하고, Schema Apply가 실행한 대로 의존성 순서에 따라 다시 만들며(편집한 뷰와 그 보조 뷰 포함), 다시 만들지 못한 뷰는 로그에 남깁니다. 다시 로드할 때 같은 이름의 테이블을 읽는 다른 스키마의 뷰를 더 이상 삭제하고 다시 만들지 않습니다.
- **`interval`이나 `text`로 재매핑한 MySQL `TIME`을 CDC sink가 쓰는 대로 씁니다**(`[-]HH:MM:SS[.f]`, 시간 상한 없음). 그래서 도구가 기간 값에 권하는 재매핑이 Validation을 통과하고, 정확히 `24:00:00`인 값은 테이블을 실패시키는 대신 `time` 컬럼에 기록됩니다.
- **다른 실행 때문에 Full Load 기록이 밀려나지 않습니다.** 모든 Evaluation·Validation 실행이 로드처럼 저장되어, 앱이 재시작 후에도 보관하는 완료 작업 100개에 포함됐습니다. 그래서 그런 실행이 쌓이면 Full Load 기록과 Start CDC에 필요한 시작점이 밀려났습니다. 이제 그런 실행은 저장하지 않습니다.
- **Data Migration 단계가 새로 고칠 때마다 스키마 전체를 변환하지 않습니다.** 외래 키 카드가 1.5초 간격의 Full Load 폴링마다 모든 테이블을 변환해 키를 셌습니다(테이블 1,000개에서 약 2.9초). 이제 그 개수는 스키마, 선택, 외래 키 옵션 또는 편집이 바뀔 때까지 유지됩니다.

### CDC

- **Sink 플러그인 v54**(받으려면 Delete CDC infrastructure 후 Deploy CDC infrastructure를 실행하세요. 업그레이드 참고를 보세요). 0.1.568–0.1.570의 sink(v53)는:
  - 첫 PostgreSQL `timestamptz` `infinity`에서 태스크를 멈춰 그 태스크가 맡은 모든 테이블이 멈췄고, `timestamp` `+infinity`를 294247년으로 저장했으며, `-infinity`와 `date` infinity는 dead-letter했습니다. 이제 스트리밍한 행이든 스냅샷 행이든 Full Load처럼 Aurora DSQL 자신의 `infinity` / `-infinity`로 쓰며, sink가 변환할 수 없는 값은 태스크를 멈추는 대신 컬럼을 밝히며 그 행만 dead-letter합니다.
  - 1582-10-15 이전의 MySQL `DATETIME`이나 PostgreSQL `timestamp` / `timestamptz`를 며칠 어긋나게, 1582-10-05~1582-10-14의 날짜를 열흘 뒤로, dead letter 없이 썼습니다(키 컬럼에서는 update가 두 번째 행을 추가했습니다). 이제 워커의 시간대와 관계없이 타임스탬프는 UTC 기준 역산(proleptic) 그레고리력으로, 날짜는 날짜로 바인딩하므로 정확히 저장됩니다.
  - Schema Conversion에서 `text`나 `varchar`로 재매핑한 모든 MySQL `DATE`나 PostgreSQL `date`를 시간대 접미사를 붙여 썼습니다(`2024-01-01 +00`). 이제 Full Load처럼 `2024-01-01`로 쓰며, `text`로 재매핑한 `DATE` 키의 delete는 아무 행에도 맞지 않고 지나가는 대신 dead-letter됩니다(`42883`).
  - 큰 JSON 값에서 커밋을 멈출 수 있었습니다: JSON 값(MySQL `JSON`, PostgreSQL `json` / `jsonb`, `jsonb`로 쓰는 배열)을 몇 바이트로 셌기 때문에, 각 100 KiB인 문서 약 140개를 한 번에 가져오면 Aurora DSQL의 10 MiB 메시지 한도를 넘는 문장 하나가 되어 영원히 재시도되고 dead-letter되지 않았으며, 더 작은 문서도 3,000행 청크를 10 MiB 트랜잭션 한도 너머로 밀어낼 수 있었고(`54000`), 그러면 그 청크를 트랜잭션당 한 행씩 다시 실행했습니다. 이제 JSON 값은 실제 크기만큼 sink의 트랜잭션당 8 MiB 바이트 예산에 계산됩니다.
  - Aurora DSQL이 연결 열기를 거부하는 동안(`28xxx`, `53300`, `53400`: IAM 토큰, 너무 많은 연결, 연결 속도) 모든 행을 dead-letter했고, IAM 토큰에 서명할 수 없으면(`08001`) 태스크를 멈췄습니다. 이제 둘 다 새로 서명한 토큰으로 재시도하며, CDC 단계의 정체 알림이 앞의 세 가지를 밝힙니다.
  - PostgreSQL `point`를 `(x,y)` 텍스트 대신 바이트로 썼고, 2의 거듭제곱인 float 배열 원소를 Full Load와 다른 자릿수로 썼습니다. 하루 범위를 벗어난 MySQL `TIME`을 컬럼 타입이 바뀐 것처럼 dead-letter했고, 이 버전의 Schema Conversion이 `bigint` identity로 만드는 `numeric` 키의 delete마다 테이블 전체를 스캔했습니다. 이제 `point`와 그런 원소는 Full Load처럼 쓰고, 하루 범위를 벗어난 `TIME`은 interval로 바인딩하며(`interval`로 재매핑한 컬럼은 이를 저장하고, `time` 컬럼은 이름을 밝히며 거부합니다), 그런 키는 정수로 바인딩하므로 delete를 기본 키가 처리합니다.
- **MySQL의 0–99년이 그대로 유지됩니다**(CDC 스택 템플릿이 `enable.time.adjuster`를 `false`로 설정하며, 다음 Start CDC가 이를 적용합니다).
- **문서화: PostgreSQL 스냅샷은 어떤 sink 플러그인으로든 일부 오래된 날짜를 어긋나게 합니다.** Debezium 스냅샷이 복사하는 행(모든 CDC only Start, 재스냅샷, Manual 시작점)은 JDBC로 읽히므로, 1582-10-05~1582-10-14의 `date`나 `timestamp`는 열흘 뒤의 값으로 저장되고, BC 값은 기원전(BC) 표시를 잃으며, 1582-10-15 이전의 `timestamptz`는 며칠 어긋나게 저장됩니다. 그런 테이블은 Full load + CDC로 마이그레이션하고(그 슬롯 핸드오프는 스냅샷을 하지 않습니다) CHECKSUM으로 검증하세요.
- **문서화: CDC는 PostgreSQL 17+의 `interval` `infinity`를 0 interval로 옮깁니다**(`00:00:00`). dead letter는 없고, Full Load는 그 행을 격리합니다. CHECKSUM으로만 드러납니다(매뉴얼은 그런 값이 절대 바뀌지 않는다고 했습니다). CDC를 시작하기 전에 무한 interval을 재모델링하세요(예: 유한 sentinel 값).
- **CloudFormation에 넣기에 너무 긴 테이블 목록을 먼저 잡아냅니다.** **Deploy CDC infrastructure**와 **Start CDC**는 테이블별 목록이 4,096바이트 파라미터 하나에 들어가지 않는 캡처를 업로드나 스택 호출 전에 거부합니다(예전에는 맨 `ValidationError`와 함께 늦게 실패했고, Full load + CDC에서는 로드가 다 끝난 뒤일 수도 있었습니다). Deploy는 파티션 계획을 Full Load가 기록한 행 추정치로, 그것이 없으면 클릭할 때 AWS 호출 전에 읽는 소스 자체의 추정치로 판단하며, 그 전까지 배포 양식은 *Possibly too many tables for one CDC pipeline*이라고 경고합니다. Start CDC는 자신이 보내는 두 목록을 판단하고, Full load + CDC 로드 전에는 Full Load 단계가 경고하며 로드한 뒤 체크 해제하는 경로를 안내합니다([6장 §6.2](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)).
- **생성 컬럼:** CDC는 적용된 DDL이 `GENERATED`로 만드는 모든 컬럼을 캡처·제외 미리보기·배포된 스택 검사에 같은 규칙 하나로 빼고(예전에는 Schema Conversion에서 `GENERATED`로 만든 컬럼이 캡처되어 그 테이블의 모든 변경이 `428C9`로 dead-letter됐습니다), 일반 컬럼으로 되돌려 편집한 컬럼은 캡처합니다. 그 컬럼들이 Aurora DSQL 테이블이 계산하는 컬럼과 다르면 Start CDC가 컬럼을 밝히며 거부하고, 생성 컬럼에 대한 쓰기 거부(`428C9`)는 `ALTER COLUMN … DROP EXPRESSION` 복구가 딸린 별도의 드리프트 종류입니다.
- **CDC가 나를 수 없는 PostgreSQL 컬럼:** `box`, `circle`, `line`, `lseg`, `path`, `polygon`, `tsquery`(스칼라와 배열)도 NULL로 도착하므로 이름을 밝힙니다. CDC가 빼는 DEFAULT 없는 `NOT NULL` 컬럼은 거부되는 것으로 보고하며(모든 insert와 update에 `23502`), 적용 전에 그 `NOT NULL`을 제거하는 것을 해결 방법으로 안내합니다. 캡처하는 모든 테이블의 소스 커넥터를 멈추는 `NOT NULL` `bit(n)[]` 컬럼이나 그 위의 domain은 *Every column's type can be carried by CDC*의 필수 요건 실패입니다.
- **MySQL: `binlog_row_value_options=PARTIAL_JSON`이면 *Binary log uses ROW format with full row image*가 실패합니다.** 그러면 MySQL이 JSON update를 CDC가 적용할 수 없는 diff로 기록하므로 그런 update가 유실됐습니다(그리고 Validation은 체크섬에서 JSON을 뺍니다). 값을 비운 뒤 소스를 재부팅하거나 애플리케이션의 커넥션 풀을 재활용하세요: 변경 전에 열린 커넥션은 계속 부분 update를 기록합니다.
- **CDC 모니터가 MySQL `BIGINT UNSIGNED`가 키인 테이블의 high-water mark를 보여 줍니다**(Aurora DSQL에서는 `numeric(20,0)`). 예전에는 "–"로 표시했습니다.

### Validation

- **복합 기본 키가 있는 테이블을 페이지 단위로 세고 체크섬합니다.** 예전에는 쪽마다 테이블 전체를 읽는 한 문장으로 읽었고, 큰 테이블에서는 그 문장이 Aurora DSQL의 300초 트랜잭션 한도를 넘겨 비교할 수 없었습니다. 이제 각 쪽이 자기 키 순서로 자기 행을 읽으며(Aurora DSQL에서는 문장당 최대 5,000행) 합계를 비교합니다. Aurora DSQL은 행 값 비교를 키의 첫 행부터 읽는 필터로만 처리하므로, Aurora DSQL에서는 각 페이지가 키 접두사마다 기본 키의 범위 하나씩을 읽으며(`k0 = … AND k1 > …`, 이어서 `k0 > …`), CHECKSUM 모드에서는 페이지로 나눈 한 번의 읽기가 행 수와 체크섬을 함께 냅니다([§5.1](docs/manual/ko/05-validation.md#51-비교-대상)).
- **Aurora DSQL은 테이블마다 읽은, 실제로 가진 기본 키로 페이지를 넘기므로**, Schema Conversion에서 재키잉한 테이블은 새 키로 셉니다. 타깃이 고유하게 유지하지 않는 키로 페이지를 넘기면 페이지 경계에서 중복 행을 건너뛰고 false MATCH를 보고할 수 있었습니다.
- **잘못 페이지를 넘기던 키를 정확히 넘깁니다:** 단일 컬럼 MySQL `ENUM`·`SET` 키(체크섬이 테이블의 일부만 읽었습니다), 단일 컬럼 `FLOAT` / `real` 키(각 페이지의 마지막 키가 반올림되어 돌아와 다음 페이지가 그 행을 다시 읽었습니다: 같은 데이터에서 false MISMATCH가 나거나, 같은 수의 행이 빠져 있으면 false ROW_COUNT MATCH), MySQL `TIME`·`BIT` 키(단일 컬럼 `TIME` 키의 체크섬은 끝나지 않았고, 단일 컬럼 `BIT` 키는 false MISMATCH를 냈습니다). 이제 Aurora DSQL과 PostgreSQL 소스에서는 페이지의 마지막 키를 텍스트로 돌려받아 컬럼 자신의 타입으로 다시 읽고, MySQL 커서는 MySQL이 비교하는 대로 바인딩합니다.
- **페이지가 한정된 시간 안에 fail closed합니다.** 소스의 `COUNT(*)`를 페이지보다 먼저 읽고, 그보다 많은 행을 읽거나, 다른 행 수로 끝나거나, 커서를 넘어서지 못하는 페이지는 즉시 멈춥니다: 그러면 PostgreSQL 소스의 테이블은 일치가 아니라 오류가 되고, MySQL 소스의 체크섬은 정확한 한 문장으로 대신 읽습니다(로그에 이유가 남습니다). 단정밀도 `FLOAT`, 내림차순 또는 접두사 부분이 있는 MySQL 키는 한 문장으로 체크섬하며, 이 문장은 도는 동안 진행 상황을 알리지 않습니다.
- **고아 검사를 외래 키마다 실행합니다.** 부모 테이블이 Aurora DSQL에 없는 키는 검사하지 않은 것으로 보고하며 판정을 바꾸지 않습니다. 그 밖의 실패는 그 테이블만 일치하지 않은 것으로 표시하고 실패한 키를 모두 밝히며, 실행은 계속됩니다(예전에는 첫 실패가 리포트 없이 실행 전체를 끝냈습니다). 비교는 일치했지만 고아 검사를 실행하지 못한 테이블은 *orphan check could not run*으로 표시되고, How to recover는 그 테이블에 채울(backfill) 것을 제시하지 않습니다.
- **Stop과 끊긴 세션:** Stop은 한 페이지 안에 적용됩니다(예전에는 테이블이 끝나기를 기다렸습니다). 서버가 끝낸 세션(`57P01`–`57P03`)은 다시 연결해 그 문장을 다시 실행합니다. Aurora DSQL 문장 한도(`54000`, `53200`)는 스캔을 두 번째로 실행하는 대신(300초 대기 두 번) 즉시 보고합니다. 300초 한도에 걸린 기본 키 없는 테이블에는 힌트를 보여 줍니다.
- **MySQL `TIME`을 정확히 비교합니다.** `TIME`은 `TIME_FORMAT`으로 렌더링하고(`DATE_FORMAT`은 `24:00:00`을 다음 날의 `00:00:00`으로 바꿨습니다), `interval`이나 `text`로 재매핑한 `TIME`은 양쪽에서 부호 있는 마이크로초로 비교합니다.
- **PostgreSQL: 한 테이블의 읽기 실패가 더 이상 그 뒤의 테이블을 실패시키지 않습니다.** 각 테이블을 자기 savepoint 안에서 읽고(예전에는 이후의 모든 테이블이 `25P02`로 실패했습니다), 연결이 끊기면 남은 각 테이블이 자기 오류로 실패합니다.

### Cut over

- **외래 키를 먼저 추가하고 나중에 검증합니다.** 이 패스는 각 `ADD CONSTRAINT … NOT VALID` 전에 모든 자식 테이블의 고아 행을 셌는데, 이는 쓰기 동결 안에서 모든 자식 테이블을 스캔하는 일이었습니다(자식 행 15.5M개에 걸친 키 15개가 8~28분 걸렸습니다). 이제 **Apply foreign keys**는 부모의 고유 인덱스가 유효해지면 행을 하나도 읽지 않고 각 키를 `NOT VALID`로 추가하므로, 키가 몇 초 안에 자리를 잡고 키를 깨뜨릴 모든 신규 쓰기를 거부합니다. 그다음 키마다 `ALTER TABLE ASYNC … VALIDATE CONSTRAINT`를 제출합니다. 판정은 Aurora DSQL의 것이며(`sys.jobs`의 작업과 `pg_constraint.convalidated`), 세션과 함께 보관되고 백그라운드에서 다시 읽으므로, 화면을 다시 렌더링하거나 Validation을 다시 실행하거나 앱을 재시작해도 유지됩니다([§10.3](docs/manual/ko/10-conclusion.md#103-cut-over-애플리케이션을-dsql로-전환)).
- **검증에 실패한 키는 `NOT VALID`로 자리에 남고,** 화면은 Aurora DSQL의 상세 정보(인용한 키 값은 빼고), 키를 깨는 행 수, 그 행을 나열하는 쿼리를 보여 줍니다. Aurora DSQL에서 트랜잭션당 최대 3,000행씩 고친 뒤 **Validate again**을 클릭하세요. 설계상 부모 쪽이 Aurora DSQL에 다 있지 않은 키(제외한 피참조 컬럼, 마이그레이션 밖의 부모나 자식)는 여전히 추가하기 전에 세고, 키를 깨는 행이 있으면 노트와 함께 건너뜁니다. Full load only에서는 Data Migration 단계의 **Apply foreign keys**가 같은 방식으로 동작합니다.
- **I've cut over to DSQL이 기다리는 것.** **Apply foreign keys**가 추가하는 키가 정확히 자리를 잡기를 기다리고, CDC가 있는 MySQL 소스라면 CDC가 고아를 남길 수 있는 키가 검증되기를 기다립니다: `ON DELETE`나 `ON UPDATE`가 `CASCADE`, `SET NULL`, `SET DEFAULT`인 키(InnoDB는 이를 binary log에 쓰지 않고 적용합니다), 또는 MySQL이 더 느슨하게 맞추는 텍스트 컬럼의 키(대소문자를 구분하지 않는 collation, 또는 `VARCHAR`의 `utf8mb4_bin` 같은 PAD SPACE collation)입니다. 두 보류에는 각자의 선택지(**Cut over without enforced foreign keys**와 **Cut over without this check**)가 있으며, 하나를 풀어도 다른 하나는 풀리지 않습니다. 마지막 Validation 이후에 읽은 키 상태만 믿으며, CDC 시작, 다시 로드, Start CDC의 **Remove foreign keys**는 마지막 적용을 지우므로 최종 드레인 뒤에 키를 다시 적용하세요.
- **키 이름을 Aurora DSQL이 저장하는 대로 씁니다.** 따옴표 없는 제약 이름은 소문자로 읽고(`FK_Orders_Cust`는 `fk_orders_cust`), 이름 없이 추가한 키는 PostgreSQL이 붙이는 이름(`orders_cid_fkey`)을 받으므로, 다시 적용하면 두 번째 사본을 추가하는 대신 그 키를 찾습니다.
- **고아 행 세기를 페이지 단위로 재개합니다.** 이제 추가하기 전에 세는 키에 대해, 또는 실패한 검증을 설명하기 위해 실행되며, 끊긴 연결, 충돌(`40001`), 끝난 세션, Aurora DSQL의 60분 연결 한도가 중단시킨 페이지만 다시 실행합니다. 예전에는 큰 자식 테이블(약 25–33M행 초과)에서 몇 시간 뒤에 실패했으며, 이제 복합 키 자식 테이블도 페이지로 나눠 셉니다. cut over 때 키별 줄은 Validation 아래에 기록됩니다.
- **identity 동기화가 마이그레이션한 모든 identity 테이블에 닿습니다.** **Sync identity sequences**와 최종 Validation은 마지막 Validation이 비교한 테이블만 전진시켰으므로, 그 실행에서 빠진 테이블(**Objects to validate**에서 칩을 끈 테이블)은 CDC가 전달한 id보다 낮은 시퀀스를 유지했고, 애플리케이션의 첫 insert가 `23505`로 실패했습니다. 동기화가 닿지 못한 마이그레이션 identity 테이블은 *Identity sequences not synced — do not cut over yet*에 이름이 표시되며 완료로 표시되지 않고, 동기화한 테이블 하나하나가 진행으로 계산되므로 많은 테이블의 동기화가 더 이상 15분 무진행 한도로 끝나지 않습니다.
- **identity 시퀀스가 뒤로 가거나 소스의 카운터 아래로 가지 않습니다.** 모든 동기화(로드 후, Validation 중, cut over 때)는 로드된 행과 소스 자신의 다음 값(MySQL의 `AUTO_INCREMENT`, PostgreSQL 키의 시퀀스)을 모두 넘어서 재시작하며, identity가 이미 있는 위치나 그 아래에서는 절대 재시작하지 않으므로, 소스나 Aurora DSQL이 이미 발급한 id는 그 뒤 삭제된 행의 것이라도 다시 발급되지 않습니다. 타깃에서 identity가 아닌 키는 별도의 알림(*No identity on the target*)을 받고, 활동 로그의 감사 줄은 실패 수와 identity가 없는 키 수를 셉니다.
- **PostgreSQL 독립 시퀀스가 런북에 들어갑니다.** 애플리케이션을 전환하기 전에, Cut over 단계가 어떤 컬럼도 소유하지 않는 각 시퀀스를 *Before you repoint: move standalone sequences past the source* 아래에 소스에서 실행할 읽기와 Aurora DSQL에서 실행할 `setval` 문장과 함께 나열합니다. 승인 줄은 직접 처리하도록 남겨진 시퀀스 수를 셉니다.

### AI 어시스턴트

- **응답이 예고한 조회가 아니라 답으로 끝납니다.** 이제 Bedrock에서 턴의 각 단계는 조회이거나, 답변 도구(answer tool)로 전달되는 답 자체이므로, 턴이 뒤에 아무것도 없는 평문 "let me check …"에서 멈출 수 없습니다. 그런 응답을 다시 묻고 때로는 완전한 답을 버리던 문구 기반 추측은 없어졌습니다. 도구 선택(tool choice)을 무시하는 모델이나 프록시의 응답은 예전처럼 평문으로 보여 줍니다.
- **길거나 중단된 응답:**
  - 한 턴에 담기에 너무 긴 응답은 더 짧게 한 번 더 요청하거나, 턴이 *The reply was longer than the assistant can write in one turn. Ask for one part at a time.* 메시지로 끝납니다.
  - 조회와 함께 쓴 답은 그 뒤의 조회가 실패해도 노트와 함께 유지되고 표시됩니다.
  - 마지막 조회 결과와 함께, 모델에게 가진 정보로 답하라고(그리고 나머지는 Evaluation 내보내기를 가리키라고) 지시합니다.
  - 마지막 코드 블록 안에서 잘린 응답은 **Use as target DDL**도 **Test rewrite on target**도 제시하지 않습니다. 예전에는 두 버튼이 그 앞의 블록(흔히 현재 DDL이나 재작성 전의 쿼리)을 가져갔습니다.
- **응답이 질문한 채팅에 머뭅니다.** 응답이 스트리밍되는 동안 다른 객체의 채팅을 열어도 답이 그쪽으로 옮겨 가지 않고, 그사이에 한 질문(채팅의 첫 질문이나 **What's next?**)은 대기열에 들어가 한 번만 질문되며, 브라우저 탭마다 자기 대화 창을 유지하고, Query Converter의 각 쿼리와 Schema Conversion의 각 노트가 자기 채팅을 엽니다.
- **어시스턴트가 받는 정보가 최신이며 행 값을 담지 않습니다.** Aurora DSQL에 관한 사실을 바로잡았습니다(테이블은 기본 키 없이도 만들 수 있지만 도구에는 기본 키가 필요함, 생성 키는 기본적으로 캐시된 identity가 됨, 부분 인덱스와 식 인덱스가 동작함, `json`·`jsonb`·`interval`·`timetz`·`bytea`는 인덱싱할 수 없음, `numeric` 정밀도는 1000까지). Bedrock에 보내는 dead letter 샘플과 메시지에서는 키, 문장, PostgreSQL이 메시지에 되풀이한 값이 빠집니다. 도구 결과는 최대 12,000자까지이며 잘리면 TRUNCATED라고 알리고(예전에는 JSON 중간인 4,000자에서 잘렸습니다), 객체 목록은 정확한 개수와 함께 페이지로 나뉘며, 어시스턴트가 읽는 변환된 DDL은 새로 만든 기본 변환이 아니라 Schema Conversion이 적용하는 것(편집, 인덱스 이름 변경, 외래 키 옵션)입니다.
- **Use as target DDL이 응답에서 이 객체의 DDL을 채택해 현재 타깃 DDL에 병합합니다.** 예전에는 쿼리만 찾았으므로 DDL이 담긴 응답에는 버튼이 없었고, 검증용 `SELECT`가 테이블의 DDL로 저장될 수 있었습니다. 이제 이 테이블이나 뷰를 만드는 마지막 SQL 블록을 가져와 그중 이 객체의 문장(CREATE, 인덱스, 외래 키)만 골라, 편집본이나 생성된 스크립트의 대응하는 문장을 바꾸고 나머지는 유지하며(고친 CREATE TABLE만 담긴 응답이 더 이상 인덱스와 외래 키를 버리지 않습니다), 알림은 무엇을 유지했고 무엇을 가져오지 않았는지 알려 줍니다. 버튼은 클릭이 성공할 수 있을 때, 그리고 적용 경로가 만드는 객체에만 제시되고, CREATE는 PostgreSQL이 해석하는 대로 객체 이름을 써야 하며, 같은 응답을 두 번 채택해도 아무것도 바뀌지 않습니다.
- **복구 안내가 Full Load 단계가 허용하는 것을 따릅니다:** CDC가 스트리밍하거나 CDC 작업이 실행되는 동안에는 재시도나 다시 로드를 제시하지 않습니다(Stop CDC, 재시도나 다시 로드, 그다음 다시 Start CDC).
- **비활성화된 AI 아이콘이 이유를 알려 줍니다:** AI Assist가 꺼져 있거나, Bedrock이 접근을 거부했습니다(예전에는 AI Assist가 켜져 있어도 *Enable AI Assist*라고 했습니다).

### 배포와 문서

- **앱 스택 템플릿의 레이블과 주석:** `BedrockModelArns`와 `BedrockModelId`의 콘솔 레이블이 `BedrockModelArns`로 좁히지 않는 한 IAM 범위는 모든 Anthropic 모델이라고 알려 주며(예전에는 모델 id에서 파생된다고 했습니다), 주석은 더 이상 태스크 교체가 끝나지 않은 기본 키 구간을 다시 실행한다고 말하지 않습니다.
- **배포 가이드의 *Update to a new image version* 명령이 템플릿에 필요한 `CAPABILITY_NAMED_IAM`을 넘깁니다**(문서의 명령은 실패했습니다). 가이드, FAQ, 매뉴얼은 태스크 교체가 유지하는 것(관리형 S3 버킷의 세션 상태와 Full Load 기록)과 유지하지 않는 것(자격 증명, 실행 중인 작업)을 알려 줍니다. AI assist가 모든 `anthropic.` 모델에 `bedrock:InvokeModel`과 `bedrock:InvokeModelWithResponseStream`을 부여한다고 문서화했습니다.
- **배포된 앱에서 세션 저장이 더 이상 페이지를 멈추지 않습니다.** S3 세션 저장소가 모든 화면 이동과 AI 턴마다 UI의 이벤트 루프에서 저장하며 업로드를 하나하나 기다렸습니다. 이제 저장은 백그라운드 writer 하나로 가고(세션마다 가장 최신 것이 이김) 앱이 멈출 때 flush되며, 시간이 초과된 flush는 쓰지 못한 세션을 밝힙니다.
- **매뉴얼 정정:** `numeric` 정밀도는 1000까지입니다(38이라고 했습니다). Aurora DSQL에 대응 타입이 없는 PostgreSQL 타입은 경고와 함께 대체 타입을 받습니다(절대 받지 않는다고 했습니다). 파티션 테이블은 Schema Conversion이 처리하는 권장사항입니다(MANUAL이라고 했습니다). Full Load의 재개 단위는 테이블이므로, 중단된 테이블은 처음부터 다시 로드합니다.

### 알려진 문제

- **나누어 읽은 MySQL 테이블이 CHECKSUM이 빼는 컬럼에서 아직 다른데도, CHECKSUM 일치가 그 테이블에 대한 거부를 끝낼 수 있습니다**(`FLOAT`, `DOUBLE`, `JSON` 컬럼). 그런 테이블은 CDC의 재생에서 빼기 전에(Full load only, 또는 더 나중의 시작점) 리더 하나로 다시 로드하세요.

### 업그레이드 참고

- **앱 스택: 이미지만 업데이트하면 됩니다.** 0.1.570 이후 `deploy/cloudformation.yaml`은 콘솔 레이블과 주석만 바뀌었으므로, 스택의 `ContainerImageUri`를 업데이트하고 템플릿은 그대로 두세요. IAM 변경은 없습니다. 실행 중인 작업은 먼저 끝내거나 멈추세요: 태스크 교체가 작업을 끝내고(그 뒤 **Retry unfinished tables**가 중단된 테이블을 처음부터 다시 로드합니다), Connect에서 소스와 타깃 연결을 다시 테스트해야 하며, 이제 Evaluation도 그 테스트를 기다립니다.
- **CDC 인프라: sink 플러그인 v54에는 Delete CDC infrastructure 후 Deploy CDC infrastructure가 필요합니다.** Start CDC는 플러그인을 절대 다시 등록하지 않으므로, 0.1.568–0.1.570이 배포한 CDC 스택은 v53 sink를 유지하고(더 오래된 스택은 자신의 sink를 유지합니다), 이제 CDC 단계가 이를 알려 줍니다(*This CDC infrastructure runs an older sink plugin*). 스택을 다시 배포할 때까지 그 sink는 위 CDC 절의 v54 목록이 밝히는 모든 결함을 그대로 가집니다: 그중에서도 PostgreSQL `timestamptz` `infinity`에서 태스크를 멈추고, 1582-10-15 이전의 타임스탬프, 그레고리력 개력으로 건너뛴 열흘 안의 날짜, 재매핑한 `DATE`를 dead letter 없이 잘못 쓰며, 큰 JSON 값에서 영영 커밋을 멈출 수 있고, Aurora DSQL이 연결을 거부하는 동안 모든 행을 dead-letter합니다.
- **CDC 스택 템플릿도 바뀌었지만 재배포는 필요 없습니다:** 이제 MySQL 소스 커넥터가 `DATETIME`이나 `DATE`의 0–99년을 그대로 유지합니다(Debezium이 이를 2000–2069년 또는 1970–1999년으로 읽어 `0001-01-01`이 `2001-01-01`로 도착했습니다). Start CDC가 번들 템플릿을 보내므로 다음 Start CDC가 이를 적용합니다. 스트리밍 중인 스택은 멈췄다가 다시 시작할 때까지 이전 설정을 유지합니다.
- **CDC 인프라를 삭제하면 잃는 것.** 스트림 위치와 CDC 토픽, PostgreSQL에서는 복제 슬롯과 publication도 사라지므로, 새 스택의 CDC에는 다시 시작점이 필요합니다: Re-run Full Load에서 **Drop & reload**를 선택한 뒤 Start CDC 하세요. MySQL에서는 그 대신, 소스가 binary log를 아직 갖고 있는 동안 새 스택의 Start CDC가 Full Load의 시작점부터 binary log를 다시 읽을 수 있습니다(그 뒤의 모든 변경을 재생합니다. 두 경로 모두 v0.1.568의 업그레이드 참고에 자세히 나와 있습니다).
- **이전 버전이 로드·스트리밍·검증한 테이블을 다시 확인하세요.** 다음 각 테이블을 CHECKSUM 모드(Fast sweep 끔)로 다시 검증하고, 일치하지 않는 테이블은 다시 로드(**Drop & reload**)하세요:
  - 이전 sink가 위 CDC 절의 v54 목록에 나온 값을 쓴 테이블, 또는 CDC가 0–99년의 MySQL `DATETIME`이나 `DATE`를 쓴 테이블(그런 테이블도 ROW_COUNT는 여전히 일치합니다): CDC가 v54 sink와 새 템플릿으로 실행된 뒤에 확인하세요.
  - MySQL `ENUM`이나 `SET` 기본 키 컬럼이 있는 테이블: Full Load가 모든 재시도와 다시 로드에서 똑같이, 페이지 경계의 행을 오류 없이 건너뛰었습니다(`(status ENUM, id)`가 30,000행 중 10,000행을 읽었습니다).
  - 정책이 걸러 내는 사용자로 로드한, 행 수준 보안이 있는 PostgreSQL 테이블: 그 사용자가 볼 수 있던 행만 담고 있으며, Validation도 같은 부분집합을 비교했습니다(아래에서 설명하듯 정책이 적용되지 않는 사용자로 검증하세요).
  - 단일 컬럼 MySQL `FLOAT`(또는 PostgreSQL `real`) 키가 있는 테이블: false ROW_COUNT MATCH가 났을 수 있습니다.
  - 기본 키에 뒤에 다른 키 컬럼이 오는 `real` 컬럼이 있는 PostgreSQL 테이블: Full Load가 오류 없이 페이지 경계에서 행을 건너뛰었을 수 있습니다.
  - Schema Conversion에서 재키잉한 테이블(**Composite key**, 편집한 키): 타깃에 중복 행이 있는데도 이전 Validation이 일치로 판정했을 수 있습니다.
  - Full load only가 쓰기 중인 `READ-COMMITTED` MySQL 소스에서 로드한 테이블: 키가 바뀐 행이 행 수는 같은 채로 두 번 복사되거나 아예 복사되지 않았을 수 있습니다.
- **주의가 필요한 동작 변경:**
  - **MySQL `AUTO_INCREMENT` 키가 기본적으로 identity 컬럼이 됩니다.** `bigint`가 담을 수 있는 단일 컬럼 정수 키는 `bigint GENERATED BY DEFAULT AS IDENTITY (CACHE 65536)`(**Server-generated (IDENTITY)**)으로 만들어지므로, 키를 생략하는 insert가 cut over 후에도 계속 동작합니다. 예전에는 아무것도 채우지 않는 일반 정수로 남았습니다. 이전 형태를 유지하려면 그 테이블에 **Keep source PK**를 선택하세요(`AUTO_INCREMENT`와 다른 점은 위 Schema Conversion 항목에 나열되어 있습니다). 이전 버전이 일반 정수로 적용한 테이블은 다시 만들 때까지 그대로이며, Validation과 Cut over가 그 테이블을 밝힙니다(*No identity on the target*). 이제 Schema Conversion은 그 테이블을 identity로 보여 주므로, **Replace**나 Full Load의 **Drop & reload**가 identity로 만듭니다: 애플리케이션이 id를 직접 지정한다면 그런 테이블에 먼저 **Keep source PK**를 선택하세요.
  - **모든 MySQL 소스 세션이 서버의 `transaction_isolation`과 관계없이 `REPEATABLE READ`로 읽습니다**(이유는 위 Full Load 절에 있습니다). `READ-COMMITTED` 소스에서도 이제 Full Load가 읽거나 Validation이 비교하는 각 테이블이 끝날 때까지 InnoDB read view 하나를 붙잡으므로(`REPEATABLE READ` 소스와 같음), 쓰기가 많은 소스에서는 큰 테이블을 읽는 동안 History List Length가 늘어납니다. 이 설정은 세션 단위이며 권한이 필요 없습니다.
  - **Cut over가 외래 키를 먼저 추가하고 검증은 Aurora DSQL에 맡깁니다**(위 Cut over 절). **Apply foreign keys**는 먼저 모든 자식 테이블의 고아 행을 세는 대신 각 키를 몇 초 안에 `NOT VALID`로 추가한 뒤, 로드된 행의 검증을 Aurora DSQL에 맡깁니다. 검증에 실패한 키는 자리에 남습니다. **I've cut over to DSQL**은 키의 검증이 아니라 키가 자리를 잡기를 기다립니다. 다만 MySQL CDC 스트림이 고아를 남길 수 있는 키는 검증될 때까지(또는 **Cut over without this check**를 선택할 때까지) 기다립니다. 이전 버전이 추가한 키는 Aurora DSQL의 카탈로그에서 읽습니다: 검증된 키는 검증된 것으로 표시되고, 그 밖의 키는 **Validate again**을 제시합니다.
  - **라이브 CDC 스트림 옆에서는 로드를 실행하지 않습니다.** CDC가 스트리밍하는 동안 **Retry unfinished tables**, **Reload specific tables**, 테이블의 **Reload**는 비활성화되며(Stop CDC, 다시 로드, 그다음 다시 Start CDC), Start CDC, Stop CDC, Delete CDC infrastructure가 실행되는 동안 모든 Full Load 동작이 기다리고, Full Load가 실행되는 동안 Start CDC가 기다립니다(위 Full Load 절).
  - **CDC가 CloudFormation에 넣기에 너무 큰 캡처를, 무엇이든 업로드하기 전에 거부합니다.** CDC 스택이 받는 테이블별 목록은 각각 최대 4,096바이트인 파라미터 하나이며 일반적인 이름이면 약 80–160개 테이블에 해당하고, **Deploy CDC infrastructure**와 **Start CDC**는 그보다 큰 캡처를 거부합니다(위 CDC 절). Full Load는 보류되지 않습니다: 단계가 경고하며, 모든 테이블을 로드한 뒤 CDC가 시작되기 전에 CDC에 필요 없는 테이블을 체크 해제할 수 있습니다.
  - **이미 테이블이 그랬듯이 뷰도 따옴표로 감싼 이름으로 만듭니다**. 그래서 대소문자가 섞인 뷰 이름이 Aurora DSQL에서 대소문자를 유지하며(예전에는 `V_Orders`가 `v_orders`로 접혔습니다), 애플리케이션 SQL은 그 이름을 따옴표로 감싸야 합니다. 같은 스키마의 다른 relation이 가진 이름의 인덱스(예: 여러 테이블에 있는 `user_id`라는 인덱스)는 `<table>_<index>`로 만들어집니다. 이전 버전이 예전 이름으로 만든 것은 객체를 다시 만들 때까지 그대로이고, 이전 버전이 뷰에 쓴 본문도 마찬가지입니다: Skip 적용은 예전 이름을 노트로 알리고, **Replace**나 뷰가 읽는 테이블의 Full Load **Drop & reload**는 예전 사본을 삭제하고 이 버전의 변환으로 객체를 만듭니다(뷰는 따옴표로 감싼 이름으로). 교체하거나 다시 로드하기 전에 애플리케이션 SQL에서 대소문자가 섞인 뷰 이름을 따옴표로 감싸세요.
  - **PostgreSQL: 행 수준 보안이 더 이상 도구의 읽기를 걸러 내지 않습니다.** 모든 소스 세션이 `row_security = off`를 설정하므로, 정책이 소스 사용자에게서 행을 숨기는 테이블은 이제 그 사용자가 볼 수 있는 행만 복사·검증하는 대신 Full Load와 Validation에서 실패하며(`42501`, 힌트 포함), 새 필수 사전 점검 *Source user reads every row (row-level security)* 항목이 이를 먼저 밝힙니다. 정책이 적용되지 않는 사용자(`BYPASSRLS`, 슈퍼유저, 또는 행 수준 보안을 강제하지 않는 테이블의 소유자)를 쓰세요.
  - **MySQL에서 *Reader shards per large table*(기본값 1, 꺼짐)과 *Tables in parallel*이 모두 1보다 클 때:** 이제 Full load + CDC 실행은 큰 테이블을 병렬 기본 키 구간으로, 구간마다 자신의 스냅샷에서 읽고, 그 사이에 바뀐 행을 바로잡는 일은 Full Load의 시작점부터의 CDC에 맡깁니다(위 Full Load 절). 그런 테이블을 리더 하나로 다시 로드할 때까지 체크 해제, Full load only로 전환, 더 나중의 시작점에서 CDC 시작은 거부됩니다(뒤의 두 거부는 Fast sweep을 끈 CHECKSUM Validation이 그 테이블의 일치를 확인해도 끝납니다. 알려진 문제 참조). Full load only는 여전히 모든 MySQL 테이블을 리더 하나로 읽습니다.
- **더 엄격한 판정과 새 보류를 예상하세요:**
  - Evaluation 점수가 더 이상 blocker를 평균에 묻지 않으며(데이터베이스 한도는 *Blocked*, 작업이 필요한 것이 있는 동안은 최대 99), 복원한 리포트도 다시 등급을 매깁니다.
  - 필수 사전 점검이 이제 MySQL `binlog_row_value_options=PARTIAL_JSON`과 PostgreSQL `NOT NULL` `bit(n)[]` 컬럼에서도 실패합니다.
  - Schema Conversion이 캡처에서 빼는 생성 컬럼이 Aurora DSQL 테이블이 계산하는 컬럼과 다르면 Start CDC가 거부합니다.
  - Full Load는 정확히 페이지를 넘길 수 없는 테이블을 행이 빠진 채로 로드하는 대신 해결 방법과 함께 멈춥니다.
- **저장된 세션.** 새로 저장하는 필드는 비어 있으면 빠지므로, 그 필드를 쓰지 않는 세션(또는 Full Load 기록)은 0.1.570에서도 불러올 수 있습니다. 그 필드를 쓰는 세션은 0.1.570에서 불러오지 못하고 새로 시작됩니다: 생성 컬럼이 있는 MySQL 소스의 세션, 연결된 소스와 다른 소스의 Evaluation 리포트가 있는 세션, 이 버전의 **Apply foreign keys**가 자리를 잡게 한 외래 키가 있는 세션, 고아 검사를 실행하지 못했거나 검사하지 않은 키를 남긴 Validation이 있는 세션입니다. 0.1.570은 나누어 읽은 테이블이 있는 Full Load 기록도 건너뛰며, 그와 함께 Start CDC에 필요한 시작점도 건너뜁니다. 그런 마이그레이션 도중에는 이미지를 롤백하지 마세요.

## v0.1.570

### 보안

- **transitive 의존성 `multidict`를 6.9.1로 올려**, v0.1.569 이후 Dependabot이 배포 lockfile에 대해
  제기한 권고를 닫았습니다: `GHSA-54p9-h82j-f925` — medium. `CIMultiDict` / `MultiDict`의 items-view
  합집합과 차집합이 참조를 누수해서, 이 연산을 반복하면 메모리가 늘었습니다.
- **v0.1.569의 `urllib3` 2.8.0은 `GHSA-8988-9cw3-xx77`도 닫습니다** — high, 그 릴리스 뒤에 공개된
  권고입니다: HTTPS 프록시의 TLS 설정이 무시되거나 덮어써질 수 있었습니다. 이 버전도 2.8.0을 유지합니다.
- **이 프로젝트의 실질적 노출은 낮았고, 그래도 패치했습니다.** `multidict`는 `aiohttp`를 통해서만
  들어오고, 도구 자신의 코드는 multidict의 items view를 조합하지 않습니다. 도구는 AWS 호출에 HTTPS
  프록시를 설정하지 않습니다(환경에 설정된 프록시는 botocore가 따릅니다).
- lockfile만 변경 — 1st-party 코드 변경 없음. 싱크 플러그인은 그대로(v53)이므로 CDC 인프라 재배포가
  필요 없습니다. 전체 테스트 통과, 6.9.1에서 UI를 부팅해 웹 스택에 영향이 없음을 확인했습니다.

## v0.1.569

### 보안

- **transitive 의존성 `urllib3`를 2.8.0으로 올려**, Dependabot이 배포 lockfile에 대해 제기한 권고 2건을
  닫았습니다:
  - `GHSA-vxq7-64xx-v4gw` — **high**. `HTTPResponse.stream()`과 `read_chunked()`가 길이 제한이 없는
    chunk-size 줄을 메모리에 쌓아 두었기 때문에, 조작된 chunked 응답을 보내는 서버가 클라이언트의
    메모리를 고갈시킬 수 있었습니다.
  - `GHSA-gh4c-6fx4-qh6g` — medium. Deflate 콘텐츠 인코딩을 쓴 chunked 응답을 스트리밍하면 무한 루프에
    빠질 수 있었습니다.
- **이 프로젝트의 실질적 노출은 낮았고, 그래도 패치했습니다.** `urllib3`는 botocore를 통해 들어오므로
  도구 자신의 아웃바운드 HTTP는 AWS 엔드포인트로만 가며, 두 권고 모두 악의적인 chunked 응답을 보내는
  서버가 있어야 합니다. CDC offset-seeder Lambda는 `urllib3` 코드를 포함하지 않습니다(ZIP에는 패키지
  메타데이터만 있고, 함수는 Lambda 런타임의 사본을 import합니다). 다만 **배포되는 이미지 안의**
  라이브러리에 대한 high 권고는 도달 가능성과 무관하게 패치를 내보낼 값이 있습니다.
- lockfile만 변경 — 1st-party 코드 변경 없음. 싱크 플러그인은 그대로(v53)이므로 CDC 인프라 재배포가
  필요 없습니다. 전체 테스트 통과, 2.8.0에서 UI를 부팅해 웹 스택에 영향이 없음을 확인했습니다.

## v0.1.568

### 수정

- **기본 키 외에 고유 인덱스가 있는 테이블에서 기본 키를 바꾸면, 이제 그 행을 잃는 대신 값을 비우는 변경을 기다립니다**(sink 플러그인 v53). Debezium은 그 UPDATE를 이전 키의 delete와 새 키의 insert로 복제하며, 둘은 서로 다른 파티션으로 갈 수 있습니다: insert가 먼저 오면 Aurora DSQL이 다른 고유 인덱스에서 거부했고(`SQLSTATE 23505`), sink가 그 변경을 dead-letter한 뒤 delete가 행을 지웠습니다. 한 행에서 다른 행으로 넘어가는 고유 값(다른 계정으로 옮긴 이메일 주소)도 같은 거부를 만날 수 있었고, 같은 방식으로 처리합니다. 이제 sink는 그런 변경과 그 파티션의 이후 변경을, 값을 비우는 변경이 적용될 때까지 최대 5분 동안 보류합니다. 그동안 다른 파티션은 계속 흐르고 그 테이블의 Stream lag이 대기를 보여 주며, 대기보다 오래가는 충돌은 예전처럼 인덱스 이름과 함께 dead-letter하고, 그 행은 테이블을 다시 로드할 때까지 빠져 있거나 오래된 값으로 남을 수 있습니다(Cut over는 그 테이블이 CHECKSUM으로 일치할 때까지 보류합니다. [4장 §4.4](docs/manual/ko/04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)).
- **스트리밍한 적 있는 CDC 스택에는 더 이상 새 시작점을 주지 않습니다.** Stop CDC는 sink를 드레인하지 않고 제거하므로, Re-run Full Load(또는 MySQL에서 더 새 Manual 시작점) 뒤에는 그 스택의 sink가 아무 표시 없이 오래된 변경을 더 새로운 행 위에 적용했고, 소스는 그 사이의 변경을 건너뛰었습니다. 이제 CDC 스택이 스트리밍했거나 CloudFormation이 그 Start를 롤백했다면, Full Load 단계(Full load + CDC)는 Delete CDC infrastructure 후 다시 배포할 때까지 Re-run Full Load와 Re-run all tables를 거부하고(그다음 Re-run Full Load에서 Drop & reload 선택, 그다음 Start CDC), MySQL에서는 Start CDC가 스택이 마지막으로 시작한 지점보다 새 시작점을 거부합니다. MySQL에서 CloudFormation이 롤백한 Start는 그 Start 자신의 시작점에서라면 다시 시도할 수 있지만, 그 Start가 어느 시작점에서 시작했는지 도구가 알 수 없으면(예: 앱을 재시작한 뒤 스택의 이벤트에 그 시작점이 보이지 않을 때) Start CDC는 Delete CDC infrastructure 후 다시 배포할 때까지 그 스택에서 모든 시작점을 거부합니다. 그런 스택에서 PostgreSQL의 거부도 재스냅샷(그 스택에서는 Debezium이 건너뜁니다) 대신 같은 경로를 안내하며, Retry unfinished tables와 Reload specific tables는 원래 시작점을 유지하므로 영향을 받지 않습니다([6장](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)).
- **Validation의 How to recover 카드가 더 이상 스트리밍한 적 있는 CDC 스택에서 Full Load를 다시 실행하라고 안내하지 않습니다.** 줄어들지 않는 차이에 대해 카드는 Stop CDC 후 Full Load를 다시 실행하고(기본값 Append) CDC를 다시 시작하라고 했고, 이를 무손실이라고 했습니다. 이제 카드는 마이그레이션 유형과 CDC 스택의 상태에 맞는 단계를 보여 줍니다: 스트리밍한 적 있는(또는 상태를 아직 읽지 않은) 스택이면 먼저 Delete CDC infrastructure 후 다시 배포하고, CDC가 뒤따르면 재실행에서 Drop & reload를 선택합니다.
- **CDC가 보장할 수 없는 무손실 시작이나 재개를 약속하지 않습니다.** Full Load 워터마크에서 시작한 CDC는 그 뒤의 변경만 옮기므로, Append 실행이 남겨 둔 행은 그대로입니다: 타깃에 이미 행이 있던 Full Load 뒤에는 시작점 카드, Start CDC 다이얼로그, Start의 활동 로그 줄이 *Gapless only if this Full Load did not append*라고 알리고 Drop & reload로 다시 실행하는 방법을 안내합니다. Full Load 확인 다이얼로그는 CDC에 새 시작점을 주는 실행에서 더 이상 Append를 권장(recommended)이라고 하지 않습니다(기본값은 그대로 Append입니다). Stop CDC 뒤의 재개는 Stop이 sink를 드레인하지 않으므로, sink가 적용하지 않은 변경을 CDC 토픽이 아직 보존하는 동안(MSK 보존 기간)만 무손실이라고 안내합니다.
- **PostgreSQL 18: 생성 컬럼이 있는 테이블을 REPLICA IDENTITY FULL로 게시하지 않습니다.** 그런 테이블이 publication에 들어가면 PostgreSQL 18은 소스에서 그 테이블의 모든 UPDATE와 DELETE를 실패시키는데, 도구는 거기서도 FULL을 쓸 수 있다고 판단했습니다. 이제 그런 테이블은 게시하기 전에 거부하고 거기서 통하는 해결 방법(DEFERRABLE이 아니고 생성 컬럼이 없는 기본 키와 REPLICA IDENTITY DEFAULT)을 알려 줍니다. 모든 PostgreSQL 버전에서, DEFERRABLE 기본 키는 이제 쓸 수 있는 identity가 없는 이유로 명시합니다(예전에는 기본 키가 없다는 거부처럼 읽혔습니다).
- **PostgreSQL: Full Load는 아무것도 쓰기 전에, 다른 파이프라인이 스트리밍하고 있거나 다른 데이터베이스에 속한 같은 이름의 복제 슬롯을 거부합니다.** 슬롯 이름은 CDC 스택 이름에서 정해지므로, 한 소스 클러스터의 두 마이그레이션이 같은 CDC 스택 이름을 사용하면 슬롯을 공유합니다. 이전 버전은 그런 슬롯을 지우려 했고, 이제 거부 메시지가 해결 방법을 알려 줍니다. 이 데이터베이스에서 사용 중이지 않은 같은 이름의 슬롯은 여전히 이 스택의 이전 슬롯으로 보고 교체하므로, 한 소스 클러스터의 마이그레이션마다 CDC 스택 이름을 따로 주세요. 첫 Start CDC는 더 이상 Full Load의 시작점에 있지 않은 슬롯을 거부합니다(그대로 시작했다면 그 사이의 변경을 건너뛰었습니다). 재사용하는 publication은 이제 슬롯을 만들기 전에 파티션 테이블을 루트 테이블로 게시하도록 설정합니다(예전에는 나중에야 설정해 그 사이 파티션 테이블의 변경이 복제되지 않았습니다).
- **PostgreSQL: 상속(INHERITS) 자식 테이블이 있는 테이블은 이제 자기 행만 마이그레이션하고, CDC는 그 자식 테이블을 게시하지 않습니다.** Full Load가 자식 테이블의 행까지 그 테이블에 복사했고, CDC는 그 행을 갱신하거나 삭제하지 않았습니다. 또 CDC의 publication이 그 테이블을 ONLY 없이 나열해 자식 테이블도 게시했으므로, 쓸 수 있는 REPLICA IDENTITY가 없는 자식 테이블(PostgreSQL은 부모의 기본 키를 물려주지 않습니다)의 UPDATE나 DELETE가 소스에서 실패했습니다. 이제 모든 마이그레이션 유형에서 Full Load, CDC, Validation이 그 테이블 자신의 행만 읽고, publication은 그 테이블을 ONLY로 나열합니다. 각 자식 테이블은 선택하면 별개의 테이블로 마이그레이션되며(사전 점검 경고가 알려 줍니다. 모든 행이 자식 테이블에 있는 부모는 아무 행도 로드하지 않습니다), 그런 테이블을 스냅샷하는 Start CDC는 거부됩니다.
- **소스 스키마 변경이 아닌 dead letter를 스키마 변경으로 보고하지 않습니다.** 고유 충돌(`23505`), 사라진 타깃 테이블(`42P01`), sink가 바인딩할 수 없는 값(`07006`)의 안내는 더 이상 "CDC does not replicate DDL. Apply the matching change to the target schema"로 시작하지 않으며, 고유 충돌 설명은 가능한 원인과 인덱스 이름을 보여 줍니다. 테이블의 마지막 dead letter 이후 시작한 CHECKSUM 비교가 일치하면, CDC 단계는 그런 dead letter(소스 TRUNCATE의 것도)를 열린 오류 대신 *Verified by CHECKSUM*으로 표시합니다.
- **Deploy CDC infrastructure가 업로드한 바로 그 플러그인 파일을 등록합니다.** 파일이 같은 계정·리전에서 배포하는 모든 도구 버전이 함께 쓰는 고정된 이름으로 저장되어, 스택이 등록하기 전에 다른 배포가 파일을 바꿔 놓을 수 있었습니다. 이제 각 파일은 내용에서 정해지는 이름으로 저장되고 한 번의 요청으로 업로드되므로, 업로드가 중단되어도 눈에 보이지 않으면서 요금이 붙는 조각이 더 이상 버킷에 남지 않습니다.
- **Deploy·Delete CDC infrastructure:** Deploy 직전에 입력한 스택 이름 접미사를 먼저 저장합니다(확인 다이얼로그가 이전 스택 이름을 보여 줄 수 있었습니다). 삭제 후 Redeploy CDC infrastructure를 누르면 CDC 하위 단계가 열린 채로 유지되고(예전에는 Full Load가 열렸습니다), *CDC infrastructure deleted*(또는 *CDC connectors removed*) 알림은 그 스택을 다시 배포하거나 Start할 때와 Start over 때 사라집니다. PostgreSQL에서는 Delete 다이얼로그가 teardown이 소스에서 그 스택의 복제 슬롯과 publication도 지운다고 알려 줍니다.
- **Full Load:** Reload specific tables나 Retry unfinished tables에서는 확인 다이얼로그의 요약과 데이터가 있는 테이블 수가 체크한 테이블을 따르고, PostgreSQL Full load + CDC 실행에서는 "the source is accessed read only" 대신 실행이 소스에 쓰는 것(CDC publication, 복제 슬롯 등)을 밝힙니다. 생성 중에 연결이 끊긴 인덱스는 `XX000` 때처럼 실패 대신 확인되지 않음(테이블을 확인)으로 표시합니다.
- **Connect:** 배포가 Aurora DSQL 엔드포인트를 미리 채우면 타깃 리전도 그 엔드포인트에서 채웁니다(리전을 입력할 때까지 Test target connection이 실패했습니다).
- **Start CDC:** 거부된 Start는 원인과 해결 방법 전체를 CDC 단계와 활동 로그에 남깁니다(작업 오류는 첫 줄만 보여 줍니다).
- **Validation (PostgreSQL):** 소스 변경 줄이 이제 실패한 비교처럼 보이는 대신, PostgreSQL 소스에서는 스냅샷 이후의 변경을 판정하지 않는다고 알려 줍니다(아무도 쓰지 않아도 WAL 위치가 나아가기 때문입니다).

### 업그레이드 참고

- **Sink 플러그인 v53.** 이전 버전으로 배포한 CDC 스택은 **Delete CDC infrastructure** 후 다시 배포할 때까지, 그런 기본 키 변경을 즉시 dead-letter하는 이전 sink를 씁니다(Start CDC는 플러그인을 바꾸지 않으며, 이 릴리스의 다른 변경은 재배포가 필요 없습니다). 스택을 삭제하면 스트림 위치와 CDC 토픽이 사라지고 PostgreSQL에서는 복제 슬롯도 사라지므로, Full load + CDC에서는 CDC에 새 시작점을 주세요: Re-run Full Load에서 Drop & reload를 선택한 뒤 새 스택에서 Start CDC 하세요. MySQL에서는 그 대신, 소스가 binlog를 아직 갖고 있는 동안 Start CDC가 Full Load 워터마크나 Manual 시작점부터 binlog를 다시 읽을 수 있습니다(더 이상 갖고 있지 않으면 Start CDC가 경고합니다). 그러면 그 뒤의 모든 변경이 다시 재생되고, 다른 고유 인덱스가 있는 테이블에서는 재생된 변경이 dead-letter될 수 있으며, Cut over는 그 테이블이 CHECKSUM으로 일치할 때까지 보류합니다. CDC only에서 새 스택의 Start CDC는, MySQL에서는 Manual 시작점을 주지 않으면 소스의 현재 위치에서 시작하므로 Aurora DSQL이 마지막으로 적용한 변경 이후의 변경은 복제되지 않고, PostgreSQL에서는 모든 테이블을 다시 스냅샷하므로 그 사이 소스에서 삭제된 행이 Aurora DSQL에 남습니다([6장](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)).
- **플러그인 파일**은 이제 내용(해시)으로 정해지는 키(`cdc-plugins/<hash>/<file>`)에 저장되므로, 다음 Deploy CDC infrastructure가 파일을 다시 업로드합니다. 어떤 스택도 소유하지 않는 플러그인 버킷은 배포가 올린 모든 버전을 보관하며, 배포 가이드의 teardown 순서가 이제 이 버킷도 다룹니다.
- **PostgreSQL:** 이전 버전이 로드한, 상속 자식 테이블이 있는 테이블은 Aurora DSQL에 자식 테이블의 행도 갖고 있으므로, 이제 Validation이 그 행을 EXTRA 행으로 보고합니다: 그 테이블을 Reload specific tables에서 Drop & reload로 다시 로드하세요. 이전 버전이 그런 테이블에 만든 publication은 Delete CDC infrastructure가 지울 때까지 계속 자식 테이블을 게시합니다.
- 이 버전에는 앱 스택 템플릿이나 IAM 변경이 필요 없습니다(CDC 스택 템플릿도 그대로입니다). 이 버전에서 저장한 세션은 0.1.567에서도 불러올 수 있습니다.

## v0.1.567

### 수정

- **GTID가 켜진 MySQL 소스에서, 이 버전으로 시작한 스택이면 Start CDC가 진행이 멈춘 GTID 집합에서 이어가기를 거부합니다.** Debezium은 `gtid_mode`가 정확히 `ON`일 때만 오프셋의 GTID 집합을 갱신합니다. 이제 Start마다 시작할 때의 `gtid_mode`를 CDC 스택에 기록합니다(새 스택 파라미터 `StartGtidMode`, Stop 후에도 유지). `gtid_mode=ON` 소스에서, 이 버전이 기록한 마지막 Start가 `gtid_mode`가 `ON`이 아닐 때 이뤄진 스택이면 재개도 새 시작점도 Start CDC가 해결 방법과 함께 거부합니다. 마지막 Start가 `ON`이었던 스택은 GTID로 재개합니다(0.1.566은 이 중 일부를 거부했습니다). 이 기록은 CDC가 스트리밍하는 동안의 `gtid_mode` 변경(먼저 Stop CDC 하세요)도, 실패해 롤백된 Start(스택은 그 전 Start의 기록을 유지합니다)도 알 수 없습니다([6장](docs/manual/ko/06-limitations.md#62-마이그레이션-프로세스-한계)). `gtid_mode`를 읽을 수 없으면, 스택의 첫 Start와 이 기록이 있는 스택의 모든 Start는 Connect에서 소스 연결을 테스트할 때까지 거부됩니다.
- **클러스터의 다른 곳에서 스키마가 바뀐 뒤에도 CDC sink가 정상 행을 dead-letter하지 않습니다**(sink 플러그인 v52). Aurora DSQL은 구문 실행 중에도 스키마 충돌(OC001, `SQLSTATE 40001`)을 보고할 수 있습니다(예: 비동기 인덱스 빌드가 끝날 때). sink는 중단된 트랜잭션에서 재시도하다 `25P02`로 실패해 그 행을 dead-letter했습니다. 이제 재시도마다 깨끗한 트랜잭션에서 시작합니다.
- **Aurora DSQL의 일시적인 "server unavailable"(`SQLSTATE XX000`)을 재시도합니다.** CDC sink는 이 오류에서 정상 행을 dead-letter했고, Full Load는 정상 행을 격리했습니다. 이제 둘 다 기존 재시도 예산 안에서 재시도합니다. 상태가 예산보다 오래가면 sink는 기다렸다가 스스로 재개하고, Full Load는 배치를 실패로 남기며 Retry unfinished tables가 다시 로드합니다. 생성 요청에 `XX000`이 돌아온 인덱스는 "없음" 대신 "확인되지 않음"(테이블을 확인)으로 표시합니다. sink 정체 알림은 이 경우를 그룹에서 빠진 sink 컨슈머와 구분해 안내합니다.
- **PostgreSQL: Full Load가 UPDATE나 DELETE가 소스에서 실패하게 될 테이블을 publication에 넣지 않습니다.** 소스에 처음 쓰기 전에, CDC의 publication에 넣을 모든 테이블을 Full Load 후 추가하는 테이블과 같은 규칙으로 검사하고, 하나라도 걸리면 소스에 아무것도 바꾸지 않습니다. CDC 사전 점검 REPLICA_IDENTITY도 소스의 실제 카탈로그를 같은 방식으로 검사합니다. 모든 REPLICA IDENTITY 거부는 이제 원인에 맞는 해결 방법을 알려 줍니다.
- **Deploy CDC infrastructure가 크기가 같아도 바뀐 플러그인 파일을 업로드합니다.** 이제 업로드 여부를 SHA-256으로 비교합니다.
- **AI Assist:** 모델을 바꾼 뒤 도착한 응답이 새 모델의 상태를 바꾸지 않고, AI Assist가 꺼져 있는 동안 Verify AI access도 꺼진 상태를 유지합니다.
- **로그:** 일시적인 sink 오류가 더 이상 커넥터 로그에 행 값을 남기지 않습니다.

### 업그레이드 참고

- **Sink 플러그인 v52.** 이전 버전으로 배포한 CDC 스택은 **Delete CDC infrastructure** 후 다시 배포할 때까지 이전 sink를 씁니다(Start CDC는 플러그인을 바꾸지 않습니다). CDC 인프라를 삭제하면 오프셋이 사라지므로, 그 뒤 CDC에 새 시작점이 필요합니다. 업그레이드 후 첫 배포는 플러그인 파일을 한 번 더 업로드합니다.
- **`StartGtidMode`**는 다음 Start CDC부터 적용되며 재배포가 필요 없습니다(Start가 번들 템플릿을 보냅니다). 0.1.566 이하로 시작한 스택은 이 버전에서의 첫 Start까지, 그 Start를 포함해 예전 방식으로 판단하고, 그 Start가 모드를 기록합니다: 그런 스택이 `gtid_mode`가 `ON`이 아닐 때 스트리밍했다면, cut over까지 소스를 `ON`이 아닌 상태로 두거나 CDC에 새 시작점을 주세요. 이 버전으로 배포하거나 Start한 CDC 스택은 이전 버전에서 Start하지 마세요: 스택 업데이트가 실패합니다(Stop과 Delete CDC infrastructure는 그대로 동작합니다).
- 앱을 재시작한 뒤에는, MySQL 소스에서 Start CDC 전에 Connect에서 소스 연결을 테스트하세요.

## v0.1.566

### 수정

- **GTID가 켜진 MySQL 소스의 CDC가 시작점에서 시작합니다.** `gtid_mode=ON` 소스에서, CDC 템플릿의 GTID 전체 제외 설정 때문에 Debezium이 Start와 재시작 때마다 Full Load 시점이 아니라 소스가 보관한 binlog 전체를 처음부터 읽었습니다. 그래서 오래된 변경이 다시 적용됐고, 그 이력 어딘가에 해석할 수 없는 DDL이 하나라도 있으면 모든 Start가 실패했습니다(라이브에서 발견). 이제 Debezium은 시작점의 GTID 집합 다음부터 시작합니다. 지킬 수 없는 시작점은 Start CDC가 해결 방법과 함께 거부합니다: `gtid_mode=ON`인데 GTID 집합이 없는 시작점, 시작점 이후 `gtid_mode`가 바뀐 경우, 정리된(purged) binlog를 덮지 못하는 GTID 집합, 형식이 잘못된 Manual 집합. GTID가 없는 소스는 지금처럼 binlog file:position으로 위치를 잡습니다.
- **Start CDC가 실패하면 원인을 보여 줍니다.** CloudFormation 오류만 보여 주는 대신, 실패한 커넥터의 로그에서 원인을 찾아 보여 줍니다(예: binlog에 해석할 수 없는 DDL이 있음).
- **Amazon Bedrock 모델 동의 거부를 그대로 알려 줍니다.** 새 AWS 계정에서는 서드파티 모델의 첫 호출이 AWS Marketplace 구독이 준비되는 동안 성공했다가, 나중에 거부될 수 있습니다. Verify AI access는 이제 실제로 한 호출 이상을 장담하지 않습니다. AWS Marketplace를 언급하는 거부는 계정에서 모델 동의를 한 번 수락하라고 안내하고, 이 도구의 IAM은 바꿀 필요가 없다고 알려 줍니다. 다른 화면에서 기록된 거부도 Connect에 표시됩니다.
- **복구된 세션에서 Prerequisites를 다시 실행하면 결과가 접히지 않고 그대로 보입니다**(모든 마이그레이션 유형). Full Load가 끝난 Full load + CDC는 바로 CDC로 넘어갑니다.
- **Deploy CDC infrastructure 다이얼로그가 더 이상 배포 전에 외래 키를 제거하라고 하지 않습니다.** Remove foreign keys는 배포 후에 나오는 Start CDC 다이얼로그에 있습니다.

### 업그레이드 참고

- CDC 인프라를 다시 배포할 필요가 없습니다: Start CDC가 고쳐진 템플릿을 보내고, sink 플러그인은 그대로(v51)입니다.
- 0.1.565 이하에서 저장한 Manual CDC 시작점은 세션을 복구하면 GTID 집합이 빠집니다. `gtid_mode=ON` 소스라면 **Fetch current position**으로 시작점을 다시 입력하세요.
- Bedrock 모델 동의 수정은 0.1.566부터 들어 있습니다(이전 이미지에 고정된 워크숍은 이 버전으로 올리면 됩니다).

## v0.1.565

Full load + CDC에서 Full Load 후, CDC를 처음 시작하기 전까지 테이블 집합을 바꿀 수 있습니다. Start over나 전체 재로드가 필요 없습니다. 자세한 내용: [Full Load 후 테이블 집합 바꾸기 (Full load + CDC)](docs/manual/ko/13-excluding-tables-and-columns.md).

### 변경

- **Full Load 후 테이블 해제.** 해제한 테이블은 Aurora DSQL에 그대로 남고, 더 이상 캡처·로드·검증하지 않습니다. CDC는 이제 Full Load의 테이블 중 아직 선택된 것만 캡처합니다(예전에는 선택과 관계없이 Full Load가 로드한 모든 테이블을 캡처했습니다). 해제한 테이블에서만 난 실패는 더 이상 단계를 막지 않습니다.
- **Full Load에 없던 테이블 체크.** Retry unfinished tables가 그 테이블을 로드하고, CDC는 Full Load의 시작점부터 다른 테이블과 함께 캡처합니다. CDC가 빈틈없이 캡처할 수 없으면 로드가 사유와 해결 방법을 보여 주며 거부합니다.
  - **PostgreSQL:** 소스의 CDC publication에 테이블을 추가한 뒤, 이미 열려 있던 트랜잭션이 끝나기를 기다렸다가 복사합니다. publication에 넣으면 소스에서 그 테이블의 UPDATE/DELETE가 실패하는 경우, 즉 쓸 수 있는 REPLICA IDENTITY가 없으면 먼저 거부합니다(재키 테이블은 이미 REPLICA IDENTITY FULL이어야 하며, 도구가 직접 설정하지 않습니다).
  - **MySQL:** 테이블 정의가 Full Load가 시작점에 기록한 정의와 같아야 합니다.
- CDC를 한 번이라도 시작했다면(이후 중지했더라도) 테이블 집합은 예전처럼 고정됩니다. Full load only는 그대로입니다.
- 오해를 부르던 잠금 문구 두 개를 고쳤습니다. 인프라 배포 잠금이 추가한 테이블은 파티션 1개로 스트리밍된다고 했고, CDC only의 빈 캡처 안내가 거기서 잠겨 있는 테이블 목록을 가리켰습니다.

### 업그레이드 참고

- **MySQL:** 테이블을 추가하려면 이 버전에서 Full Load를 돌려야 합니다. 이제 Full Load가 로드하지 않는 테이블의 시작점 정의도 기록하기 때문입니다. 이전 버전의 Full Load 뒤에는 Retry가 그 테이블을 거부하고 Re-run all tables를 안내합니다.
- **PostgreSQL:** 테이블 추가는 소스에 대한 새로운 쓰기입니다(도구 자신의 publication에 `ALTER PUBLICATION ... ADD TABLE`). 소스 사용자가 그 테이블과 publication을 소유해야 합니다.
- sink 플러그인은 그대로 v51입니다. CDC 인프라를 다시 배포할 필요가 없습니다.

## v0.1.564

CDC와 소스 스키마 변경(DDL) 처리를 전 구간에서 보강했습니다. CDC가 적용하지 못하는 변경은 이제 그냥 지나가지 않고, 감지되어 원인과 해결 방법이 표시되며 Cut over가 보류됩니다. 자세한 내용: [CDC는 스키마가 아니라 데이터를 복제합니다](docs/manual/ko/04-cdc-and-dsql-constraints.md), [CDC dead letter와 cut over](docs/manual/ko/05-validation.md).

### 추가

- **dead letter가 생기면 Cut over가 증명을 기다립니다.** CDC 마이그레이션에서 변경이 DLQ로 간(또는 드리프트가 감지된) 테이블은, 그 이후에 시작한 CHECKSUM 비교에서 일치해야 하고 DLQ를 끝까지 읽은 결과가 있어야 합니다. Validation이 이 CHECKSUM을 자동으로 실행합니다. 읽기에 실패하면 Check again과 함께 보류됩니다.
- **CDC가 도는 동안 소스를 다시 확인합니다:** 캡처 중인 테이블의 정의(행을 거부하지 않는 테이블·컬럼 삭제/이름 변경, 타입·NULL 규칙·키 변경)와, PostgreSQL 재키 테이블의 REPLICA IDENTITY. 각 결과는 해결 방법과 함께 표시되고, 해결 후 재검증할 때까지 Cut over를 보류합니다.
- **스키마를 다시 만드는 MySQL CDC 시작은 먼저 확인합니다:** Stop 후 재개는 이제 기록된 스키마 이력을 재생(`schema_only`)하고, 그 밖의 시작은 캡처 테이블의 컬럼을 시작 지점 기록과 비교해 다르면 해결 방법과 함께 거부합니다. 반복 실패나 옛 행을 위치 기준으로 잘못 해석하는 일이 없어집니다.
- **DDL 때문에 CDC가 멈추면 원인을 보여줍니다**(파싱 불가 DDL, 스키마 이력 재생 실패). CDC 상태 행에 해결 순서가 표시됩니다.
- **Full load only는 Full Load 후에도 테이블 구성을 바꿀 수 있습니다**(CDC 스택이 없고 실행 중인 작업이 없을 때). Start over가 필요 없습니다.

### 변경

- **Aurora DSQL 컬럼에 정확히 들어가지 않는 값은 바꾸지 않고 거부합니다:** boolean에 0/1이 아닌 숫자, numeric(p,s)에 넘치는 소수 자리, 정수 컬럼에 소수가 오면 true로 저장하거나 반올림하지 않고 DLQ(CDC) 또는 격리(Full Load)합니다.
- **발생 가능한 모든 거부가 맞는 드리프트 종류와 DSQL에서 쓸 수 있는 해결 방법을 가집니다**(키 변경 42P10, CHECK/ENUM 23514, NULL 규칙 변경 23502, 값이 맞지 않음 22001/22003). "Fix target schema"는 키 컬럼을 추가하지 않고, 이름이 바뀐 컬럼은 추가 대신 이름 변경을 제안하며, 제외 규칙에 해당하는 컬럼은 추가하지 않습니다.
- **재키(Composite key) 테이블의 DELETE와 leading 컬럼 변경이 정확히 복제됩니다.** 변경 레코드를 소스 PK 기준 키로 보내고 sink가 복합 키로 씁니다. 레코드 키에 대체 값이 들어가도(PostgreSQL에서 REPLICA IDENTITY가 FULL 미만일 때, 라이브로 확인) DELETE가 행을 놓치지 않고, leading 컬럼 변경은 순서가 섞일 수 있던 두 레코드 대신 한 번의 삭제 + 삽입으로 순서대로 적용됩니다. FULL 미만에서 그런 UPDATE가 이전 이미지 없이 오면, Aurora DSQL의 소스 키 고유 인덱스가 유효해진 뒤 그 키를 가진 행을 교체합니다(라이브 점검에서 발견, 기존에는 dead letter).
- **MySQL 소스의 TRUNCATE도 DLQ로 보내고 표시합니다**(PostgreSQL과 동일, 이전에는 조용히 건너뜀).
- **MySQL에서 Stop CDC 후 Start CDC가 더 이상 실패하지 않습니다.** VPC 안의 토픽 준비 단계가 이미 있는 토픽마다 CreateTopics를 다시 보내 MSK Serverless의 throttle에 걸렸고, 번들된 Kafka 클라이언트가 기다리지 않고 실패해 스택 업데이트가 롤백됐습니다. 이제 없는 토픽만 만들고 throttle은 기다렸다가 다시 시도합니다(라이브 검증 중 발견).
- **드리프트가 생긴 테이블이 다른 테이블을 느리게 하지 않습니다**(그 테이블만 일정 시간 행 단위로 처리).
- **MySQL JSON 컬럼도 큰 값 후보입니다**(LONGTEXT와 동일: Evaluation, Schema Conversion 안내, 제외 제안, Check sizes).
- Exclude tables & columns: Result는 Review all의 경고를 반복하지 않고 개수만 보여줍니다. Start Full Load와 Deploy CDC infrastructure 다이얼로그가 넓어졌고, statements 앞에 "(DSQL)"을 붙였으며, Deploy 다이얼로그는 capture list가 제외 컬럼과 같으면 한 번만 보여줍니다.

### 업그레이드 참고

- sink 플러그인이 **v51**이 되었고 offset-seeder Lambda도 고쳤습니다. 이미 배포된 cdc-stack은 **Delete CDC infrastructure 후 다시 Deploy**하기 전까지 v50과 이전 seeder로 동작합니다(MySQL에서 Stop 후 Start가 여전히 실패할 수 있음). TRUNCATE 캡처와 새 시작 모드는 다음 Start CDC부터 적용됩니다.
- 새로 보류될 수 있습니다: DLQ나 드리프트가 있던 테이블은 Cut over가 CHECKSUM을 기다릴 수 있고, Full Load는 예전에 반올림하던 값을 격리할 수 있습니다. MySQL JSON 컬럼은 Evaluation에서 MANUAL로 계산됩니다(점수가 내려갈 수 있으나 새로 막히는 것은 없음).
- Aurora MySQL과 Aurora PostgreSQL(서울)에서 실제로 검증했습니다: 새 dead letter 종류와 Aurora DSQL의 실제 SQLSTATE, 카탈로그·REPLICA IDENTITY 재확인, 재키 테이블의 DELETE와 leading 컬럼 UPDATE(REPLICA IDENTITY FULL·DEFAULT), MySQL 시작 지점 검사와 스키마 이력 재개, Stop 후 Start, DDL로 인한 중지 진단.

## v0.1.563

### 수정

- **검증되지 않은 연결로는 사전 점검(prerequisite checks)을 실행하지 않습니다.** 앱을 재시작하거나 다시 배포한 뒤(소스 비밀번호는 메모리에만 보관됩니다), 또는 연결 정보를 수정한 뒤에는 Connect 단계에서 연결을 다시 테스트할 때까지 "Check … prerequisites" 버튼과 PostgreSQL 무중단(gapless) 경로 버튼 두 개가 비활성화되고 노란색 "Reconnect first" 안내가 표시됩니다.
- **소스에 연결할 수 없을 때 잘못된 소스 점검 결과가 나오지 않습니다.** "Source database is reachable"만 실패로 표시되고, 소스가 필요한 나머지 점검은 실패나 통과 대신 "Not checked"로 표시되며, 해당 섹션도 더 이상 초록색으로 표시되지 않습니다.

## v0.1.562

컬럼·테이블 제외를 다시 만들었습니다. 제외한 컬럼은 이제 Aurora DSQL에 **NULL**로 이관되고(0.1.561에서는 타깃의 DEFAULT 값을 받았습니다), 하나의 규칙 팝업에서 고르며, Full Load, Start CDC, Validation, Cut over가 모두 같은 방식으로 적용합니다. 자세한 안내: [테이블과 컬럼 제외](docs/manual/ko/13-excluding-tables-and-columns.md).

### 추가

- **Exclude tables & columns**: 모든 마이그레이션 유형에서 쓰는 규칙 팝업이 테이블 목록 아래에 생겼습니다(테이블·컬럼·소스 타입 기준 `exclude` / `include`, 실시간 미리보기, 클릭 한 번으로 고치는 수정 제안). 두 "Oversized LOB columns" 카드를 대체합니다.
- **Change & reload**: Full Load 후에도 Start over 없이 제외 컬럼을 바꿉니다. 제외 컬럼이 바뀌는 테이블만, 이름을 밝힌 확인을 거쳐 삭제 후 다시 로드합니다.
- **Validation**이 제외 컬럼이 Aurora DSQL에서 NULL임을 증명하고, **Cut over**가 오버레이가 제거한 DEFAULT를 복원합니다(NOT NULL은 되돌릴 수 없이 제거된 채로 남습니다).
- 데이터를 옮기기 전에 막는 점검: 타깃 테이블에 없는 소스 컬럼(42703), 더 이상 적용되지 않는 저장된 제외 항목, 4,096바이트를 넘는 CDC 캡처 목록.

### 변경

- 테이블의 첫 행을 쓰기 전에 각 제외 컬럼을 DEFAULT 없는 nullable로 바꾸고(오버레이 원장에 기록), Start CDC도 같은 변경을 적용합니다. 이미 행이 있는 테이블은 확인을 거쳐 삭제 후 다시 로드하거나, 실패로 막습니다.
- 기본 키, 외래 키가 참조하는 컬럼, 계산되는 컬럼은 더 이상 제외할 수 없습니다. 격리·데드레터의 "Exclude column" 동작, CDC 단계, Start / Deploy 다이얼로그가 모두 같은 규칙을 거치거나 보여 줍니다.

### 수정

- CDC 캡처 목록이 고른 컬럼만 정확히 제외합니다(이름 속 `$`, `.`, 쉼표, 대소문자만 다른 쌍). 스택에 연결한 새 세션이 그 제외 설정을 유지합니다. DEFAULT나 CHECK에 "generated"가 들어간 컬럼을 Drop & reload가 잃지 않습니다. MySQL Manual CDC 시작 지점이 실제로 시드됩니다. MySQL 8 식·빈 문자열·BINARY 기본값이 옮겨집니다. 읽는 도중 끊긴 소스 연결을 다시 읽습니다. cdc-stack이 172.31.0.0/20에 포트 9098을 더 이상 열지 않습니다. 이 밖에 잠금 메시지, 외래 키 범위, 여러 상태 표시를 고쳤습니다.

### 업그레이드 참고 사항

- CDC 재배포는 필요 없습니다. 다음 Start CDC가 0.1.561 스택에서 9098 규칙을 제거하고, 그런 스택은 다시 배포할 때까지 0.1.561의 캡처 목록 매칭을 유지합니다.
- 이미 행이 쓰였을 수 있는 0.1.561 세션의 제외 항목은 omit-only(타깃 DEFAULT)로 남습니다. Change & reload로 바꾸세요.
- 0.1.561로 다운그레이드하면 세션이 새로 시작됩니다. 먼저 Cut over에서 제거된 DEFAULT를 복원하세요.
- 라이브로 실행하지 않은 것: 압축된 캡처 목록 형식, 대부분의 캡처 목록 이스케이프, PostgreSQL 오버레이와 CDC 절반, S3 기반 원장.

## v0.1.561

### 추가

- **green이 아닌 모든 cut-over readiness 항목에 "Explain with AI"가 추가되었습니다.** "Cut-over readiness"에서 `Failed` 또는 `Heads-up`인 항목에, "Tables needing attention"의 실패 테이블과 같은 버튼이 생깁니다. 채팅은 해당 항목의 이름, 상태, 화면에 표시된 설명 문구를 그대로 근거로 삼고, 런 전체의 cut-over 준비 상태(amber 항목이어도 cut-over가 막혀 있을 수 있으므로 칩 색을 go/no-go로 제시하지 않습니다), 마이그레이션이 의도적으로 버린 행, 런 전체 요약 수치를 함께 받습니다. 항목마다 대화가 따로 유지되며, 모든 테이블이 일치한 런에서 amber인 항목을 고쳐야 할 불일치로 다루지 않도록 전용 프레이밍을 씁니다. `Passed`와 `N/A` 항목에는 버튼이 없습니다 — 진단할 것이 없고, 그런 곳에까지 버튼이 있으면 주의가 필요한 항목의 신호가 흐려지기 때문입니다. AI Assist가 켜져 있을 때만 표시됩니다.

### 변경

- **"Source rows (est.)"가 이제 추정치의 근거와 시점을 알려줍니다.** 테이블별 마이그레이션 상태는 소스를 스캔 없는 카탈로그 추정치로 읽습니다(라이브 운영 소스에 `COUNT(*)`를 실행하지 않으며, 정확히 세는 쪽은 타깃뿐입니다). 그런데 타깃과 숫자가 왜 다른지 화면 어디에도 설명이 없었습니다. PostgreSQL 소스에서는 이제 각 값에 마우스를 올리면 통계가 마지막으로 갱신된 시각(ANALYZE 또는 VACUUM)이 보입니다. 파티션 테이블은 가장 오래전에 갱신된 파티션 기준이며, 한 번도 ANALYZE되지 않은 파티션이 있으면 그 파티션의 행이 추정치에서 빠지므로 "알 수 없음"으로 표시합니다. 통계가 아직 없는 테이블은 대시 대신 **not analyzed**로 표시됩니다. Aurora PostgreSQL 17에서 실측한 결과: `users`는 통계가 4일 전 것이라 실제 108행이 100으로 보였고, `inventory`는 이후 쓰기 이전에 수행된 ANALYZE 기준이라 66행이 62로 보였으며, 작은 테이블 3개는 아예 ANALYZE된 적이 없었습니다. 열 헤더 툴팁도 소스 엔진에 맞게 바뀌었습니다. 이전에는 PostgreSQL에서도 MySQL의 `information_schema`/InnoDB 샘플링만 설명했는데, PostgreSQL에서 이 값은 플래너의 `pg_class.reltuples`입니다. 시각은 테이블별 `pg_stat_get_last_*_time()` 통계 함수에서 읽습니다(스캔 없음). 파티션 테이블마다 뷰 전체를 다시 평가하게 되는 `pg_stat_all_tables` 뷰는 쓰지 않습니다. 소스 연결에서 마지막으로 읽으므로 실패해도 행 수에 영향이 없고, 그 뒤의 복제 슬롯 조회도 중단시키지 않습니다. 소스를 읽지 못하면 비워서, 이전 시각이 대체 수치에 붙는 일이 없게 했습니다. MySQL 툴팁에는 MySQL 8.0의 `information_schema_stats_expiry` 캐시(기본 24시간)도 명시했고, 플랫폼마다 다른 autovacuum 임계값은 적지 않았습니다. MySQL은 InnoDB 통계 시각을 `mysql.innodb_table_stats`에 두는데 최소 권한 마이그레이션 사용자는 보통 이를 읽을 수 없으므로, MySQL 소스에서는 시각 없이 추정치만 표시합니다.
- 이 새로고침이 소스에 `COUNT(*)`를 실행한다고 잘못 적혀 있던 코드 주석 3곳을 바로잡았습니다.

## v0.1.560

라이브 PostgreSQL CDC 실행을 리뷰하다 찾은 네 건입니다. 테이블별 AI 버튼이 클릭한 테이블을 무시했고, identity 시퀀스 재동기화가 애플리케이션에 중복 키를 넘겨줄 수 있었으며, 복제 슬롯 패널이 오래된 값을 실시간처럼 보여주며 파괴적인 조치를 권했고, 데드레터 안내가 CDC 실행 중에는 도구가 막아 둔 복구 방법을 처방했습니다.

### 수정

- **실패 테이블 하나의 "Explain with AI"가 전체 테이블에 대해 답했습니다.** "Tables needing attention"의 테이블별 버튼은 올바른 단일 테이블 facts를 넘겼지만, 이 채팅에는 런 전체용 툴(`get_validation_summary`, `list_validation_mismatches`)도 함께 주어집니다. 이 툴들은 테이블 인자를 받지 않고 검증된 모든 테이블을 반환하며, 시스템 프롬프트는 그 툴을 쓰라고 지시하면서도 클릭한 테이블 이름을 말하지도, 다른 테이블 보고를 금지하지도 않았습니다. `scope="table"`은 프레이밍 명사만 골랐을 뿐이어서 테이블별 답과 런 전체 답이 사실상 같아졌습니다. 실패 테이블 7개 상황에서 라이브 확인했습니다. 이제 프롬프트가 대상을 **명시**하고 답을 그 테이블로 제한하며, 런 전체 툴 출력은 맥락으로만 허용합니다(테이블 고유 원인과 파이프라인 전반 원인을 구분하는 용도). 이 제한은 툴을 넘겨주는 문단 **앞**에 두어, 툴 사용의 예외처럼 읽히지 않고 그 사용을 규정하도록 했습니다. 새 인자를 생략하면 프롬프트는 바이트 단위로 이전과 동일하므로 런 전체 호출자는 영향이 없음이 증명됩니다.

  단순 미관 문제가 아니었습니다. 한 테이블의 실제 값 불일치가 **다른 테이블들의 소견에서 끌어온 추론으로 해명되어 넘어갔습니다.**

- **validation 이후 identity 시퀀스 재동기화가 타깃이 뒤처진 경우 연기(DEFER)됩니다.** 이 동기화는 각 시퀀스를 타깃의 `MAX(pk) + 1`로 설정하며, 정당성의 근거는 문서화된 전제 하나입니다 — "CDC가 드레인되고 소스가 정지한 후에" 실행된다는 것. 그런데 아무도 그것을 확인하지 않았습니다. 라이브 확인: writer가 계속 쓰고 CDC가 멈춘 상태의 실행이 **SUCCESS**로 기록되며 "cut-over 후 앱의 첫 insert가 충돌할 수 없다"고 단정하면서, `orders`를 `RESTART WITH 521`로 올렸습니다 — `521, 522, 523, 524`를 타깃 누락으로 나열한 바로 그 리포트에서. 앱의 첫 insert가 아직 배달되지 않은 CDC 행과 충돌하게 됩니다. 7개 중 4개 시퀀스가 소스가 이미 쓴 id에 앉았습니다. 증거는 이미 계산되어 있었고 단지 참조되지 않았습니다.

  이제 리포트 자체가 타깃이 뒤처졌음을 증명하면 건너뛰고, 해당 테이블과 해소 조건을 명시한 WARNING으로 기록합니다. Cut over가 동기화를 다시 실행하므로 연기로 잃는 것은 없습니다.

  "뒤처짐"의 판정은 "실행이 불일치했다"가 아니라 의도적으로 좁은 **양성 증거**만 사용합니다. 체크섬만 다른 경우(행 수 동일, 누락 없음)는 `MAX(pk)`가 정확하므로 그곳에서는 여전히 동기화가 실행됩니다 — 건너뛰면 실제 안전장치를 잃습니다. 두 신호 중 하나면 충분합니다: `missing_on_target > 0`(reconciliation이 돌았을 때의 정확한 신호) 또는 `source_row_count > target_row_count`(ROW_COUNT 모드까지 커버).

- **복제 슬롯 패널이 오래된 읽기값을 실시간 상태처럼 보여주었고, 파괴적인 조치를 가리켰습니다.** 슬롯은 source/target 행 수를 새로고침할 때만 읽히는데, 패널은 CDC 5초 주기마다 다시 렌더되며 읽은 시각도 없고 Stop/Start CDC 때 초기화되지도 않았습니다. 라이브 확인: CDC가 멈춘 상태에서 행 수를 새로고침해 `active=False`가 기록되었고, Start CDC 이후에도 실제 슬롯은 `active=True`로 보유 WAL 15 MB를 드레인하는 중인데 패널은 계속 "Replication slot has no consumer"라고 표시했습니다. 이제 파이프라인이 시작되거나 멈추면 스냅샷을 버리고(다른 상태에서 읽은 값은 더 이상 없거나 아직 없던 consumer를 묘사하므로), 패널이 슬롯을 읽은 시각과 다시 읽는 방법을 표시합니다.

  안내 문구 자체도 틀렸습니다. "Resume CDC, or delete the CDC infrastructure to drop the slot"은 두 조치를 동등한 선택지로 제시했는데, 두 번째는 슬롯과 함께 그 슬롯이 타깃을 위해 쥐고 있는 모든 변경을 삭제합니다 — 재시작하면 재생될 바로 그 백로그이며, 이후 복구할 수 없습니다. 이제 Start CDC를 먼저 안내하고, 삭제는 CDC 실행을 포기할 때만 무엇이 파괴되는지와 함께 언급합니다.

- **데드레터 안내가 CDC 실행 중에는 도구가 거부하는 복구 방법을 처방했습니다.** "Confirm the effect of these drops in Validation"은 누락 행은 reload로 고쳐지고 초과 행은 테이블을 "drop 후 reload" 해야 한다고 했지만, 이 카드는 싱크가 스트리밍 중일 때만 화면에 나타나고, 바로 그 상태에서 Full Load는 drop-and-recreate 선택지를 아예 제공하지 않으며 재실행이 라이브 파이프라인과 충돌한다고 경고합니다. 두 화면이 서로 모순되었습니다. 이제 두 복구 모두 Stop CDC가 먼저 필요하다는 점과, 그 선택지가 왜 보이지 않는지를 명시합니다.

## v0.1.559

v0.1.558에서 적용한 수정이 실제로는 동작하지 않음을 라이브 재검증으로 확인하고, 두 단계 위에 있던 진짜 원인을 찾아 고쳤습니다. 원인 규명에 라이브 검증 두 번이 필요했던 사안이라 메커니즘을 아래에 모두 적어 둡니다.

### 수정 — 조용한 CDC 데이터 손상, 나머지 전부 (플러그인 v48 → v50)

- **CDC가 기록한 NULL이 원본 컬럼의 DEFAULT 값으로 타깃에 저장되었고, v0.1.558의 수정으로는 막을 수 없었습니다.** v48 싱크 플러그인이 등록되어 RUNNING 상태인데도 `n int DEFAULT 7` 컬럼에 NULL을 쓰는 CDC insert/update가 Aurora DSQL에는 여전히 `7`로 도착했습니다. 원인은 Kafka의 `JsonConverter`입니다. `replace.null.with.default`가 true일 때 **양방향 모두** null을 필드 스키마의 기본값으로 치환하며, true가 바로 그 기본값입니다.

  ```java
  직렬화   convertToJson:    if (value == null)
                               if (schema.defaultValue() != null && replaceNullWithDefault())
                                 return convertToJson(schema, schema.defaultValue());
  역직렬화 convertToConnect: if (jsonValue.isNull())
                               if (schema.defaultValue() != null && replaceNullWithDefault())
                                 return schema.defaultValue();
  ```

  둘 다 connect-json 3.7.0 바이트코드로 확인했고, 라이브 MSK Connect 워커 로그에도 `Kafka version: 3.7.0`과 플래그가 `true`로 찍혀 있었습니다. Debezium은 이 필드 기본값을 원본 컬럼의 `DEFAULT` 절에서 채우므로, `DEFAULT <x>`로 선언된 컬럼이라면 NULL을 쓰는 모든 CDC insert/update가 `<x>`로 바뀌었습니다. 그러면 싱크는 원본이 NULL인 자리에 기본값을 충실히 기록합니다. 오류도, 데드레터도, 로그도 없습니다. 잡아낼 수 있었던 것은 Validation의 CHECKSUM뿐입니다. **PostgreSQL 전용 문제가 아니며 MySQL도 똑같이 영향을 받았습니다.**

  이제 두 워커 설정 모두 `key.converter.replace.null.with.default=false`와 `value.converter.replace.null.with.default=false`를 고정합니다.

- **관여하는 계층이 세 개이고 어느 하나도 불필요하지 않습니다.** 앞선 두 번의 시도가 놓친 지점이 바로 이것입니다.
  1. **소스 워커 컨버터** — 직렬화 경로가 치환하므로 기본값이 이미 전송 JSON에 구워져 나갔고, NULL은 소스 커넥터를 떠난 적조차 없었습니다. 싱크만 고정하는 것으로는 해결되지 않음을 라이브로 확인했습니다. "소스 커넥터는 직렬화만 하니 전송 데이터는 온전하다"는 판단이 틀렸습니다. Struct 슬롯을 읽으면 진짜 null이 나오지만, 그 뒤 `convertToJson`이 **나가는 길에** 기본값을 다시 넣습니다.
  2. **싱크 워커 컨버터** — 그러지 않으면 전송된 null이 들어오는 길에 다시 기본값으로 바뀝니다.
  3. **싱크 jar의 읽기** (v0.1.558의 `getWithoutDefault`) — 그러지 않으면 `Struct.get(Field)`가 읽는 시점에 기본값을 세 번째로 치환합니다.

  실제 jar로 오프라인 검증했습니다. 플래그가 `true`면 `getWithoutDefault`가 **이미** 기본값을 반환하므로 v48 변경 단독으로는 효과가 없습니다. `false`면 `getWithoutDefault`는 null을, `get(Field)`는 여전히 기본값을 반환하므로 플래그를 고친 뒤에는 v48 변경이 반드시 필요합니다.

- KEY 컨버터도 같은 이유로 고정합니다. 재키(re-key)된 테이블의 키 스키마는 같은 원본 기본값을 지니므로, 추가된 키 컬럼을 담지 않은 DELETE before-image가 실제로는 null인 값을 non-NULL로 **조작**당했습니다. 고정하면 키가 원본 그대로 전달됩니다. 다만 이것으로 얻지 못하는 것도 라이브로 확인했습니다. 재키된 테이블을 `REPLICA IDENTITY DEFAULT`로 바꾸면 DELETE는 싱크에 아예 도달하지 않고 로그 한 줄 없이 상류에서 버려집니다. 즉 싱크의 null 키 가드는 이 경로에서는 동작할 기회가 없으며, 해당 구성을 **차단하는 사전 점검**이 실제 보호 수단입니다.

- 싱크 ZIP 내용이 v48과 바이트 단위로 동일하지만 플러그인 버전을 올립니다. `PluginVersion`이 커스텀 이름을 가진 불변 리소스 `AWS::KafkaConnect::WorkerConfiguration`의 이름을 결정하므로, 이름 충돌 없이 교체할 수 있는 유일한 수단이 버전 범프입니다. 다른 플러그인 버전 범프와 마찬가지로 **운영 중인 CDC 스택은 Delete + Deploy infrastructure가 필요합니다.**

## v0.1.558

같은 라이브 PostgreSQL 17.7 → MSK → Aurora DSQL 파이프라인에서 나온 5건입니다. 둘은 조용한 CDC 데이터 손상, 하나는 테이블을 영구히 검증할 수 없게 만드는 문제, 둘은 측정값과 반대되는 내용을 운영자에게 보여주던 화면입니다.

### 수정 — 조용한 CDC 데이터 손상 (플러그인 v47 → v48)

- **sink가 소스가 NULL을 담은 자리에 컬럼 DEFAULT를 썼습니다 — 양쪽 소스 엔진 모두.** `Struct.get(Field)`는 빈 슬롯을 스키마 DEFAULT로 **치환**하고(connect-api 3.7.0 바이트코드로 확인), Debezium의 `TableSchemaBuilder`는 그 DEFAULT를 **소스 컬럼의 `DEFAULT` 절**에서 채웁니다. 그래서 DEFAULT가 있는 nullable 컬럼의 모든 CDC 기록 NULL이 DEFAULT로 들어갔습니다 — 라이브 재현: 컬럼이 `IS NULL`인 행이 DSQL에 DEFAULT를 담고 도착했고, 에러·dead letter·로그가 전혀 없었으며, 대조군은 정상이었습니다(명시값은 전달, 생략 시 소스 자신의 DEFAULT). Validation CHECKSUM만이 잡을 수 있었습니다. 이제 필드 값을 **그대로**(`getWithoutDefault`) 읽습니다. Debezium sink에서 올바른 읽기인 이유: 레코드와 스키마가 항상 같은 스키마 버전에서 오므로 빈 슬롯은 소스 값이 진짜 NULL이라는 뜻이고, Debezium은 값이 DEFAULT와 **같아도** 실제 값을 넣으므로 잘 되던 것이 깨지지 않습니다. **PostgreSQL 전용 수정이 아닙니다: MySQL도 똑같이 틀렸고 함께 동작이 바뀝니다.**
- **같은 치환이 재키된 테이블에서 null-key DELETE 가드를 발동 불가로 만들었습니다.** 재키된 테이블의 **KEY 스키마도** 소스 DEFAULT를 나르고, 소스 커넥터는 null 키 성분에 중단하지 않습니다(`Failed to properly convert key value`를 남기고 계속) — 그래서 `Struct.get`이 before-image에 없던 키 성분을 **조작**했습니다. `requireNoNullKeyComponent`는 **절대 발동할 수 없었고**, DELETE가 가짜 키로 나가 **0행**에 적용되고 ack됐습니다 — 소스 행은 사라지고 타깃 사본은 영구 잔존. 슬롯을 그대로 읽으면 NULL이 복원되어 **기존 가드가** 이미 실행 가능한 구제책(`run ALTER TABLE <t> REPLICA IDENTITY FULL`)과 함께 발동합니다. 새 가드는 만들지 않았습니다 — 그게 더 작은 변경이고 더 쉬운 질문이었습니다.
- 기존 cdc-stack에는 **Delete + Deploy CDC infrastructure**가 필요합니다 — `Start CDC`는 플러그인을 재등록하지 않습니다.

### 수정 — 아예 검증할 수 없던 테이블

- **PostgreSQL `point`·`polygon`·`money` 컬럼 하나가 테이블 전체의 체크섬을 영구히 실패시켰습니다.** `_checksum_kind`가 PostgreSQL 컬럼을 **MySQL의 spatial 이름 집합**으로 분류했고, MySQL 집합에는 `point`와 `polygon`이 있습니다 — PostgreSQL도 전혀 다른 타입에 같은 이름을 씁니다. 그래서 PG `point`가 `binary` 종류로 떨어져 `encode(col, 'hex')`를 렌더했고, 이는 소스 `point`에도 text 타깃에도 없는 함수입니다: 실제 `run_validation`으로 `csum=None, ERROR=UndefinedFunction`으로 측정됐습니다. `money`는 같은 형태의 다른 렌더 — 타깃이 numeric이라 분기는 맞지만 `round(money, integer)`도 없습니다. Full Load는 둘 다 정확히 이관하므로 **데이터는 있는데 검증만 불가능**했고, cut-over 게이트가 errored 테이블에 (올바르게) 차단하므로 **영구 막다른 길**이 되어 운영자를 Fast sweep이나 ROW_COUNT로 밀었습니다 — 비교하지 않은 컬럼에 대해 clean을 보고할 수 있는 유일한 경로입니다. 이제 spatial 분기는 MySQL 전용이고, 해석되지 않은 PG 타깃 타입은 MySQL 타입 맵 대신 Schema Conversion 자신의 치환에서 파생되며, numeric 분기는 `(col)::numeric`으로 캐스트합니다(진짜 numeric에는 no-op). 라이브 PostgreSQL 17.11과 라이브 DSQL에서 측정: 소스 `('(1,2)'::point)::text` → `(1,2)`, 타깃 `('(1,2)'::text)::text` → 동일 바이트; `money`는 양쪽 `12.340000`. **MySQL 소스 마이그레이션의 렌더 SQL은 바이트 동일합니다** — 캐스트를 PG 소스로 게이트했습니다. "동등"보다 "불변"이 지키기 싼 속성입니다.

### 수정 — 자기 측정값과 모순되던 화면

- **CDC 모니터가 살아있는 변경 스트림과 완전히 멈춘 sink 위에 가장 강한 all-clear를 렌더했습니다.** idle 판정과 stall 탐지가 **같은 0.1 rec/s 임계값**에 걸려 같은 대역에서 함께 멀고, 배포된 5분 heartbeat가 거기서 source rate의 실제 바닥이라 임계값을 낮출 수도 없습니다. 라이브 측정: 72초에 변경 6건 → source 0.06 rec/s인데 UI는 초록 *"No changes flowing — pipeline idle"* 과 *"Caught up — no replication lag"* 를 **그 rate를 보여주는 자기 게이지 바로 위에** 렌더했습니다. 더 나쁜 건, 소스는 생산 중인데 sink가 **아무것도** 적용하지 않는 전면 복제 중단도 같은 대역에 들어가 동일한 초록을 렌더했다는 점입니다. cut-over 타이밍을 정할 때 읽는 바로 그 표시입니다. 이제 각 줄이 **측정값과 배제할 수 없는 것**을 말하고(*"At or below the idle floor (0.06 rec/s in, 0.00 rec/s out) — up to ~6 changes/min is indistinguishable from drained"*), lag 카드는 *"Caught up"* 대신 *"No replication-lag datapoint in the recent window — the sink reports lag only while it is applying"*, 톤은 초록이 아닌 중립, 툴팁도 idle을 배수의 증거로 제시하지 않습니다. 0.03 rec/s(= 실제 변경 스트림)에 *"pipeline idle"* 을 단정했던 테스트가 그 자체로 결함이었고, 이제 정직한 문구와 **정지한 sink** 사례를 고정합니다.
- **Stop CDC가 *"You can stop and restart as often as you like"* 라고 했지만, PostgreSQL에서는 유지된 복제 슬롯이 멈춰 있는 동안 소스 WAL을 계속 고정합니다.** 커넥터 설정이 의도적으로 `slot.drop.on.stop=false`입니다 — 그게 위치가 살아남는 **이유**입니다 — 그러나 비활성 슬롯도 `restart_lsn` 이후 모든 WAL 세그먼트를 보유하며, PostgreSQL 기본값 `max_slot_wal_keep_size = -1`(라이브 소스에서 측정)에서는 서버 측 회수가 **전혀 없습니다**. 슬롯 상태를 경고하던 유일한 자리는 정확히 이 상태에서 도달 불가였습니다 — CDC가 **스트리밍 중일 때만** 렌더되기 때문입니다. 이제 다이얼로그가 PG 한정 문단으로 슬롯·무한 보유·이를 해제하는 유일한 조치(Delete CDC infrastructure)를 명시하고, 초대 문구는 *"Restart as often as you like — but do not LEAVE it stopped."* 로 한정됩니다. MySQL 문구는 바이트 동일입니다: binlog 보유는 소스 자신의 정책이고 이 툴이 쥔 슬롯이 아닙니다. 슬롯 읽기는 이제 **고정 중인 WAL 바이트**도 보고합니다 — 이미 `restart_lsn`을 읽고 쓰지 않던 **기존 `SELECT` 한 번** 안에서 계산하며, **임의 임계값 없이** 사실로만 제시합니다. 스트림이 살아있는 동안 보유 바이트가 늘어나는 것은 정상이고, 절대 경보선은 추측을 한계처럼 제시하는 일이 됩니다.

### 수정 — 데이터 손실을 "괜찮다"고 말하던 사전 점검

- **CDC 컬럼 점검이 `bit`/`bit varying` 세 선언 형태를 "carries fine"이라고 말했지만 사실이 아닙니다.** `bit`/`varbit`를 **배열 원소일 때만** 문제로 봤고, 주석은 스칼라 bit/varbit가 "정상 복제된다"고 단언했습니다. 배포된 sink를 상대로 라이브 측정한 결과 **네 폭 대역 중 셋이 데이터를 잃습니다**: **길이 미지정**(`atttypmod = -1`, Debezium이 2147483647비트로 보고) 또는 **65535 초과**는 타깃이 저장할 수 없는 폭이라 sink가 거부해 **행 전체가 dead-letter**; **폭 ≤ 1**(맨 `bit`, `bit(1)`, `bit varying(1)`)은 Debezium이 1비트 컬럼을 Connect BOOLEAN으로 매핑해 소스와 Full Load가 `1`/`0`을 렌더하는 자리에 `true`/`false`로 도착; **`bit varying(n)` 2..65535**는 Bits 페이로드에 값별 길이가 없어 `n`보다 짧은 값이 앞에 0을 얻습니다. n ≥ 2인 `bit(n)`만 정확합니다. **어느 것도 sink에서는 어떤 플러그인 버전으로도 고칠 수 없습니다** — 와이어가 실제 PostgreSQL `boolean`과 구분되지 않는 맨 boolean을 나르고, 바이트에 길이가 없습니다 — 그래서 사전 점검이어야 합니다. 상한은 Java 소스를 읽는 테스트로 sink의 `MAX_STORABLE_BIT_LENGTH`에 고정해 둘이 드리프트할 수 없게 했습니다. 옛 동작을 **고정하고 있던 테스트**는 제거했습니다.
- **같은 점검이 테이블 전체 손실을 과장했습니다.** *"EVERY insert, update and delete on this table dead-letters … nothing reaches the target"* 라고 했지만, 라이브에서 문제 컬럼을 NULL로 두는 행은 **정상 착륙**합니다 — sink의 변환기는 non-NULL 값에만 도달합니다. 이제 *"every insert, update and delete that POPULATES this column"* 이라고 하고 테이블 전체가 아닐 수 있음을 명시해, 과장된 차단 문구 때문에 캡처에서 테이블을 통째로 빼는 일을 막습니다. (*"for the jsonb target column"* 도 타깃이 text인 스칼라에는 틀렸습니다.)

## v0.1.557

라이브 PostgreSQL 17.7 -> MSK -> Aurora DSQL 파이프라인을 실제로 돌리고 각 발견을 적대적으로 검증해 찾은 8건입니다. 그중 다섯은 **false MATCH** 경로 — 데이터가 다른데 Validation이 동일하다고 보고하는 것 — 이고, cut-over 게이트가 그 판정을 읽습니다.

### 수정 — Validation이 다른 데이터를 MATCH로 보고할 수 있었습니다

- **Validation이 양쪽을 Step-1 Evaluation 컬럼 목록으로 렌더해서, Step-1 이후 소스에 추가된 컬럼을 어느 쪽도 비교하지 않았습니다.** 툴 자신의 `run_validation`과 실제 cut-over 게이트로 측정: 소스의 `b` 컬럼이 인벤토리에 없으면 양쪽 체크섬이 모두 `987905485956210544` → `matched=True`, `release=clean`인데 타깃의 `b`는 전부 NULL이었습니다. CDC 중에는 툴 자신의 드리프트 복구 안내를 따라가면 도달하고, **Full Load 전용** 실행에서는 dead letter도 배너도 전혀 없습니다. 이제 Validation이 소스의 현재 컬럼 집합을 읽고, 비교가 본 적 없는 컬럼이 있으면 그 이름을 밝히며 테이블을 **`unverified`**로 등급합니다 — 절대 `matched`가 아닙니다. 이 읽기에는 **추가 비용이 없습니다**: numeric 스케일 게이트가 이미 테이블당 돌리던 카탈로그 읽기 한 번이 두 검사를 함께 담당합니다(읽기 횟수를 세는 테스트로 고정). 역방향(카탈로그가 반환하지 않는 인벤토리 컬럼)은 **의도적으로 보고하지 않습니다**: 권한 필터된 MySQL `information_schema`는 부분집합을 반환해 소스 `DROP COLUMN`과 구분되지 않으므로 보고하면 오경보가 되고, 그 방향은 이미 스스로 fail-closed입니다.
- **체크섬의 numeric `to_char` 마스크가 `10^65`에서 `####`로 넘쳐, 같은 부호의 큰 값이 모두 동일하게 해시됐습니다.** 같은 값이 **하나도 없는** 두 테이블이 모두 `1731913885547001690`이었습니다. 변환기가 `numeric(80,0)`/`numeric(100,10)`을 그대로 통과시키고(클램프는 정밀도 1000 초과에서만 발동) Aurora DSQL이 그 자릿수를 정확히 저장하기 때문에 도달합니다. 이제 마스크를 없애고 `round(col, s)::text`가 스케일을 고정하며 `numeric_out`이 어떤 정밀도에서도 정확한 자릿수를 냅니다. 114쌍 스윕(`NaN`, ±`18446744073709551615`, `10^63..10^66`, 64/65/66-나인 × 스케일 0/2/4/6/30/**-2**)에서 옛 렌더링과 31쌍이 다르고 **그 전부가 `|round(v,s)| >= 10^65`** — 바뀐 건 false MATCH 구간뿐입니다. 뒤 0 패딩은 보존되고(`round(0.5,6)::text` → `0.500000`, 양쪽 엔진 동일) 추가 스캔 없이 약 4–6배 빠릅니다. MySQL 소스는 애초에 영향이 없었습니다(`DECIMAL`이 65에서 멈춤).
- **체크섬이 양쪽을 Step-1 선언 스케일로 반올림해, 소스 컬럼의 스케일이 늘어나면 반드시 같아졌습니다.** 소스 `numeric(12,4)` 1.2345 대 타깃 `numeric(12,2)` 1.23이 양쪽 모두 `2173333018188135561` — 3행 중 2행이 다른데 MATCH, 에러도 dead letter도 없고, CDC 없이 Full Load 경로만으로 도달합니다. 이제 렌더 스케일이 소스 타입의 신선한 읽기에서 옵니다. 의도적 반올림은 그대로여서, 툴 자신이 클램프한 타깃 스케일은 여전히 같게 비교됩니다.
- **`extra_float_digits`만 PostgreSQL 소스 세션에 고정돼 있지 않았고, 체크섬이 로더의 손실 있는 표현식을 재사용해 그 손실이 MATCH로 보고됐습니다.** float 배열은 `CAST(to_jsonb(col) AS text)`로 읽습니다. 소스가 낮춰진 값을 상속하면(RDS/Aurora는 -15..3을 허용, 파라미터 그룹으로 설정 가능) 들어오는 길에 절단됩니다. `-5`에서 측정: `12345.6789012345` → `12345.6789`. 이제 `3`으로 고정합니다. 양수 값은 모두 PostgreSQL의 최단 왕복 출력을 선택하므로 타깃의 설정과 무관하게 일치합니다.
- **float 컬럼이 CHECKSUM에서 아예 제외돼 있어** float 차이가 보이지 않았습니다. 이제 PostgreSQL 소스에 대해 양쪽 엔진에서 동일함을 측정한 렌더링으로 비교합니다. 이것이 `NaN`/`±Infinity` 손상을 **감지되게** 만듭니다: Kafka Connect 자신의 `JsonConverter`가 올바른 와이어 문자열 `"NaN"`을 sink가 보기 전에 `0.0`으로 바꾸므로 어떤 sink 변경으로도 복구할 수 없습니다 — 정직한 해법은 복구 가능한 척이 아니라 fail closed입니다. `-0.0`은 여전히 감지 불가이며 그렇게 문서화했습니다: `to_jsonb`가 양쪽에서 부호 있는 0을 모두 `0`으로 렌더하고 Aurora DSQL은 저장된 `-0.0`을 `0`으로 정규화하므로, 여기서 불일치를 내면 영구적 거짓이 됩니다.

### 수정 — 조용한 CDC 실패

- **캡처된 테이블의 소스 `TRUNCATE`가 어디로도 복제되지 않고 어디에도 드러나지 않았습니다.** Debezium의 `skipped.operations` 기본값이 `t`이고(배포된 jar의 필드 설명에서 직접 확인) cdc-stack은 그 키를 설정한 적이 없습니다. 앞뒤로 대조 INSERT를 두고 측정: 대조는 둘 다 타깃에 도착했고 TRUNCATE는 **레코드를 전혀 만들지 않았으며**(해당 분의 poll/write 비율 0, 로그 0줄) 테이블은 소스 1행 대 타깃 10행으로 끝났습니다. 이제 템플릿이 PostgreSQL 소스에서 truncate를 방출하고, sink가 TRUNCATE를 **이름으로** 밝히며 dead-letter합니다: Aurora DSQL에는 `TRUNCATE`가 없어 올바른 적용이 없고, 타깃은 잘린 행을 그대로 보유하며, 복구는 **Drop & reload**입니다(upsert 전용 reload는 소스에 없는 행을 제거할 수 없습니다). sink 분기가 없으면 이벤트가 delete 경로로 떨어져 *"Cannot build DELETE ... no primary key"*로 dead-letter됐습니다 — 엉뚱한 것에 대해 큰 소리를 내는 셈입니다. **MySQL은 변경하지 않았고 이는 부재가 아니라 알려진 갭입니다**: MySQL 플러그인은 `debezium-connector-binlog-2.7.4.Final.jar`를 싣고 있고 그 바이트코드가 같은 기본값으로 truncate 방출을 게이트하므로 MySQL 소스도 같은 방식으로 눈이 멉니다. 그 경로는 라이브 MySQL 소스로 검증되지 않아 블록을 바이트 동일하게 두고 테스트로 울타리를 쳤습니다.
- **소스 커넥터의 컬럼별 값 변환 실패가 그 컬럼을 조용히 NULL로 전달했습니다.** `NaN`을 담은 `numeric`과 `bit(n)[]` 컬럼이 각각 컬럼명을 담은 ERROR를 남기고 비어서 도착했습니다. 행은 **도착했고** dead-letter는 없었으며 CHECKSUM만이 볼 수 있었습니다. 이제 모니터가 그 줄을 읽어 테이블·컬럼·타입을 이름으로 보고합니다. 의도적으로 **dead letter가 아니고** **스키마 드리프트 종류도 아닙니다**: 그 행들은 타깃에 있고, 격리로 세면 cut-over 판단이 의존하는 바로 그 숫자가 부풀기 때문입니다. 실제 캡처 로그 33,812건으로 검증 — ERROR 18줄이 6개 distinct 컬럼으로 파싱되고, 두 파서는 증명 가능하게 배타적이며, 두 읽기가 각자의 위치를 유지해 서로의 미확인 줄을 건너뛸 수 없고, 레코드는 (테이블, 컬럼, 타입)만 담아 어떤 값도 UI나 영구 로그에 닿을 수 없습니다.
- **ADD COLUMN 드리프트에 대해 툴이 권했던 복구가 그것을 고칠 수 없었고, replace 변형은 치유된 컬럼을 파괴했습니다.** 테이블별 Reload는 드리프트 이전 컬럼만 복사하고 `SKIP_EXISTING`은 기존 행을 다시 쓰지 않으므로, dead-letter된 UPDATE는 Reload로 **아예 도달 불가**였습니다. 이제 안내가 무엇이 무엇을 실제로 복구하는지 정확히 말하고, replace는 변환에 없는 컬럼을 타깃이 가지고 있으면 운영자가 손으로 추가한 컬럼을 조용히 버리는 대신 **거부**합니다. **의도적으로 추가하지 않은 것**: opt-in 덮어쓰기 reload 모드 — Aurora DSQL의 다중행 `INSERT ... ON CONFLICT`(충돌하지 않는 행을 조용히 건너뜀)를 핫 패스에 올려 더 작은 결함을 고치려고 최악의 결함 등급을 감수하는 일이 되고, `Drop & reload`가 이미 dead-letter된 UPDATE를 복구합니다. Full Load 로더는 바이트 동일합니다: 재개는 여전히 미완 PK 범위만 다시 돌며, 실제 적재 중 취소로 라이브 검증했습니다.

### 추가

- **CDC가 나를 수 없는 컬럼을 이름으로 알려주는 사전 점검** — 과금되는 인프라가 생기기 전에. PostgreSQL 소스에서 `interval[]`, `varbit[]`, `money[]`, `xml[]`, `point[]`, `name[]`, `tsvector`는 모든 변경 이벤트에서 빠지고, `bit(n)[]`는 변환이 실패하며, `timetz[]`·무제약 `numeric[]`·`bytea[]`는 행 전체를 dead-letter합니다. 모두 Full Load는 정확히 적재하므로 차이는 CDC로 들어온 행에만 존재합니다. 의도적으로 비차단 WARN입니다: FAIL이면 그 컬럼들을 정확히 나르는 Full Load까지 막고, UI에는 해소 수단이 없습니다. 다차원 배열은 점검하지 않고 문서화했습니다 — `attndims`는 *선언* 차원일 뿐이고 PostgreSQL이 양방향 모두 강제하지 않아, 실제 2-D 값을 놓치면서 1-D만 담은 컬럼에 오발합니다.
- sink 플러그인 **v46 → v47**. 기존 cdc-stack에는 **Delete + Deploy CDC infrastructure**가 필요합니다: `Start CDC`는 플러그인을 재등록하지 않고, `skipped.operations` 변경이 어차피 소스 커넥터를 교체하므로 둘은 같은 한 번의 재배포입니다.

## v0.1.556

### 수정

- **길이 없는 PostgreSQL `bit varying` 컬럼이 CDC sink 태스크를 곧바로 죽일 수 있었고, dead-letter 큐가 구조적으로 잡을 수 없었습니다 — 커넥터는 RUNNING을 보고하는데 복제는 멈췄습니다.** 이런 컬럼은 `atttypmod = -1`이라 Debezium `Bits` 스키마에 실제 컬럼 폭이 아닌 `length`가 실립니다. sink는 비트 문자열을 **그 선언 길이까지** 앞에 0을 채워 맞추므로 `String.repeat`에 수 기가바이트 배열을 요구했고, JVM이 `OutOfMemoryError: Requested array size exceeds VM limit`를 던졌습니다. `OutOfMemoryError`는 `Exception`이 아니라 **`Error`**이므로 `errors.tolerance=all`과 dead-letter 큐가 **보지 못합니다**: 태스크가 *"will not recover until manually restarted"*와 함께 죽고, 그 태스크가 담당한 Kafka 파티션 전체의 소비가 중단되며 복제가 정지했습니다. 2026-09-27 Aurora PostgreSQL 17.7 소스에서 실제 관측됐고, 커넥터 MCU를 올려도 일부 파티션만 진행되며 OOM이 계속 재발했습니다. 이제 sink는 Aurora DSQL의 문서화된 `character varying` 한계(65535 바이트)를 넘는 선언 길이를 **컬럼 타입과 조치 방법을 명시한 dead-letter**로 거부합니다 — 그보다 긴 비트 문자열은 어떤 경우에도 변환된 타깃 컬럼에 저장할 수 없으므로 타깃이 받아줄 값을 거부하는 일은 없고, 복구·건너뛰기 불가한 `Error`가 평범한 dead-letter로 바뀝니다. 음수 선언 길이도 같이 거부합니다. 해당 컬럼에 명시적 폭을 주거나(`bit varying(n)`), 캡처에서 제외하거나, 그 테이블은 Full Load만으로 이관하세요. **v0.1.555가 만든 결함이 아닙니다** — 이 코드는 그보다 앞서 있었고, v0.1.555의 배열 작업이 테스트 중 `varbit` 컬럼을 이 경로 앞에 놓았을 뿐입니다. 가드를 제거하면 테스트가 실패하는 게 아니라 **테스트 JVM이 동일한 메시지로 죽는** 테스트로 고정했습니다.
- **플러그인 `v45` → `v46`.** 이미 배포된 cdc-stack은 가져가지 못합니다: `Start CDC`는 플러그인을 재등록하지 않으므로 기존 파이프라인에는 **Delete CDC infrastructure** 후 **Deploy CDC infrastructure**가 필요합니다.

### 알려진 제약 (라이브 실측으로 v0.1.555 내용 정정)

라이브 PostgreSQL 17.7 → MSK → Aurora DSQL 파이프라인에서 확인했습니다. 모두 **행은 도착하고 dead-letter도 나지 않으므로**, Validation의 CHECKSUM만이 차이를 드러냅니다:

- **다차원 배열은 조용히 NULL로 평탄화됩니다.** 소스 `int[][]` `{{1,2},{3,4}}`(`to_jsonb`는 `[[1, 2], [3, 4]]`)가 `[null, null]`로 도착합니다.
- **`NaN` 원소 하나가 numeric 배열 전체를 잃게 합니다.** `numeric[]`은 물론 `numeric(p,s)[]`에도 `NaN`이 있으면 소스 커넥터의 배열 읽기가 실패(`Failed to read value of array`)해 컬럼이 NULL로 도착합니다. v0.1.555는 이를 미검증으로 남기고 "null 원소를 전달"할 것으로 추정했는데, 실제는 그보다 나쁩니다.
- **`bit(n)[]`는 "스키마가 만들어지지 않는 타입들"과 다른 그룹입니다.** 필드는 존재하고 소스 커넥터의 *변환*이 실패해(`Failed to properly convert data value ... Failed to read value of array`) 컬럼이 NULL로 도착합니다. v0.1.555는 이를 `interval[]`/`varbit[]`/`money[]`/`xml[]`/`point[]`/`name[]`와 한 묶음으로 적었지만 기전이 다릅니다.
- 진짜 복제 불가인 6종은 **확인됐습니다**: `interval[]`, `varbit[]`, `money[]`, `xml[]`, `point[]`, `name[]`는 각각 `No converter found for column ... The column will not be part of change events for that table`를 남기고 NULL로 도착합니다. (`tsvector`도 동일.)
- **소스에 컬럼을 추가하면 그 테이블의 복제가 전면 중단됩니다** — 타깃에 그 컬럼이 생길 때까지. sink는 after-image의 모든 필드를 INSERT에 나열하므로, DSQL 테이블에 없는 컬럼이 소스에 있으면 그 테이블의 **모든** 변경이 `42703`으로 dead-letter됩니다. 순서가 중요합니다: 추가는 타깃 먼저, 삭제는 소스 먼저.
- 정상 동작 확인(조치 불필요): 시간 범위 가드는 BC 날짜·연도 10000 이상·`±infinity`에 대해 문제 값을 명시하며 정확히 발동하고, `inet[]`·`uuid[]`·`text[]`는 정확히 복제되며, 문제 배열 컬럼이 모두 NULL인 행은 정상 도착합니다(가드는 컬럼 단위가 아니라 **값 단위**).

## v0.1.555

### 수정

- **PostgreSQL CDC가 배열 컬럼을 Full Load가 적재한 것과 다른 형태로, 조용히 기록했습니다 — 모든 시간·JSON·부동소수 원소 타입에서.** v0.1.547의 sink(플러그인 v44)는 배열 컬럼을 `jsonb`로 바인딩해 dead-letter를 멈춘 것은 맞지만, 각 **원소**를 그 **Java 클래스**로 렌더했고, 이름 기반 타입 변환 **이전의 raw Debezium 값**에서 동작합니다. 배포된 `time.precision.mode=adaptive_time_microseconds`에서 `timestamp[]` 원소는 epoch 마이크로초 `Long`, `date[]`는 epoch 일수, `time[]`은 자정 이후 마이크로초로 도착하므로 전부 "숫자" 분기에 걸려, PostgreSQL `to_jsonb`가 인용된 ISO 문자열을 쓰는 자리에 **맨 JSON 숫자**가 기록됐습니다. 라이브 PostgreSQL 17.11 실측: `["2026-01-02T03:04:05.678"]` vs `[1767322445678000]`, `["2026-01-02"]` vs `[20455]`, `["03:04:05.678"]` vs `[11045678000]`. `timestamptz[]`는 `to_jsonb`의 `+00:00` 자리에 Debezium의 `Z`를, `json[]`/`jsonb[]`는 문서를 임베드하지 않고 **문자열로 인용**했으며, `float8[]`/`float4[]`는 Java `toString` 숫자를 썼습니다(PostgreSQL이 `[1]`·평문 숫자를 쓰는 자리에 `[1.0]`·`[1.0E30]`). 이 전부가 Aurora DSQL이 받아들이는 유효한 `jsonb`라서 쓰기는 **성공**했고 어디에도 드러나지 않았습니다 — Validation CHECKSUM만이 볼 수 있었고, 그때는 이미 타깃에 잘못된 바이트가 들어 있습니다. 이제 sink는 원소의 Debezium **논리 타입**으로 분기하므로 시간·JSON 경우가 정확히 렌더되고, 부동소수 렌더러는 PostgreSQL의 최단 왕복·비과학 표기를 재현합니다(퍼즈 검증: `float8`/`float4` 46,340개 중 46,340개가 컴파일된 sink를 통해 바이트 동일, 기대값은 PostgreSQL이 계산; 배열 사례 31개 중 31개도 바이트 동일, 기대값 역시 손으로 쓰지 않고 PostgreSQL이 계산).
- **변경 이벤트에서 `to_jsonb` 텍스트를 복원할 수 없는 원소 타입은 근사하지 않고, PostgreSQL 타입명을 밝히며 dead-letter합니다.** dead-letter는 복구 가능하지만, 사용자가 볼 수 없는 잘못된 값은 복구 불가입니다. `timetz[]` — Debezium `ZonedTime`은 이미 UTC로 정규화하며 `to_jsonb`가 보존하는 오프셋을 버립니다(실측 `["03:04:05.678+09"]`, 세션 `TimeZone`에 영향 없음). 정밀도·스케일 미선언 `numeric[]` — Debezium이 sink 이전에 뒤 0을 제거하므로 `to_jsonb`가 출력하는 표시 스케일이 이미 사라졌습니다(PostgreSQL은 `1.50`, 이벤트는 `1.5`). `numeric(p,s)`로 선언하면 정확히 복제됩니다. `bytea[]` — 표기가 **소스**의 `bytea_output` 설정에 달렸고 이벤트가 그것을 전달하지 않습니다. 연도 0001–9999 범위를 벗어난 `date`/`timestamp`/`timestamptz` — Debezium이 `infinity`를 평범한 epoch 값으로 인코딩해 진짜 먼 미래 날짜와 구분되지 않습니다. 그리고 자정 이후 마이크로초 표현이 없는 `time '24:00:00'`.
- **플러그인 `v44` → `v45`.** 이미 배포된 cdc-stack은 이 변경을 가져가지 못합니다: `Start CDC`는 플러그인을 재등록하지 않으므로 기존 파이프라인에는 **Delete CDC infrastructure** 후 **Deploy CDC infrastructure**가 필요합니다. MySQL 소스는 영향이 없고 그것이 증명 가능합니다 — 배열 분기는 PostgreSQL 소스 커넥터로 게이트되고, MySQL 값 변환기는 배열 스키마를 아예 만들지 않습니다.

### 알려진 제약 (이번에 문서화, 새로 생긴 것 아님)

- `interval[]`, `varbit[]`, `bit(n)[]`, `money[]`, `xml[]`, `point[]`, `name[]`은 **PostgreSQL CDC로 복제 자체가 불가능**합니다: Debezium PostgreSQL 커넥터가 스키마를 만들지 않아 sink가 보기 전에 필드가 변경 이벤트에서 사라집니다. Schema Conversion은 여전히 `jsonb`로 매핑하고 Full Load도 적재하므로, CDC로 들어온 행에서는 해당 컬럼이 NULL입니다.
- 다차원 배열(`int[][]`)은 PostgreSQL이 `integer[]`로 보고하고 Debezium이 1차원으로 평탄화하면서 진짜 NULL과 구분되지 않는 `null` 원소를 보냅니다. 차원 정보는 소스에서만 알 수 있습니다.
- `oid[]`는 `to_jsonb`가 `["42"]`(인용된 문자열)로 쓰지만 이름 없는 64비트 정수 배열로 도착해 `int8[]`과 구분되지 않습니다.
- Full Load의 소스 세션이 `extra_float_digits`를 고정하지 않아, 기본값보다 낮게 설정된 소스는 sink가 이제 정확히 재현하는 `float8` 텍스트를 이동시킵니다.

## v0.1.554

### 수정

- **PostgreSQL 소스에서 publication/복제 슬롯 사전 점검이 모든 `Full load + CDC` 세션에 대해 죽어 있었습니다 — 6가지 등급 상태가 전부 하나의 SKIP으로 뭉개졌습니다.** 게이트 `provisions_replication`이 프로비저닝 *구성*만으로 파생되어(`_pg_cdc_handoff_stack(...) is not None`) 세션 내내 참으로 유지됐고, 그래서 로드가 이미 끝난 뒤에도 "이 실행이 객체를 만든다"고 계속 주장했습니다 — `Full load only`를 돌린 뒤 타일을 바꿔 CDC를 추가하는 사용자에게는 **영원히 만들지 않을** 것을 주장한 셈입니다. 억제된 상태 중 둘은 재스냅샷으로도 **복구되지 않습니다**: 선택한 테이블을 누락한 publication, 그리고 INSERT/UPDATE/DELETE 중 일부만 발행하도록 좁혀진 publication. 바로 커넥터가 RUNNING이라고 보고하면서 해당 테이블·변경 유형을 아무것도 복제하지 않는 상태이며, 점검 자신의 구제책이 "보이는 실패보다 더 나쁘다"고 부르는 실패 양상입니다. 억제는 `_render_gapless_choice`도 도달 불가로 만들었습니다(트리거가 재스냅샷으로 해결 가능한 FAIL이기 때문). 이제 게이트는 **일관성 지점을 아직 지나지 않았을 것**(watermark 없음)도 함께 요구합니다: watermark가 있다는 것은 로드가 이미 결정했다는 뜻이므로 그 행은 소스를 상대로 등급이 매겨져야 합니다. watermark가 없는 세션은 의도적으로 SKIP을 유지합니다 — 그 상태에서는 "로드가 아직 올 것"과 "영원히 오지 않을 것"을 구분할 수 없고, 추측하면 툴 자신이 권하는 로드 **중** CDC 인프라 배포 흐름을 다시 막게 됩니다(v0.1.509/510 회귀).
- **기록된 복제 슬롯이 소스에서 사라진 `snapshot.mode=never` 시작이 재스냅샷으로 해결된다고 말하는 비차단 WARN으로 등급됐습니다 — 실제로는 해결되지 않고, Full Load 이후 변경이 조용히 유실됩니다.** 이 상태는 아무 문제가 없어도 도달합니다: CDC 제거가 슬롯을 드롭하고, 너무 오래 보유된 슬롯은 PostgreSQL이 `wal_status='lost'`로 무효화합니다. watermark에 슬롯 이름이 남아 있어 시작은 `never`로 구성되는데, `never`는 스냅샷을 **하지 않습니다** — 그래서 Debezium이 **현재** WAL 위치에 대체 슬롯을 만들고 거기서부터 스트리밍하여, Full Load의 일관성 지점부터 그 순간까지의 모든 변경을 RUNNING을 보고하면서 건너뜁니다. 이제 이 행은 무엇이 건너뛰어지는지 명시하고 실제 두 경로(`Full load + CDC`로 Full Load를 다시 돌려 새 일관성 지점을 만들거나, 선택한 모든 테이블을 재스냅샷하도록 선택)를 제시하는 차단 FAIL이며, `pg_replication_objects_blocker`가 Start에서 이미 거부하는 것과 일치합니다. 재스냅샷이 실제로 일어나는 시작에는 기존 WARN(재스냅샷 안내 포함)을 유지합니다.
- **지출 전 Deploy 프로브가 늦은 거부의 대가가 가장 큰 상태를 건너뛰었습니다.** `pg_objects_required_before_deploy`는 watermark에 슬롯 이름이 기록돼 있으면 False를 반환했는데, 이 실행이 만든 슬롯은 아직 있을 것이라는 가정이었습니다. 위 수정과 합쳐 보면 바로 그 가정이 깨지는 지점입니다: 사용자는 약 5분의 과금되는 MSK Serverless 생성을 지불하고 Start에서야 거부를 만났습니다. 이제 프로브는 로드가 일관성 지점에 도달한 **모든** 실행에서, 어떤 타일이 선택돼 있든 실행됩니다. watermark가 없는 새 세션은 여전히 프로브하지 않습니다 — 그것이 로드 중 배포 흐름이고 막으면 위의 회귀가 됩니다. 잔여 노출은 해당 함수 독스트링에 기록했습니다.

## v0.1.553

### 수정

- **PostgreSQL 소스에서 두 화면이, 실제로는 RE-SNAPSHOT하는 CDC 시작을 "RESUME"이라고 알려주고 있었습니다.** `snapshot.mode`는 이번 실행의 Full Load 워터마크에 **기록된** 복제 슬롯으로 결정되며(`pg_snapshot_mode`), 소스에 우연히 남아 있는 슬롯으로 결정되지 않습니다. 그래서 두 화면 모두, 실제로는 선택된 모든 테이블을 스트리밍 파이프라인으로 다시 읽는(벌크 로더보다 대략 한 자릿수 느립니다) 상태에서도 무중단 핸드오프를 약속했습니다. (1) 마이그레이션 타입 타일의 "이럴 때 선택" 문구는 카드에서 마지막으로 남은 엔진 무관 문자열로, *"이미 로드된 타깃에 스트리밍을 재개/연결할 때 선택"*이라고 적혀 있었습니다 — MySQL에서는 사실이지만(워터마크의 binlog 좌표로 커넥터를 시드), PostgreSQL에서 슬롯이 기록돼 있지 않은 "이미 로드된 타깃"은 이 모드가 감당할 수 없는 바로 그 경우입니다. 이 문구는 타일에서 **권유**를 하는 유일한 문장이므로, blurb와 요구사항 문구가 이미 말한 내용을 되풀이하는 대신 대안을 제시합니다("Full load + CDC"로 다시 로드하는 쪽이 이 모드의 재스냅샷보다 빠릅니다). MySQL 문구는 바이트 동일하며 나머지 두 타일은 두 엔진 모두에서 그대로입니다. (2) 사전 점검 항목 "CDC's publication and replication slot exist on the source"의 PASS는 *"replication slot "x" is present, so CDC can resume from it"*으로 끝났는데, 이는 프로브가 **발견한** 슬롯을 근거로 한 문장이었습니다. 이제 둘 중 무엇이 일어나는지 명시합니다: `snapshot.mode=never`이면 그 슬롯에서 resume하며 아무 테이블도 다시 읽지 않고, `snapshot.mode=initial`이면 이미 스트리밍한 적이 있는 파이프라인은 MSK에 커밋된 오프셋에서 이어가고 최초 시작이라면 선택된 모든 테이블을 먼저 스냅샷한다고 — 비용과 함께, 어느 경우에도 손실은 없다는 점을 덧붙여 설명합니다. 등급은 경고가 아니라 그대로 PASS입니다. 소스에는 빠진 것도 고칠 것도 없고, 원인별 안내와 해결 방법은 이미 CDC 시작 카드(순수 검사와 달리 커밋된 오프셋을 볼 수 있는 화면)에 있기 때문입니다. 단독 CDC-only 시작을 경고하지 않는 Deploy 대화상자의 기준과도 일치합니다.
- **같은 사전 점검 항목이, 객체를 생성하는 모드에서 거짓일 수 있는 사실을 단정하고 있었습니다: "Full Load creates the publication and replication slot at the snapshot LSN for this run, so they must not exist beforehand."** `Full load + CDC` 타일에서 이 항목은 바로 그 문장과 함께 SKIP됩니다 — 그런데 **그 타일에서도 Full Load 없이 Start CDC에 도달할 수 있습니다**(Start를 로드에 게이트하는 처리가 없습니다). 그런 세션에서는 실행되지도 않은 로드를 단정하는 셈입니다. 또한 "미리 존재해서는 안 된다"는 정상 경로에서도 요구사항이 아니었습니다: 로드는 테이블 집합이 일치하는 publication은 **재사용**하고, 같은 이름의 오래된 복제 슬롯은 **드롭**합니다. 이 항목은 의도적으로 SKIP을 유지합니다 — 워터마크가 없으면 "로드가 아직 올 예정"과 "로드는 없을 것"을 구분할 수 없고, 그 추측으로 게이트하면 도구 스스로 권장하는 "로드 **중** CDC 인프라 배포" 흐름을 다시 막게 됩니다(v0.1.509/510 회귀). 바뀐 것은 주장입니다: 이제 조건("로드가 실행되기 전까지는 부재가 기대 상태")을 서술하고, 로드를 건너뛰는 경로의 게이트로 Start CDC를 지목합니다.
- **선지출 Deploy 게이트 주변 주석이 "publication 부재가 차단한다"고 주장하고 있었습니다.** v0.1.507 이후로는 사실이 아닙니다: `snapshot.mode=initial`이면 커넥터 설정이 `publication.autocreate.mode=filtered`를 파생시켜 커넥터 자신의 DB 사용자가 publication을 만들므로, publication 부재 + 슬롯 부재는 **차단하지 않습니다** — `pg_objects_required_before_deploy`가 True를 반환하는 모든 상태에서 그렇고, "운영자가 MSK Serverless 비용을 지불하고 Start CDC가 거부한다"고 적혀 있던 `Full load only` 완료 후 combined 전환 경우도 포함됩니다. 주석은 이제 이 프로브가 실제로 무엇에 걸리는지(존재하지만 사용할 수 없는 객체, 또는 `never` 모드 시작이 재개하려는 부재 슬롯)를 말하고, 검토 후 의도적으로 게이트하지 않은 잔여 노출도 기록합니다: 로드 시작 전에 배포하는 combined 세션은 프로브되지 않으므로 이전 실행이 남긴 같은 이름의 오래된 publication을 지출 후에 만나게 되며, 그때는 Full Load 자신이 올바른 조치와 함께 거부합니다. 동작 변경은 없습니다.

## v0.1.552

### 수정

- **CDC 인프라 삭제가 아예 실패했습니다: `AttributeError: 'SecretValue' object has no attribute 'strip'`.** teardown은 복제 슬롯을 드롭하기 위해 세션 자신의 소스 자격증명을 읽습니다 — IAM 부여가 필요 없는 유일한 자격증명 경로입니다 — 그런데 `session.source_password`는 `SecretValue`이고, 이 타입의 존재 이유가 바로 **`str`처럼 동작하지 않는 것**입니다(`reveal()`만 노출해서 자격증명이 실수로 로그 줄에 보간되지 않게 합니다 — Property 7). 이를 str로 취급해 즉시 예외가 났고, 삭제 전체가 "CloudFormation 콘솔에서 스택을 직접 삭제해야 할 수 있습니다"로 실패했습니다. cdc-stack은 그대로 남고 **복제 슬롯도 소스 WAL을 계속 고정한** 채로요 — 그 자격증명 경로가 막으려고 추가된 바로 그 결과입니다. 라이브에서 보고됐습니다.
- **…그리고 첫 번째가 가리고 있던, 같은 부류의 두 번째 버그.** `_drop_pg_source_replication`이 평문 `str` 비밀번호를 `build_pg_source_write_engine`에 넘기는데, 그 함수는 `SecretValue`를 받아 `reveal()`을 호출합니다 — 즉 보고된 에러만 고치면 `'SecretValue' has no attribute 'strip'`이 한 줄 뒤의 `'str' has no attribute 'reveal'`로 바뀌며 teardown은 똑같이 실패했을 겁니다. 둘을 함께 고쳤고, 테스트는 이제 양쪽이 공유하는 계약으로 **래퍼**(평문이 아니라)를 고정하며, 마스킹된 `repr`/`str`까지 단정해 Property 7이 리뷰가 아니라 구조로 성립하게 했습니다.
- **PostgreSQL 배열 컬럼이 있는 테이블의 모든 insert·update를 CDC가 유실했습니다 — 싱크 수정(플러그인 `v44`).** v0.1.550이 이 손실을 보이고 측정 가능하게 만들었고, 이번이 실제 수정입니다. Debezium은 배열을 **logical name 없는** `SchemaBuilder.array(...)` 스키마의 `java.util.List`로 넘기므로, 이름 기반 변환기가 그대로 통과시키고 `setObject`가 pgjdbc에 매핑 불가 타입을 건넸습니다(SQLSTATE 07006, 영구). 이제 배열은 Schema Conversion이 만드는 타깃 컬럼에 맞춰 `jsonb`로 바인딩되고, 렌더링은 PostgreSQL 자신의 `to_jsonb` 텍스트와 **바이트 동일**합니다 — JSON 배열, 순서 유지, NULL 요소는 `null`, 문자열 이스케이프, 숫자·불린은 그대로. Full Load가 소스에서 SQL로 변환하므로(`CAST(to_jsonb(col) AS text)`) DSQL에 이미 들어 있는 바이트가 **곧** `to_jsonb` 출력이고, 다르게 렌더하면 Validation의 CHECKSUM이 모든 CDC 기록 행에서 불일치합니다. `to_jsonb` 텍스트를 정확히 재현할 수 없는 요소 타입(bytea, 중첩 배열, 복합 타입)은 **예외를 던집니다** — 타입을 명시한 dead-letter는 복구 가능하지만, CHECKSUM을 통과하는 잘못된 값은 아닙니다. MySQL은 영향이 없고 그것이 증명됩니다 — 값 변환기가 배열 스키마를 아예 내지 않으며, 분기 자체도 소스 커넥터로 게이트됩니다.

  **라이브 cdc-stack은 이를 반영하려면 `Delete + Deploy CDC infrastructure`가 필요합니다** — Start CDC만으로는 플러그인이 재등록되지 않습니다. 그 전까지는 v0.1.550의 분류된 07006 배너가 손실을 보이게 하고, 수정된 CHECKSUM이 그것을 측정합니다. 또한 이 수정은 소급되지 않습니다: 이미 dead-letter된 행은 재전송되지 않으므로, 영향받은 테이블은 Full Load를 다시 돌려(멱등 `INSERT … ON CONFLICT`) 값을 현재화해야 합니다.

### 추가

- **배열 결함의 근원을 막는 가드: 플러그인 ZIP을 재빌드하지 않고 Java를 바꿔 배포하는 것.** 배포되는 싱크는 커밋된 ZIP이지 소스 트리가 아니고, 둘이 일치하는지 아무도 확인하지 않았습니다 — 그래서 v0.1.541이 Schema Conversion에 배열→jsonb 치환을 가르치고, 커넥터는 안 바꾸고, 모든 테스트를 통과하면서 싱크는 그 결과를 조용히 dead-letter할 수 있었습니다. 이제 ZIP의 컴파일된 클래스가 가져야 하는 각 동작에 대한 마커를 단정하고, 실패 메시지가 정확한 복구 절차를 안내합니다(`mvn -B -ntp package`, 재-zip, `PLUGIN_VERSION` 범프). 이전 ZIP을 대상으로 실행해 `STALE for: pg array -> jsonb`를 내는 것으로 검증했습니다. 재컴파일이 아니라 마커로 검사하는 것은 의도적입니다: 테스트 스위트에 Maven 툴체인을 요구하면 이 ZIP들을 커밋하는 이유인 "새로 clone해서 바로 배포" 원칙이 깨집니다.

## v0.1.551

### 수정

- **Quarantined Records 테이블의 "Records per page"가 5초 안에 10으로 되돌아갔습니다.** 이 테이블은 ~5초 CDC 폴 refreshable 안에 있어서, 다시 만들어진 `ui.table`이 빌드 시점에 하드코딩된 값을 복원했습니다 — 게다가 `on_pagination_change`가 **아예 없어서** 브라우저의 선택이 Python에 도달조차 못 했습니다. 이제 페이지·페이지 크기·정렬·필터 텍스트가 refreshable **밖의** holder에 살며 변경 시 되써집니다. Full Load 진행 테이블이 이미 하던 것과 같은 방식입니다. Quasar는 정렬을 같은 이벤트로 보내므로 Time / Table / SQLSTATE 클릭이 되돌아가던 것도 같은 원인이고 함께 고쳐졌습니다. 저장된 페이지는 클램프합니다(레코드 목록은 늘어나고 필터도 걸리므로, 저장된 3페이지가 끝을 넘어가 빈 테이블이 되고 돌아갈 방법이 없을 수 있었습니다). Quasar의 "All"(`rowsPerPage` 0)도 더는 0으로 나누지 않습니다. 필터는 `bind_value` **뒤에** 시드합니다 — NiceGUI의 역방향 바인딩이 초기 동기화에서 이기므로 생성자에 넘긴 값은 바인딩 시점에 지워집니다. 그래서 **살아 있는** dead-letter queue에 필터를 입력하는 것(이 박스가 존재하는 유일한 상황)이 다음 틱에 지워지고 있었습니다.
- **Reason 열이 dead-letter 메시지를 쓸모 있어지는 지점에서 잘랐습니다.** Quasar는 `wrap-cells`가 없으면 모든 셀을 한 줄로 유지하며 클립합니다. 그래서 드라이버 텍스트·PK·연산·실패한 SQL 템플릿을 담은 사유가 `ON CONFLICT` 절 안의 식별자 중간에서 잘렸습니다 — 실패한 컬럼을 지목하는 바로 그 부분입니다. 이제 `wrap-cells`를 설정합니다(Full Load 진행 테이블은 이미 하고 있었습니다).
- **Activity log가 dead-letter 사유를 500자에서 익명의 "…"로 잘랐습니다.** 그 상한에는 실제 이유가 있습니다 — 이 파일은 크기 상한과 회전 백업이 있는 NDJSON이고 이벤트 하나는 한 줄이어야 하므로, 무한 보간(전체 GTID 집합, 문장 전체를 담은 드라이버 메시지)이 무한한 필드를 써선 안 됩니다. 그런데 500자는 가장 온전해야 하는 종류의 항목을 자르고 있었습니다. 현실적인 dead-letter 줄이 온전히 들어가는 2000자로 올렸고, 잘렸을 때는 맨 "…" 대신 **얼마나 버렸는지**를 명시합니다(`… [+N chars truncated]`) — 완전한 메시지와 잘린 메시지를 구분할 수 없는 독자는 모든 메시지를 의심해야 하기 때문입니다. 트레이드오프는 명시적입니다: 줄당 예산이 커지면 회전 세그먼트당 보관되는 이벤트 수가 줄어듭니다.

### 변경

- **에러 로그 다운로드가 NDJSON에서 단일 JSON 문서로 바뀌었습니다.** NDJSON은 줄당 객체 하나로, 로그 파이프라인에는 맞고 사용자가 이 파일로 실제로 하는 일에는 맞지 않는 형태입니다: 열어 보거나 `json.load` / `jq`에 넘기는 것 — NDJSON은 유효한 JSON이 아니라 둘 다 실패합니다. 이제 파일은 `{schema, source, stack, exported_at, record_count, records: [...]}`이고 각 레코드는 NDJSON이 내보내던 것과 **같은 모델**입니다: 추가·삭제·변형된 필드가 없으므로 디스크에 새로 닿는 것이 없고 자격증명 비포함 보장도 그대로입니다(Property 7 — 테이블 / SQLSTATE / 사유 / PK / `?` 자리표시자 SQL 템플릿, 행 값은 절대 아님). 봉투(envelope)는 어느 쪽이 만든 레코드인지와 어느 cdc-stack인지를 담으므로, "CDC error log"라는 이름이 내용으로 검증됩니다. CDC와 Full Load 버튼을 함께 전환했습니다 — 같은 단계의 인접한 두 다운로드가 서로 다른 포맷인 것은 불필요한 차이입니다.

## v0.1.550

### 수정

- **PostgreSQL 배열 컬럼 하나 때문에 그 테이블의 모든 쓰기가 조용히 유실됐고, 그것을 볼 수 있는 유일한 검출기마저 고장 나 있었습니다.** 라이브 Aurora PostgreSQL 17.7 → DSQL 실행에서 발견: CDC 워크로드가 `products.price`를 5행 업데이트했는데 새 가격이 하나도 타깃에 도달하지 않았고, 그런데도 테이블은 `src=15 tgt=15 missing=0 extra=0`으로 읽히고 커넥터는 둘 다 `RUNNING`, DLQ 배지도 조용했습니다. 확인된 연쇄: v0.1.541이 소스 `<t>[]`를 **jsonb**로 치환하기 시작했지만(DSQL엔 배열 타입이 없음) 커넥터는 함께 바꾸지 않아, 싱크가 배열을 **처음으로** 받게 됐습니다. Debezium은 **logical name 없는** `SchemaBuilder.array(...)` 스키마로 `java.util.ArrayList`를 넘기고, 싱크의 타입 변환기는 그런 값을 그대로 통과시키고, `ps.setObject`가 pgjdbc에 매핑 불가한 타입을 건네 드라이버가 **SQLSTATE 07006**을 냅니다 — 영구 오류로 올바르게 분류되어 레코드는 격리되고 오프셋은 그 앞으로 커밋됩니다. after-image에 배열 컬럼이 항상 실려 있으므로 `price`만 바꾼 UPDATE도 함께 죽습니다. **Full Load는 영향이 없고**, 그 비대칭이 싱크만 잘못됐다는 증거입니다: 로더는 소스에서 SQL로 변환하므로(`CAST(to_jsonb(col) AS text)`) 문자열만 바인딩됩니다. MySQL은 도달조차 불가능합니다(값 변환기가 배열 스키마를 내지 않음). 이번 릴리스는 싱크를 아직 고치지 않습니다(새 커넥터 플러그인이 필요) — 손실을 **보이고 측정 가능하게** 만듭니다. 그것이 사용자가 대응할 수 있는 갭과 볼 수조차 없는 갭의 차이입니다.
- **CHECKSUM이 올바르게 마이그레이션된 배열 테이블의 모든 행을 거짓 불일치로 만들어, 실제 손실을 노이즈 속에 숨겼습니다.** `_pg_checksum_expr`는 양쪽 端을 하나의 표현식으로 렌더하는데 배열 컬럼이 `"col"::text`로 떨어져 — 소스는 `{audio,wireless,anc}`, jsonb 타깃은 `["audio", "wireless", "anc"]`가 됐습니다. 그래서 Validation은 손실 여부와 무관하게 MISMATCH를 보고했고, "그 테이블은 항상 불일치한다"는 인식이 실제 유실된 UPDATE를 영구히 다시 침묵시켰을 것입니다. 이제 `to_jsonb(col)::text`로 렌더합니다 — `to_jsonb`가 jsonb 입력에 멱등이라 양쪽에 모두 맞고, 실제 소스와 실제 DSQL 타깃에서 라이브 검증했습니다(양쪽 모두 `["audio", "wireless", "anc"]`). 적용 타깃 타입을 읽지 못한 경우에도 발동합니다 — DSQL엔 배열 타입이 없으므로 그 컬럼은 어느 쪽이든 jsonb입니다. jsonb가 아닌 의도적 remap은 여전히 우선하며, 진짜 소스 `jsonb`·`json`·모든 스칼라는 그대로입니다.
- **07006이 이제 분류된 dead-letter 종류가 되어 자체 배너를 갖습니다.** 미분류 상태에서는 평범한 poison row로 렌더됐습니다: 배너 없음, 해결책 없음, 50건 미만이면 호박색 배지조차 없음. 배너는 **error** 톤입니다(디자인 시스템은 `warning`을 "실재하지만 비차단"에 씁니다 — 이건 그 테이블에 대한 확실하고 진행 중인 전행 손실입니다). 소스 DDL 변경이라고 주장하지 않고, 배열 원인을 명시하고, **행 수로는 볼 수 없다**는 점과 Validation을 돌리라는 것을 분명히 말하고, 오늘 통하는 유일한 해결책(그 테이블의 Full Load 재실행)을 제시합니다.
- **unique-violation dead-letter가 더 이상 "타깃 테이블이 없다"고 주장하지 않습니다.** `unique-conflict`가 missing-table 헤더를 공유해서 23505가 "Target table missing — rows are being lost"로 렌더됐습니다 — 양쪽 다 거짓입니다(테이블은 있고, 행은 *유실될 수 있을* 뿐). 배너는 이제 3분기(확실한 손실 / 가능한 손실 / 소스 변경)라 각 종류가 참인 헤더를 갖습니다. 기존 결함이며, 이번 릴리스에 어차피 필요했던 분기 덕에 함께 고쳐졌습니다.

## v0.1.549

### 수정

- **CDC가 PostgreSQL 파티션 테이블의 모든 변경을 조용히 버렸습니다.** 실제 Aurora PostgreSQL 17.7 → DSQL 실행에서 발견: CDC 워크로드가 일반 테이블 7개는 약 60초 내에 수렴했는데(`users` 108=108, `orders` 508=508, `order_items` 1514=1514 …) 파티션 테이블 `order_events`는 소스에서 7행 늘고 타깃에는 **0행**이었습니다 — 커넥터 둘 다 `RUNNING`이고 DLQ도 비어 있어서, 유일한 신호는 Validation뿐이었습니다. 메커니즘은 PostgreSQL 17.11에서 raw pgoutput 스트림을 디코딩해 재현했습니다: 도구 자신의 `create_publication`은 이미 `publish_via_partition_root = true`를 설정하지만, 그건 Full Load가 publication을 프로비저닝하는 **gapless 경로에서만** 실행됩니다. **`Full Load만` → CDC** 시작과 **CDC-only** 시작에서는 유효 `snapshot.mode`가 `initial`이고, 이것이 `publication.autocreate.mode=filtered`를 파생시켜 — **Debezium**이 publication을 만듭니다. 출하된 2.7.4 플러그인은 아무 속성 없는 `CREATE PUBLICATION … FOR TABLE …;`를 실행하고 이 속성을 노출하지 않으므로, publication은 PostgreSQL 기본값 `publish_via_partition_root = false`로 만들어집니다. 그 기본값에서 pgoutput은 모든 변경을 **리프** 파티션 이름으로 발행하는데, `table.include.list`는 접힌 **부모**를 가리킵니다(DSQL은 파티셔닝이 없어서 Full Load가 리프를 한 테이블로 접습니다) — 그리고 Debezium의 include 필터는 앵커된 완전 일치이므로 각 변경이 걸러져 버려지고, 오프셋은 전진하고, 아무도 불평하지 않습니다. 이제 모든 PostgreSQL CDC 시작이, 커넥터를 만들 수 있는 업데이트보다 **먼저** publication을 파티션 루트 기준으로 발행하게 만듭니다: 없으면 속성과 함께 생성, 있는데 false면 제자리 `ALTER`(`DROP` 없음 — 복제 슬롯과 위치가 살아남고 이미 연결된 walsender가 새 이름 규칙을 그대로 받습니다), 이미 true면 읽기 한 번에 쓰기 없음(gapless 경로는 그대로). **이 수리는 소급되지 않습니다**: 수리 전에 커밋된 변경은 계속 리프 이름으로 디코딩되므로, 영향받은 테이블은 Full Load를 다시 돌려(멱등 `INSERT … ON CONFLICT`) 놓친 것을 복구해야 합니다.
- **…그리고 coverage 검사가 그 상태를 막다른 길로 만들었습니다.** `pg_publication_tables`는 `publish_via_partition_root`가 false일 때 등록된 파티션 부모를 리프로 **확장하는** 뷰입니다. 그래서 프리플라이트가 캡처된(접힌) 부모를 리프 이름과 비교해 "missing"으로 판정하고 다음 Start를 차단했습니다 — Start 자신이 수리하는 상태인데요. 이제 게시된 리프를 파티션 루트로 롤업한 뒤(`pg_partition_root`를 써서 다층 파티션 트리도 타깃이 실제로 가진 테이블까지 올라갑니다) coverage를 판정하고, `create_publication`의 멤버십 재조정이 의존하는 원본 리더는 그대로 둡니다. 정말로 없는 테이블은 여전히 차단합니다.
- **이 수리는 Start를 실패시킬 수 없습니다.** 소스 자격증명은 영속화되지 않으므로(Property 7) 복원된 세션에는 정당하게 없을 수 있고, CDC 사용자가 publication 소유자가 아닐 수도 있습니다. 두 경우 모두 결과와 단일 수동 문장(`ALTER PUBLICATION "<name>" SET (publish_via_partition_root = true);`)을 명시한 경고를 남기며, 파티션 없는 모든 테이블에 대해 정상 동작하는 마이그레이션을 거부하지 않습니다 — 슬롯 드롭에 대해 teardown이 쓰는 것과 같은 계약입니다. MySQL 소스는 완전히 침묵합니다: publication이 없고, 바이너리 로그는 항상 부모 테이블 이름을 기록하므로 MySQL엔 이 문제가 애초에 없습니다.

### 보안

- 감사되는 소스 쓰기 allowlist에 `ALTER PUBLICATION`이 추가됩니다. `_assert_allowed`에서 tail을 정확히 `SET (publish_via_partition_root = true)`로 제한합니다 — `ALTER TABLE`이 `REPLICA IDENTITY FULL`에 대해 이미 받는 것과 같은 처리입니다. `SET TABLE`, `DROP TABLE`, `OWNER TO`, `RENAME`으로 변질될 수 없습니다.

## v0.1.548

### 수정

- **MSK 브로커 워밍업 재시도가 버려지는 프로브만 감싸고 있어서, 갓 만든 클러스터에서 Start CDC가 여전히 실패했습니다.** `await_kafka_bootstrap`은 admin 클라이언트를 만들어 **즉시 닫고**, "워밍된" 클러스터를 `ensure_topics`에 넘겼습니다 — 그런데 거기서 **처음부터 다시 부트스트랩**하며 재시도가 없었습니다. kafka-python의 모든 클라이언트는 하나의 부트스트랩 경로(`kafka/net/manager.py`)를 공유하므로, 부분적으로만 준비된 클러스터는 프로브는 받아주고 바로 다음 클라이언트는 거부할 수 있습니다. 실제 PostgreSQL Start CDC에서 관측됐습니다: 대기가 이미 "성공"한 **뒤에** `KafkaTimeoutError: Unable to bootstrap from boot-…:9098`. 이제 재시도가 각 Kafka 단계 자체를 감싸므로(`with_bootstrap_retry`), 토픽 생성·오프셋 읽기·오프셋 쓰기가 각각 준비되지 않은 클러스터를 견디고, 프로브는 제거했습니다. 다른 문제가 없다는 것도 사후 검증했습니다: 브로커가 워밍된 뒤에는 앱과 동일한 서브넷·보안 그룹·태스크 역할에서 같은 코드가 0.17초에 부트스트랩했습니다.
- **시드 실패 메시지가 정상인 설정을 점검하라고 보냈습니다.** 일반 핸들러가 **어떤** 시드 예외에도 "앱이 cdc-stack VPC 안에서 실행되어야 하고, MSK 9098에서 허용되어야 하고, data-plane kafka-cluster IAM을 가져야 한다"고 단언해서 — 워밍업 레이스가 전부 정상인 VPC·보안 그룹·IAM 정책을 한 시간 감사하게 만들었습니다. 이제 참이고 값싼 것부터 말합니다(커넥터는 생성되지 않았고, 인프라는 그대로이며, Start CDC를 그냥 재시도하면 됩니다). 실제 흔한 원인(클러스터는 브로커가 SASL/IAM 핸드셰이크를 받기 전에 ACTIVE를 보고함)을 명시하고, 세 가지 경로 조건은 **같은 방식으로 계속 실패할 때의 후순위 용의자**로 남깁니다. 대기 소진 경로는 원래부터 올바르게 처리하고 있었고 그대로입니다 — 약 14분을 기다린 뒤에는 실제로 경로가 유력한 원인입니다.
- **시드의 진행 상황이 CloudWatch에 전혀 남지 않았습니다.** 주입된 UI 활동 로그로만 기록해서, Start 실패 후 앱 로그 그룹에 시드에 관한 줄이 하나도 없었습니다 — 라이브 실패를 진단하려면 보안 그룹·서브넷·DNS·IAM을 손으로 조회해야 했습니다. 이제 모든 시드 줄이 모듈 로거로도 갑니다. 자격증명이 실릴 수 없습니다: 이 메시지들은 부트스트랩 호스트, 단계 이름, 예외 타입만 담습니다(Property 7).

## v0.1.547

### 변경

- **"Deploy CDC infrastructure" 다이얼로그를 알림 7개에서 3개로 줄였습니다.** 보고된 사례(`Full Load만` 실행 후 PostgreSQL, NAT 생성, 라우팅된 VPC, 강제된 외래 키 6개)에서 측정: **7박스 / 532단어 → 3박스 / 335단어**, 행동이 필요한 정보는 하나도 잃지 않았습니다. 바뀐 것: (1) Deploy를 비활성화하는 4개 조건을 **최상단**으로 올려 `Deploy is blocked` 한 박스로 병합했습니다 — 기존에는 소스 순서대로 렌더되어, 마지막에 뜨는 둘이 info 톤 비용 박스 *아래*에 놓였습니다. 즉 비활성 버튼의 설명이 스크롤되는 다이얼로그의 맨 끝에 있었습니다. 각 항목은 원본 블로커 문자열에 없는 결과 문장("would create a billable MSK Serverless cluster that Start CDC could never use")을 그대로 유지합니다. (2) 시간당 추정치와 재스냅샷 고지를 **Cost and how long it runs** 한 박스로 병합 — 같은 결정이고, 두 번째가 첫 번째를 조용히 한정하고 있었습니다. (3) 사용자 **본인의** 작업 2건(타깃 외래 키 제거, 소스 인바운드 규칙 열기)을 **Before the connectors can run** 한 박스로 병합 — 건너뛰면 둘 다 같은 방식으로 실패합니다(커넥터 생성·과금·RUNNING 도달 실패). (4) Network, subnet overlap, VPC 불일치, MSK 시드 안내를 **What this deploy creates in your VPC** 한 박스로 병합 — 어느 것도 사용자에게 행동을 요구하지 않습니다. 메커니즘 설명 2개는 **이 다이얼로그에서만** 제거했습니다. 둘 다 사용자가 방금 지나온 화면에 그대로 있기 때문입니다: 외래 키 근거(순서 없는 자식 행, SQLSTATE 23503, 조용한 dead-letter)는 CDC가 실제로 *거부되는* 곳에 계속 렌더되고, 복제 슬롯 설명은 start-point 카드와 사전점검 행에 계속 있습니다. 이제 테스트가 다이얼로그를 3박스(블로커 포함 4박스)로 **상한**하므로, 다음 추가는 덧붙이는 대신 병합해야 합니다 — 리뷰가 경고했지만 아무것도 강제하지 않던 누적 증가입니다.
- **PostgreSQL에는 CDC 시작점 선택지가 없어졌습니다. 애초에 선택지가 아니었기 때문입니다.** "Manual — re-snapshot from scratch (initial)"는 선택이 아니라 함정이었습니다: 전체 상태 공간을 실행해 보면 결과가 달라지는 경우는 단 하나입니다. 워터마크가 없을 때, 그리고 `Full Load만` 워터마크일 때 **두 모드 모두** `snapshot.mode=initial`입니다. `DONE`에 도달하지 못한 `Full load + CDC` 작업은 슬롯이 억제되므로 거기서도 둘 다 `initial`입니다. 슬롯을 기록한 완료된 적재에서만 다른데 — 거기서 Manual은 gapless 재개를 버리고 모든 행을 **스트리밍** 파이프라인으로 재복사하며(이 저장소 측정: 벌크 로더 ~103K rows/s 대비 ~19~26K rows/s), 스냅샷은 여전히 존재하는 행만 보고하므로 적재 후 삭제된 행은 지우지도 못합니다. `Full load + CDC`로 재실행하는 것이 모든 축에서 낫고, 고지가 그렇게 말합니다. MySQL 라디오는 그대로입니다: 거기서 Manual은 실제 GTID/binlog 좌표를 제공하며, GTID만 있는 워터마크의 문서화된 해결책입니다. 재스냅샷 **기능**은 그대로 유지됩니다 — publication 누락 시 탈출 버튼이 여전히 기록합니다.

### 수정

- **제거한 라디오가 덮고 있던 거짓 차단.** Start CDC의 준비 판정이 `is_pg and mode == "manual"`을 읽고 있어서, PostgreSQL CDC-only 시작 — 또는 앱 재시작으로 job 레코드를 잃은 PostgreSQL 세션 — 이 Automatic에서 "Set the CDC start point above first."와 함께 비활성화되고 Manual에서만 활성화됐습니다. 두 모드가 동일한 커넥터 설정을 만드는데도요. 해결책은 발견 불가능한 라디오 클릭이었고, 한 화면 위의 start-point 카드는 같은 상태를 이미 "Ready"로 표시하고 있었습니다. 이제 유효 스냅샷 모드로 판정하므로 PostgreSQL은 구조적으로 준비 상태입니다.
- **start-point 카드가 커넥터는 재스냅샷으로 설정된 상태에서 gapless라고 주장할 수 있었습니다.** 고지는 `not wm_usable and mode == "auto"`로, 확인 줄은 `mode == "manual"`로 게이트되어 있었습니다. 그래서 슬롯이 **있고** 탈출 버튼이 재스냅샷으로 바꾼 유일한 상태 — 세션 복원이 다시 불러오는 상태 — 에서 gapless 줄이 표시됐습니다. 이제 둘 다 커넥터 설정이 파생되는 것과 같은 원인으로 키잉하므로 서로 어긋날 수 없습니다.

## v0.1.546

### 수정

- **드롭된 행 갭을 한 번 수락하면, 이후 모든 Full Load가 자기 갭을 조용히 수락했습니다.** "Accept quarantined rows & continue"가 세운 플래그를 **실행 시점**에 읽었기 때문에, 3행 갭을 수락한 뒤 **Re-run Full Load**를 누른 사용자는 — 본 적도 없고 동의한 적도 없는 갭에 대해 — "Full Load complete — with an accepted gap … you accepted that gap, so the next step is unblocked"라는 초록 결과를 받았습니다. 플래그는 갭 **크기**로만 스코핑되어 있었고(수락한 것보다 크지 않은 갭만 자동 수락), 그것으로는 부족합니다: **다른** 3행이든 **다른 테이블**의 3행이든 개수는 같고, 동의의 대상은 숫자가 아니라 특정 행이었습니다. 재실행하는 가장 흔한 이유에도 정반대입니다 — 문제 소스 값을 고친 뒤 사용자는 갭이 사라졌는지 **봐야** 하는데, 이어받은 수락이 바로 그것을 가립니다. 이제 새 실행은 수락을 지운 상태로 시작합니다. 이전 외래 키 적용 결과를 폐기하는 것과 같은 "새 적재는 이전 결과를 무효화한다" 블록에서 처리하므로, 사용자는 눈앞의 실행에 대해 다시 질문받습니다. **재시도**는 그대로 유지합니다: 갭이 이미 수락된 같은 실행의 남은 작업을 마무리하는 것이므로, 거기서 다시 묻는 건 의미 없는 클릭입니다.

## v0.1.545

### 수정

- **needle이 없는 커넥터 실패는, 과금 대기를 전부 치른 뒤 상태만 알려줬습니다.** `_connector_failure_message`는 워커 로그 tail을 가져와 알려진 시그니처 표와 맞춰 보고, **아무것도 안 맞으면 tail을 버리고** `<connector> entered FAILED state.`만 반환했습니다 — 커넥터 생성 대기(커넥터당 `connector_timeout_seconds` = 45분)를 방금 견뎌낸 사용자가 아무것도 알기 위해 MSK Connect 로그 그룹을 직접 열어야 했습니다. 이제 마지막 로그 줄을 원문 그대로 반복합니다. 이는 어떤 needle보다도 일반적입니다: 틀린 원인을 단정할 수 없고, 아직 needle이 없는 모든 실패 모드를 덮습니다. TIMEOUT 경로에서도 유지됩니다 — 유일한 태스크가 시작 중에 죽은 커넥터는 예산이 소진될 때까지 `CREATING`에 머물러 상태 자체가 아무 말도 하지 않으니, 바로 그 경로에서 가장 중요합니다. 발췌문은 길이가 제한되고(자바 스택 트레이스는 무한합니다), 알림과 다운로드 가능한 활동 로그에 닿기 전에 자격증명 마스킹을 통과합니다(Property 7). 커넥터 비밀번호는 Kafka Connect가 마스킹하는 별도 `database.password` 설정이므로, 알려진 누출이 아니라 다층 방어입니다.
- **도구가 대신 추가해 줄 수 없는 유일한 방화벽 규칙을 아무도 언급하지 않았습니다.** cdc-stack은 **자기** 커넥터 보안 그룹에만 규칙을 추가할 수 있습니다 — 소스를 향한 규칙은 EGRESS이고, 템플릿 자체 주석도 "라우트 테이블 + 소스 SG 인바운드 규칙이 실제 도달 가능성을 결정한다"고 인정합니다. 사용자 데이터베이스의 반대 방향 INBOUND 규칙은 사용자 몫이며, 그게 없으면 두 커넥터가 생성되고 과금되고 그저 RUNNING에 도달하지 않습니다 — 보안 그룹을 배우는 가장 비싼 방법입니다. 이제 Deploy 다이얼로그가 소스 **자신의** 보안 그룹 id와 포트를 채워서 그 규칙을 명시합니다. 다이얼로그가 이미 호출하는 `DescribeDBInstances` 응답에서 가져오므로 추가 API 호출도, 추가 IAM도 없습니다(그 응답을 받아 VPC id만 빼고 버리고 있었습니다). `info` 톤이고 Deploy를 **막지 않습니다**: 그 규칙은 VPC 전체 규칙으로 이미 충족된 경우가 많고, 도구는 사용자 리소스를 읽지 않고는 증명할 수 없으며, 거짓 차단이 더 나쁜 결함입니다.
- **"consistent" 배지가 같은 행의 "12m behind" 옆에 붙을 수 있었습니다.** `replication_lag_ms`는 자신을 "MAX(pk) 선단 폴백보다 **우선되는** 정확한 Stream lag 신호"라고 문서화하고, `consistency`의 docstring도 이미 "스트림 high-water(PK) / 시간 기반 lag 신호를 결합한다"고 주장했는데, `stream_caught_up`은 `pk_gap`만 읽었습니다. 그래서 측정된 12분 지연이 초록으로 표시되고, 단일 정수 PK가 없는 테이블은 선단 신호가 아예 없었습니다. 이제 시간 기반 lag을 먼저 읽고 PK 갭을 폴백으로만 씁니다. 임계값은 30초입니다(라이브 스트림은 늘 약간 뒤처지며, 커넥터 칩이 이미 쓰는 `lag_warn_seconds`와 일치시켜 테이블별 판정과 파이프라인 칩이 모순되지 않게 했습니다). 동일한 행 수도 더는 이를 덮어쓰지 못합니다: UPDATE만 있는 워크로드는 카운트를 바꾸지 않고 insert/delete 쌍은 0으로 상쇄되므로, 타깃은 크기가 같고 내용이 낡은 상태일 수 있습니다 — cut over 판단이 절대 초록으로 읽어선 안 되는 바로 그 상태입니다. lag이 `None`이면 여전히 유휴/따라잡음이며, 절대 "뒤처짐"이 아닙니다.
- **모니터링 범례가 라이브 지표를 go/no-go로 바꿨습니다.** "Stream lag"이 `"caught up" = 타깃이 최신(cut over 안전)`이라고 설명했고 — 도구가 그렇게 한 유일한 곳입니다 — 이는 도달 가능한 한 상태에서 틀립니다: 초기 스냅샷이 아직 **도달하지 않은** 테이블은 lag 데이터포인트가 없어서 "caught up"으로 읽히는데, 그 변경은 하나도 도착하지 않았습니다. Consistency 범례도 짝이 되는 공백이 있었습니다 — 초록이 아니면 조사하라고만 설명하고, 초록이 스냅샷 도달을 증명하지 않는다는 말은 없었습니다. 이제 둘 다 그 점을 말하고, 실제로 cut over를 게이트하는 권위(Validation의 정확 비교)를 가리킵니다. 전체 렌더를 구동하지 않고도 안전성 주장을 테스트로 고정할 수 있게 모듈 상수로 보관합니다.
- **Validation이 타깃 잉여 행의 원인을 하나로 단정했고, 재스냅샷 시작에서는 그게 틀린 원인이었습니다.** 안내 헤더는 "적용되지 않은 delete"라고 했고 본문은 `REPLICA IDENTITY`와 DLQ로 보냈습니다. 그 원인은 실재하지만, 같은 징후에 여기서 더 개연성 있는 온건한 원인이 있습니다: 재개할 복제 슬롯이 없는 CDC 시작은 재스냅샷하고, 새 스냅샷은 여전히 존재하는 행만 보고하므로 — Full Load와 CDC 시작 사이에 소스에서 삭제된 행은 delete로 스트리밍된 적이 없습니다. v0.1.544가 시작 시점에 이를 고지하고, Step 4에서 드러나는데, 이 안내만 읽은 사용자는 존재하지 않는 `REPLICA IDENTITY` 버그를 찾아다니게 됩니다. 이제 두 원인을 모두 명시하고, 어느 쪽인지 가리는 방법으로 활동 로그를 안내합니다. 해결책은 그대로이며 두 원인 모두에 유효합니다.

### 변경하지 않음 (조사 후 의도적으로 그대로 둔 것)

- **Kafka 토픽 retention은 MSK Serverless 기본값을 유지합니다.** 리뷰에서 설정되지 않은 `retention.ms`/`retention.bytes`가 큰 재스냅샷에서 행을 조용히 잃을 수 있다고 주장했습니다. MSK 문서로 검증한 결과 주장대로는 기각됐습니다: `retention.bytes`는 파티션당 **가장 오래된** 바이트를 자르므로 용량만으로는 아무것도 잃지 않고, 문서화된 파티션당 상한(ingress 5 MBps vs egress 10 MBps)상 싱크가 구조적으로 뒤처지지 않습니다 — 손실은 싱크가 7일 또는 파티션당 250 GiB 넘게 뒤처져야 하고, 그 결과는 이미 Validation의 정확 비교와 cut-over 게이트가 릴리스를 막습니다. `retention.ms=-1` 고정을 설계했다가 폐기한 이유는 그 수정의 실패 모드가 더 나쁘기 때문입니다: MSK Serverless는 그 값을 `--alter` 예시에서만 문서화하므로 `CreateTopics` 시점의 수용은 추론이고, 거부되면 토픽 시딩 커스텀 리소스가 실패해 **모든 사용자의 Start CDC를 하드 차단**합니다(v0.1.438 `lc_numeric` 회귀와 같은 모양). 또 `PLUGIN_VERSION` 범프가 필요해 기존 cdc-stack 전부가 Delete + Deploy를 해야 하고, 라이브 MSK 실행으로 게이트해야 합니다. 추론으로 배포하는 대신 분석이 반복되지 않게 여기에 기록합니다.

## v0.1.544

### 수정

- **`Full Load만` 실행한 뒤 CDC로 이어가는 PostgreSQL 사용자에게, 도구가 소스 전체를 다시 읽으려 한다는 사실을 아무도 알려주지 않았습니다.** `Full Load만` 실행은 복제 슬롯을 기록하지 않고, PostgreSQL 논리 슬롯은 과거 위치에 만들 수 없습니다 — 그래서 나중에 CDC를 시작하면 `snapshot.mode=initial` + `publication.autocreate.mode=filtered`로 동작합니다: 커넥터가 자체 publication과 슬롯을 만들고 선택된 모든 테이블을 재스냅샷한 뒤 스트리밍을 시작합니다. 무손실이고 정당한 경로지만, 소스를 한 번 더 읽고 모든 행이 다시 MSK를 통과해 DSQL로 들어가며, 적재 후 소스에서 삭제된 행은 타깃에 남습니다. 도구에는 이미 좋은 설명이 있었는데, 단 하나의 재등급 처리가 그 설명 전부를 동시에 껐습니다. `cdc_start_resnapshots`는 (선택이 아니라) 파생되는 값이라, 활성 버튼 옆에 빨간 FAIL이 놓이지 않도록 publication 부재를 `INFO, required=False`로 재등급했는데 — 같은 재등급이 remediation 문자열을 비우고, `resnapshot_resolvable_failures`를 `[]`로 만들어("두 경로 모두 소스를 다시 읽습니다" 분기가 아예 렌더되지 않음), Start 다이얼로그의 "소스 테이블을 다시 읽는 비용" 분기도 타지 않게 만들었습니다. 남은 것은 초록 배지 아래 접혀 있는 INFO 한 줄, 그것도 사용자가 그걸 선택한 것처럼 쓰인 문구뿐이었습니다. 이제: 그 사전점검 행은 **WARN**이고(여전히 `required=False`이므로 `can_proceed`는 true, 아무것도 차단하지 않음 — WARN이어야 섹션이 자동 확장되어 실제로 읽힙니다) 비용과 해결책을 모두 담습니다. 같은 고지가 **Deploy CDC infrastructure 다이얼로그의 시간당 비용 추정치 바로 아래**, 즉 취소가 아직 저렴한 마지막 지점에 나타납니다. 그리고 Start 다이얼로그의 "Ready to start CDC" 안내는 앞서 일어나는 스냅샷 단계를 빼놓고 커넥터가 "몇 분 안에 스트리밍을 시작한다"고 말하지 않습니다. 이 모든 것이 `pg_snapshot_mode` 자체에 고정된 하나의 술어에서 파생되므로, 고지가 설명 대상인 커넥터 설정과 어긋날 수 없습니다.
- **재스냅샷하는 그 경로에서 네 군데가 "gapless"를 단언했습니다.** start-point 카드의 호버 도움말은 조건 없이 "Automatic은 Full Load 스냅샷이 끝난 지점에서 정확히 재개합니다(갭 없음, 중복 없음)"라고 했습니다 — 카드에서 Automatic에 붙은 유일한 설명 텍스트라, 사용자가 모델을 형성하는 바로 그 순간에 틀린 모델을 가르쳤습니다. 테이블 집합 안내 글리프는 그 집합이 "handoff를 gapless하게 만드는 것"이라고 했고, 엔진 검사 없이 `full_load_ran`만으로 게이트됐습니다. 영구 활동 로그 기록은 워터마크가 있으면 언제나 "(gapless from the Full Load watermark)"를 붙였고 `slot_name`은 보지 않았습니다 — 침묵보다 나쁩니다. Step 4에서 소스에 없는 행이 보일 텐데 그걸 설명할 유일한 durable 기록이 바로 그 줄이기 때문입니다(이제 삭제 행 잔여를 기록합니다). 그리고 이 경로의 PostgreSQL 사용자가 *반드시* 가장 먼저 만나는 no-report Deploy 차단 메시지는 MySQL의 메커니즘인 "소스 바이너리 로그"를 확인하라고 했습니다 — 바로 다음 분기는 이미 엔진별로 분리돼 있던 같은 함수 안에서요.
- **start-point 카드가 그 아래 버튼과 모순됐습니다.** 슬롯 없는 PostgreSQL Automatic에서 카드는 활성화된 파란 "Start CDC" 바로 위에 호박색 "Action needed" 배지를 띄웠고(버튼 자신의 준비 판정은 WAL LSN으로 통과), **미리 선택된** 기본값을 "Automatic — needs a Full Load slot (unavailable)"로 표시했으며, 재스냅샷을 *Manual*이 하는 일로 제시했습니다 — 그래서 기본값을 그대로 두는 것이 "나는 그걸 선택하지 않았다"로 읽혔는데, 그게 정확히 Automatic이 하는 일입니다. 카드의 코드 주석은 이미 "슬롯 없이 Automatic을 고르는 건 dead end가 아니다"라고 적고 있었습니다. 이제 그 시작점은 **해결된 상태**로 취급되고, 라벨은 Automatic이 할 일을 명시하며, 안내는 원인별 해결책과 함께 비용을 말합니다. 커넥터 설정 프리뷰 — 그 안의 params 파일이 `PgSnapshotMode: initial` / `PgPublicationAutocreateMode: filtered`, 즉 도구 자신의 기계 판독 문구로 재스냅샷을 출력합니다 — 도 이 경로에서 early-return으로 사라지지 않습니다. MySQL은 늘 보여줬으니, PostgreSQL 경로가 다른 앱처럼 보이던 지점 하나가 함께 닫혔습니다.
- **한 메시지가 서로 다른 세 가지 원인을 모두 "슬롯 없음"으로 돌렸고, 그중 둘은 해결책까지 틀렸습니다.** `_cdc_watermark`는 `DONE`에 도달하지 못한 적재의 `slot_name`을 의도적으로 지우므로, 지워진 워터마크로는 "애초에 만들지 않음"과 "아직 인정하지 않음"을 구분할 수 없습니다 — 그래서 단지 실패한 적재의 사용자는 슬롯이 기록되지 않았다는 말을 듣고 전체 적재를 다시 돌리라는 안내를 받았습니다. 실패한 테이블만 재시도하면 충분한데도요(작업이 `DONE`이 되면 슬롯은 스스로 회복됩니다). 사용 가능한 슬롯을 두고 Manual을 고른 사용자도 슬롯이 없다는 말을 들었습니다. 이제 원인은 **원본 job**에서 읽고 경우마다 자기 해결책을 갖습니다: `no_slot` → "Full load + CDC"로 새로 시작, `unfinished_load` → 실패한 테이블 재시도, `manual` → Automatic으로 되돌리기, `no_watermark` → 여기서 읽은 것이 없으므로 "다시" 읽는다는 주장 자체를 하지 않음. 어떤 문구도 Full Load와의 소요 시간 등가를 말하지 않습니다 — 재스냅샷은 벌크 로더가 아니라 스트리밍 파이프라인을 통과하고, 이 저장소 자신의 측정값이 둘을 한 자릿수 차이로 두고 있습니다.
- **타깃 외래 키 사전조건이 MSK 지출이 승인된 *뒤에야* 확인됐습니다.** `Full Load만` 실행은 설계상 외래 키를 적용하고 검증하는데, 그게 바로 나중에 CDC로 전환한 세션이 강제된 FK를 타깃에 가진 채 도착하는 경로입니다 — 그런데 그 게이트는 Start CDC 다이얼로그와 워커 백스톱에만 있었습니다. 그래서 사용자는 MSK Serverless 클러스터 비용을 지불한 뒤 "Remove the target's foreign keys before streaming"으로 거부당하고, 클러스터는 유휴 상태로 과금됐습니다. 이제 같은 프로브가 Deploy 다이얼로그에서도 **순서 경고**로 실행됩니다(Deploy는 계속 활성 — 막다른 길이 아니기 때문입니다: 이 마이그레이션이 만든 FK는 Start 다이얼로그에 원클릭 제거가 있고 cut over가 다시 만들어 줍니다).
- **AI 어시스턴트의 CDC 진단이 모든 세션에서, 매 호출마다 죽어 있었습니다.** `get_cdc_pipeline_diagnostics`가 페이로드를 `_dm.cdc_start_mode()`가 아니라 `_dm.cdc_start_mode`로 만들어서, `json.dumps`가 `Object of type method is not JSON serializable`을 던지고 도구의 catch-all이 그걸 `{"status": "error", "message": "tool lookup failed"}`로 바꿨습니다. 모든 테스트 더블이 속성 가방이라 없는 이름이 `None`으로 풀리는 탓에 아무도 잡지 못했습니다. 회귀 테스트는 이제 **실제** `DataMigrationState`로 구동하고 도구가 `ok`로 답하는지 확인하므로, 앞으로 직렬화 불가한 필드가 추가되면 도구가 조용히 죽는 대신 빌드가 깨집니다.

### 문서

- 매뉴얼 §4.3의 핸드오프 설명("Debezium은 스냅샷 이후 첫 변경부터 스트리밍을 시작합니다 — '지금'부터가 아니며, 데이터를 다시 읽지도 않습니다")은 `Full load + CDC` 실행에만 참입니다. 이제 그 범위를 밝히고 `Full Load만` → CDC 동작을 가리킵니다. §10.1의 엔진 구분 없는 "CDC only … 새 Full Load 없이" 항목에 PostgreSQL 단서를 추가했습니다. `README.ko.md`와 `README.ja.md`에는 `README.md`가 가진 엔진 분기 문단이 빠져 있어서, 한국어·일본어 "한눈에 보기"는 워터마크가 두 경로를 무손실로 잇는다고만 주장했습니다. 3개 언어 모두 갱신했습니다.

## v0.1.543

### 수정

- **CDC VpcId 자동 채움이 관리형 배포에서는 애초에 동작할 수 없었고, 그 이유도 말하지 않았습니다.** 이 기능은 **소스** 데이터베이스의 `DBSubnetGroup`에서 VPC를 도출하는데, 앱 스택의 태스크 역할에 `rds:Describe*`가 **전혀** 없었습니다(IAM simulate: `rds:DescribeDBInstances` → `implicitDeny`, 두 배포 템플릿 모두 언급 없음). 읽기가 AccessDenied로 실패하고 예외는 버려져 필드가 그냥 비어 있었고, 이는 "도구가 시도조차 하지 않은 것"과 구분되지 않았습니다. RDS 권한이 있는 노트북 자격증명으로는 **동작하므로**, 권한 누락이 기능 퇴행처럼 보였습니다. 이제 두 템플릿이 `rds:DescribeDBInstances`와 `rds:DescribeDBClusters`를 부여합니다 — 두 번째가 중요한 이유는 Aurora 소스가 **클러스터** 엔드포인트로 주어지고 writer 멤버를 클러스터에서 해석하기 때문입니다 — 읽기 전용이며, 소스가 이 스택이 소유한 리소스가 아니라 운영자가 입력하는 임의의 엔드포인트이므로 `Resource: "*"`입니다. **이것은 템플릿 변경입니다: image-only 스택 업데이트로는 자동 채움이 계속 깨진 채로 남습니다**(v0.1.503의 PG-CDC 권한과 같은 함정) — 앱 스택에 full-template 업데이트가 필요합니다.
- **그리고 실패가 더 이상 조용하지 않습니다.** 도출이 실패한 **이유**를 기록해 VpcId 필드에 호박색으로 표시합니다: AccessDenied면 빠진 두 액션을 이름으로 대고 앱 스택을 업데이트하라고(또는 VPC를 직접 입력하라고) 안내하며, RDS가 아닌 소스(EC2의 자체 관리 PostgreSQL, 또는 교차 계정 엔드포인트)면 권한 탓이 아니라 도출할 `DBSubnetGroup`이 없다고 말합니다. 자동 채움은 어떤 경우에도 진행을 막지 않고, 필드는 항상 직접 수정할 수 있습니다.

## v0.1.542

### 수정

- **Data Migration 단계 전체가 오류 경계로 떨어졌습니다("Data Migration could not be displayed", TypeError).** `_render_cdc_live_monitoring`이 두 개의 훅(CDC가 Aurora DSQL 값 한도 초과로 버린 행의 인앱 복구)을 **호출부**와 그것이 렌더하는 dead-letter 패널에는 받았지만 **중간에 있는 자기 시그니처**에는 받지 못해, 렌더마다 `TypeError: _render_cdc_live_monitoring() got an unexpected keyword argument 'lob_candidates_for'`가 발생했습니다. 이제 시그니처가 둘을 받아 필요한 패널로 전달합니다.
- **4,401개 테스트가 이를 통과시켰으므로, 이 부류를 정적으로 검사합니다.** 키워드 인자 불일치는 호출이 **실행될 때만** 발생합니다 — `test_no_undefined_globals`가 만들어진 NameError 부류와 똑같고, 이 렌더 경로를 실제 배선으로 실행하는 테스트가 없었습니다. 새 검사는 패키지의 모든 모듈을 파싱하고 패키지 내 import를 해석해, 우리 함수에 전달되는 키워드 중 그 함수가 받지 않는 것을 보고합니다. 의도적으로 보수적이라(`**kwargs` 수신자, `**spread` 호출, 모듈 내에서 재바인딩된 이름은 건너뜀) 실패는 항상 실제 TypeError입니다. 보고된 버그로 검증: 수정을 되돌리면 `line 447: _render_cdc_live_monitoring(...) does not accept keyword 'lob_candidates_for'`를 정확히 지목합니다. 처음 만든 버전은 **모듈 내부만** 봐서 정작 그 버그를 지나쳤습니다(호출부와 정의가 다른 모듈) — 그래서 import 해석이 포함됐습니다.

### 변경

- **Full Load의 "finished with issues" 요약이 바로 위 패널을 되풀이하지 않습니다.** 영향받은 테이블이 **하나**이고 다른 문제가 없을 때, 같은 건수와 같은 테이블명을 다시 말하고 "위에 나열되어 있습니다"를 덧붙이며, 같은 조치 3개가 패널에 **버튼**으로 있는데도(AI Assist / Exclude column & reload / Reload) 산문으로 다시 설명했습니다 — 바로 아래에 "Accept quarantined rows & continue"까지 있는데 한 사실에 박스가 둘이었습니다. 이제 판정은 패널이 말할 수 없는 것만 담은 한 줄입니다(격차를 닫거나 수용하기 전까지 Validation이 부족분을 보고하고 cut over가 막힙니다). 집계는 집계할 것이 생기면 돌아옵니다: 두 번째 영향 테이블, 실패, 또는 실제 행 수 불일치. 그리고 "N without a source count to compare"(Rows 열의 "—", 즉 사전 추정치가 없음)가 영구 손실과 한 문장에 묶여 결함이 더 있는 것처럼 읽혔는데, 이제 판정 **다음에** 별도 `info` 줄로 나옵니다.

## v0.1.541

### 수정

- **도구가 직접 권고한 리모델인데도, 그리고 로더는 이미 준비돼 있었는데도 Schema Apply가 `datatype text[] not supported`로 실패했습니다.** Evaluation은 DSQL 미지원 PostgreSQL 타입을 UNSUPPORTED로 표시하고 대상까지 알려줬지만(배열 → `jsonb`, `numrange` → `text`, `money` → `numeric`, `inet`/`xml`/`bit`/geometric/`tsvector` → `text`), Schema Conversion은 "v1은 자동 치환하지 않는다"는 이유로 소스 타입을 그대로 내보냈습니다 — 그래서 `CREATE TABLE`이 반드시 거부되고, 그런 컬럼 하나가 테이블 전체와 그 인덱스까지 실패시켰습니다. 이제 변환기가 자기가 권고하는 치환을 실제로 적용하고, UNSUPPORTED 막다른 길이 아니라 MANUAL 타입 변경으로 보고합니다. 안전한 근거는 `_pg_read_expression`이 생긴 이후 데이터 경로가 이미 이 대상들로 읽어 왔다는 것입니다: 배열은 `to_jsonb`, `money`는 `numeric` 캐스트, 나머지는 텍스트 캐스트. 실제 Aurora DSQL 클러스터에서 끝까지 검증 — 변환된 `products` DDL이 적용되고, 도구 자신의 SELECT 식으로 읽은 행이 `tags`는 jsonb 배열로, `price_band`는 `'[300,400)'`로 삽입됩니다.
- **그런 컬럼 위의 인덱스는 조용히 사라졌는데, 이제 치환 대상이 인덱싱 가능하면 함께 살아납니다.** 인덱스 필터가 "컬럼 타입이 미지원"을 기준으로 했기 때문에 `inet`이나 geometric 컬럼의 인덱스가 아무 경고 없이 없어졌습니다 — 도구가 text로 저장하라고 권고한 그 컬럼에서요. 이제 **치환된** 타입을 기준으로 합니다: `text`/`numeric`은 인덱싱 가능하므로 인덱스가 나가고, `json`/`jsonb`/`bytea`는 DSQL 데이터 타입 문서상 "Index support: No"이므로 배열의 인덱스는 계속 제외됩니다(제외된 인덱스 안내에도 그대로 이름이 남습니다). MySQL 공간 타입은 기존 bytea 처리를 유지합니다 — 치환은 PostgreSQL 전용입니다.
- **identity 컬럼이 있는 테이블에서는 적용된 DDL 파서 3개가 모두 빈 결과를 반환했습니다.** sqlglot은 identity `CACHE` 옵션을 파싱하지 못하며(그래서 그 절을 raw 텍스트로 주입합니다) `sqlglot.parse_one`이 예외를 던져 `parse_target_column_types`·`parse_target_primary_key`·`parse_target_generated_columns`가 각각 빈 값으로 폴백했습니다. PostgreSQL identity 키가 identity 타깃을 기본값으로 갖게 된 순간(v0.1.534) 이것이 **일반적인** 경우가 됐고, 결과는 코드 자신의 주석이 경고한 그대로입니다: Full Load의 값 변환이 **소스** 타입으로 폴백해, 리모델된 컬럼의 값이 소스 타입으로 전송되고 Aurora DSQL이 불투명한 드라이버 오류로 거부했습니다. 사용자가 DDL 편집기에서 직접 바꾼 타입 remap도 같은 이유로 무시됐습니다. 이제 셋 모두 파싱 전에 identity 절을 제거합니다.

## v0.1.540

### 수정

- **Schema Conversion 화면이 열리자마자 "Nothing was generated"가 뜨고 Generate가 이미 비활성이라 "Reset all"을 요구했습니다 — v0.1.539가 없애려던 바로 그 막다른 길이, 반대쪽에서 다시 나타난 것입니다.** 그 릴리스는 **커밋** 경로가 변환 결과 없는 선택을 기록하지 못하게 막았지만, `session_persistence`는 `generated_node_ids`를 **복원**하기도 합니다. 그래서 이전에 저장된 범위가 새로 연 화면에 되살아나고, 재-introspection된 inventory에서는 그 노드 id가 더 이상 맞지 않아 아무것도 해석되지 않습니다. 그 결과 화면은 DDL이 하나도 없는 상태로 "생성 완료" 모드에 갇혔습니다. 이제 변환 결과가 없는 커밋된 범위는 "미생성" 상태로 자기 치유되어 "Generate DDL for selected"가 다시 활성화되고, 배너는 실제로 무슨 일이 있었는지("이 세션에 저장된 객체가 소스와 더 이상 일치하지 않습니다")와 무엇을 하면 되는지를 말합니다 — 더 이상 "Reset all"로 보내지 않습니다.

## v0.1.539

### 수정

- **아무것도 변환하지 못한 Generate가 버튼을 "Reset all" 뒤로 잠가서, 체크 실수 하나에 세션 전체를 리셋해야 했습니다.** 오브젝트 브라우저에서 스키마 행만 체크하면 테이블/뷰 미리보기가 나오지 않는데도 체크된 범위가 그대로 "생성된 범위"로 커밋됐습니다 — 그러면 화면이 생성 완료 모드로 바뀌고 "Generate DDL for selected"가 비활성화되면서 "새 선택으로 생성하려면 Reset all을 쓰라"는 안내가 떴습니다. DDL이 하나도 나오지 않은 시도인데도 말입니다. 이제 변환 결과가 없는 Generate는 **실패**로 취급해 범위를 그대로 두므로, 객체를 체크한 뒤 Generate를 다시 누르면 됩니다.
- **그 사실을 알리는 메시지가 평범한 회색 텍스트라 눈에 띄지 않았습니다.** "No tables or views were selected"가 `inline_hint(tone="neutral")`이어서, 아무 일도 하지 않은 Generate가 "눈에 보이는 일을 하지 않은" 것처럼 보였습니다. 진행을 막는 조치 필요 사항이므로 프로젝트 디자인 시스템 기준 `error`이고, 이제 빨간 알림으로 표시되며 가장 흔한 원인(스키마 행 체크는 그 안의 객체를 선택하지 않음)까지 설명합니다.
- **"Start over"가 RESET을 입력해도 한 글자를 더 눌러야 활성화됐습니다.** 확인 게이트가 raw DOM `input`/`keyup` 이벤트에서 돌면서 필드 값을 읽었는데, Quasar가 아직 동기화하지 않아 R-E-S-E-T를 다 입력해도 서버는 여전히 "RESE"를 들고 있었고 버튼은 비활성 상태였습니다. 스페이스를 누르면 이벤트가 한 번 더 발생해 그때 "RESET"이 도착하고 `.strip()`으로 통과 — 버튼이 무작위로 풀리는 것처럼 보인 이유입니다. 이제 게이트는 값을 페이로드로 갖는 모델 동기화 핸들러에서 돌고, 클릭 시점에 다시 검증합니다(RESET을 넣어 활성화한 뒤 다른 값으로 고쳤다면 리셋되지 않습니다).
- **"Start over" 후 시크릿 ARN과 DSQL 엔드포인트가 다시 나타나 "리셋이 안 됐다"처럼 보였습니다.** 리셋은 세션 자신의 시크릿 id와 타깃 설정을 실제로 지웁니다. 다시 보이는 값은 앱 스택의 `SourceSecretArn` / `DsqlClusterArn`이 attestation 환경변수를 통해 **마지막 fallback**으로 채워진 것이며, 사실 이 배포에서 사용할 수 있는 유일한 값입니다. 이제 각 필드가 출처를 밝히고 다른 값을 넣으면 왜 실패하는지 설명합니다(다른 시크릿은 태스크 역할이 읽을 수 없고, Aurora DSQL의 IAM 토큰은 한 클러스터용으로 발급됨). 운영자가 다른 값을 직접 입력한 경우에는 침묵합니다 — 그때는 기존의 잘못된 클러스터 경고가 올바른 메시지입니다.

## v0.1.538

### 수정

- **복합 키 전략을 선택하면 호박색 알림 2개가 떠서, 사용자가 직접 고른 선택이 테이블의 문제처럼 읽혔습니다.** 나란히 있는 "Server-generated (IDENTITY)" 타일의 같은 성격의 알림은 이미 `info`였으므로 선택기 내부도 일관되지 않았습니다. 프로젝트의 심각도 규칙(예상되거나 선택적인 것은 `info`, 호박색은 실제 문제)에 따라 둘을 분리했습니다. "복합 키로 애플리케이션에서 달라지는 것"은 `info`입니다 — 운영자가 방금 선택한 것의 결과이기 때문입니다(쿼리·조인·upsert가 전체 복합 키를 사용, 원래 키의 유일성은 도구가 만드는 UNIQUE 인덱스로 유지, CDC는 모든 키 컬럼을 캡처에 유지). 선행 컬럼의 불변성은 성격이 다르므로 **호박색을 유지**합니다: 도구가 검증할 수 없는 **전제 조건**이고, 어기면 행이 조용히 그리고 되돌릴 수 없게 사라집니다 — 이제 문제 보고가 아니라 확인 요청으로 읽힙니다("Confirm that 'user_id' is never UPDATEd on the source … The tool cannot verify this, and getting it wrong loses rows").

## v0.1.537

### 수정

- **PostgreSQL enum 컬럼은 애초에 마이그레이션할 수 없었고, 결과 문구는 그 이유조차 말하지 못했습니다.** `format_type`은 사용자 정의 타입의 이름만 돌려주고 `pg_type.typtype`은 전혀 읽지 않았으므로, `ecommerce.order_status`는 composite이나 domain과 구분되지 않았습니다. 그래서 메시지는 세 가지를 모두 늘어놓고("a PostgreSQL enum -> text; a composite type -> separate columns or jsonb") 실제 이유를 말하지 않았으며, 컬럼을 리모델하는 데 필요한 유일한 정보인 허용 값도 보여주지 못했습니다. 한편 Schema Conversion은 enum 타입을 그대로 내보냈고 Aurora DSQL에는 `CREATE TYPE`이 없으므로(라이브 검증: `CREATE TYPE ... AS ENUM` → `CREATE TYPE not supported`) `CREATE TABLE` 전체가 적용 단계에서 거부됐습니다. 이제 타입의 **종류**와 enum의 **라벨**을 introspection하고(이미 있던 조인에 컬럼 두 개 추가), enum 컬럼은 MySQL `ENUM`이 늘 받아온 것과 동일한 변환을 받습니다: 같은 값 목록에 대한 `CHECK`가 붙은 `text`, 그리고 버려지던 `DEFAULT`도 평문 텍스트 리터럴로 이어집니다. 실제 Aurora DSQL 클러스터에서 끝까지 검증: 변환된 DDL이 적용되고, `DEFAULT`가 채워지고, 유효한 라벨은 삽입되고, 잘못된 값은 `CHECK`가 거부합니다. 더 이상 마이그레이션을 막는 것이 없으므로 UNSUPPORTED 등급도 해제됩니다.
- **"enum"은 타입 이름이 아니라 종류이며, 문구가 이를 따릅니다.** PostgreSQL에는 `enum`이라는 타입이 없습니다 — `CREATE TABLE t (c enum)`은 `type "enum" does not exist`로 실패하고 `pg_type`에도 해당 행이 없습니다 — 따라서 "user-defined ENUMERATED type(`CREATE TYPE ... AS ENUM`)"이라고는 말할 수 있지만 `enum`을 타입처럼 제시해서는 안 됩니다. 이제 종류별로 실제 이유를 말합니다: enum·composite·range는 `CREATE TYPE`이 없어 타깃에 존재할 수 없습니다. 그리고 risk 줄의 "Aurora DSQL has no CREATE TYPE, so a user-defined type cannot be created there" 문장은 실제로 사용자 정의 타입이 있을 때만 붙으므로, 내장 미지원 타입(`inet`, `money` 등)에는 영향이 없습니다.
- **DOMAIN 컬럼이 UNSUPPORTED로 보고됐는데 이는 틀렸습니다 — Aurora DSQL은 `CREATE DOMAIN`을 지원합니다.** 라이브 검증: domain이 생성되고, 컬럼 타입으로 사용되고, 범위를 벗어난 값은 그 `CHECK`가 거부합니다. 이제 결과 문구가 그 사실을 밝히고 실제 공백을 말합니다(컨버터가 아직 domain DDL을 내보내지 않으므로, 타깃에 domain을 먼저 만들거나 컬럼을 domain의 기반 타입으로 바꾸고 `CHECK`를 컬럼에 다시 붙여야 합니다).
- **두 엔진의 enum 변환 노트가 "미지원"이 아니라 "무엇이 일어났는지"로 시작하며 같은 내용을 말합니다.** 이제 두 경로가 같은 일을 하기 때문입니다: 값 도메인은 `CHECK`로 보존되고, 실제로 달라지는 두 가지를 명시합니다 — 정렬·비교가 TEXT가 되고(enum은 **선언 순서**로 정렬되며 알파벳 순이 아니므로 이 컬럼의 `ORDER BY`나 범위 조건이 달라집니다), 값 추가는 `ALTER TYPE ... ADD VALUE`가 아니라 `ALTER TABLE ... DROP/ADD CONSTRAINT`가 됩니다.

## v0.1.536

### 수정

- **PostgreSQL `STORED` 생성 컬럼이 "Aurora DSQL에는 대응물이 없다"는 근거로 파괴되고 있었습니다. DSQL에는 있습니다.** 실제 클러스터에서 검증: `GENERATED ALWAYS AS (expr) STORED`가 수락되고, `INSERT` 시 값이 계산되며(3 × 2.50 → 7.50) `UPDATE` 시 재계산되고(→ 10.00), `pg_attribute.attgenerated`가 `'s'`이며, 값을 명시한 `INSERT`는 거부됩니다 — PostgreSQL과 동일합니다. `VIRTUAL`은 syntax error입니다(PostgreSQL 17에도 없습니다). 그런데도 도구는 절을 버리고 일반 컬럼을 만든 뒤, Evaluation·Schema Conversion(2곳)·AI grounding(2곳)·매뉴얼 3종에서 "애플리케이션에서 값을 계산하라"고 안내했습니다 — 불필요한 작업이고, **apply 후에는 되돌릴 수 없습니다**(DSQL은 컬럼에서 식을 `DROP`할 수는 있어도 `ADD`할 수는 없습니다). 이제 식을 다시 출력하므로 타깃이 값을 계속 계산합니다: 드리프트도, 재구현할 것도 없습니다. `VIRTUAL`, 식이 수집되지 않은 컬럼(MySQL 소스 전부 — introspection이 `GENERATION_EXPRESSION`을 읽지 않음), 기본 키에 포함된 생성 컬럼은 각각의 사유와 함께 여전히 일반 컬럼으로 생성됩니다.
- **절은 RAW 텍스트로 주입합니다 — sqlglot이 실제 `pg_get_expr` 출력을 훼손하기 때문입니다.** 재파싱·재렌더링되는 DDL 빌더로 내보내면 맞아 보이면서 PostgreSQL이 실제로 저장한 것을 조용히 망칩니다. 측정 결과: `(tags #>> '{a,b}'::text[])` → `CAST(tags #>> '{a,b}' AS TEXT[])`; `((tags -> 'a') ->> 'b'::text)` → `operator does not exist: text ->> unknown`; `date_part('year'::text, d)` → `EXTRACT(CAST('year' AS TEXT) FROM d)`; `((name IS NOT NULL))::integer` → `ParseError`로 **테이블 전체**가 중단되고 다른 모든 컬럼까지 함께 망가집니다. 이제 네 형태 모두 바이트 단위로 보존됩니다(identity `CACHE` 절과 동일한 기법).
- **Full Load가 타깃이 계산하는 컬럼을 제외합니다 — 보존을 안전하게 만드는 핵심입니다.** DSQL은 생성 컬럼에 값을 공급하는 쓰기를 거부하며(SQLSTATE `428C9`) 이는 영구 오류이므로, 절을 보존한 상태로 그대로 두면 모든 배치가 실패하고 모든 행이 격리됩니다 — 재현 결과 64행이 127개 문장이 되어 0행 적재, 64행 영구 폐기였습니다. 해당 컬럼은 하나의 `TableDef` 필터로 keyset `SELECT`, `INSERT` 컬럼 목록, `ON CONFLICT DO UPDATE SET` 목록에서 모두 빠집니다. 어떤 컬럼인지는 기본 키와 똑같이 **두 신호**로 결정합니다: 이번 실행이 타깃을 재생성할 때는 적용된 DDL, 기존 타깃에 append할 때는 **라이브 카탈로그** — 구버전(절을 제거했던)·고객 자신의 DDL·편집 후 되돌린 스크립트로 만들어진 타깃은 이번 변환이 GENERATED라고 해도 실제로는 일반 컬럼일 수 있고, 그때 DDL을 믿으면 모든 행에 NULL이 조용히 기록됩니다. 카탈로그를 읽을 수 없으면 UNKNOWN으로 보고 추측 대신 적재를 거부하며, 생성 컬럼이 전혀 없는 테이블은 추가 왕복 없이 기존 경로를 그대로 탑니다.
- **CDC는 보존된 생성 컬럼을 스트림에서 제외합니다**(`column.exclude.list`). 같은 이유로 싱크의 쓰기가 거부되어 dead-letter 되기 때문입니다. PostgreSQL 17 이하는 생성 컬럼을 아예 publish하지 않으므로 거기서는 보험이고, publication이 publish를 선택할 수 있는 PostgreSQL 18에서 실질적으로 작동합니다.
- **`pg_attribute.attgenerated`를 읽고도 boolean으로 버려서, 지원되는 종류가 미지원처럼 보였습니다.** `ColumnDef.generated_kind`('STORED'/'VIRTUAL')가 이를 보존합니다 — `identity_generation`과 같은 수정 — 그리고 소스 DDL 패널이 `STORED`를 하드코딩하는 대신 실제 종류를 렌더링하므로, PG18 `VIRTUAL` 컬럼이 DSQL이 받아들이는 종류로 잘못 표기되지 않습니다.
- **MySQL 생성 컬럼 결과가 스스로 던진 질문에 이제 답합니다.** "**대상에서 지원되면** PostgreSQL GENERATED 컬럼으로 재생성하라"는 이렇게 바뀝니다: DSQL은 `STORED`를 지원하지만 MySQL 식은 옮길 수 없습니다(introspection이 `information_schema.COLUMNS.GENERATION_EXPRESSION`을 읽지 않음) — 따라서 적용 전에 DDL 편집기에서 직접 다시 넣거나(PostgreSQL 문법으로 번역) 애플리케이션에서 계산하고, 나중에는 식을 추가할 수 없으므로 apply 전에 결정하라고 안내합니다.

## v0.1.535

### 수정

- **Aurora DSQL 허용치를 넘는 길이로 선언된 PostgreSQL `varchar`/`char`가 적용 단계에서 `CREATE TABLE` 전체를 실패시켰고, 사전 경고가 전혀 없었습니다.** DSQL은 선언 길이를 `varchar` 65535바이트, `char` 4096바이트로 제한합니다(라이브 검증: `VARCHAR(65536)` → `Datatype limit greater than 65535 bytes not supported for varchar`). PostgreSQL은 약 1 GB까지 허용하며, `dsql_lint`도 진단을 내지 않아 린터 역시 잡지 못했습니다. 이제 해당 컬럼은 `text`로 변환합니다 — 상한으로 깎으면 소스가 정상적으로 담고 있는 값을 거부하게 되므로, `text`가 소스 범위를 더 많이 보존합니다 — 그리고 무엇이 사라지는지 경고합니다: 길이 제한은 더 이상 강제되지 않고, 고정 길이 컬럼은 공백 패딩 의미도 잃습니다. 새 Evaluation 결과(`PG_CHARACTER_LENGTH`)가 같은 내용을 알려주므로, 운영자가 적용 시점에 처음 마주치는 일이 없습니다.
- **값 크기 제한을 모든 타입에 1 MiB로 보고해, 길이 제한 없는 `varchar`의 여유를 16배 과대 안내했습니다.** 이제 타입별 수치를 사용합니다. Aurora DSQL "Supported data types" 문서 기준이며 압축되지 않는 값으로 라이브 재검증했습니다: `text`/`bytea`/`json`/`jsonb` 1 MiB, `varchar` 65,535바이트, `char` 4,096바이트. 압축 예외 범위도 바로잡았습니다 — DSQL은 문자·json 타입을 압축하지만 `bytea`는 **압축하지 않으며**, 키 컬럼도 압축하지 않습니다 — 따라서 `bytea` 결과가 존재하지 않는 여유를 암시하지 않습니다.
- **값 크기 probe가 `json`/`jsonb` 컬럼을 측정하지 못하면서, 측정 못 한 컬럼을 초록색 PASS 안에 넣어 보고했습니다.** `octet_length`에는 json/jsonb 오버로드가 없어(`function octet_length(jsonb) does not exist`) 해당 문장이 실패하고, PostgreSQL은 실패한 문장 이후 트랜잭션을 중단 상태로 두므로 **그 뒤 모든 컬럼도 실패**했습니다 — probe 자신의 "한 컬럼의 실패가 다른 컬럼을 잃게 하지 않는다"는 설명과 정반대였습니다. 그리고 측정되지 않은 컬럼은 "초과하지 않음"으로 취급되어 PASS에 나열됐습니다. 이제 json/jsonb는 `octet_length(col::text)`로 측정하고, 실패마다 롤백한 뒤 statement timeout을 재적용해(롤백된 트랜잭션에 `SET LOCAL`이 묶여 있었으므로) 남은 컬럼을 계속 측정하며, 측정 불가 컬럼은 미확정으로 보고합니다 — 그런 컬럼이 하나라도 있으면 PASS가 아니라 INFO로 내려갑니다.
- **파티션 테이블에 대해 Evaluation과 Schema Conversion이 서로 다른 답을 줬습니다.** Evaluation은 "Manual partitioning is not used by Aurora DSQL" / "수동 파티셔닝을 제거하라"며 MANUAL·MEDIUM으로 등급했고, 컨버터는 동일한 사실을 손실 0건의 RECOMMENDATION으로 등급하며 깨끗한 대상 DDL을 만들었습니다. Evaluation 문구는 PostgreSQL 소스에 대해 두 가지로 틀렸습니다: MySQL 용어를 썼고, "수동 파티셔닝을 제거하라"는 운영자가 **해서는 안 되는** 작업입니다(이 도구는 소스를 읽기만 합니다). 대상에서도 할 일이 없습니다(컨버터가 `PARTITION BY`를 내보내지 않고 파티션을 한 테이블로 합칩니다). 이제 결과는 컨버터의 엔진별 문구를 그대로 사용하므로 둘이 다시 어긋날 수 없습니다.
- **collation 결과가 Aurora DSQL에 없는 세 가지 해법을 권고했습니다.** 모두 실제 클러스터에서 검증: DSQL은 `C`/`POSIX`/`default` collation만 허용하며(`unicode`, `ucs_basic`은 `pg_collation`에 있지만 사용 시 `provided collation is not supported`로 거부됨) "대상이 지원하는 `COLLATE` 절로 명시 정렬"은 불가능하고, `unaccent()`도 없으며, DSQL이 `LC_CTYPE=C`로 동작하므로 `lower()`/`upper()`는 ASCII만 접습니다 — `lower('JOSÉ')`는 `'josÉ'` — 따라서 권고된 `lower(col)` 정규화는 악센트 데이터에 작동하지 않습니다. 이제 실제로 가능한 방법(애플리케이션이 정규화된 정렬·매칭 키를 저장)을 안내하고, 빠져 있던 절반도 공개합니다: `ILIKE`와 `~*`는 비ASCII 텍스트에서 대소문자 무관 매칭을 멈추므로 결과의 **순서만이 아니라 어떤 행이 반환되는지**가 달라집니다.
- **MySQL의 oversized-LOB 결과는 여전히 도구가 할 수 있는 일을 숙제로 넘겼습니다.** "1 MiB를 넘는 값이 없는지 확인하라"는 이제 이를 측정하는 Data Migration 사전 점검을 가리키며, PostgreSQL 쪽(v0.1.531)과 같아졌습니다.

## v0.1.534

### 수정

- **PostgreSQL identity / `serial` 기본 키가 값 생성 기능을 조용히 잃었고, 기본 타일은 바뀐 게 없다고 말했습니다.** 소스 컬럼은 `id integer GENERATED BY DEFAULT AS IDENTITY`인데 기본 변환은 `"id" INT NOT NULL`을 내보냈습니다. Aurora DSQL의 identity 컬럼은 `bigint`여야 하고 `CACHE`를 명시해야 하므로(문서에 기재되어 있고 `dsql_lint`도 `integer GENERATED ... AS IDENTITY`를 거부), 컬럼의 정확한 타입 보존과 값 생성 보존은 동시에 불가능합니다 — 그런데 도구는 애플리케이션을 깨뜨리는 쪽(타입)을 기본으로 택했습니다. 게다가 기본 타일 "Keep source PK"는 "Target key stays (id), exactly as on the source. **Nothing in the application changes**"라고 설명하면서, 바로 옆 변환 경고는 애플리케이션이 "매 insert마다 값을 공급해야 하며, DB가 생성해 주는 데 의존한 앱은 실패하거나 충돌한다"고 말했습니다. 이제 PostgreSQL 소스는 적용 가능한 곳에서 `Server-generated (IDENTITY)`를 기본값으로 사용해 대상이 키를 계속 생성하고, Keep 타일은 소스가 키를 생성하는 테이블에서 "앱 변경 없음"을 약속하지 않으며, Evaluation 결과도 불필요한 작업을 지시하는 대신 기본 동작을 설명합니다. **MySQL 소스는 의도적으로 그대로 둡니다** — `AUTO_INCREMENT`는 identity 컬럼과 다른 메커니즘이므로 identity로의 전환은 Schema Conversion에서의 명시적 선택으로 남습니다(확장 비용이 실제로 발생하는 엔진이기도 합니다: `bigint unsigned`는 `numeric(20,0)`으로 매핑되고 identity는 `bigint`여야 하므로 2^63-1을 넘는 값은 적재에 실패합니다).
- **선택기가 실제로 생성되는 전략과 다른 전략을 표시할 수 있었습니다.** 선택기는 저장된(편집된) 대상 DDL에서 상태를 유도하며 "저장된 것 없음"을 Keep으로 읽었는데, 이는 Keep이 유일한 기본값일 때만 옳았습니다. 이제 컨버터와 동일한 테이블별·엔진별 기본값을 해석하므로 선택된 타일이 옆 DDL 패널과 일치합니다. 같은 이유로 "Keep source PK"는 오버라이드를 지우는 대신 자기 스크립트를 저장합니다 — 기본값이 identity인 소스에서 지우기는 운영자가 방금 거부한 그 전략을 다시 돌려주는 동작이었습니다.
- **복합 기본 키에 `IDENTITY_WITH_CACHE`를 적용하면 선택기가 제공하지도 않는 identity가 생성됐습니다.** 적용 가능 규칙(생성 컬럼과 동일한 단일 컬럼 기본 키)이 UI의 비공개 헬퍼로 있었고 컨버터는 전략을 무조건 적용했기 때문에, 같은 테이블에 대해 두 곳이 다른 판단을 할 수 있었습니다. 이제 하나의 공유 술어를 쓰고, 복합 키에 대한 명시적 요청은 사유와 함께 평문 정수로 대체됩니다.

## v0.1.533

### 수정

- **DSQL이 지원하지 않는 타입으로 캐스팅하는 컬럼 DEFAULT가 그대로 생성되어, DEFAULT에 대한 언급 없이 `CREATE TABLE` 전체가 적용 단계에서 실패했습니다.** PostgreSQL enum 컬럼은 `DEFAULT CAST('image' AS ecommerce.media_type)`(또는 `'image'::ecommerce.media_type` 표기)를 가집니다. 컬럼 자체는 `text`로 재모델링되고 Evaluation도 그렇게 하라고 안내하지만, DEFAULT 안의 캐스트는 그 수정에도 살아남아 Aurora DSQL에 존재하지 않는 타입을 가리키므로 테이블은 여전히 `type "ecommerce.media_type" does not exist`로 거부됩니다. 이제 DEFAULT를 생략하고 원본 식을 인용한 이유를 함께 제시하므로, 운영자가 DDL에서 평문 리터럴로 다시 넣거나 적용 후 `ALTER TABLE`로 추가할 수 있습니다. `nextval('s'::regclass)`와 그 외 식 전용 카탈로그 캐스트(`regtype`, `regproc`, `oid` 등)는 제외되어, 시퀀스 DEFAULT는 계속 시퀀스 사유로 설명됩니다.
- **"일반 테이블로 재구현하라"고 하면서 재구현할 대상을 알려주지 않았습니다.** PostgreSQL 머티리얼라이즈드 뷰는 Aurora DSQL에서 미지원이며 권고는 재작성인데, 인트로스펙션이 관계의 이름만 수집해 `ViewDef.definition`이 비어 있었고, HTML 평가 보고서를 내보낸 뒤에는 원본으로 되돌아가 쿼리를 확인할 수도 없었습니다. `pg_get_viewdef()`는 그 관계를 이미 찾아낸 동일한 카탈로그 조회의 컬럼 하나이므로, 이제 정의 쿼리를 읽어 결과에 인용합니다(한 줄로 정규화, 600자로 제한하고 나머지는 원본에서 읽는 방법을 안내). 외래 테이블에는 이 문구가 붙지 않습니다 — 그 형태는 쿼리가 아니라 외부 서버이기 때문입니다.
- **Evaluation과 Schema Conversion이 해당 타일이 아예 표시되지 않는 테이블에도 "'Server-generated (IDENTITY)' 전략을 선택하라"고 안내했습니다.** 선택기는 생성 컬럼과 동일한 단일 컬럼 기본 키에만 IDENTITY를 제공하므로, serial 컬럼을 포함한 복합 키(예: `order_events PRIMARY KEY (id, occurred_at)`)에서는 세 곳 모두 화면에 없는 컨트롤을 가리키면서 이유도 알려주지 않았습니다. 이제 실제로 제공될 때만 전략을 언급하고, 그렇지 않으면 기본 키가 복합임을 밝히고 구성 컬럼을 나열하며 운영자가 실제로 할 수 있는 조치(애플리케이션에서 값 공급, 또는 적용 후 대상에 IDENTITY 추가)를 제시합니다.

## v0.1.532

### 수정

- **렌더된 소스 DDL이 identity 절을 숨겨서, 가장 크게 바뀌는 컬럼이 "변화 없음"으로 보였습니다.** PostgreSQL identity 컬럼은 `pg_attrdef` 기본값이 **없으므로** 렌더러의 `DEFAULT` 분기가 대신할 수 없고, `id integer GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY` 가 그냥 `"id" integer NOT NULL` 로 렌더됐습니다 — 변환된 타깃과 바이트 단위로 동일합니다. 소스와 타깃을 나란히 비교하는 운영자는 **값 생성이 마이그레이션에서 살아남지 못하는** 바로 그 컬럼에서 아무 차이도 못 봤습니다. `AUTO_INCREMENT` finding이 경고하는 내용이 정확히 그것입니다. (MySQL 렌더러는 같은 이유로 늘 `AUTO_INCREMENT` 를 출력해 왔습니다.) 이제 절을 표시하며, 어느 스펠링인지도 함께 밝힙니다: `pg_attribute.attidentity` 를 이미 읽고 있었는데 boolean으로 좁혀서, `GENERATED ALWAYS`(`OVERRIDING SYSTEM VALUE` 없는 명시적 `INSERT` 값을 **거부**)인지 `GENERATED BY DEFAULT`(수락)인지를 버리고 있었습니다.
- **생성 컬럼의 식을 카탈로그에서 플래그로만 읽어서, 도구가 운영자에게 "가서 읽으라"고 한 바로 그것을 보여줄 수 없었습니다.** 패널은 `/* GENERATED column - expression not captured */` 를 출력하는데 `GENERATED_COLUMN` finding은 "read the generating expression from the source, since it is not carried over" 라고 했습니다 — 도구 안에서는 불가능했습니다. `attgenerated` 는 컬럼이 생성 컬럼**이라는 사실**만 말합니다. 식은 `pg_attrdef` 에 있고 추가 권한도 필요 없으므로, 이제 함께 선택해 렌더합니다: `line_total numeric(12,2) GENERATED ALWAYS AS (((quantity)::numeric * unit_price)) STORED`. 타깃 DDL로는 절대 내보내지 않습니다 — Aurora DSQL에는 생성 컬럼이 없습니다 — 운영자가 무엇을 재구현해야 하는지 보기 위한 것입니다. 라이브 PostgreSQL 17으로 종단 확인했습니다.

## v0.1.531

### 수정

- **PostgreSQL 파티션 테이블에서 CDC가 아무것도 복제하지 않았습니다 — 조용히.** 도구는 파티션 부모를 하나의 타깃 테이블로 접으므로 Debezium의 `table.include.list`는 **부모**를 가리킵니다. 그런데 PostgreSQL publication의 기본값은 `publish_via_partition_root = false` 입니다: 파티션 부모를 지정한 publication은 **리프로 확장**되고 모든 변경을 **리프의** 릴레이션 이름으로 발행합니다. 라이브 PostgreSQL 17으로 확인 — `pubviaroot` 가 `f` 이고 `pg_publication_tables` 가 `order_events` 대신 `order_events_2026q3`/`_2026q4` 를 반환했습니다. 따라서 모든 변경이 include-list에서 걸러져 버려졌습니다: 커넥터는 돌고 슬롯은 전진하는데 행은 하나도 도착하지 않습니다. 이제 publication을 `WITH (publish_via_partition_root = true)` 로 생성하며, 이는 두 번째 증상도 함께 해결합니다 — 재사용 reconcile이 `pg_publication_tables` 와 비교하므로 요청한 부모 이름과 영원히 일치하지 않아 파티션 소스의 모든 재실행을 거부했습니다.
- **`numeric` 정밀도를 38로 깎았는데, Aurora DSQL에는 더 이상 그 한도가 없습니다 — 자릿수가 조용히 사라졌습니다.** `_DSQL_NUMERIC_MAX_PRECISION = 38` / `_MAX_SCALE = 37` 은 코드 작성 시점에 서비스가 강제했던 한도입니다(주석이 "precision 39 must be between 1 and 38" 에러를 그대로 인용). 이제 DSQL은 **최대 정밀도 1000, scale −1000..1000, 기본 `numeric(18,6)`** 을 문서화합니다 — 라이브 재확인: `numeric(1000,1000)` 수락, `numeric(1001,0)` 은 "NUMERIC precision 1001 must be between 1 and 1000" 으로 거부, 500자리 정수부 + 500자리 소수부 값이 **EXACT** 로 왕복. 상수가 38이던 동안 `numeric(40,10)` 이 `numeric(38,10)` 으로 깎여 DSQL이 저장할 수 있었던 자릿수를 잃었고, 경고문은 존재하지 않는 최대값을 단언했으며, `NUMERIC_PRECISION` Evaluation 규칙은 그런 컬럼을 **UNSUPPORTED**("마이그레이션 전에 재설계가 필요함")로 등급했습니다. MySQL이 허용하는 최대치인 `DECIMAL(65,30)` 도 이제 그대로 변환되므로 MySQL 소스에서는 클램프가 아예 발동하지 않습니다. 한도는 상수 3개에 있고 테스트가 그 상수를 참조하므로, 다음 서비스 변경 때 고칠 곳이 한 군데입니다.
- **파티션 테이블 변환 노트가 PostgreSQL 운영자에게 MySQL 이야기를 했습니다.** "the source table uses MySQL native partitioning" 이라 하고 `PARTITION (p1)`·`DROP/TRUNCATE PARTITION` 을 검토하라고 했는데, PostgreSQL에는 없는 구문입니다. PostgreSQL 파티셔닝은 선언적이고 각 파티션은 `ATTACH`/`DETACH` 하거나 삭제하는 **별도 테이블**이며, 범위 아카이빙은 보통 그렇게 합니다. 이제 노트가 엔진을 인식하고, MySQL 문구로는 표현할 수 없던 PostgreSQL 전용 결과도 명시합니다: **리프에만** 존재하는 인덱스·`CHECK`·기본값은 이관되지 않습니다(접힌 테이블은 부모의 정의를 취함).
- **oversized-LOB 노트가 PostgreSQL 경로에서 아직 숙제를 남겼습니다.** v0.1.528은 Evaluation finding과 MySQL 변환 노트를 새 사전 점검으로 연결했지만, PG 소스에서 실제로 쓰이는 PostgreSQL 노트는 여전히 *"Check the largest values now"* 였습니다. 문자열이 소스 줄바꿈으로 쪼개져 있어 원래 검색이 놓쳤습니다. 이제 두 노트 모두 그 질문에 답하는 점검을 가리킵니다.
- **사용자 매뉴얼 3개 구절이 도구와 모순됐습니다.** `06-limitations.md` 는 PostgreSQL 소스의 `ENUM` 타입이 "text로 변환된다"고 했지만 사실이 아닙니다 — `ENUM` 은 사용자 정의 TYPE이고 컬럼은 UNSUPPORTED로 표시되며 운영자가 직접 리모델해야 합니다(같은 파일이 두 줄 아래에서 그렇게 적고 있습니다). `02-evaluation-and-schema-conversion.md` 와 `11-customer-faq.md` 는 PostgreSQL 소스가 컬럼 DEFAULT를 **내보내지 않는다**고 했지만 v0.1.433부터 이관하며 이번 실행에서 6종이 나왔습니다. 낡은 `38` 도 두 장에 걸쳐 5개 구절에 복사돼 있었습니다.

## v0.1.530

### 수정

- **비어 있는 Aurora DSQL 타깃이 객체를 가진 것으로 보고됐습니다 — 실제로는 DSQL 자신의 카탈로그였습니다.** Evaluation 리포트의 타깃 요약이 아무것도 없는 클러스터에 대해 *"Target catalog: 1 schemas, 3 tables, 4 views"* 라고 표시했습니다. `SYSTEM_SCHEMAS` 가 PostgreSQL 시스템 스키마(`pg_catalog`, `information_schema`, `pg_toast`)는 제외했지만 **`sys`** 는 제외하지 않았고, 이건 Aurora DSQL 자신의 카탈로그입니다(`iam_identity`, `job`, `address_map`, `jobs`/`roles`/`unique_constraint_violations` 뷰 등). 라이브 클러스터로 확인: PostgreSQL 것이 아닌 스키마는 빈 `public` 과 `sys` 뿐이고, `sys` 의 테이블 3개·뷰 4개가 리포트가 보여준 수치와 정확히 일치합니다. 그래서 빈 타깃이 Evaluation 요약과 Schema Conversion 오브젝트 브라우저에서 점유된 것처럼 보였고, DSQL 내부 객체가 `target_existing_table_names`(타깃에 테이블이 있으면 그 소스 테이블을 이주 가능으로 간주)로 흘러 들어갔습니다. `sys` 는 DSQL이 소유한 이름이고(모든 클러스터에 이미 존재하므로 사용자 스키마가 가질 수 없음) MySQL 소스 introspector도 자기 `sys` 를 제외하므로, 이것이 대칭적인 규칙입니다. 하나의 목록이 네 사용처를 모두 구동합니다 — 카탈로그 브라우즈, 이름 기반 릴레이션/컬럼 조회 2곳, Query Playground의 스키마 목록 — 따라서 브라우즈만 제외해서 `relation_exists` 가 DSQL 내부 이름에 `True` 를 답하는 일은 애초에 생길 수 없습니다.

## v0.1.529

### 수정

- **재렌더가 Connect 화면의 운영자 선택 4개를 되돌리고, 복원된 세션이 결정 2개를 잃었습니다.** NiceGUI는 렌더마다 화면을 다시 만들기 때문에, 리터럴로 초기값을 주는 위젯은 운영자가 고른 값을 조용히 버립니다 — Connect를 떠났다 돌아오는 것만으로 충분했습니다.
  - **소스 엔진(MySQL / PostgreSQL)이 되돌아갔습니다.** `on_engine_change` 가 아무도 보지 않는 빌더 로컬 dict만 바꾸고, 타일은 `source_config.source_type` 에서 다시 시드했습니다. **다른** 엔진으로 이미 검증된 config가 세션에 있으면 새로 고른 PostgreSQL이 다음 재렌더에서 사라지고 그 엔진의 host/port/database가 함께 되살아났으며, 워크플로 래치는 단방향이라 Schema Conversion이 잘못된 dialect 상대로 계속 열렸습니다. 이 프로젝트는 과거에 정확히 그 사고를 겪었습니다("PostgreSQL 소스를 MySQL dialect로 변환하고 적용했다"). 이제 선택을 세션에 기록하고 **라이브 config보다 먼저** 참조하며, 테스트 성공 시 해제합니다(그때는 config가 진실이므로).
  - **Authentication 선택이 username/password로 되돌아갔습니다** — 고른 시크릿은 세션에 남아 있는데도요. 라디오 초기값이 하드코딩 리터럴이었습니다. 이제 기록된 시크릿 참조에서 도출합니다.
  - **Secrets Manager ARN 입력란이 비어서 돌아왔습니다.** 이걸 함께 고치지 않으면 라디오 수정이 오히려 해로웠습니다(다음 테스트가 빈 시크릿 id를 resolve해 실패). 이제 세션의 참조를 우선하고, 배포가 부여한 ARN은 최초 기본값으로 유지합니다.
  - **비밀번호 입력란이 세션 비밀번호보다 배포 `.env` 기본값을 우선했습니다.** 다른 모든 소스 필드는 이미 세션을 우선하는데 이것만 아니어서, 다른 DB로 재지정한 뒤 재렌더된 폼이 새 host·username 옆에 **기본** 비밀번호를 보여 줬습니다 — 어긋난 자격증명 조합이고, 다음 테스트가 그걸로 동작 중인 인메모리 비밀번호를 덮어썼습니다.
  - **Secrets Manager 참조를 영속화합니다.** 복원된 세션이 참조와 함께 인증 **방식**도 유지합니다. 자격증명이 아니며(비밀번호는 영속화하지 않음), CDC 배포/제거가 이 값으로 "도구가 삭제해도 되는 시크릿인지"를 판단합니다.
  - **"격리 행을 수용하고 계속" 결정을 영속화합니다**(승인한 갭 크기 포함). 이전엔 메모리에만 있어서 복원된 세션이 그 결정이 없던 것처럼 돌아왔습니다: 패널이 "complete — with an accepted gap"에서 amber 경고로 역행하고, 재실행 시 `FullLoadIncompleteError` 로 Data Migration이 FAILED가 되며 **수용 경로가 수행하는 identity 시퀀스 동기화를 건너뛰었습니다**.

## v0.1.528

### 추가

- **oversized-LOB finding이 "확인하라"고 지시한 것을 실제로 확인해 주는 사전 점검을 추가했습니다.** Evaluation은 길이 제한 없는 `text`/`bytea`/`jsonb` 컬럼을 모두 표시하며 *"Check the largest value in each column. If any exceeds 1 MiB…"* 라고 말하지만, 도구에는 그걸 확인할 수단이 없었습니다 — `pg_column_size`·`octet_length`·`MAX(LENGTH(...))` 가 코드 어디에도 없어서, 그 경고 뒤의 유일한 구체적 사실(실제로 걸리는가?)을 Full Load가 행을 격리한 뒤에야 알 수 있었습니다. 이제 Data Migration 사전 점검이 테이블별·위험 컬럼별로 프로브해서 **이미** Aurora DSQL의 1 MiB 값 한도를 초과하는 값이 있는지 보고합니다. 행 데이터를 읽는 유일한 사전 점검이므로 세 가지로 제한했습니다: `EXISTS (SELECT 1 … WHERE octet_length(col) > :limit)` 로 엔진이 **첫 번째** 위반 행에서 멈출 수 있게 하고, 구문별 타임아웃으로 위반이 **없음을 증명**하는 작업이 고객 소스의 무제한 스캔이 되지 않게 하고, 컬럼마다 별도 구문이라 한 컬럼 실패가 나머지를 잃지 않게 했습니다. 타임아웃이나 읽기 실패는 **"not determined"** 로 보고하며 절대 통과로 처리하지 않습니다 — 검증할 수 없는 한도를 검증된 것처럼 보이는 게 바로 이 점검이 없애려는 거짓 안심이기 때문입니다. 이 점검은 **차단하지 않습니다**(`required=False`): 초과 값은 운영자의 결정이고(S3로 옮기고 참조 저장, 값 축소, 컬럼 제외, 격리 수용) 권고문이 그 전부를 이름으로 제시합니다. 측정값은 압축 전 바이트 길이, 즉 상한이며 그 사실도 명시합니다(DSQL 한도는 text/json에서 압축 후 크기에 적용). 위험 컬럼은 Evaluation finding과 제외 선택기를 구동하는 같은 헬퍼에서 오므로 세 표면이 어긋날 수 없고, 운영자가 이미 제외한 컬럼은 묻지 않습니다. Evaluation finding과 Schema Conversion 노트도 이제 숙제를 남기지 않고 이 점검을 가리킵니다.

## v0.1.527

### 수정

- **MySQL ENUM 컬럼이 허용값을 잃는다고 보고했는데, 이 도구의 매뉴얼이 그렇지 않다고 적고 있습니다.** finding이 *"the allowed-value constraint is lost when the column is mapped to text"* 라고 하면서 *"Re-enforce the allowed values in the application layer"* 를 SIMPLE 난이도로 지시했습니다. 그런데 변환기는 `"status" TEXT CHECK ("status" IN ('new','paid','shipped'))` 를 **무조건** 내보내고, 사용자 매뉴얼은 3개 언어 모두 정확히 그 매핑을 문서화하면서 손실은 **ordering**이라고 지목합니다(`06-limitations.md` 는 생성된 ENUM `CHECK` 가 실제로 유지되는 제약이라고 따로 못 박습니다). 즉 Evaluation은 Schema Conversion이 이미 한 앱 작업을 예산에 넣게 하고, 실제 손실은 언급하지 않았으며, 진짜로 도메인을 잃는 SET(다중값이 콤마로 이어진 text가 되어 `CHECK` 가 없음)을 같은 문장 아래 같은 문제로 서술했습니다. 이제 ENUM과 SET을 분리합니다: ENUM 절은 값이 유지되며 깨지는 것은 ordering과 MySQL의 빈 문자열 무효값 센티널임을 밝히고, SET 절은 `CHECK` 부재와 다중값 의미 손실을 밝히며 앱 측 강제는 SET에만 요청합니다. *"(or with a CHECK constraint if supported)"* 라는 유보 표현도 제거했습니다 — DSQL은 `CHECK` 를 지원하고 도구가 이미 그것에 의존합니다.
- **CHECK 제약 finding이 보여주지도 않는 식을 판단하라고 요구했습니다.** 이름만 나열했는데 MySQL은 이름 없는 `CHECK` 를 `<table>_chk_N` 으로 자동 명명하므로, 쉽게 이식되는 `amount > 0` 과 이식 불가한 `json_valid(payload)` 가 구별되지 않았습니다 — 그런데 권고문은 "식이 Aurora DSQL과 호환되는지" 판단하고 작업량을 산정하라고 했습니다. `CheckConstraintDef.expression` 은 두 introspector 모두 채우고, 그 docstring이 표시용으로 보관한다고 적고 있으며, Schema Conversion은 이미 출력합니다. 이제 각 제약을 `name: CHECK (expression)` 으로 렌더하고, 6개까지 상세히 쓰고 나머지는 이름과 개수로 요약하며, 조언에 이식 가능/불가 예시를 함께 제시합니다.
- **뷰 린팅 finding이 내부 enum 토큰을 출력하고 존재하지 않는 리포트로 안내했습니다.** risk가 `PESSIMISTIC_LOCK` / `UNSUPPORTED_FUNCTION` 을 적었는데 — 운영자의 뷰 텍스트에는 없고 검색조차 불가능한 문자열입니다 — 권고문은 *"see the application anti-pattern report for the exact locations"* 라고 했습니다. 그러나 린터의 유일한 호출자가 이 규칙이고, 그런 리포트를 만드는 페이지·내보내기·CLI 명령·문서화된 절차가 **없습니다**. 이제 운영자 자신의 매칭 텍스트와 줄 번호를 명시하고(`SLEEP (line 1)`, `FOR UPDATE (line 1)`), 계산해 놓고 버리던 린터의 매치별 권고를 함께 전달합니다.

## v0.1.526

### 수정

- **PostgreSQL 비-키 시퀀스 컬럼이 컷오버 시 애플리케이션 장애인데 나중에 정리할 데이터 품질 항목으로 보고됐습니다.** finding이 모든 대상 컬럼에 대해 *"an INSERT that omits it writes NULL instead of the next number"* 라고 하면서 이미 로드된 행은 무관하다고 안심시켰습니다. 그런데 `serial` 은 `NOT NULL DEFAULT nextval(...)` 로 확장되고 `GENERATED AS IDENTITY` 는 NOT NULL을 함의합니다 — 라이브 PostgreSQL 카탈로그와 이 도구 자신의 introspector로 모두 확인 — 즉 지배적 케이스에서 타깃 컬럼은 기본값 없는 NOT NULL이고 생략 INSERT는 **거부**됩니다(not-null 위반, SQLSTATE 23502). 도구가 생성한 DDL과 생략 INSERT를 실제 실행하니 **0행**이 기록됐습니다. nullability로 분기하는 Schema Conversion은 같은 컬럼에 대해 이미 "REJECTED on Aurora DSQL"이라고 말했습니다. 이제 finding이 컬럼을 nullability로 나누고, 각 컬럼의 메커니즘(`serial` / `GENERATED AS IDENTITY`)을 명시하고, 실제 결과를 각각 서술하며, NOT NULL 케이스는 **컷오버 전에** 처리해야 한다고 말합니다. 이 risk 문구는 AI 전략가 프롬프트로 그대로 복사되므로 틀린 결과가 생성된 마이그레이션 계획에까지 전파되고 있었습니다. **기존 테스트가 틀린 결과를 고정**하고 있었습니다(NOT NULL 컬럼을 만들어 놓고 문구에 `"writes NULL"` 을 요구) — v0.1.438 `lc_numeric` 회귀와 같은 형태입니다.
- **인덱스 한도 finding이 이 도구의 파이프라인으로는 발생 불가능한 실패를 예고했습니다.** Full Load가 모든 행을 쓴 뒤 초과 인덱스가 *"fails with error 54000"* 라고 했지만, v0.1.433부터 Schema Conversion이 DSQL 예산에서 인덱스 목록을 절단하고 생략한 것을 이름으로 적습니다. 즉 로드는 **성공**하고 타깃에 그 인덱스들만 없는 상태가 됩니다. 두 단계가 정반대 결과를 말했고 조용한 쪽이 실제였으므로, 운영자는 어떤 인덱스를 남길지 고르는 대신 로드 후 실패와 재실행 결정을 준비했습니다. 이제 생략·성공·결과(쿼리가 스캔으로 떨어짐)를 명시합니다.
- **지원되지 않는 컬럼 타입 때문에 삭제된 PostgreSQL secondary index가 어디에도 기록되지 않았습니다.** 건너뛰기 자체는 의도적이고 테스트되어 있습니다(실패가 예정된 `CREATE INDEX ASYNC` 를 내보내면 적용 시 실패할 뿐). 문제는 **두 단계 모두 아무 말도 하지 않았다는 것** — 운영자는 안내대로 `inet` 을 `text` 로 리모델하고도 그 인덱스가 함께 사라진 것을 알 방법이 없었습니다. 같은 함수의 바로 옆 `bytea` 건너뛰기는 이름까지 보고합니다. 이제 각 인덱스와 문제 컬럼·타입을 명시하고, 컬럼 리모델만으로는 충분하지 않다고 말합니다.
- **이름이 같고 테이블이 다른 PostgreSQL 트리거가 구별 불가능한 행이 됐습니다.** 트리거 이름은 테이블마다만 유일한데(`pg_trigger` 는 `(tgrelid, tgname)` 로 키잉) 수집기가 `tgname` 만 선택해서, 통상적인 `set_updated_at` 이 12개 테이블에 있으면 동일한 finding 12개가 나오고 어느 테이블의 로직을 재구현해야 하는지 어디에도 없었으며, findings 버킷이 객체명으로 묶이기 때문에 중복 행 각각이 다른 행의 concerns까지 모두 반복했습니다. 이제 수집된 이름이 테이블을 포함합니다 — 루틴 수집기가 오버로드를 위해 이미 식별 인자를 포함하는 것과 같은 방식입니다.

## v0.1.525

### 수정

- **지원되지 않는 타입 finding이 컬럼의 타입을 다른 테이블처럼 읽히는 형태로 적고, 이미 계산해 둔 안내를 버렸습니다.** PostgreSQL 소스에서 `orders`의 finding이 *"Column(s) status (ecommerce.order_status) use PostgreSQL types Aurora DSQL does not support…"* 라고 표시했습니다. 사용자 정의 enum의 타입명은 스키마로 수식되고 이 도구는 다른 모든 곳에서 `schema.table` 형태를 쓰므로, 운영자가 `ecommerce.order_status` 를 **다른 테이블** 참조로 읽고 왜 `orders`의 finding에 나오는지 물었습니다. 이제 종류를 명시합니다: *"1 column(s) … : column "status" of type ecommerce.order_status"*. 권고문이 더 문제였습니다: 규칙은 컬럼마다 `unsupported_dsql_reason` 을 호출해 **그 타입에 맞는 정확한 리모델 대상**을 받아 놓고 버린 뒤, 운영자가 자기 컬럼에 직접 대조해야 하는 8개 매핑 목록으로 대체했습니다 — 반면 Schema Conversion은 같은 함수·같은 컬럼에 대해 정확히 알려 줬습니다. 이제 컬럼별 이유를 그대로 전달하므로 두 단계가 어긋날 수 없습니다. 컬럼이 많은 테이블은 앞의 6개를 상세히 쓰고 나머지는 개수와 이름으로 요약합니다 — 하나의 finding이 UI 카드·텍스트 리포트·HTML 리포트 세 곳에 렌더되므로 길이가 묶여 있어야 합니다. 이 문구를 고정하는 테스트는 이전에 하나도 없었습니다.

## v0.1.524

### 수정

- **타깃 DSQL 클러스터를 바꾸면 모든 화면이 이전 클러스터의 카탈로그를 계속 보여주고, 그걸로 판단까지 했습니다.** 타깃 카탈로그는 Evaluation이 한 번 읽어 그 결과에 저장하고, Connect 화면의 타깃 무효화는 Next 버튼만 다시 잠그므로, 클러스터를 바꾼 뒤에도 Schema Conversion 오브젝트 브라우저가 클러스터 A의 스키마를 그대로 렌더했습니다 — 어느 클러스터를 보여주는지 화면 어디에도 표시가 없었습니다. 표시를 넘어선 결과가 둘 있었습니다. **Data Migration은 그 카탈로그로 로드 범위를 결정합니다**(타깃에 이미 있는 테이블을 마이그레이션 대상으로 간주하며, 이게 CDC 캡처 목록과 Validation 범위까지 정합니다). 그래서 클러스터 A의 카탈로그가 **연결된 클러스터에 존재하지 않는 테이블에 GO를 냈고** — 이후 로드가 아무도 만들지 않은 릴레이션에 INSERT — 반대 방향이면 선택을 A의 부분집합으로 **조용히 축소**했습니다. 그리고 Evaluation의 **"No conflicts on the target" 초록 전체 통과**가 거짓이었습니다: 충돌은 A 기준으로 계산되므로, 연결된 클러스터가 지금 만들려는 그 테이블을 이미 갖고 있을 수 있습니다. 이제 평가 결과가 타깃 카탈로그를 **어느 엔드포인트에서 읽었는지** 기록하고, 모든 소비자가 **사용 시점에** 그 표식을 확인합니다 — Connect에서는 할 수 없습니다(`set_target`이 연결 테스트 *전에* 실행되고, 키 입력마다 도는 무효화가 정상 카탈로그를 파괴해선 안 되며, 복원된 세션 스냅샷은 Connect 이벤트 없이 불일치 쌍을 다시 만들어 냅니다). Data Migration은 **fail-closed** 로 이번 세션에 DDL을 생성한 테이블만 제시하고, Schema Conversion은 카탈로그를 보류하며 **파생된 존재 확인기를 폐기**하고(이전에는 옛 클러스터 기준으로 "exists on target"을 계속 답했습니다) 두 엔드포인트를 이름으로 적은 notice와 라벨 있는 새로고침 버튼을 보여줍니다. Evaluation은 카운트와 거짓 전체 통과 대신 "out of date" notice로 대체합니다. 두 "Refresh" 동작은 표식을 다시 찍으므로 새로고침이 실제로 상태를 해소합니다. 표식은 영속화되어 복원된 세션도 불일치를 감지합니다. 표식이 없는 결과(이 릴리스 이전에 기록된 것)는 신뢰하므로 기존 세션 동작은 그대로입니다.

### 알려진 문제

- **타깃 클러스터를 바꿔도 단계 완료 상태와 이전 Validation 판정은 초기화되지 않습니다.** 클러스터 A에 스키마를 적용했으면 Schema Conversion이 `DONE`, 프리체크 리포트가 all-PASS로 남아 빈 클러스터 B 상대로 "Start migration"이 활성 상태입니다(Full Load 확인 대화상자는 여전히 라이브 타깃을 조회해 테이블 없음을 경고합니다). 더 심각하게, 클러스터 A에서 얻은 `ValidationReport`가 여전히 컷오버 런북을 해제합니다 — `ValidationReport`에 타깃 식별자가 없어 현재로선 오염을 감지할 수 없습니다. 수정 전까지는 타깃 클러스터를 바꾼 뒤 Validation을 다시 실행하세요.

## v0.1.523

### 수정

- **잘못된 Aurora DSQL 엔드포인트가 운영자가 편집할 수 없는 역할을 가리키는 IAM 에러로 실패했습니다.** Connect 화면에 두 번째 클러스터의 엔드포인트를 입력하면 — 소스 2개를 타깃 2개에 테스트할 때 당연한 동작입니다 — *"not authorized to perform: dsql:DbConnectAdmin … confirm your AWS identity has dsql:DbConnectAdmin on this cluster"* 가 돌아왔습니다. 사실이지만 관리형 배포에서는 막다른 길입니다: DSQL은 IAM 토큰 인증이고 태스크 롤의 `dsql:DbConnect`/`DbConnectAdmin` **Resource는 앱 스택의 `DsqlClusterArn` 파라미터에서 생성**되어 배포 시점에 고정된 **클러스터 ARN 하나**인데, Connect 화면은 아무 엔드포인트나 받습니다. 손으로 넓힐 수도 없으니 실행 가능한 해결책은 그 메시지가 한 번도 언급하지 않은 스택 파라미터뿐이었고, 앱은 자기 역할을 조회할 수 없어 언급할 수도 없었습니다. 이제 두 배포 템플릿이 부여된 ARN을 `DSQL_MIGRATOR_DSQL_CLUSTER_ARN` 으로 알려 주므로(v0.1.520의 `DSQL_MIGRATOR_SOURCE_SECRET_ARN` 및 `DSQL_MIGRATOR_CDC_MSK_ACCESS` 와 같은 방식), 도구는: 실제로 동작하는 그 클러스터 엔드포인트를 타깃 입력란에 미리 채우고(**최후 폴백**이라 진행 중 세션의 타깃과 설정된 기본값이 여전히 우선), 입력된 엔드포인트가 다른 클러스터면 **왕복 전에 경고**하고, 거부되면 IAM이 아니라 그 클러스터 엔드포인트와 `DsqlClusterArn` 파라미터를 이름으로 가리킵니다. 와일드카드 부여(`cluster/*`)는 지목할 단일 엔드포인트가 없으므로 기존 IAM/리전 문구를 유지합니다 — 그 경우엔 실제로 접속이 되어야 하기 때문입니다. 비관리형 실행(노트북, 직접 구성한 호스트)에는 이 표식이 없어 동작이 그대로입니다.

## v0.1.522

### 수정

- **CDC 마이그레이션에서 활동 로그에 스트림이 실제로 옮긴 내역이 없었습니다.** `start CDC connectors` 와 `validation started` 사이에 데이터 경로 줄이 0건이었습니다: 테이블별 Inserts/Updates/Deletes는 sink의 CloudWatch 메트릭에서 프로세스 메모리로 읽혀 화면에만 렌더됐고 — 영속화도, 로깅도 없었습니다 — 컷오버 승인 근거의 절반이 브라우저 탭과 함께 사라졌습니다. 이제 **스로틀된 roll-up** 이 누적 테이블별 카운트를 기록하고(변경 시에만, 최대 10분당 1줄, 활동량 많은 테이블 우선 + 명시적 `+N more` 로 500자 detail 상한에서 조용히 잘리지 않게), **Stop 시 최종 누적 1줄**을 추가합니다 — Stop이 커넥터와 그 CloudWatch 디멘션을 삭제하므로 그 메트릭이 존재하는 마지막 순간입니다. 연속 진행률을 로그 파일에서 제외한 원래 설계 결정은 유지됩니다: 복제 지연은 화면에만 남고, 스로틀 마커는 마이그레이션 상태에 두어 Start over가 함께 지웁니다.
- **격리 레코드 수가 조용히 불완전할 수 있었고, 이 숫자가 바로 컷오버 판단이 의존하는 값입니다.** 보이지 않는 경계가 둘 있었습니다. 데드레터 읽기 위치가 프로세스 메모리에만 있어서 Fargate 태스크 교체나 앱 재시작 뒤 재구성된 컨트롤러가 커서 없이 시작했고, 커서 없는 첫 읽기는 블라인드 6시간 창보다 더 과거를 볼 수 없습니다 — 그보다 오래된 것은 해당 모듈의 표현대로 "절대 집계될 수 없는" 이벤트입니다. 이제 커서를 **세션 스냅샷에 영속화**합니다. 또 CloudWatch 읽기가 100건 상한의 단일 페이지만 읽고 `nextToken` 을 따르지 않아 나머지를 조용히 버렸습니다 — 이제 **페이지네이션을 따릅니다**(페이지 상한 있음). 어느 경계든 적용됐다면 카운트를 총계가 아니라 하한으로 보고합니다: DLQ 배지가 `at least N quarantined` 로 바뀌고, 어떤 경계였는지와 완전한 기록이 어디 있는지 알리는 warning notice가 붙고, **영속 로그 1줄**이 남아 활동 로그만 읽는 검토자도 그 수가 최소값임을 압니다.

## v0.1.521

### 수정

- **활동 로그가 컷오버해도 안전하다고 말할 수 있었는데, 실제로는 아니었습니다.** 워크샵 1회 완주 로그를 감사해 **코드가 보장하지 않는 것을 단언하는 6곳**을 찾았습니다 — 로그는 운영자가 변경 티켓에 첨부하는 산출물이고 이 6건 전부가 "안심"으로 읽히므로 가장 중요한 결함 유형입니다. (1) **판정이 자기 증거를 과장했습니다.** Fast sweep이 카운트 일치 테이블의 checksum을 건너뛰었을 때(11개 중 10개가 `COUNT(*)`만으로 비교)도, `0 missing / 0 extra` 가 11개 중 reconcile 가능한 1개만 커버했을 때도 `CHECKSUM verdict: MATCH — 11/11 table(s) matched … ready for cut-over` 가 그대로 나왔습니다. (2) **운영자가 마이그레이션에서 제외한 컬럼이 판정 줄에 보이지 않았습니다** — v0.1.491은 텍스트/JSON 리포트와 준비 패널까지만 공개했고 로그에는 없어서, 타깃에 데이터가 없는 컬럼 위에 `MATCH` 가 성립했습니다. 이제 둘 다 길이가 제한된 `NOT covered:` 절을 붙이고, **Validation 판정과 여정을 닫는 컷오버 승인 줄 양쪽**에 기록합니다. (3) **PostgreSQL CDC 인프라 제거가 소스에 WAL 고정 복제 슬롯을 남겨도 `delete CDC infrastructure (success)` 로 기록됐습니다** — 정리는 의도적으로 비치명적이라, 살아남은 슬롯(코드 주석이 직접 "production hazard"라 부르는 것: 소스 디스크가 찰 때까지 WAL을 고정)이 다음 라이프사이클 동작이 지우는 인메모리 배포 로그에만 남았습니다. 이제 라이프사이클 줄이 남은 것을 이름으로 적은 WARNING이 되고, teardown의 소스 쓰기도 생성과 같은 수준으로 영속 감사됩니다. (4) **감사되는 모든 소스 쓰기가 실행 *전에* 기록됐습니다** — 만들어지지 않은 퍼블리케이션, 넓혀지지 않은 `REPLICA IDENTITY`, 드롭되지 않은 슬롯이 사실로 남았습니다. 이제 구문 실행 뒤에 기록하고 실패는 `FAILED:` 줄을 따로 남깁니다 — 삼켜지던 보상 `DROP PUBLICATION` 포함(고아 퍼블리케이션이 소스에 그대로 있는데 정리됐다고 말했습니다). (5) **`foreign keys: none in scope`** 가 운영자가 **FK를 전부 제거한 경우**(`preserve_foreign_keys=False`, 참조 정합성을 앱의 책임으로 넘기는 문서화된 옵트아웃)에도, 카운트가 읽는 스키마 상태가 그냥 없는 경우에도 출력됐습니다. 이제 두 0을 각각 무엇인지 말합니다. (6) **FK 패스가 강제되지 않은 제약 위에 SUCCESS를 기록했습니다** — orphan으로 건너뛴 FK, 그리고 stop 요청이 도달하지 못한 제약들(15개 FK 스키마가 `3 applied, 0 skipped, 0 failed.` 를 깨끗한 패스로 기록) — 게다가 끝날 때까지 아무것도 기록하지 않아서, 중단된 패스는 타깃에 이미 제약이 생겼는데도 증거를 남기지 않았습니다. 이제 STARTED 줄로 시작하고 강제되지 않은 개수를 적은 WARNING으로 닫습니다.

## v0.1.520

### 수정

- **"Access denied reading the secret"가 운영자를 편집할 수 없는 IAM 역할로 보냈습니다.** 관리형 배포에서 Secrets Manager 인증을 선택하면 *"The AWS identity needs secretsmanager:GetSecretValue"* 로 실패했습니다 — 사실이지만 막다른 길입니다: 태스크 역할의 읽기 권한은 **앱 스택의 `SourceSecretArn` 파라미터에서 생성**되므로 배포 시점에 고정된 **시크릿 단 하나**만 커버하는데, Connect 화면은 입력된 아무 ARN이나 받습니다. 그 파라미터를 비워 두면(기본값) **읽을 수 있는 시크릿이 아예 없고**, 앱은 자기 역할을 읽을 수 없어 그 사실을 말할 수도 없었습니다. 이제 배포 템플릿이 부여된 ARN을 `DSQL_MIGRATOR_SOURCE_SECRET_ARN` 으로 알려 주므로(`DSQL_MIGRATOR_CDC_MSK_ACCESS` 와 같은 방식), 도구는: 실제로 동작하는 그 ARN을 시크릿 입력란에 미리 채우고; ARN을 입력하기 **전에** 부여된 시크릿이 없다는 사실을 먼저 알리고; 거부되면 IAM이 아니라 실행 가능한 해결책 — 스택 파라미터 설정, 또는 사용자명/비밀번호 사용 — 을 이름으로 가리킵니다. 부여된 시크릿이 요청한 것과 같다면 IAM/KMS 안내를 유지합니다(고객 관리형 키 정책이 통상적 원인). 시크릿 **이름**만 입력했거나 Secrets Manager의 6자 접미사가 없는 ARN도 부여된 ARN과 매칭되므로, 메시지가 자기모순에 빠지지 않습니다. 비관리형 실행(노트북, 직접 구성한 호스트)에는 이 표식이 없어 기존 문구를 그대로 씁니다.

## v0.1.519

### 수정

- **AI DBA가 Debezium 커넥터를 손으로 편집하라고 안내했는데, 이 UI로는 불가능하고 애초에 필요도 없습니다.** 격리된 초과 행에 대해 물으면 `"column.exclude.list": "ecommerce.product_media.content"` 와 "커넥터를 재시작하세요"로 답했습니다 — 운영자가 AWS 콘솔에서만 따를 수 있는 조언이고, 대상은 **이 도구가 소유한 설정**입니다: 마이그레이션의 LOB 제외에서 도구가 `column.exclude.list`를 직접 씁니다. CDC 그라운딩이 그 사실을 몰랐고, **초과-값 격리 클래스 자체를 아예 몰랐습니다**(22P02 / 22001 / 23505 / 23502만 나열하고 1 MiB 한도는 없음) — 그래서 초과 행을 재시도 가능한 것으로 취급했습니다. 이제 그라운딩이 그 클래스와 **영구성**을 명시하고, 커넥터 설정 수동 편집을 **금지**하며, 대신 **앱 내 컨트롤**을 이름으로 가리키고 순서가 있는 런북을 담습니다.

  또한 저장소가 사실로 기록해 두었던 전제를 정정합니다: `ColumnExcludeList`는 커넥터 생성 시에 **고정되지 않습니다**. Start CDC가 매 패스마다 재전송합니다(실제 파라미터 빌더를 실행해 확인 — `submit_update`에 도달하고 이전 값을 가진 스택에 대해 `config_changed`가 True). 즉 새 제외는 **실행 중인** 파이프라인에 cdc 스택 재배포 없이 반영됩니다.

### 추가

- **CDC 데드레터 화면에서 DSQL 1 MiB 값 한도로 버려진 행을 복구할 수 있게 되었습니다.** 읽기 전용이었기 때문에, Full Load에서 그 한도를 만난 운영자는 앱 안에서 고칠 수 있었고("Exclude column & reload") 스트림에서 만난 운영자는 고칠 수 없었습니다 — 위의 AI 조언이 메우고 있던 바로 그 공백입니다. 이제 DLQ 패널이 영향 테이블마다 앰버 카드 하나를 버려진 행의 PK와 함께 보여주고 **Exclude column…** 액션을 제공하며, **앱 내 해법이 있는 유일한 격리 클래스에만** 렌더됩니다(중복 키나 드리프트 거부에 그 해법을 제안하면 거짓입니다).

  피커는 정확히 맞는 컬럼을 미리 체크합니다. 이건 CDC 경로가 Full Load보다 **잘 할 수 있는** 부분입니다: 싱크가 문제 컬럼을 **이름으로** 말합니다(`Value for column 'content' exceeds …`). Full Load는 드라이버 메시지밖에 없고 그건 **타입**을 말하므로 피커가 타입 토큰으로 후보를 추론해야 합니다.

  Full Load처럼 원클릭 "제외 후 재적재"로 만들지 **않았습니다.** 순서가 중요하고 두 단계는 다른 버튼이기 때문입니다: **(1) Stop CDC** — 커넥터가 현재 컬럼 집합으로 이미 오프셋을 커밋했고, 라이브 싱크 중 재적재는 **APPEND 모드로 강제**되어 타깃의 기존 행이 옛 컬럼 집합을 유지합니다; (2) 컬럼 제외; (3) DROP을 선택해 테이블 재적재; (4) Start CDC 다시 — 새 캡처 설정이 재전송됩니다. 대화상자는 원자적으로 할 수 있는 한 단계만 수행하고 나머지를 순서대로 밝히며, 액션 자체는 **기존 가드를 존중합니다** — CDC 스트리밍 중에는 버튼이 이유와 함께 **비활성으로 표시**되고 숨겨지지 않습니다.

## v0.1.518

### 수정

- **CDC DLQ 격리 레코드가 어떤 DML이 버려졌는지 말하지 않아 복구가 불가능했습니다(싱크 플러그인 v43).** CDC는 **상태**를 복제하므로 격리된 INSERT·UPDATE는 소스의 **현재 행**을 다시 읽으면 수렴합니다 — 중간 값은 필요 없습니다. 격리된 DELETE는 반대입니다: 행이 소스에서 사라졌으므로 **어떤 소스 조회로도 타깃에 남아 있다는 사실을 알 수 없고**, 타깃에서 직접 지워야 합니다. 두 조치는 정반대이고, 그것을 구별할 유일한 단서인 작업 종류가 싱크의 지역 변수로만 읽히고 **로깅되지 않았습니다**(운영자가 싱크 로그 2,705줄을 검색해 0건). 이제 격리 사유에 `| op: d` / `c/r` / `u` / `d (tombstone)`이 실리고, 쓰기 전 크기 가드가 파싱된 이벤트를 전달해 **다른 무엇으로도 유추할 수 없는 그 경로**에서도 op이 남습니다(시도 자체가 없었으므로 SQL도 렌더되지 않습니다). **기존 cdc 스택은 Delete + Deploy CDC infrastructure가 필요합니다** — v42의 NULL 키 삭제 가드와 함께 실리므로 **재배포 한 번으로 둘 다** 적용됩니다.
- **레코드의 구조화 필드는 비어 있고 정보는 자유 텍스트에 있었습니다.** CDC 격리 표면은 싱크의 CloudWatch 로그 줄을 파싱하는데, **이미 매칭해 둔 값을 버리고** 있었습니다. 이제 실제 필드로 승격됩니다: 실패한 행의 **PK**(텍스트에 `| pk: id=1`로 있었고, 그래서 고객이 도구 자신의 JSON을 정규식으로 긁어야 했습니다), **op**, 그리고 **Kafka topic/partition/offset** — 격리된 DELETE에는 이것이 원본 레코드에 이르는 유일한 경로입니다(그 행이 아직 존재하는 곳은 DLQ 토픽뿐입니다). `chunk_id`는 **의도적으로 None**입니다: 양방향에서 CDC와 Full Load를 가르는 유일한 판별자라서, 채우면 DLQ 카드가 비고 모든 격리가 Full Load 오류 로그로 쏟아집니다.
- **SQLSTATE가 없는 격리에 안정적 클래스가 생겼습니다.** 쓰기 전 크기 가드는 `DataException`을 던지므로 서버 오류가 없고 보고할 SQLSTATE도 없습니다 — 그래서 `error_code`가 null이었고 UI가 산문을 매칭해야 했습니다. 이제 `OVERSIZED_VALUE`를 보고합니다. **일부러 5자 SQLSTATE 형태가 아닙니다**: 소스 스키마 드리프트 배너가 `error_code`로 분기하므로 합성 코드가 그 SQLSTATE 중 하나로 오인되면 안 됩니다. 실제 SQLSTATE가 있으면 항상 그쪽이 이깁니다.
- **Java 로거 접미사가 운영자용 필드로 새어 나왔습니다.** MSK Connect 워커의 log4j 레이아웃이 모든 줄에 `(dev.dsqlmigrator.connect.DsqlSinkTask:759)`을 붙이고 그 설정은 AWS 관리라 원천에서 끌 수 없습니다. 여기서 제거합니다 — **바로 앞의 PK를 먹지 않으면서**.
- **초과 값 사유가 "재시도하면 된다"로 읽히지 않습니다.** 이제 이 행은 원본 그대로 저장할 수 없고 **재시도되지 않는다**고 명시합니다. 싱크의 분류가 이미 그것을 보장합니다: 일시 오류 분기는 격리에 도달하지 않으므로, `Quarantined record to DLQ` 줄의 존재 자체가 영구 폐기의 증거입니다.

### 변경

- **DLQ 패널이 Validation을 가리키고, 사각지대를 명시합니다.** DLQ 레코드는 "행이 버려졌다"만 말하고, 타깃에 미친 결과를 테이블별·PK별로 보여주는 것은 Validation뿐인데 **두 표면이 전혀 연결돼 있지 않았습니다**(Validation은 DLQ 레코드를 읽지 않고, "알려진 갭" 승인을 채우는 격리 카운트는 Full Load 전용이라 CDC 격리는 절대 그것을 채울 수 없습니다). 이제 어떤 Validation 결과가 어떤 복구를 의미하는지 말합니다 — **누락** 행은 버려진 insert로 재적재가 고치고, **추가** 행은 버려진 delete로 재적재가 **고칠 수 없습니다** — 그리고 사각지대를 밝힙니다: 버려진 UPDATE는 행 수를 바꾸지 않으므로 **기본값인 row-count 모드로는 아예 보이지 않고**, CHECKSUM도 json·부동소수점 컬럼은 건너뜁니다.

## v0.1.517

### 수정

- **PostgreSQL 인프라 제거가 자기 복제 슬롯을 드롭하지 못하고, 그 다음 수동 드롭에 필요한 자격증명을 삭제했습니다.** 실제 teardown에서 관측: `WARNING: could not drop the PostgreSQL replication slot '…': Access denied reading the secret` — 그리고 **1초 뒤** `Source-credentials secret … scheduled for deletion`. 세 결함이 겹쳐 있었습니다:
  - 드롭이 **시크릿 읽기만으로** 인증했고, 앱 자신의 아이덴티티에는 `mysql-dsql-migrator/cdc/*`에 대한 `secretsmanager:GetSecretValue`가 **없습니다**(TaskRole 정책은 Create·Put·Describe·Restore·**Delete**를 주지만 Get은 없습니다). 도구는 운영자가 연결할 때 입력한 소스 비밀번호를 **이미 메모리에 갖고 있으므로**, 이제 그것을 **먼저** 씁니다 — IAM이 전혀 필요 없습니다. 복원된 세션을 위해 `GetSecretValue`도 해당 프리픽스에 추가했습니다(**템플릿 변경** — 기존 앱 스택은 이미지 갱신만으로는 안 되고 full-template 업데이트가 필요합니다).
  - "Tool-managed source secret absent"는 **오진**이었습니다: `resolve_source_secret`이 AccessDenied를 포함한 모든 실패를 하나의 예외로 묶는데, 호출부가 그것을 "없음"으로 불렀습니다. 로그 자체가 그 시크릿을 삭제하며 존재를 증명했습니다. 이제 실제로 무슨 일이 있었는지 보고합니다.
  - 시크릿 삭제가 **무조건**이었기 때문에, WAL을 붙잡고 있는 슬롯을 드롭할 유일한 저장 자격증명이 "가서 쓰세요"라고 안내한 직후에 파괴됐습니다. 드롭이 실패하면 이제 시크릿을 **유지**하고, 이유와 "슬롯을 지운 뒤 직접 삭제하라"를 함께 남깁니다.

  이것이 중요한 이유: 남겨진 논리 슬롯은 **소스 장애 등급** 위험입니다. 커넥터가 사라지면 슬롯은 inactive가 되고 `restart_lsn`이 고정되며, WAL이 소스의 쓰기 속도 그대로 쌓입니다. 흔한 `max_slot_wal_keep_size=-1`(PostgreSQL 기본값이고, 이 도구는 핸드오프 갭 위험 기준으로 PASS를 줍니다)이 바로 **무한 증가** 경우입니다.

- **새 필수 CDC 체크가 아무것도 막지 못했습니다: 게이트가 허용목록이었고, 목록이 갱신되지 않았습니다.** `cdc_prerequisite_block_reason`은 의도적으로 `report.can_proceed`를 보지 않지만(그것은 Full Load 전용 사안까지 포함하므로), 그 구분을 **체크 ID 허용목록 3개**로 구현했습니다 — 그래서 차단 체크를 추가할 때 두 곳을 고쳐야 했고, 두 번째 수정이 **두 번** 누락됐습니다. v0.1.516의 `REPLICA_IDENTITY_COVERS_KEY`는 조용히 유실되는 DELETE를 아주 상세히 진단하면서도 **Deploy CDC infrastructure와 Start CDC가 붉은 FAIL 옆에서 활성 상태로 남아 있었고**, 다른 곳의 주석은 그것을 "the authoritative gate … the two can never disagree"라고 단언했습니다. 23개 체크 ID 전수 감사 결과 이것은 **13개 멤버를 가진 계열 결함**이었고, 최악은 `REPLICA_IDENTITY` = `nothing`입니다: 그대로 진행하면 **운영 소스에 쓰기 장애를 장전**합니다(그 테이블의 모든 UPDATE/DELETE가 publisher에서 ERROR). 도구의 유일한 다른 백스톱은 낡은 identity 인덱스, 파티션 리프, 그리고 커넥터 autocreate 경로 전체를 놓칩니다.

  이제 게이트는 **거부목록**입니다: 모든 `required` FAIL이 차단하고, 문서화된 예외는 하나(`TARGET_SCHEMA_READY` — 조치가 화면 밖 Schema Conversion을 가리키고, Deploy 카드는 그 DDL을 적용하는 Full Load와 MSK 생성이 겹치도록 일부러 Prerequisites 옆에 있습니다). 허용목록은 **조용히** 실패하고 거부목록은 **시끄럽게** 실패합니다. 감사로 과도 차단이 우연히 생길 수 없음도 확인했습니다: CDC를 막아선 안 되는 모든 상태는 이미 `required=False`로 채점되며, 그 플래그가 "권고"를 담고 있습니다. `TABLE_PRIMARY_KEY`는 **의도적으로 예외가 아닙니다** — 자체 조치 문구가 CDC를 지목하고, 싱크는 키 없는 테이블의 모든 레코드를 DLQ로 보내며, 패널은 이미 그것에 대해 "CDC: Blocked"를 렌더하면서 두 버튼은 활성이었습니다. 이제 테스트가 **모든 체크 ID를 게이트에 통과시키므로**, 다음 차단 체크는 기억이 아니라 존재만으로 집행됩니다. 비활성 버튼의 툴팁도 실패한 체크·테이블·조치를 이름으로 말합니다.

### 변경

- **CDC 제거 예상 시간이 엔진을 인식하고 한 곳에서 나옵니다.** 기존에는 UI·문서 **8곳**에 각각 적혀 있었고 같은 작업에 대해 서로 값이 달랐으며("~15–25분", "최대 ~20분", "~15–45분", "~45분") 전부 **엔진 무관**이었습니다 — 모두 대기 원인을 in-VPC 오프셋 시더 Lambda의 네트워크 인터페이스로 돌렸습니다. 그 Lambda는 **PostgreSQL 스택에 존재할 수 없습니다**: CloudFormation 조건이 `IsMySqlSource` **그리고** `SeedMode=Lambda`를 요구하고, PostgreSQL은 external-seed 경로로 고정됩니다. 템플릿 자체의 측정 기록에 따르면 Lambda의 ENI 회수는 **18분 30초**, MSK Serverless는 **93초**이며 나머지 리소스는 1분 미만입니다 — 그래서 실제 PostgreSQL teardown이 20분이라 안내된 자리에서 **2분 07초**에 끝났습니다. 이제 예상 시간은 `cdc_teardown_estimate()`에서 나오고, 스택에 그 Lambda가 실제로 있는지로 결정되며(external-seed로 배포된 MySQL 스택도 짧은 값을 받습니다), 원인 설명은 ENI가 실제로 있을 때만 그것을 지목하고, UI 어디에도 하드코딩된 예상 시간이 없도록 테스트가 막습니다.
- 삭제 타일의 "나중에 CDC를 다시 배포하면 ~45분" 문구도 같은 드리프트로 낡아 있었습니다 — 인프라 생성은 ~5분 + Start CDC 패스입니다.

## v0.1.516

### 수정

- **재키잉된 테이블의 DELETE가 PostgreSQL 소스에서 조용히 유실되었고, 사전 점검은 소스를 "준비됨"으로 보고했습니다.** Aurora PostgreSQL 17.7에서 실측: 삭제한 `orders` 1행이 DSQL 타깃에 그대로 남았고 — 에러도, DLQ 기록도, 로그도 없었습니다 — 같은 트랜잭션에서 삭제된 자식 `order_items` 행들은 정상 전파되었습니다. **그 대조가 곧 진단입니다.** Schema Conversion의 테이블별 **Composite key** 옵션이 타깃 기본 키에 고카디널리티 컬럼을 앞에 붙이면(DSQL 핫파티션 대책), 커넥터는 그 타깃 키로 키잉됩니다(`message.key.columns=ecommerce\.orders:user_id,id`). `REPLICA IDENTITY DEFAULT`에서 PostgreSQL은 DELETE의 before 이미지를 **소스** 기본 키 `(id)`로 한정하므로 `user_id`가 NULL로 도착하고, 싱크는 `WHERE "user_id" = NULL AND "id" = ?`를 만들며, 3값 논리로 아무것도 매칭되지 않아 DELETE가 0행에 적용됩니다. INSERT와 UPDATE는 영향 없습니다(after 이미지가 모든 컬럼을 담습니다). MySQL은 도달 불가입니다 — 거기서는 `binlog_row_image=FULL`이 **차단하는 필수** 사전 점검입니다.

  도구는 이미 identity를 스스로 넓히고 있었습니다 — 다만 **Full Load가 복제 슬롯을 프로비저닝하는 경로에서만**입니다. **Full load only를 끝내고 CDC로 이어가는 경우**(v0.1.510이 의도적으로 열어둔 경로), CDC-only 시작, 프로비저닝 후 identity 재설정, 그리고 **파티션 테이블**(부모에 대한 `ALTER TABLE`은 기존 파티션에 전파되지 않는데 PostgreSQL은 **리프**의 identity를 로깅합니다) 모두 identity가 DEFAULT인 상태로 스트리밍에 도달합니다. 그 경로들의 유일한 가드는 "The tool sets REPLICA IDENTITY FULL on them during Full Load"라고 적힌 **비차단** 안내였고 — 그래서 Full Load를 **실제로 돌린** 운영자는 처리됐다고 합리적으로 결론지었습니다.

  이제 필수 사전 점검 `REPLICA_IDENTITY_COVERS_KEY`가 소스의 실제 `relreplident`를 읽고, 실행할 정확한 문장(`ALTER TABLE … REPLICA IDENTITY FULL`)과 함께 테이블별로 시작을 차단합니다. 빠진 컬럼을 이름으로 말하고 **DEFAULT로는 부족하다**고 명시합니다 — identity가 설정되어 있는지만 묻고 DEFAULT를 올바르게 수용하는 기존 REPLICA_IDENTITY 점검과 **의도적으로 분리**했습니다. 부모가 아니라 파티션 **리프**를 채점하므로 도구 자신의 ALTER가 고칠 수 없는 경우까지 덮고, 넓히기가 실행됐다고 믿는 대신 카탈로그를 검증하므로 모든 경로가 같은 게이트를 지납니다. 재키잉되지 않은 테이블이나 소스 기본 키를 단순 재배열한 경우에는 아무것도 출력하지 않습니다.
- **싱크가 적용할 수 없는 삭제를 더 이상 받아들이지 않습니다(싱크 플러그인 v42).** 키에 NULL 컴포넌트가 있으면 이제 거부합니다 — 다른 사용 불가 레코드와 마찬가지로 DLQ로 보내고, 해당 컬럼과 실행할 `ALTER TABLE`을 메시지에 담습니다 — 조용히 0행을 지우는 대신에. 영향 행 수는 애초에 검사되지 않았으므로 레코드는 확인 처리되고 오프셋이 커밋됐으며, `DeletesApplied`는 오히려 증가해 모니터에는 삭제가 흐르는데 실제로는 아무것도 삭제되지 않았습니다. 톰스톤도 동일하게 가드합니다. **이 절반은 기존 cdc 스택에 Delete + Deploy CDC infrastructure가 필요합니다**(Start CDC만으로는 플러그인이 재등록되지 않습니다). 그때까지는 위의 사전 점검이 그 배포를 보호합니다.

### 변경

- **재키잉된 테이블의 leading 키 컬럼은 애플리케이션이 절대 UPDATE하지 않는 컬럼이어야 하며, 피커가 이제 그 실제 비용까지 말합니다.** 기존 문구는 "'<col>' must be immutable (DSQL keys cannot change after creation)"였는데 — 이는 ALTER에 관한 **타깃 측 규칙**으로 읽혀서, 정작 중요한 비용이 보이지 않았습니다. Debezium은 키 컬럼 변경을 **이전 키의 DELETE + 새 키의 INSERT**로 복제합니다. 두 레코드는 키가 달라 **서로 다른 토픽 파티션·서로 다른 싱크 태스크**로 가며 둘 사이에 순서 보장이 없고, 두 키 형태가 공존하는 동안 **원래 기본 키에 대한 UNIQUE 인덱스**가 INSERT를 거부합니다(SQLSTATE 23505). 싱크는 23505를 영구 오류로 분류하므로 INSERT는 오프셋이 커밋된 채 DLQ로 가고, 그 뒤 DELETE가 도착하면 **행이 타깃에서 사라집니다**. 이는 **두 소스 엔진 모두** 해당하고 어떤 소스 설정으로도 막을 수 없습니다 — `REPLICA IDENTITY FULL`도 소용없습니다 — 따라서 유일한 보호는 행의 생애 동안 값이 고정된 컬럼을 고르는 것이며, 안내문이 이제 예시와 함께 그것을 말합니다.
- **SQLSTATE 23505가 익명의 poison row가 아니라 분류되어 표시됩니다.** 자체 종류(`unique-conflict`)를 갖고, 소스 스키마 변경이 아니므로 "source schema change" 배너에서는 제외됩니다. 라벨은 **원인을 단정하지 않습니다** — 어떤 unique 인덱스든 23505를 낼 수 있고 외부에서 들어온 중복도 포함되므로 — 대신 본문이 분류 없는 DLQ 항목이 말할 수 없는 것을 말합니다: **행이 타깃에서 누락되었을 수 있다**는 것과 무엇을 확인해야 하는지.
- **Validation이 작동할 수 없는 조치를 더 이상 제시하지 않습니다.** 타깃에는 있고 소스에는 없는 행 — DELETE 미적용의 시그니처 — 이 비-격리 분기 하나로 떨어져, "Re-run Full Load + CDC to backfill the gap … Full Load는 멱등(INSERT ... ON CONFLICT)이라 **missing 행만 채웁니다**"라는 안내를 받았습니다. 바로 그 이유로 **추가 행은 지울 수 없습니다**: 그대로 따르면 전체 재적재를 거쳐 동일한 불일치에 도달합니다. 이제 추가 행에는 전용 안내가 나옵니다 — 건수, 재적재로 해결되지 않는 이유, 유력한 원인(소스 REPLICA IDENTITY가 DEFAULT인 재키잉 테이블; 재키잉된 leading 키 컬럼의 UPDATE), 그리고 실제로 듣는 조치(Full Load를 다시 돌리고 해당 테이블을 **DROP** 선택). missing 행 분기와 영구 격리 분기는 그대로입니다.
- CDC 카드의 재키잉 안내가 경고로 바뀌었고, 도구가 처리했다는 함의를 없앴습니다: 넓히기는 **그 실행이 슬롯까지 프로비저닝할 때만** Full Load 중에 일어난다고 명시하고, 소스를 실제로 검증하는 사전 점검을 가리킵니다.

## v0.1.515

### 수정

- **PostgreSQL 재스냅샷 시작이 `snapshot.mode=initial` + `publication.autocreate.mode=disabled`로 구성될 수 있었고, 이 조합은 커넥터를 확정적으로 죽입니다.** `initial`은 "Debezium이 자기 슬롯을 만들고 스냅샷한다"는 뜻이라 퍼블리케이션이 필요하고, `disabled`는 "Debezium은 퍼블리케이션을 만들 수 없다"는 뜻입니다. Aurora PostgreSQL 17.7에서 실측: Debezium 소스 태스크가 첫 접촉에서 `Publication autocreation is disabled, please create one and restart the connector`로 죽었고(배포 13분 경과), CloudFormation이 cdc 스택 전체를 롤백하면서 **6분 전에 RUNNING에 도달했던 sink 커넥터까지 삭제**했습니다. 커넥터 2개(각 2 MCU) + MSK Serverless를 약 14분 과금하고 얻은 것은 롤백뿐입니다.

  두 값은 **별개의 세션 상태**였고, "항상 둘을 같이 설정한다"는 규율로만 일치가 유지됐습니다 — 그 규율은 이미 세 호출부에 적어 두었는데도 지켜지지 않았습니다. 스냅샷 쪽만 설정하는 작성자가 둘 있었습니다: CDC 카드의 Automatic/Manual 라디오, 그리고 세션 복원(autocreate 플래그는 애초에 영속화되지 않아 앱 재시작이나 탭 재열기에서 조용히 "disabled"로 되돌아갔습니다 — 게다가 그 시점에는 두 구제책마저 사라집니다: 탈출 버튼과 두 경로 분기는 사전 점검이 아직 실패 중일 때만 렌더되기 때문입니다). 커넥터 설정 호출부 3곳 중 2곳은 이 값을 **아예 전달하지 않아**, 설정 **미리보기가 실제 배포와 다를** 수 있었습니다.

  작성자별로 고치지 않고 **구조적으로** 고쳤습니다: `publication.autocreate.mode`는 이제 어디에서도 파라미터가 아닙니다. 스냅샷 모드에서 **파생**됩니다(`pg_publication_autocreate_mode`: `initial` → `filtered`, `never` → `disabled`). 별개 상태는 삭제했고, 테스트가 도달 가능한 모든 (워터마크, 시작 모드) 입력을 열거해 치명적 조합 — 그리고 그 거울상인 `never` + `filtered`(요청되지 않은 소스 쓰기로, 이것도 도달 가능했습니다) — 이 **표현 불가능**함을 단정합니다.
- **바로 이 조합을 잡기 위해 존재하는 가드들이 구조적으로 그것을 볼 수 없었습니다.** `pg_replication_objects_blocker`의 `connector_autocreates_publication`은 스스로 "커넥터의 실제 설정의 미러"라고 문서화하지만, **시작 모드에서 재파생한** 값을 받고 있었습니다. 그래서 설정과는 우연히만 일치했습니다: 가드는 "manual"을 "autocreate 함"으로 읽었고, 설정은 아무도 설정하지 않은 별개 플래그를 읽었습니다. 모든 표면 — 사전 점검 채점, Deploy 대화 상자, Start 대화 상자, 워커 백스톱 — 이 통과시켰습니다. 이제 전부 설정 빌더가 쓰는 **같은 순수 함수**를 통해 유효 스냅샷 모드를 읽습니다.
- **사전 점검 재채점이 시작 모드만 봐서 두 번째 경우를 오채점했습니다.** "manual"은 `snapshot.mode=initial`에 도달하는 두 경로 중 하나일 뿐입니다: 워터마크에 슬롯이 없는 CDC-only 시작도 거기에 도달합니다. 없는 슬롯에서 재개할 것처럼 채점되어, 커넥터가 실제로 곧 만들 퍼블리케이션의 부재로 FAIL이 났습니다 — 옆의 (이제 올바른) 게이트와 화면이 모순되는 상태였습니다.
- **앱 내 CDC 오프셋 시드가 갓 생성된 MSK 클러스터에서 실패하고 엉뚱한 곳을 지목했습니다.** MSK Serverless 클러스터는 ACTIVE를 보고하고 부트스트랩 엔드포인트가 해석되더라도, 브로커가 SASL/IAM 핸드셰이크를 완료하기 전입니다. 시드는 kafka-python의 30초 부트스트랩 타임아웃으로 **단 한 번** 시도하고 재시도가 없었습니다: 실측으로 CREATE_COMPLETE 후 62초에 실패했고, 약 11분 뒤 무변경 재시도가 성공했습니다. 메시지는 세 가지 정적 전제(VPC 내부, 9098 인바운드, 데이터플레인 IAM)를 나열했기 때문에, 운영자는 이미 모두 올바른 서브넷·보안 그룹·IAM을 감사했습니다. 이제 첫 Kafka 호출 **전에** 브로커를 기다리고(상한 있음, 최악 약 14분, 멈춘 것처럼 보이지 않도록 진행 로그 출력), 그 대기가 소진된 경우에만 그 전제들을 언급합니다 — 그만큼 기다린 뒤라면 warm-up이 아니라 **경로**가 원인일 가능성이 높다고 명시합니다.

### 변경

- **이 저장소가 기록해 둔 Debezium 관련 진술을 정정했습니다.** `publication.autocreate.mode=filtered`는 기존 퍼블리케이션을 그대로 두지 **않습니다**: 함께 배포되는 플러그인(debezium-connector-postgres-2.7.4)은 FILTERED를 특별 처리해, 퍼블리케이션이 이미 있으면 `ALTER PUBLICATION <name> SET TABLE <table.include.list>`를 실행합니다. 실무적으로는 제한적입니다 — 이름은 항상 도구가 파생하고 새 테이블 목록은 정확히 캡처 대상이므로, 그것을 만든 같은 DB 사용자로 **도구 자신의 퍼블리케이션을 도구 자신의 의도대로** 다시 쓰는 것입니다 — 그래도 소스 쓰기이며, 반대로 적힌 그 주석이 설계의 근거였습니다. 그 주석이 정당화했던 보수적 채점(테이블을 빠뜨린 기존 퍼블리케이션에는 재스냅샷 경로를 제안하지 않음)은 **의도적으로 유지**합니다 — 그 ALTER를 여기서 라이브로 검증하지 않았기 때문입니다.
- CDC 시작 위치 라디오의 낡은 주석이 "사용 가능한 워터마크가 없으면 Automatic을 비활성화한다"고 적고 있었습니다. 그런 코드는 존재한 적이 없습니다(dict로 만든 Quasar 라디오에는 옵션별 비활성화가 없습니다). 유도는 라벨과 그 아래 안내가 합니다.

## v0.1.514

### 수정

- **"Re-snapshot every table"를 골라도 Deploy 대화 상자가 그 결정을 무시해, 이어가기가 다시 막다른 길이 되었습니다.** 그 경로를 고르면 사전 점검이 `Can proceed`로 바뀌고 실패 행이 권고로 강등되는데 — 그다음 Deploy CDC infrastructure가 붉은 패널로 차단하면서 "the connector is configured with publication.autocreate.mode=disabled … the Debezium task would die immediately"라고 주장했습니다. 이 진술은 **그 경로에 대해 거짓**입니다(바로 **커넥터의 DB 사용자**가 퍼블리케이션을 만드는 경로입니다). 그러고는 "start the migration over as Full load + CDC"라고 안내해, 운영자가 방금 내린 선택을 무효로 만들었습니다. 판정 함수는 처음부터 옳았습니다: v0.1.509가 Deploy 대화 상자에 이 게이트를 달면서 프로브를 `[], None`과 `force_initial` 없이 호출했고, 그래서 **알려주지도 않은 결정**을 빈 테이블 목록과 없는 워터마크에 대해 채점했습니다. 호출부가 아니라 **뿌리에서** 고쳤습니다: 이제 공유 게이트 하나가 세 입력을 모두 커넥터 설정 빌더가 쓰는 바로 그 함수들(`_cdc_tables_for_config`, `_cdc_resume_signal`)에서 파생하고, 그 객체를 게이트하는 **모든 표면**(Deploy 대화 상자, Start 대화 상자, 워커 백스톱)이 그것을 거칩니다. `pg_replication_objects_blocker`의 계약은 `build_pg_source_config`의 두 결정을 **정확히 미러링**하는 것이고, 미러가 **한 곳**에 있을 때만 검증할 수 있습니다: 같은 결함이 **두 번째 표면에서 다시 출시된 것이 이번이 두 번째**입니다(v0.1.507이 Start 경로를 고쳤고, v0.1.509가 Deploy에서 되살렸습니다). 이제 테스트가 **AST로** 다른 어떤 함수도 원 프로브를 **참조조차** 하지 않음을 단정합니다 — 호출 문법이 아니라 **참조**를 세는 것은 의도적입니다: 이 버그는 프로브를 `run.io_bound`에 **값으로** 넘겼기 때문에, 호출 문자열 검색으로는 보이지 않았습니다.
- **Start 대화 상자가 퍼블리케이션 커버리지를 캡처 대상이 아니라 소스의 모든 테이블에 대해 채점했습니다.** 위 통합 작업 중에 발견했습니다: 인벤토리 전체를 넘겼기 때문에, 이 마이그레이션이 복제하는 테이블을 정확히 포함하는 퍼블리케이션인데도 같은 DB의 **무관한 이웃 테이블** 때문에 커버리지 누락으로 보고될 수 있었습니다.

### 변경

- **사전 점검 결과 표의 셀이 줄바꿈되어, 가장 긴 조치 안내를 읽을 수 있습니다.** "Detail / remediation"은 압도적으로 가장 넓은 열이고(PostgreSQL 복제 객체 점검 실패는 detail + remediation이 ~800자입니다), Quasar의 QTable은 별도로 지시하지 않으면 모든 셀을 **한 줄**로 유지합니다(`q-table--no-wrap`을 붙이며, 이것이 각 셀에 `white-space: nowrap`을 전달합니다). 실제 브라우저에서 1304px 카드로 측정: 셀 폭 4656px, `.q-table__middle`이 가로 스크롤(scrollWidth 5082) — 그래서 행이 "The connector does n…"로 잘리고 나머지는 가로 스크롤바 뒤에 있었습니다. 운영자에게 가장 필요한 안내가 가장 안 보였던 것입니다. 줄바꿈 후 셀은 1092px, 가로 스크롤바 없음, 행 높이는 48px → 112px입니다: 높이는 페이지를 스크롤하면 되므로 숨겨진 조치 안내와 맞바꿀 만한 대가입니다. v0.1.505가 per-table 상태 카드에 적용한 것과 같은 수정이며, 디자인 시스템에 **두 메커니즘과 각각의 적용 기준**을 기록했습니다.
- **Deploy 대화 상자의 MSK 시드 안내가 한 줄이 되었습니다.** 세 문장 중 둘이 설계 근거였습니다 — 태스크의 서브넷이 아니라 VPC 범위 전체를 허용하는 이유, 그리고 앱이 클러스터에서 할 수 있는 일은 여전히 `kafka-cluster` IAM으로 제한된다는 것. 둘 다 사실이지만 **결정 근거는 아니며**, 과금되는 확인 대화 상자를 정당화로 채우면 **실제로 결정에 쓰이는 패널**(비용 추정, 네트워크 계획)을 찾기 어려워집니다. 이제 범위·VPC·포트·용도만 말합니다.

## v0.1.513

### 변경

- **CDC 사전 점검 아래의 안내가 한 문제를 네 겹으로 말하는 대신 하나의 결정 블록이 되었습니다.** PostgreSQL "Full load only → CDC only" 이어가기에서 점검 아래에 일곱 개가 세로로 쌓였고, **퍼블리케이션이 없다**는 하나의 사실이 내려오면서 서로 다른 심각도를 **네 번** 달았습니다 — 빨간 `Blocked` 배지, Source Configuration의 빨간 "1 failed" 배지, 앰버 "갭 없는 핸드오프는 이제 불가능" 알림, 빨간 "Resolve the failed prerequisite(s)" 문구. 그 사이에 파란 정보 패널 2개가 끼어 있어 "지금 심각한 상태인가, 읽을 거리인가"에 답이 없었습니다. 게다가 **선택지가 둘**이라는 사실에 도달하기까지 산문 11행쯤을 읽어야 했습니다. 이제 앰버 박스 하나가 상황을 **한 번만** 말하고, 두 경로를 **그 박스 안에 동등하게** 담습니다 — 각각 자기 버튼과 "무엇을 남기는가" 한 줄 요약을 갖고, 비용·동작 원리는 "What this does, and what it costs" 아래로 접어 두어 상세가 필요한 사람만 펼칩니다. (이 저장소는 같은 실패 양상을 이미 한 번 기록해 두었습니다 — `stale_error_notice`의 "판정 셋이 동시에, 어느 것이 참인지 사용자가 알 수 없다".)
- **권장 경로가 지시문이 아니라 도구가 수행하는 버튼이 되었습니다.** 기존에는 "위에서 마이그레이션 타입을 바꾸고 Full Load를 다시 돌리세요"라고만 적혀 있었고, 화면의 **유일한** 클릭 가능한 액션은 권장하지 **않는** 경로에 붙어 있었습니다 — 시각적 유도와 권고가 정반대였습니다. 이제 "Start over as Full load + CDC"가 **주 버튼**입니다: 마이그레이션 타입을 바꾸고, 새 타입에 대한 사전 점검(읽기 전용, 수 초)을 다시 돌리고, Full Load를 엽니다. 이동은 **재채점된 보고서가 실제로 진행 가능할 때만** 합니다 — 차단 이유는 운영자가 떠나게 될 그 패널에 있으니까요.
- **실행 가드 문구가 자기 해결책 아래에서 판정을 다시 말하지 않습니다.** 읽는 순서가 역전돼 있었고("이렇게 해결하세요" → "해결해야 합니다"), 이미 판정을 담은 배지 두 개와 중복이었습니다. 경로 선택이 화면에 있을 때는 비어 있는 주 액션 자리의 의미만 말합니다: "Pick one of the two routes above to continue."
- **차단된 사전 점검이 무엇을 막는지 이름을 말합니다.** Full Load, 과금되는 ~5분짜리 CDC 인프라 배포, Start CDC가 모두 "run"할 수 있는 화면에서 "before running"은 모호했습니다. 이제 CDC에서는 "before deploying the CDC infrastructure or starting CDC"(그 실패가 먼저 막는 것이자 **돈이 드는** 것이 배포이므로), 적재에서는 "before running the Full Load"로 읽힙니다.
- **"Full load only" 타일이 PostgreSQL 소스가 이 선택으로 무엇을 포기하는지 밝힙니다.** v0.1.511은 이것을 반대편에서 해결했지만("Full load + CDC" 타일에 CDC 단계를 나중에 시작할 수 있다고 명시), 저렴하고 추가 인프라가 없는 이 타일만 읽는 운영자는 이것이 **갭 없는 CDC 핸드오프를 영구히 포기하는 유일한 선택**임을 여전히 알 수 없었습니다 — 제보자가 정확히 그 이유로 이 타일을 골랐습니다. 이제 결정이 일어나는 자리에서 그것을 말합니다: 적재 중에는 WAL을 붙잡는 것이 없고 복제 슬롯은 과거 위치에 만들 수 없으므로, 나중에 CDC를 붙이려면 모든 테이블을 재스냅샷하거나 "Full load + CDC"로 다시 시작해야 합니다. MySQL은 해당 없음 — CDC-only 시작은 워터마크의 binlog 좌표를 커넥터에 심으므로 binlog가 보존되는 한 핸드오프는 갭이 없습니다.

### 수정

- **사전 점검 패널의 재스냅샷 경로가 결정을 절반만 기록해, 잡이 과금된 뒤 죽었습니다.** 그 경로의 문구는 커넥터가 이 적재에 없던 퍼블리케이션을 만들어 준다고 약속하는데, 버튼(v0.1.510)은 시작 모드("manual", 즉 `snapshot.mode=initial`)만 기록하고 `publication.autocreate.mode=filtered`는 **기록하지 않았습니다**. 절반의 결정이 모든 게이트를 열었습니다: 재채점된 점검이 통과하고, 과금되는 ~5분짜리 인프라 배포가 허용되고, Start CDC 대화상자(자체 프로브가 `force_initial`을 미러링하므로 아무 이의도 제기하지 않습니다)가 커넥터 둘을 만들었고, 그 다음 Debezium 태스크가 "Publication autocreation is disabled"로 죽었습니다. Start CDC 대화상자의 같은 탈출구는 **항상 두 노브를 다** 설정했습니다 — 이제 이쪽도 그렇게 합니다. 권장 경로는 추가로 둘을 **초기화**하므로, 재스냅샷을 골랐다가 마음을 바꾼 운영자가 `snapshot.mode=initial` + `autocreate=filtered`를 **스냅샷 지점에 도구가 만든 슬롯에서 스트리밍하는 것이 전부인 그 실행**으로 끌고 들어가지 않습니다.

## v0.1.512

### 수정

- **복원된 세션이 PostgreSQL 소스에 MySQL 스키마 변환기를 만들었습니다.** Data Migration 화면의 엔진 읽기 두 곳이 소스 엔진을 `source_config`에서 MySQL 폴백으로 가져왔는데, **복원된 세션**(재연결, 태스크 교체)은 엔진을 `source_config` **없이** 기록합니다 — 그래서 정확히 **재연결한 운영자에게만** 폴백이 걸렸고, 그것이 발견되지 않은 이유입니다. 측정된 결과: PostgreSQL `timestamp`가 `TIMESTAMP` 대신 `TIMESTAMPTZ`로 변환되고(타임존 의미가 바뀜), `bit(1)`이 `SMALLINT`가 되며, PostgreSQL 변환 경고가 **전부 사라집니다** — 배열·range의 "Aurora DSQL 미지원" 안내와 1 MiB 값 한도 경고를 포함해서.

  이번 릴리스로 **동작은 바뀌지 않으며**, 그것을 가정하지 않고 확인했습니다: 이 호출부들이 실제로 소비하는 두 값 — CDC 복합 재키잉 컬럼과 외래 키 소유권, 그리고 recreate 공시용 타깃 기본 키 — 이 `bytea` 키·키 없음·복합 키·외래 키 있는 테이블을 포함한 **9가지 기본 키 형태 전부에서** 두 변환기 모두 동일했습니다. 그래도 고칠 가치가 있는 이유는 그 일치가 **우연**이기 때문입니다: 엔진 차이가 재키잉 결정에 닿는 순간 CDC 레코드 키가 틀리고, 싱크가 **잘못된 컬럼으로 upsert**하게 됩니다 — 조용히. 이제 두 곳 모두 다른 모든 PostgreSQL 인식 표면과 같이 `session_source_type`을 써서, 서로 다른 이유로 옳은 두 규칙 대신 **모든 엔진 읽기에 하나의 규칙**이 적용됩니다.

## v0.1.511

### 변경

- **이어가기 안내가 재스냅샷이 아니라 "Full load + CDC로 다시 시작"을 먼저 권합니다.** 두 경로 모두 소스 테이블 전체를 다시 읽으므로 **재읽기는 차이점이 아닙니다**. 다만 적재를 다시 돌리면 (a) 스트리밍 파이프라인이 아니라 도구의 벌크 로더를 쓰고, (b) 적재 **전에** 복제 슬롯을 만들어 스냅샷 지점 이후 전부가 스트리밍되고, (c) 각 타깃 테이블을 먼저 **DROP**할 수 있는데 — 이것이 첫 적재 이후 소스에서 삭제된 행을 지울 **유일한** 방법입니다. 재스냅샷 경로는 그 행들을 타깃에 영구히 남깁니다. 같은 비용에 결과가 엄격히 더 좋으므로 그쪽을 권장으로 올렸고, 재스냅샷은 "적재를 다시 돌릴 수 없을 때"의 2순위입니다.
- **"CDC only" 타일이 PostgreSQL에서 불가능한 두 가지를 약속하지 않습니다.** 기존 문구는 "start from a prior watermark or an external start position"이었는데, 앞은 그 워터마크가 Full-load-+-CDC가 만든 **슬롯을 담고 있을 때만** 참이고, 뒤는 **아예 존재하지 않습니다** — `_cdc_resume_signal`이 PostgreSQL에서는 운영자의 시작 override를 **버립니다**. Debezium PostgreSQL은 복제 슬롯의 커밋된 위치에서만 재개하고 임의 WAL LSN을 시작점으로 받을 수 없기 때문입니다. 타일을 **비활성화하지 않은 것은 의도적입니다**: 이전 실행이 슬롯을 기록했다면 CDC-only는 유효하고 갭이 없으며, 워터마크를 포함한 잡 상태는 영속화되어 시작 시 다시 읽히므로 **나중 세션에서도 보입니다** — 그리고 비활성화하면 재스냅샷 이어가기까지 사라집니다. "Full load + CDC" 타일에는 그것만의 강점을 명시했습니다: 슬롯이 적재 전에 만들어지고, CDC 단계는 나중에 시작할 수 있습니다. 이 문구는 Data Migration 스텝 **배너로도 재렌더링**되므로, 거짓 절이 타일이 아니라 그 스텝의 **모든 화면 위에** 떠 있었습니다.

### 수정

- **타일을 "Full load + CDC"로 바꾼 뒤 CDC 인프라를 배포해도, 적재가 프로비저닝하지 않은 클러스터에 과금되지 않습니다.** 적재가 끝난 Full-load-only 뒤에 타입을 바꾸면 존재 사전 점검이 SKIP으로 재등급되고("Full Load가 이번 실행에서 만든다"는 detail), 게이트가 객체가 아직 없는데도 Deploy를 열어줬습니다. MSK Serverless가 생성되고 Start CDC가 거부했습니다. 이제 비용 게이트가 타일이 아니라 **워터마크**를 봅니다 — 새 결합 실행은 워터마크가 없으므로 권장 흐름(적재 전 인프라 배포)은 그대로, 적재가 프로비저닝한 실행은 슬롯을 갖고 있으며, **슬롯 없이 끝난 적재**가 바로 막아야 할 상태입니다. 이번 릴리스가 권하는 경로에 있던 함정이라 중요합니다.
- **복원된 세션이 PostgreSQL 운영자에게 MySQL 타일 의미를 보여줬습니다.** 마이그레이션 타입 선택기가 엔진을 `source_config`에서 MySQL 폴백으로 읽었고, 재연결된 세션은 엔진을 `source_config` **없이** 기록합니다 — 그래서 위의 모든 엔진별 문구가 **정확히 재연결한 운영자에게만** 무력화됐을 것입니다. 이제 다른 모든 PostgreSQL 인식 표면과 같이 `session_source_type`을 씁니다.

## v0.1.510

### 수정

- **PostgreSQL "Full load only" 이후 CDC로 이어가는 것이 아예 불가능했습니다 — 무손실 경로가 죽은 상태로 출하되고, 그 뒤 거기로 가는 버튼 둘이 비활성화됐습니다.** v0.1.507이 "Re-snapshot every table instead"를 넣어 퍼블리케이션 없는 CDC-only 시작도 무손실로 진행할 수 있게 했지만, Start-CDC 워커 백스톱이 아무것도 만들기 직전에 같은 blocker를 호출하고 그 blocker가 **의도와 무관하게** 퍼블리케이션 부재를 거부했습니다. 그래서 버튼이 Start를 풀어주고 잡이 "Start CDC blocked"로 raise했습니다. 그 뒤 v0.1.509가 실패한 사전 점검에서 Deploy를 (올바르게) 비활성화했고, 재스냅샷 결정을 기록할 수 있는 유일한 표면은 그 버튼 **뒤에 있는** 대화상자였습니다 — 경로가 하나도 남지 않았습니다. 이제 blocker가 커넥터의 두 의도를 명시적으로 받아 `build_pg_source_config`를 그대로 반영합니다: `publication.autocreate.mode=filtered`는 퍼블리케이션 부재를, `snapshot.mode=initial`은 슬롯 부재를 면제합니다. **존재하지만** 테이블을 빼먹었거나 publish 목록이 좁은 퍼블리케이션은 계속 차단합니다 — Debezium의 `filtered`는 기존 퍼블리케이션을 변경하지 않습니다.
- **완료되지 않은 Full Load의 워터마크가 갭 없는 재개 지점으로 취급돼, 적재되지 않은 테이블을 조용히 누락시켰습니다.** 아무도 보고하지 않았고 이 사슬에서 가장 심각한 결함입니다. 워터마크는 **첫 테이블 적재 전에** 붙으므로, FAILED/부분 실행도 성공한 실행과 바이트 단위로 동일한 워터마크(같은 LSN, 같은 슬롯 이름)를 남기고, CDC 시작 경로의 어디도 잡의 status를 읽지 않았습니다. 그래서 CDC 시작이 `snapshot.mode=never`를 골라 적재되지 않은 테이블은 베이스라인도 백필도 못 받고 타깃에서 **영구히 누락**됐습니다. 타입을 "CDC only"로 바꾸면 "실패한 테이블을 먼저 재시도하라"는 안내마저 사라집니다(그 서브스텝이 없어지므로). 이제 `DONE`이 아닌 잡에서는 슬롯을 억제해 전체 재스냅샷(무손실)으로 보내고, **자기 치유**됩니다 — 재시도가 원래 워터마크를 이어받으므로 적재가 완료되면 갭 없는 재개가 돌아옵니다.
- **무효화된 복제 슬롯이 usable로 등급**돼, 복구 가능한 재스냅샷이 죽은 Debezium 태스크로 바뀌었습니다. 이제 두 프로브 모두 `wal_status='lost'`를 거부합니다. PostgreSQL 16.15에서 라이브 확인: `max_slot_wal_keep_size=0`과 충분한 변경으로 슬롯이 `wal_status=lost`에 도달하는 동안 소스는 계속 커밋했습니다 — 즉 초과된 슬롯은 **무효화된 선택지**이고 소스 장애가 아닙니다.

### 추가

- **이어가기 수단이 실패한 사전 점검 항목 옆에 제공됩니다** — 비활성화된 버튼 뒤의 대화상자가 아니라. "Re-snapshot every table"이 결정을 기록하고 (읽기 전용, 수 초의) 검사를 다시 돌려서, **하나의 재등급된 리포트가 모든 게이트를 한 번에** 해제합니다. 활성화된 주 버튼 옆에 빨간 FAIL이 남지 않습니다. 재스냅샷이 실제로 고치는 실패에만 제공하며, 메시지 문구 매칭이 아니라 명시적 플래그로 판별합니다. 문구가 실제 비용 두 가지를 모두 밝힙니다: 소스 테이블을 다시 읽는다는 것, 그리고 적재와 CDC 시작 사이에 **삭제된** 행은 스냅샷에도 스트림에도 없어 타깃에 남고 Validation이 extra row로 보고한다는 것.

이제 PostgreSQL에서 "Full Load를 끝내고 CDC로 이어가기"가 두 경로로 동작하고, 그 차이가 발견 대상이 아니라 **명시**됩니다. 재읽기 없는 갭 없음은 적재 **전에** 결정해야 하고 — 논리 복제 슬롯은 과거 위치에 만들거나 되감을 수 없습니다 — 도구는 그 결정을 이미 "Full load + CDC" 타입으로 구현하고 있으며 그 CDC 단계는 나중에 시작할 수 있습니다. Full-load-only 실행 뒤 남는 무손실 경로는 재스냅샷입니다. MySQL은 모든 모드에서 영향 없습니다(binlog는 소비자 없이 이력을 보존).

## v0.1.509

### 수정

- **"Deploy CDC infrastructure"가 실패한 CDC 사전 점검을 무시해, 아무도 쓸 수 없는 클러스터에 과금이 시작됐습니다.** v0.1.508이 추가한 행("CDC's publication and replication slot exist on the source")은 `required`이고 `can_proceed=False`를 만들며, 그 조치 문구 자체가 "Fix this BEFORE deploying the CDC infrastructure — MSK Serverless and both connectors are billed from creation"이라고 말합니다. 그런데 배포 게이트는 두 가지만 봤습니다 — 리포트 존재 여부와 엔진의 변경 스트림 검사 통과. 그래서 그 조치 문구가 가리키는 버튼이 활성 상태로 남았습니다: MSK Serverless 클러스터가 생성돼 과금이 시작되고(시간당 약 $1.4–2.0), v0.1.507부터 올바르게 게이팅되는 Start CDC가 거부해서, 결코 쓸 수 없는 클러스터만 남았습니다. 이제 게이트가 그 행의 FAIL도 차단합니다 — 변경 스트림 검사와 **동급**으로. 둘 다 "이 소스에서는 스트리밍이 아예 성립하지 않는다"는 뜻이고, 둘 다 비용을 치르기 전에 알아야 합니다.

  `can_proceed` 전체로 넓히지는 **않았습니다.** 그러면 Full Load 가드가 이미 담당하는 테이블 단위 실패까지 끌어들입니다. 대신 그 행의 **등급 설계**가 선을 그어주고, 그 설계는 이미 정확했습니다: **슬롯** 부재는 WARN(그런 시작은 재스냅샷하므로 정확성이 아니라 재읽기 비용), 읽지 못한 사실은 INFO, 그리고 객체가 없는 것이 정상인 "Full load + CDC"에서는 행 전체가 SKIP. 다섯 가지 상태 전부를 실행해, 게이트가 정확히 하나에서만 발동함을 확인했습니다.
- **비활성화된 버튼이 해결 경로를 알려줍니다.** 툴팁과 안내문이 실패한 행의 detail과 remediation을 그대로 담아서, **Re-snapshot every table instead**가 어디 있는지를 포함한 경로를 사전 점검 표로 돌아가지 않고 볼 수 있습니다. 검사가 이미 실행돼 하나가 실패한 뒤에는 안내문 제목도 "Run the CDC prerequisite checks first"라고 말하지 않습니다.

## v0.1.508

### 추가

- **CDC의 퍼블리케이션과 복제 슬롯이 실제로 존재하는지 검사하는 사전 점검 항목.** "Source user can create the CDC publication"은 **권한**을 검사하므로 객체가 없어도 초록으로 통과했습니다 — 그래서 "사전 점검 통과 후 확정된 배포 실패"가 나왔습니다. 둘은 서로 다른 질문이고 해결책도 다릅니다(권한 부여 vs. 적재 실행/재스냅샷). 이제 나란히 별도 행입니다. 존재만 보지 않고 **커버리지도 등급**합니다: 선택 테이블을 빼먹은 퍼블리케이션, INSERT/UPDATE/DELETE를 좁힌 퍼블리케이션은 **FAIL** — 각각 커넥터가 RUNNING인 채 해당 테이블 또는 해당 변경 종류를 전혀 복제하지 않게 됩니다. **슬롯** 부재는 WARN입니다. 그런 시작은 재스냅샷하므로 정확성이 아니라 재읽기 비용만 듭니다. 읽지 못한 사실은 UNKNOWN으로 남고 아무것도 차단하지 않습니다.

  이 행은 마이그레이션 타입이 아니라 **프로비저닝 주체 자신의 판정**으로 게이팅합니다: "Full load + CDC"에서는 객체가 **없는 것이 정상**(Full Load가 만듭니다)이라 그 모드에서는 SKIP이고, 갭 없는 유일한 경로를 절대 막지 않습니다.

### 변경

- **"CDC only" 실행에서 소스에 스트리밍할 것이 없으면 CDC 인프라 배포를 거부합니다** — 약 5분짜리 과금 MSK Serverless 생성 **뒤**가 아니라 **전에**. 의도적으로 비대칭입니다: "Full load + CDC"는 그대로 둡니다. 적재 전에 인프라를 배포하는 것이 도구 자신이 권하는 흐름이고, 그 시점에 객체가 없는 것이 정상이기 때문입니다. 아무도 가둬두지 않습니다 — Start 쪽 검사는 이 판정을 기억하지 않고 **다시 조회**하므로, 그 사이에 프로비저닝하면 그냥 해제됩니다.
- **Full-load-only PostgreSQL 실행이 도구 자신의 목소리로 깨진 경로를 권하지 않습니다.** 적재 후 안내가 "CDC only"로 설정하라며 "이 Full Load의 워터마크에서 이미 적재된 타깃으로 스트리밍(재스냅샷 없음)"이라고 했는데 — PostgreSQL에서는 **양쪽 다 거짓** — 원클릭 링크까지 제공했습니다. 이제 슬롯이 만들어지지 않았음, 갭 없는 핸드오프는 슬롯이 적재 **전에** 있어야 함, 그리고 정직한 두 경로의 비용을 설명합니다. MySQL 문구는 그대로이고 여전히 참입니다.
- **"CDC only" 타일이 퍼블리케이션을 마련해 줄 것처럼 암시하지 않습니다.** PostgreSQL 요구사항이 이제 퍼블리케이션과 슬롯이 **이미 존재해야** 하고 이 모드는 만들지 않는다고 말하며, "Full load + CDC" 타일은 스냅샷 지점에 도구가 만든다고 말합니다. Full-load-only 사전 점검 **프리뷰**에도 그 내용을 넣었습니다 — 그 리포트가 갭 없는 선택이 가능한 마지막 순간입니다.
- **FAILED 커넥터의 문제 해결 줄이 CloudWatch 로그 그룹 이름을 알려줍니다** — UI 어디에도 렌더링되지 않던 링크를 약속하는 대신에.
- README와 cdc-stack 템플릿이 갭 없는 핸드오프를 소스 무관하게 설명하지 않습니다. 메커니즘은 엔진마다 다르고, 소스 무관 문구가 틀렸던 부분이 정확히 PostgreSQL 쪽입니다.

## v0.1.507

### 수정

- **PostgreSQL에서 "Full load only" 이후 "CDC only"로 시작하면 Debezium 태스크가 즉사했고, 도구는 인프라 비용을 먼저 치르게 했습니다.** CDC 퍼블리케이션과 복제 슬롯을 만드는 것은 단 하나 — Full Load의 프로비저닝 단계 — 이고, 그 실행이 CDC 계획의 일부일 때만입니다. Full-load-only 실행은 둘 다 만들지 않으므로, 커넥터가 존재하지 않는 객체를 가리킨 채 배포되고 소스 태스크가 "Publication autocreation is disabled"로 죽었습니다. 도구는 이미 이 상황을 감지했지만 **경고만** 했기 때문에, 과금되는 MSK Serverless 클러스터와 커넥터 2개가 먼저 만들어졌습니다. 이제 Start CDC가 소스를 **조회**해(권한이 필요 없는 카탈로그 읽기) 지출 전에 차단합니다 — Start 대화상자에서, 그리고 아무것도 만들기 직전 워커 스레드에서 한 번 더. 두 번째 검사는 대화상자 없이 잡을 제출하는 "Retry CDC"를 커버합니다. "카탈로그가 없다고 말할 때"만 차단하고, "물어볼 수 없었을 때"는 차단하지 않습니다.
- **그 뒤에 있던 더 나쁜, 조용한 버그: 도구가 만든 적 없는 복제 슬롯에서 재개하라고 설정했습니다.** `snapshot.mode`를 워터마크의 WAL LSN **만**으로 골랐고, Full-load-only 워터마크는 LSN은 있고 슬롯은 없습니다 — 그래서 CDC-only 시작이 `snapshot.mode=never`로, 즉 위치를 알 수 없는 슬롯에서 재개하도록 구성됐습니다. 지금의 요란한 태스크 사망이 그것을 막는 **유일한** 장치였습니다: 객체가 우연히 존재했다면(수동 생성, 또는 이전 세션의 잔존) 커넥터가 시작되어 적재 이후의 모든 변경을 조용히 건너뛰었을 것이고, 기본 ROW_COUNT 검증으로는 그것을 탐지할 수 없습니다. 이제 좌표가 아니라 **기록된 슬롯**으로 모드를 고릅니다. 기록된 슬롯이 없으면 `initial`입니다.
- **시작 지점 카드가 존재하지 않는 슬롯으로 갭 없음을 약속했습니다.** UI에서도 같은 근본 원인 — LSN만 검사했기 때문에 Full-load-only 워터마크가 "Automatic — gapless from the replication slot (recommended)", 초록 Ready 배지, 초록 체크 "Start point set"을 렌더링했습니다. 이제 기록된 슬롯도 요구합니다. (바로 옆에 이미 기록돼 있는 MySQL GTID-only 사후분석과 같은 버그 형태입니다.)
- **PostgreSQL 커넥터 실패를 CloudWatch에 남기지 않고 진단합니다.** 기존 로그 시그니처가 전부 MySQL/MSK 계열이어서, PostgreSQL 태스크 사망은 내용 없는 "<connector> entered FAILED state."만 냈고 운영자가 MSK Connect 로그 그룹을 직접 열어야 했습니다. PostgreSQL 시그니처 2개를 추가하고, FAILED뿐 아니라 **타임아웃**에도 워커 로그를 참조합니다 — MSK Connect는 태스크 수준 상태도, 마지막 태스크 예외도 노출하지 않으므로, 기동 시 유일한 태스크가 죽은 커넥터는 그렇지 않으면 예산이 소진될 때까지 CREATING에 머물고 원인은 도구 어디에도 보이지 않습니다.

### 변경

- **객체가 없을 때, 차단은 막다른 길 대신 원클릭 탈출구를 제공합니다.** "Re-snapshot every table instead"를 누르면 Debezium이 자기 슬롯을 만들고 선택된 테이블을 스냅샷한 뒤 그 슬롯에서 스트리밍합니다 — 스냅샷과 스트림 사이에 창이 없으므로 잃는 것이 없고, 타깃 적재는 멱등이므로 행을 다시 읽어도 안전합니다. 퍼블리케이션도 없으면 **커넥터의** DB 사용자가 캡처 대상 테이블만 담은 퍼블리케이션을 만듭니다. 도구 자신은 여전히 소스에 쓰지 않습니다. 비용은 소스 테이블을 다시 읽는 것입니다.

  "갭을 받아들이고 지금부터 스트리밍" 옵션은 **의도적으로 없습니다.** 창은 Full Load **시작**부터 열리므로 적재 전체와 모든 고민 시간을 포함하고, 도구는 몇 행이 몇 테이블에서 영향받는지 말해줄 수 없으며, 기본 검증 모드는 그 결과를 clean으로 인증합니다. 평가할 수 없는 동의는 동의가 아니라 그냥 클릭입니다.

PostgreSQL 소스에서 갭 없음은 적재 **전에** 내리는 결정입니다. "Full load + CDC"는 스냅샷 지점에 슬롯을 만들어 갭도 재읽기도 없습니다. Full-load-only 실행 뒤에는 그 선택지가 사라집니다 — 논리 복제 슬롯은 과거 위치에서 만들 수도, 되돌릴 수도 없습니다(PostgreSQL 16·18에서 실측: 함수에 LSN 인자가 없고, CREATE_REPLICATION_SLOT은 거부하며, slot_advance는 전진만 하고, START_REPLICATION은 조용히 clamp합니다) — 그래서 남은 갭 없는 경로는 재스냅샷입니다. MySQL은 모든 모드에서 영향이 없습니다. binlog는 소비자 없이도 이력을 보존하므로 프로비저닝이 필요 없습니다.

## v0.1.506

### 수정

- **PostgreSQL "Deploy CDC infrastructure" 로그에 MySQL 아티팩트가 중요한 것처럼 나오지 않습니다.** 업로드 단계가 모든 배포에서 번들된 네 개 아티팩트를 전부 올렸기 때문에, PostgreSQL 실행에서도 로그가 `cdc-plugins/debezium-mysql-plugin.zip: already up to date`와 `offset-seeder-lambda.zip`으로 시작했습니다. 둘 다 PostgreSQL cdc-stack이 참조할 수 없습니다(`DebeziumSourcePlugin`은 `IsMySqlSource` 조건이고, `DeploySeederFunction`은 `IsMySqlSource`를 AND로 묶습니다). 이제 단계가 엔진을 인식합니다 — PostgreSQL 배포는 PostgreSQL 소스 플러그인과 공용 DSQL 싱크를, MySQL 배포는 MySQL 소스 플러그인·싱크·오프셋 시더 Lambda를 올리고, 무엇을 올리지 않는지와 그 이유를 한 줄로 밝힙니다. 부수 효과로, 첫 PostgreSQL 배포는 쓸 수 없는 31.3 MiB MySQL 플러그인을, 첫 MySQL 배포는 21.2 MiB PostgreSQL 플러그인을 더 이상 전송하지 않습니다.
- **업로드 결과가 실제로 올린 아티팩트만 이름으로 돌려줍니다.** 건너뛴 객체의 키는 빈 값으로 반환되므로, cdc-stack 파라미터가 버킷에 없는 객체를 가리킬 수 없습니다. 이것이 PostgreSQL 스택에서 템플릿의 `Fn::Equals [LambdaSeederS3Key, ""]`를 참으로 유지시키며, 파라미터 패처는 엔진을 알 필요가 없습니다.

엔진은 배포가 곧 제출할 CloudFormation 파라미터(`EngineType`)에서 유도하며 호출자가 넘기지 않습니다. 그래서 업로드한 집합이 생성되는 스택과 어긋날 수 없습니다. 엔진을 알 수 없으면 전부 업로드하는 쪽으로 되돌아갑니다 — 잘못 추측했을 때의 실패 형태가 "파일 없는 플러그인"이기 때문입니다.

## v0.1.505

### 수정

- **Per-table migration status 테이블에 더 이상 카드 안쪽 가로 스크롤바가 생기지 않습니다.** Quasar가 모든 테이블 헤더와 셀에 `white-space: nowrap`을 지정하기 때문에, 11개 컬럼의 여러 단어 헤더("Source rows (est.)")와 긴 `schema.table` 이름이 테이블을 카드보다 넓게 고정시켜 내부 영역이 스크롤되기 시작했습니다. 이제 헤더와 테이블 이름 컬럼은 줄바꿈될 수 있습니다. 두 가지가 모두 필요했습니다 — 헤더 줄바꿈을 허용하면 폭의 대부분을 되찾지만, `nowrap`이 살아 있는 동안 이름 컬럼의 `word-break`는 아무 일도 하지 않습니다(줄바꿈이 금지된 곳에서는 break 지점을 쓸 수 없습니다). 그 한 가지를 빼먹으면 이름 컬럼이 전체 폭에 고정된 채 시험한 모든 폭에서 스크롤바가 남았습니다. 숫자 컬럼은 `nowrap`을 유지합니다. 천 단위 구분 숫자는 애초에 break 지점이 없고, 쪼개지면 읽기 나쁩니다. 앱이 실제로 렌더링하는 columns·rows·셀 slot으로 실제 브라우저에서 측정했습니다: 1100px 카드는 가로 오버플로 59px → 0, 1000px는 159px → 0, 850px는 309px → 0이며, 어느 폭에서도 잘리는 셀은 없습니다. 약 820px 아래에서는 숫자 컬럼이 줄바꿈으로 줄일 수 없는 하한에 닿는데, 그 지점에서는 데이터를 숨기는 대신 스크롤바를 두는 편이 낫습니다.

## v0.1.504

### 수정

- **Fargate 배포에서 PostgreSQL CDC를 여전히 시작할 수 없었습니다 — 앱이 자기 IP를 잘못 읽었습니다.** v0.1.503은 cdc-stack이 MSK 9098에서 허용해야 할 네트워크를 알아내려고, UDP 소켓을 링크로컬 주소로 `connect()`한 뒤 커널이 바인딩한 주소를 읽었습니다. `awsvpc` ECS 태스크에서 그것은 **틀린 인터페이스**입니다 — 태스크에는 ECS 메타데이터/자격증명 엔드포인트용 별도 링크로컬 인터페이스가 있고, 그 주소가 **거기서** on-link이기 때문에 오히려 그 인터페이스가 선택됩니다. 그래서 앱은 ENI 사설 IP가 아니라 `169.254.172.2`를 보고했습니다. "모르겠다"가 아니라 **형식만 맞는 틀린 답**을 돌려준 것입니다. 그 결과 오탐이 하나가 아니라 둘이었습니다: 배포 대화상자가 "이 앱의 네트워크 인터페이스를 vpc-…에서 찾을 수 없다"며 차단했는데 같은 대화상자의 Network 패널은 바로 그 VPC를 정확히 설명하고 있었고, Start CDC **역시** 거부했습니다 — 그래서 `DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR`을 설정해도 우회되지 않았습니다. 즉 Fargate에서는 PostgreSQL CDC를 시작할 수 있는 지원 구성이 **하나도** 없었습니다. 이제 앱은 ECS에서 실행 중이면 ECS 태스크 메타데이터 엔드포인트에 자기 ENI 주소를 물어보고, 더 중요하게는 **VPC 네트워크 인터페이스가 절대 가질 수 없는 주소**(링크로컬·루프백·멀티캐스트·예약)를 그대로 쓰지 않고 **거부**합니다. 모르는 답은 이제 정직하게 "모름"입니다. Start CDC는 추가로, 명시적으로 설정된 `DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR`을 자체 주소 검사보다 우선합니다 — 그 값을 설정한 운영자는 이 호스트의 네트워크를 이미 확인해 준 것이기 때문입니다.

### 변경

- **네트워크를 알아낼 수 없으면 배포를 차단하는 대신 경고하고, 어느 단계가 실패했는지 말합니다.** 서로 다른 네 가지 원인 — 자기 주소를 못 알아냄, `ec2:DescribeNetworkInterfaces` 거부/스로틀, 입력한 VPC에 그 주소를 가진 인터페이스가 없음, 주소가 VPC CIDR 블록 밖 — 이 모두 **동일한 한 문구**로 표시됐고, 그 유일한 조치 안내("이 앱이 실행되는 VPC에 CDC 인프라를 배포하세요")는 이미 그 VPC 안에 있는 앱에는 순환 논리였습니다. 이제 각 원인이 자기만의 문구와 자기만의 해결책을 갖고, 배포는 더 이상 막히지 않습니다: cdc-stack의 9098 ingress는 기본값이 빈 CIDR 규칙이므로, 그 없이 배포한 뒤 cdc-stack의 `ConnectorSecurityGroup`에 TCP 9098 인바운드 규칙을 직접 추가하는 것이 **동작하는 경로**입니다 — 반면 차단은 아무 경로도 남기지 않았습니다. 배포의 **템플릿 자체**가 MSK에 도달할 수 없다고 선언하는 경우는 계속 차단합니다. 보안 그룹 규칙으로는 없는 egress 규칙이나 없는 태스크 역할 정책을 만들 수 없기 때문입니다.
- **네트워크 확인 과정이 더 이상 침묵하지 않습니다.** `core/ec2_metadata.py`에는 로거가 아예 없었고 세 군데에서 원인을 조용히 삼켜서, 이 문제를 진단하려면 일회성 Fargate 태스크를 띄워야 했습니다. 이제 확인된 주소, 버려진 주소, 실패한 AWS 조회를 모두 로그로 남깁니다 — 포기하는 경우는 `WARNING`이라, 배포된 기본 `INFO` 레벨에서도 보입니다.

앱 코드만 변경: 기존 스택은 이미지(`ContainerImageUri`)만 갱신하면 되고, 전체 템플릿 갱신은 필요 없습니다.

## v0.1.503

### 수정

- **Fargate 배포에서는 PostgreSQL CDC를 아예 시작할 수 없었습니다.** PostgreSQL cdc-stack은 항상 `SeedMode=External`로 생성됩니다. 즉 MySQL이 쓰는 VPC 내 시더 Lambda가 아니라 **앱이 직접** MSK Serverless IAM 엔드포인트(9098)로 CDC Kafka 토픽을 만들고 시작 오프셋을 시드합니다. 그런데 Fargate 앱 스택은 그 두 조건 중 어느 것도 주지 않았습니다 — 태스크 보안 그룹이 egress 목록(443 + 5432)을 명시해 기본 allow-all을 덮으므로 9098이 출발지에서 막혔고, 태스크 역할에는 데이터 플레인 `kafka-cluster` 권한이 전혀 없었습니다. cdc-stack의 대응 ingress 규칙은 이미 있었지만 한 번도 무장되지 않았는데, 그 게이트인 `HostSubnetCidr`가 EC2 호스트 user-data에서만 설정되어 Fargate에서는 구조적으로 비어 있었기 때문입니다. 사용자가 보는 증상은 **MSK Serverless 클러스터가 이미 생성되어 과금이 시작된 뒤**의 `KafkaTimeoutError`였습니다. 이제 앱 스택이 `MskEgress` 규칙(전용 `MskEgressCidr` 파라미터 — `HttpsEgressCidr`를 재사용하지 않은 것은 의도적입니다: 그쪽은 NAT/PrivateLink 범위로 좁히라고 안내하는 값인데 MSK 부트스트랩은 CDC VPC 내부로 해석되므로)과 `cdc-external-seed` 태스크 역할 정책을 함께 배포하고, 앱은 자기 주소를 포함하는 **VPC CIDR 블록**을 cdc-stack의 허용 네트워크로 등록합니다 — 태스크의 서브넷이 아니라 VPC 블록인 이유는, 단일 태스크가 서브넷 **목록**에 배치되어 교체 시 다른 서브넷에 착륙할 수 있고 그러면 서브넷 범위 규칙이 조용히 낡기 때문입니다. **기존 Fargate 스택은 전체 템플릿 갱신**(`--template-file deploy/cloudformation.yaml`)**이 필요합니다** — 이미지만 바꾸는 `ContainerImageUri` 덮어쓰기로는 안 됩니다. 태스크 역할 권한은 코드로 대체할 수 없습니다. MySQL은 모든 배포에서 변경 없고, VPC 내 EC2 배포도 영향 없습니다.
- **시드할 수 없는 CDC 인프라 배포를 클러스터 비용을 치르기 전에 거부합니다.** 이전에는 MSK Serverless까지 포함해 cdc-stack 전체를 만든 뒤(5–20분, 과금) Start CDC에서 맨 `KafkaTimeoutError`로 실패했습니다. 이제 배포 대화상자가 지출 전에 배포의 능력과 스택이 허용할 네트워크를 확인해 해결 방법을 명시하며 Deploy를 비활성화하고, 클릭 시점에 다시 확인합니다(대화상자를 열 때 성공한 EC2 describe가 그 사이 스로틀될 수 있음) — 그래서 실패가 확정된 구성에서는 소스 시크릿 upsert조차 만들지 않습니다. 이쪽 절반은 순수 앱 코드라 **이미 배포된 스택에서도 즉시 동작합니다**: 템플릿 갱신 없이도 20분 뒤가 아니라 몇 초 안에 거부됩니다. Start CDC도 같이 거부합니다. 기존의 "Start PostgreSQL CDC from inside the VPC" 경고는 제거했습니다 — Fargate에서는 사실과 달랐고(태스크는 cdc-stack VPC 안에 있습니다. 단지 허용되지 않았고 IAM이 없었을 뿐), 올바르게 갖춰진 스택에서도 떴으며, 경고만 하고 확정된 실패로 진행했습니다. 엔진에는 fail-open 백스톱 하나만 남겼습니다 — 시드 시점에 **확실할 때만** 거부합니다(배포된 스택이 이 호스트가 속하지 않은 네트워크를 허용하는 경우). 이는 로컬 설정이 아무것도 말해주지 않는 **채택(adopt)된 스택**까지 커버합니다.
- **CDC `VpcId`를 소스 데이터베이스에서 유도하고, 불일치는 배포 전에 경고합니다.** VPC는 도구가 소스 보안 그룹을 읽을 때 쓰는 **바로 그** `DescribeDBInstances` 응답에서 나오므로 추가 API 호출도, 추가 IAM도 없습니다. **빈 칸일 때만** 채우고 — 운영자가 넣은 값은 절대 덮어쓰지 않습니다 — 조용히 대체하는 대신 출처를 함께 보여줍니다. 소스의 VPC가 아닌 값을 넣으면 이제 경고하고(차단은 아닙니다: 피어링·Transit Gateway·PrivateLink는 정당합니다) 무엇을 확인해야 하는지 알려줍니다 — MSK 배포 20분쯤 뒤에 드러나 정리할 스택만 남기는 대신에. 전 구간 best-effort입니다: 비RDS 호스트, 크로스 계정 엔드포인트, `rds:DescribeDBInstances` 권한 부재 시에는 추측하지 않고 빈 칸으로 두고 침묵합니다.

### 보안

- 새 태스크 역할 `kafka-cluster` 권한은 시드의 create/describe 권한보다 더 좁게 스코프했습니다: `ReadData`/`WriteData`는 `-debezium-source-offsets` 토픽 **하나**로 제한합니다. 시드가 읽고 쓰는 유일한 토픽이기 때문입니다. 더 넓은 `topic/<family>/*/*` 형태라면, ALB 앞단에서 상시 동작하는 이 역할이 계정 내 **모든** cdc-stack의 복제된 행 데이터 전체를 읽을 수 있었습니다. 컨슈머 그룹 액션은 전혀 부여하지 않습니다 — 시드는 `consumer.assign()`을 쓰고 어떤 그룹에도 참여하지 않습니다.

## v0.1.502

### 변경

- **PostgreSQL 소스에서 MySQL의 binlog/GTID 체크를 아예 표시하지 않습니다.** 모드 대칭 규칙(약한 모드에 있고 강한 모드에 없는 check id는 누락처럼 읽힘)을 만족시키려 SKIP 행으로 유지했고, v0.1.498에서 문구를 "Not applicable for this MODE"("CDC에서는 적용된다"로 읽힘)에서 "...for this source ENGINE"으로 바로잡았습니다. 그러나 대칭은 **한 엔진의 두 모드**에 관한 것이고, 이제 PostgreSQL의 **양쪽 모드 모두**에서 사라졌으므로 여전히 성립합니다. 남아 있던 것은 PostgreSQL 운영자 화면 위의 다른 엔진 요구사항 — 적용될 수 없는 세 줄이, 적용되는 아홉 줄 옆에 — 이었습니다. 보존 리스크의 PostgreSQL 대응물은 자체 체크(`SLOT_WAL_RETENTION`)이므로 잃는 것이 없습니다. MySQL은 변경 없습니다.

## v0.1.501

### 수정

- **`Accept quarantined rows & continue`가 1초 만에 되돌려져 진행할 길이 없었습니다.** Full Load 패널은 "complete — with an accepted gap"을, 표는 `Done · 3 dropped`를 보여주는데 사이드바는 Data Migration **Failed**이고 Validation은 잠겨 있었습니다. 수락은 실제로 적용됐고 — 그 뒤 **라이브 폴이 job 상태를 그 위에 다시 썼습니다.** job은 영구 FAILED이고(행은 실제로 버려졌으므로) 수락은 **세션**에 기록된 운영자 결정이라 job 상태로는 표현될 수 없습니다. 폴은 매 refresh마다 재무장하며 `mapped`를 무조건 썼으므로 결정이 약 1초 후 되돌려지고, `set_error`가 "Migration failed" 배너를 다시 기록하고, 이 단계를 읽는 Validation 게이트가 계속 닫혀 있었습니다. 막다른 길입니다 — 재실행하면 같은 행이 다시 격리되므로 탈출구는 Start over뿐이었습니다. 이제 폴이 쓰기 **전에** 수락을 반영하며, 불완전성이 **격리 전용**일 때로 게이트해 실제 재시도 가능한 실패는 낡은 플래그에 통과되지 않습니다. v0.1.350부터의 결함이라 배포된 모든 버전에 존재합니다.

## v0.1.500

0.1.499 감사에서 판정이 남아 있던 6건을 실제 PostgreSQL 16으로 재검증해 수정했습니다. 전부 뮤테이션 검증했습니다.

### 수정

- **공백 패딩된 `CHAR(n)` 키 때문에 멱등 재개가 테이블 전체를 다시 기록했습니다.** PostgreSQL은 `bpchar`를 **출력 시** 패딩하는데 MySQL `CHAR` 소스 값은 **트림된 채** 도착합니다(MySQL이 조회 시 뒤쪽 공백을 제거). 서버는 bpchar를 공백 무시로 비교하므로 자신의 `WHERE (code) IN (%s)`는 저장된 행을 **찾아냅니다** — 그런데 Python 쪽 집합 비교는 `'AB        '`와 `'AB'`를 보고 키가 없다고 결론지었습니다. 라이브 확인: verbatim 비교가 존재하는 두 키 중 **하나도** 매칭하지 못했습니다. 이제 SELECT가 스스로 보고하는 타입으로 정규화하므로 새 배선이 필요 없고, 뒤쪽 공백이 데이터인 text/varchar 키는 건드리지 않습니다.
- **psycopg의 클라이언트측 오류를 커넥션 단절처럼 재시도했습니다.** SQLSTATE 없는 분기가 psycopg 모듈에서 온 모든 것을 일시적으로 취급했는데, psycopg는 어댑트할 수 없는 값이나 렌더할 수 없는 문장에 대해 SQLSTATE 없는 `ProgrammingError`/`DataError`를 냅니다. 도구 버그가 아니라 **실제 소스 데이터**로 도달 가능합니다: `0x00` 바이트를 담은 MySQL TEXT 컬럼이 `DataError("PostgreSQL text fields cannot contain NUL (0x00) bytes")`를 내므로, 배치가 재시도 예산을 백오프와 함께 모두 소진한 뒤 불투명한 메시지로 실패했습니다 — 즉시 실패하는 대신. **커넥션 수준** 오류로 좁혔고, 둘의 공통 기반인 `DatabaseError`는 **의도적으로 제외**했습니다(포함하면 바로 그 두 개가 다시 들어옵니다).
- **파티션 소스 테이블에 행 추정치가 아예 없었습니다.** 파티션 **부모**의 `pg_class.reltuples`는 0/-1입니다(행은 파티션에 있음) — 그리고 마이그레이션이 선택하는 것이 바로 그 부모이므로, 가장 클 가능성이 높은 테이블이 수 시간 동안 진행률 분모도 ETA도 없이 돌았습니다. 이제 `pg_partition_tree`로 **리프**를 합산하며, 여전히 카탈로그만 읽습니다. `COALESCE`가 아니라 `FILTER`를 쓰므로 분석된 리프가 없으면 확신 있는 잘못된 0으로 무너지지 않고 unknown으로 남습니다.
- **"Indexes not created"가 제약 상실을 두고 운영자를 안심시켰습니다.** `CREATE INDEX` 실패는 의도적으로 테이블 실패가 아닙니다(데이터는 완전) — 그러나 "데이터는 잃지 않았고 재실행이 필요 없다"는 데이터에 대해서는 참이고 **제약에 대해서는 거짓**입니다: UNIQUE 인덱스 실패는 소스가 금지하는 중복을 대상이 허용하게 된다는 뜻이고, COMPOSITE_KEY 테이블의 post-load 패스는 **그 인덱스만** 담을 수 있습니다. 유일성 정보를 (그것을 아는 유일한 곳인) DDL에서 운반해 안내를 분기하고, **컷오버 전에** 만들어야 한다고 경고합니다.
- **공유 스냅샷 앵커가 적재 중에 죽어 스냅샷까지 가져갈 수 있었습니다.** 샤딩된 PostgreSQL 읽기는 모든 샤드가 `SET TRANSACTION SNAPSHOT`할 수 있도록 커넥션 하나를 `idle in transaction`으로 고정합니다 — 그리고 풀이 제한적이므로 마지막 샤드는 그 id를 수 시간 뒤에 가져올 수 있습니다. idle 타임아웃이나 `idle_in_transaction_session_timeout`이 트랜잭션을 끝내면 이후 샤드는 **자기 스냅샷**을 읽고, 테이블은 어떤 단일 시점에 대해서도 일관되지 않으며 아무 말도 없습니다. 이제 부모가 이미 도는 루프에서 1분마다 앵커를 핑하고, 앵커를 잃으면 샤드를 갈라지게 두는 대신 중단합니다.
- **격리 안전 상한이 샤드 수만큼 곱해졌습니다.** `MAX_QUARANTINE_RECORDS`는 importer별로 적용되고 샤딩 테이블은 **프로세스마다** importer를 만들므로, K개 샤드가 안전망이 작동하기 전에 K × 1000행을 버릴 수 있었습니다. 공유 카운터는 IPC가 필요하므로 대신 하나의 예산을 테이블의 샤드들에 분배합니다.

## v0.1.499

Full Load 감사 — 읽기가 아니라 실제 PostgreSQL 16에서 실행해 확인했습니다. 데이터를 잃거나 오염시키거나 잘못 보고하는 결함 8건, 보고 결함 4건, 그리고 잘못된 데이터베이스 함정 1건. 모든 수정은 뮤테이션 검증했습니다 — 결함을 되돌려 새 테스트가 실패하는지 확인했습니다.

### 수정

- **소스 연결 끊김 재시도가 쓰지 않은 행을 건너뛰고도 성공으로 보고했습니다.** 재개 단위가 배치 **서수**였습니다: `index <= high-water`가 "이 PK 범위는 커밋됨"을 뜻하는 것은 배치 *i*가 같은 행을 가리킬 때뿐인데, 재시도는 **의도적으로 새 스냅샷**을 엽니다(죽은 스냅샷을 이어받으면 두 시점을 접합한다고 docstring이 설명하며, 멱등 적재가 이미 쓴 행을 건너뛰니 비용은 재읽기 I/O뿐이라고 약속합니다). 서수 스킵이 그 약속을 깼습니다 — 다시 쓰지 않고 **개수로** 건너뜁니다. 재현: 배치 0–2(ids 1–6) 커밋 후 애플리케이션이 id=1을 삭제하면 재읽기의 배치 3이 `[8, 9]`가 되어 **7번 행이 영구히 미적재**되고 `failures=0`/DONE으로 보고됩니다. `_iter_batches`가 페이로드 바이트 예산으로도 경계를 정하므로, **이미 적재된 행 하나의 크기만 바꾸는 UPDATE로도** 충분합니다 — 삽입·삭제 불필요. 이제 재읽기 전에 워터마크를 폐기하고, **공유 PostgreSQL 스냅샷을 재개방하는 샤드**만 예외로 유지합니다(그때는 행 순서가 실제로 안정적).
- **`Exclude column & reload`가 샤딩 테이블에서 아무 효과가 없었습니다.** 샤드 워커는 `migrate_table`을 거치지 않아 LOB 제외를 적용하지 않았습니다: 컬럼을 그대로 읽고 쓰므로 1 MiB 초과 값이 거부되고 **행 전체가 다시 격리**됩니다 — 행을 살리고 컬럼을 버리려는 의도의 정반대이고, 격리 상한을 넘으면 적재가 중단됩니다. 즉 샤딩될 만큼 큰 테이블에서만 복구 수단이 무력했습니다.
- **PostgreSQL DOMAIN이 충실한 읽기를 우회했습니다.** `format_type`이 도메인을 그 **이름**으로 보고하므로 text-cast 규칙(json/jsonb/interval)이 매칭되지 않았고, 그런데 PostgreSQL은 결과를 **기반 타입 OID**로 기술하므로 psycopg가 기반 로더를 적용해 바로 그 손실이 발생했습니다. 라이브 확인: jsonb 도메인은 JSON 리터럴 `null`을 SQL NULL로, interval 도메인은 `2 years 3 mons`를 `820 days`로 바꿨고, 조용히, 테이블은 DONE으로 보고됐습니다.
- **도구 자신의 리모델 권고가 데이터 경로에 구현돼 있지 않았습니다.** DSQL 미지원 PG 타입을 무엇으로 바꿀지 정확히 안내하고 로더가 적용된 DDL 타입까지 파싱하는데, `PostgresValueConverter`가 그것을 버려서 모든 값이 **소스 타입으로** 도착했습니다. 라이브 확인: `money`→numeric은 22P02 거부(psycopg가 `'$12.34'` 반환), `text[]`→jsonb는 22P02 거부, **`bit`→bytea는 `'10101010'`의 ASCII 바이트를 조용히 저장**(`0xAA`가 아니라). 이제 읽기가 적용된 타깃 타입을 따르고(텍스트 타깃은 정규 소스 텍스트, money는 numeric 캐스트, 배열은 `to_jsonb`), **bit→bytea 권고는 철회**했습니다 — 로더가 충실히 만들 수 없기 때문입니다.
- **PostgreSQL이 문제없이 저장하는 날짜/시간 값이 워커 전체를 죽일 수 있었습니다.** `infinity`, 9999년 초과, BC 날짜는 `datetime`으로 로드하려면 `psycopg.DataError`를 냅니다 — 그것도 **스트리밍 커서 밖으로** 나오므로 행 단위 격리가 아니라 워커가 죽고 테이블이 실패하며, 드라이버 메시지("timestamp too large (after year 10K)")는 컬럼을 지목하지 않습니다. 이제 이 컬럼들을 text로 읽습니다 — PostgreSQL 16에서 세 경우 모두 충실히 처리됐습니다.
- **identity 시퀀스 sync가 커넥션이 끊기면 자기 결과까지 버렸습니다.** 전체 테이블에 커넥션 하나를 재연결 없이 유지했고(post-load 패스 중 유일), 이 패스는 수 시간 걸릴 수 있는 적재의 **끝**에 돌아 짧은 수명의 DSQL IAM 토큰이 가장 죽어 있기 쉬운 시점입니다. 실제 백엔드 종료로 측정: 함수가 **raise**하고 6개 중 5개 테이블이 `nextval=1`/`max(id)=11`로 남고 이미 기록된 성공까지 폐기됐습니다. 이제 테이블마다 재연결하고 가진 결과를 유지합니다. 별개로 실패한 `SELECT MAX`를 무음 no-op으로 삼켰고(같은 로그가 "컷오버 후 첫 INSERT는 충돌할 수 없다"고 약속하는 동안 그 테이블은 로그에서 사라짐), `sql.Identifier(*name.split("."))`가 **모든** 점에서 분할해 이름에 점이 든 테이블은 존재하지 않는 관계를 가리켰습니다.
- **예외 하나가 Stop과 liveness를 운반하는 스레드를 죽였습니다.** Full Load 진행률 drain의 루프 본문이 무보호였고 `handle.update()`는 매 메시지마다 job store에 씁니다. 죽은 뒤에는 사용자 Stop이 워커에 도달하지 않고(`cancel_event`는 거기서만 설정됨) 정상 실행이 900초 stall 감시에 "응답 없는 커넥션" 명목으로 회수됐습니다 — `drain.join(timeout=5)`는 아무것도 감지하지 못한 채로.
- **보낸 행보다 적게 저장한 plain INSERT를 "skipped"로 셌습니다.** NONE 모드에는 `ON CONFLICT` 절이 없으니 충돌할 대상 자체가 없습니다: 부족분은 곧 잃은 행이고, 그것이 이 모드가 배제하려는 바로 그 사건입니다. 이제 배치를 명확히 실패시킵니다.
- **격리 행이 재개 시 사라지고, 실패한 샤드가 형제 샤드의 기록을 폐기했습니다.** `import_rows`가 매 호출마다 격리 싱크를 비워, 이미 커밋된 배치를 건너뛴 시도는 `quarantined=0`을 보고했습니다 — 테이블은 SUCCESS로 기록되고 어떤 PK도 에러 로그에 닿지 않고 Validation 게이트가 발동하지 않았습니다. 이제 재개된 시도에 기록을 이어받고 PK로 중복 제거합니다. 별개로 행 단위 증거 기록이 "모든 샤드 정상" 분기에 있어 한 샤드 실패가 다른 모든 샤드의 격리 기록과 인덱스 실패를 버렸습니다.
- **`Accept quarantined rows`가 범위 없는 sticky 플래그였습니다.** 3행 gap에 동의하면 이후 모든 실행의 gap을 크기·테이블 무관하게 자동 수락했습니다 — 수천 행을 버린 적재가 아무도 동의하지 않은 성공으로 완료되고 배너는 여전히 "그 gap을 수락했다"고 말했습니다. 이제 동의한 행 수를 기록하고 더 커진 gap은 재동의를 요구합니다.
- **미상 행 추정치를 더는 0으로 보고하지 않습니다.** PostgreSQL 14+는 ANALYZE되지 않은 테이블에 `reltuples = -1`을 보고하고 `autovacuum_analyze_threshold` 기본값이 50이라, 갓 적재된 테이블만이 아니라 **모든 PostgreSQL 소형 테이블**이 해당됩니다. 다이얼렉트는 의도적으로 `None`을 주는데 `or 0`이 그 구분을 버려 패널이 "5 / 0" — 소스보다 앞선 대상 — 으로 읽혔습니다.
- **격리 안내가 작동할 수 없는 복구책만 말했습니다.** 세 표면 모두 "소스 값을 고쳐라"였는데, 읽기 전용 소스에서는 불가능하고 값이 정당하게 1 MiB를 넘으면(흔한 원인) 원리적으로 불가능합니다. 이제 도구 자신의 답인 `Exclude column & reload`도 함께 말합니다. 샤딩 경로의 per-table 로그는 FAILURE의 원인인 격리를 언급하지 않은 맨 줄("12 rows newly loaded")이었고, 이제 단일 경로와 같은 문구를 공유합니다.
- **테이블 0개 평가는 빈 스키마에 점수를 주는 대신 경고합니다.** 마이그레이션할 테이블이 0개인 것은 거의 언제나 발견이 아니라 **잘못된 데이터베이스**입니다. PostgreSQL에서 가장 쉽게 발생하고(커넥션당 데이터베이스 하나, 게다가 Aurora는 항상 빈 `postgres`를 실제 DB 옆에 둡니다) 데이터베이스와 스키마 이름이 같을 때 최악입니다. 이제 DATABASE/스키마 혼동을 지목하고 서버의 다른 데이터베이스를 나열합니다.

### 내부

- 경계 메모리를 **실측**해 오래된 O(rows) 의혹을 반증했습니다: 보유 메모리가 4k/20k/40k행에서 평탄(~0.05 bytes/row, 10M행 추정 ~0.5 MB), 최대 추적 메모리는 행 수가 아니라 한 페이지 × prefetch 깊이를 따르며, `SKIP_EXISTING` 키셋은 배치마다 재생성됩니다. OCC 재시도·대기 타임아웃·락 순서도 점검해 건전함을 확인했습니다.
- 이번 릴리스에서 **제가 새로 쓴 단정 3개가 처음에 무의미(vacuous)했고** 뮤테이션 검증으로 잡았습니다: 모듈 전체 문자열 카운트가 파라미터 기본값까지 셌고, 함수 전체 검색이 인접 호출과 매칭됐고, `inspect.getsource` grep이 출력이 아니라 **설명 주석**과 매칭됐습니다. 세 경우 모두 실제 코드를 구동해 그 출력을 단정하는 테스트로 교체했습니다.

## v0.1.498

한 가지 형태를 공유하는 결함 5건입니다 — **한 번, 너무 일찍** 읽은 값을 이후에도 현재 값인 것처럼 계속 쓰는 패턴. 첫 건이 드러난 뒤 같은 패턴으로 훑어 4건을 더 찾았고, 다섯째는 v0.1.491에서 한쪽만 고치고 쌍둥이는 놓친 버그의 거울상입니다.

### 수정

- **Schema Conversion이 PostgreSQL 소스를 MySQL 방언으로 변환하고, 그대로 적용했습니다.** 화면이 소스 엔진을 페이지 빌더에서 한 번만 읽는데, `build_page`는 **연결 전인** 페이지 로드 시점에 모든 화면을 만들고 이후 그 빌더로 다시 들어오지 않습니다(사이드바는 반환된 content 콜러블만 재호출). 그래서 정상적인 첫 세션 흐름에서 PostgreSQL 사용자는 `Source (MySQL)` 패널, backtick `AUTO_INCREMENT` 소스 DDL, 자기 DB에 없는 키 메커니즘을 말하는 기본키 타일, 그리고 — 도구 밖으로 나가는 부분 — **Apply가 DSQL에 쓰는 MySQL 컨버터 대상 DDL**을 받았습니다. 브라우저 하드 리프레시만이 복구 수단이었고, 아무것도 그렇게 하라고 알려주지 않았습니다.
  - 실제 PostgreSQL 16으로 확인: PG 표현식 기본값이 문자열 리터럴로 재인용되어 `DEFAULT 'pending'::text`가 리터럴 15자 텍스트가 되고, `DEFAULT now()`가 `DEFAULT 'now()'`가 됩니다 — 이건 PostgreSQL이 **`CREATE TABLE` 시점 상수로 동결**하므로 컷오버 이후 모든 행이 마이그레이션 시각을 갖습니다. 둘 다 조용히 통과합니다: 에러도 경고도 없고, Validation도 잡지 못합니다(이관된 행을 비교하며 미래의 기본값은 보지 않음). PG 전용 경고 3종(배열/`inet` 미지원, 1 MiB 값 상한)도 함께 사라졌습니다.
  - 엔진과 컨버터를 렌더/액션 시점에 해석하고, 엔진이 실제로 바뀔 때만 컨버터를 재생성하며, 변환 메모도 컨버터로 키잉합니다 — 마지막 키가 없으면 라벨만 제자리를 찾고 Apply는 계속 MySQL 방언 DDL을 씁니다(알아채기 더 어려운 절반). 주입된 컨버터(테스트)는 여전히 우선하고 절대 재생성되지 않습니다. v0.1.491에서 이 버그 계열을 이미 고친 `query_playground`의 클릭 시점 해석과 같은 형태입니다 — 대상에 쓰지 **않는** 화면에서만 고쳐져 있었습니다.
- **AI DBA 일반 채팅이 패널을 처음 열었을 때의 사실로 답했습니다.** 패널이 scope 내내 streamer를 캐싱하므로 Connect 화면에서 열면 엔진 단어·현재 단계·마이그레이션 사실 요약·Bedrock 설정이 세션 끝까지 동결됩니다: PostgreSQL 마이그레이션에 MySQL 조언(binlog, `AUTO_INCREMENT`), 위 칩은 예컨대 `Validation`인데 "Current step: Connect"에 사실 없음, 모델을 바꿔도 이전 모델이 답변. grounding을 **전송 시점**에 해석하게 했습니다. `_refresh_model_line`은 이미 같은 이유로 열 때 모델을 다시 읽어 **표시**하고 있었고, 이제 **답변**도 같습니다.
- **Start over가 CDC 소스 시크릿 CMK를 조용히 버렸습니다.** 배포 설정이라 화면 빌드 시점에 state에 한 번 실립니다 — 그런데 `reset_in_place`는 (빌더가 잡은 클로저를 살리려고 의도적으로) **같은** 객체에 `__init__`을 다시 돌리므로, 값은 지워지고 다시 넣어줄 빌더는 없습니다. 이후 CDC 배포가 운영자의 CMK 대신 계정 기본 `aws/secretsmanager` 키로 시크릿을 만들고, UI 신호는 없습니다 — 시크릿의 암호화 키를 감사할 때까지 보이지 않습니다. 바로 옆 줄의 `cdc_deploy_role_arn`은 이미 보존되고 있었는데 쌍둥이는 빠져 있었습니다.
- **Start over 후 CDC가 활동 이벤트를 하나도 올리지 않았습니다.** dedupe 마커가 모듈 전역 dict에서 `id(migration_state)`로 키잉되어 있었고, "Start over가 migration state를 새로 만든다"는 전제를 달고 있었습니다 — 새로 만들지 않고 같은 객체를 제자리에서 재설정하므로 id가 바뀌지 않아 낡은 마커가 살아남았습니다. 그래서 새 CDC 실행이 "CDC streaming started"도, 스키마 드리프트도, DLQ 증가도 알리지 않았고, 어시스턴트도 활동 피드도 스트림이 시작됐는지·레코드가 dead-letter 되는지 알 수 없었습니다. 마커를 **state로** 옮겨 `__init__`이 알아서 지우게 했습니다(세션·스트림당 한 항목씩 새던 모듈 dict도 함께 제거).
- **Full-load-only 사전 점검이 PostgreSQL 소스에 다른 엔진의 체크를 나열했습니다.** Full Load 분기가 엔진 분기 없이 MySQL의 `BINLOG_ROW_FORMAT`/`BINLOG_RETENTION`/`GTID_MODE`를 붙여, PG 리포트가 MySQL 리포트와 완전히 동일했습니다. CDC 체크를 SKIP으로 남겨두는 목적은 CDC로 전환할 때 추가로 무엇이 필요한지 미리 보여주는 것인데 — 그래서 이건 *다른 엔진의* 요구사항을 미리 보여주고, 정작 운영자 자신의 여섯(`wal_level`, 복제 역할, 슬롯 여유, WAL 보존, writer, REPLICA IDENTITY)은 숨겼습니다(그 여섯은 CDC 모드에서만 생성됨). 이제 그 여섯이 미리 표시되고, MySQL 행은 "for this mode"가 아니라 **"Not applicable for this source engine"**이라고 말합니다("this mode"는 "CDC로 바꾸면 적용된다"로 읽히는데, PostgreSQL에는 어떤 모드에서도 binlog가 없습니다). CDC 모드의 문구도 함께 바로잡았습니다. v0.1.491의 D-1 수정의 거울상입니다 — 그때는 두 *모드*를 맞췄지만 엔진 적합성은 손대지 않았습니다.

또한 PostgreSQL 소스 **CDC** 사전 점검 게이트 리뷰에서 나온 10건 — 각 항목을 실제 PostgreSQL 16으로 재현한 뒤 수정했습니다:

- **카탈로그 하나를 못 읽으면 이후 모든 체크가 조용히 무력화되고, 리포트는 "진행 가능"이라고 말했습니다.** 프로브의 ~13개 문장이 한 커넥션, 즉 한 트랜잭션을 공유합니다: 실패를 rollback 없이 삼키면 트랜잭션이 abort 상태로 남아 **이후** 모든 문장이 `25P02`로 실패하며 역시 `None`이 됩니다. 반환 객체는 여전히 `PostgresCdcFacts`(None 아님)이므로 차단용 "readiness could not be verified" FAIL이 작동할 수 없고, 각 체크는 스스로 비차단 INFO로 내려갑니다. `pg_class` 권한을 회수한 상태로 측정: **수정 전 9개 중 3개, 수정 후 9개 중 9개**가 살아남았습니다. REPLICA IDENTITY가 `nothing`이라 올바르게 차단됐던 리포트가, 아무것도 검증되지 않은 채 진행 가능으로 뒤집혔습니다. 이제 각 문장을 격리하고, CDC 핵심 사실을 **하나도** 못 읽은 facts는 프로브가 아무것도 반환하지 않은 것과 동일하게 차단 FAIL로 보냅니다.
- **파티션 테이블이 게이트를 통과한 뒤 소스의 쓰기를 깨뜨렸습니다.** 마이그레이션은 파티션 부모를 선택하지만(자식은 인벤토리에서 제거됨), 부모에 대한 publication은 **리프로 확장**되고 PostgreSQL은 *리프의* identity를 강제·기록합니다. 라이브 확인: 부모가 `REPLICA IDENTITY FULL`이고 리프 하나가 `NOTHING`이면 부모를 통한 `UPDATE`가 여전히 실패하며 — 리프 이름을 대며 — 부모에 대한 `ALTER TABLE`은 전파되지 않습니다. 이제 파티션을 기준으로 등급을 매기고 문제 파티션을 지목합니다.
- **인덱스가 DROP된 `REPLICA IDENTITY USING INDEX`가 사용 가능으로 읽혔습니다.** PostgreSQL은 그 인덱스가 사라져도 `relreplident`를 되돌리지 않습니다: 테이블은 계속 `'i'`를 보고하면서 정확히 `NOTHING`처럼 동작하므로, publish된 순간부터 모든 `UPDATE`/`DELETE`가 거부됩니다. 이제 `pg_index.indisreplident`를 확인합니다. PK가 아닌 identity 인덱스는 새 WARN입니다 — before-image가 그 인덱스 컬럼만 담아 대상이 upsert할 키가 NULL로 도착합니다.
- **UNLOGGED 테이블이 publication 전체를 중단**시키며 raw 드라이버 에러를 냈습니다. 이제 테이블별로 검출하고 이름을 알려줍니다(`TABLE_REPLICABLE`).
- **소스 사용자가 publication을 CREATE할 수 있는지 아무도 확인하지 않았습니다.** DB의 CREATE 권한 + 대상 테이블 전부의 소유권이 필요하며, 둘 다 게이트가 이미 확인하는 REPLICATION 권한이 아닙니다. 그래서 올바르게 부여된 최소권한 사용자가 통과한 뒤, Full Load가 끝난 다음 CDC 1단계에서 실패했습니다(`PUBLICATION_PRIVILEGE`).
- **모르는 사실을 더는 초록색 확신으로 표시하지 않습니다.** `is_in_recovery`와 권한 플래그 2개가 `False`로 기본값을 가져, 읽기 실패한 소스가 *required* 체크에서 "Source accepts writes (pg_is_in_recovery=false)"를 냈습니다 — 슬롯 존재 가능성을 결정하는 단 하나의 사실에서 fail-open. 이제 3-상태입니다.
- **`max_replication_slots`/`max_wal_senders`가 0이면 차단합니다.** 설정된 0은 풀이 가득 찬 것과 다릅니다: 비울 것이 없으니 기존 WARN의 "미사용 슬롯을 드롭하라"가 작동할 수 없고, Full Load도 같은 슬롯으로 스냅샷을 잡으므로 실행 자체가 시작될 수 없습니다.
- **walsender 고갈 경고가 도구가 권장하는 구성에서 죽어 있었습니다.** `pg_monitor` 밖에서는 `pg_stat_activity`가 다른 백엔드의 `backend_type`을 가리므로 카운트가 0으로 돌아와 WARN이 절대 발생할 수 없었습니다. 이제 볼 수 없으면 unknown으로 보고합니다.
- **CDC-only 시작 시 publication과 슬롯이 이미 존재해야 한다고 경고합니다** — 생성은 Full Load가 하고, 커넥터는 `publication.autocreate.mode=disabled`로 동작합니다.
- **패널이 더는 측정값을 버리지 않습니다.** `remediation or detail`로 렌더해서 모든 FAIL/WARN 행이 관측값을 잃었고 — WAL 보존 행은 현재 값을 보여주지 않은 채 상한을 올리라고 했습니다. `SLOT_WAL_RETENTION`도 CDC-only 집합에서 빠져 있어 CDC 핸드오프 체크가 "Full load + CDC"로 표기됐습니다.

### 내부

- Schema Conversion 결함의 회귀 테스트는 **실제 화면을 만들어 렌더합니다**. 그 빌더에 대한 기존 참조 10개가 전부 `inspect.getsource` 문자열 단정이었고, 그래서 PostgreSQL 경로를 겨냥한 릴리스가 연달아 나가는 동안 그 경로가 도달 불가인 채로 CI는 green일 수 있었습니다 — 버그가 있는 줄도 올바른 헬퍼를 *언급*하긴 했고, 읽는 **시점**만 틀렸기 때문입니다.
- 사전 점검 스위트가 모드 대칭 규칙을 **엔진별로** 한 테스트에 고정하므로, 새 분기에서 이 계열 버그가 세 번째로 재발할 수 없습니다.
- 검증 중 테스트 버그 2건 발견·수정: dedupe 격리 줄이 키가 튜플인 dict에서 맨 job id를 pop해 아무것도 매칭하지 않았고, v0.1.491의 D-1 테스트가 어떤 check id는 Full Load에 *없어야* 한다고 단정해 두 줄 위에서 자기가 주장한 규칙과 모순됐습니다.
- PostgreSQL CDC 프로브와 그 프로덕션 호출자에 **테스트가 하나도 없었습니다** — 프로브를 `return None`으로 바꿔도 전체 스위트가 통과했고, `REPLICA_IDENTITY`·`SOURCE_IS_WRITER`를 비차단으로 바꿔도, 프로브에 넘기는 테이블명을 빼도 마찬가지였습니다. 모든 체크의 정확성이 아무도 검증하지 않는 fact에 얹혀 있었습니다. 셋 다 고정했고, 새 단정은 전부 뮤테이션 확인했습니다 — 결함을 되돌려 테스트가 실패하는지 검증했습니다.

## v0.1.497

0.1.496 리뷰가 7건을 제기했습니다. 6건이 실재해 여기서 고쳤고, 1건은 이 리포의 검증에는 해당하지 않는
방법론 경고였습니다. **항목 1은 제 잘못입니다 — 택일로 제시된 두 구제책을 둘 다 적용했습니다.**

### 수정

- **진짜로 초과하는 컬럼이 더는 "Ready"로 읽히지 않고, 두 엔진이 다시 일치합니다.** R-5가 "등급 하향
  **또는** CHECK 필터"를 택일로 제시했는데 0.1.495가 앞을, 0.1.496이 뒤를 택해 **둘 다** 적용됐습니다.
  오탐이 사라진 뒤에는 등급 하향이 얻는 것이 없고 오히려 해로웠습니다: 1,114,112바이트가 든 `bytea`가
  `AUTO` / **100 "Ready"**로 읽히는데 같은 컬럼의 MySQL `longblob`은 `MANUAL` / **57 "Moderate
  effort"** — 되돌릴 수 없는 유일한 DSQL 한계가 엔진에 따라 정반대로 평가됐습니다.
  - 되돌리는 대신 **타입이 선언하는 바로 나눠** 복원했습니다: `bytea`/`json`/`jsonb`는 **LOSS**(그 타입을
    고른 것이 큰 값을 담겠다는 의도이고, MySQL 집합의 모든 구성원도 의도적으로 큰 타입입니다), 길이 제한
    없는 `text`/`varchar`는 **RECOMMENDATION** 유지(PostgreSQL에서 평범한 짧은 문자열의 관용적 표기).
    양쪽을 먼저 측정했습니다 — 단순 되돌림은 평범한 `text` 컬럼 18개 테이블을 다시 테이블별 수작업으로
    만들었을 것이고, 그것이 0.1.495 하향의 이유였습니다. 이제 `bytea`는 양쪽 엔진 모두 57,
    평범한 `text` 18테이블은 100 "Ready"입니다.
- **0.1.496 CHECK 술어의 두 구멍 — 둘 다 진짜 위험을 가렸습니다.** 실제 PostgreSQL로 확인:
  - 파싱 트리 **어디서든** `EQ` 노드를 찾았으므로 `status = ANY (ARRAY['a','b']) OR body IS NOT NULL`이
    `status`를 제외하고(OR이라 다른 분기로 만족 가능), `NOT (other = ANY (...))`가 `other`를
    제외했습니다(부정이므로 그 외 전부 허용). 이제 **최상위 AND 연접**만 컬럼을 제한합니다.
  - **`NOT VALID`** CHECK을 제한으로 취급했습니다. 그 제약은 **이미 저장된 행을 검사하지 않으므로**,
    제약 추가 전에 쓰인 수 MB 값이 그대로 있고 Full Load는 바로 그 행을 읽습니다. 플래그를 캡처조차 하지
    않았는데, 이제 `CheckConstraintDef.not_valid`가 SQLAlchemy `dialect_options`에서 반영합니다.
- **엔진 배선 호출부에 테스트가 생기고, 남은 호출부들이 복원된 세션을 존중합니다.** 렌더러의
  `source_type` 인자를 지워도 **전체 스위트가 녹색**이었습니다(측정: 4009 통과) — 0.1.495 변경 로그가
  인용한 3개 변형은 모두 `_models.py`를 겨냥했고 이 두 번째 링크는 아니었으므로, 그 주장이 범위를
  과장했습니다. 또 `session_source_type`이 세션 기반 호출부 중 2곳에만 닿아 있었습니다 — 워터마크 패널,
  `_cdc_source_type`, Schema Conversion의 `_src_type`가 여전히 `source_config`를 직접 읽어 복원 힌트를
  무시했습니다. 마지막 것이 가장 컸습니다: 재개 시 PG 인벤토리를 MySQL 방언으로 변환하고 PK 피커에
  AUTO_INCREMENT를 되살렸습니다. 이제 어느 하나라도 원시 읽기로 회귀하면 테스트가 실패합니다.
- **Evaluation이 비-PK 시퀀스 컬럼을 보고합니다**(`NON_KEY_SEQUENCE`). Schema Conversion은 그 컬럼이
  identity도 default도 없이 대상에 도착한다고 경고하는데 Evaluation은 침묵했습니다 — 0.1.496이 **키
  컬럼**에 대해 닫은 것과 같은 모순이 한 컬럼 옆에 있었습니다. 조언이 아니라 LOSS로 등급했습니다: 키는
  Schema Conversion에서 선택지가 있지만 비-키 컬럼은 생성이 그냥 사라집니다.
- **집계 함수 하나가 더는 그 스키마의 모든 루틴 본문을 비우지 않습니다.** `pg_get_functiondef`는 집계·윈도
  루틴에 대해 `WrongObjectType`을 던지고 **그 오류가 트랜잭션을 중단**시킵니다 — 그래서 집계 하나가 같은
  연결의 **이후 모든** 객체 상세 조회를 함께 실패시키고, 각각에 "삭제됐거나 권한이 없을 수 있다"는 거짓
  사유를 붙였습니다. 라이브 확인: 집계를 먼저 물으면 옆의 정상 함수 본문이 `None`이 되고, 새 연결에서는
  정상 반환됩니다. 이제 조회를 `prokind IN ('f','p')`로 제한합니다. 리뷰는 집계에 대한 증상만 보고했지만,
  트랜잭션 중단의 파급이 더 넓었습니다.
- **스키마 수식된 인자 타입이 더는 오버로드를 교차 매칭하지 않습니다.** 마지막 점 조각 arm이 전체 이름에서
  계산돼, `app.f(b geo.point)`의 꼬리가 `point)`이고 그것이 `app.f(a geo.point)`의 끝과도 같았습니다.
  한 오버로드를 물으면 다른 것이 반환됐고, 0.1.495의 "시그니처를 주면 정확히 매칭된다"는 주장이 이 경우
  거짓이었습니다. 이제 양쪽 모두 시그니처를 떼고 비교합니다.
- **드리프트 JSON이 비교할 것이 없는데 `"drifted": false`라고 하지 않습니다.** `drifted`를 nullable로
  만들지 않고 `determinable` 형제 필드를 추가해서, `drifted`를 bool로 읽는 기존 소비자는 그대로 동작하고
  진실을 원하는 쪽은 읽을 필드가 생겼습니다. 이미 그것을 인코딩하는 `basis`에서 도출합니다.
- **매뉴얼의 `OVERSIZED_LOB` 등급이 3개 언어 모두 다시 정확합니다** — CHECK로 제한된 컬럼은 아예 표시되지
  않는다는 점까지 포함합니다.

### 해당하지 않음

- 리뷰는 `/tmp` 복사본에서 돌리는 mutation check가 무효라고 경고했습니다(pytest가 설치된 패키지를
  import하므로). 일반적으로 맞지만 여기서 일어난 일은 아닙니다: 이 검증들은 `src/` 파일을 **제자리에서**
  변형하고(editable 설치이므로 그 편집이 실행됩니다) 이후 백업에서 복원합니다. 결정적 증거는 변형이
  **실패했다**는 것입니다 — 반영되지 않은 변형은 통과합니다. 예상과 달리 **통과한** 두 건은 그냥 받아들이지
  않고 조사했고, 둘 다 검증 자체의 잘못이었습니다(하나는 무의미한 단정, 하나는 매칭되지 않은 문자열).

## v0.1.496

워크숍 Evaluation이 실제 PostgreSQL 스키마에서 찾아낸 부정확 2건입니다.

### 수정

- **CHECK로 리터럴 집합에 제한된 `text` 컬럼을 1 MiB 위험으로 보고하지 않습니다.**
  `products.status`, `orders.status`, `product_media.media_type` — 각각 CHECK로 3~5개의 짧은 값으로
  제한됨 — 이 모두 "no length limit … can exceed 1 MiB"로 보고됐습니다. 두 가지가 틀렸습니다: 진술 자체가
  거짓이고(그런 컬럼은 초과 값을 담을 수 없습니다), **진짜를 묻어버립니다** — 같은 테이블의 `content`
  (실제로 1,114,112바이트가 든 `bytea`)가 같은 등급으로 나열됐습니다.
  - **도구가 이미 답을 갖고 있었습니다.** 같은 리포트에서 그 CHECK 표현식을 읽고 **표시**합니다(드롭된
    CHECK 노트가 이름과 표현식을 인용). LOB 규칙만 타입을 봤습니다. 새 조회 없이 Evaluation·Schema
    Conversion·UI 제외 제안이 하나의 테이블 인식 술어를 공유하므로, CHECK로 제한된 컬럼은 **제외 후보로도
    제시되지 않습니다**(제외해도 얻는 것 없이 컬럼만 버립니다).
  - 패턴 매칭이 아니라 sqlglot으로 파싱합니다: PostgreSQL은 `IN (...)`을 `= ANY (ARRAY[…::text])`로
    바꿔 저장하므로 저장된 형태는 사용자가 쓴 것이 아닙니다. 컬럼을 단지 언급하는 CHECK
    (`notes <> ''`)는 아무것도 제한하지 않으며 올바르게 무시됩니다. `length(col) <= n` CHECK도 제한하지만
    **의도적으로 주장하지 않았습니다** — "충분히 작은가"는 1 MiB 상한에 대해 바이트 대 문자 판단이
    필요하므로, 그런 컬럼은 계속 보고됩니다(안전한 방향).
  - 이 건의 **심각도** 절반은 v0.1.495에서 이미 고쳤습니다(`RECOMMENDATION`으로 재조정 → `text`만 있는
    스키마의 준비도가 57이 아니라 100 "Ready"로 복귀). 이번에는 **거짓 진술 자체**를 고칩니다.
- **Evaluation이 "누가 PK를 생성하는지"를 말합니다 — 더 빠를 수 있다는 얘기만이 아니라.**
  키가 `AUTO_INCREMENT` / `GENERATED AS IDENTITY`인 소스에 대해 Evaluation은 그 키가
  "converts cleanly and **works as-is**"라고 하고 전부를 "optional, for throughput only"로 표현했습니다.
  **기본 변환에서는 대상 컬럼이 identity 없는 평범한 integer**이므로 애플리케이션이 매 INSERT에 값을
  공급해야 합니다 — 앱 코드 변경 사항이고, Schema Conversion은 그것을 말하는데("IMPORTANT: Aurora DSQL
  will NOT auto-generate this key") go/no-go 산출물은 말하지 않았습니다. 두 단계가 같은 키에 대해 서로
  다른 말을 했습니다.
  - **엔진 무관**: MySQL 규칙도 같은 문구였으므로 MySQL 마이그레이션도 똑같이 덜 알려졌습니다.
  - 여전히 실패가 아니라 **조언**으로 보정돼 있습니다 — 이것이 결함처럼 읽히지 않게 한 v0.1.151의 교정은
    유지됩니다. 처리량 절반은 명시적으로 선택사항이고, 추가된 것은 **운영자가 내려야 하는 결정**입니다.

### 검토했고 바꾸지 않은 것

- identity 컬럼이 `bigint`여야 한다는 DSQL 규칙은 실재하지만 **조건부이고 이미 처리됩니다**: 운영자가
  Server-generated (IDENTITY) 전략을 고를 때만 적용되고, 그때 컨버터가 `integer`를 `BIGINT`로 직접
  넓힙니다(실행으로 확인). 기본값(Keep)에서는 identity를 만들지 않으므로 `integer`가 맞습니다. 고칠 것이
  없고, 이제 권고 문구가 그 확장을 언급해 선택이 정보에 근거하게 합니다.
- identity CACHE 제약(1 또는 ≥65536)은 사용자가 위반할 경로가 없습니다: 컨버터가 항상 `CACHE 65536`을
  내보냅니다.

## v0.1.495

v0.1.491~493을 검증한 결과 접수 26건 중 20건 해결이 확인됐고, **수정 자체가 만든 결함 14건**이
나왔습니다. 전부 여기서 고쳤습니다. 둘은 출하된 동작의 자기 유발 회귀이고, 하나는 v0.1.493 변경을
정당화하려고 제가 쓴 논리가 **같은 변경의 다른 부분을 스스로 반박하는** 경우입니다.

### 수정

- **확장이 만든 스키마가 사용자 객체를 함께 데려가지 않습니다.** v0.1.493이 객체 단위 필터 위에
  "belt-and-braces"로 스키마 단위 제외를 넣었는데, 그것은 객체 단위보다 **엄격히 더 거칩니다**:
  스키마는 컨테이너이므로 PostGIS의 `tiger_data`나 pg_cron의 `cron`을 제외하면 사용자가 그 안에 넣은
  것까지 제외됩니다 — 그리고 실제로 넣습니다(TIGER 로더의 테이블이 거기 삽니다). 그 테이블이
  Evaluation에서 사라지고, Full Load 목록에 오르지도 못하고, Validation은 그것을 조용히 뺀 집합에 대해
  MATCH를 보고했으며, 어느 것도 설명되지 않았습니다. 제거했습니다. 객체 단위 `deptype='e'` 필터가
  이미 그 스키마에서 확장의 **자기** 객체만 비우고 사용자 것은 남깁니다.
  - 같은 커밋이 `classid` 필수의 근거로 **"누락은 과다 보고보다 엄격히 나쁘다"**를 들었습니다. 그
    논리가 이 레이어를 반박하며, 이제 `list_schemas`가 필터링하지 **않는지**를 테스트가 단정합니다.
- **PostgreSQL 루틴 본문이 더는 항상 비어 있지 않습니다.** 루틴 이름에 식별 인자를 넣으면서(오버로드
  구분용) 정의 조회가 깨졌습니다 — 여전히 `proname = :name`으로 매칭하는데 `order_count()`가
  `order_count`와 같을 수 없습니다. 모든 PG 함수·프로시저가 AI 객체 상세 도구에서 빈 본문을 돌려주고,
  **거짓 사유**(객체가 삭제됐거나 권한이 없다)를 함께 냈습니다. `.` 분해는 두 번째 이유로도 틀렸습니다:
  스키마 수식된 인자 타입(`app.f(a app.hstore)`)은 3조각입니다. 이제 이름이 도착할 수 있는 네 가지
  표현 전부에 매칭하므로, 시그니처로 지정한 오버로드는 자기 본문을 돌려줍니다.
- **AI 객체 상세 도구에서 자연 이름이 다시 동작합니다.** 같은 뿌리입니다: 전체 이름이나 마지막 점
  조각만 매칭했으므로 `order_count` — 운영자나 모델이 실제로 말하는 것 — 가 Evaluation이 방금 나열한
  객체에 대해 `not_found`를 돌려줬습니다. 시그니처를 지정하면 여전히 정확히 매칭되므로 한 오버로드가
  다른 것으로 해석되는 일은 없습니다.
- **검증 재검사가 더는 stall로 회수되지 않습니다.** v0.1.491의 liveness 수정이 체크섬 헬퍼는 덮었지만
  이 형제 경로는 아니었습니다: 재검사가 `on_page`를 넘기지 않아 Validator의 page 훅이 무력해지고
  워치독이 900초에 작업을 실패시켰습니다 — 읽기 전용 비교를 **Full Load 문구**("the load appears to
  have stalled")로 보고하면서, 비교 자체는 완료됐습니다. 큰 불일치 테이블 하나를 재검사하는 것이 바로
  그 버튼의 용도입니다. **엔진 무관: MySQL 소스도 영향받았습니다.**
- **PK가 아닌 `GENERATED AS IDENTITY` 컬럼이 더는 값 생성을 조용히 잃지 않습니다.** v0.1.492 수정이
  `nextval(` 기본값을 키로 삼았지만 PG identity 컬럼은 **`pg_attrdef` 기본값이 아예 없습니다** — 그래서
  구식 `serial` 철자만 덮이고 PG10+ **권장** 철자는 그대로 침묵했습니다. 이제 `attidentity`를 키 컬럼만이
  아니라 모든 컬럼에 대해 기록합니다(새 `ColumnDef.identity`).
- **`OVERSIZED_LOB`이 테이블별 수작업이 아니라 권고입니다.** `text`를 PG 집합에 넣자 규칙이 거의 모든
  실제 스키마에서 발화했습니다 — `text`가 PostgreSQL의 관용적 문자열 타입이기 때문입니다. 어떤 값이
  1 MiB에 근접한다는 증거 없이, 컬럼에 길이 제한이 없다는 사실만으로 평범한 스키마가 "Moderate effort"로
  읽혔습니다. 형제 규칙과 같은 `RECOMMENDATION`으로 재조정했습니다. 이는 v0.1.493이 확장 객체에 대해
  고친 바로 그 "쓸 수 없는 신호"를 한 릴리스 뒤에 다른 곳에서 재현한 것입니다.
- **붙여넣기용 `ALTER TABLE … ADD CONSTRAINT … CHECK`가 식별자를 인용합니다.** 그것이 드롭된 CHECK를
  되살리는 유일한 도구 내 경로이므로, 대소문자·공백이 섞인 이름에서는 **구제책 자체가 구문 오류**였습니다 —
  옆의 `CREATE TABLE`은 올바르게 인용하는데도요.
- **Schema Conversion PK 피커가 소스의 언어로 말합니다.** v0.1.491이 컨버터 경고와 Evaluation은 고쳤지만
  실제로 결정이 이뤄지는 피커는 아니었습니다: PG 운영자에게 AUTO_INCREMENT를 안내하고, "대안 없음" 힌트도
  MySQL 용어로 부재를 설명했습니다.
- **드리프트 상세 문구가 엔진에 맞습니다.** 요약 줄은 v0.1.491에서 엔진 중립으로 고쳤지만, PG 운영자가
  사인오프 리포트에서 읽는 상세는 아니어서 그 DB에 없는 두 좌표로 판정을 설명했습니다. 이제 WAL LSN으로
  드리프트를 **의도적으로** 계산하지 않는 이유를 말합니다.
- **초대형 LOB 프리틱이 제안과 어긋날 수 없습니다.** 역방향 맵이 PG 타입 지식의 두 번째 수작업 사본이고
  이미 `bpchar`·맨 `varchar`가 빠져 있었으며 길이 수정자를 잘라냈습니다 — 그래서 bounded
  `character varying(50)`이 `text` 버킷에 들어가, 확인하면 전 행에서 그 컬럼을 NULL로 만드는 대화 상자에서
  프리틱될 수 있었습니다. 이제 양쪽 모두 `is_pg_oversized_lob_type` 하나로 게이팅됩니다.
- **복원된 세션이 엔진을 유지합니다.** 새 PG 인식 호출부들이 `source_config`만 읽었는데, 좌표 없는
  스냅샷은 그것을 `None`으로 남깁니다 — 그래서 복원 직후 적재 전 LOB 패널이 text/bytea가 가득한 스키마에
  "초대형 LOB 컬럼 없음"이라고 주장하고, 프리틱이 비고, 워터마크 패널이 MySQL 행을 달았습니다. 이제
  `session_source_type` 헬퍼 하나가 복원 힌트를 참조합니다 — `ui/connect.py`가 이미 하던 대로.

### 추가

- **Aurora DSQL과 다른 소스 데이터베이스 콜레이션에 findings 1건**(`PG_DATABASE_COLLATION`).
  v0.1.491의 컬럼 단위 캡처는 `default`라는 이름의 콜레이션을 의도적으로 무시합니다 — 그것은 콜레이션이
  아니라 "이 DB의 기본값"입니다 — 그래서 **가장 흔한 경우**가 숨었습니다: 스톡 RDS/Aurora PostgreSQL에서는
  모든 text 컬럼이 `en_US.utf8`을 물려받는데 DSQL은 `C`로 돕니다. 라이브 클러스터 실측: DSQL은
  `datcollate = 'C'`라서 `'Bob' < 'alice'`가 TRUE이고 `ORDER BY`가 `A, B, a, b`를 내는데, 같은 쿼리가
  `en_US.utf8`에서는 FALSE와 `a, A, b, B`입니다. 행 수와 체크섬은 모두 일치하는 채로 정렬과 범위 조건이
  컷오버 후 바뀝니다. 과장하지 않도록 문구를 맞췄습니다: 동등성과 UNIQUE 강제는 바뀌지 않습니다.

### 테스트

- **격리 복구 버튼을 떠받치는 그 한 줄에 이제 진짜 테스트가 있습니다.** 유일한 가드가 `source_type`
  키워드가 **나타나는지**만 보는 AST 단정이었고(하드코딩된 `SourceType.MYSQL`도 통과), 게다가 회귀할 수
  있는 호출부와 다른 곳을 지켰습니다. 저는 그 헬퍼가 클로저라 행동 테스트가 불가능하다고 기록했지만,
  정직한 해법은 클로저이기를 멈추는 것이었습니다. 이제 모듈 수준
  `make_lob_candidates_for(inventory, session)` 팩토리이고 테스트가 출하 본문을 구동합니다. 배선이 회귀할
  수 있는 세 가지 방식 모두에서 실패합니다.
- 공유 PostgreSQL 테스트 더블에 `.first()`를 넣었습니다. 없으면 단일 값 카탈로그 프로브들이 자기
  best-effort `except`에 걸려 `None`을 돌려주므로, 프로브 테스트가 **엉뚱한 이유로** 통과했을 것입니다.

### 변경하지 않음 (보고되었으나 현재가 맞음)

- CDC 슬롯 상태 수정의 "이 런에 슬롯 없음" 분기가 실행 앱에서 도달 불가라는 지적 — 그 docstring이 이미
  방어적 전용이라고 명시하므로 고칠 것이 없습니다.
- `is_pg_oversized_lob_type`가 맨 `character`/`char`를 무제한으로 취급한다는 지적은 도달 불가입니다:
  PostgreSQL `format_type`은 수정자 없는 char를 항상 `character(1)`로 렌더합니다. 그 두 철자는 사문이라
  제거하고 이유를 기록했습니다.

## v0.1.494

### 보안

- **transitive 의존성 `anyio`를 4.14.2로 올려**, Dependabot이 배포 lockfile에 대해 제기한 권고 2건을
  닫았습니다:
  - `CVE-2026-63374` / `GHSA-82r6-8w77-94w6` — **critical** (CVSS 4.0 점수 9.3). `TLSStream`이
    호스트 이름을 IDNA 2003으로 인코딩해서, **국제화** 도메인으로의 연결이 가로채였을 때 그 이름의
    IDNA-2003 철자로 발급받은 인증서가 정상 검증될 수 있었습니다 — TLS 인증서 스푸핑.
  - `CVE-2026-64847` / `GHSA-5p39-cfhj-2xmp` — medium (6.8). anyio 프로세스 풀 워커가 배수되지 않는
    파이프에 `stderr`를 연결한 채 시작되므로, 워커가 `stderr`에 충분히 쓰면 파이프가 차서 기다리던
    호출이 멈춥니다.
- **이 프로젝트의 실질적 노출은 낮았고, 그래도 패치했습니다.** `anyio`는 NiceGUI/Starlette/uvicorn 웹
  스택과 `httpx` 아래로만 들어옵니다. 도구 자신의 아웃바운드 TLS는 botocore/urllib3로 AWS 엔드포인트에,
  pymysql/psycopg로 소스 DB에 가며 어느 쪽도 `anyio`의 `TLSStream`을 쓰지 않고, AWS·DB 엔드포인트는
  ASCII 호스트 이름으로 접속하며, anyio 프로세스 풀은 사용하지 않습니다. 다만 **배포되는 이미지 안의**
  라이브러리에 대한 critical 권고는 도달 가능성과 무관하게 패치를 내보낼 값이 있습니다.
- lockfile만 변경 — 1st-party 코드 변경 없음. 전체 테스트 통과, 4.14.2에서 UI를 부팅해 웹 스택에 영향이
  없음을 확인했습니다.

## v0.1.493

PostgreSQL 조회가 확장(extension)의 함수를 사용자 객체로 보고한다는 수정 요청을 검증했습니다. 확인됐고,
보고된 것보다 나쁩니다 — **확장의 테이블이 마이그레이션 대상이 되어 그 행들이 실제로 타깃에 적재되고
있었습니다.** 또한 노트가 제안한 트리거 수정안은 **무동작**이라 다른 방식으로 대체했습니다.

### 수정

- **설치된 확장 하나가 Evaluation 판정을 망치지 않습니다.** `_pg_collect_routines`가 스키마만으로
  필터링해서, 확장이 제공하는 모든 함수가 수집되고 `UNSUPPORTED / SIGNIFICANT`로 평가됐습니다 — 사용자가
  작성하지도, 재작성할 수도 없는 C 함수에 대해 "LANGUAGE SQL 함수로 재구현하라"고 안내한 것입니다.
  교과서적인 `CREATE EXTENSION pgcrypto;`(`SCHEMA` 절 없음 → 도구가 항상 훑는 `public`)를 **테이블 1개,
  사용자 함수 0개** 데이터베이스에서 라이브 측정: 객체 37개 / UNSUPPORTED 36건 / 준비도
  **2/100 "Significant effort"**. 확장만 없는 같은 스키마는 객체 1개 / UNSUPPORTED 0건 / **57/100**.
  - 경고도 없고, 하류에서 걸러낼 출처 정보도 없었습니다: `ObjectRef`에 그런 필드가 없고
    `pg_depend`/`pg_extension`/`deptype`가 패키지 **어디에도** 없었습니다.
  - 그 허수는 Evaluation에만 머물지 않습니다: 같은 `inventory.routines`가 Schema Conversion 객체 트리와
    "N개 저장 루틴은 아래 표시되지 않음" 알림, N개의 허수 변환 경고, 그리고 AI 브리핑으로 흘러갑니다 —
    거기서는 "반드시 존중하고 절대 반박하지 말 것"이라는 권위 있는 사실로 전달됩니다.
- **확장의 테이블·뷰가 더는 마이그레이션되지 않습니다.** 가장 파급이 큰 부분이고 노트에는 없습니다:
  `get_table_names`/`get_view_names`에 확장 필터가 없어 PostGIS의 `spatial_ref_sys`/`geometry_columns`,
  pg_partman의 `part_config` 같은 것들이 평범한 테이블로 도착했고, 기본 선택이 *전체* 테이블이므로
  Full Load가 **그 행들을 타깃에 썼고**, 본문이 C 함수를 호출하는 뷰가 Schema Apply로 넘어가 실패하고,
  Validation은 사용자가 만들지도 않은 객체를 비교했습니다. `_pg_apply_partitioning`이 파티션 자식을
  제거하는 것과 똑같은 방식으로 인리치 단계에서 제거합니다.
- **확장이 만든 스키마를 사용자 것으로 취급하지 않습니다.** `list_schemas`가 진짜 시스템 스키마만
  제외했으므로 PostGIS의 `topology`/`tiger`/`tiger_data`와 pg_cron의 `cron`이 사용자 스키마로 집계되고 그
  안의 모든 것이 마이그레이션으로 흘러들었습니다.
- **확장 소유 트리거·머티리얼라이즈드 뷰·외부 테이블이 허수 findings를 만들지 않습니다.**
  `NOT tgisinternal`로는 못 막습니다: 그것은 **시스템 생성** 제약 트리거만 표시하므로, 확장이 설치
  스크립트에서 만든 트리거는 사용자 것으로 읽힙니다.
- **오버로드 함수를 리포트에서 구분할 수 있습니다.** 이름이 `proname`만으로 만들어져 시그니처를
  버렸으므로 PostgreSQL 오버로드가 서로 구분할 수 없는 행이 됐고, findings가 객체 이름으로 묶이기 때문에
  중복 행마다 형제들의 우려가 다시 반복돼 오버로드 3개가 **9개** 표 행으로 렌더됐습니다. 이제 이름이
  식별 인자를 담습니다(`crypt(text, text)`). 추가 권한이 필요 없고, 무인자 루틴은 `sync_all()`로
  렌더됩니다.

### 추가

- **설치된 확장마다 findings 1건** (`PG_EXTENSION_UNSUPPORTED`, MANUAL/MEDIUM). 위의 필터링을 정직하게
  만드는 짝입니다: Aurora DSQL은 사용자 확장을 제공하지 않으므로 `crypt()`, `ST_Contains()`,
  `uuid_generate_v4()`를 호출하는 애플리케이션 SQL에는 실제 비호환이 있습니다. 이전에는 그 사실이
  기술적으로는 있었지만 쓸 수 없었고(76행), 그 행들만 없앴다면 **쓸 수 없는 신호를 아무 신호도 없는
  상태로** 바꿨을 것입니다. 이제 어떤 확장인지와 무엇을 해야 하는지를 확장당 한 줄로 말하고, 위험 문구가
  "확장의 객체는 이 마이그레이션에서 제외됐다"고 밝혀 아무도 그것을 찾아다니지 않게 합니다.

### 교정 (노트의 트리거 수정안은 아무 일도 하지 않습니다)

- 노트는 `classid`만 바꾸는 공유 `pg_depend` 조각 하나를 제안했습니다. **트리거에는 무동작입니다**:
  확장이 설치 스크립트에서 만든 트리거는 확장 멤버로 기록되지 **않습니다** — 목적에 맞게 만든 확장으로
  검증했고, 그 `pg_depend` 행은 `'a'`→자기 테이블과 `'n'`→자기 함수뿐입니다 — 그래서 `pg_trigger`를
  키로 한 판정은 항상 false입니다. 트리거의 **테이블**을 키로 해야 합니다. 트리거의 *함수*를 키로 하면
  반대 방향으로 틀립니다: contrib `moddatetime`을 호출하는 **진짜 사용자 트리거**가 리포트에서 조용히
  사라집니다. 그래서 공유 조각을 `(classid, oid 표현식)`으로 파라미터화했고, 트리거 쿼리가
  `pg_trigger`를 **언급하지 않는지** 테스트가 단정합니다 — 노트 버전을 적용하면 실패합니다.
- `classid`는 장식이 아니라 필수입니다: `pg_depend.objid`는 "임의의 OID 컬럼을 참조"하므로 객체는
  `(classid, objid)` **쌍**으로 식별되고 OID는 카탈로그 간에 유일하지 않습니다. 빼면 실제 사용자 객체를
  조용히 누락시킬 위험이 있습니다 — 이는 과다 보고보다 확실히 나쁩니다.
- 필터는 객체 단위이므로, 확장의 스키마에 **살고 있을 뿐인** 사용자 함수는 여전히 보고됩니다(라이브 확인).
  `deptype='e'`는 `pg_dump`가 긋는 것과 같은 선이어서, 도구의 "사용자 객체" 개념이 pg_dump와 일치합니다.

## v0.1.492

PostgreSQL 소스에서 1 MiB를 넘는 `text`/`bytea`가 세 관문 모두 침묵하고 격리 후 복구 버튼이 사라진다는
수정 요청을 검증했습니다. 전부 확인됐고, 같은 근본 원인의 사례 하나를 더 찾았습니다.
**노트 자신의 결론 하나는 거꾸로였고 여기서 교정했습니다.**

### 수정

- **PostgreSQL 마이그레이션이 격리 후 복구 버튼을 되찾았습니다.** "Exclude column & reload"의 후보 목록이
  `lob_exclusion_candidates(inventory)`를 `source_type` 없이 호출해 MySQL 기본값으로 떨어지고,
  `mediumtext`/`longblob`을 PostgreSQL 인벤토리의 `text`/`bytea`에 매칭했습니다 — 아무것도 맞지 않고,
  렌더러의 "후보 없음 → 죽은 버튼을 내지 않는다" early return이 모든 PostgreSQL 소스에서 도구 안의 유일한
  진행 경로를 숨겼습니다. 이 함수의 다른 두 호출부는 엔진을 넘기는데, 나중에 추가된 이 호출부만 받지
  않았습니다.
  - **잃은 것은 데이터가 아니라 복구 경로입니다.** 초과 값 자체는 어느 쪽이든 시끄럽게 보고됩니다(행 단위
    격리, 앰버 완전성 배너, Validation 부족분). PostgreSQL 사용자에게 없던 것은 **해결 수단**입니다: 적재
    후에는 사전 제외 패널이 잠기고 그 문구가 *Start over*를 가리키는데, 그것은 Evaluation과 Schema
    Conversion(직접/AI 편집한 DDL 포함), CDC 입력을 버립니다. 게다가 테이블별 배너는 "소스 값을 고쳐 다시
    적재하라"고 안내하는데, 읽기 전용 소스에서는 불가능합니다.
  - PostgreSQL이 MySQL보다 이 위험에 **더** 노출됩니다: `text`/`bytea`는 **기본이 무제한**이고, MySQL
    사용자는 `mediumtext`/`longblob`을 의도적으로 골라야 합니다.
  - 호출부에 대한 AST 단정으로 고정했습니다. 동작 테스트로는 닿을 수 없습니다 — 그 헬퍼는 화면 빌더 안의
    클로저이고, 이 버튼을 다루는 기존 테스트는 모두 그것을 람다로 주입합니다. 결함이 살아남은 이유가
    정확히 그것입니다(그중 하나는 이 결함이 악용하는 "빈 목록 → 버튼 없음" 분기를 고정해 두기까지 합니다).
- **Evaluation과 Schema Conversion이 PostgreSQL의 초대형 컬럼에 더는 침묵하지 않습니다.** 매뉴얼은 이
  처리의 신호로 Evaluation `OVERSIZED_LOB` 플래그를 명시하고 PostgreSQL을 직접 언급하는데, 규칙이 발동할
  수 없었습니다: PostgreSQL 규칙 셋에서 제외돼 있었고, 그냥 등록해도 무조건 0건입니다 — 규칙은 MySQL 타입
  **이름**을 매칭하는데 PostgreSQL 인벤토리는 `format_type` 철자를 담기 때문입니다. Schema Conversion도
  대응물을 억제했습니다 — 그 엔진 분기 튜플에서 `_pg_*` 짝이 없는 유일한 항목이 oversized-LOB였습니다.
  `PgOversizedLobRule`과 `_pg_oversized_lob_warning`을 추가하고, 둘 다 이제 `core.assessor`에 있는 하나의
  술어를 읽게 해서 Evaluation·Schema Conversion·UI 제외 제안이 위험 컬럼에 대해 어긋날 수 없게 했습니다.
  - 이것은 DSQL 한도 중 **다시 적재해도 되돌릴 수 없는** 유일한 것입니다 — 값이 들어가지 않습니다. 그래서
    go/no-go 단계의 침묵이 문제였습니다.
- **`json` / `jsonb`가 이제 포함되고, 무제한 `varchar`도 함께 포함됩니다.** 아래 참조: 이들을 제외했던
  근거가 틀렸습니다.
- **제외 대화 상자가 PostgreSQL 소스에서 올바른 컬럼을 미리 체크합니다.** 격리 사유는 DSQL *타입*을
  이야기하고 PostgreSQL→DSQL은 이 타입들에 대해 항등이므로, MySQL 맵(`mediumblob`→`bytea`)은 아무것도
  맞히지 못해 대화 상자가 아무것도 선택하지 않은 채 열렸습니다. MySQL 맵에 합치지 않고 PostgreSQL 맵을
  따로 두었습니다: MySQL에도 자체 `text` 타입이 있고, 오늘은 이 헬퍼에 닿을 수 없지만 합치면 그 배제가
  **정확성의 전제**가 되기 때문입니다. `jsonb` 사유가 `json` 항목에도 매칭되던 것도 고쳤습니다.
- **매뉴얼이 "capture 단계 제외는 Evaluation `OVERSIZED_LOB` 플래그가 구동한다"고 말하지 않습니다.**
  `column.exclude.list`를 추적하면 **어느 엔진에서도** 그런 의존이 없습니다: 제외는 같은 타입 집합을 읽는
  Data Migration / CDC 단계의 opt-in 카드입니다. 3개 언어 모두 고쳤습니다(`DsqlSinkTask` Javadoc에 같은
  문장이 있지만 의도적으로 남겼습니다 — 주석 하나 때문에 커넥터 소스를 고치면 `PLUGIN_VERSION` 범프와
  라이브 CDC 스택의 Delete + Deploy 사이클이 필요합니다).
- **복원되거나 새로고침된 PostgreSQL 세션이 "MySQL to Aurora DSQL" 제목의 리포트를 내보내지 않습니다.**
  노트의 근본 원인(호출부가 넘기지 않는 엔진 기본값)을 전수 스윕해 찾았습니다: `EvaluationResult`를
  재조립하는 4곳이 `source_type`을 떨어뜨려, Schema Conversion의 Generate를 누르거나 Refresh 버튼 둘 중
  하나를 누르거나 앱을 재시작해 세션을 복원하면 Step-1 산출물의 제목이 틀렸습니다. 제자리 재조립 3곳은 이제
  `dataclasses.replace`를 쓰므로, 다음에 필드가 추가돼도 같은 일이 반복될 수 없습니다.

### 교정 (노트의 결론이 거꾸로였습니다)

- **`json`/`jsonb`는 1 MiB 캡에서 면제되지 않습니다.** 노트는 코드가 이들을 제외한 것이 옳고 매뉴얼이 더
  느슨한 진술이라고 했고, 근거는 측정값이었습니다: 1,117,396자 text 값의 `pg_column_size`가 4400, 즉
  압축됐다는 것. 그 관측은 사실이지만 아무것도 결정하지 못합니다:
  - DSQL은 `json`/`jsonb` **뿐 아니라** `text`/`varchar`/`bpchar`도 자동 압축합니다. 따라서 압축은 구분
    기준이 되지 못합니다. 압축이 `json`을 빼는 근거라면 `text`도 똑같이 빼야 하고, 집합은 비어버립니다.
  - 문서는 1 MiB 한도를 `bytea`·`text`·`json`·`jsonb`에 두고, `json`/`jsonb`에 대해서는 그 한도가
    **압축된** 크기에 적용된다고 명시합니다 — 캡을 없앤 것이 아니라 옮긴 것입니다.
  - 이것은 v0.1.468이 한 릴리스를 들여 되돌린 바로 그 실수입니다: 압축 프로브는 문서화된 쿼터를 이기지
    못합니다. 노트대로 했다면 3개 언어 고객 문서를 느슨하게 만들었을 것입니다.
  즉 코드 주석이 틀렸고 매뉴얼이 맞았습니다. 집합은 이제 `{text, bytea, json, jsonb}` 더하기 무제한
  `character varying`(길이 인식이므로 `varchar(50)`은 건드리지 않음)이며, 교정된 근거를 그 옆에 적었습니다.

### 알면서 바꾸지 않은 것

- CDC 싱크의 쓰기 전 1 MiB 가드는 **raw** 바이트 길이를 재는데, `json`/`jsonb`와 `text`의 문서화된 캡은
  **압축된** 크기 기준입니다. 그 사이에 있는 잘 압축되는 문서는 DSQL이 받아줬을 텐데도 dead-letter됩니다.
  조용하지 않습니다(DLQ 깊이, Validation의 누락 수). 닫으려면 DSQL이 판정하게 해야 합니다 — 써 보고
  `54000`에 dead-letter — 이는 `PLUGIN_VERSION` 범프와 Delete + Deploy 인프라 사이클이 필요한 의도적인
  커넥터 설계 변경이므로, 여기에 접어넣지 않고 별도 결정으로 둡니다.

## v0.1.491

PostgreSQL 소스 경로 감사에서 17건이 보고되었습니다. 17건 모두를 코드에 대해 재검증한 뒤, 각 건을
독립 회의론자 3명이 공격했습니다(판독이 맞는가 / 실제로 재현되는가 / 제안된 수정이 옳은가).
**16건이 성립해 아래에서 수정되었고, 1건은 반증되어 현재 동작을 고정했습니다.** 감사 자체의 결론
3건은 틀렸으므로 그대로 구현하지 않고 여기서 교정했습니다.

### 수정

- **마이그레이션에서 제외한 컬럼이 Validation 리포트에서 빠지지 않습니다.** `run_validation`은 Validator가
  돌기 **전에** 제외 컬럼을 각 `TableDef`에서 지웁니다 — 대상에 데이터가 없는 컬럼은 모든 행에서 불일치할
  것이므로, 비교를 올바르게 만드는 것이 바로 이 제거입니다. 그런데 `checksum_excluded_columns`가 그
  **이미 잘려나간** 목록에서 계산되므로, 제외한 컬럼은 비교에도 "비교하지 않은 컬럼" 공시에도 나타나지
  않았습니다: 리포트는 대상에 그 컬럼의 데이터가 전혀 없다는 흔적 없이 `Data identical: yes (N/N tables
  matched)`라고만 출력했습니다. 이제 제외 정보가 완료된 리포트에 기록되고
  (`TableValidationResult.migration_excluded_columns`) 텍스트/JSON 리포트와 준비 상태 패널에 명시됩니다.
  - **엔진 무관 — MySQL도 동일하게 영향받았습니다.** `_apply_column_exclusions`에는 엔진 분기가 없습니다.
  - 판정은 의도적으로 건드리지 않습니다: 컬럼을 건너뛰는 것은 옳고, 침묵만이 틀렸습니다. 모든 모드에서
    보고하며, 사유와 조치가 FLOAT/JSON 케이스와 다르므로 "비교하지 않음"이 아니라 "대상에 데이터가 없음"으로
    표현합니다.
- **긴 CHECKSUM 검증이 정상인데도 회수되지 않습니다.** `_target_checksum`은 `on_page` liveness 훅을 받으면서도
  keyset 루프에 넘기지 않았고 `_source_checksum_for`에는 매개변수 자체가 없었습니다 — 그래서 단일 컬럼 PK
  테이블(대다수)에서는 스캔 내내 **어느 쪽도** 워치독을 두드리지 않았습니다. 그 구간이 바로 다른 문장이 전혀
  끼어들지 않는 런 최장 구간이며, `set_page_hook`이 막으려던 상황 그대로입니다.
  - 이 건의 자연스러운 테스트는 무의미합니다: 옆의 행 수 헬퍼들은 이미 훅을 넘기고 있어서
    "validate() 중에 훅이 울렸는가"는 결함이 그대로 있어도 통과합니다(수정을 되돌려 확인 — 그래도 통과).
    회귀 테스트는 두 체크섬 헬퍼를 직접 구동합니다.
- **Evaluation이 Schema Conversion은 경고하는 PostgreSQL 조건 3건에 더는 침묵하지 않습니다.** v1 규칙 셋이
  "MySQL 전용"이라며 제외했지만, 여기서 중요한 구분은 규칙이 MySQL **타입 문자열**을 읽는지 **구조적 필드**를
  읽는지입니다:
  - `numeric(40,10)`이 Evaluation에서 AUTO로 읽혔습니다 — Schema Conversion의 `clamp_pg_numeric`이 조용히
    깎을 것인데도. `_DECIMAL_BASES`에 이미 `numeric`이 있어 공유 규칙은 애초에 PostgreSQL에서도 맞았고,
    이제 그냥 등록합니다.
  - PostgreSQL **생성 컬럼**이 Evaluation에서 "호환"으로 읽혔습니다 — 컨버터는 그것이 일반 컬럼이 되어 첫
    쓰기부터 드리프트한다고 경고하는데도. 제외 목록 docstring에도 적혀 있지 않았습니다.
  - **serial / identity** 키는 Schema Conversion에서는 핫 파티션 권고를 받지만 Evaluation에서는 받지
    못했습니다.
  - 뒤의 두 건은 공유 MySQL 클래스가 아니라 PG 문구 규칙으로 넣었습니다 — 그 텍스트는 "MySQL generated
    columns", "AUTO_INCREMENT"라고 말하므로, 목록만 추가하는 수정은 PostgreSQL 사용자 앞에 MySQL 기능을
    내놓는 셈입니다.
- **PK가 아닌 `serial` / identity 컬럼이 시퀀스 기본값을 조용히 잃지 않습니다.** `pg_column_default_sql`은
  "PK 전략이 관리한다"는 전제로 모든 `nextval(...)`을 경고 없이 버렸습니다 — 그 전제는 키 컬럼에만 참입니다.
  PG 인리치가 `auto_increment_column`을 **PK에만** 세팅하기 때문입니다. 그 외 시퀀스 컬럼은 identity도 기본값도
  없이 대상에 도착했고 아무 말도 없었으므로, 그 컬럼을 생략한 첫 INSERT가 다음 번호가 아니라 NULL을 씁니다.
  `auto_increment_column`이 아니라 **PK 기준**으로 판정하므로, 인리치되지 않은 인벤토리가 자기 키 컬럼에 대해
  잘못된 문구의 경고를 내는 일은 없습니다.
- **CHECK 드롭 경고가 이제 표현식과 재추가 문장을 보여줍니다.** 기존 문구는 표현식이 "Evaluation에 나온다"고
  했지만 사실이 아니고(Evaluation은 제약 **이름**만 나열합니다), PostgreSQL 사용자에게 "MySQL CHECK 표현식"을
  이야기했습니다. 표현식은 처음부터 캡처돼 있었고(`CheckConstraintDef.expression`) 어디에도 표시되지 않았을
  뿐입니다. 이제 각 제약을 표현식과 함께 출력하고, 바로 실행할 수 있는
  `ALTER TABLE … ADD CONSTRAINT … CHECK (…) NOT VALID`를 덧붙입니다.
  - CHECK를 자동으로 다시 내보내는 것은 **의도적으로 하지 않았습니다**: DSQL은 CHECK를 지원하지만 소스
    표현식이 DSQL이 받지 않는 함수를 쓸 수 있고, 제약 이관은 (외래 키처럼) 자체 설계와 라이브 검증이 필요한
    적재 후 파이프라인입니다 — 문구 수정의 부수 효과로 낄 일이 아닙니다.
- **PostgreSQL CDC가 WAL 보관을 점검합니다 — MySQL binlog 보관 점검의 대응물입니다.** CDC는 Full Load 스냅샷
  시점에 만든 슬롯에서 재개하고, 유한한 `max_slot_wal_keep_size`는 소스가 그 WAL을 버려 슬롯을 무효화하도록
  허용합니다 — MySQL 점검이 잡으려는 것과 **같은** 조용한 Full Load→CDC 공백인데 전혀 점검되지 않았습니다.
  같은 보정으로 WARN만 합니다(`-1` = 무제한 = PASS, 미지 = INFO). 단위가 붙은 문자열을 내는 `SHOW`가 아니라
  `pg_settings`에서 읽습니다.
  - `BINLOG_RETENTION`도 PostgreSQL CDC 모드에 SKIP으로 되돌아옵니다: **약한** Full Load 리포트에는 SKIP으로
    있으면서 강한 쪽에는 없었습니다.
- **복제 슬롯 상태 패널이 스택 이름이 드리프트해도 사라지지 않습니다.** 모니터는 가변 스택 이름에서 슬롯 이름을
  재파생했지만, 다른 모든 PostgreSQL 경로(`dispatch_source_config`, `_drop_pg_source_replication`)는 기록된/배포된
  이름을 우선합니다 — 그 이유가 주석에 있습니다. 파생 이름에 스택 이름 해시가 들어가므로 attach/rename/restore
  후에는 존재하지 않는 슬롯을 읽게 되고, 살아 있는 정상 슬롯에 대해 WAL 압력 패널 전체가 조용히 사라졌습니다.
  이제 phase 프로브가 이미 수행하는 같은 describe에서 배포된 `PgSlotName`을 읽습니다.
- **Query Playground가 소스 엔진의 방언으로 파싱합니다.** MySQL 파서를 하드코딩하고 있었습니다. PostgreSQL
  마이그레이션에서 이는 표현 문제가 아닙니다: `"user_name" || '@' || domain`은 MySQL로 파싱하면
  `'user_name' OR '@' OR domain`, 즉 **다른 쿼리**가 되는데도 AUTO("검토 불필요")로 표시되고, Test 버튼은 그것을
  실제 대상에 실행합니다. PostgreSQL 전용 문법(`@>`, `::jsonb`)은 반대로 파싱에 실패해 `OTHER`로 떨어져
  테스트조차 불가능했습니다. MySQL 전용 리라이트(`ON DUPLICATE KEY UPDATE`, `JSON_UNQUOTE`)는 PostgreSQL
  소스에서 건너뛰고, 파싱 오류는 올바른 엔진 이름을 말합니다.
- **PostgreSQL 사전 점검 4건이 올바른 그룹에 들어갑니다.** `_PREREQ_CATEGORY_BY_CHECK`가 (당시) 18개 체크 id
  중 12개만 매핑하고 조회는 "Schema & Tables"로 fallback하므로, `wal_level`·복제 역할·슬롯 여유분·writer
  점검 — 모두 서버 설정/권한 — 이 테이블별 준비 상태로 분류되어 PostgreSQL CDC 런에서 "Source Configuration"이
  거의 비었습니다. 게이팅은 카테고리에 의존하지 않으므로 기능상 문제는 없었습니다. 이제 맵이 enum을 전수
  덮는지 테스트가 단정합니다 — 체크 5개가 조용히 빠진 경로가 그것입니다.
- **PK 전략 안내가 PostgreSQL 사용자에게 AUTO_INCREMENT를 이야기하지 않습니다.** 공유 DSQL 제약 단계는
  PostgreSQL 소스에서도 돌고(인리치가 serial/identity 키에 `auto_increment_column`을 세팅), 그래서 세 전략
  메시지 모두가 그 데이터베이스에 없는 MySQL 기능을 언급했습니다. MySQL 문자열은 바이트 단위로 동일하게
  유지됩니다 — 커밋된 변환 스냅샷이 고정하고 있습니다.
- **워터마크 패널이 추측하지 않고 아는 엔진을 신뢰합니다.** `bool(watermark.wal_lsn)`로 엔진을 추론했지만,
  PostgreSQL Full-Load-only의 LSN 읽기는 best-effort(권한 없으면 `None`)이므로 LSN이 비어 돌아온 PostgreSQL
  런은 MySQL binlog/GTID/server-UUID 행을 렌더하고 binlog가 아예 없는 소스에 대해 "unavailable binlog
  coordinate"를 보고했습니다.
- **PostgreSQL 컬럼의 비기본 COLLATE가 캡처되고 공시됩니다.** `_reflect_tables`가 `collation=None`을
  하드코딩하고(SQLAlchemy가 주지 않음) MySQL 인리처만 채우므로, PostgreSQL 소스에서는 collation 경고가 발동할
  수 없었습니다. 대소문자/악센트 무시 collation 컬럼이 DSQL 기본 collation 아래 놓여 `=`, `LIKE`,
  `ORDER BY`, UNIQUE 의미가 바뀌는데도 행 수와 체크섬은 모두 일치합니다. MySQL의 `_ci` 접미사와 달리
  PostgreSQL `collname`은 임의의 이름이어서 문자열만으로 민감도를 알 수 없으므로, 비기본 collation은 모두
  보고합니다.
- **텍스트 리포트가 비교할 것이 없는데 "Drifted: no"라고 하지 않습니다.** 비교 가능한 좌표가 없으면 `drifted`는
  `False`가 기본값이고, 리포트는 그것을 컷오버 전 쓰기 freeze가 유지됐는지 확인하는 단 한 줄에 무조건적인
  전체 통과로 출력했습니다 — 그리고 그것이 **모든** PostgreSQL 런의 상태입니다(공유 스냅샷을 지키기 위해 MySQL
  프로브를 의도적으로 건너뜁니다). 이제 UI가 이미 그러는 것과 똑같이 `basis`에서 판정 가능성을 도출하고,
  판정 불가 메시지는 엔진 중립입니다.
  - 감사가 제안한 수정 — WAL LSN을 읽어 전진을 드리프트로 본다 — 은 **구현하지 않았고**, 해서는 안 됩니다:
    유휴 PostgreSQL 소스는 스스로 LSN을 전진시키므로(autovacuum, checkpoint, `wal_level=logical` 기록) 아무도
    쓰지 않은 소스에 드리프트를 보고합니다. 기존 리포트를 정직하게 만드는 것이 올바른 수정이며, 진짜
    PostgreSQL 드리프트 신호는 정지 상태에서 안전한 좌표가 필요합니다.
- **적용된 대상 타입을 알 수 없을 때도 `timetz`가 오프셋 무관으로 유지됩니다.** `timetz` 분기가 `if applied:`
  안에 있어서, 적용 타입을 해석하지 못한 테이블은 양쪽 모두 raw `::text` 렌더로 떨어졌습니다. CDC 싱크는
  `timetz`를 UTC 정규화해 저장하고(Debezium `ZonedTime`) Full Load는 소스 오프셋을 보존하므로, CDC가 쓴 모든
  행이 false MISMATCH를 냈습니다 — 올바른 데이터에 대한 차단성 컷오버 판정입니다. 적용 타입은 여전히 우선하므로
  `timetz`에서 의도적으로 remap한 경우는 존중됩니다.
  - 감사가 말한 원인(재연결이 `target_type`을 비운다)은 틀렸고, 그렇지 않음을 확인했습니다: Validation이 읽는
    시점에 변환 상태 객체는 항상 존재하고, 세션 복원은 그것을 재수화합니다. 실제 경로는 DDL 절이 파싱되지 않는
    PK 전략입니다.

### 변경하지 않음 (보고되었으나 현재 동작이 맞음)

- **`jsonb`는 체크섬에 남습니다.** 감사는 `jsonb`를 `json`과 함께 제외하자고 했습니다. 그래서는 안 됩니다:
  PostgreSQL은 `jsonb`를 분해해 저장하고 읽을 때 `jsonb_out`으로 재직렬화하므로, 누가 그 행을 썼든 —
  CDC 싱크의 compact 형식 포함 — 양쪽이 같은 정규 텍스트를 냅니다. `json`은 바이트를 그대로 보관하며, 그래서
  엔진 간 바이트 동일 형식이 없습니다. 체크를 넓히면 고객이 실제로 쓰는 타입을 유일한 값 수준 검증에서
  빼는 셈입니다. 이 구분은 이미 테스트가 고정하고 있었고, 다시 "수정"되지 않도록 근거를 그 옆에 기록했습니다.

## v0.1.490

### 수정

- **CDC 철거가 더 새로운 배포의 소스 자격 증명을 삭제할 수 없습니다.** 철거는 스택을 30초마다 폴링하지만 UI는
  5초마다 재프로브하므로, 스택이 사라진 뒤 최대 ~30초간 UI가 이미 새 배포를 제공할 수 있고, 그 배포의
  `ensure_source_secret`이 **같은 결정론적 시크릿 이름**에 upsert합니다. 그러면 아직 돌고 있던 cleanup이
  **그 시크릿**을 삭제 예약(7일 복구창)하고, 배포는 성공하지만 몇 분 뒤 Start CDC에서 Debezium 소스가 자격
  증명을 읽지 못해 실패합니다 — 표면적으로는 일반적인 "&lt;connector&gt; entered FAILED state"이고 자기 치유도
  없습니다(Start 패스는 시크릿을 다시 upsert하지 않고 커넥터는 이름으로 읽습니다). 이제 cleanup은 **철거 시작
  이후에 쓰이지 않은** 시크릿만 삭제합니다.
  - **소유가 아니라 freshness입니다.** 여기서는 태그나 ARN으로 구분할 수 없습니다 — 경쟁하는 upsert가 **같은
    도구, 같은 스택 이름**에서 오므로 어떤 소유 표식이든 양쪽에서 일치합니다. "내가 철거를 시작한 뒤에 쓰였는가"만이
    둘을 구분합니다.
  - **안전하게 실패합니다.** 마지막 변경 시각을 읽을 수 없으면 시크릿을 그대로 두고 로그에 그 사실을 적습니다 —
    cleanup을 건너뛰면 운영자가 지울 수 있는 시크릿이 남을 뿐이지만, 잘못된 것을 지우면 **시작할 수 없고 이유도
    말해주지 않는** 파이프라인이 됩니다. 타임스탬프를 넘기지 않는 기존 호출자는 **추가 API 호출 없이** 기존
    동작을 유지합니다.
  - 구현 **전에** 이 가드가 조용히 fail-open할 수 없음을 확인했습니다: `secretsmanager:DescribeSecret`이
    라이브 TaskRole 두 개 모두에서 **allowed**입니다(us-east-1 `mysql-dsql-migrator`, ap-northeast-2
    `mysql-dsql-migrator-seoul`에 대한 `iam simulate-principal-policy`). 두 스택이 구버전 템플릿으로
    생성됐기 때문에 중요한 확인이었습니다.

## v0.1.489

### 수정

- **테이블 선택기가 "이미 실행 중인 삭제를 시작하라"고 하지 않습니다.** `cdc_infra_prep_state`가 **모든**
  비안정 스택 status를 `"ready"`로 접기 때문에, 철거 중인 스택이 CDC 인프라 절에 도달해 "delete the CDC
  infrastructure on the CDC step first"라는 **따를 수 없는** 안내가 표시됐고, 그러다 ~15–25분 뒤 아무 설명 없이
  풀렸습니다. 이 잠금의 전제도 성립하지 않습니다 — 잠금이 존재하는 이유는 스택이 각 테이블의 **불변 Kafka 토픽
  파티션 수를 소유**하기 때문이고, 없어지는 중인 스택은 아무것도 소유하지 않습니다. `DELETE_IN_PROGRESS`
  리터럴(및 진행 중인 delete 잡)로만 좁혔고, **"모든 철거"로 일반화하지 않았습니다**: Stop CDC는 MSK·토픽·그
  파티션 계획을 그대로 남기는 UPDATE이므로, 거기서 풀면 테이블을 추가한 뒤 영구히 1개 파티션으로 흐르게 됩니다 —
  이 잠금이 막으려는 바로 그 피해입니다.
- **오버사이즈 LOB 제외 패널이 사유 없이 얼어붙을 수 없습니다.** `lob_exclusion_lock`의 phase 튜플에
  `"unstable"`(모든 비안정 status의 phase)이 없어서 "잠기지 않음, 사유 없음"을 반환했는데, 패널 호출자가 이를
  선택 잠금과 OR로 묶기 때문에 카드는 여전히 잠긴 채 **아무 설명 없이** 렌더됐습니다. 인접 주석이 바로 그것을
  "일어나면 안 되는 일"로 적어 두었고, 같은 모듈의 형제 집합에는 이미 `"unstable"`이 있었습니다. 두 곳을
  고쳤습니다: 튜플이 오늘의 사례를 닫고, 호출 지점이 선택 잠금의 사유로 폴백해 **다음** 기여자가 이 부류를
  다시 열 수 없게 합니다.

## v0.1.488

### 추가

- **운영자가 중단한 실행이 종료 라인을 남깁니다.** `_finalize_run`이 취소된 실행에서 조용히 반환해서, 감사
  로그에 `run started`만 남고 그 외에는 아무것도 없었습니다 — 지난 두 릴리스가 비정상 종료에 대해 닫은 것과
  **같은 모양의 공백**인데, 하필 운영자는 무슨 일이 있었는지 알지만 6주 뒤 읽는 사람은 모르는 경우입니다.
  `run stopped`를 `WARNING`으로 남기고(깨진 것은 없고 적재된 테이블은 유지되지만, 부분 적재된 타깃은 누군가
  조치해야 하는 사실입니다) 몇 개 중 몇 개가 적재됐는지와 재실행이 나머지만 채운다는 점을 적습니다.
- **중단/취소 요청 자체도 기록합니다.** 두 중단 모두 협조적이라 클릭과 실행 종료 사이에 몇 분이 걸릴 수
  있습니다. 요청 라인이 없으면 운영자의 중단과 그 순간 우연히 실행을 끝낸 크래시를 구별할 수 없습니다.
  Full Load는 `stop requested`, Validation은 `cancel requested`를 남깁니다(건너뛴 테이블에 대해서는 판정이
  생성되지 않으며, 검증은 읽기 전용이라 타깃은 바뀌지 않았다는 점을 함께 적습니다). 둘 다 **클릭 핸들러**에
  있고, 0.5초마다 도는 폴링 헬퍼에는 없습니다.
- **stall watchdog이 정리한 잡을 감사합니다.** watchdog은 침묵 타임아웃 후 RUNNING 잡을 `FAILED`로 뒤집는데
  **이벤트를 하나도 남기지 않았습니다** — 응답 없는 소스/타깃 때문에 정리된 실행이 `run started`만 남기고,
  그것을 지켜본 운영자도 없습니다. `core`는 활동 로그를 import하면 안 되므로, reaper가 주입된 리스너로 각
  정리를 알리고 앱이 이를 `job stalled` 라인에 연결합니다(`SYSTEM` — watchdog은 검증 잡도 정리합니다).
  리스너가 예외를 던져도 정리 자체는 절대 깨지지 않습니다.
- **활동 로그 자신의 기록 설정 변경을 기록합니다.** `activity log level changed`,
  `activity log mirror changed` — 두 실행을 비교하는 사람이 조용한 쪽이 **그렇게 설정된 것**인지 그냥 한가했던
  것인지 구별할 수 있습니다. CloudWatch 미러를 **끄는** 것은 `WARNING`입니다(ECS에서 그 미러가 태스크 교체를
  넘어 기록을 살려 두는 수단입니다). 그리고 이 라인은 **핸들러 제거 전에** 방출됩니다 — 뒤에 기록하면 방금
  제거한 싱크가 유일하게 담지 못한 이벤트가 되어, CloudWatch 사본이 아무 설명 없이 끝나게 됩니다.

## v0.1.487

### 수정

- **테이블 루프 안에서의 실행 수준 중단도 종료 라인을 남깁니다.** v0.1.484는 루프 **이전** 구간만 감쌌고, 남은
  경우를 저는 "멀티프로세스 relay 경로"라고 설명했습니다 — 그 설명은 **추론이었고 틀렸습니다.** 실제 실패를
  추적해 보니 같은 프로세스, 한 프레임 더 안쪽이었습니다: `run_full_load` →
  `_migrate_tables_in_parallel` → `recreate` → `SchemaApplyError`. 교체 대상 테이블을 여전히 참조하는 타깃
  외래 키가 있을 때 루프 자신의 실행 수준 DROP+재생성 사전 패스에서 raise합니다. 이 raise는
  `_finalize_run`을 건너뛰므로 종료 라인이 하나도 기록되지 않았습니다 — 앞선 수정이 없애려던 바로 그
  "대롱대롱 매달린 `run started`"입니다. 이제 bracket이 루프까지 덮되, **아무것도 완료되지 않은 경우**로
  한정합니다. 테이블이 이미 적재됐다면 테이블별 `load table` 라인과 `_finalize_run`의 `run incomplete`가
  이미 이야기를 전하므로, 실행 수준 라인을 하나 더 남기는 것은 이 로그가 앞서 제거해 온 중복 보고입니다.
  - **추론이 아니라 실제 실패를 재현해 검증했습니다** — 라이브 Aurora MySQL 소스와 Aurora DSQL 타깃에
    차단 외래 키를 의도적으로 다시 만들어 재현했고, 라인이 나타나고 차단 제약 이름을 적고 행이 하나도
    기록되지 않았음을 밝히며 `FAILURE` 한 줄인 것을 확인했습니다.

## v0.1.486

### 수정

- **`DeletesApplied`가 소스 DELETE 하나를 2로 계수했습니다.** Debezium은 같은 삭제 행에 대해 `op=d` 엔벨로프와
  **톰스톤**을 **둘 다** 보내는데(`tombstones.on.delete` 기본 on), 싱크의 applied-ops 카운터가 "delete인가?"만
  보고 각각 증가시켰습니다. 라이브 실측(`ecommerce.order_items`): 소스에서 삽입 3 / 수정 1 / 삭제 1인데
  `InsertsApplied 3`, `UpdatesApplied 1`, `DeletesApplied 2`로 보고됐습니다. 이는 메트릭의 자체 정의
  ("적용한 delete 수")와 어긋납니다 — 톰스톤은 새로 적용하는 것이 없고(같은 키에 멱등한 DELETE, 행은 하나만
  삭제됨) — 소스 DML 수와의 비교도 깨져 **delete만 정확히 2배**로 보였습니다. 도구의 per-table migration
  status 표에도 2배 값이 그대로 표시됐습니다.
  - 이제 `ChangeEvent`가 톰스톤 플래그를 갖고(키만 있고 값이 null인 경로에서만 설정) `recordOps`가 이를
    건너뜁니다. **적용 경로는 그대로입니다** — 톰스톤을 적용에서 빼면 키 전용 케이스와 로그 압축 계약이
    깨지므로 이전과 똑같이 적용하고, 계수만 바꿨습니다. `recordOps`는 적용 **후에** 실행되므로 순서에 영향이
    없고, 톰스톤은 `source.ts_ms`가 없어 lag 게이트가 이미 건너뛰었으므로 `ReplicationLagMs`도 영향이
    없습니다.
  - `sourceTsMs == 0`을 프록시로 쓰는 방식은 배제했습니다 — 코드 주석이 밝히듯 `op=d` 엔벨로프도 `ts_ms`가
    없을 수 있어, 그 판정은 실제 delete를 조용히 누락시킵니다.
  - 커넥터 플러그인 `PLUGIN_VERSION`이 `v41`입니다. 싱크 ZIP 내용이 바뀌었으므로 운영 중인 cdc-stack이 이를
    반영하려면 **Delete + Deploy infrastructure**가 필요합니다 — Start CDC만으로는 플러그인이 재등록되지
    않습니다.

## v0.1.485

### 변경

- **로그 레벨을 올리면 이제 실제로 문제 해결에 도움이 됩니다.** Settings 탭의 레벨 스위치는 원래도
  **적용은 됐습니다** — 바꿀 것이 거의 없었을 뿐입니다. 하는 일이 예외를 넘긴 실패 이벤트에 stacktrace를
  붙이는 것뿐이었고, **61개 호출 지점 중 3곳**만 예외를 넘겼습니다. 그래서 참가자가 스키마 적용·CDC 배포·
  외래 키 패스에서 막혀 DEBUG로 바꿔도 로그가 **한 바이트도** 달라지지 않았습니다. 두 가지를 바꿨습니다:
  - **스위치가 데이터 경로 로거까지 올립니다.** "무엇이 옮겨지던 중 깨졌는지"에 답하는 트레이스는 **이미
    있었습니다** — keyset export 페이지마다, import 배치마다 DEBUG 한 줄로 테이블, 진행 중인 PK 범위,
    시도/삽입/건너뜀 행 수, conflict 모드, OCC 재시도 횟수를 기록합니다. 그런데 이것이 `dsql_migrator`
    패키지 로거에 붙어 있고, **시작 시점의** `DSQL_MIGRATOR_LOG_LEVEL`로만 설정할 수 있어서 워크숍
    참가자는 켤 수 없었습니다. 이제 스위치 하나가 둘 다 움직입니다. 이 줄들은 컨테이너 로그
    (stdout → ECS의 CloudWatch Logs)로 가고, 다운로드 가능한 활동 로그 파일은 감사 기록으로 유지됩니다.
  - **실패 지점 6곳이 예외를 전달합니다.** 그래서 실제로 실패가 발생하는 곳에서 DEBUG가 stacktrace를
    붙입니다: CDC 라이프사이클 래퍼(배포/시작/정지/철거 실패 — 운영자가 가장 막히기 쉬운 동작이고, 예외를
    손에 들고 있으면서 버렸습니다), identity 시퀀스 동기화 2곳, 외래 키 적용 실패 3곳.
  - 탭 설명도 DEBUG가 무엇을 켜고 그 줄이 어디로 가는지 적도록 바꿨습니다(이전: "DEBUG adds failure
    stacktraces to the activity log").

### 보안

- **자연 키 PK 값이 DEBUG 트레이스에 나타날 수 없습니다.** export/import 트레이스는 진행 중인 PK **범위**를
  적습니다. 이전에는 환경 변수 + 재시작으로만 도달할 수 있었기에 docstring이 자연 키 기본 키를 "운영자의
  위험"이라고 적어 뒀지만, 이제 Settings 스위치가 클릭 한 번으로 이를 켭니다 — 이메일이나 계좌번호 범위가
  클릭 한 번 거리에 놓이는 셈이었습니다. 이제 범위도 격리된 행의 기본 키와 **같은 숨김 규칙**을 씁니다:
  대체 키(정수/bool/UUID)는 표시, 그 외는 `<withheld>`.

## v0.1.484

### 추가

- **테이블 루프에 진입하기 전에 죽은 실행이 종료 감사 라인을 남깁니다.** 워터마크 캡처부터 CDC replication
  slot, view / 외래 키 pre-drop까지 전부 감싸서, 실패 시 `run failed`(`FAILURE`)를 기록합니다 — 이유를
  명시하고 **행이 하나도 기록되지 않았다**는 사실을 함께 적은 뒤 예외를 그대로 다시 올립니다. 한 세션에서
  라이브로 3회 재현됐습니다: DROP+재생성을 막은 타깃 외래 키, 그리고 `wal_level`이 `replica`여서 생성하지
  못한 PostgreSQL replication slot(2회). 각각 이름을 댈 수 있는 원인이 있었고 모든 청크가 `PENDING`으로
  남았는데, 활동 로그에는 `run started` 라인만 있고 종료 라인이 전혀 없었습니다. 이유는 `log_activity`가
  첫 줄로 줄이므로 드라이버 메시지가 행 값을 실어 올 수 없습니다(Property 7).
  - **범위 — 전체 공백은 아니므로 명시합니다:** 이것은 **인프로세스** pre-loop 구간을 덮습니다. 멀티프로세스
    테이블 워커에서 relay된 실패는 다른 경로이고 여전히 실행 수준 라인을 남기지 않습니다. 위 MySQL 외래 키
    사례가 그 경로로 잡에 전달됐습니다.

## v0.1.483

### 보안

- **격리된 행의 기본 키 값이 더 이상 로그에 남지 않습니다.** 로더가 모든 키 컬럼을 `!r`로 렌더링해서
  (`core/batched_import.py`) 자연 키 기본 키 — 이메일, 계좌번호, 주민번호 — 가 다운로드 가능한 에러 로그,
  활동 로그, 그리고 CloudWatch 미러에 **그대로** 기록됐습니다. 바로 다음 줄에서는 드라이버의 행 값 덤프를
  같은 레코드에 넣지 않으려고 조심하고 있는, 그 함수 안에서의 Property 7 위반이었습니다. 컬럼 **이름**은 항상
  유지하고(없으면 행을 특정할 수 없습니다), **값**은 대체 키(정수/bool/UUID)만 노출하며 나머지는
  `col=<withheld>`로 표시합니다. CDC 쪽이 dead-letter 레코드의 기본 키에 이미 적용하던 규칙입니다.
- **원시 드라이버 메시지가 행 값을 로그로 실어 올 수 없습니다.** 여러 호출 지점이 예외를 그대로 보간하는데
  (`detail=f"Apply failed: {exc}"`), psycopg의 `str(exc)`는 서버의 `DETAIL:` /
  `Failing row contains (...)` 줄 — 문제가 된 행의 컬럼 값 — 을 유지합니다. 이제 `log_activity`가 모든
  `detail`을 **첫 줄만** 남기고(실행 가능한 메시지가 있는 곳), 공백을 접어 한 이벤트가 한 줄로 유지되게 하고,
  길이를 제한합니다. 호출자마다가 아니라 **중앙에서** 강제하므로 새 호출 지점이 이를 되살릴 수 없습니다.
- **실패한 잡의 영속 저장 에러가 docstring이 줄곧 주장해 온 대로 redact됩니다.**
  `JobManager._mark_failed`가 `f"{type(exc).__name__}: {exc}"`를 저장한 뒤 레코드를 잡 스토어에
  영속화했기 때문에, 행 값 덤프를 포함한 원시 텍스트가 프로세스보다 오래 살아남았습니다. 이제 첫 줄만
  남깁니다.

### 추가

- **컷오버 승인 로그가 무엇을 승인했는지 — 참조 무결성 상태를 — 기록합니다.** 활동 로그만 읽어서는 Cut over
  화면이 존재하는 이유인 그 질문에 답할 수 없었습니다: 타깃이 외래 키가 강제된 상태로 라이브 전환됐는가?
  포기 클릭은 **아무것도 기록하지 않았고**, 승인 라인은 외래 키를 언급하지 않았으며, 적용 라인의 **부재**는
  네 가지 상황(스키마에 외래 키가 없음 / 적용됨 / 실행 안 함 / 포기함)과 구별되지 않았습니다. 이제
  "cut over acknowledged"가 그 넷 중 어느 것인지(적용/미적용 수치, orphan으로 건너뛴 수와 실패 수 포함)와
  identity 시퀀스 전진 여부를 함께 적습니다. "외래 키 없이 컷오버" 선택은 별도의 `WARNING` 라인입니다 —
  그 화면에서 **나중에 재구성할 수 없는 유일한 결정**입니다.
- **Start CDC가 resume point를 기록합니다.** 감사 detail이 스택 이름 하나뿐이어서, 다운로드한 로그로는 CDC가
  시작됐다는 사실만 알 수 있고 **어디서부터인지**는 알 수 없었습니다 — 커넥터 자신의 오프셋은 소비되고 deploy
  로그는 액션별 임시 기록입니다. 이제 Full Load 워터마크 라인과 **같은 우선순위**로 좌표를 적습니다
  (GTID → `binlog file:pos` → WAL LSN). 같은 로그의 두 라인이 두 가지로 표기되는 일이 없어집니다. 시작 모드,
  강제 초기 스냅샷, 복제에서 제외된 컬럼 수도 함께 적습니다. 워터마크가 없으면 그 사실을 **명시**합니다 —
  소스의 **현재 위치**에서 시작하므로 그 이전에 쓰인 변경은 복제되지 않는다고. 좌표의 부재는 그것을 암시할 뿐,
  독자가 알아채야 하는 경우이기 때문입니다.
- **객체별 "Apply to target" 버튼이 무엇을 적용했는지 기록합니다.** 대량 경로는 모든 객체를 기록했는데 이
  버튼은 `run_schema_apply`에 결과 콜백을 전달하지 않았습니다 — 그런데 이 경로가 **편집된 객체를 강제
  REPLACE**해서 테이블을 drop 후 재생성하는 경로입니다. 가장 파괴적인 단일 객체 동작이 기록을 남기지 않는
  유일한 동작이었습니다. 이제 두 경로가 하나의 로거를 공유하므로 어느 버튼을 썼든 같은 라인이 남습니다.
- **`ActivityStatus.WARNING`** — 기존 네 개 상태에 없던 보정된 중간값입니다. 실패한 건 없지만 일상적이지도
  않은 이벤트(불변식 포기, 운영자 중단, 로그 싱크 끄기)를 위한 것입니다. `INFO`는 독자가 찾아야 할 바로 그
  라인을 묻어 버리고, `FAILURE`는 무언가 깨졌다고 주장합니다. `logging.WARNING`으로 매핑됩니다.

### 변경

- **활동 로그 탭이 DEBUG와 INFO만 제공합니다.** 실패가 아닌 모든 감사 이벤트가 `INFO`이므로 `WARNING`이나
  `ERROR`를 고르는 것은 노이즈를 걸러내는 게 아니라 **감사 추적을 버리는 것**뿐이었습니다. 그 탭에서 운영자가
  원할 일이 아닙니다.
- **컷오버의 외래 키 패스가 컷오버 이벤트로 기록됩니다.** 공유 감사 라인이 실행 위치로 파라미터화됩니다.
  컷오버에서는 `validation` 카테고리, `apply foreign keys (cut-over)` 액션명으로 남고 detail에도 명시합니다.
  CDC 마이그레이션에서 이 패스는 **컷오버에서만** 돌기 때문에(적재 후 패스는 no-op), 표시 없이 `full_load`로
  기록하면 repoint 직전의 가장 중요한 사실이 적재 중에 일어난 일처럼 읽혔습니다 — 같은 화면의 identity 시퀀스
  동기화는 이미 `validation`에 `(cut-over)`로 남기고 있었는데도요. 패스당 라인은 여전히 정확히 하나이고,
  카테고리와 라벨만 달라집니다.

## v0.1.482

### 수정

- **Start over가 방금 기록한 다중 스택 CDC 철거 큐를 지워 버려서, 여러 스택을 철거해도 첫 번째가 끝나면
  과금이 멈췄다고 알렸습니다.** 큐를 채우는 유일한 코드가 세션 리셋과 **같은 동기 핸들러**에서 실행됩니다
  (다이얼로그가 CDC 철거를 호출하고 바로 리셋). 그래서 한 이벤트 안에서 기록되고 지워졌습니다 — 매번.
  결과적으로 `teardown_queue_progress`·`next_unfinished_teardown`·`advance_cdc_teardown`이 프로덕션에서
  죽은 코드였고, 큐를 손으로 넣는 테스트에서만 도달했습니다. 배너는 "1 of 3"을 말한 적이 없고, 다음 스택으로
  넘어가지도 않았고, 완료 알림은 추적 중인 스택 하나만 이름을 댔습니다 — 나머지는 계속 삭제 중이고 MSK / NAT
  과금도 계속되는 동안에요. 이제 큐와 완료 기록이 리셋을 넘어 유지됩니다. 두 필드의 docstring은 원래부터
  유지된다고 주장하고 있었습니다.
- **CDC 철거가 더 이상 사전 점검을, 그리고 그것을 통해 Full Load를 막지 않습니다.** 게이트가
  `DELETE_IN_PROGRESS`를 라이브 커넥터 작업과 한데 묶고 "A migration operation is in progress"라고
  설명했습니다. 사전 점검 보고서가 없으면 `full_load_run_guard_reason`이 적재 시작을 거부하므로, ~15–45분짜리
  철거가 **거짓 사유** 뒤에서 조용히 메인 플로를 막았고, 스택이 사라지면 아무 설명도 없이 풀렸습니다. 이제
  인프라 생성이 이미 제외돼 있던 것과 **정확히 같은 이유로** 철거도 제외합니다: 아무것도 스트리밍하지 않고,
  커넥터도 없고, 적재도 돌지 않으므로 그 시간은 바로 점검을 다시 돌리기 위한 시간입니다. 게이트의 양쪽 모두
  수정이 필요했습니다 — status와, `kind="delete"` 때문에 `cdc_streaming_started`가 True를 반환하게 만드는
  세션 내 delete 잡. **Stop CDC(`UPDATE_IN_PROGRESS`)는 계속 막습니다**: MSK·토픽·불변 파티션 계획을 그대로
  두므로 실제로 라이브 파이프라인 작업입니다.
- **Prerequisites가 삭제 중이거나 실패한 cdc-stack을 초록색으로 칠하지 않습니다.** 이 화면의 "ready" 상태는
  **모든** 비안정 CloudFormation status를 하나로 접습니다(안정 상태는 `CREATE_COMPLETE` /
  `UPDATE_COMPLETE` / `UPDATE_ROLLBACK_COMPLETE` / `IMPORT_COMPLETE`뿐). 그래서 철거 중인 스택이나
  `ROLLBACK_COMPLETE` / `CREATE_FAILED` / `DELETE_FAILED`에 걸린 스택이 초록 success 박스와 positive
  "Ready" 배지로 "already deployed, so there is nothing to provision here"라고 안내됐습니다 — 바로 아래
  서브스텝의 CDC 카드는 같은 상태를 읽고 "CDC infrastructure is being deleted"라고 정확히 말하는데도요.
  한 화면이 자기 자신과 모순된 셈입니다. 이제 배지·톤·문구를 CDC 카드가 쓰는 것과 **같은 순수 헬퍼**로
  raw status에서 만들고, status가 스스로 변할 수 있는 동안에는 다시 폴링합니다. fold 자체는 그대로 두어
  배포 폼도 계속 숨깁니다(같은 이름의 삭제 중 스택에 대한 `CreateStack`은 어차피 거부됩니다). Delete 버튼은
  추가하지 않았습니다 — 바로 아래 서브스텝에 이미 있습니다.
- **정상적으로 진행 중인 삭제를 실패로 진단하지 않습니다.** "leftover infrastructure needs cleanup" 패널
  두 곳과 앱 전역 철거 배너가 in-flight status(`DELETE_IN_PROGRESS`, `ROLLBACK_IN_PROGRESS`,
  `UPDATE_ROLLBACK_IN_PROGRESS`)를 실패로 취급했습니다 — 진짜로 멈춴 것들과 같은 "attach 불가" 버킷을
  공유하기 때문입니다. 패널은 "a previous teardown did not finish"라고 하며 CloudFormation 콘솔에서
  `Retain resources`를 권했는데, 이는 삭제가 곧 깔끔하게 제거할 바로 그 MSK / NAT 자원을 버리라는 뜻이고,
  비용을 멈추겠다는 목적과 정반대입니다. 배너는 그냥 아직 동작 중인 철거를 "CDC teardown failed — action
  needed"라고 했습니다. 이제 두 경우를 분리하고, 진행 중인 쪽은 error가 아니라 warning 심각도로 "진행 중"
  이라고 설명합니다.
- **철거 실패 배너가 `DELETE_FAILED`를 단정하지 않고 관측한 status를 보고합니다.** 모든 실패 철거에 대해 그
  status를 명시했는데, 잡이 타임아웃했거나 재시작 후 스택이 `ROLLBACK_COMPLETE`인 상태로 정리된 경우까지
  포함됐습니다 — 콘솔에 나온 적 없는 status를 찾아다니게 만든 셈입니다. 이제 관측한 status를 그대로 echo하고,
  읽은 값이 없으면 "마지막 보고 상태가 완료된 삭제가 아니다"라고만 말합니다.
- **CDC 배포 실패 시 이미 갖고 있던 CloudFormation 사유를 보고합니다.** 알림이 `job_error`를 재시작으로
  중단된 잡인지 판단하는 데만 쓰고, 두 번째 Delete를 권하는 일반 문구로 대체해 버렸습니다 — 그래서 쿼터,
  egress 없는 서브넷, IAM 누락처럼 **이름을 댈 수 있는** 이유로 실패한 스택에도 보일러플레이트가 표시됐습니다.
  이제 실제 원인을 덧붙입니다.
- **잡 기록이 사라져도 poll이 영구히 멈추지 않습니다.** Full Load와 Validation의 poller는 다시 렌더될 때만
  재무장하는 one-shot 체인이라, `except JobNotFoundError: return`이 세션이 끝날 때까지 체인을 죽였습니다:
  적재 카드는 스피너와 함께 "In progress"에 머물고, 외래 키 카드는 카운터에 얼어붙고, Validation은 해소될 수
  없는 Cancel 버튼과 함께 IN_PROGRESS에 앉아 있었습니다 — `session_persistence`의 정리는 재시작 때만
  일어납니다. 이제 (외래 키 패스가 돌고 있으면) 재무장하거나, 종료 상태로 정리하고 전체 refresh를 한 번
  합니다. CDC 배포 poller의 잡 소실 경로도 비어버리는 영역만 refresh하지 않고 카드 전체를 refresh해 스택을
  다시 프로브합니다. AST 테스트가 이 부류 전체를 고정합니다: one-shot poller의 `JobNotFoundError` 핸들러는
  bare return을 할 수 없습니다.
- **AI 패널의 채팅 tick을 deactivate가 아니라 cancel합니다.** nicegui의 타이머 루프는 `active`를 콜백을
  호출할지 판단하는 데만 쓰고, 루프 자체는 `cancel()`이 실행될 때까지 계속 깨어납니다. 종료 경로 세 곳 모두
  deactivate만 해서, 채팅 턴마다 8.33 Hz asyncio 태스크 하나가 누적됐고 각각이 클로저로 전체 답변을 붙들고
  있었습니다 — UI를 서비스하는 바로 그 이벤트 루프 위에서, 대화가 살아 있는 동안 계속요.

### 참고

- "bare repeating `ui.timer` 크래시" 보고는 **조사 후 반박**되어 아무것도 바꾸지 않았습니다. 전제(nicegui의
  `Timer._run_in_loop`가 루프 밖에서 슬롯 컨텍스트를 잡는다)는 `nicegui/timer.py`에 대해서는 사실이지만,
  `ui.timer`가 실제로 만드는 것은 **element 서브클래스**이고 이쪽은 `_handle_delete()`에서 cancel하고
  `_should_stop()`에 `is_deleted`를 포함합니다. 앵커가 철거되면 타이머가 취소되므로 다음 tick도, 예외도
  없습니다(고정된 nicegui 버전에서 실제 브라우저로 약 58,000 create/destroy 사이클을 돌려 확인). 조사에서
  오히려 반대 위험이 드러났습니다 — `_run_in_loop`는 예외를 잡고 계속 도는데 one-shot 체인은 그렇지 않다는
  것 — 그것이 위의 잡 소실 수정입니다.

## v0.1.481

### 추가

- **Reload specific tables — 정상적으로 끝난 테이블을 범위를 정해 다시 적재합니다.** 테이블별 "Reload"
  버튼은 격리(quarantine) 카드에만 있어서, 버려진 행 없이 적재된 테이블에는 범위를 좁힌 컨트롤이 아예
  없었습니다. 게다가 한 번 적재하면 테이블 선택기가 잠깁니다("Use 'Start over' to migrate a different
  set of tables"). 그래서 테이블 하나의 스키마를 다시 적용한 뒤(REPLACE는 drop 후 재생성하므로 그 테이블은
  **빈 상태**가 됩니다) 남는 선택지는 전체 "Re-run Full Load"(소스 전체 재읽기)이거나, 평가·변환 편집·CDC
  입력까지 버리는 Start over뿐이었습니다. 이제 완료된 실행에서 **"Reload specific tables…"** 를 제공하며,
  재시도 경로가 쓰는 것과 같은 확인 체크리스트를 적재된 테이블 범위로 열되 **아무것도 체크되지 않은 상태로**
  시작합니다("specific"이라고 적힌 버튼이 전체 재적재를 장전하면 안 되니까요). 엔진은 이미 이 범위 실행을
  지원했습니다 — 격리 Reload와 같은 경로이고 실행의 **원래 watermark를 유지**하므로 이후 CDC 시작도 여전히
  gapless합니다 — 따라서 이번 변경은 빠져 있던 진입점만 채웁니다. CDC가 스트리밍 중일 때와 연결이 검증되지
  않았을 때는 비활성화되며, 이유는 툴팁에 표시됩니다.

### 수정

- **타깃 테이블이 사라진 상황을 독립된, 더 높은 심각도로 보고합니다.** CDC 싱크가 쓰는 테이블이 사라지면
  (라이브 스트림 중의 Schema Conversion REPLACE, 또는 도구 외부의 `DROP`) DSQL은 `42P01`을 반환하는데,
  싱크의 transient 판정(`40001` / `08*` / `57*` / null 상태)에 걸리지 않습니다. 즉 permanent로 처리되어
  그 테이블의 모든 이벤트가 오프셋 커밋과 함께 dead-letter로 가고, 재시도도 재생도 없습니다. 그런데
  `42P01`이 드리프트 맵에 없어서 **가장 파괴적인 실패가 가장 조용했습니다** — 배너도 없고, 레코드 50건
  미만이면 DLQ 배지조차 amber가 아니었습니다. 이제 `42P01` / `3F000`이 새 `MISSING_TABLE` 종류로
  매핑됩니다. 유일한 **타깃 측** 종류이며, error 톤(렌더되는 동안 실제로 행이 사라지고 있으므로 "인지하세요"는
  잘못된 심각도), 맞지 않는 소스 변경 문구 대신 전용 헤더("Target table missing — rows are being lost"),
  그리고 별도 복구 안내를 갖습니다: 스트림은 이를 치유할 수 없으므로 CDC를 멈추고, 테이블 존재를 확인하고,
  그 테이블만 다시 적재한 뒤 Validation으로 gap 해소를 증명하라는 안내입니다. `add-column`의 "Fix target
  schema…" 버튼은 여기에 나타나지 않습니다 — `ALTER … ADD COLUMN`으로는 없는 테이블을 고칠 수 없습니다.
- **재시작 후 Schema Conversion이 CDC에 대해 침묵하지 않습니다.** CDC 스트리밍 중 스키마 적용을 막는
  가드는 `cdc_controller` / `cdc_stack_phase`를 읽는데, **둘 다 스냅샷에 저장되지 않습니다** — 저장되는
  것은 `cdc_connector_names`뿐이고, 세 값 모두 Data Migration의 CDC 서브스텝을 렌더할 때만 기록됩니다.
  그래서 UI 재시작 후 곧장 Schema Conversion으로 간 운영자는 AWS에서 파이프라인이 계속 돌고 있는데도
  **아무 안내도 보지 못했고**, 파괴적인 REPLACE가 일반 확인창만 거쳐 진행됐습니다. 이제 이
  "기록은 있으나 이번 세션에서 확인하지 않은" 상태를 표시합니다("CDC may still be streaming — this
  session hasn't checked") — 위험, 확인 방법, 그리고 CDC를 이미 철거했다면 이 안내가 stale이라는 점까지
  함께 알립니다. **차단이 아니라 경고**인 것은 의도적입니다. 도구 외부에서 철거해 남은 커넥터 이름이
  운영자를 영구히 가둘 수 있기 때문입니다(실제로 12시간 전에 삭제된 스택에 대해 "CDC is streaming" 경고가
  뜬 사례가 있습니다). AWS 호출은 추가하지 않았습니다 — 이 화면은 매 refresh마다 다시 그려집니다.

## v0.1.480

### 수정

- **Schema Conversion의 편집이 스냅샷에 저장되지 않아, 태스크 재시작 시 조용히 되돌아갈 수 있었습니다.**
  `capture_session_snapshot`은 처음부터 `edited_target_ddls`, `preserve_foreign_keys`,
  `ticked_node_ids`를 담고 있었지만, 스냅샷을 **쓸지 말지** 판단하는 dirty-check(`session_signature`)가
  이 셋을 전혀 보지 않았습니다. 그래서 편집만 한 변경은 서명이 그대로였고 저장 자체가 건너뛰어졌습니다.
  테이블별 기본 키 선택은 이 DDL 외에 저장되는 곳이 없어서, 서버 생성(IDENTITY) 키를 고르거나 외래 키
  보존을 끈 선택이 Fargate 태스크 교체 때 사라졌습니다(다른 상태가 우연히 같이 바뀌지 않았다면). 컷오버의
  "Sync identity sequences" 동작이 그 DDL에서 파생되므로, 런북에서 그 항목까지 함께 사라졌습니다. 이제
  서명에 세 값에 대한 저렴한 항을 포함합니다(키 이름 + 쌍의 hash. DDL 본문은 절대 넣지 않으므로 폴링당
  비용은 dict 순회 수준이고, 큰 인벤토리가 매 refresh마다 재직렬화되는 일도 없습니다).
  - 같은 증상에 대해 보고된 진단(재시작이 컷오버 게이트가 세는 평가/변환 상태를 비운다)은 **원인이
    아니었고**, 그 부분을 바꾸지도 않았습니다. 스냅샷은 인벤토리·편집된 DDL·외래 키 보존 플래그를 실제로
    복원하며, 실제 capture → JSON → 복원을 새 상태 객체에 적용해도 컷오버 카운트 두 개가 그대로
    유지됩니다. 이를 고정하는 테스트를 새로 넣었습니다 — 이전에는 이를 확인하는 테스트가 없었습니다.
- **컷오버 런북이 빈 채로 그려져 "더 할 일이 없다"처럼 읽힐 수 있었습니다.** 두 게이트 카운트는 정말로
  적용할 것이 없을 때와 1·2단계 스키마 입력이 이 세션에 없을 때 **모두** 0이고, 0이면 해당 동작이
  숨겨집니다. 즉 참조 무결성 강제 여부를 결정하는 화면에서 "완료"와 "알 수 없음"이 똑같이 보였습니다.
  이제 두 0을 구분합니다. 런북은 빠진 입력과 복구 방법을 명시한 경고를 띄우고, 완료 게이트는 새 `"unknown"`
  상태를 반환해 "I've cut over"를 소프트 차단합니다(기존의 "외래 키 없이 컷오버" 옵트아웃으로 계속 통과할
  수 있으므로 함정이 아닙니다). 카운트 함수 자체는 손대지 않았습니다 — 외래 키가 없는 스키마나 기본 정수
  PK 전략에서 0인 것은 올바른 동작이고 그대로 고정돼 있습니다. 대상 카탈로그 probe는 추가하지
  않았습니다. 이 카운트는 소스 인벤토리와 변환 선택으로 FK 패스가 **실제로 만들어낼** 개수와 일치해야
  하는데 `pg_constraint` 조회로는 그것을 재구성할 수 없고, 이 화면은 매 refresh마다 다시 그려지므로 대상을
  스캔해서는 안 됩니다.
- **컷오버의 "I have frozen source writes and CDC has drained to zero lag" 체크가 더 이상 저절로
  풀리지 않습니다.** 게이트의 기억이 렌더 지역 변수 하나뿐이고 체크박스에 값이 묶여 있지 않아서, 어떤
  `refresh()`에도 — 외래 키 적용 완료 시의 refresh, 실행 중 재클릭 시의 refresh 포함 — 체크박스가 해제된
  상태로 다시 그려지고 버튼도 다시 비활성화됐습니다. 하필 화면이 권하는 재시도 경로("orphan 행을 해결한 뒤
  Apply foreign keys를 다시 누르세요 — 멱등합니다")에서 그랬습니다. 외래 키를 적용해도 소스 동결이 풀리지
  않으므로 그 확인은 이후에도 여전히 참입니다. 이제 `ValidationState`에 래치되며, 이후에 체크를 해제하면
  버튼은 다시 비활성화됩니다. 스냅샷에는 **의도적으로 저장하지 않습니다** — 쓰기가 동결됐다는 주장이 몇 시간
  뒤 복원된 세션까지 살아남아서는 안 됩니다 — 그리고 상태가 낡을 수 있는 모든 시점(새 검증 결과, 재실행,
  대상 스키마 REPLACE, Start over)에 해제됩니다.
- **Bedrock 프리플라이트의 폴백 모델이, 정작 그것을 위해 만든 상황에서 한 번도 도달하지 못했습니다.**
  폴백은 `MODEL_NOT_ENABLED`일 때만 시도됐지만, Bedrock은 "이 계정에서 쓸 수 없는 모델"을
  `AccessDeniedException`으로 응답합니다. 그래서 폴백 체인이 건너뛰어지고, 운영자에게는 이미 올바른
  `bedrock:InvokeModel` 권한을 고치라는 안내가 표시됐습니다(실측: `global.` 프로파일은 계정에서 거부되고
  동일 자격 증명으로 다른 모델은 정상 응답). 이제 권한 판정이 모호한 거부 코드
  (`AccessDeniedException` / `AccessDenied` / `UnauthorizedException`)는 폴백까지 진행합니다. 자격 증명
  계열 거부(만료 토큰, 서명 오류)는 다른 모델로 해결될 수 없으므로 그대로 즉시 반환합니다. 분류는 여전히
  오류 **코드**만 보며 메시지 본문은 읽지 않고(Property 7), 두 경우는 **결과**로 구분합니다. 폴백이
  응답하면 설정된 모델이 계정에 미승인이거나 이 배포의 `BedrockModelArns` 범위 밖이라는 뜻이고(메시지에
  둘 다 명시), 폴백도 거부되면 판정은 설정된 모델의 원래 `ACCESS_DENIED` 사유로 남습니다.
  - **함께 적용:** 폴백으로 통과한 프리플라이트는 이제 그 모델을 실제로 채택합니다. 이전에는 성공이라고
    보고하면서 거부된 모델을 설정에 그대로 남겨, 실제 호출은 여전히 모두 실패했습니다 — 동작하는 모델이
    있다는 것만 증명하고 아무도 그것을 쓰지 않았습니다. 상태 줄·토스트·드롭다운이 모두 교체를 보여주고,
    검증 상태는 미검증으로 초기화되므로 녹색으로 위장하지 않습니다.
  - `deploy/cloudformation.yaml`의 운영자용 IAM 주석과 `.kiro` 스펙의 오류 매핑도 같은 잘못된 전제를
    담고 있어 함께 바로잡았습니다.

### 제거

- `target_lag_seconds`(MSK Connect 컨트롤러)를 삭제했습니다. export돼 있었지만 앱 어디에서도 호출되지
  않았습니다. 테이블별 "Stream lag"은 `ReplicationLagMs`를, 헤드라인은 커넥터 상태의 `lag_seconds`를
  쓰므로, 이 함수가 한 일은 "대상의 `max(ts)`로 지연을 계산하는 경로가 어딘가 있다"는 오해를 남기는 것
  뿐이었습니다. 테스트 5개도 함께 제거했습니다 — 아무도 실행하지 않는 코드의 동작을 보장하고 있었습니다.

## v0.1.479

### 제거

- **Cut over 단계의 "Ask AI DBA about cut over" 섹션을 제거했습니다.** 이 문구는 "grounded on your
  real validation, CDC and identity-sync state"라며 GO/HOLD 판정과 repoint 레시피를 약속했고, 그
  grounding은 실제로 있었습니다(타깃 좌표, 마지막 검증 결과의 matched/missing/extra 수치,
  마이그레이션 경로, 소스 드리프트, identity-sync 결과와 `23505` 위험). 그런데 **외래 키 상태**는
  한 번도 담기지 않았습니다 — 이 화면에서 GO/HOLD를 실제로 가르는 사실이고, 컷오버는 CDC
  마이그레이션이 미뤄둔 외래 키를 적용하는 바로 그 단계입니다. 그것을 모른 채 컷오버에 대해 권위 있게
  들리는 답을 주는 것은 아예 제공하지 않는 것보다 나쁘므로, 보완이 아니라 제거를 택했습니다.
  - 고아 코드를 남기지 않았습니다: `cutover_ai_facts`(grounding 생성기)와
    `AssessmentStrategist.stream_cutover_chat`(유일한 진입점)도 함께 제거했고,
    `build_cutover_screen`에서 쓰이지 않게 된 AI 파라미터 3개와 `app.py`가 넘기던 인자도 정리했습니다.
    읽는 사람만 고민하게 만드는 죽은 코드는 절약이 아닙니다.
  - Cut over 단계는 여전히 **활동 피드**에 기록합니다(`ai_post_event`). 사라진 것은 채팅뿐입니다.
  - AI 어시스턴트는 나머지 위치에서 그대로 동작합니다 — Evaluation, Schema Conversion, 격리 설명,
    CDC/DLQ 화면은 손대지 않았습니다.

### 테스트

- 3896개 통과. 버튼 존재를 고정했던 테스트를 그 반대로 교체했습니다 — 섹션과 **두 grounding 헬퍼가
  모두** 사라진 상태를 유지해야 하므로, 반쯤 배선된 상태로 되돌아올 수 없습니다 — 그리고 주석 줄을
  걸러내 제거 이유를 적은 주석에 걸리지 않게 했습니다. 변이 3건 모두 검출: 섹션 복원, 두 헬퍼를 각각
  죽은 코드로 남겨두는 경우.

## v0.1.478

### 변경

- **Start CDC를 막는 외래 키 제거가 Start CDC 팝업 안에서 끝나고, 팝업이 닫히지 않습니다.**
  전에는 **Remove foreign keys**를 누르면 제거 후 팝업이 닫히고 "reopen Start CDC to continue"라고
  안내했습니다 — 두 번이면 될 일이 네 번이 되고, 방금 계산해 둔 사전 점검 결과(바이너리 로그 재개
  프로브, 연결 확인)를 버리게 됩니다. 이제 차단 알림이 *"N foreign key(s) removed — ready to
  start"*로 바뀌고 **그 자리에서 Start CDC가 활성화**되어, 다음 클릭이 원래 하려던 그 클릭이 됩니다.
  - **부분 실패**면 Start는 **계속 잠긴 채** 상태를 알려 줍니다("N removed, M failed"). 남아 있는
    외래 키는 싱크가 순서 어긋난 자식 행을 영구히·조용히 dead-letter(`23503`)하게 만들므로, 이걸
    가벼운 경고로 바꿀 수는 없습니다.
  - **Cancel**은 제거가 있었던 경우 CDC 카드를 새로고침합니다: 조작자가 되돌아가도 삭제는 실제로
    일어났고, 전에는 팝업이 닫히면서 그 새로고침이 암묵적으로 이뤄졌습니다.

- **`0.1.477`을 세 레지스트리에 발행·배포**하고 `ContainerImageUri` 기본값을 repoint 했습니다.
  - `mysql-dsql-migrator`(us-east-1): `app:58` -> `app:59`, 1/1, ALB 타깃 `healthy`.
  - `mysql-dsql-migrator-seoul`(ap-northeast-2): `app:104` -> `app:105`.

### 테스트

- 3899개 통과(+2). 새 테스트는 소스를 grep하지 않고 NiceGUI 더블로 **실제 팝업을 구동해** Remove를
  클릭합니다: 팝업이 닫히지 않는지, Start가 활성화되는지, 부분 실패 시 잠긴 채인지를 확인합니다.
  변이 4건 모두 검출. grep으로는 부족했을 것입니다 — 이 변경 중 Cancel 수정이 **다른 팝업**
  (`_open_cdc_infra_dialog`, 버튼 행이 동일)에 들어갔고 undefined-globals 가드만이 그것을 잡았습니다.

## v0.1.477

### 수정

- **CDC 인프라 배포가 4분 작업에 15-20분을 안내하지 않습니다.** "Stack creation submitted — this
  provisions MSK (~15-20 min)"는 템플릿이 *provisioned* MSK 클러스터를 만들던 시절의 값입니다. MSK
  Serverless에서는 실제 실행 두 번이 **3분 34초**, **4분 7초**에 끝났습니다(후자는 실제 활동 로그의
  `deploy CDC infrastructure … completed in 4m 7s` 줄). 3~5배 과대 추정은 무해한 여유가 아닙니다:
  운영자가 화면을 떠나고, 다음에 **Start CDC**를 눌러야 하는 배포가 유휴로 남습니다. 진행 라벨과 제출
  로그는 이제 *usually ~5 min*이라고 적습니다 — 리전/VPC에 따라 더 걸릴 수 있으므로 약속이 아니라
  통상값입니다.
  - 같은 낡은 수치가 운영자에게 보이는 다른 2곳에도 있었습니다(Prerequisites의 "먼저 배포하게 됩니다"
    안내, Start over 프로비저닝 배너). 배포 로그만 고치면 놀람의 위치만 옮기는 셈입니다. 그 수치가
    운영자 노출 문구에 다시 들어오면 실패하는 스윕 테스트를 추가했습니다.
  - 삭제 추정치(`~15–45 min`, 네이티브 ENI 분리가 지배)는 그대로 뒀습니다 — 측정값이 없고, 없는 수치를
    만들어 넣는 것이 지금 바로잡는 그 실수입니다.

### 변경

- **`0.1.476`을 세 레지스트리에 발행·배포하고 `ContainerImageUri` 기본값을 repoint 했습니다.**
  `0.1.476`은 적재 모드 감사 줄(APPEND vs REPLACE, 그리고 신규 `retry started`)을 담은 첫 이미지입니다.
  - `mysql-dsql-migrator`(us-east-1): `app:57` -> `app:58`, 1/1, ALB 타깃 `healthy`.
  - `mysql-dsql-migrator-seoul`(ap-northeast-2): `app:103` -> `app:104`, 동일 이미지.

### 테스트

- 3897개 통과(+2). 변이 3건 모두 검출: 단계 라벨·제출 로그·다른 운영자 노출 문구에서 낡은 수치 복원.

## v0.1.476

### 추가

- **활동 로그가 적재가 APPEND였는지 REPLACE였는지 기록합니다.** `run started`는 "7 table(s)
  selected"만 적어, 이 실행의 가장 중요한 선택을 빠뜨렸습니다: **replace**는 대상 테이블을 DROP하고
  재생성하며(외래 키까지 함께 사라집니다), **append**는 기존 행을 전부 유지하고 없는 행만 넣습니다.
  사후에 감사 추적을 읽는 사람은 어느 쪽이 일어났는지 알 수 없었습니다. 이제 실행마다 모드를
  명시하고, 선택이 테이블 단위이므로 혼합 실행도 그렇게 보고합니다("REPLACE for 1 of 3
  (ecommerce.b) … APPEND for the rest").
- **retry에 run-level 줄이 아예 생겼습니다.** `run_full_load_retry`는 워터마크와 제외 컬럼만 남기고
  실행을 여는 줄이 없었습니다 — 그래서 가장 흔한 단일 테이블 replace인 테이블별 **Reload**와
  **"Exclude column & reload"**(해당 테이블의 replace를 강제)가, 그 행들이 추가된 게 아니라 버려지고
  다시 적재됐다는 기록을 전혀 남기지 않았습니다. 새 실행과 구분되도록 `retry started`로 이름 붙이고,
  재실행한 테이블과 그 모드를 적습니다.

### 변경

- **`0.1.475`를 세 레지스트리에 발행하고 라이브 앱 스택 두 곳에 배포한 뒤 `ContainerImageUri`
  기본값을 repoint 했습니다.** 그전 기본값은 `0.1.472`로, Schema Conversion REPLACE의 외래 키
  사전 삭제(v0.1.471)와 v0.1.474–475의 활동 로그·CDC 수정 이전입니다. 각 빌드 전에 release gate를
  통과했습니다.
  - `mysql-dsql-migrator`(us-east-1): `app:56` -> `app:57`, 1/1, ALB 타깃 `healthy`.
  - `mysql-dsql-migrator-seoul`(ap-northeast-2): `app:102` -> `app:103`, 1/1,
    4096 CPU / 8192 MiB와 Cognito 사용자 풀(사용자 포함) 그대로.

### 테스트

- 3895개 통과(+2). 변이 5건 검증. 1차에서 **한 건을 놓쳤습니다** — "이 선택에 포함된 테이블인가?"
  필터를 제거해 다른 실행에서 남은 replace 대상이 판정을 물들이는 변이. 어설션이 "APPEND"만 확인했고
  부분 replace 문구에도 "APPEND for the rest"가 있었기 때문입니다. "REPLACE"의 **부재**를 요구하도록
  조였습니다.

## v0.1.475

### 수정

- **커넥터 읽기 실패가 더 이상 "없음"으로 읽히지 않습니다 — v0.1.474의 삭제 동작이 그 경우를
  악화시켰고, 이를 정정합니다.** `list_connectors()`는 모든 오류를 `[]`로 접습니다(설계상
  fail-closed). 그래서 `kafkaconnect:ListConnectors` 권한이 없는 태스크는 삭제된 스택과 완전히 같아
  보입니다. v0.1.474는 빈 목록에서 기억된 이름을 지우기 시작했는데, 이는 스택이 정말 사라진 경우에는
  옳지만 **권한 오류에서는 틀립니다**: 살아서 스트리밍 중인 파이프라인을 없다고 보고합니다. 두 거짓
  중 이쪽이 더 위험합니다. 아무것도 스트리밍되지 않는다고 믿는 운영자가 CDC 입력을 편집하거나
  **Apply foreign keys**를 누를 수 있고, 싱크가 순서 어긋난 자식 행을 흘리는 중에 적용하면 그 행들이
  dead-letter(`23503`)됩니다 — 도구가 스스로 경고하는 위험입니다.
  - `list_connectors_checked()`가 `(읽기 성공 여부, 커넥터 목록)`을 반환합니다. 두 discovery 분기
    모두 **성공한 빈 읽기에서만** 지우고, 실패한 읽기는 마지막으로 알던 이름을 그대로 둡니다 —
    **모름이며, 어느 쪽으로도 단정하지 않습니다** — 그리고 실패를 로그에 남깁니다.
  - 새 메서드가 없는 컨트롤러(주입된 더블 등)는 성공한 읽기로 취급하므로, 지우던 동작이 조용히
    멈추지 않습니다.

| | v0.1.474 이전 | v0.1.474 | 현재 |
|---|---|---|---|
| 스택이 정말 삭제됨 | *streaming*으로 보고 ❌ | *absent* ✅ | *absent* ✅ |
| `ListConnectors` 권한 없음 | *streaming*(우연히 맞음) | *absent*로 보고 ❌ | *모름*, 이름 유지 ✅ |

### 테스트

- 3893개 통과(+3). 변이 4건 검증. 1차에서 **한 건을 놓쳤습니다** — 컨트롤러의 실패를 성공으로 되돌리는
  변이. 모든 테스트가 자체 더블만 써서 실제 `MskConnectController`의 오류 경로에 커버리지가 전혀
  없었기 때문입니다. 실제 컨트롤러에 대한 테스트를 추가해 지금은 검출됩니다.

## v0.1.474

### 수정

- **커넥터 목록이 비었을 때 더 이상 fail-OPEN 하지 않으므로, "CDC is streaming"이 커넥터보다 오래
  살아남지 못합니다.** discovery는 MSK Connect 컨트롤러를 저장한 뒤, 라이브 목록이 비면 *이름을 쓰지
  않고* 반환했습니다 — 그런데 `cdc_pipeline_live`는 `컨트롤러 있음 AND cdc_connector_names`이므로
  **남아 있던 이름으로 계속 참**이었습니다. 재시작 뒤 그 이름은 세션 스냅샷에서, AWS 확인 없이
  복원됩니다(가드는 마지막 UI 액션이 delete/stop인지 뿐이라, 콘솔에서 스택을 지우면 그대로 남습니다).
  실제 관측: **Schema Conversion** 화면이 12시간 전에 `DELETE_COMPLETE`된 스택에 대해
  *"CDC is streaming to the target — the schema is already applied"* 라고 경고하는 동시에, **같은
  discovery 패스**에서 나온 Data Migration 패널은 *"No cdc-stack is deployed yet"*, 칩은
  `CDC: NOT_STARTED`였습니다. 그 경고는 자체 AWS 호출이 없어 다른 무엇도 바로잡을 수 없었습니다.
  이제 빈 목록은 이름과 running-names를 모두 지웁니다. 컨트롤러는 이후 배포에 필요하므로 유지합니다.
- **활동 로그가 아무도 변경을 본 적 없는 커넥터를 `running`으로 기록했습니다.**
  `_log_cdc_connector_transitions`는 "last-seen 상태에서의 변경만 기록한다"고 선언하지만 기준값이
  초기화되지 않아, 세션의 **첫 관측**이 전이로 취급됐습니다. 실제로 새 페이지 렌더가 12시간 전에
  삭제된 스택의 커넥터 2개를 `SUCCESS [cdc] connector … running`으로 남겼고, 활동 로그는 **감사
  추적**이라 사후 조사가 그 거짓 주장에서 출발합니다. 이제 첫 관측은 조용히 기준값만 시딩하고, 그
  이후의 진짜 전이는 그대로 기록합니다.
- **외래 키 패스 하나가 서로 모순되는 감사 줄 두 개를 만들었습니다.** 패스 내부의 무조건 `INFO`와
  호출자의 조건부 `SUCCESS`가 같은 사건에 0.3ms 간격으로 찍히며 액션 이름·상태·문구가 달랐습니다
  (`orphan rows` vs `orphaned rows`, 대소문자, 마침표). 이제 패스가 내는 한 줄입니다 — 이건 의도적
  선택이고 "내부를 지운다"는 명백해 보이는 방향이 아닙니다: **컷오버** 액션이 그 패스를 직접 호출하고
  자체 로그가 없어서, 줄을 호출자로 옮기면 컷오버의 유일한 기록이 조용히 사라집니다(실제 로그에서
  짝 없는 `foreign keys applied` 한 줄로 확인됨). 남은 줄은 호출자의 이름과 SUCCESS/FAILURE 상태를
  가져오고, 같은 패스가 컷오버에서도 도므로 "post-load"는 뺐습니다.
- **"migration type selected"가 고른 타입으로 분류됩니다.** 카테고리가 `full_load`로 고정돼 있어
  **CDC only**를 골라도 `[full_load]`로 남았습니다 — 영역으로 로그를 필터링하면 CDC 마이그레이션을
  정의하는 그 결정이 가려집니다.

### 변경

- **Generated DDL의 지연 외래 키 창이 2줄 높이가 되고 확대 버튼이 붙었습니다.** DDL 비교 패널의
  클래스를 재사용해 `min-height: 8rem` 바닥값을 물려받았고, `ALTER TABLE … ADD CONSTRAINT` 두 줄이
  30줄 `CREATE TABLE`과 같은 크기의 박스로 그려졌습니다 — Schema Apply가 실행하지도 않는 섹션이
  패널을 지배한 셈입니다. 제약이 1개든 20개든 같은 높이이며, 넘치면 스크롤하고 전체는 클릭 한 번입니다.

### 테스트

- 3890개 통과(+8). 네 수정에 걸쳐 변이 15건 모두 검출 — 이름을 지우지 않고 반환, 이름만 지우고 낡은
  running-names 유지, 첫 관측을 다시 로깅, 기준값 기록 없이 시딩, 호출자의 중복 줄 재추가,
  `orphaned rows` 표기 복원 등. 기존 테스트 2개가 결함을 기대값으로 박아두고 있어(첫 관측이 로깅된다,
  래퍼가 로깅한다) 함께 정정했습니다.

### 남은 미해결

- 거짓 `running` 두 줄은 더 이상 기록되지 않지만, **그 상태가 어디서 왔는지는 확정하지 못했습니다**.
  `connector_states`의 생산자는 라이브 `list_connectors` 필터 하나뿐이고 결과가 비면 로거가 그냥
  반환하므로, 현재 코드로는 프레시 프로세스에서 그 줄이 나올 수 없습니다. 추측으로 채우지 않았습니다.
- ~~`list_connectors()`가 모든 오류를 삼켜 "없음"과 "권한 없음"이 구분되지 않습니다.~~
  **v0.1.475에서 수정** — 이번 릴리스의 삭제 동작이 그 경우를 오히려 악화시켰으므로 고쳐야
  했습니다(아래 참조).

## v0.1.473

### 변경

- **`0.1.472`를 세 레지스트리 모두에 발행하고, 라이브 앱 스택 두 곳에 배포하고,
  `ContainerImageUri` 기본값을 그 태그로 repoint 했습니다.** 그전에는 새로 `git clone` 해서
  배포하면 기본값이 `0.1.469`였고, 이는 Schema Conversion REPLACE 수정(외래 키 사전 삭제
  v0.1.471, 낡은 applier 무효화 v0.1.472) 이전 이미지입니다. 각 빌드 전에 실제 클러스터를 상대로
  release gate를 통과했습니다. 이번 릴리스에 앱 코드 변경은 없습니다.
  - ECR Public + us-east-1 프라이빗 + ap-northeast-2 프라이빗 모두 `0.1.472`.
  - `mysql-dsql-migrator`(us-east-1): 태스크 정의 `app:55` -> `app:56`, 1/1 실행, ALB 타깃
    `healthy`.
  - `mysql-dsql-migrator-seoul`(ap-northeast-2): `app:101` -> `app:102`, 1/1 실행,
    4096 CPU / 8192 MiB와 Cognito 사용자 풀(및 사용자)은 그대로.
  - 두 업데이트 모두 image-only(`--use-previous-template`, 26개 중 1개만 override, 나머지는
    `UsePreviousValue`, 목록은 배포된 스택 자체의 파라미터에서 생성).

## v0.1.472

### 수정

- **같은 세션에서 두 번째 apply가 교체 대신 `relation "x" already exists`로 실패했습니다.**
  applier는 *"이 객체가 이미 있나?"* 를 객체 생성 시 **한 번** 찍은 이름 스냅샷으로 답하고, 화면은
  객체별 클릭마다 전체 타깃 카탈로그를 다시 훑지 않도록 그 applier를 세션 내내 캐시합니다. 그런데
  apply 자체가 타깃을 바꾸므로, 방금 쓴 객체들에 대해 그 스냅샷은 틀린 상태가 됩니다. 빈 타깃에
  적용한 뒤 화면을 떠나지 않고 다시 REPLACE로 적용하면, 낡은 스냅샷이 여전히 "테이블 없음"이라고
  보고해 `DROP`을 건너뛰고 모든 객체가 `CREATE`에서 실패합니다. 에러에는 실제 해결책인
  **"Refresh target"** 을 가리키는 단서가 전혀 없었고, 그것만이 문제를 풀어 주는 동작이었습니다.
  이제 타깃에 실제로 쓴 apply 뒤에는 캐시된 applier를 버려, 다음 apply가 새로 훑습니다.
  - CREATED가 하나라도 있을 때만 무효화합니다. 전부 스킵된 실행은 아무것도 바꾸지 않았으므로
    스냅샷이 여전히 참이고, 그때 다시 훑는 것은 이 캐시가 피하려는 바로 그 비용입니다.
  - 두 apply 경로 모두 적용됩니다 — 일괄 실행과, 클릭마다 타깃을 바꾸는 객체별
    **"Apply to target"** 버튼.
  - v0.1.471의 외래 키 사전 삭제를 검증하다 발견했습니다. 첫 하네스 실행이 `already exists`로
    6/6 실패했는데, 그것이 하네스가 applier 하나를 재사용한 탓이었습니다 — UI가 캐시하는 것과 같은
    형태이고, 그 실행을 통과가 아니라 **무효**로 보고한 이유입니다.

### 라이브 검증

- 실제 Aurora DSQL 클러스터 대상(로컬 MySQL 소스, 테이블 2개): 빈 타깃에 대해 만든 applier 하나가
  둘을 생성했고, 그것을 **재사용**해 REPLACE 하니 둘 다 `relation "..." already exists`로 실패,
  **새로 만든** applier는 둘 다 깔끔히 교체했습니다. 결함과 수정 모두 추론이 아니라 실증입니다.

### 테스트

- 3886개 통과(+2). 변이 5건 모두 검출: 아예 무효화하지 않음, 두 apply 경로 각각에서 제거, 결과를
  기록한 **뒤**에 무효화(사이의 렌더가 낡은 스냅샷을 다시 캐시할 수 있음), 무조건 무효화.

## v0.1.471

### 수정

- **Schema Conversion의 파괴적 REPLACE가, 이 마이그레이션이 만든 외래 키가 참조하는 테이블을
  재생성하지 못했습니다.** 라이브 보고: 보존된 외래 키 6개를 적용한 상태에서 기본 키 2개를 편집하고
  7개 객체를 전부 Replace로 재적용하니 *created: 6, failed: 1* — `ecommerce.products.fk_products_category`가
  아직 의존하고 있어 `ecommerce.categories`를 재생성할 수 없었습니다. 이 apply는 바로 그 이유로
  선택 집합의 **뷰**는 사전 삭제하면서 **외래 키**는 하지 않았고, Full Load의 "drop & reload"
  경로는 늘 사전 삭제해 왔습니다. 이제 두 파괴 경로가 일치합니다. 사전 삭제는 **동일한 순수
  선택자**(`foreign_keys_blocking_replace`)를 쓰므로, 이 마이그레이션 자신의 변환에 속하고 부모가
  재생성되는 제약만 건드립니다 — 손으로 만든 제약은 절대 지우지 않습니다 — 각 삭제는 멱등이며
  활동 로그에 기록됩니다.
  - **사전 삭제는 뷰 사전 삭제 옆, `run_schema_apply` 안에 있습니다.** bulk 호출자에만 배선했을
    때는 per-object **"Apply to target"** 버튼이 같은 실패를 그대로 재현했습니다 — 편집된 객체는
    전역 SKIP 모드에서도 REPLACE가 강제되므로, 키 편집 직후에는 그쪽이 더 자연스러운 경로입니다.
  - 사전 삭제 실패는 이제 **보고**됩니다(로거 + 활동 로그). 조용히 넘기면 조작자에게는 재생성
    실패와 "재실행하라"는 안내만 남고, 보고되지 않은 같은 이유로 또 실패합니다.
  - 선택자는 "preserve foreign keys" 토글을 더 이상 읽지 않습니다. 토글을 끄면 생성되는 FK DDL만
    비고 타깃에서는 아무것도 사라지지 않으므로, 제약이 살아서 계속 막는 바로 그때 사전 삭제가
    아무것도 선택하지 않았습니다.
  - 작업 liveness를 찍습니다. 이 pass 전체가 첫 객체별 콜백보다 앞서 도니, 외래 키가 많은 스키마
    에서는 900초 stall 창에 대해 침묵이었습니다.
- **실패 문구가, 도구가 방금 만든 제약을 "만들지 않았다"고 단정했습니다.** 적재 경로가 자기 소유
  제약을 사전 삭제한다는 전제로 *"This migration did not create it, so the tool will not remove
  it"* 라고 했는데, 이 경로에서는 성립한 적이 없는 전제입니다. 이제 알 수 있는 것만 말하며, 지속
  기록의 200자 detail이 문구 중간에서 잘려 **조치**가 사라지지 않을 만큼 짧습니다.
- **REPLACE가 정합성을 없앤 뒤에도 이후 두 단계가 계속 "적용됨"이라 주장했습니다.** DSQL은 테이블과
  함께 외래 키를 없애는데 판정을 지우는 곳이 없어서, Data Migration은 녹색 *"N applied — 참조
  정합성이 대상에 적용되었습니다"* 를 Apply 버튼 없이 표시하고, 컷오버 완료 게이트는 아무것도
  적용되지 않은 채 차단을 풀었습니다. 이제 confirmed REPLACE가 테이블을 재생성하면 둘 다 초기화
  합니다. 기준은 *테이블이 replace된다* 이지 사전 삭제가 무엇을 지웠는지가 아닙니다 — 선택자가
  부모 쪽만 보므로 **자식** 테이블 replace는 pair를 0개 만들면서 자기 외래 키를 파괴합니다.
- **REPLACE 확인 대화상자가 삭제할 외래 키를 명시합니다.** 그 제약들은 조작자가 **선택하지 않은**
  테이블에 있으므로, 선택 항목만 나열하는 대화상자는 확인이 승인하는 범위를 축소해 보여줬습니다
  (Property 12). 그리고 이후 아무것도 복구해 주지 않습니다.
- **도구가 외래 키를 자동 재생성한다는 주장 3곳을 더 제거했습니다** — Full Load 사전 삭제의 활동
  로그 detail, apply 힌트의 폴백, `validator` 독스트링. v0.1.461 이후 그런 동작은 없으며 명시적
  "Apply foreign keys" 액션입니다.

### 테스트

- 3884개 통과(+11), 신규 `tests/test_schema_conversion_apply.py` 포함. 변이 7건 모두 검출 —
  `run_schema_apply`에서 seam 제거, unconfirmed REPLACE에서 실행, seam 실패가 apply를 실패시킴,
  대화상자 명시 제거, `proceed_without_foreign_keys` 잔류, 소유권 단정 복원, 사전 삭제 실패 무음화
  (마지막 건은 1차에서 어설션 누락을 드러냈습니다).
- screen 소스를 grep하던 구조 테스트는 제거했습니다 — bulk 경로만으로 통과했고, per-object 회귀가
  숨은 경로가 정확히 그것입니다.

### 남은 미검증

- ~~라이브 종단 검증은 아직입니다.~~ **라이브 검증 완료** — 실제 Aurora DSQL 클러스터 대상(로컬
  MySQL 소스, 테이블 6개 / 보존 외래 키 5개). 5개를 모두 적용한 상태에서 전체 객체를 confirmed
  REPLACE 하니 **`failed: 0`**, 반면 사전 삭제 없는 *동일한* apply는 `fkdb.categories`에서
  *"the foreign key fkdb.products.fk_products_category still depends on it"* 로 실패했습니다 —
  보고된 실패를 음성 대조군으로 재현했으므로 통과가 의미를 갖습니다. 사전 삭제는 이 마이그레이션
  소유의 5개만 정확히 제거했고, 확인 문구는 그 5개가 선택하지 않은 테이블에 있다고 모두 명시했습니다.
  스크래치 스키마와 컨테이너는 정리했습니다.
- 기존 결함이며 범위 외: REPLACE는 대체된 이전 실행의 **다른** 정보를 무효화하지 않으므로, 위쪽
  Full Load 패널은 여전히 "complete — 모든 N개 테이블이 원본 모든 행을 적재"로 읽힙니다.

## v0.1.470

### 변경

- **`0.1.469`를 세 레지스트리 모두에 발행하고 `ContainerImageUri` 기본값을 그 태그로
  repoint 했습니다.** 그전에는 새로 `git clone` 해서 배포하면 기본값이 `0.1.465`였고, 이
  이미지에는 커넥터 플러그인 **v39**(되돌린 타입별 값 가드)가 들어 있으며 외래 키 카드 수정도
  하나도 없습니다. `0.1.469`에는 플러그인 **v40**(문서화된 열당 1 MiB 단일 기준)과
  v0.1.467–469의 진행 표시·중단 pass·컷오버 수정이 들어 있습니다. 각 빌드 전에 실제 클러스터를
  상대로 release gate를 통과했습니다. 이번 릴리스에 앱 코드 변경은 없습니다.
  - ECR Public + us-east-1 프라이빗 + ap-northeast-2 프라이빗 모두 `0.1.469`.
  - 라이브 앱 스택 두 곳은 이 변경으로 **갱신되지 않습니다** — 명시적으로 스택 업데이트를 할
    때까지 계속 `0.1.465`를 실행합니다.

## v0.1.469

### 수정

- **중단된 외래 키 pass가 스스로를 성공으로 보고했습니다.** "Stop applying"은 엔진 루프를
  `break`하므로 도달하지 못한 외래 키는 어떤 버킷에도 들어가지 않습니다 — 6개 중 2개에서 멈추면
  `(2, 0, 0)`이 반환됩니다. 카드는 그 버킷만으로 톤과 문구를 정했기 때문에 제약 4개가 없는 상태에서
  **녹색** *"Foreign keys: 2 applied — 참조 정합성이 대상에 적용되었습니다"* 를 띄우고 Apply 버튼을
  회수했습니다. 결과를 지우는 곳이 없으므로 그 화면이 종점이었고 **Start over** 만이 탈출구였습니다.
  v0.1.461부터 존재했고 v0.1.467이 보이게 만든 것뿐입니다(그전에는 수동 새로고침해야 갱신). 이제
  카드가 남은 개수를 유도해(`총계 − applied − skipped − failed`) 톤과 문구에 반영하고
  (*"2 of 6 applied … 4 were NOT reached"*), **Apply 액션을 유지해 이어서 적용**할 수 있게 합니다.
  같은 검사가 **죽은** pass도 잡습니다 — `_apply_foreign_keys`가 예외를 삼키고 `(0, 0, 0)`을
  반환하던 경우, 전에는 녹색 "0 applied"로 표시됐습니다.
  - 개수 provider는 결과가 생겨도 0을 반환하지 않습니다 — 카드가 필요한 **분모**, 즉 이 런의
    총계를 보고합니다. 0으로 만들면 정작 필요한 분기에서 수정이 무동작이 됩니다.
  - 또한 fail-OPEN 하지 않습니다. 그 개수는 조언용이고(provider가 예외를 삼켜 0을 반환하며 CDC
    런에서는 설계상 0), 총계를 얻지 못하면 pass 자신이 progress에 실어 보내는 총계로 폴백합니다 —
    그러지 않으면 원래의 거짓 녹색이 돌아오고 "2 of 0 applied"가 찍힙니다.
- **중단 후 이어서 누른 pass는 보이지도, 멈출 수도 없었습니다.** `_fk_apply_running()`은 결과가
  있으면 False를 반환하고 그걸 지우는 곳이 없었으므로, 위에서 Apply 버튼을 유지한 것이 처음으로
  resume 경로를 열자 새 잡이 전 구간 동안 *실행 중 아님* 으로 보고됐습니다 — 낡은 요약 재렌더,
  스피너·FK별 진행 없음, "Stop applying" 없음(그 분기가 취소를 소유), 폴링 재무장 없음, 그리고
  여전히 활성인 버튼으로 **두 번째 동시 pass** 제출 가능(새 job id가 이전 잡을 추적 불가로 만듦).
  이제 액션이 제출 **전에** 이전 결과를 지웁니다(순서가 중요합니다 — 제출 후에 지우면 빠른 워커의
  새 결과를 날립니다).
- **테이블을 replace하는 재적재가 낡은 "N applied"를 남기지 않습니다.** DSQL은 테이블과 함께 그
  외래 키를 없애는데 결과를 지우는 곳이 없어서, 도구 자신의 복구 안내("Exclude column & reload",
  해당 테이블 replace를 강제)를 따른 뒤에도 카드는 존재하지 않는 제약에 대해 정합성이 확보됐다고
  주장했습니다. 새 적재는 무조건 지우고, 재시도는 실제로 테이블을 replace할 때만 지웁니다
  (append 전용 재시도는 제약이 그대로 유지됩니다).
- **컷오버가 "적재 끝에 자동으로 적용됐다"고 더는 말하지 않습니다.** Full-Load-only 문구가 이
  스키마의 외래 키가 *"were applied automatically at the end of the load"* 라고 단정했는데
  v0.1.461 이후 사실이 아닙니다 — 액션을 한 번도 실행하지 않았거나 중단한 사람에게 정합성이 이미
  확보됐다고 말한 것입니다. 이제 명시적 **"Apply foreign keys"** 액션을 지목하고, 실행하지
  않았거나 중간에 멈췄거나 일부가 skip/실패했다면 정합성이 **확보되지 않았다**고 분명히 말합니다.
- **컷오버의 "Apply foreign keys"가 동시 pass 2개를 시작할 수 없습니다.** 잡을 제출한 뒤 아무
  것도 보고하지 않았습니다 — 스피너도 카운트도 없이, FK마다 O(자식 행) 고아 사전검사를 도는
  pass였습니다. 실제 스키마에서는 클릭이 먹지 않았다고 판단해 다시 누르게 되고, 클릭마다 전체
  pass 비용이 듭니다. 이제 잡을 기록해 실행 중이면 두 번째 시작을 거부하고, FK별 진행을
  publish합니다.

### 테스트

- 3872개 통과(+13). 두 라운드에 걸쳐 변이 18건 전부 검출 — 버킷만으로 톤 결정, 중단 시 액션 회수,
  분모 폴백 제거, result-clear 제거 또는 제출 후로 이동, append 전용 재시도에서 결과 삭제, 컷오버
  가드·진행 리포터 제거, 컷오버 잡 id 잔류(그 세션의 이후 모든 클릭을 거부하게 됨) 등.

### 남은 미검증·미구현

- 컷오버에는 외래 키가 **실제로** 적용됐는지에 대한 진실 원천이 여전히 없습니다. 거짓 단정은
  제거했고 멱등 적용은 제공하지만, 실제 상태 확인에는 타깃 카탈로그 프로브가 필요해 별건으로
  남깁니다.
- 컷오버 화면에는 폴 타이머가 없어 새 진행 표시는 실시간이 아니라 새로고침 시 보입니다.
- v0.1.464의 값 크기 가드는 여전히 **라이브 미검증**입니다(MSK 파이프라인 필요).

## v0.1.468

### 수정

- **Aurora DSQL이 `text` 값을 1 MiB로 제한하지 않는다는 v0.1.464·v0.1.467의 주장을 되돌렸습니다.
  제한합니다 — 그 주장은 틀렸고, 문서에 명시된 한도를 전부 복구했습니다.**
  [Aurora DSQL 쿼터 문서](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/CHAP_quotas.html)가
  명확히 규정하며 **모든 타입에 적용**됩니다: *인덱스에 속하지 않는 열 하나의 최대 크기 — 1 MiB —
  `54000` — `ERROR: maximum column size exceeded`* (행은 2 MiB, 쓰기 트랜잭션은 10 MiB, 프로토콜
  메시지는 10 MiB `08P01 FATAL: invalid message length`).
  - **어떻게 틀렸는가.** 라이브 프로브가 `text` 열에 `"x" * n`을 넣고 `length(t)`를 되읽었고,
    2 / 4 / 6 / 8 / 9.5 MiB에서 성공으로 보고되자 문서의 1 MiB가 text에는 적용되지 않는다고
    판단했습니다. 문제는 페이로드였습니다. PostgreSQL TOAST는 **압축**하고, 한 문자의 반복은
    거의 0으로 줄며, 한도는 **저장된** 크기에 걸립니다 — 프로브는 한도에 근접한 적이 없는데
    `length()`는 논리적 크기를 계속 보고했습니다. 정확히 10 MiB에서 연결이 끊긴 것도 트랜잭션
    한도가 아니라 **메시지 크기** 한도였습니다. 애초에 문서화된 쿼터를 프로브로 뒤집으면 안 되며,
    그 프로브는 측정 대상(`length`가 아니라 `pg_column_size`)도, 데이터(반복이 아니라 비압축성)도
    틀렸습니다.
  - **복구한 것:** CDC 싱크의 쓰기 전 가드는 다시 모든 타입에 대해 1 MiB 단일 값입니다
    (`PLUGIN_VERSION` v39 → **v40**, 아티팩트 재빌드), 매뉴얼·UI 문자열·README의 91곳도 1 MiB로
    되돌렸습니다.
  - **남긴 것:** 제약 표(en/ko/ja)는 이제 쿼터 문서를 인용해 수치를 정확히 적습니다 — 인덱스에
    속하지 않는 **열**당 1 MiB, **행**당 2 MiB, 쓰기 트랜잭션당 10 MiB. 그동안 문서에 없던 행
    한도까지 포함합니다.
  - **v39가 출하된 동안의 영향(이미지 0.1.464 / 0.1.465):** 1–8 MiB text 값이 쓰기 전에
    DLQ로 가지 않고 DSQL에 넘어가 거부(`54000`)당한 뒤 싱크가 결국 DLQ로 보냈습니다. 결과는
    같고 경로만 느렸으며, 초과 행당 쓰기 시도 1회가 낭비됐습니다. **두 버전 모두 데이터 손실이나
    잘못된 폐기는 없었습니다.**
- **`scripts/cdc_dlq_demo.py`는 실제로 DLQ를 만든 적이 없었습니다**(로컬 스크립트). 초대형
  `full_description`이 읽을 수 있는 문구를 반복했고, 주석에는 "중요한 건 크기이지 비압축성이
  아니다"라고 적혀 있었습니다 — 그런데 한도는 저장 바이트에 걸리므로 1.2 MiB의 반복 텍스트는 그
  아래로 압축돼 정상 복제됐습니다. 이제 출력 가능한 ASCII 전체에서 뽑고, 기본값은 1.6 MiB(압축 후
  약 1.39 MiB)이며, `--desc-mib`는 논리 크기가 아니라 **압축 후** 크기로 검증합니다.

### 영향 없음

- v0.1.467의 "Apply foreign keys" 진행 표시 수정(FK별 보고, 페이지 렌더 시점 고정값 대신 provider,
  FK 잡 실행 중 폴링)은 이 한도와 무관하며 출하된 그대로 유효합니다.

## v0.1.467

### 수정

- **"Apply foreign keys"가 pass 내내 `0 of N done`만 보여주고, 모든 제약이 이미 타깃에 들어간
  뒤에도 스피너가 계속 돌았습니다.** 워크숍 보고: 카드는 정상적으로 나타났고 110초간 폴링해도
  전혀 움직이지 않았으며, 수동으로 페이지를 새로고침해야 "6 applied"로 바뀌었습니다 — 명시적
  액션을 도입해 없애려던 "멈춘 줄 알고 다시 누른다"가 실제 스키마에서는 몇 분간 그대로 남아
  있었던 것입니다. 원인이 셋입니다.
  - **FK별 진행이 한 번도 publish되지 않았습니다.** 액션은 제출 전 `(0, total)`과 `finally`의
    `(total, total)`만 썼습니다. 이제 pass가 `on_progress` 리포터를 받아 FK가 settle될 때마다
    1회 호출합니다. 기존 `heartbeat`를 쓰지 않은 것은 의도적입니다 — v0.1.456 이후 고아 카운트
    페이지마다, 인덱스 폴링마다 발화하므로 FK당 여러 번이고, 그것을 세면 엉뚱한 숫자가 됩니다.
  - **카드 입력값이 페이지 렌더 시점에 얼어붙어 있었습니다.** 카드는 스텝의 `@ui.refreshable`
    라이브 영역 안에서 그려지는데 `running`/`progress`/`applied`/`pending`이 호출부에서 평가된
    *값*으로 전달돼, 영역을 refresh해도 버튼을 누르기 전의 상태를 그대로 다시 그렸습니다. 이제
    provider로 전달해 매 refresh마다 다시 읽습니다. 완료가 표시되지 않은 진짜 원인은 카운터가
    아니라 이것입니다.
  - **폴링을 재무장하는 곳이 없었습니다.** 재무장이 *로드* 잡에 걸려 있었고, FK pass는 로드가
    terminal이 된 뒤에 시작되는 별도 잡입니다. 이제 둘 중 하나라도 살아 있으면 폴링하며, FK 잡이
    도는 동안에는 해당 영역만 refresh합니다(대안은 1.5초마다 전체 페이지 재구축이었습니다).
    전체 refresh는 FK가 끝난 첫 tick에 1회만 합니다.
  - `(total, total)`을 강제하던 `finally`는 제거했습니다. **Stop applying**으로 중단된 pass를
    완료로 보고했고, 카드는 잡이 도는 동안에만 progress를 읽으므로 표시되지도 않았습니다. 이제
    엔진이 settle된 FK 수를 보고하므로 중단된 pass는 실제 부분 카운트를 보여줍니다.
- **Aurora DSQL이 모든 값을 ~1 MiB로 제한한다고 말하던 91곳을 정정했습니다**(매뉴얼·UI·README).
  2026-09-19 실측: 그것은 `bytea`에만 해당하며, `text`는 9.5 MiB까지 그대로 저장되고 쓰기
  트랜잭션당 10 MiB가 실질적인 상한입니다. v0.1.464에서 싱크와 제약 표는 고쳤지만 같은 주장이
  60여 곳에 더 있었습니다 — MySQL/PostgreSQL 타입 표(`TEXT` 행의 "~1 MiB 초과 값은 거부"), CDC
  3구간 DLQ 표(1–8 MiB 값은 모두 DLQ로 간다고 적혀 있었으나 이 구간의 text는 이제 정상 적용),
  테스트 시나리오 표, 고객 FAQ Q24. 3개 언어 모두. changelog는 역사적 기록이므로 손대지
  않았습니다.

### 테스트

- 3856개 통과(+9). 변이 8건 모두 검출: FK별 보고 제거, 최종 카운트를 total로 강제(Stop 오보),
  리포터 예외 전파, wrapper 폴백 체인에서 리포터 누락, 폴링을 로드에만 재무장, 호출부를 고정값으로
  원복, `_call_or` 폴백 제거, FK 잡 실행 중 폴이 전체 refresh 분기로 낙하.

### 남은 미검증

- v0.1.464의 타입별 값 크기 가드는 여전히 **라이브 미검증**입니다 — MSK 파이프라인이 필요하고 그
  뒤로 띄운 적이 없습니다. 유닛 + 변이만 통과한 상태입니다.
- 로컬 `scripts/cdc_dlq_demo.py`는 이제 초대형 값 DLQ를 아예 만들 수 없습니다. 1.2 MiB
  `longtext`는 정상 복제되고, `product_media`의 유일한 블롭은 캡처 단계에서 제외됩니다. docstring에
  그 사실과, 믿을 수 있는 트리거는 스키마 드리프트라는 점을 적어 두었습니다.

## v0.1.466

### 변경

- **`0.1.465`를 세 레지스트리 모두에 발행하고 라이브 앱 스택 두 곳에 배포한 뒤, `ContainerImageUri`
  기본값을 그 태그로 repoint** 했습니다. 위의 v0.1.465 항목은 `0.1.464` 발행을 기술하지만, 실제로
  출하되어 지금 운영에서 돌고 있는 것은 `0.1.465`이며 동일한 CDC 값 크기 가드 수정 + 그 릴리스의
  메타데이터를 담고 있습니다. 더 새 태그를 발행한 것은 의도적인 선택입니다. Seoul 스택은 자체
  ap-northeast-2 프라이빗 ECR에서 pull 하므로 어차피 빌드가 필요했고, 현재 트리를 예전 태그로
  빌드하면 태그는 `0.1.464`인데 UI는 `0.1.465`를 표시하는 이미지가 됩니다(표시 버전은
  `pyproject.toml`이 아니라 설치된 패키지 메타데이터에서 읽음) — 이 저장소가 전에 당한 바로 그
  태그/버전 드리프트입니다.
  - ECR Public + us-east-1 프라이빗 + ap-northeast-2 프라이빗 모두 `0.1.465`. 각 빌드 전에 실제
    클러스터를 상대로 release gate를 통과했습니다.
  - `mysql-dsql-migrator`(us-east-1): 태스크 정의 `app:53` -> `app:54`, 이미지
    `0.1.463` -> `0.1.465`, 1/1 실행, ALB 타깃 `healthy`.
  - `mysql-dsql-migrator-seoul`(ap-northeast-2): `app:99` -> `app:100`, 동일한 이미지 상향,
    1/1 실행, 4096 CPU / 8192 MiB와 Cognito 사용자 풀(사용자 포함)은 그대로.
  - 두 업데이트 모두 image-only였고(`--use-previous-template`, 26개 파라미터 중 1개만 override,
    나머지는 `UsePreviousValue`), 스택 이벤트상 태스크 정의와 ECS 서비스만 변경됐습니다 —
    로드 밸런서·리스너·보안 그룹·사용자 풀은 건드리지 않았습니다.

## v0.1.465

### 변경

- **컨테이너 이미지를 `0.1.464`로 발행하고 `ContainerImageUri` 기본값을 repoint** 했습니다
  (`deploy/cloudformation.yaml` -> `public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.464`).
  이제 새로 `git clone` 해서 배포하면, DSQL이 받아들이는 `text` 값을 아직 DLQ로 보내는 빌드가
  아니라 CDC 값 크기 가드 수정(v0.1.464)이 포함된 이미지를 받습니다. ECR Public과 us-east-1
  프라이빗 ECR에 발행했고, 그 전에 실제 클러스터를 상대로 release gate를 통과했습니다.
  앱 코드 변경은 없습니다.

## v0.1.464

### 수정

- **CDC가 Aurora DSQL이 받아들이는 `text` 값을 DLQ로 보내 행을 영구히 잃고 있었습니다.**
  싱크의 쓰기 전 크기 가드가 모든 `String`과 `byte[]`에 1 MiB 상한을 똑같이 적용해서, 2 MiB
  `longtext` 행이 타깃이 아니라 DLQ로 갔습니다. 실제 클러스터에서 측정한 결과(2026-09-19)
  `text` 값은 **1 / 2 / 4 / 6 / 8 / 8.5 / 9 / 9.5 MiB에서 모두 그대로 저장**되고 10 MiB에서만
  실패합니다(쓰기 트랜잭션당 한도이며, 이때 서버는 오류를 주지 않고 연결을 끊습니다). 반면
  `bytea`는 1048576바이트를 넘으면 거부합니다(`ProgramLimitExceeded: datatype limit greater
  than 1048576 bytes not supported for bytea`, SQLSTATE 54000). 이 평면 상한은 text도 실제로
  그렇게 동작했던 2026년 6월 측정에 맞춘 값이고, 그 뒤 DSQL이 한도를 올렸는데 가드는 그대로
  남아 있었습니다.
  - **버려진 행 자체보다 더 큰 문제:** Full Load는 크기를 미리 검사하지 않고 실제 DSQL 오류에
    반응하므로 2 MiB `longtext`를 **정상 이관**했는데 CDC는 같은 값을 DLQ로 보냈습니다. 결국
    Full Load + CDC 마이그레이션이 바로 그 컬럼에서 조용히 어긋나고, 나중에 Validation이
    차이를 보고해도 원인을 설명해 주지 못했습니다.
  - 이제 가드는 타입별입니다. `byte[]`는 1 MiB(DSQL의 실제 `bytea` 상한), `String`은 청크
    바이트 예산이며, 8 MiB 리터럴을 또 쓰는 대신 `MAX_BATCH_BYTES` **그 자체로** 선언해 한쪽만
    조정해도 다른 쪽이 뒤처지지 않게 했습니다. `binary.handling.mode=bytes` 덕분에 Java 타입이
    타당한 판별 기준이 됩니다(블롭은 `byte[]`, text/json은 `String`으로 도착).
  - DLQ 사유에 **측정된 크기와 위반한 한도**를 담습니다(`body (2097152 bytes > 1048576)`).
    이전에는 컬럼명만 있어서 경계선 값인지 9 MiB인지, 두 상한 중 어느 것에 걸렸는지 알 수
    없었습니다.
  - 플러그인 아티팩트 재빌드, `PLUGIN_VERSION` v38 -> v39. 실행 중인 cdc-stack은 인프라를
    Delete + Deploy 할 때까지 기존 플러그인을 유지합니다.
- **하네스 스크립트 3개가 몇 주째 import 단계에서 죽고 있었습니다**(그중 하나는 커밋되어
  문서화된 엔트리 포인트인 `scripts/run_full_load.py`이고, 나머지
  `run_fullload_resume_harness.py`/`verify_fullload_edgecases.py`는 로컬 전용입니다).
  `scripts/run_full_load.py`, `scripts/run_fullload_resume_harness.py`,
  `scripts/verify_fullload_edgecases.py`가 v0.1.346-351 리팩터링에서 `_full_load_engine`으로
  분리된 비공개 서브모듈 `dsql_migrator.ui.data_migration._engine`을 import 하고 있었습니다.
  실행하면 항상 `ModuleNotFoundError`였고, `run_full_load.py`는 `scripts/README.md`에 문서화된
  엔트리 포인트입니다. 네 곳 모두 재export가 안정적인 **패키지** 경로로 바꿨습니다.
- **대용량 LOB 선택 화면이 두 타입에 같은 상한을 암시하지 않습니다.** 블롭과 text 컬럼을 함께
  나열하면서 "DSQL의 1 MiB 값 한도를 넘을 수 있는 컬럼"이라고 적어 엉뚱한 체크박스를 고르게
  만들었습니다. 이제 타입별 실제 한도를 명시합니다. 매뉴얼 제약 표(en/ko/ja)도 같이 정정했습니다.

### 라이브 검증

- **리뷰 5번 항목을 현재 빌드에서 처음부터 끝까지 재검증했습니다**(당시에는 대용량 컬럼을 미리
  제외해 격리가 발생하지 않아 확인할 수 없었던 항목). 1.5 MiB `longblob` 행 3개를 담은 실제
  MySQL 소스를 실제 서울 클러스터로 적재하니 DSQL이 정확히 그 3개를 거부하고(54000) 들어갈 수
  있는 2개는 적재됐으며(타깃 `COUNT(*)`로 확인), 그 거부가 **청크에 남는
  `rows_quarantined=3`**으로 기록됐습니다. 이 잡을 **에러 로그가 빈 상태**로 — 즉 세션이 복원된
  상태 그대로 — 렌더링해도 메모리상의 메시지가 아니라 그 지속 카운트를 근거로
  **"Exclude column & reload"**가 그대로 제공됩니다. 유닛 테스트는 더블로 이 부분을 덮지만,
  더블로는 "실제 DSQL 거부가 청크 카운트가 된다"는 앞단을 증명할 수 없습니다 — 이번 세션에서
  찾은 결함이 모두 앉아 있던 바로 그 이음새입니다.

### 테스트

- Python 3847개 통과(+41), Java 107개 통과(+6). 변이 9건 모두 검출: `String`에 평면 1 MiB 상한
  복원(바로 그 버그 — 2 MiB text 케이스가 잡음), `bytea`를 String 상한으로 완화, DLQ 사유에서
  크기/한도 제거, String 상한을 청크 예산에서 분리, 깨진 `_engine` import 경로 복원.
- `tests/test_scripts_imports_resolve.py` 신규: `scripts/` 하네스가 import 하는 모든
  `dsql_migrator` 이름을 정적으로 해석합니다(스크립트를 실행하지 않으므로 DB에 접속하지 않음).
  `tests/test_no_undefined_globals.py`는 `dsql_migrator` 패키지만 순회하고 `scripts/`는 그
  밖이라 이 결함을 잡을 수 없었습니다.

## v0.1.463

### 수정 (Fixed)

- **차단: "Apply foreign keys"가 Full Load의 실행 결과를 파괴하고 CDC 인계를 막던 문제 수정.** 액션이 `migration_state.job_id = job_manager.submit(...)`으로 제출됐습니다 — 재시도 경로에서 복사한 것인데, 거기서는 새 작업이 **정당하게 로드 그 자체**입니다. 여기서는 Full Load 패널이 FK 작업을 읽게 만들어, **도구가 스스로 실행하라고 한 액션을 실행한 순간**: 테이블별 결과가 "No data available"이 되고, "7/7 tables settled"가 0/0이 되고, 녹색 완료 요약이 사라지고, **export watermark**가 "the consistency point is captured when the migration starts"로 바뀌었습니다. 이어서 CDC가 "No usable Full Load watermark in this session"이라고 보고해, CDC와 참조 정합성 중 하나를 포기해야 하는 상황이 됐습니다. 페이지 새로고침으로도 복구되지 않았습니다. 이제 액션이 자기 작업 슬롯(`fk_apply_job_id`)을 쓰고 로드의 슬롯은 건드리지 않습니다.
  - 데이터는 전혀 위험하지 않았습니다 — 패널과 CDC 시드가 읽는 **작업 기록만** 가려졌습니다.
- **FK 미적용 안내를 `error`에서 `warning`으로 변경.** 이 안내는 녹색 "Full Load complete" 바로 아래에 렌더되고, 거기의 빨간 카드는 "내 적재가 실패했다"로 읽힙니다 — 워크숍 참가자가 실제로 그렇게 읽었습니다. 적재는 성공했고, 외래 키는 다음 필수 단계이며, 그것이 이 디자인 시스템에서 `warning`의 정의입니다.
- **실행 중 진행 표시와 중지 수단을 추가.** 이전에는 클릭해도 확인 대화상자도, 스피너도, 개수도 없이 끝날 때까지 아무 표시가 없었습니다 — 카드 자체가 각 제약이 "자식 테이블 전체를 읽는다"고 경고하는데도요. 실제 스키마에서는 멈춘 줄 알고 다시 누릅니다. 이제 "Applying foreign keys — N of M done"을 스피너와 함께 표시하고 "Stop applying" 버튼을 제공하며, 실행 중에는 시작 버튼을 내립니다.
- **Schema Conversion이 더 이상 외래 키를 자동인 것처럼 설명하지 않습니다.** 세 곳의 안내문이 "(re)created at the end of Full Load" / "post-load ALTER TABLE … ADD CONSTRAINT pass"라고 말해 도구가 알아서 하는 일로 읽혔습니다. 세 곳 모두 **"Apply foreign keys"** 버튼을 명시하고 명시적 단계임과 그 이유(orphan 사전 검사가 모든 자식 테이블을 읽음)를 밝힙니다.

### 테스트

- 3806 통과. 뮤테이션 5종 전부 잡힘: 로드의 작업 슬롯 재덮어쓰기(액션과 setter 양쪽), error 톤 복원, 실행 중 상태 제거, 안내문에서 버튼 이름 제거.

## v0.1.462

### 수정 (Fixed)

- **v0.1.461의 "Apply foreign keys" 액션이 잘못된 형태를 저장해, 클릭 후 다음 렌더에서 Data Migration 단계가 `TypeError`로 깨지던 문제 수정.** `_apply_foreign_keys`는 **실패 개수(int)만** 반환했는데(로드가 요약 한 줄에 필요한 전부였습니다), 새 액션은 그것을 단계가 렌더하는 `(applied, skipped, failed)` 튜플로 저장했고 렌더러가 `list(<int>)`를 호출했습니다. v0.1.461이 자동 적용을 제거했으므로 그 버튼이 Step 3에서 참조 정합성에 도달하는 **유일한 경로**입니다 — 즉 쓰는 순간 깨지는 단계를 출하할 뻔했습니다. 이제 전체 튜플을 반환합니다(액션이 유일한 호출자입니다).
  - **유닛 스위트가 아니라 라이브 검증이 찾았습니다.** 실제 서울 소스 + DSQL 대상에 대한 Fargate 실행에서 `result=0`인데 제약 3개가 실제로 생긴 모순이 실마리였습니다. 각 조각은 유닛 테스트가 있었지만 **이음새가 없었습니다** — 그래서 `test_the_fk_action_result_renders`가 액션이 *저장한* 값을 렌더러까지 흘려보내고, int로 되돌리면 두 테스트가 실패합니다.

### 라이브 검증 (서울 Fargate, 실제 Aurora MySQL + Aurora DSQL)

v0.1.461의 새 흐름 end-to-end:

| 확인 | 결과 |
| --- | --- |
| 로드가 완료되고 제약을 **생성하지 않음** | PASS |
| 단계가 미적용 개수를 통보받음 | PASS (2/2) |
| 액션이 적용하고 제약이 대상에 실제 존재 | PASS (`(2, 0, 0)`) |

## v0.1.461

### 변경 (Changed)

- **외래 키를 로드의 마지막 단계에서 자동으로 적용하지 않고, Data Migration 단계의 명시적 "Apply foreign keys" 액션으로 적용합니다.** 각 외래 키를 게이팅하는 orphan 사전 검사는 자식 테이블 전체를 읽는데, 그게 **모든 행이 이미 쓰여진 뒤에** 실행됐습니다 — 그래서 로드할 것이 하나도 남지 않은 상태로 "Full Load"가 몇 분간 미완료로 남았습니다. 이 스키마(외래 키 15개, 자식 15.46M행)에서 실측: **직렬 28.0분, 측정된 동시성에서 6.9분**. 이제 **데이터가 완료되면** 로드가 완료로 보고됩니다.
  - 이로써 두 마이그레이션 유형이 하나의 흐름이 됩니다: CDC 마이그레이션은 원래부터 cut over의 버튼으로 외래 키를 적용해 왔습니다(싱크가 순서 없는 행을 흘리는 동안 FK가 있으면 위반을 dead-letter합니다 — SQLSTATE 23503). Full Load 전용 경로만 달랐습니다.
  - orphan 사전 검사 자체는 그대로이며 여전히 필수입니다. DSQL 자체의 `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT`로 대체할 수 없습니다 — **실패가 관찰되지 않기 때문**입니다(라이브 확인: 실제 orphan이 있는데 `convalidated`가 240초간 false로 남아 "실행 중"과 구별 불가, `sys.jobs`에 행이 끝까지 나타나지 않음, 동기 `VALIDATE CONSTRAINT`는 `FeatureNotSupported`).
  - **이 방식이 감수하는 위험은 클릭을 잊는 것이고, 세 겹으로 방어합니다:** 실행 요약이 미적용 개수와 취할 조치를 명시하고, 단계에 조용한 버튼이 아니라 `error` 톤 notice("N foreign key(s) not yet applied — 적용하기 전까지 참조 정합성이 확보되지 않습니다")를 표시하며, cut over 런북이 마이그레이션 유형과 무관하게 미적용 외래 키에 대해 같은 액션을 이미 제안합니다.
- **orphan 사전 게이트 팬아웃을 16으로 정했습니다 — 고른 것이 아니라 측정한 값입니다.** 동일한 FK 15개에 대한 라이브 스위프: 직렬 1680.5초 | 8-way 461.2초(3.64배) | **16-way 414.0초(4.06배)** | 24-way 415.7초(4.04배). 16에서 포화하고 24는 미세하게 나빠집니다 — 병목은 클라이언트 동시성이 아니라 anti-join을 수행하는 클러스터입니다. 모든 팔이 15개를 전부 적용하고 실패 0이었습니다.

### 알려진 잔여 사항

Data Migration 단계에서 외래 키를 적용해도 cut over 런북의 동일 액션 제안이 사라지지 않습니다(두 화면이 별도 상태를 유지합니다). 재적용 자체는 안전하지만(중복 `ADD CONSTRAINT`는 SQLSTATE 42710으로 성공 처리) orphan 사전 검사 비용을 다시 냅니다.

## v0.1.460

### 변경 (Changed)

- **외래 키 패스의 orphan 사전 게이트를 동시 실행(상한 8)하도록 바꿨습니다 — 더 이상 FK마다 순차 처리하지 않습니다.** v0.1.459의 27배 쿼리 개선 후에도 FK 15개·자식 15.5M행 스키마에서 **end-to-end 28.0분**이 걸렸고, 그게 패스 비용의 전부입니다 — `ADD CONSTRAINT ... NOT VALID` DDL 자체는 0.18초로 측정됐습니다. DDL은 **직렬 유지**(DSQL은 트랜잭션당 DDL 하나)이고, 읽기만 팬아웃하며 각 워커가 자기 단기 연결을 씁니다.
  - FK마다 연결을 여는 대신 상한을 둔 이유: 이 패스는 CDC 마이그레이션에서 **cut over 중**에, 드레인 중인 싱크와 함께, 라이브 클러스터에서 실행됩니다.
  - 순수한 최적화입니다: 사전 게이트가 실패하거나 값이 없으면 기존 직렬 검사로 넘어가므로 판정과 오류 처리는 그대로입니다. 실패는 예외로 기록되며 **절대 "orphan 0"으로 기록되지 않습니다** — 0으로 보고하면 위반 행 위에 제약을 붙이게 됩니다.

### end-to-end 실측 (이 스키마: 테이블 11개, FK 15개, 자식 15.46M행)

| 외래 키 패스 | 실제 시간 | 적용 |
| --- | --- | --- |
| anti-join, 직렬 (v0.1.459) | **1680.5초 / 28.01분** | 15/15 |
| anti-join, 8-way 사전 게이트 (v0.1.460) | **472.9초 / 7.88분** | 15/15 |

동시성 게인 **3.55배**. 한 빌드·한 실행에서 두 팔 모두 측정했고 둘 다 15개를 전부 적용했습니다.

방법론에 대한 주의 — 이것이 결론을 한 번 뒤집었기 때문에 적어 둡니다: 직렬 패스에 대해 처음 인용한 6분은 **한 페이지의 지연에서 외삽한 값**이었고 실제보다 4.5배 낙관적이었습니다. 페이지 단위 시간 측정은 누적 오버헤드와 keyset이 깊어질수록 커지는 비용을 무시합니다. 그 투영값으로 보면 8-way 실행(7.7분)이 회귀처럼 보여서 되돌릴 뻔했습니다. end-to-end A/B만이 3.55배 개선임을 보여줬습니다. **투영값은 실측이 아닙니다.**

### 사전 게이트를 제거할 수 없는 이유 (라이브 측정)

Aurora DSQL은 `ADD CONSTRAINT ... NOT VALID`만 받고, 이는 새 쓰기는 강제하지만 기존 행은 검사하지 않습니다(둘 다 확인: 잘못된 INSERT는 `ForeignKeyViolation`, 기존 orphan은 수락). 자연스러운 아이디어는 `ALTER TABLE ASYNC ... VALIDATE CONSTRAINT`로 DSQL이 서버 측에서 검증하게 하고 도구의 스캔을 없애는 것입니다. 측정해 보고 **기각했습니다** — 실패가 관찰되지 않기 때문입니다:

| 관찰 지점 | 실제 orphan이 있을 때 |
| --- | --- |
| `pg_constraint.convalidated` | 240초간 `false` — "실행 중"과 구별 불가 |
| `sys.jobs` | VALIDATE 관련 행이 **끝까지 나타나지 않음** |
| 동기 `VALIDATE CONSTRAINT` | `FeatureNotSupported` — 동기 판정 수단이 없음 |
| 대조: 성공 케이스 | 3M행 자식에서 330초 후 `convalidated`가 `true`로 전환 |

성공은 관찰되고 실패는 관찰되지 않습니다. 사전 게이트를 없애면 위반 행을 품은 제약이 아무 신호 없이 검증되지 않은 채 남게 되고, 이는 느린 검사보다 나쁩니다 — 그래서 도구의 자체 카운트가 판정으로 남고, 동시성이 레버입니다.

레버가 아님을 측정으로 배제한 것들(추측이 아닙니다): 페이지 크기(5천~25만에서 행당 시간 동일, 50만은 DSQL 300초 트랜잭션 한도 초과), `array_agg` keyset 경계 트릭(단독 0.21초/페이지, `max()`에 uuid 오버로드가 실제로 없음), DISTINCT 키 anti-join(고유값 많은 FK에서 **5배 느림**), semi-join 후 차감(**6배 느림**).

## v0.1.459

### 변경 (Changed)

- **외래 키 패스의 orphan 사전 게이트가 약 27배 빨라졌습니다 — 결과는 완전히 동일합니다.** 페이징된 orphan 카운트가 `COUNT(*) FILTER (WHERE ... NOT EXISTS ...)`를 쓰고 있었는데, 이 형태는 상관 서브쿼리를 **행마다 스칼라 식**으로 평가하게 만듭니다. 그래서 두 테이블을 통째로 대조하는 대신 자식 행마다 부모 테이블을 한 번씩 조회했습니다. 이제 페이지를 `MATERIALIZED` CTE에 고정해 두 번 읽습니다 — 한 번은 `LEFT JOIN` anti-join으로 카운트, 한 번은 keyset 경계용입니다. 윈도우는 여전히 **필터되지 않으며**, 그것이 `FILTER`가 지키려던 정확성 성질입니다(필터된 윈도우는 PK 구간을 건너뛰어 과소집계합니다).
  - 실제 ap-northeast-2 클러스터에서 3M행 자식의 10만행 윈도우로 측정: **행당 0.59ms → 0.022ms**. FK 15개인 8.5M행 스키마(자식 행 합계 15.5M행 스캔)에서 직렬 패스는 **end-to-end 28.0분**으로 실측됐습니다(페이지 단위 외삽은 약 6분으로 나왔는데 아래 주의 참고). 세 후보 형태 모두 기존 쿼리와 `(orphan_count, last_pk, row_count)`가 정확히 일치했습니다.
  - 이건 cut-over 직전 게이트라 비용이 가장 아픈 곳에 떨어졌습니다: Full Load 마이그레이션에서는 Step 3의 끝을 막고, CDC 마이그레이션에서는 **cut over 중**에 — 소스를 이미 동결한 뒤에 — 실행됩니다. 같은 페이징 쿼리가 Validation의 선택적 orphan 체크도 받치므로 동일하게 빨라집니다.
  - 추측이 아니라 먼저 측정으로 배제했습니다: 페이지 크기는 레버가 **아니고**(5천~25만에서 행당 시간 동일, 50만은 DSQL 300초 트랜잭션 한도 초과), `array_agg` keyset 경계 트릭도 아닙니다(그것만 떼면 페이지당 0.21초). `max()`에 uuid 오버로드가 실제로 없어서 `array_agg`는 유지합니다.

## v0.1.458

### 수정 (Fixed)

- **v0.1.456이 외래 키 패스에 넣은 liveness 보고의 층위가 잘못되어, 정상 실행이 여전히 reap될 수 있던 문제 수정.** 패스는 **외래 키마다** 한 번 보고했지만 정작 시간을 쓰는 곳은 거기가 아닙니다: orphan 사전 게이트가 큰 자식 테이블을 5000행 페이지로 훑으며 3M행이면 약 600 라운드트립이 걸리므로, **외래 키 하나가** 패스를 몇 분간 침묵시켰습니다. 이제 사전 게이트가 **페이지마다** 보고합니다 — Validation의 바운드 스캔에 쓴 것과 같은 형태입니다.
  - **유닛 스위트가 아니라 라이브 검증이 찾았습니다.** 외래 키를 보존한(15개) 11개 테이블·8.5M행 실제 Full Load를 서울 Fargate에서 의도적으로 짧은 90초 정체 워치독 아래 돌렸더니 패스 도중 reap됐습니다. 계측이 위치를 정확히 지목했습니다: `_apply_foreign_keys`가 +411.0초에 시작, 마지막 liveness 보고가 +412.3초, 그 뒤 패스가 반환하지 않음. v0.1.456을 만든 리뷰가 이 비용을 이미 경고했는데("each orphan pre-gate pages the child at 5000 rows per round trip") 수정이 보고를 한 층 위에 넣었을 뿐이었습니다.

### 테스트

- 3795 통과. 뮤테이션 2종 전부 잡힘: 페이지별 보고 제거, 패스가 사전 게이트로 하트비트를 넘기지 않게 하기.

## v0.1.457

v0.1.453에서 시작한 정리를 마무리합니다: **정당한 사용자 동작이 밑에서 바꿔 버리는 식별자로 키가 잡힌 상태**. v0.1.453은 job id 문제의 Full Load 절반을 고쳤고, 이번에 CDC 절반과 남은 것들을 고칩니다.

### 수정 (Fixed)

- **Full Load 재시도가 기록된 모든 CDC dead-letter를 읽을 수 없게 만들던 문제 수정.** `cdc_error_log_key`가 `migration_state.job_id`를 실시간으로 반환했고, 재시도("Retry unfinished tables" 또는 테이블별 "Reload" — 둘 다 CDC 스트리밍 **중에도** 지원됩니다)가 그것을 교체합니다. 그래서 모든 CDC 화면이 스트리밍 중에 re-key 됐습니다: DLQ 카드가 회색 "0 quarantined / No records quarantined"로 떨어지고, Download와 Ask-AI-DBA 버튼이 사라지고, 테이블별 정합성 배지가 "consistent"로 뒤집히고, 스키마 드리프트 배너가 지워졌습니다 — 레코드는 이전 job id 아래 그대로 있는데도요. 이제 키를 마이그레이션 상태의 수명 동안 **고정**합니다(Start over는 새 상태를 만들므로 고정이 마이그레이션을 넘겨 살아남지 않습니다). CDC 전용 세션의 스택 기반 폴백은 그대로입니다.
- **재시도 후 DLQ 카드의 "the Full Load also set N rows aside" 상호 참조가 사라지던 문제 수정** — 계보를 해석하지 않고 맨 키를 읽어서, cut over 직전에 보는 같은 화면의 두 절반이 서로 어긋났습니다. 이제 계보를 해석하며, AI DBA의 `list_failed_full_load_tables`도 마찬가지입니다(재시도가 다시 돌리지 않은 테이블에 대해 모델에 `"error": ""`를 넘기고 있었는데, 바로 옆 화면은 사유를 보여주고 있었습니다).
- **CDC dead-letter가 controller 재생성마다 durable 활동 로그에 다시 기록되던 문제 수정.** 유일한 중복 제거가 controller의 인메모리 커서였고, controller는 Start over·앱 재시작·새 브라우저 세션마다 재생성됩니다 — 그래서 재생성마다 6시간 블라인드 look-back 창을 다시 읽고 모든 레코드를 다시 감사 기록했습니다. 격리 N건이 2N, 3N 줄이 되고 로그로는 "파이프라인이 몇 행을 버렸나?"에 더 이상 답할 수 없었습니다. 이제 읽기 커서가 세션에 살고(재생성된 controller가 이전 지점에서 이어감), durable 기록은 레코드 식별자 단위로 idempotent합니다.
- **`_CDC_ANNOUNCED`가 양방향으로 틀렸던 문제 수정.** 재시도가 키를 바꿔서 모든 CDC 이벤트가 AI 피드에 다시 공지됐고(스트림이 두 번 시작한 것처럼 보임), 스택 기반 폴백 키는 마이그레이션 간에 **동일**해서 Start over 후 새 CDC 전용 세션이 옛 마커를 물려받아 **아무것도** 공지하지 않았습니다. 이제 고정된 키와 함께 마이그레이션 상태의 identity로도 키를 잡습니다.
- **AWS 프로파일이나 타깃 리전이 바뀌어도 캐시된 MSK Connect controller가 무효화되지 않던 문제 수정.** 그래서 CDC 모니터링이 옛 identity를 계속 읽었습니다: 커넥터 헬스, DLQ 깊이, 테이블별 CDC 컬럼이 stale하거나 빈 채로 남고(읽기는 fail closed) 운영자가 방금 적용한 프로파일 수정이 아무 효과 없어 보였습니다. 읽기 전용 화면에 국한되지만(Deploy/Start/Stop은 클릭 시점에 클라이언트를 만듭니다) 조용히 잘못된 상태였습니다. 이제 `(region, aws_profile)`이 바뀌면 버리고, 직접 주입된 controller는 버리지 않고 현재 identity를 채택합니다.
- **controller의 DLQ 읽기 커서가 로그 그룹별로 나뉘어 있지 않던 문제 수정.** 다른 CDC 스택에 attach하면 이전 파이프라인의 커서를 재사용해서 채택한 파이프라인의 이전 dead-letter가 전혀 표면화되지 않았습니다 — 격리된 행이 있는 파이프라인의 DLQ 카드가 "0 quarantined"를 보여줬습니다. 이제 커서와 seen-id 집합이 로그 그룹별입니다.
- **재시도가 로드를 완료한 뒤 재시도한 테이블만 identity 시퀀스가 전진하던 문제 수정.** 첫 시도는 불완전했으므로 아무것도 동기화하지 않고(설계상), 재시도는 자기 부분집합으로만 좁혔습니다 — 그래서 **첫 시도에서 성공한 모든 테이블**은 행이 이미 그 값들을 차지한 상태에서 DSQL 시퀀스가 시작값에 머물렀고, cut over 후 첫 애플리케이션 INSERT가 운영자가 의심할 이유가 없는 테이블에서 중복 키로 실패할 수 있었습니다. 이제 재시도가 완료된 실행이 로드한 모든 테이블을 동기화합니다.

### 변경 (Changed)

- 멀티프로세스 샤딩 규칙이 이제 순수 predicate(`_sharding_is_consistent` / `_table_may_shard`)이고 **동작으로** 단정합니다. 이전 가드는 소스 텍스트 `"_shardable_ok = bool(migrator._inputs.cdc_coexisting)"`를 단정했는데, 이것이 넓어진 조건(`... or _shared_snapshot`)의 **접두사**로 남아서 계속 통과하면서 아무것도 지키지 않았고, 위의 주석은 코드가 이미 버린 불변식을 여전히 주장했습니다(PostgreSQL 비-CDC REPLACE는 이제 exported snapshot 하나로 안전하게 샤딩됩니다). 동작 변경은 없고, 규칙을 한 곳에 명시했습니다.

### 테스트

- 3793 통과. 뮤테이션 5종 전부 잡힘. 그중 하나는 처음에 **살아남았습니다** — controller identity 테스트가 뮤턴트와 동등한 경로만 밟았기 때문에 — 그래서 문서화한 계약을 실제로 단정하도록 테스트를 강화했습니다.

## v0.1.456

정체 워치독은 liveness 시계를 900초 동안 갱신하지 않은 job을 실패 처리하는데, 실제로 그 시계를 갱신한 것은 Full Load의 progress drain 뿐이었습니다 — 그래서 오래 걸리는 대부분의 작업이 실행 내내 침묵했고 **완전히 정상인데도** reap됐습니다. 그런 구간 9개와, 그 뒤에 있던 블로킹 대기 결함 2건을 함께 닫았습니다.

설계 노트: liveness는 **실제 작업 단위 경계**(완료된 페이지·오브젝트·테이블·외래 키, 또는 의도적 대기의 한 슬라이스)에서만 보고하며, 백그라운드 타이머는 쓰지 않습니다. 타이머가 스스로 똑딱이면 정말로 멈춘 job도 liveness가 찍히는데, 그게 바로 워치독이 잡아야 하는 대상입니다. 이것의 거울상이 v0.1.454의 반대 방향 수정입니다: 순수 진단 목적의 읽기는 liveness를 찍어선 **안 됩니다**.

### 수정 (Fixed)

- **15분을 넘는 validation이 정체 실패로 보고되던 문제 수정.** 진행 상황이 UI 상태로만 갔고 job으로는 가지 않아서, 테이블별 정확 `COUNT(*)` + MD5 체크섬과 뒤따르는 identity resync를 포함한 실행 전체가 하나의 침묵 구간이었습니다. reap은 되돌릴 수 없으므로(`_mark_done`은 FAILED를 덮지 않습니다) 운영자는 빨간 "Failed" 배지 아래 초록 MATCH 리포트를 보면서 Cut over가 열리지 않는 상태가 됐습니다. 이제 테이블 단위와 **바운드 페이지 단위** 모두에서 보고합니다: 1000만 행 CHECKSUM 테이블 하나가 수천 번의 페이지 왕복이라 그것만으로 창을 넘기므로, 6개 페이징 스캔(소스·타깃 카운트, 양쪽 체크섬, PK reconcile 스트림, orphan 카운트)이 새로 추가한 `Validator.set_page_hook` seam으로 페이지마다 보고합니다.
- **Full Load의 후처리 tail 전체가 침묵이던 문제 수정** — 뷰 재생성, 외래 키 패스, identity resync가 모두 progress drain이 join된 **뒤에** 실행됩니다. 이 tail은 상한이 없습니다: 아직 빌드 중인 부모 인덱스마다 최대 300초(그런 부모 4개면 1200초)에 FK마다 O(행) orphan 사전 게이트까지. 그래서 완전히 성공한 로드가 FAILED로 표시되고 Validation까지 막혔습니다. 이제 외래 키마다, 그리고 빌드 중 인덱스를 폴링할 때마다 보고하며 **정지 요청도 받습니다**(Stop을 눌러도 패스 나머지를 계속 돌던 문제).
- **Full Load의 사전 DDL 패스도 침묵이던 문제 수정** — "drop & reload" 대상 테이블을 순차로 DROP+재생성하는데 테이블마다 새 DSQL 연결과 DDL이 필요하고, 이게 liveness를 담당하는 drain 스레드가 시작되기 **전에** 실행됩니다. 테이블 수백 개면 한 행도 로드하기 전에 창을 넘겼습니다. 이제 재생성한 테이블마다 보고합니다.
- **의도적으로 스로틀된 Full Load가 "응답 없음"으로 reap되던 문제 수정.** 소스 부하 governor의 일시정지가 pause/resume **전환 시점에만** liveness를 보고해서, 지속적인 일시정지 — `max_source_threads_running` 가드의 존재 이유 그 자체 — 가 죽은 워커와 구별되지 않았습니다. 이제 in-process 경로와 샤드 경로 양쪽에서 대기 슬라이스마다 보고하며, drain의 일시정지 리더 카운트를 건드리지 않는 liveness 전용 마커를 씁니다.
- **Full Load의 liveness가 시간이 아니라 행 수 기준이던 문제 수정.** 10,000행이 모여야 flush했는데, 이는 10,000행이 항상 창 안에 들어온다는 가정이었습니다 — 넓거나 LOB이 큰 행에서는 거짓이고(값이 DSQL의 약 1 MiB 한도에 가까우면 배치가 8행 정도로 제한), 총 행 수가 10,000행보다 **적은** 테이블은 테이블 중간 flush가 아예 없어서 침묵 구간이 테이블 로드 전체였습니다. 이제 30초 시간 하한으로도 flush합니다.
- **Schema Conversion apply, Evaluation, cut-over "Apply foreign keys" job도 liveness를 보고하지 않던 문제 수정.** 각각 다른 방식으로 상한이 없습니다 — DDL 문마다 새 IAM 토큰/TLS DSQL 연결, 매우 큰 스키마의 테이블별 소스 리플렉션, Full Load FK 패스와 동일한 O(행) orphan 사전 게이트. 세 개 모두 오브젝트/단계/FK 경계에서 보고합니다.
- **멈춘 쓰기 배치 하나가 Stop을 영구히 막을 수 있던 문제 수정.** DSQL 연결이 `connect_timeout`만 설정했고 소켓 read 타임아웃도 keepalive도 없었습니다 — 그래서 문장 실행 중 소켓이 블랙홀되면(NAT/ENI idle 타임아웃, ENI 소실) `cursor.execute`가 OS 기본값까지 기다리고, drain이 끝나지 않으며, 스레드 풀은 워커 프로세스와 달리 종료시킬 수 없습니다. 이제 PostgreSQL 소스 엔진이 이미 하고 있는 것과 동일하게 TCP keepalive와 `tcp_user_timeout`을 켭니다. `statement_timeout` 대신 keepalive를 고른 것은 의도적입니다: keepalive는 전송 중 데이터가 없을 때만 탐색하므로 정상이지만 느린 문장(큰 keyset 체크섬 페이지)을 끊지 않으면서 **죽은** 피어는 감지해 기존 재연결/OCC 재시도로 넘깁니다. **실제 DSQL 클러스터에 라이브 검증했습니다** — 지원되지 않는 연결 옵션은 유닛 스위트가 초록인 채로 모든 연결을 깨뜨립니다(v0.1.438이 그렇게 출시됐습니다).
- 배치 drain의 `wait(FIRST_COMPLETED)`가 하나의 중단 불가능한 블록 대신 짧은 바운드 대기의 연속이 됐습니다. 배치가 완료될 때까지는 여전히 반환하지 않으므로 bounded-parallelism 보장은 그대로입니다.

### 테스트

- 3786 통과. 뮤테이션 5종 전부 잡힘: heartbeat 프리미티브 무력화, validation의 페이지 seam 제거, 페이저가 훅을 호출하지 않게 하기, FK 패스의 FK별 보고 제거, governor의 슬라이스별 보고 비활성화.

## v0.1.455

### 수정 (Fixed)

- **v0.1.454의 취소 teardown이 워커를 하나도 종료하지 못하던 문제 수정.** `pool.shutdown(wait=False, cancel_futures=True)`를 먼저 호출하고 그 다음에 `pool._processes`를 읽어 멈춘 자식들을 종료하려 했지만, CPython의 `Executor.shutdown`은 마지막에 `self._processes = None`을 **무조건**(두 `wait` 값 모두) 설정합니다. 그래서 루프가 빈 매핑을 돌았습니다. Stop 자체는 여전히 즉시 반환했지만(같은 shutdown이 매니저 스레드를 정리하는 부수 효과 덕분) 워커 프로세스는 계속 살아 있었습니다 — 각자 소스 연결을 붙들고, 사용자가 로드를 멈춘 뒤에도 진행 중이던 배치 하나를 커밋할 수 있었습니다. 이제 자식들을 shutdown **전에** 확보합니다.
  - 단위 테스트가 이걸 숨겼습니다: 직접 만든 풀 더블이 `shutdown` 뒤에도 `_processes`를 채워 둬서, 아무것도 종료하지 않는 teardown이 성공으로 보고됐습니다. 이제 더블이 CPython과 동일하게 동작하고, 별도 테스트가 멈춘 자식을 가진 **실제** `ProcessPoolExecutor`를 돌려 정말로 죽었는지 단정합니다 — 이 파일에서 더블이나 소스 텍스트 단정이 실제 결함을 감싼 세 번째 사례입니다.

## v0.1.454

테스트 맹점 — 멈춘 시계나, 테스트가 스스로 주입한 값을 단정하는 형태 때문에 특정 버그 유형을 **구조적으로** 잡을 수 없던 지점 — 을 파헤쳐 찾은 결함 4건입니다. 같은 방식으로 조사한 2개 영역은 동작이 정상(CLEAN)이었고, 빠진 단정만 채웠습니다.

### 수정 (Fixed)

- **워커가 멈추면 Stop이 끝나지 않던 문제 수정.** 슬라이스된 취소 대기는 grace period 만료를 정확히 감지해 대기를 포기하지만, `break`가 `with ProcessPoolExecutor(...)` 밖으로 그대로 떨어지고 그 `__exit__`이 `shutdown(wait=True)`를 호출하므로 **실행 중인 모든 작업이 끝나야** 반환합니다. 즉 grace period가 방금 포기한 바로 그 워커에서 블록됐습니다(`future.cancel()`은 이미 실행 중인 작업을 취소할 수 없습니다). 결과적으로 job은 RUNNING에 남고 UI는 "finishing the current batch"를 계속 보여주는데 로그는 이미 풀을 정리했다고 주장했습니다. 이제 포기 경로에서 작업 수령을 중단하고 워커 프로세스를 종료하므로 뒤따르는 `shutdown`이 즉시 반환합니다. 기존 테스트는 `inspect.getsource` 부분 문자열만 검사하고 대기를 실행하지 않아 이 블록을 그대로 통과시켰습니다.
- **진단 목적의 메모리 샘플이 "진행"으로 집계되어, 멈춘 Full Load가 절대 reap되지 않던 문제 수정.** 메모리 압박 샘플러가 진행 중 테이블 이름을 `handle.update`(**쓰기** 경로)로 읽었고, `JobManager.apply_update`는 정체 워치독의 liveness 시계인 `last_progress_at`을 무조건 갱신합니다. 그래서 워커가 멈췄는데 메모리만 오르는 Full Load는 행 수가 얼어붙은 채 RUNNING에 무한히 남고 종료 수단도 없었습니다. `JobHandle`에 liveness를 건드리지 않는 읽기 `snapshot()`을 추가하고 샘플러가 그것을 씁니다.
- **Validator의 재연결 예산이 정작 재연결을 보호하지 않던 문제 수정.** `_ReconnectingCursor.execute`의 retry `try:`가 `_live()`(DSQL 연결 팩토리)와 `.cursor()` **뒤에서** 시작했습니다. 그래서 이 예산이 스스로 존재 이유로 적어 둔 실패 — "fresh reconnect가 DSQL 새 연결 rate limit에 일시적으로 걸림" — 이 4번 중 1번, 3.0초 예산 중 0.5초만 쓰고 탈출했습니다. 해당 테이블은 원시 드라이버 메시지와 함께 오류로 보고되고, 재시도가 흡수해야 했던 일시적 사건에 cut-over 게이트가 닫혔습니다.
- **상한 없는 소스 재시도 백오프가 건강한 job을 "stalled"로 오판되게 만들던 문제 수정.** `base * 2**(attempt-1)`에 클램프가 없었고(같은 리포의 `core/occ.py`는 클램프가 있습니다) 두 대기 루프 모두 liveness를 보고하지 않았습니다. 그래서 재시도 예산을 올리면 900초 정체 창보다 긴 대기가 생기고, 워치독이 **의도적으로 기다리는 중인** job을 실패 처리하며 도구가 스스로 선택한 대기를 "응답 없는 소스/타깃 연결" 탓으로 돌렸습니다. 이제 지연에 상한을 두고(`_SOURCE_RETRY_MAX_DELAY_SECONDS`, 정체 창보다 작게) 대기 슬라이스마다 명시적 하트비트를 보냅니다 — 자식 프로세스에서는 진행 큐를 통해(`_HEARTBEAT`) 보내고, drain이 그것을 job 상태를 전혀 바꾸지 않는 liveness 스탬프로 변환합니다.

### 테스트

- 4건 모두 회귀 테스트를 넣고 뮤테이션으로 확인했습니다(7종 전부 잡힘): 풀 teardown 되돌리기, teardown이 기다리게 하기, 샘플러를 쓰기 경로로 되돌리기, 백오프 클램프 제거, 하트비트 제거, 재연결을 retry 밖으로 되돌리기, `snapshot()`이 liveness를 스탬프하게 하기.
- CLEAN으로 판정된 2개 영역(동작은 정상, 커버리지만 없음)에 가드를 넣었습니다:
  - CDC deploy/delete 대기 데드라인은 **실제로 작동합니다**(절대 정착하지 않는 페이크로 검증). 다만 두 대기 모두 폴링마다 하트비트를 보내 정체 워치독을 의도적으로 무력화하므로, **데드라인이 멈춘 대기를 끝낼 수 있는 유일한 장치**입니다 — 그런데 `_monotonic_deadline`/`_deadline_passed`에는 직접 테스트가 없어서 부호나 단위 오류가 "끝나지 않는 job"으로 초록색 통과했을 것입니다.
  - `SourceLoadGovernor`의 TTL 캐시는 **실제로 만료됩니다**. 유일한 TTL 테스트가 시계를 얼려서 "TTL 안에서 캐시"와 "영원히 캐시"를 구분할 수 없었습니다 — 뮤테이션으로 확인: 영구 캐시 뮤턴트에서도 그 테스트는 통과합니다.

## v0.1.453

### 수정 (Fixed)

- **FK 패스가 모든 외래 키마다 "인덱스가 아직 빌드 중 … waited 0.0s"를 남기던 문제 수정.** 경과 시간 타이머가 첫 카탈로그 조회 **전에** 시작했고, 그 조회는 DSQL 왕복(IAM 토큰 + TLS)이라 조회 자체의 지연이 보고된 대기 시간에 들어가 한 번도 기다리지 않았을 때조차 0이 아니었습니다. 호출부는 그 값이 0이 아닌 것을 로그 조건으로 쓰므로 정상 실행에서도 FK마다 한 줄씩 남았고 — 0.0초를 기다렸는데 "아직 빌드 중"이라는 자기모순이며, 이 로그를 넣은 목적(정상 실행에서는 조용할 것)과 정반대였습니다. 실제 FK 6개 실행에서 6줄 중 5줄이 거짓이었습니다. 이제 타이머는 **폴링 대기만** 측정합니다: 먼저 조회하고 상태가 `building`이 아니면 정확히 `0.0`으로 즉시 반환합니다. 진짜 대기(같은 실행의 32.6초)는 그대로 남습니다.
  - 이 헬퍼의 기존 테스트는 전부 `monotonic=lambda: 0.0`(**멈춘 시계**)을 주입했고, 호출부 테스트는 헬퍼 자체를 `("valid", 0.0)`으로 몽키패치해서 실제 타이머가 한 번도 돌지 않았습니다. 새 테스트는 실제로 돌립니다.
- **위 수정을 반박 리뷰하는 과정에서 같은 패스에 함께 넣은 견고화:**
  - 대기 중 일시적인 카탈로그 조회 실패가 더 이상 대기를 중단시키지 않습니다. `unique_index_state`는 모든 예외를 삼키고 `None`을 반환하는데, 루프 조건(`while state == "building"`)이 그것을 "더 이상 빌드 중이 아님"으로 취급했습니다 — 그래서 한 번의 실패로 300초 대기가 폴링 한 번 만에 끝나고 `ADD CONSTRAINT`가 정작 기다리던 인덱스 빌드와 경합했습니다. 이제 알 수 없는 결과는 건너뛰고(이미 빌드 중이었음을 알고 있으므로) 마지막으로 알려진 상태를 유지하므로, 실패 사유가 일반적인 "직접 적용하세요"로 퇴화하지 않고 실행 가능한 상태로 남습니다.
  - 멈춘 부모 인덱스는 참조하는 외래 키마다가 아니라 패스당 **한 번만** 대기합니다. 대기는 FK 단위인데 인덱스는 공유되므로, 한 부모를 참조하는 FK가 N개면 300초 예산을 N배로 쓰고 거의 동일한 로그를 N줄 남겼으며 폴링마다 새 DSQL 연결을 열었습니다.
  - 로그가 더 이상 운영자에게 파이썬 리터럴을 보여주지 않습니다("then it was None"). 각 상태가 외래 키에 어떤 의미인지 설명하는 문구로 렌더됩니다.
  - 헬퍼의 반환 애노테이션이 `Optional[str]`이었지만 실제 반환은 세 곳 모두 `(state, waited_seconds)` 튜플이었습니다.
- **재시도가 자기가 다시 돌리지 않은 테이블의 격리 사유를 지워 버리고, 그 테이블의 복구 동작까지 함께 사라지던 문제 수정.** 에러 로그는 job id로 키가 잡히는데 재시도는 **새** job id로 돌고(job manager가 id 재사용을 거부합니다), 재시도 시딩은 다시 돌리지 않는 청크를 격리 행 **카운트와 함께** 이어받습니다. 그래서 그 테이블들은 드롭된 행 카운트만 있고 사유가 없는 상태로 렌더됐고, v0.1.452의 "Exclude column & reload"가 바로 그 레코드를 조건으로 삼기 때문에 **정작 그 기능이 필요한 테이블에서 버튼이 사라졌습니다** — LOB 초과 테이블 하나를 고치면 나머지가 갇히고 Start over밖에 남지 않았습니다. 이제 `MigrationJob`이 `table_error_job_ids`(테이블 → 그 레코드를 소유한 job id)를 들고 재시도 시점에 채웁니다: 다시 돌린 테이블은 의도적으로 빠져 깨끗한 슬레이트를 얻고, 나머지는 실제로 기록한 job id를 유지하며, 재시도를 반복해도 계보가 합성됩니다. 부모 링크가 아니라 자기완결 형태라 조상 조회가 필요 없고 job 정리(pruning)도 견딥니다. 에러 로그는 append-only를 유지하고 저장 Protocol도 그대로입니다.
- **"N row(s) quarantined and ACCEPTED" 감사 로그가 재시도에서 과소집계되던 문제 수정.** 재시도가 다시 돌리지 않은 테이블만큼 적게 세어, 운영자가 영구 삭제에 동의하는 양을 실제보다 작게 표시했습니다. 이제 같은 계보를 걸쳐 셉니다.
- **복구 동작이 더 이상 에러 로그에 의존하지 않습니다.** 격리 패널이 durable한 청크별 `rows_quarantined`도 조건으로 삼으므로, 인메모리 에러 로그가 사라진 복원 세션에서도 카드를 통째로 숨기지 않고 "Exclude column & reload"를 제공합니다.

## v0.1.452

### 추가 (Added)

- **처음부터 다시 시작하지 않고 대용량 LOB 격리에서 복구: 격리 카드의 "Exclude column & reload".** Aurora DSQL의 값당 약 1 MiB 한도를 넘는 값은 dead-letter 처리되고 테이블은 격리 행을 남긴 채 `DONE`으로 끝나는데, **Oversized LOB columns (optional exclusion)** 체크박스는 로드가 한 번 실행되면 잠깁니다 — 그래서 문제 컬럼을 제외하려면 세션 전체를 버리는 **Start over**밖에 없었습니다. 이제 격리 카드에서 곧바로 복구할 수 있습니다: 해당 테이블의 LOB 컬럼 목록을 띄우고, 격리 사유에 적힌 DSQL 타입과 소스 타입이 일치하는 컬럼을 미리 체크해 두며(`bytea` -> `mediumblob`/`longblob`, `text` -> `mediumtext`/`longtext`), 확인하면 제외를 기록하고 그 테이블만 드롭·재생성한 뒤 다시 로드합니다. 확인 대화상자는 영향을 그대로 적어 둡니다: 해당 컬럼은 모든 행에서 NULL이 되고, 제외는 마이그레이션 전체(CDC 캡처 포함)에 적용되며, 테이블은 드롭 후 재생성됩니다.
- 제외 컬럼 집합이 이미 CDC 파이프라인에 굳어 있거나(싱크가 스트리밍 중이거나 CDC 스택이 `infra` / `running` / `provisioning` / `partial` / `unstable`) 검증된 연결이 없을 때는 버튼을 **숨기지 않고 비활성화하며 사유를 툴팁으로** 보여 줍니다 — 컨트롤이 조용히 사라지면 기능이 없는 것으로 읽히고, 정작 필요한 정보는 그 사유이기 때문입니다. 제외 가능한 LOB 컬럼이 없는 테이블에서는 아예 렌더하지 않습니다.

### 수정 (Fixed)

- **누락된 import가 렌더된 화면의 런타임 `NameError`로 출시되는 일을 막았습니다.** `tests/test_no_undefined_globals.py`가 패키지의 모든 모듈을 import한 뒤 각 함수의 바이트코드에서 `LOAD_GLOBAL` 이름을 훑어, 모듈 전역에도 빌트인에도 없는 이름이 있으면 실패합니다. v0.1.448을 망가뜨린 결함 유형이며, 모듈 import가 성공한다는 것이 호출 지점의 이름이 해석된다는 뜻은 아닙니다.

## v0.1.451

### 수정 (Fixed)

- **Full Load 확인 대화상자가 아예 열리지 못하던 문제 수정(`UnboundLocalError`).** append/drop 라디오는
  프로브한 테이블에 행이 있고 **동시에** CDC가 스트리밍 중이 아닐 때만 생성되는데(싱크가 스트리밍하는
  동안에는 replace가 비활성), 그 변경 핸들러는 "행이 있으면"이라는 더 느슨한 조건에서 연결돼 있었습니다.
  그래서 CDC 스트리밍 중 + 프로브한 테이블에 이미 대상 행이 있는 조합에서는 `reload_choice`가 바인딩되지
  않아 대화상자 **생성 자체가** 예외를 던지고 화면에 나타나지 않았습니다. 테이블 단위 **Reload** 와
  **Retry unfinished tables** 로 도달 가능한 경로입니다. 이제 핸들러의 가드가 라디오 생성 조건과 정확히
  일치합니다.

## v0.1.450

### 수정 (Fixed)

- **Drop & reload가 도구 자신이 만든 외래 키에 막히고, 뷰 탓으로 오진하던 문제 수정.** DSQL은
  `order_items`의 외래 키가 `orders`를 참조하는 동안 `DROP TABLE orders`를 거부하는데, `Full load only`
  실행이 바로 그 FK들을 적재 후 패스에서 생성합니다 — 그래서 이후 **Drop & reload**를 고르면 도구가 만든
  상태에 도구가 막혔습니다. 이제 재생성 경로가 먼저 제거하고 기존 적재 후 패스가 다시 만듭니다. 의존 **뷰**
  패스가 이미 쓰던 pre-drop/recreate 짝과 동일한 구조입니다. 이 마이그레이션의 변환이 소유하고 **부모가
  교체 대상인** FK만 건드립니다(apply 패스와 동일한 `foreign_key_ddls`에서 도출하므로 사람이 만든 제약은
  절대 삭제되지 않고, 카탈로그 조회도 불필요). 교체되는 테이블에 **달려 있는** FK는 `DROP TABLE`이 함께
  가져가므로 조치가 필요 없습니다. 제거는 각각 활동 로그에 기록되며, 제약 이름과 "적재 후 패스가 다시
  만든다"는 사실을 함께 남깁니다.
- **실패 메시지가 원인을 잘못 짚고 실행 불가능한 조치를 안내하던 문제 수정.**
  `dependent_objects_hint`가 `view|materialized view … depends on`만 파싱했기 때문에 DSQL의 실제 DETAIL
  (`constraint fk_order_items_orders on table order_items depends on table orders`)이 폴백으로 떨어져
  "usually a view"라고 뷰를 지목하고 "object browser에서 그 의존 객체를 선택하라"고 안내했습니다 — 외래
  키는 object browser의 항목이 아니므로 실행 불가능하고, 사용자는 그 화면에서 빠져나갈 방법이 없었습니다.
  이제 제약 이름과 그것이 속한 테이블을 명시하고 실제로 가능한 조치(직접 삭제, 또는 Append 선택)를
  제시합니다. 파싱되지 않는 폴백도 더 이상 뷰라고 단정하지 않고 두 원인과 각각의 해결책을 함께 안내합니다.

## v0.1.449

### 수정 (Fixed)

- **BLOCKER: 0.1.448에서 Data Migration 단계가 아예 렌더되지 않던 문제 수정.** 그 릴리스가
  `ui/data_migration/__init__.py`에 `lob_exclusion_lock(...)` 호출을 추가했지만 헬퍼를 임포트하지 않아,
  렌더마다 `NameError: name 'lob_exclusion_lock' is not defined`가 발생하고 Full Load 화면에는
  "Data Migration could not be displayed"만 표시됐습니다. 없는 전역 이름은 함수가 **실행될 때** 비로소
  raise되므로 모듈 임포트는 정상이었고, 이미지가 3개 레지스트리와 라이브 앱 스택 2개에 도달할 때까지
  아무것도 이를 잡지 못했습니다. 0.1.448은 사용하지 마시고 0.1.449로 올리거나 0.1.447에 머무르십시오.

### 추가 (Added)

- **이 결함을 통과시킨 부류 전체를 막는 가드** (`tests/test_no_undefined_globals.py`). 각 모듈을 임포트한
  뒤 모든 함수의 바이트코드에서 `LOAD_GLOBAL`(모듈 수준/빌트인 이름을 읽는 opcode)을 훑어 각 이름이
  실제로 해석되는지 단정합니다. 임포트하지 않은 헬퍼 호출을 **모든 모듈에서**(중첩 함수·컴프리헨션 포함)
  잡아내며, NiceGUI 더블도 렌더링도 새 의존성도 필요하지 않습니다. 실제 결함으로 검증했습니다 — 임포트를
  제거하면 `build_data_migration_screen.<locals>.content: lob_exclusion_lock`으로 실패합니다. 함수 내부
  임포트(이 저장소가 의도적으로 쓰는 지연 임포트 패턴)는 `LOAD_FAST`로 컴파일되어 영향받지 않습니다.
  - 0.1.448 변경을 검증해야 했던 회귀 테스트는 `inspect.getsource`를 썼는데, 이는 소스 **텍스트**를 읽으므로
    임포트가 없어도 통과했습니다. 이제 모듈 네임스페이스를 통해 이름을 해석합니다. 두 릴리스 만에 **두 번째로**
    "헬퍼는 검증하고 호출부는 검증하지 않은" 테스트였고(v0.1.446 커밋 메시지가 첫 번째를 기록), 그래서 이번에는
    변경마다가 아니라 패키지 전체에 기계적으로 적용되는 검사를 넣었습니다.

## v0.1.448

### 수정 (Fixed)

- **외래 키 인덱스 대기가 아무 흔적을 남기지 않아 v0.1.446의 수정을 현장에서 검증할 수 없던 문제 수정.**
  `_wait_for_referenced_unique_index`는 참조 대상 유일 인덱스가 빌드 중인 동안 폴링하면서 로그를 한 줄도
  남기지 않았습니다(활동 로그도, 로거 호출도 없음). 그래서 성공한 실행에서 "대기가 걸려서 인덱스가 준비될
  때까지 FK를 붙잡았다"와 "경합에서 이겼다"를 구분할 수 없었습니다 — 마지막 테이블 적재와 FK 패스 사이
  간격이 어느 쪽이든 ~5.4초로 측정되고, 활동 로그와 CloudWatch 모두 그 구간이 비어 있었습니다. 이제 실제로
  대기가 발생하면 경과 시간과 무엇을 기다렸는지를 담은 INFO 한 줄을 남깁니다. 인덱스가 이미 valid였던
  정상적인 경우에는 아무것도 남기지 않으므로 평범한 실행에 노이즈가 생기지 않습니다. 실패 상세에도 경과
  대기 시간을 넣어, 운영자가 "인덱스 빌드가 느리다, 잠시 뒤 재시도"와 "그런 인덱스가 아예 없다"를 구분할
  수 있게 했습니다 — 둘은 동일한 SQLSTATE를 냅니다.
- **Full Load 화면에서 얼어 있는 oversized-LOB 체크박스가 이유를 설명합니다.** 이 화면은
  `lock_reason=None`을 넘겼고 패널은 `if locked and lock_reason`일 때만 문구를 그리므로, 박스가 **아무 설명
  없이** 얼어 있었습니다 — 그 패널 자신의 주석이 금지한 "조용히 얼어 있는 박스는 버그로 읽힌다" 상태입니다.
  테이블 선택기의 문구도 이 상황을 덮지 못합니다: "다른 **테이블 집합**을 옮기려면 Start over"라고만 하는데,
  컬럼 제외를 잊은 사용자가 바꾸려는 것은 **컬럼**이라 자기 상황에 해당하는 안내로 읽히지 않습니다(탈출구는
  같은데도). 이제 이 경우를 위해 이미 작성돼 있던 LOB 전용 `lob_exclusion_lock` 문구를 사용합니다 — 제외
  컬럼이 이 마이그레이션에 고정된다는 점, 지금 바꾸면 적재된 행과 CDC가 캡처하는 내용이 어긋난다는 이유,
  그리고 바꾸려면 'Start over'라는 것을 함께 설명합니다.

## v0.1.447

### 변경 (Changed)

- **소스를 단일 MySQL 데이터베이스로 스코프할 때 그 데이터베이스 이름이 대상에서 사라지던 문제 수정.**
  Connect에서 `Database`를 지정하면 인벤토리 이름이 **비수식**(`orders`)으로 남아 변환이 `CREATE SCHEMA`를
  만들지 않고 테이블이 DSQL 기본 `public` 스키마에 생성됐습니다. cluster-wide 모드(`Database` 비움)는 항상
  수식했으므로(`ecommerce.orders`), **같은 소스가 필드 하나에 따라 서로 다른 대상 레이아웃**을 만들었고 —
  그 필드의 안내 문구는 이름이 아니라 **범위**를 말합니다 — 차이를 알려주는 곳도 없었습니다. 이제 단일 DB
  모드도 수식하므로 MySQL의 `ecommerce.orders`가 DSQL의 `ecommerce.orders`가 됩니다. 이로써 4가지가 함께
  해결됩니다.
  - `ecommerce.orders`로 쿼리하는 애플리케이션이 컷오버 후에도 그대로 동작합니다(기존에는 `public.orders`로
    고쳐야 했습니다).
  - 데이터베이스 2개를 마이그레이션해도 충돌하지 않습니다 — 기존에는 둘 다 `public`에 들어가 같은 이름의
    테이블이 서로를 덮어썼습니다.
  - **단일 DB 모드의 CDC가 구조적으로 어긋나 있었습니다.** Java 싱크는 항상 대상을
    `<소스 db>.<테이블>`로 도출하는데(`DebeziumEvents.resolveTable`, 그 주석 자체가 스키마를 빼면
    "스트리밍 변경이 조용히 `public`으로 가고 한 테이블이 두 스키마로 쪼개진다"고 경고합니다), 컨트롤
    플레인은 비수식 이름을 넘겼습니다: Debezium의 `table.include.list`가 아무것도 매칭하지 못하고,
    `SinkTopics`는 Debezium이 쓰지 않는 토픽명을 가리키며, 흘러간 레코드는 `public.orders`만 있는 대상에
    `ecommerce.orders`로 기록됐습니다. 기존 E2E/소크는 모두 수식 이름으로 돌았기 때문에 이 경로는 한 번도
    커버되지 않았습니다.
  - 외래 키의 **부모**도 자식과 함께 수식됩니다. 자식만 수식하면 `ecommerce.orders`가 맨 `customers`를
    참조하고, 이는 대상의 기본 `"$user", public` search_path로 해석되므로 orphan 사전 검사가 42P01을
    내며 **모든 외래 키가 건너뛰어지거나**, 이전 비수식 실행의 테이블이 남은 클러스터에서는 낡은
    `public.customers`에 조용히 묶여 죽은 데이터를 기준으로 무결성을 강제했습니다.
- **변경 전에 저장된 세션도 그대로 복원됩니다.** 옛 스냅샷은 비수식 이름을 담고 있어 복원 시 선택이
  해석되지 않고(`TableSelectionError`), 객체별 변환 편집이 고아가 되고, Validation 리포트가 존재하지 않는
  테이블을 가리켰습니다. 이제 복원 시 비수식 이름을 현재 수식 규칙으로 올립니다(인벤토리 + FK 부모, 선택,
  편집된 DDL, Validation 리포트). 이미 수식된 스냅샷과 소스 DB가 기록되지 않은 스냅샷은 건드리지 않습니다.
  이전 빌드가 `public`에 만든 테이블은 **의도적으로 정리하지 않습니다** — 그 배치가 결함이었고 보존할 가치가
  있는 상태가 아니기 때문입니다.

## v0.1.446

### 수정 (Fixed)

- **적재 후 외래 키 패스가 `CREATE INDEX ASYNC`와 경합해 복합 프라이머리 키 부모를 참조하는 외래 키를
  조용히 놓치던 문제 수정.** Full Load가 **재생성**해야 하는 테이블(복합 PK 리키가 대표적)은 보조
  인덱스를 적재 **후에** `CREATE INDEX ASYNC`로 만드는데, 이 문장은 DSQL이 백그라운드에서 빌드하는 동안
  즉시 반환합니다. FK 패스는 몇 초 뒤에 실행되면서 전혀 기다리지 않았기 때문에, 부모의 단일 컬럼
  유일성이 그 async 인덱스에만 의존하는 FK는 `SQLSTATE 42830`(*there is no unique constraint matching
  given keys for referenced table*)으로 실패했습니다. 경합이라 같은 절차가 어떤 실행에서는 통과하고 다음
  실행에서는 FK를 잃었습니다(관측: `6 applied, 0 failed` → `5 applied, 1 failed`, 마지막 테이블 적재와
  실패 사이 5.3초). 데이터 손실은 없지만 참조 무결성이 빠진 채 마이그레이션이 "성공"으로 끝났습니다.
  이제 제약을 추가하기 전에 참조 대상 UNIQUE 인덱스가 valid가 될 때까지 기다립니다.
  - DSQL은 필요한 인덱스가 **없을 때**와 **아직 빌드 중일 때** 동일한 42830을 던지므로,
    `pg_index.indisvalid`로 둘을 구별합니다(새 `unique_index_state()`, 라이브 검증: 빌드 중에는
    `indisvalid=false`, 완료되면 true). **building**은 대기(테이블 크기에 비례하므로 넉넉하되 상한 있음),
    **absent**는 대기가 무의미하므로 즉시 반환, 빌드가 멈춘 경우 상한에서 포기해 실행을 매달아 두지 않습니다.
- **적용하지 못한 외래 키의 이유를 남깁니다.** 운영자가 내려받아 런북에 붙이는 산출물인 활동 로그에는
  "could not be created automatically; apply it manually"라는 고정 문구만 있었고, 실제 예외는 모듈 로거로만
  갔습니다(CloudWatch에도 경고 한 줄뿐, 드라이버 메시지 없음). 이제 SQLSTATE, 드라이버 메시지, 운영자
  관점의 원인(인덱스 빌드 중 vs 유일 인덱스 자체가 없음), 그리고 다시 실행할 `ALTER TABLE … ADD
  CONSTRAINT` 문장을 그대로 담습니다.
- **외래 키가 빠졌는데 `run completed`가 깔끔한 SUCCESS로 읽히던 문제 수정.** 요약에 "N table(s) loaded"만
  있어서 그 줄만 보는 사람은 누락을 놓쳤습니다(이 실패가 참가자 실수로 오해된 경로). 이제 실패가 있으면
  "N foreign key(s) NOT applied"를 덧붙이고, 정상 실행의 문구는 그대로 유지합니다.

## v0.1.445

### 수정 (Fixed)

- **v0.1.444의 CDC 외래 키 게이트가 정작 그 목적의 흐름에서 발동하지 않고 fail-OPEN 되던 문제 수정.**
  대상 조회의 비수식(bare) 이름 분기가 `pg_table_is_visible(c.oid)`로 필터링했는데, 이 값은 연결의
  `search_path`에 의존하고 도구의 DSQL 연결은 기본값 `"$user", public`을 씁니다(search_path를 세팅하는
  곳은 Query Playground뿐). 따라서 대상 테이블이 다른 스키마에 있으면 `[]`로 읽혔고 — 이 리더는 `[]`를
  "카탈로그를 읽었고 이 테이블에는 정말 없음"으로 문서화합니다 — 게이트가 깨끗한 대상으로 판단해 외래
  키가 그대로 강제되는 상태에서 스트리밍을 시작했습니다. 원래의 조용한 데이터 손실 결함이 그대로
  남아 있던 것입니다(순서가 뒤바뀐 자식 행이 `SQLSTATE 23503`으로 영구 격리). 라이브로 확인: 같은
  테이블이 수식 이름으로는 `['fk_child_parent']`, 비수식 이름으로는 `[]`를 반환해 게이트가 차단에서
  통과로 뒤집혔습니다. 이제 비수식 이름은 **모든 사용자 스키마**에서 해석되므로(시스템 스키마 제외 —
  이 모듈이 이미 쓰는 idiom) 세션 상태에 의존하지 않고, 같은 이름이 **여러** 사용자 스키마에서 제약을
  가지면 추측하거나 합치지 않고 `None`(모호 → 차단)을 반환합니다. 제약이 진짜로 없는 테이블은 여전히
  `[]`이므로 평범한 CDC 시작은 막히지 않습니다.
  - 형제 리더들(`target_primary_key_columns`, `target_primary_keys`,
    `target_required_columns_without_default`)도 같은 `pg_table_is_visible` idiom을 쓰지만 같은 방식으로
    영향받지 않습니다: miss가 `None`(unknown)으로 떨어지며 "없음"을 적극적으로 주장하지 않습니다. 다만
    search_path 밖의 비수식 이름에서는 정보를 잃으므로, 이들의 호출자가 Full Load의 recreate/append
    판단을 좌우하는 만큼 수정 릴리스에서 바꾸지 않고 별도 후속 과제로 기록했습니다.

## v0.1.444

### 수정 (Fixed)

- **`Full load only` 실행이 남긴 외래 키 때문에 뒤따르는 CDC가 행을 조용히 버리던 문제 수정.**
  Full Load의 적재 후 패스는 세 가지 CDC 신호 중 하나라도 켜져 있지 않으면 보존 외래 키를 적용하고
  VALIDATE까지 하는데, `Full load only` 실행에서는 세 신호가 모두 꺼져 있습니다 — 적재 시점에는 CDC가
  따라올지 알 수 없기 때문입니다. 그 뒤 같은 세션을 `CDC only`로 바꿔 스트리밍을 시작하면, 싱크가 여러
  태스크에 걸쳐 부모-자식 순서 보장 없이 변경 레코드를 적용하므로 자식 행이 부모보다 먼저 도착해
  `SQLSTATE 23503`으로 거부되고 **영구 격리(DLQ)** 됩니다. 23503은 싱크의 일시적 오류 집합에 없어
  재시도가 없고, 태스크는 죽지 않고 오프셋만 전진합니다. 즉 아무것도 요란하게 실패하지 않은 채 행이
  사라지며, 경합이라 같은 절차가 통과(`Quarantined 0`)하기도 하고 유실되기도 했습니다. 도구가 문서화한
  모델("Aurora DSQL에는 컷오버에서만 재생성하며, 복제 중에는 절대 만들지 않는다")과도 정면으로
  충돌했습니다. 이제 CDC 시작이 대상을 먼저 검사하고 강제된 외래 키가 있으면 거부합니다.
  - Start CDC 대화상자가 이벤트 루프 밖에서 대상의 `pg_constraint`를 읽어 무엇이 막고 있는지 정확히
    이름을 대고 이유를 설명하며 Start를 비활성화합니다.
  - **Remove foreign keys** 동작은 이 마이그레이션의 변환이 렌더링한 제약만 삭제합니다
    (`(테이블, 제약 이름)` 쌍으로 매칭 — 사용자가 만들었고 도구가 되돌릴 수 없는 제약은 절대 건드리지
    않음). 각 삭제를 활동 로그에 기록하고, 스트림이 드레인된 뒤 컷오버의 기존 멱등 "Apply foreign
    keys" 단계가 다시 만듭니다.
  - 무엇이든 생성되기 직전 작업(job) 본문에서 같은 검사를 반복하므로 대화상자를 거치지 않는
    **Retry CDC** 경로도 커버됩니다.
  - 감지는 **fail closed**입니다: 카탈로그를 읽을 수 없으면 차단으로 간주합니다 — 읽지 못한 대상을
    "외래 키 없음"으로 보고하면 이 게이트가 존재하는 바로 그 상황에서 문이 열리기 때문입니다.

## v0.1.443

### 변경 (Changed)

- **복합 키 경고의 심각도를 하나로 통일.** v0.1.442에서 낡은 "Not yet supported with CDC." 문구를
  고쳤지만 그 자리에 안심 표현("CDC handles this automatically")을 넣었는데, 헤더가 명령형인
  ("Queries must use the new composite key after cutover") 호박색 경고 박스 안에서 어색하게 읽히고
  사용자가 실제로 해야 할 행동을 희석했습니다. 이제 같은 사실을 그것이 함의하는 의무로 서술합니다 —
  변경 레코드가 복합 키로 키잉되므로 키 컬럼을 하나라도 캡처에서 제외하면 해당 테이블의 복제가
  멈춥니다. 톤은 `info`가 아니라 `warning`을 유지합니다: IDENTITY 옵션의 권고성 안내("gap과 느슨한
  순서를 예상하라")와 달리, 복합 키 선택은 **필수** 애플리케이션 변경과 DSQL의 하드 불변성 제약을
  발생시키고 둘 중 하나만 무시해도 cutover 후 애플리케이션이 깨집니다.

## v0.1.442

### 수정 (Fixed)

- **복합 키 경고의 "CDC 미지원" 문구 수정.** Schema Conversion에서 "Composite key"를 고르면 경고 마지막에
  "Not yet supported with CDC."가 붙었습니다. v0.1.64에 이 옵션이 처음 들어갔을 때는 사실이었지만 이후 복합 키 CDC가
  구현됐습니다 — `composite_key_columns_for_cdc()`가 Debezium에게 타깃 복합 키로 각 변경 레코드를 키잉하도록
  지시(`message.key.columns`)하므로 싱크의 `ON CONFLICT`/`DELETE`가 싱크 수정 없이 일치합니다. 이제 실제 제약을
  안내합니다: column exclude list로 키 컬럼을 캡처에서 빼지 않는 한 자동으로 동작합니다(CDC 시작 시 이미 게이트하는
  유일한 전제조건).
- **Amazon Bedrock이 모든 요청을 거부하는 상황에서 AI Assist가 정상 동작하는 것처럼 표시되던 문제 수정.**
  앱은 AI의 *의도*만 모델링하고 *능력*은 저장하지 않았습니다. `ai_assist.enabled`(옵트인)는 세션에
  저장·복원되지만, Bedrock 사전 점검 성공 여부는 Connect 카드 안의 페이지-로컬 dict에만 있었습니다.
  모든 AI 어포던스와 여정 헤더 다이어그램이 선호도만 읽었기 때문에, 복원된 세션은 초록색
  "AI assist: On" 칩과 활성 AI 버튼을 표시하면서 실제 응답은 "access to Amazon Bedrock InvokeModel
  was denied"로 실패했습니다. 이제 AI 능력을 세션 상태(`ai_verified`)로 두고, 단일 진실 공급원
  `ai_availability()`를 UI 전체가 참조합니다.
  - 헤더 칩이 정직한 3가지 상태를 가집니다 — 사전 점검을 통과한 뒤에만 초록 **"AI assist: On"**,
    활성화됐지만 미검증이면 중립 **"AI assist: On (unverified)"**, 거부가 관측되면 황색
    **"AI assist: unavailable"** (소스/타깃 노드가 복원-미검증 엔드포인트에 쓰는 "reconnect"와 동일 의미).
  - 실제 `ACCESS_DENIED` 응답을 폐기하지 않고 **기록**하므로, 첫 실패 직후 헤더와 각 단계의 AI 버튼이
    스스로 교정되고, 각 단계 어포던스는 실패만 하는 동작을 제공하는 대신 이유와 함께 비활성화됩니다.
    일시적 실패(스로틀/네트워크)는 의도적으로 래치하지 않습니다.
  - 토글·Bedrock 모델·리전, **그리고 AWS 프로필**을 변경하면 이전 검증 결과가 무효화되므로,
    `bedrock:InvokeModel` 권한이 없는 프로필로 바꿔도 초록 "Verified" 배지가 남지 않습니다.
- **복원된 세션이 AWS 자격증명 신원을 조용히 바꾸지 않도록 수정.** `aws_profile`(자격증명이 아닌 프로필
  *이름*)은 스냅샷에 없는데 `ai_assist.enabled=True`는 있었기 때문에, 명명된 프로필로 AI가 잘 동작했던
  세션이 복원 후 환경 자격증명 체인으로 Bedrock을 호출했습니다 — 위 AccessDenied의 가장 유력한 원인.
  이제 프로필을 저장하고 가장 먼저 복원하며, 변경 감지 서명에도 포함합니다.
- **AI Assist를 끄면 즉시 저장됩니다.** Connect 화면의 어떤 동작도 스냅샷 훅을 호출하지 않아서,
  AI를 끄고 화면 이동 없이 새로고침하면 예전 AI-ON 스냅샷이 다시 적용되어 조용히 재활성화됐습니다.
- **화면을 이동했다가 돌아오면 "Verified" 배지가 사라지던 문제 수정.** 사전 점검 결과가 Connect
  렌더마다 새로 만들어지는 클로저에 있었는데, 이제 세션에 저장되어 검증 상태가 유지됩니다.

## v0.1.441

### 추가 (Added)

- **Full Load: "Reader shards per large table"를 Settings knob으로 노출 (기존 env 전용).** 대형
  단일 정수-PK 테이블은 per-row 타입변환으로 CPU-bound인 **단일 리더**가 읽어 코어 하나에서 정체 →
  하나의 거대 테이블이 지배하는 마이그레이션이 단일 코어 속도에 묶임. Reader 범위 샤딩(K개 리더가 겹치지
  않는 PK 구간 병렬 읽기)은 이미 있었지만 `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` env로만 설정 가능해
  브라우저 운영자에게 안 보였음. 이제 Settings "Full Load" 그룹에 Tables in parallel / Batches per
  table / Rows per batch와 함께 노출(기본 `1`=off, 범위 1–8). 8M행 로드에서 **K=4일 때 ~3.8×** 실측.
  단일 정수-PK + 샤드 최소 행수 이상 테이블에만 적용; 소스 읽기 동시성 상승(총 소스 리더 = tables-in-
  parallel × 이 값), 소스 커넥션 상한으로 clamp; 다음 Full Load 실행부터 적용.

## v0.1.440

### 변경 (Changed)

- **문구를 source-agnostic하게 정리.** 이제 MySQL뿐 아니라 PostgreSQL 소스도 마이그레이션하므로,
  소스가 MySQL 전용인 것처럼 읽히던 사용자 노출 문구를 중립화했습니다: CloudFormation 파라미터
  라벨/설명(예: "Source MySQL port" → "Source DB port [MySQL 3306 / PostgreSQL 5432]",
  "MySQL source (optional)" → "source (MySQL/PostgreSQL, optional)"), CLI `--help` 설명, 컷오버 UI
  문구("… 소스 데이터베이스를 DSQL로"), CDC 소스 시크릿 설명, 각종 주석/독스트링. 실제 MySQL 전용
  참조는 그대로 둡니다(MySQL→PostgreSQL Query Converter, binlog/GTID CDC 스텁, MySQL-JDBC 오류
  시그니처, MySQL grant 이름, source-aware 분기의 MySQL 브랜치). 배포된 리소스 이름(플러그인 버킷,
  CDC 시크릿 이름, 앱/빌드 CloudFormation 스택, ECR 이미지 repo), `mysql-dsql-migrator` CLI 명령,
  Python 배포 패키지 이름은 의도적으로 그대로 둡니다 — 이들 리네이밍은 라이브 배포를 깨뜨리는 조율된
  마이그레이션이라 보류합니다.

## v0.1.439

### 변경 (Changed)

- **CDC 스택 이름을 source-neutral(`dsql-cdc-`)로, 하위호환 유지.** CDC CloudFormation 스택
  접두사가 `mysql-dsql-cdc-`였는데, 이제 PostgreSQL 소스도 마이그레이션하므로 오해의 소지가
  있었습니다. 정규 접두사를 `dsql-cdc-`(기본 스택명 `dsql-cdc-stack`)로 바꾸고, 레거시
  `mysql-dsql-cdc-` 접두사도 계속 완전히 허용해 **기존 배포가 그대로 동작**합니다: 스택명 검증이
  두 접두사 모두 수용, 계정 전역 CDC 스택 discovery가 둘 다 매칭(이미 배포된 `mysql-dsql-cdc-*`
  스택을 여전히 찾아 adopt 제안 — 고아화 안 됨), 저장된 세션 이름은 그대로 복원, 앱 스택과
  EC2 호스트의 `CdcDeployRole` IAM 정책이 모든 리소스 ARN을 두 계열 모두로 스코프. 신규 스택은
  중립 접두사로 생성되며, suffix-only UI 필드도 `dsql-cdc-`를 표시합니다.

### 수정 (Fixed)

- **개발/E2E 하니스: `scripts/compare_rows.py`가 PostgreSQL 소스 지원**(`SOURCE_TYPE=postgres`) —
  기존엔 MySQL 전용(PyMySQL + `constraint_name='PRIMARY'` PK 탐지 + backtick 인용)이라 PG 소스
  컷오버 체크가 "SOURCE MISSING" 오탐을 냈습니다. 이제 psycopg로 연결, PK를 이식성 있는 표준
  SQL(`constraint_type='PRIMARY KEY'`, 양 엔진에서 정확)로 탐지, 식별자를 엔진별로 인용합니다.
  이 과정에서 드러난 잠복 버그 2건도 수정: `.env` 값이 명시적 환경변수를 덮어썼던 문제(이제
  os.environ 우선, 다른 하니스와 일치)와 소스 비밀번호가 그 우선순위를 우회하던 문제.
  `scripts/cdc_consistency_check.py`도 수정을 상속받아 PG 소스에 backtick 인용을 하지 않습니다.
  (하니스 한정 — shipped된 dialect-aware Validation이 항상 권위 있는 PG 컷오버 판정이며 영향
  없음.)

## v0.1.438

### 수정 (Fixed)

- **회귀: DSQL 타깃 연결이 아예 실패 (`lc_numeric` 미지원).** v0.1.435에서 Validation 체크섬의
  소수점을 로케일 독립적으로 만들기 위해 Aurora DSQL 연결의 startup 옵션에 `-c lc_numeric=C`를
  추가했으나, **DSQL은 `lc_numeric`을 startup/세션 파라미터로 거부**합니다
  (`FATAL: setting configuration parameter "lc_numeric" not supported`). 그래서 라이브
  클러스터에 대해 도구의 *모든* DSQL 연결이 실패했습니다 — Test target connection, Full Load,
  Validation, Cut over 전부. 유닛 스위트는 인메모리 DSQL 더블이 연결 옵션을 검증하지 않아 놓쳤고,
  라이브 연결 E2E 프로브로 발견했습니다. 이제 해당 옵션을 제거했습니다(TimeZone / DateStyle /
  IntervalStyle은 유지 — DSQL이 수용, 라이브 검증). 또한 불필요했습니다: 체크섬의 숫자 마스크가 이미
  리터럴 `.`을 사용(`to_char`의 로케일 인식 `D`가 아님)하므로 소스와 타깃이 소수점에서 일치합니다.
  PostgreSQL *소스* 연결은 계속 `lc_numeric=C`를 고정합니다(실제 PostgreSQL은 지원).

## v0.1.437

### 수정 (Fixed)

- **Cut over: 실패 표면화 + 게이팅 수정 (MySQL·PostgreSQL 소스)** (리뷰에서 발견 — identity/시퀀스
  sync와 FK 적용 *메커니즘 자체*는 정확·엔진 일관, 라이브 PostgreSQL 16 재현; 아래는 컷오버 화면이
  실제와 달리 "준비됨/완료"로 읽히지 않게 하는 수정):
  - **실패한 identity 시퀀스 sync가 더 이상 초록 "advance 불필요"로 표시되지 않음.** "Sync identity
    sequences" 단계에서 연결/토큰/카탈로그 실패가 빈 결과로 삼켜져 성공처럼 표시됐고, 이는 컷오버 후
    duplicate-key 충돌로 이어지는 false-ready였습니다. 이제 빨간 "do not cut over yet" 알림으로
    표면화(읽을 수 없는 테이블도 조용히 스킵하지 않고 보고).
  - **컷오버 준비 게이트가 record-reconciliation 경고를 소비.** record reconcile가 요청됐으나 어느
    테이블에도 실행되지 못한(전부 비정수/복합 PK) 기본 row-count 런이 clean "cut over 준비됨"으로
    표시됐는데, 이제 soft-block으로 CHECKSUM 재실행을 안내(매 행 값 비교하는 CHECKSUM 모드는 clean
    유지).
  - **컷오버 "Apply foreign keys"가 이제 CDC drain 확인을 요구.** CDC 마이그레이션에서는 소스 쓰기
    freeze + 스트림 drain을 확인하기 전까지 버튼 비활성 — 스트림 중 강제 FK 적용은 out-of-order 싱크
    쓰기를 dead-letter(`SQLSTATE 23503`).
  - **"I've cut over to DSQL"가 이제 지연된 FK 적용에 게이트됨.** 보존 FK가 대기 중인 CDC
    마이그레이션에서는 최종 확인이 soft-block("강제 FK 없이 진행" opt-out 제공)돼, FK 강제가 조용히
    누락된 채 타깃이 live로 표시되지 않습니다. Full-Load 컷오버도 로드 중 skip/실패한 FK를
    표면화/재제안합니다.
  - 소규모: 오래된 "identity sync 실패" 알림이 새 validation 런에서 잔존하지 않음; "Sync identity
    sequences" 버튼이 pending 카운트를 표시하고 advance 대상 없으면 숨김(FK 버튼과 대칭); validation
    런 중 실패한 자동 identity-sync가 결과 패널에도 표면화(활동 로그뿐 아니라); AI 어시스턴트 컷오버
    facts가 실제 advance된 시퀀스 수를 보고(기존 항상 "0 tables").

## v0.1.436

### 수정 (Fixed)

- **CDC 파이프라인 수정 (MySQL·PostgreSQL 소스)** (Debezium 소스 설정 + 커스텀 Java DSQL 싱크 +
  컨트롤플레인 리뷰에서 발견 — 파이프라인 핵심(멱등 upsert·타입 변환·transient/DLQ 분류·delete/
  tombstone·gapless 핸드오프)은 이미 견고·엔진 일관):
  - **PostgreSQL CDC start가 non-in-VPC 호스트에서 토픽/오프셋 셋업을 조용히 스킵하던 문제.**
    PG cdc-stack은 항상 `SeedMode=External`로 생성되는데 Start는 호스트 seed-mode 설정을 넘겨서,
    External이 아닌 호스트에선 in-process 토픽/오프셋 사전준비가 스킵돼 PG CDC가 스트리밍되지
    않았습니다. 이제 Start가 SeedMode를 **소스 엔진**(PostgreSQL ⇒ External)에서 유도(인프라와
    일치)하고, 호스트가 MSK에 못 닿으면 크게 경고합니다.
  - **PostgreSQL 재키 테이블(`COMPOSITE_KEY` 변환)이 DELETE를 조용히 잃던 문제.** 재키가 비-PK
    컬럼을 앞에 붙이면 PG `REPLICA IDENTITY DEFAULT`는 DELETE before-image에 소스 PK만 실어서
    싱크가 재키 delete를 만들 수 없어 유실됐습니다. 이제 해당 테이블만 publication 생성 시
    `REPLICA IDENTITY FULL`로 설정(정확히 그 문장만 allowlist)하고 사전 안내. MySQL은 binlog
    before-image가 전체 행이라 영향 없음.
  - **PostgreSQL의 미변경 TOAST 비문자열 값(예: `numeric`) UPDATE가 placeholder로 덮어쓰던 문제.**
    이제 PG 소스 커넥터에 Debezium `ReselectColumnsPostProcessor`를 활성화해 unavailable 값을 PK로
    재조회 후 after-image 방출(진짜 `SET col = NULL`은 보존; 싱크 변경 없음).
  - **DSQL 싱크가 이제 행 수뿐 아니라 바이트로 write 트랜잭션을 제한.** wide/JSON 다량 3000행 청크가
    DSQL 10 MiB/txn을 초과해 느린 행-단위 fallback으로 붕괴할 수 있었는데, 이제 ~8 MiB 초과 시에도
    청크를 분할(Full Load와 동일). (적용하려면 **cdc-stack Delete + Deploy** 필요 — MSK Connect
    커스텀 플러그인은 불변; 번들 싱크 플러그인 재빌드 + `PLUGIN_VERSION` v38.)
  - **MySQL "Start CDC" 버튼(automatic 모드)이 이제 seedable binlog file:position을 요구**(아무
    좌표가 아니라) — GTID-only watermark는 Manual/`REPLICATION CLIENT` 부여로 유도, seed 불가한
    start를 막음.

## v0.1.435

### 수정 (Fixed)

- **Validation(Step 4) 수정 (MySQL·PostgreSQL 소스)** (체크섬/count/reconcile/orphan SQL을 라이브
  PostgreSQL 16에서 재현한 리뷰에서 발견 — 체크섬 값 렌더링 패리티와 orphan MATCH-SIMPLE 시맨틱은
  이미 견고·엔진 일관):
  - **record reconcile가 요청됐지만 어느 테이블에도 적용되지 못한 row-count 런이 더 이상 "레코드
    검증된 clean pass"로 오보되지 않음.** reconcile은 단일-정수 PK에서만 실행되는데, all-UUID/
    all-복합-PK 스키마(PG에서 흔함)는 모든 테이블에서 스킵되면서도 리포트가 "reconciliation turned
    off"로 표기하고 cut-over 판정이 초록이라, 기본 row-count 모드에서 count 같고 행 다른 발산이
    **조용한 false match**로 컷오버를 허용할 수 있었습니다. 이제 "off"/"실행됨"/"요청됐으나 전부
    부적격"을 구분하고, row-count 모드에서 마지막 경우는 판정을 경고로 강등("row count는 맞지만
    레코드 미검증 — CHECKSUM 모드로 재실행"). CHECKSUM 모드는 매 행을 값 비교하므로 정직한 caveat와
    함께 초록 유지.
  - **orphan/FK 프리게이트가 이제 단일-정수-PK 자식에 대해 keyset 페이징**(COUNT/checksum처럼) →
    대규모 자식에서 ~300s 단일 트랜잭션 한도 위험 제거; 무경계 단일 스캔은 복합/누락 PK fallback으로만
    유지. 페이지 카운트는 전체 PK 윈도우를 돌면서 orphan 술어를 FILTER로 적용해 경계가 non-orphan
    행 위로도 전진(라이브 PG16 검증).
  - **다운로드 텍스트 리포트가 row-count 모드(기본)에서 "Data identical" 과잉 주장 안 함** — "Row
    counts match"로 표기하고 "Data identical"은 CHECKSUM 모드 전용(UI와 일치); reconcile 못 한
    테이블도 각주로 공개.
  - **체크섬 numeric 렌더링이 locale 독립** — `to_char` 마스크가 locale 민감한 소수점(`D`)을 써서
    DSQL 연결의 `lc_numeric`이 소스와 다르면 잠재 false-mismatch였는데, 이제 리터럴 `.` 사용. DSQL
    타깃 연결도 `DateStyle`/`IntervalStyle`/`lc_numeric`을 (TimeZone뿐 아니라) 소스와 동일하게 pin해
    DATE/INTERVAL/NUMERIC 체크섬 텍스트가 role/엔진 기본값과 무관하게 동일 렌더.

## v0.1.434

### 수정 (Fixed)

- **Full Load 데이터 경로 수정 (MySQL·PostgreSQL 소스)** (keyset 리더 + 배치 로더를 실제로 돌린
  리뷰에서 발견 — 핵심 keyset·배치 적재 계층은 이미 견고·엔진 일관, 아래는 잔여 이슈):
  - **PostgreSQL `interval`/`jsonb` 기본키: keyset 페이지네이션이 행을 조용히 누락/중복.** keyset
    `ORDER BY`가 같은 이름의 text-cast SELECT alias(텍스트 순서)로 해석되는데 `WHERE` 경계는
    네이티브 타입으로 비교 → 순서 불일치로 페이지가 어긋남. 이제 `ORDER BY`가 각 기본키 참조를
    테이블 정규화해 네이티브 컬럼으로 강제(경계와 일치). 라이브 PostgreSQL 16으로 입증: 구 코드는
    interval-PK 4행 중 2행만 반환, 수정 후 4행 전부를 정확히 한 번씩 반환.
  - **PostgreSQL 샤드 "Drop & reload"(REPLACE) 로드가 secondary 인덱스를 전혀 생성 안 함.**
    멀티프로세스 샤드 경로(PG shared-snapshot)가 빈 타깃을 재생성하면서 인덱스 DDL을 버렸고, 샤드
    로드는 로드-후 인덱스 패스를 안 돌려서 리더 샤드로 재적재된 대형 PG 테이블이 조용히 인덱스
    없이 끝났습니다. 이제 테이블의 모든 샤드가 성공한 뒤 bounded `create_indexes` 패스로 1회 생성
    (비샤드 경로와 동일한 `CREATE INDEX ASYNC`/retry).
  - **배치 바이트 캡이 멀티바이트 텍스트 과소계산** (CJK/이모지): 배치 크기를 코드포인트 수로
    추정(UTF-8 바이트 아님)해 텍스트 다량 배치가 DSQL 10 MiB/txn 한도를 초과할 수 있었습니다. 이제
    UTF-8 바이트로 계산해 한도 아래에서 flush.
  - **인프로세스 source-drop 재시도가 처음부터 재적재.** 소스 읽기가 raise될 때(로드 중 Aurora
    페일오버 등) resume watermark가 저장되지 않아 재시도가 이미-커밋된 배치를 다시 씀. 이제 raise
    경로에서도 완료-프리픽스 watermark를 저장 — 소스 재읽기는 여전히 fail-safe, 중복 재쓰기
    (OCC/왕복)만 절약.

## v0.1.433

### 수정 (Fixed)

- **Schema Conversion: MySQL·PostgreSQL 소스의 생성 DDL / DEFAULT 값 결함** (컨버터를 실제로
  돌려 생성 DDL을 sqlglot·Aurora DSQL `dsql_lint`·라이브 PostgreSQL 16으로 검증한 리뷰에서 발견).
  타입 *스펠링*은 이미 정확했고, 아래 DEFAULT/identity/interval 이슈 — 대부분 **apply 시 거부**
  또는 **조용한 손실**이며 Schema Conversion 경고 없음 — 을 수정:
  - **PostgreSQL `interval(N)`** 이 파싱 불가한 `INTERVAL 6`으로 방출(DSQL apply 거부)되던 문제 —
    이제 fields-qualified뿐 아니라 모든 interval에서 precision 수식어를 제거 → `INTERVAL`.
  - **MySQL `BIT` 컬럼의 `b'…'`/`x'…'`/`0x…` DEFAULT** 가 정수 컬럼에 비트-문자열 리터럴로 방출돼
    DSQL이 거부 — 이제 리터럴을 정수값으로 파싱(`b'101'`→`5`, `0xff`→`255`).
  - **PostgreSQL `serial`/`IDENTITY` 기본키**의 자동생성이 조용히 소실되던 문제(PG 경로가 identity
    컬럼을 설정 안 해 PK 전략 미적용) — 이제 `enrich`가 `nextval(…)`/`attidentity` PK 컬럼을 표시해
    IDENTITY/UUID/KEEP 전략(및 핫파티션 권고)이 MySQL처럼 적용됨.
  - **MySQL 제로/정수 시간 default** (`'0000-00-00'`, `'0000-00-00 00:00:00'`, date/timestamp
    컬럼의 `DEFAULT 0`)가 DSQL 거부 DDL을 방출 — 이제 MANUAL 경고와 함께 드롭.
  - **MySQL `BINARY`/`VARBINARY` hex default** (`0x…`)가 `bytea` default로 거부 — 이제 바이트
    동일한 `'\x…'` 리터럴로 방출(bytea의 bit-string은 경고와 함께 드롭).
  - **PostgreSQL 소스가 컬럼 DEFAULT를 전부 드롭**(MySQL은 보존)하던 불일치+조용한 손실 —
    `build_pg_source_ddl`이 이제 소스 default를 담음(`read="postgres"` 재파싱이 DSQL 유효 SQL로
    정규화, 예: `now()`→`CURRENT_TIMESTAMP`), 생성 컬럼·identity `nextval`은 제외.
  - **인덱스 24개 초과** 시 전부 방출돼 24번째+ `CREATE INDEX ASYNC`가 apply에서 실패(54000)하던
    문제 — 이제 초과분을 **omit**하고 경고에 이름 나열(>8 key-column omit 정책과 일관).
  - **생성된 `COMPOSITE_KEY` 유니크 인덱스명 63바이트 초과**(DSQL이 조용히 잘라냄)를 이제 식별자
    길이 경고에 포함.
  - **MySQL `UTC_DATE()` default** 가 세션 TZ 의존 식으로 매핑(비-UTC 세션에서 off-by-one)되던
    것 — 이제 instant 기반(`(now() AT TIME ZONE 'UTC')::date`).

## v0.1.432

### 수정 (Fixed)

- **외래 키 참조 액션 엣지 케이스** (FK 재생성 경로 크로스엔진 리뷰에서 발견 — 핵심
  `ADD CONSTRAINT ... NOT VALID` 경로는 MySQL·PostgreSQL 소스 간 일관됨; 아래는 잔여 엣지):
  - **PostgreSQL 15+ 컬럼리스트 참조 액션**(`ON DELETE SET NULL (col)` / `SET DEFAULT (col)`)이
    조용히 `NO ACTION`으로 강등되던 문제 — 괄호 안 컬럼 부분집합이 허용-액션 검사를 통과 못 해
    누락됐습니다. Aurora DSQL/PostgreSQL-16이 표현 못 하는 그 부분집합을 이제 벗겨내고 기본 액션
    (`SET NULL` / `SET DEFAULT`)을 방출합니다.
  - **`RESTRICT`가 이제 소스 엔진과 무관하게 동일하게 렌더링됩니다.** MySQL 소스는 `RESTRICT`를
    복원할 수 없고(`SHOW CREATE TABLE`이 생략 → 이미 `NO ACTION`처럼 보임), PostgreSQL 소스는
    보존해서 논리적으로 같은 FK가 소스별로 달랐습니다. 이제 두 엔진 모두 `RESTRICT`를
    `NO ACTION`으로 정규화합니다(`NOT VALID` DSQL 타깃에서 기능 동등: 즉시 vs 지연 검사).
  - **cut over "대기 중 외래 키" 카운트가 더 이상 과다 계상하지 않습니다.** 모든 소스 FK를 셌는데
    (UNSUPPORTED로 변환돼 적용되지 않는 테이블의 FK 포함), 이제 apply 패스가 순회하는 것과 동일한
    렌더링된 `ADD CONSTRAINT` DDL을 세므로 실제 생성 수와 일치합니다.

## v0.1.431

### 수정 (Fixed)

- **MySQL 소스 introspection 엣지 케이스** (PG에 적용한 같은 리뷰를 MySQL 경로에도 — MySQL
  경로는 이미 견고했고, 남은 잔여 이슈만 수정):
  - **일반 컬럼 + 표현식 key-part 혼합 복합 인덱스**(MySQL 8.0.13+, 예:
    `UNIQUE KEY (tenant_id, (lower(email)))`)**가 조용히 일반 컬럼만의 더 좁은 인덱스로
    방출**되던 문제 — UNIQUE면 유일성 의미가 바뀜(async 빌드 실패 가능). SQLAlchemy가 반영 시
    표현식 key-part를 버리므로, `enrich_index_types`가 이제 반영된 컬럼 수와
    `information_schema.STATISTICS`의 실제 key-part 수를 비교해 그런 인덱스를 expression
    인덱스로 표시(경고, 잘못된 좁은 제약으로 방출 안 함).
  - **테이블/DB 스코프 SELECT 권한 시 비차단 알림.** 권한 체크가 'SELECT' 토큰만 있으면
    통과했지만 `SHOW FULL TABLES`/`SHOW SCHEMAS`는 권한 필터링되므로, 스코프 밖 테이블/DB가
    인벤토리에서 조용히 빠졌습니다. 새 비차단 `SELECT_GRANT_SCOPE` 체크가 SELECT가 스코프
    한정(`*.*` 아님)일 때 경고해, 마이그레이션 대상 전부를 볼 수 있는지 확인하도록 안내합니다.
  - **MySQL 8.0 role로만 부여된 SELECT가 더 이상 Full Load를 하드 차단하지 않음** — plain
    `SHOW GRANTS`가 role 권한을 확장하지 못하므로, 거짓 "SELECT 없음" 실패 대신 비차단 경고로
    다운그레이드.
  - **`SHOW CREATE` 불가한 뷰 하나가 전체 introspection을 중단시키던 문제** — 실패한 뷰는
    스킵(best-effort)하고 나머지 인벤토리는 정상 조립.
  - **63바이트 식별자 길이 경고가 이제 테이블·스키마명도 검사**(컬럼/인덱스명뿐 아니라) —
    Aurora DSQL/PostgreSQL은 63바이트 초과 식별자를 잘라내므로(조용한 충돌 가능).

## v0.1.430

### 수정 (Fixed)

- **PostgreSQL introspection이 스키마 객체를 더 이상 조용히 누락/오독하지 않습니다.** PostgreSQL
  17/18 검증을 계기로 진행한 리뷰에서 PG 소스 introspection 결함 묶음(모두 이전엔 **silent** —
  오류·경고 없이 잘못되거나 불완전한 `SourceInventory`)을 발견해 수정했습니다:
  - **`pgapp`/`pgdata` 같은 사용자 스키마가 조용히 제외되던 문제.** `_user_schemas`가 SQLAlchemy의
    `get_schema_names()`(필터 `nspname NOT LIKE 'pg_%'`, `_`가 **언이스케이프**라 임의의 한 글자
    매치)에 의존해, `pg`+한 글자로 시작하는 스키마가 전부 누락되어 그 테이블들이 introspection·
    마이그레이션에서 빠졌습니다. 새 `SourceDialect.list_schemas` 훅으로 PG 다이얼렉트가 `pg_namespace`를
    **이스케이프된** 언더스코어로 직접 열거해 진짜 시스템/temp 스키마만 제외합니다.
  - **`enrich`가 대상 스키마를 무시 → 교차 스키마 컬럼 오염.** `pg_attribute` 조회가 반영 중인
    스키마로 스코핑되지 않아, 동명 테이블이 있는 다중 스키마 소스에서 **다른 스키마의** 컬럼
    타입/생성컬럼 플래그를 가져올 수 있었습니다(last-wins). 이제 반영 스키마로 스코핑합니다.
  - **트리거/함수/프로시저 미수집**(PG `enrich`가 항상 빈 값 반환) → 소스에 있어도 Evaluation이
    "트리거 0 / 루틴 0"으로 보고. 이제 `pg_trigger`/`pg_proc`에서 읽어 TriggerRule/ProcedureRule이
    표시합니다.
  - **선언적 파티션 테이블 이중 마이그레이션** — `get_table_names`가 부모 **및** 모든 파티션 자식을
    독립 테이블로 반환. 이제 부모를 partitioned로 표시(PartitionedTableRule 발동)하고 자식은
    제거(부모 스캔이 이미 그 행들을 반환)해 파티션 데이터가 이중 표현되지 않습니다.
  - **Materialized view·foreign table 조용히 누락**(relkind `m`/`f`, `get_table_names`·
    `get_view_names` 어디에도 없음). 이제 `ViewDef.unsupported_kind` + 새 `UnsupportedRelationRule`로
    **UNSUPPORTED** 표면화(DSQL엔 둘 다 없음), 인벤토리에서 사라지지 않습니다. `convert_view`도 matview를
    일반 view로 강등하지 않습니다.
  - **부분(partial)·비-btree 인덱스 조용한 강등** — partial UNIQUE가 **FULL** unique가 되고(정상
    데이터 거부/async 빌드 실패 가능), GIN/GiST/BRIN/hash가 btree로 방출. `IndexDef`가 이제 술어
    (`where`)와 access method(`method`)를 담고, Schema Conversion이 조용히 바꾸는 대신 MANUAL/LOSS
    경고를 냅니다.
  - **교차 스키마 FK가 자식 스키마로 오귀속** — 부모가 search_path에 보이면 SQLAlchemy가
    `referred_schema=None` 반환. 이제 `pg_constraint.confrelid`에서 참조 스키마를 해석(search_path
    무관)합니다.
  - **`probe_grants`가 role 멤버십으로 부여된 SELECT 누락** → 거짓 "SELECT 없음"으로 Full Load
    차단. 이제 `pg_has_role`로 유효 권한을 확인합니다.

## v0.1.429

### 수정 (Fixed)

- **PostgreSQL 18 VIRTUAL 생성 컬럼을 이제 탐지·표시합니다(이전엔 무신호).**
  `PostgresSourceDialect.enrich`가 `pg_attribute.attgenerated == 's'`(STORED)일 때만 컬럼을
  생성 컬럼으로 표시했습니다. PostgreSQL 18은 VIRTUAL 생성 컬럼을 추가하고, 키워드 없는
  `GENERATED ALWAYS AS (expr)`의 **기본** 종류를 VIRTUAL로 만들었습니다 — 그래서 PG18 소스에서
  가장 흔한 생성 컬럼 형태(`attgenerated = 'v'`)가 일반 컬럼으로 분류돼, Schema Conversion이
  MANUAL/LOSS 경고를 **전혀** 내지 않고, 컬럼이 일반 컬럼으로 생성·Full Load로 실체화되며 이후
  아무것도 유지하지 않는다는(그리고 CDC가 복제하지 않는다는) 신호가 없었습니다. 이제 enrich가
  `'s'`와 `'v'`를 모두 생성 컬럼으로 취급하므로 기존 `_pg_generated_column_warning`이 VIRTUAL
  컬럼에도 STORED와 동일하게 발동하며, 경고 문구도 두 종류를 포괄하도록 일반화하고 CDC가 생성
  컬럼을 유지하지 않는다는 점(VIRTUAL 컬럼은 논리 복제 자체가 불가)을 명시합니다. PostgreSQL 18
  소스에만 영향(13–17에는 STORED 생성 컬럼만 존재).

### 문서 (Documentation)

- **매뉴얼: PostgreSQL 17/18 소스 지원.** `00-before-you-begin`이 이제 PG **13–18** 지원을
  명시하고, `06-limitations §6.2`가 호환성 감사로 드러난 PG17/18 고유 엣지 3가지를 문서화합니다:
  PostgreSQL-16 호환 DSQL 타깃에서 `interval`의 `infinity`/`-infinity`(PG17 신규)는 Full Load가
  격리하고 Validation이 잡아냄; PG18 VIRTUAL 생성 컬럼; 그리고 번들 Debezium PostgreSQL 커넥터의
  테스트 매트릭스가 PG16까지라는 점(17/18 CDC는 best-effort — 종단 간 검증하고 PG18에서
  `idle_replication_slot_timeout=0` 확인).

## v0.1.428

### 추가 (Added)

- **Full Load가 이제 Start/Reload 전에 선택된 타깃 테이블이 없으면 경고합니다.** 기존 사전
  프로브는 타깃 테이블이 **행을 가졌는지**(Drop-vs-Append 선택용)만 확인하고 **없는 테이블**을
  빈 테이블과 동일하게 취급했습니다 — 그래서 DSQL에서 삭제된(또는 Schema Conversion 미적용으로
  아예 생성 안 된) 테이블이 드러나지 않았고, append 로드가 테이블별로 실패한 뒤 CDC를 시작하면
  그 테이블이 CDC가 못 채우는 standing gap이 됐습니다. 이제 확인 다이얼로그가 별도 존재 프로브
  (`tables_present`)를 돌려, **이번 실행에서 (재)생성되지 않을** 없는 테이블(append 모드 + 재생성
  후보 아님)에 대해 이름과 함께 경고하고 해법을 안내합니다: Schema Conversion을 적용하거나 "Drop &
  reload"를 선택해 적용된 변환으로 (재)생성. 비차단(Drop & reload/재생성 후보 실행은 그대로 생성),
  타깃을 읽지 못했을 땐 경고를 생략합니다.

## v0.1.427

### 수정 (Fixed)

- **MySQL Full Load + CDC 마이그레이션에서 외래 키(FK)가 더 이상 Full Load 종료 시점에 생성되지
  않고, 의도대로 cut over로 지연됩니다.** 로드 후 FK 적용 pass가 `cdc_coexisting`(MySQL 커넥터
  선행 / SKIP_EXISTING)과 `cdc_stack_name`(PostgreSQL 슬롯 핸드오프) 두 신호로만 게이팅되고
  있었습니다. MySQL의 **Full Load 먼저 → binlog watermark 핸드오프**("Automatic" CDC 시작
  지점, CDC가 로드 *이후* 시작)에서는 로드 종료 시점에 두 신호가 모두 꺼져 있어 FK가 즉시
  생성·enforce되었고, 이후 CDC 스트리밍이 시작되면 부모 행이 아직 도착하지 않은 자식 행이 전부
  dead-letter(DLQ)로 빠졌습니다(`SQLSTATE 23503`, 예: `order_items`/`inventory` → `products`).
  이제 소스 종류와 무관한 `is_cdc_migration` 입력(`migration_type == FULL_LOAD_AND_CDC`에서
  파생)이 **모든** CDC 마이그레이션에서 FK 지연을 강제하므로, 외래 키는 스트림이 다 빠진 뒤
  cut over에서만 생성됩니다.

## v0.1.427

### 수정 (Fixed)

- **세션 복원 후 라이브 연결이 없는데 Full Load Reload/Retry가 클릭되던 문제 수정.** 이 동작들은
  소스를 다시 읽고 타깃에 쓰므로 라이브·검증된 연결(특히 복원되지 않는 인메모리 소스 비밀번호,
  Property 7)이 필요합니다. 게이트가 `has_source()`/`has_target()`(설정 존재 여부)에 의존했는데,
  v0.1.414부터 복원이 소스 설정을 재구성(그래서 `has_source()`가 True)하면서도 **미검증·비밀번호
  없음** 상태로 두어 게이트가 더는 작동하지 않았고, 테이블별 **Reload** 버튼은 애초에 게이트가
  없었습니다. 클릭하면 연결 단계에서 실패할 뿐이었습니다. 이제 복구 버튼과 테이블별 Reload 모두
  **검증 상태**(`connection_ready()` — 이번 세션에서 라이브로 테스트됨)로 게이트하며, Connect
  단계에서 소스·타깃을 재검증할 때까지 "먼저 재연결" 힌트를 표시합니다.

## v0.1.426

### 수정 (Fixed)

- **"CDC infrastructure teardown in progress" 배너가 스택이 실제로 삭제되면 사라집니다.**
  이 배너는 삭제 작업(JOB) 상태에만 의존했고, "스택이 사라졌는지" 자가 치유 검사는 *실패* 경로에서만
  실행됐습니다 — 그래서 스택이 이미 삭제된 뒤 삭제 작업이 멈추면(스택 이후 정리 스레드가 걸리거나,
  오래 열린 탭의 self-poll 체인이 끊긴 경우) 존재하지 않는 스택 위에 "Deleting… (~15–45분)" 배너가
  계속 남았습니다. 이제 실행 중 배너도 스로틀(~30초)된 best-effort 라이브 검사를 수행하고, 스택이
  확정적으로 없으면 테어다운을 완료 처리해 배너를 닫을 수 있는 "CDC infrastructure deleted"
  알림으로 바꾸고 마커를 정리합니다.

## v0.1.425

### 변경 (Changed)

- **"Start CDC" 예상 시간을 실제에 맞게 낮췄습니다(~5분, 기존 ~20–26분).** 시작 단계에서
  지배적인 두 단계(`stack_connectors`, `connectors_running`)가 각각 13분으로 추정돼 있었는데,
  이는 예전 source→sink 2-pass의 잔재입니다. 이제 source와 sink가 병렬 배포되고 실제 실행이 ~5분에
  끝나므로 각 단계를 ~3분으로 낮췄고, "provisioning" 알림도 "10–20분" 대신 ~5분으로 표기합니다.

## v0.1.424

### 수정 (Fixed)

- **"Start over"가 배포 스택에서 CDC를 망가뜨리지 않습니다.** CDC 배포 역할 ARN(배포의
  `DSQL_MIGRATOR_CDC_DEPLOY_ROLE_ARN` 환경변수 — ECS 태스크가 CloudFormation/MSK를 위해
  assume하는 `CdcDeployRole`)은 화면 빌드 시 한 번만 설정되는데, Start over의 in-place 초기화가
  상태의 `__init__`을 다시 실행해 이를 지웠고 빌더는 다시 실행되지 않았습니다 — 그래서 Start over
  이후에는 모든 CDC 작업(읽기 전용 상태 프로브 포함)이 `cloudformation:DescribeStacks` 권한이 없는
  기본 태스크 역할로 폴백해 `AccessDenied`("CDC state not determined yet"로 표시됨)로 실패했습니다.
  이제 초기화가 세션 바인딩·진행 중 테어다운 마커를 보존하듯 배포 역할 ARN도 Start over에서
  보존합니다 — 이는 세션 상태가 아니라 배포 구성이기 때문입니다.

## v0.1.423

### 변경 (Changed)

- **CDC 인프라 배포 시간 추정치를 UI 문구에서도 낮췄습니다** (배포 다이얼로그, 인프라 입력 패널,
  "백그라운드 배포 중" 안내, 재배포 안내, 시작 토스트) — ~10–15 / ~15–20분에서 ~5분으로, v0.1.422 및
  실측 ~2–5분에 맞췄습니다. MSK Connect **커넥터 기동**(~10–20분)과 MSK **삭제**(~15–25분 ENI 반환,
  최대 ~20분) 추정치는 실제로 정확하므로 그대로 둡니다.

## v0.1.422

### 변경 (Changed)

- **CDC 인프라 배포 시간 추정치를 낮췄습니다** (CDC 파이프라인 진행 표시). `stack_create`(MSK
  Serverless) 단계 힌트가 9분이었지만, 최근 라이브 배포는 전체 인프라 생성을 ~2–5분(CREATE_COMPLETE는
  ~2분 관측)에 끝냅니다 — 단계 힌트가 대기 시간을 과대 표시했습니다. ~5분으로 낮췄으며, 여전히 대략치라
  느린 AWS 실행은 힌트를 초과할 뿐 오해를 주지 않습니다.

## v0.1.421

### 수정 (Fixed)

- **CDC 단계: CDC 상태 프로브 실패 시 "CDC state not determined yet"에 조용히 갇히지 않습니다.**
  실시간 CDC 상태를 읽는 읽기 전용 `describe_stacks` 프로브는 예기치 않은 AWS 오류(만료·부족한
  자격증명, `cloudformation:DescribeStacks` 권한 없음, 잘못된 리전, 쓰로틀)에서 예외를 던지는데,
  호출부가 이를 조용히 삼켰습니다 — 그래서 카드가 "미확정" 상태로 남고, 오해를 주는 "세션이
  복원됨" 메시지에 Deploy/Start 액션도 없이, 타깃을 재검증해도 같은 실패 프로브만 다시
  돌았습니다. 이제 프로브가 실패를 기록·로깅하고, 알림이 실제 원인(프로브 **실패** vs 아직 **미실행**)을
  구분해 AWS 오류를 표시하며, **"Re-check CDC state"** 버튼으로 자리에서 프로브를 다시 실행할 수
  있어 화면을 떠나지 않고 복구할 수 있습니다.

## v0.1.420

### 수정 (Fixed)

- **Schema Conversion: "Apply all … to target" 버튼이 이제 DDL을 생성하기 전에는 비활성화됩니다.**
  카드 내 일괄 적용 버튼은 적용이 진행 중일 때만 비활성화됐을 뿐, "Generate DDL for selected"를
  실행했는지와는 무관했습니다 — 그래서 DDL 생성 전에도(그리고 생성 범위를 지우는 Start over
  이후에도) 클릭할 수 있었습니다. 이제 검토된 DDL이 생길 때까지 "먼저 DDL을 생성하세요" 힌트와
  함께 비활성화되고, 핸들러도 가드를 두어 검토되지 않은 범위를 적용할 수 없게 했습니다. (사이드바
  Run은 기존의 ticked-범위 동작을 유지합니다.)

## v0.1.419

### 수정 (Fixed)

- **AI DBA가 "Let me pull the details…"에서 멈추고 답을 안 주던 문제 수정.** 도구를 쓰는
  턴(예: 헤더의 **"What's next?"** 브리핑)에서 모델이 실제 도구 호출 없이 "조회해보겠다"는
  서두만 남기고 턴을 끝내면, 도구 루프가 그 서두를 답변 전체로 전달했습니다. 이제 도구 안내가
  서두만으로 턴을 끝내는 것을 금지하고, 도구 루프가 이 punt를 감지해 한 번 nudge하여 실제로
  도구를 호출하고 답하도록 만듭니다 — 그래서 브리핑이 대롱거리는 "Let me check…" 대신 도구
  기반의 실제 답변을 반환합니다. 도구가 필요 없는 정상 답변은 영향 없음(추가 라운드 없음).

## v0.1.418

### 수정 (Fixed)

- **PostgreSQL 소스 정합성 일괄 점검 — 소스가 PostgreSQL일 때도 여전히 MySQL처럼
  동작하거나 표시되던 14곳을 수정했습니다.** 리포지토리 전역 감사 결과 데이터 경로는 이미
  엔진별로 분기되어 있었으나, UI 텍스트·안내·일부 동작이 MySQL 전용으로 남아 있었습니다. 주요 내용:
  - **기능 버그 2건:** (1) PostgreSQL 컬럼 **DEFAULT**가 변환 DDL에서 경고 없이 사라지던 문제 →
    이제 누락되는 모든 기본값에 MANUAL 변환 경고(serial/identity `nextval`은 MySQL
    `AUTO_INCREMENT`처럼 건너뜀); (2) **PostgreSQL 단독 CDC**(Manual 재스냅샷)가 시작되지 않던
    문제(카드는 "Ready"인데 Start CDC 버튼이 비활성) → 버튼이 카드의 PG 게이트를 반영.
  - **Schema Conversion 소스 패널**이 PostgreSQL 소스를 PG 문법(큰따옴표 식별자, 정확한 PG 타입,
    `CREATE INDEX`, `AUTO_INCREMENT` 없음)으로 렌더링하고, PG **뷰**를 MySQL로 mangle하지 않고
    PostgreSQL 방언으로 파싱/정리; CDC **스키마 드리프트 "Fix target schema…(ADD COLUMN)"**
    복구가 PG 컬럼을 읽고 PG 타입을 매핑하도록(기존엔 오류).
  - **Full Load 워터마크 패널**이 PG 소스에서 binlog/GTID를 "unavailable"로 표시하는 대신 캡처된
    **WAL LSN**/복제 슬롯/퍼블리케이션을 표시; 통합 사전점검 패널이 PG CDC 전용 체크(wal_level,
    replica identity 등)를 "Full Load: Blocked"로 잘못 표시하지 않음.
  - **Evaluation:** 다중 **스키마** PostgreSQL 소스를 MySQL 통합 안내와 함께 "N개 데이터베이스에
    걸침"으로 표시하지 않음(DSQL은 스키마를 지원하고 도구가 자동 마이그레이션); 내보낸 HTML 보고서
    제목이 실제 소스 엔진 기준; 공유 인덱스/키 제한 규칙이 MySQL의 64/16 제한이나
    `sys.schema_unused_indexes`를 더는 언급하지 않음.
  - **텍스트/안내:** 오버사이즈 LOB 제외가 PostgreSQL `text`/`bytea`도 감지(MySQL LOB 타입뿐 아니라);
    검증 드리프트 판정, CDC/파라미터/싱크 미리보기, 복원된 PG 세션의 Connect 포트 기본값, 각종
    툴팁/문구가 엔진 인식형 또는 엔진 중립형으로. (AI DBA 프롬프트는 v0.1.415에서 이미 소스 인식형.)

## v0.1.417

### 변경 (Changed)

- **Settings: "Diagnostics" 탭과 "Activity log" 탭을 하나의 "Activity log" 탭으로 합치고,
  "Mirror to stdout"을 "Mirror to CloudWatch Logs"로 이름 변경했습니다.** 로그 레벨,
  CloudWatch 미러, 다운로드는 모두 하나의 활동/감사 로그에 대한 것(무엇을 얼마나 기록하고,
  어디로 스트리밍하며, 어떻게 받는지)이라 두 탭으로 나누지 않고 한 탭에 모았습니다. 미러 토글은
  불투명한 "stdout" 메커니즘 대신 목적지("CloudWatch Logs")로 명명했고, 설명에 세부사항(컨테이너
  stdout으로 스트리밍 → ECS awslogs 드라이버가 CloudWatch로 전달 → 태스크 교체에도 남는 사본)을
  유지했습니다. 매뉴얼 §7.2도 함께 갱신.

## v0.1.416

### 추가 (Added)

- **"Start over"가 이제 활동 로그에 `session reset` 항목을 기록합니다.** 초기화는 세션
  워크벤치·저장된 스냅샷·AI 패널 대화를 지우고 CDC 테어다운을 유발할 수도 있지만(그
  자체는 별도로 로깅됨), 초기화 행위 자체는 이전에 아무 기록도 남기지 않았습니다.
  프로세스 전역의 영속 활동/감사 로그는 초기화로 지워지지 않도록(초기화가 일어났다는
  사실을 남기기 위해) 의도적으로 유지되며, 이제 발생 시각과 함께
  `[system] session reset (success)` 줄을 보여줍니다.

## v0.1.415

### 수정 (Fixed)

- **AI DBA가 이제 마이그레이션의 소스 엔진(MySQL vs PostgreSQL)을 인지하고 올바른
  방언으로 답변합니다.** 기존에는 모든 AI DBA 프롬프트가 "MySQL"을 하드코딩하고 있어,
  PostgreSQL 소스 마이그레이션에서 잘못된 맥락으로 동작했습니다 — 소스가 PostgreSQL인데도
  MySQL binlog, `AUTO_INCREMENT`, MySQL 문법을 이야기했습니다. 이제 모든 프롬프트(객체/스키마/
  쿼리 챗, 검증·풀로드·CDC·컷오버·연결오류 어시스턴트, 배치 평가)가 세션의 소스 타입에서
  가져온 실제 소스 엔진으로 매개변수화됩니다. CDC/검증/컷오버 복구 안내도 소스별 세부사항을
  선택합니다(PostgreSQL 논리적 복제 vs MySQL binlog, `SERIAL`/`IDENTITY` 시퀀스 vs
  `AUTO_INCREMENT`, 롤백 방향). 타깃은 항상 Amazon Aurora DSQL(PostgreSQL 호환)로 설명되므로,
  변환·재구현 SQL은 여전히 DSQL의 PostgreSQL 방언으로 작성됩니다.

## v0.1.414

### 변경 (Changed)

- **`0.1.414`를 세 개 레지스트리 모두에 게시하고 `ContainerImageUri` 기본값을
  `0.1.413 → 0.1.414`로 갱신**했습니다. 배포된 두 앱 스택(us-east-1 `mysql-dsql-migrator`,
  Seoul `mysql-dsql-migrator-seoul`) 모두 `0.1.414`로 업데이트.
- **소스 연결 엔드포인트가 재접속 / 인스턴스 재시작 후에도 유지됩니다.** 복원 시 Connect 폼이
  소스 **host / port / database / username**을 미리 채웁니다(기존엔 소스 엔진 종류만 복원돼 이
  필드들이 비어 있었음) — 타깃 연결이 이미 복원되는 방식과 동일. **비밀번호만** 다시 입력하며,
  비밀번호는 절대 저장되지 않고(Property 7) 소스는 재테스트 전까지 **미검증** 상태라 내비게이션
  게이트가 라이브 재확인을 계속 요구합니다. `SourceConnectionConfig`는 설계상 직렬화 안전
  (비밀번호는 메모리 내 `SecretValue`에만 존재)이라, 이 비-비밀 좌표를 저장하는 건 타깃과 동일한
  방식입니다. 구 스냅샷(소스 좌표 없음)은 기존 엔진-힌트 복원으로 폴백.

## v0.1.413

### 변경 (Changed)

- **`0.1.413`을 세 개 레지스트리 모두에 게시하고 `ContainerImageUri` 기본값을
  `0.1.412 → 0.1.413`으로 갱신**했습니다. 배포된 두 앱 스택(us-east-1 `mysql-dsql-migrator`,
  Seoul `mysql-dsql-migrator-seoul`) 모두 `0.1.413`으로 업데이트.
- **Evaluation의 AI DBA가 이제 미지원 stored procedure/function/trigger/event의 실제 소스
  본문을 온디맨드로 읽어** 이름 기반 일반 가이드 대신 구체적인 앱-계층 재구현을 제안합니다.
  메모리의 읽기 전용 소스 연결로 정의를 가져옵니다 — MySQL `SHOW CREATE …`, PostgreSQL
  `pg_get_functiondef`/`pg_get_triggerdef` — 크기 상한, 인젝션 안전(MySQL 식별자 화이트리스트,
  PostgreSQL 바인드 파라미터), 소스 미연결 시 이름/종류 기반으로 폴백.
- **AI DBA 툴을 PostgreSQL 소스 인지형으로 보정:** `get_full_load_status`가 MySQL binlog/GTID
  필드와 함께 PostgreSQL WAL-LSN 워터마크도 노출하며, 엔진별 툴 설명을 중립화해 PostgreSQL
  마이그레이션에서 모델이 MySQL 소스로 단정하지 않도록 했습니다.

### 수정 (Fixed)

- **"What's next?"가 중간 질문 이후 다시 실행됩니다.** composer 후속 질문은 패널을 "readiness"
  스코프에 유지시켜 scope-id 중복 제거가 재요청을 막았습니다. 이제 직전이 브리핑인 진짜 연속
  클릭만 스킵하고, 그 외 클릭엔 매번 재실행합니다.

## v0.1.412

### 변경 (Changed)

- **Connect에서 Bedrock 모델/리전 설정과 "Verify AI access" 버튼이 "Enable AI Assist"를
  켜기 전까지 비활성화됩니다.** AI Assist가 꺼져 있으면 앱은 Bedrock을 호출하지 않으므로 모델
  설정이나 액세스 사전 점검이 의미가 없었습니다. 이제 스위치가 단일 게이트가 되어 Bedrock
  섹션이 토글에 종속되도록 읽히며, 스위치를 켜면 컨트롤이 즉시 다시 활성화됩니다.
- **Connect의 AI Assist 설명 문구를 현재 assistant에 맞게 갱신**했습니다: 마이그레이션 전체를
  아우르는 Bedrock 기반 AI DBA — MANUAL/UNSUPPORTED 객체에 대한 객체별 안내와 변환 제안,
  쿼리 린트·검증 도움, cut over 재지정(repoint) 레시피와 GO/HOLD 판정, 그리고 모든 단계에서
  쓸 수 있는 AI 채팅(기존에는 "객체별 안내, 변환 제안, AI 채팅"으로만 설명).
- **AI Assist 섹션 배지가 깨끗한 "Verify AI access" 성공 시 green "Verified"로** 바뀌고,
  편집(모델/리전/토글) 시 "Optional"로 원복 — Connect의 연결 Verified 배지와 동일.
- **Connect "Model ID"가 이제 지원 Anthropic 모델 드롭다운**(`SUPPORTED_BEDROCK_MODELS`,
  `BedrockModelId`로 시드)으로 바뀌어 자유 입력의 "오타/잘못된 id → `MODEL_NOT_ENABLED`"
  함정을 제거했습니다. 목록에 없는 배포 값은 추가 옵션으로 보존되며, 목록이 CFN
  `BedrockModelId` AllowedValues와 일치하는지 검증하는 테스트가 있습니다.
- **`0.1.412` 이미지를 세 개 레지스트리 모두에 게시하고 `ContainerImageUri` 기본값을
  `0.1.411 → 0.1.412`로 갱신**했습니다. 배포된 두 앱 스택 모두 `0.1.412`로 업데이트:
  us-east-1(`mysql-dsql-migrator`)와 Seoul(`mysql-dsql-migrator-seoul`).

### 수정 (Fixed)

- **Start over 시 이제 AI DBA 채팅이 리셋됩니다.** 영속 AI 패널이 세션의 대화 객체를 참조로
  캡처했는데 Start over가 그 객체를 새 것으로 교체해, 패널이 옛 트랜스크립트를 계속 보여주고
  거기에 append했습니다. 이제 Start over가 대화를 제자리에서(in place) 리셋하고 패널의 렌더된
  트랜스크립트를 지워, 새 여정이 빈 AI DBA 채팅으로 시작합니다.

## v0.1.411

### 변경 (Changed)

- **`0.1.411` 이미지를 세 개 레지스트리 모두에 게시하고 `deploy/cloudformation.yaml`의
  `ContainerImageUri` 기본값을 `0.1.409 → 0.1.411`로 갱신**했습니다. 새로 `git clone`해
  배포하면 FK 안내 Alert 박스(v0.1.410)와 advisory-only Evaluation 분류 수정(v0.1.411)이 포함된
  이미지를 받습니다. 배포된 Seoul 스택(`mysql-dsql-migrator-seoul`, ap-northeast-2)도 `0.1.411`
  이미지로 업데이트했습니다.

### 수정 (Fixed)

- **Evaluation의 리포트 / 차트 / 요약이 "Review needed" 테이블을 과다 집계하던 문제를
  수정했습니다.** finding이 조언성(보존 외래 키 또는 AUTO_INCREMENT 처리량 노트 —
  `RECOMMENDATION`이지만 `MANUAL` 분류를 지님)뿐인 테이블이 assessor에서 `MANUAL`로 집계돼,
  item 분류에서 파생되는 모든 곳(내보낸 HTML/JSON/텍스트 리포트, 차트, 난이도 요약, 마이그레이션
  점수)에서 **Review needed**로 표시된 반면, 화면의 객체 리스트는 올바르게 **Recommended**로
  표시했습니다 — 예: 리포트 7개 vs 리스트 5개. 이제 finding이 전부 조언성인 객체는 **AUTO**로
  분류됩니다(조언성을 이미 제외하던 effort 규칙과 동일). 그래서 모든 화면이 일치하며, 조언은
  여전히 `RECOMMENDED` concern으로 표시됩니다(아무것도 조용히 호환으로 표시하지 않음).

## v0.1.410

### 변경 (Changed)

- **"Preserve foreign keys" 토글의 외래 키 지연 안내를 이제 흐린 캡션 텍스트가 아니라 Alert
  박스(`render_notice`, info 톤)로 표시**합니다 — 디자인 시스템에 맞춰(상태/안내 메시지는 선행
  아이콘과 굵은 헤더가 있는 테두리 알림 박스여야 하며, 흐린 색 텍스트로 두지 않음). 문구는 동일:
  외래 키는 Schema Apply가 아니라 Full Load 이후(CDC는 cut over 시)에 설계상 생성됩니다.

## v0.1.409

### 변경 (Changed)

- **`0.1.409` 이미지를 세 개 레지스트리 모두에 게시하고 `deploy/cloudformation.yaml`의
  `ContainerImageUri` 기본값을 `0.1.406 → 0.1.409`로 갱신**했습니다. 새로 `git clone`해
  배포하면 Bedrock 프로바이더 스코프(v0.1.407), 외래 키 가독성(v0.1.408), preserve 토글
  영속화(v0.1.409)가 포함된 이미지를 받습니다. 배포된 Seoul 스택(`mysql-dsql-migrator-seoul`,
  ap-northeast-2)도 `0.1.409` 이미지로 업데이트했습니다.

### 수정 (Fixed)

- **"Preserve foreign keys" 선택이 이제 재접속 / 인스턴스 재시작 후에도 유지됩니다.**
  세션 스냅샷에 저장되지 않아 복원 시 조용히 "보존 기본값"으로 되돌아갔고 — 즉 외래 키를
  **제거(strip)** 하기로 한 사용자가 크래시나 Fargate 태스크 교체 후 로드-후/컷오버 FK
  패스로 외래 키가 다시 생성될 수 있었습니다. 이제 이 토글이 나머지 (비밀이 아닌) 워크벤치
  상태와 함께 저장/복원됩니다(구 스냅샷은 preserve=True로 복원, 기존 동작과 동일). 지연된
  외래 키 자체는 이미 크래시-안전했습니다: FK `ADD CONSTRAINT` DDL은 저장된 소스 인벤토리에서
  다시 도출되어 멱등 적용되므로, 크래시/재시작 후 재개되고 FK 패스가 다시 실행됩니다. (참고:
  소스 자격증명은 절대 저장하지 않으므로(Property 7) 세션 스냅샷이 완전히 소실되면 스키마는
  Connect 재접속 + Evaluation 재실행으로 복원해야 하며 자동으로 다시 읽을 수 없습니다.)

## v0.1.408

### 변경 (Changed)

- **Schema Conversion에서 지연 적용되는 외래 키를 명확히 보이게 했습니다(지연-적용 설계
  자체는 변경 없음).** 기존에는 생성된 대상 DDL이 로드-후 `ALTER TABLE … ADD CONSTRAINT …
  FOREIGN KEY … NOT VALID` 줄을 편집 가능한 `CREATE` 문과 섞어 보여줘서, 적용 후 대상에
  외래 키가 하나도 없으면 "왜 FK가 없지?"로 읽혔습니다. 이제:
  - 편집 대상-DDL 박스(및 diff)는 `CREATE SCHEMA/TABLE/INDEX` 문만 보이고, 외래 키는
    별도의 읽기 전용 **"Foreign keys — applied after Full Load, not at Schema Apply"**
    섹션에 나타납니다(편집 시 재결합으로 저장 DDL은 온전히 유지되어 로드-후 FK 패스가
    그대로 받습니다);
  - **"Preserve foreign keys"** 토글의 캡션과 적용 결과의 info 알림이, 외래 키는 Schema
    Apply가 아니라 Full Load 이후(CDC는 컷오버 시)에 (재)생성된다고 분명히 말합니다;
  - **Full-Load 전용** 실행은 이제 활동 로그에 `apply foreign keys` 단계(`N applied,
    S skipped, F failed`)를 남겨, CDC 컷오버의 "Apply foreign keys" 동작과 동일하게
    로드 종료 시 외래 키가 (재)생성되는 것이 눈에 보입니다.

## v0.1.407

### 변경 (Changed)

- **Bedrock `InvokeModel` IAM 범위를 배포 시점의 단일 `BedrockModelId`가 아니라
  프로바이더 전체(모든 Anthropic 모델)로 넓혔습니다.** 이제 운영자는 정책을 넓히려고
  재배포하지 않고도 Connect 폼의 Model ID를 다른 Anthropic 모델로 바꿀 수 있습니다.
  `BedrockModelArns` 오버라이드가 없으면 task role의
  `bedrock:InvokeModel`/`InvokeModelWithResponseStream`은
  `inference-profile/*.anthropic.*`(이 계정, 모든 리전)와
  `foundation-model/anthropic.*`(모든 리전)로 스코프됩니다. 프로바이더는 `anthropic.`로
  고정되어 — 비-Anthropic / 이미지 / Marketplace 모델은 절대 호출 불가, blanket `*`도 아님 —
  앱이 Anthropic Messages body만 사용하기 때문입니다. `BedrockModelId`는 이제 UI가 시작할 때
  여는 기본값일 뿐이고(여전히 계정 액세스로 게이팅됨), `BedrockModelArns`로 범위를 좁히거나
  비-Anthropic 모델을 허용할 수 있습니다. **주의:** 이는 계정 수준 Bedrock 모델 액세스를
  우회하지 않습니다 — 각 모델은 여전히 계정/리전에서 활성화되어 있어야 하며, 아니면 호출이
  `AccessDenied`가 아니라 `MODEL_NOT_ENABLED`로 실패합니다.

## v0.1.406

### 변경 (Changed)

- **`0.1.406` 이미지를 세 개 레지스트리 모두에 게시하고 `deploy/cloudformation.yaml`의
  `ContainerImageUri` 기본값**을 `public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.406`으로
  갱신했습니다. 새로 `git clone`해 배포하면 아래의 Schema Apply 외래 키 수정이 포함된
  이미지를 받습니다. 배포된 Seoul 스택(`mysql-dsql-migrator-seoul`, ap-northeast-2)도
  `0.1.406` 이미지로 업데이트했습니다.

### 수정 (Fixed)

- **외래 키가 보존된 테이블을 편집해도 Schema Apply가 더 이상 거부하지 않습니다.**
  Schema Conversion에서 테이블의 대상 DDL을 편집(예: 기본 키 변경)한 뒤 Apply를 누르면
  편집한 테이블에서만 `SchemaApplyError: target DDL must be a CREATE
  TABLE/VIEW/MATERIALIZED VIEW/INDEX statement` 오류로 실패했습니다. 편집 DDL 경로
  (`override_apply_objects`)가 편집된 스크립트를 분할해 모든 문장을 적용했는데, 여기에는
  미리보기가 렌더링하는 로드-후 `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY … NOT VALID`
  문장이 포함되어 있었고, 적용기의 CREATE 전용 파서가 이를 거부했습니다. 이제 비편집 경로
  (`build_apply_objects`)가 `foreign_key_ddls`를 제외하는 것과 똑같이, 편집 경로도 해당 FK
  `ALTER`를 Schema Apply 단위에서 제외합니다. 외래 키는 여전히 로드-후 FK 패스
  (`applied_table_conversions` 기반)로 (재)생성되며, 편집에서 FK 줄을 지우면 그대로
  제거됩니다. 외래 키 보존(v0.1.400)과 함께 유입된 회귀입니다.

## v0.1.405

### 변경 (Changed)

- **컨테이너 이미지를 `0.1.404`로 전 레지스트리에 재게시하고 `deploy/cloudformation.yaml`의
  `ContainerImageUri` 기본값**을 `public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.404`로
  갱신했습니다. 새로 배포하면 PostgreSQL Full Load + CDC + 외래 키 수정(v0.1.401–404)이 포함된
  이미지를 받습니다. ECR Public 및 us-east-1 / ap-northeast-2 프라이빗 ECR에 게시.

## v0.1.404

### 수정 (Fixed)

- **PostgreSQL Full Load 워터마크로도 Start CDC가 활성화됩니다.** Start CDC 준비 판정이
  `CdcResumePoint.has_coordinates()`(MySQL의 GTID / binlog `file:position`)에만 의존했습니다.
  PostgreSQL Full Load는 **WAL LSN**을 기록하며 binlog/GTID가 없으므로 판정이 false로 남아
  시작점 카드에는 LSN이 설정됨으로 표시되는데도(카드는 PostgreSQL의 `can_resume_from_lsn()` 사용)
  **Start CDC** 버튼이 "Set the CDC start point above first"로 비활성화되어 있었습니다. 이제 판정이
  두 좌표 유형을 모두 수용하여 gapless PostgreSQL Full Load → CDC 핸드오프를 시작할 수 있습니다.
  MySQL은 변함이 없습니다.

## v0.1.403

### 수정 (Fixed)

- **Data Migration → CDC 단계가 PostgreSQL 소스에서 더 이상 크래시하지 않습니다.** PostgreSQL
  Full Load 이후 CDC 소스 설정 카드를 렌더링할 때 `config.start_gtid`(및
  `start_binlog_file`/`start_binlog_pos`)에 접근했는데, 이는 `PostgresSourceConfig`에 없는 MySQL
  GTID/binlog 필드라 `AttributeError`가 발생해 단계가 오류 카드("An unexpected error occurred while
  rendering this step")로 대체되었습니다. 이제 이 MySQL 전용 필드는 방어적으로(`getattr`) 읽고,
  PostgreSQL 시작 지점(논리 복제 `slot.name` / `publication.name`)을 대신 표시합니다. MySQL은 변함이
  없습니다.

## v0.1.402

### 수정 (Fixed)

- **PostgreSQL Full Load + CDC 마이그레이션에서 UI로 CDC 인프라를 배포할 수 있게 되었습니다.**
  "Deploy CDC infrastructure" / Start CDC 게이트가 MySQL의 `BINLOG_ROW_FORMAT` 사전 점검(소스
  변경 스트림 점검) 통과를 요구했는데, PostgreSQL 사전 점검 리포트에는 binlog 점검이 없습니다(대응
  점검은 `WAL_LEVEL_LOGICAL`, 즉 `wal_level=logical`). 그래서 게이트가 항상 작동해 모든 PostgreSQL
  소스에서 **Deploy CDC infrastructure** 버튼이 비활성화되어 있었습니다. 이제 게이트는 리포트가 담고
  있는 엔진별 변경 스트림 점검(MySQL은 `BINLOG_ROW_FORMAT`, PostgreSQL은 `WAL_LEVEL_LOGICAL`)을
  기준으로 판정하며 메시지도 엔진 중립적으로 바뀌었습니다. MySQL 동작은 변함이 없습니다.

## v0.1.401

### 수정 (Fixed)

- **PostgreSQL Full Load + CDC에서 초기 Full Load 종료 시점에 외래 키를 적용하던 문제 수정**
  (이렇게 되면 이후 CDC 스트림이 FK 위반을 dead-letter 처리 — SQLSTATE 23503). 적재 후 FK 적용은
  모든 CDC 마이그레이션에서 cut over로 지연되어야 하지만, 지연 판정이 `cdc_coexisting`(적재 중 CDC가
  live인 MySQL 신호로, 적재 도중 `True`)에만 걸려 있었습니다. PostgreSQL은 **Full-Load-우선**
  gapless 핸드오프(CDC가 적재 *이후* 시작)를 사용하므로 초기 PG 적재 중에는 `cdc_coexisting`이
  `False`여서 외래 키가 너무 일찍 적용되었습니다. 이제 지연 판정이 `cdc_stack_name`(PostgreSQL
  Full Load + CDC 실행에만 설정됨)에도 걸리므로, PG CDC 외래 키도 MySQL처럼 cut-over 적용을
  기다립니다. MySQL 동작은 변함이 없고, PostgreSQL **Full-Load 전용** 마이그레이션은 여전히 적재
  종료 시 외래 키를 적용합니다.

## v0.1.400

### 추가 (Added)

- **Aurora DSQL이 이제 강제(enforced) 외래 키를 지원**(2026-08-27 발표)하므로, 이 도구가 외래
  키를 제거하는 대신 **보존**합니다. Schema Conversion은 각 소스 FK를 로드 후 실행하는
  `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY` 문(`TableConversion.foreign_key_ddls`)으로
  렌더링하며 — 동시·교차 테이블 벌크 로드가 순서에 무관하게 유지되도록 `CREATE TABLE`에서는
  제외합니다 — 애플리케이션 계층에서 무결성을 강제하는 경우를 위한 제거 옵션
  (`SchemaConvertOptions.preserve_foreign_keys=False`)도 제공합니다.
- **Full Load는 보존된 외래 키를 데이터 로드 이후 실행 단위(run-level) 사후 패스로 적용**합니다.
  각 `ADD CONSTRAINT … NOT VALID`는 OCC(40001) 재시도 및 재연결을 갖춘 단일 DDL autocommit
  트랜잭션으로 실행됩니다(신규 `schema_applier.apply_foreign_key`, 중복 허용). DSQL은 `NOT VALID`인
  `ADD CONSTRAINT`만 허용하며(기존 행을 스캔하지 않고 모든 새 쓰기를 즉시 강제), 로드된 행은
  이후 비동기 `ALTER TABLE ASYNC … VALIDATE CONSTRAINT`(`schema_applier.validate_foreign_key`)로
  확인됩니다. **orphan 사전 게이트**
  (Validation의 orphan 쿼리 재사용)가 자식 행이 존재하지 않는 부모를 참조하는 외래 키를 —
  실행 가능한 FK별 activity-log 항목과 함께 — 건너뛰어 `ALTER`가 불투명하게 실패하지 않도록
  합니다. 사전 게이트 카운트 자체가 OCC 재시도 안전(OCC-retry-safe)하므로, cut over 시점의
  라이브 CDC sink로 인한 일시적 직렬화 실패(OC001/40001)를 사전 확인 실패로 오인하지 않으며,
  공유 사전 게이트 프로브는 패스 도중 연결이 끊겨도 나머지 외래 키를 모두 실패시키는 대신 재연결합니다.
  렌더링된 각 FK DDL은 **제약 이름(constraint name)으로** 메타데이터와 매칭되므로, Schema Conversion
  타깃 스크립트에서 외래 키 줄을 삭제하거나 순서를 바꿔도 사전 게이트와 `VALIDATE`가 실제로 추가되는
  제약을 정확히 대상으로 삼습니다.
  **CDC 마이그레이션**에서는 적용이 **cut over로 지연(deferred)**됩니다(sink가 순서가
  뒤섞인 행을 스트리밍하는 동안 외래 키가 존재해서는 안 됩니다 — FK 위반을 dead-letter 처리,
  SQLSTATE 23503).
- **Schema Conversion에 "Preserve foreign keys" 토글**(기본값 켜짐)이 추가되어, 끄면 변환과
  Full Load에서 외래 키를 제거합니다. 이제 **타깃 미리보기에 외래 키 DDL이 표시**되며, 편집된
  타깃 스크립트 재파서가 편집된 `ADD CONSTRAINT … FOREIGN KEY`를 보존합니다.
- **Cut over 런북에 "Apply foreign keys" 작업이 추가**되었습니다(CDC 마이그레이션용). 최종
  드레인 이후(그리고 repoint 이전)에 Aurora DSQL에서 지연된 외래 키를 orphan 게이트 및
  멱등(idempotent) 방식으로 재생성하고, 적용/건너뜀(orphan 행)/실패 개수를 보고합니다.

### 변경 (Changed)

- **Evaluation의 외래 키 발견 항목이 이제 권고(advisory)**(RECOMMENDED, 필요 작업량 없음)로
  바뀌었습니다. 기존의 MANUAL "지원되지 않음 — 제거하세요" 갭이 아니며, 런타임 유의사항
  (참조되는/참조하는 테이블의 DML에서 발생하는 추가 읽기, 재시도 가능한 40001 충돌, 그리고
  3000행 트랜잭션 한도에 포함되는 `CASCADE` / `SET NULL` / `SET DEFAULT`)을 함께 담습니다.
  규칙 id `FK_UNSUPPORTED` → `FK_PRESERVED`.
- **CDC 중 cascade 발견 항목 + 배너**는 (여전히 유효한) 경고를 유지하되 문구를 다시
  다듬었습니다: 복제되지 않은 소스 cascade는 이제 조용한 divergence가 아니라 **cut over FK 적용
  시점의 차단(blocking) orphan**으로 드러납니다(Validation orphan 검사가 포착).
- 이제 거짓이 된 "Aurora DSQL은 외래 키가 없음 / 애플리케이션 계층에서 강제" 안내를 converter,
  assessor, validator 및 AI grounding 상수 전반에서 바로잡았습니다. 쿼리 린터는 더 이상
  `FOREIGN KEY`를 안티패턴으로 표시하지 않습니다(`FOREIGN_KEY_DEPENDENCY`는 하위 호환을 위해
  유지되지만 더 이상 emit되지 않음). 그리고 `CLAUDE.md`의 Aurora DSQL 도메인 제약 섹션도
  업데이트했습니다.

## v0.1.399

### 변경 (Changed)

- **ECR Public 이미지를 `0.1.398`로 재게시하고 `ContainerImageUri` 기본값을 거기로 repoint**
  했습니다. 이제 fresh-clone 기본 배포가 엔진 중립 UI(`0.1.398` 헤더 변경 + PostgreSQL 소스 인지
  문구)를 사용합니다. 서울 demo 스택도 `0.1.398`로 업데이트했습니다.

## v0.1.398

### 변경 (Changed)

- **PostgreSQL 소스에 맞춘 엔진 중립 UI.** 앱 헤더가 **Aurora DSQL Migration Tool**로 바뀌었고
  (기존 "MySQL to Aurora DSQL Migration Tool"), 남아 있던 MySQL 전용 UI 문구를 소스 인지형으로
  바꿔 PostgreSQL 소스에서 더 이상 MySQL 문구가 보이지 않습니다: CDC 마이그레이션 타입 요구사항과
  최소권한 설정(PostgreSQL 논리 복제 — `CREATE ROLE … REPLICATION` + `pgoutput` publication — vs
  MySQL binlog ROW 모드 + `REPLICATION` 권한), CDC 커넥터 / "타입 변환" 라벨, **Cut over** 런북,
  **Schema Conversion** 소스 패널(라벨·구문 강조가 소스 엔진을 따름). 소스 **Port** 필드는 이미
  엔진별 기본값(3306 / 5432)이었습니다. (Query Converter는 변환 엔진이 MySQL 전용이라 당분간 유지.)

## v0.1.397

### 변경 (Changed)

- **ECR Public 이미지를 `0.1.396`으로 재게시하고 `ContainerImageUri` 기본값을 거기로
  repoint**했습니다. 이제 fresh-clone 기본 배포가 PostgreSQL 지원 이미지를 사용합니다
  (기본값이 이전엔 PostgreSQL 소스 지원 이전 버전인 `0.1.393`에 머물러 있었습니다).
- **README(en/ko/ja)가 PostgreSQL을 지원 소스로 전반에 걸쳐 문서화**합니다 — 소개, 워크플로우,
  사전 요구사항(RDS/Aurora PostgreSQL 13–16), 빠른 시작, AWS 서비스 / CDC 노트 — 그리고
  "simple architecture" 다이어그램이 MySQL / PostgreSQL 소스와 `binlog / WAL (CDC)` 경로를
  보여줍니다.

## v0.1.396

### 추가 (Added)

- **PostgreSQL이 이제 마이그레이션 소스로 지원됩니다(RDS / Aurora PostgreSQL → Aurora
  DSQL).** Connect 화면에 소스 엔진 선택기(MySQL / PostgreSQL)가 추가되었고, PostgreSQL
  소스는 소스 다이얼렉트 어댑터(`core/source_dialect`)를 통해 전체 여정(Evaluation, Schema
  Conversion, Full Load, Validation, CDC)을 실행합니다. PostgreSQL → DSQL은 near-identity
  이므로(양쪽 모두 PostgreSQL-16 와이어) Schema Conversion은 타입을 그대로 전달하고 DSQL
  미지원 타입(배열, geometric / network / xml / money / bit / range / tsvector / enum /
  composite / domain)은 충실한 리모델 대상과 함께 플래그합니다. Full Load는 keyset로
  스트리밍하며(샤딩 REPLACE 읽기는 공유 exported 스냅샷 사용), Validation은 PostgreSQL-16
  체크섬 렌더러 하나를 양단에서 재사용합니다. 실제 Aurora PostgreSQL에서 end-to-end 검증
  완료(Full Load + Validation, CHECKSUM 바이트 동일).
- **PostgreSQL CDC(Debezium `pgoutput` → MSK → DSQL sink).** 논리 복제 슬롯 + publication
  수명주기, WAL 보존 상태 표시, gapless Full-Load → CDC 핸드오프, 타입 바인드(uuid /
  timetz-UTC / interval / timestamptz / jsonb / bytea / numeric) 및 TOAST partial-upsert.
  전용 Debezium-PostgreSQL 커넥터 플러그인이 MySQL용과 함께 제공됩니다.

### 수정 (Fixed)

- **최신 MySQL 소스에서 `BIGINT UNSIGNED`가 더 이상 CHECKSUM 검증에서 거짓 불일치를 내지
  않습니다.** DSQL 대상 체크섬이 PostgreSQL의 무제약 `numeric` scale-6 규칙을 괄호 없는 모든
  타입에 적용했는데, MySQL 8.0.19+ / 8.4 / Aurora MySQL 3은 `BIGINT UNSIGNED`를 괄호 없는
  `bigint unsigned`(`numeric(20,0)`, 정수)로 보고합니다. 대상 측은 `.000000`을 얻는 반면
  변경되지 않은 MySQL 소스 측은 scale 0으로 렌더되어, 데이터가 바이트 단위로 동일한데도 모든
  해당 행이 어긋났습니다. 이제 scale-6 규칙은 진짜 PostgreSQL 소스에만 적용됩니다(MySQL 5.7의
  `bigint(20) unsigned`는 영향 없음).
- **선언된 정밀도가 없는 PostgreSQL `numeric`/`decimal`(bare)에 Schema Conversion 경고가
  표시됩니다.** Aurora DSQL은 이런 컬럼을 기본값 `numeric(18,6)`으로 저장해 소수 6자리 초과
  값을 반올림하는데, 기존에는 무음이었고(선언된 정밀도가 38/37을 초과하는 경우만 플래그)
  Validation이 scale 6으로 비교하므로 손실이 드러나지 않을 수 있었습니다. 이제 변환이 컬럼명과
  `numeric(18,6)` 상한을 명시합니다.

## v0.1.395

### 수정 (Fixed)

- **넓은 테이블(>~100 컬럼) 체크섬 검증 지원.** per-row 체크섬 토큰이
  `MD5(CONCAT_WS('|', <모든 렌더 컬럼>))`이었는데, Aurora DSQL / PostgreSQL은 함수 호출 인자를
  **100개**로 제한(`FUNC_MAX_ARGS`)하므로 체크섬 대상 컬럼이 100개 이상인 테이블은 **타깃**에서
  *"cannot pass more than 100 arguments to a function"* 로 CHECKSUM 검증이 실패했습니다(테이블은
  최대 255컬럼까지 지원되는데도). 이제 토큰이 **MD5를 중첩**합니다: ≤ 96개 컬럼 그룹을 각각 해시한 뒤
  그 그룹 해시들을 다시 해시하며, **양쪽 엔진에 동일하게** 적용돼 같은 데이터는 여전히 같게 해시됩니다.
  한도 이내 테이블은 기존 플랫 SQL을 그대로 내보냅니다(좁은 테이블 재-체크섬 없음). 실제 **Aurora DSQL**
  클러스터에서 검증: 플랫 200-인자 `concat_ws`는 에러, 중첩 형태는 성공.

## v0.1.394

### 변경 (Changed)

- **앱 이미지를 `0.1.393`으로 재게시하고 기본값을 그것으로 repoint했습니다.** `0.1.393`
  이미지(MySQL 8.4 + 5.7 소스 호환성 수정)를 ECR Public(`z0q0i9j0`)과 두 프라이빗
  ECR(us-east-1, ap-northeast-2)에 푸시하고, `cloudformation.yaml`의 `ContainerImageUri`
  기본값을 `0.1.390 → 0.1.393`으로 repoint해 fresh `git clone` 배포가 8.4/5.7 대응 빌드를
  받도록 했습니다.

## v0.1.393

### 수정 (Fixed)

- **MySQL 5.7 소스: 시간 함수 기본값이 문자열 리터럴로 잘못 렌더링되던 문제.**
  converter는 *표현식* 기본값과 *리터럴* 기본값을 MySQL의 `DEFAULT_GENERATED` `EXTRA`
  플래그로 구분하는데, 이 플래그는 **MySQL 8.0.13+에만** 존재합니다. **5.7** 소스에는 플래그가
  없어 `CURRENT_TIMESTAMP` / `CURRENT_TIMESTAMP(6)` 같은 시간 함수 기본값이 리터럴로 처리돼
  따옴표가 붙었고(`DEFAULT 'CURRENT_TIMESTAMP(6)'`), 타깃 `CREATE`가 *"invalid input syntax
  for type timestamp"* 로 실패했습니다. 이제 introspection이 플래그가 없을 때도
  `datetime`/`timestamp` 컬럼의 시간 함수 기본값(`CURRENT_TIMESTAMP[(n)]`, `NOW()`,
  `LOCALTIME[STAMP]`, `UTC_TIMESTAMP`)을 표현식 기본값으로 인식합니다 — **시간 타입 컬럼에
  한정**해 실제 문자열 리터럴은 절대 오분류되지 않으며, 8.0+는 기존 플래그를 그대로 사용합니다.
  실제 **MySQL 5.7.44** 소스에서 E2E 검증(`DATETIME(6)`/`TIMESTAMP` 컬럼의 Full Load가 정상
  생성·적재; 워터마크는 `0.1.392`에서 추가한 `SHOW MASTER STATUS` 폴백으로 캡처).

## v0.1.392

### 수정 (Fixed)

- **MySQL 8.4 소스: binlog 워터마크 캡처(gapless Full Load → CDC 핸드오프).**
  `SHOW MASTER STATUS`가 **MySQL 8.4에서 제거**되어, Aurora/MySQL 8.4 소스에서는 워터마크가
  binlog `file:position`을 빈 값으로 캡처했습니다 — gapless Full Load → CDC 핸드오프가 조용히
  깨져(CDC가 워터마크에서 재개하지 못하고 현재 시점부터 시작해 데이터 갭 위험) 있었습니다. 이제
  워터마크 캡처, CDC **"Fetch current position"** 동작, 검증기의 binlog drift 읽기가 모두
  **`SHOW BINARY LOG STATUS`**(MySQL 8.2+, 8.4 포함)를 사용하고, 신형 구문을 모르는 ≤ 8.0.x
  서버에서는 **`SHOW MASTER STATUS`로 폴백**합니다 — 버전 탐지 없이 8.0.x~8.4+를 한 경로로
  처리. 실제 **Aurora MySQL 8.4.7** 클러스터에서 E2E 검증(Full Load + 워터마크가 실제 좌표 반환).

## v0.1.391

### 변경 (Changed)

- **`0.1.390` 앱 이미지를 재게시하고 기본값을 그것으로 repoint했습니다.** `0.1.390` 이미지(CDC
  applied-ops 윈도잉 수정 + `0.1.388/389` AI 신뢰성 수정)를 ECR Public(`z0q0i9j0`)과 private ECR
  2곳(us-east-1, ap-northeast-2)에 푸시하고, `cloudformation.yaml`의 `ContainerImageUri` 기본값을
  `0.1.387 → 0.1.390`으로 올려 fresh git-clone 배포가 이를 pull하도록 했습니다.

## v0.1.390

### 수정 (Fixed)

- **CDC per-table Inserts/Updates/Deletes가 이제 Full Load 워터마크 이후 적용된 이벤트만 셉니다(이전
  CDC run 제외).** "Changes since Full Load" 컬럼이 싱크의 `InsertsApplied`/`UpdatesApplied`/
  `DeletesApplied` CloudWatch 메트릭을 **고정 14일 트레일링 창**으로 합산해서, 워크로드 없이 Full
  Load 직후 CDC를 해도 non-zero가 떴습니다 — 같은 스택에서 돌린 **이전 데모/테스트 CDC run**이 창
  안에 남아 있었기 때문입니다. 이제 CDC 시작 시 applied-ops 창을 **Full Load 워터마크**에 고정
  (`cdc_ops_window_start`, 재접속에도 유지; CDC-only/수동은 CDC 시작 시각으로 폴백)하고 폴이 그
  시점부터 메트릭을 읽어, 깨끗한 gapless run은 실제 변경 트래픽이 흐르기 전까지 0으로 정확히 표시됩니다.

## v0.1.389

### 수정 (Fixed)

- **추론이 많은 턴(헤더 "What's next?" 브리핑, Query Converter "Tune" 등)에서 AI DBA가 "AI reply
  unavailable / 파싱 불가"로 실패하던 문제를 고쳤습니다.** Claude 5 모델은 기본으로 extended
  thinking을 하고 thinking 토큰이 `max_tokens`에 포함되므로, 다중 툴/무거운 턴에서 예산을 전부
  thinking에 써버려 답변 텍스트가 안 나올 수 있었습니다. 예산 상향(v0.1.382)만으론 빈도만 줄었습니다.
  이 답변들은 그라운디드(툴 결과+시스템 컨텍스트가 사실을 제공)하고 간결하게 유지되므로, 모든
  AI-DBA 생성에서 extended thinking을 **비활성화**(chat/tool-chat/guidance 바디에 `thinking:
  {type: disabled}`)했습니다. 전체 예산이 답변에 쓰여 빈-thinking 실패가 발생할 수 없습니다.

## v0.1.388

### 변경 (Changed)

- **`0.1.387` 앱 이미지를 재게시하고 기본값을 그것으로 repoint했습니다.** `0.1.387` 이미지(LOB 패널
  스코핑 수정 + `0.1.385/386` prereq 작업)를 ECR Public(`z0q0i9j0`)과 private ECR 2곳(us-east-1,
  ap-northeast-2)에 푸시하고, `cloudformation.yaml`의 `ContainerImageUri` 기본값을 `0.1.384 → 0.1.387`로
  올려 fresh git-clone 배포가 이를 pull하도록 했습니다. (이미 배포된 스택을 새 이미지로 갱신하는 것은
  별도의 명시 승인 단계입니다.)

## v0.1.387

### 수정 (Fixed)

- **"Oversized LOB columns" 패널이 이제 선택한 스키마/테이블의 컬럼만 나열합니다(모든 스키마 아님).**
  Schema Conversion에서 스키마를 하나 고르면 Data Migration 피커가 pre-tick만 될 뿐,
  `migration_state.selection`은 피커를 직접 건드리기 전까지 빈 "= 전체" 기본값이라, 그 원시 선택으로
  필터링하던 패널이 모든 스키마의 LOB 컬럼을 나열했습니다. 이제 패널은 (로드가 쓰는 것과 동일한)
  **실효 선택**으로 필터링합니다 — 신규 순수 헬퍼 `scope_lob_candidates`. 실효 선택이 주어지면 엄격히
  필터(비어 있으면 마이그레이션 대상 없음 = 후보 없음)하고, 이를 해석할 수 없는 호출부(CDC 전용
  패널)를 위해 레거시 원시-선택 폴백을 유지합니다.

## v0.1.386

### 추가 (Added)

- **CDC 전제조건에 소스 binlog 보존기간 체크 추가** — 신규 `BINLOG_RETENTION` 체크(CDC 모드 전용,
  Full Load에선 SKIP). CDC는 Full Load 스냅샷 시점에 잡은 binlog file:position / GTID 워터마크에서
  재개하므로, CDC 시작 전에 소스 binlog가 파기되면 핸드오프에 조용한 데이터 갭이 생깁니다. 이 체크는
  RDS `binlog retention hours`(`mysql.rds_configuration`에서 읽음; 미설정 = 공격적 파기)를 읽고,
  self-managed 폴백(`binlog_expire_logs_seconds` / `expire_logs_days`, `0` = 자동 파기 비활성 = 안전)도
  지원합니다. 24h 미만이면 **WARN**(비차단, Property 14) + 조치(`CALL mysql.rds_set_configuration('binlog
  retention hours', 168)`), 판별 불가면 INFO. RDS CDC의 전형적 함정을 메웁니다. Full Load의 소스
  체크(연결 + SELECT 권한 + 테이블별 PK)는 변경 없음 — 보충 불필요.

## v0.1.385

### 변경 (Changed)

- **앱 이미지를 `0.1.384`로 재게시하고 기본값을 그것으로 repoint했습니다.** `0.1.384` 이미지(AI DBA
  진단 툴 + 토큰 예산 수정 + Query Converter 스키마 셀렉터)를 ECR Public(`z0q0i9j0`)과 private ECR
  2곳(us-east-1, ap-northeast-2)에 푸시하고, `cloudformation.yaml`의 `ContainerImageUri` 기본값을
  `0.1.382 → 0.1.384`로 올렸습니다. 그래서 fresh git-clone 배포도 낡은 이미지 대신 수정본을
  pull합니다. (이미 배포된 스택을 새 이미지로 갱신하는 것은 별도의 명시 승인 단계입니다.)

## v0.1.384

### 추가 (Added)

- **AI DBA가 이제 Full Load / CDC 실패를 진단합니다(상태 보고를 넘어서).** read-only 툴 3개 추가
  (`ui/ai_tools.py`): `get_cdc_pipeline_diagnostics`는 "CDC가 왜 안 흐르나 / 배포가 왜 실패했나"를
  캐시된 상태로 답합니다(CFN 스택 phase, 커넥터별 RUNNING/FAILED, 확정된 sink stall, 실패한 배포
  스테이지 + 배포 로그의 이미 진단된 에러 tail, Full Load→CDC 워터마크 핸드오프).
  `get_prerequisite_verdicts`는 Full Load/CDC 전제조건(binlog·GTID·MSK·IAM·PK 등)을 PASS/FAIL/WARN +
  remediation + `can_proceed`로 반환합니다. `list_cdc_dlq_samples`는 (테이블, SQLSTATE)별 실제 DLQ
  에러 메시지 샘플을 반환합니다. `get_full_load_status`/`list_failed_full_load_tables`에도 테이블별
  `rows_skipped`/`rows_quarantined`/`attempts` 상세가 추가됐습니다. 모두 캐시/로컬(질문마다 추가
  AWS 호출 없음)이고 자격증명·행 데이터 없음 — 실패 행의 PK 값은 의도적으로 제외(Property 7).

## v0.1.383

### 변경 (Changed)

- **AI DBA의 read-only 툴들을 `ui/app.py`에서 별도 모듈 `ui/ai_tools.py`로 분리했습니다.**
  툴 스키마, 시스템 프롬프트 힌트, ~400줄짜리 `_ai_tool_execute` 본문이 한 모듈에 모였고,
  `build_ai_tool_executor(...)` 팩토리가 페이지의 스토어 + Full Load 속도/ETA 헬퍼를 받아
  executor를 반환합니다(팩토리라 app 전역을 import할 필요가 없어 순환 import 회피). 동작 보존
  이동(툴 로직 불변)이며 `build_page`는 배선만 합니다. 클로저였을 땐 불가능했던 executor 단위
  테스트가 이제 가능합니다(신규 `tests/test_ai_tools.py`). Full Load/CDC 실패 진단 툴을 깔끔히
  추가할 토대입니다.

## v0.1.382

### 수정 (Fixed)

- **추론이 많은 턴(예: Query Converter의 "Tune with AI DBA")에서 AI DBA 응답이 "AI reply
  unavailable / 파싱 불가"로 실패하던 문제를 고쳤습니다.** 현재 모델(Claude 5 계열)은 extended
  thinking을 쓰고 thinking 토큰이 `max_tokens`에 포함되는데, 채팅/가이던스 한도가 1536이라
  한 턴이 예산을 전부 thinking에 써버리고 답변 텍스트 없이 멈춰(`stop_reason=max_tokens`) 파싱
  불가로 표시됐습니다. 이제 생성 예산을 넉넉히(8192) 둬 thinking + 전체 답변이 모두 들어갑니다.
  답변 간결함은 여전히 `_RESPONSE_STYLE`이 통제하므로 일반 답변이 길어지지 않습니다.

### 변경 (Changed)

- **토큰 예산을 화면/기능별이 아니라 호출 형태(call shape)별로 둡니다.** AI DBA가 하나의 상시
  패널이 된 만큼, 모든 대화 턴(object guidance, 그라운디드 챗, 툴 호출 챗, CDC 에러 챗)이 단일
  `_CHAT_MAX_TOKENS`를 공유합니다 — 채팅 예산을 한 곳에서 조정하고, 화면마다 동기화할 한도가
  없습니다. 나머지 예산은 형태가 실제로 다른 것뿐입니다: 일회성 assessment 리포트와 권한 프로브
  (`max_tokens=1`, 출력 무시). 내부 변경입니다.

## v0.1.381

### 변경 (Changed)

- **Query Converter의 "Test on target"이 정규화되지 않은 테이블을 올바른 스키마에서 해석하고,
  스키마를 직접 고를 수 있게 되었습니다.** `SELECT ... FROM "orders"`처럼 변환된 쿼리가 기본
  `public` search_path에서 테스트돼, `<database>` 이름의 스키마로 마이그레이션된 테이블이
  `relation "orders" does not exist (SQLSTATE 42P01)`로 실패했습니다. 이제 테스트가 스키마를
  견고하게 해석합니다 — 연결된 소스 데이터베이스(MySQL DB는 같은 이름의 PG 스키마로 매핑)가
  타깃에 있으면 그것을, 없고 타깃 유저 스키마가 하나뿐이면 그것을 사용합니다. 그리고 선택적
  **"Test against schema"** 셀렉터(타깃 유저 스키마 목록을 백그라운드로 채우고, 추론된 스키마를
  기본값으로)를 추가해, 테이블이 다른 스키마로 마이그레이션된 경우 대상을 바꿀 수 있습니다.
  `42P01` 거부 시에는 raw 에러 뒤에 어떤 스키마에서 테스트했는지와 해결 방법을 담은 실행 가능한
  힌트를 함께 보여줍니다. 스키마를 처음부터 강제하지 않고(Convert에는 필요 없음) 추론하되
  override로만 노출합니다.

## v0.1.380

### 변경 (Changed)

- **AI DBA 패널을 마우스 드래그로 크기 조절할 수 있게 되었고, 기본 너비도 좁아졌습니다.** 패널
  왼쪽 경계를 드래그하면 원하는 너비로 조절할 수 있습니다. 그 경계에 **상시 표시되는 grip**(호버 시
  강조)이 있어 드래그 가능함을 알 수 있고, `ew-resize` 커서가 함께 표시됩니다. 직접 정한 너비는
  기억되어, 이후 브라우저 창 크기가 바뀌어도 덮어써지지 않습니다. 자동(기본) 너비는 뷰포트의
  40% → 30%로 줄여, 처음 열 때 Tool UI를 덜 밀어냅니다(가독성을 위해 여전히 360–660px 범위로 제한).
  드래그로 정한 너비는 창 크기에만 맞춰 제한됩니다(Tool UI가 최소 200px는 유지). UI 전용 변경입니다.

- **마이그레이션 개요 다이어그램을 세 개의 독립 카드**(Source → Migration Tool → Target)로 재설계했습니다.
  기존의 통합 단일 패널을 대체하며, 카드는 **중립 회색 테두리·헤더 밴드**와 회색 점선 커넥터로 연결됩니다.
  소스/타깃 카드는 엔진 정보와 함께 엔드포인트를 클립보드 복사가 가능한 "코드 레이블"로, 나머지 항목은
  Endpoint → Instance type → Region 순의 한 줄 행으로 보여줍니다. 파란색으로 강조된 Migration Tool
  카드에는 톱니바퀴 타일, "Convert · Load · Validate" 헤더 태그라인, 현재 단계가 표시됩니다. 다이어그램
  아래 여정 스텝퍼는 얇게 줄였습니다. 디자인 시스템에 재사용 가능한 `render_status_pill`(Cloudscape
  StatusIndicator)을 tinted 상태 배지의 단일 소스로 추가했습니다. UI 전용이며, 다이어그램의 데이터 산출
  로직(`build_migration_diagram`)은 변경되지 않았습니다.

- **각 스텝의 중복 상태 배지 제거** — Evaluation·Schema Conversion 화면에서 공유 스텝 헤더가 이미
  상태를 보여주므로 하위의 중복 배지를 없앴습니다. Data Migration 상태는 단계별(Full Load / CDC)로
  의미가 달라 그대로 유지합니다. Data Migration 옵션 카드 문구도 소폭 명확화했습니다.

## v0.1.378

### Security

- **DSQL 싱크 커넥터 플러그인을 PostgreSQL JDBC(pgjdbc) 42.7.11 → 42.7.12로 재빌드**하여 새로 게시된
  Dependabot 경보(pgjdbc silent channel-binding 인증 다운그레이드, CVE-2026-54291, 42.7.4–42.7.11
  영향 — 직전 42.7.11도 범위 내였음)를 해소. 싱크 jar만 변경(`PLUGIN_VERSION` v34 → v35); Debezium
  플러그인과 오프셋 시더 zip은 그대로. 실제 위험은 낮음(다운그레이드는 MITM + `channelBinding` 의존이
  있어야 성립하며 싱크는 신뢰된 Aurora DSQL에 TLS로 연결). 정식 재빌드 플로우로 처리 — Dependabot의
  매니페스트-only PR은 커밋된 shaded jar를 42.7.11로 남겨둠. 새 플러그인 반영은 cdc-stack 재배포
  (Delete + Deploy 인프라) 필요.

## v0.1.377

### Security

- **DSQL 싱크 커넥터 플러그인을 PostgreSQL JDBC(pgjdbc) 42.7.3 → 42.7.11로 재빌드**하여 마지막
  Dependabot 경보(pgjdbc SCRAM 인증 CPU 소진 DoS, CVE-2026-42198)를 해소. 싱크 jar만 변경
  (`PLUGIN_VERSION` v33 → v34); Debezium 플러그인과 오프셋 시더 zip은 그대로. 실제 위험은 낮음
  (DoS는 악의적 PostgreSQL 서버가 있어야 성립하며 싱크는 신뢰된 Aurora DSQL에만 연결)이나 경보
  정리를 위해 상향. 새 플러그인 반영은 cdc-stack 재배포(Delete + Deploy 인프라)가 필요 — 실행 중인
  스택은 그때까지 기존 플러그인 유지.

## v0.1.376

### Security

- **Dependabot 경보 해소를 위해 전이 웹 스택 의존성 2개 상향**(둘 다 NiceGUI / FastAPI가
  끌어오는 것으로 first-party 아님): **aiohttp 3.14.1 → 3.14.3**(HTTP 응답 파서 OOB read
  CVE-2026-69244 + WebSocket 관련 medium 2건 해소), **starlette 1.3.0 → 1.6.0**
  (`request.form()` DoS CVE-2026-54283 해소). 둘 다 NiceGUI/FastAPI 허용 범위 내이며 테스트는
  그린 유지. 커넥터의 pgjdbc SCRAM-DoS 경보는 sink jar 재빌드가 필요하고 악의적 PostgreSQL
  서버가 있어야 성립(신뢰된 Aurora DSQL 타깃에선 배제) — 별도 처리.

## v0.1.375

### Fixed

- **커밋된 `offset-seeder-lambda.zip`에서 유지보수자 로컬 빌드 경로(`/Users/<user>/...`) 제거.**
  vendoring된 패키지들의 `.dist-info/RECORD` 매니페스트가 빌드 머신의 절대 `.pyc` 캐시 경로를
  담아 개인 핸들이 배포 아티팩트에 박혀 있었음. 해당 매니페스트 줄만 제거(10개 RECORD, 457줄) —
  모든 패키지 파일과 Lambda 소스(`seeder.py`, `cfnresponse.py`)는 byte-identical이라 Lambda
  동작은 변하지 않음. `PLUGIN_VERSION` 범프 없음(immutable MSK Connect 플러그인은 그대로).

## v0.1.374

### Changed

- **Fargate `ContainerImageUri` 기본값을 새로 게시한 `:0.1.373` ECR Public 이미지로 변경**
  (기존 `:0.1.358`) — 기본 배포가 현재 빌드를 pull. 이미지는 아직 개인 계정 ECR Public(alias
  `z0q0i9j0`)에 임시로 호스팅됨(`cloudformation.yaml` 주석 명시) — AWS Labs/팀 소유 계정으로
  이전 예정.

## v0.1.373

AWS Labs(`github.com/awslabs/dsql-migration-toolkit`) 오픈소스 공개를 앞둔 공개 준비 정리.

### Removed

- **EC2 소스 실행 템플릿(`cloudformation-ec2.yaml`)에서 내부 전용 "임시 GitLab SSH" clone
  경로 제거**: `DeployKeySsmParam` 파라미터, `HasDeployKey` 조건, read-deploy-key IAM 정책,
  22번 포트 `GitSshEgress` 규칙, user-data의 SSH 배포키 분기. 내부 Git 호스트에서 clone하기
  위한 공개 전 스캐폴딩으로 공개 사용자에게는 무의미했습니다. 소스 취득은 이제 공개 HTTPS
  `git clone`(기본) 또는 S3 소스 tarball(제한망 / 로컬 작업본)만 남고 — 배포키도, 22번 포트
  egress도 없습니다.

### Changed

- **EC2 템플릿의 `SourceRepoUrl` 기본값이 공개 repo를 가리킵니다**
  (`https://github.com/awslabs/dsql-migration-toolkit.git`) — 개인 fork 대신.
- **`cloudformation.yaml` 최상단 설명 정정** — 이미지 빌드·푸시를 전제조건이라 하지 않으며
  (`ContainerImageUri` 기본값이 게시된 ECR Public 이미지라 빌드 불필요), job/세션 상태가
  ephemeral이 아니라 관리형 S3 버킷에 보관되어 task 교체를 넘어 durable함을 명시합니다.
- **README** 제목을 "DSQL Migration Toolkit"으로 변경(향후 비-MySQL 소스를 대비해 repo가 소스
  중립적; 현재 도구는 MySQL → DSQL 마이그레이션)하고, Quick Start `git clone`이 실제 공개 URL을
  사용합니다. pip 패키지와 CLI는 `mysql-dsql-migrator`로 유지됩니다.
- **`THIRD-PARTY-NOTICES.md`가 번들된 3개 플러그인 아티팩트를 모두 열거**합니다 — 기존에는
  Debezium jar만 다뤘습니다. 커스텀 DSQL 싱크 플러그인의 shaded 의존성(PostgreSQL JDBC / pgjdbc
  42.7.3 BSD-2-Clause; AWS SDK for Java 2.x 2.31.0 Apache-2.0; 전이적 Netty / Reactive
  Streams)과 오프셋 시더 Lambda에 vendoring된 Python 패키지(boto3, botocore, s3transfer,
  jmespath, python-dateutil, six, urllib3, click, kafka-python,
  aws-msk-iam-sasl-signer-python)를 추가했습니다.
- **`pyproject.toml`**에 `[project.urls]`(Homepage / Repository / Issues → awslabs repo)와
  `authors` 항목을 추가했습니다.
- 부수: `.gitignore`의 "일부러 커밋" 주석 보완(`offset-seeder-lambda.zip` 누락)과 stale PNG
  경로 정정; 테스트 픽스처 데이터로 쓰인 개인 핸들 일반화; 고객 설정 매뉴얼(EN/KO/JA)에서
  내부 "Property 7" 스펙 참조 제거.

## v0.1.372

### Changed

- **"이 설정은 영구적이지 않습니다" 안내를 Settings 모달 하단으로 이동**(튜닝 탭 아래). 제목과
  탭 사이의 배너로 두면 헤더와 경합했는데, 마무리 푸터 노트로 옮겨도 주의사항은 그대로 전달됩니다
  — 값은 앱 전역에 적용되고 재배포 없이 반영되며 재시작 시 배포 시점 기본값으로 되돌아갑니다(고정
  하려면 `DSQL_MIGRATOR_*` 환경 변수 설정) — 탭을 아래로 밀지 않습니다.

## v0.1.371

### Changed

- **"Start over"와 버전 라벨을 헤더에서 좌측 드로어 푸터로 이동**(Settings 아래). "Start over"는
  파괴적 동작(CDC 인프라까지 삭제할 수 있음)이라, 오클릭을 유발하던 "AI DBA" 버튼 바로 옆에서
  치웠습니다. 이제 "Settings" 행과 동일한 리스트 행(아이콘 + "Start over" + "Reset this session"
  캡션)으로 렌더링되며, 확인 다이얼로그는 여전히 전체 영향을 명시합니다. 헤더에는 AI 컨트롤
  ("What's next?" / "AI DBA")만 남았습니다.
- **AI DBA 사이드 패널 폭을 반응형으로** — 고정 660px 대신 브라우저 폭의 약 40%(최소 360px, 최대
  660px)로 클램프하고 리사이즈마다 재계산합니다. 좁은 브라우저에서 660px가 Tool UI를 너무 눌러버리던
  문제를 해결했습니다. 넓은 화면은 편안한 660px를 유지하고, 좁은 창에서는 패널이 비례해서 줄어들어
  마이그레이션 UI가 계속 쓸 만합니다.

## v0.1.370

**AI DBA가 이제 마이그레이션 전체를 아우릅니다** — Evaluation뿐 아니라 모든 단계에서, 일관되고
필요할 때만 동작하며 도구로 근거를 갖춘 하나의 어시스턴트로 확장했습니다.

### Added

- **모든 단계에 AI 배선.** CDC에는 데드레터 큐·스키마 드리프트 진단 채팅과 `get_cdc_status`
  도구(스트리밍/지연/DLQ 깊이 + 오염 테이블 + SQLSTATE/감지된 드리프트), CDC 활동 이벤트(스트리밍
  시작, 드리프트 감지, DLQ 증가, 싱크 정지)가 생겼습니다. Cut over에는 근거 기반의 재지정 레시피 /
  "지금 전환해도 안전한가?" GO-HOLD 채팅(연결 문자열 변환, IAM 토큰 발급/갱신, sslmode, OCC
  재시도, 시퀀스 타이밍, 롤백 비대칭)이 생겼습니다. Full Load에는 실패 테이블별 및 격리(quarantine)
  건별 AI 도움이, Validation의 불일치 채팅과 Schema Conversion의 경고별 채팅에는 도구가 연결됐습니다.
- **읽기 전용 도구 6종 추가**(총 15종): `get_source_object_detail`, `list_unsupported_objects`,
  `list_failed_full_load_tables`, `get_cdc_status`, `list_validation_mismatches`,
  `get_schema_apply_result` — 이제 어시스턴트가 개수만 말하지 않고 막고 있는 구체적 객체/테이블
  이름을 짚어줍니다. 스키마/개수/판정만 다루며 행 값이나 자격 증명은 절대 전달하지 않습니다(속성 7).
- **재구현 가이드** — DSQL이 변환할 수 없는 트리거/저장 루틴/예약 이벤트에 대해, 필요 시 "AI DBA에게
  재구현 방법 묻기" 동작이 각 객체 이름을 짚고 종류별 경로(애플리케이션 로직 또는 외부 스케줄러)를
  제시합니다.
- **변환 채팅의 "Use as target DDL" 푸터** — AI가 제안한 DDL 블록(denylist 검증)을 편집 가능한
  타깃으로 바로 채택 → Apply까지, 채팅 안에서 흐름을 닫습니다.
- **실시간 Full Load 모니터 카드**를 AI 패널에 고정(완료/실패 테이블 + 실패 이름 + 초당 행수 + ETA)
  — 다른 단계로 이동해도 계속 갱신됩니다. 스키마 Apply 요약 이벤트(생성/건너뜀/실패)도 함께 표시합니다.
- **"What's next?" 브리핑**을 헤더에 추가 — 다음에 할 일과 최상위 리스크(CDC DLQ/드리프트/정지, 전환
  전 CDC가 메우지 못하는 standing gap 포함)를 도구 근거로 선제 안내합니다.

### Changed

- 어시스턴트 이름을 어디서나 **"AI DBA"**로 통일했고(헤더·패널·모든 채팅 스코프), 강조 색상 팔레트를
  디자인 시스템의 단일 출처로 옮겼습니다.
- **모든 AI는 필요할 때만, 단계 간 일관되게 동작합니다** — 유일하게 자동 실행되던 AI 턴을 제거해
  (Generate가 더 이상 채팅을 자동으로 열지 않고, 상세는 배너에서 한 번의 클릭으로) 명시적 클릭 없이
  모델 호출이 발생하는 단계가 없습니다.
- 화면에서 채워지지 않던 도달 불가한 Step 2 승인/거부 "AI 제안" 검토 UI를 제거했습니다. AI-DDL 경로는
  채팅의 "Use as target DDL" 흐름입니다.

### Fixed

- **비용 안전:** 세션 도중 Connect 화면에서 AI Assist를 끄면 이제 즉시 패널이 무력화됩니다 — 입력창이
  닫히고 더 이상 어떤 모델 턴도 발생하지 않습니다.
- **속성 7:** 실패한 Full Load 테이블의 오류 메시지를 새 `list_failed_full_load_tables` AI 도구가
  전달하기 전에 정제(`safe_error_message` — 드라이버의 `DETAIL: Failing row contains (...)` 줄 제거)
  하여, 테이블 단위 실패가 행의 컬럼 값을 모델로 흘려보낼 수 없게 했습니다.
- **입력창이 더 이상 잠기지 않습니다** — 스트리밍 응답 중 다른 단계로 이동하거나(스트리밍 타이머를
  영구 패널에 고정), 객체 스코프 채팅을 복원한 재시작 이후(일반 어시스턴트로 폴백)에도 정상입니다.
- **Query Converter "Test rewrite on target":** 데이터를 변경하는 CTE를 절대 실행하지 않고
  (`WITH … (DELETE/INSERT/UPDATE) …`는 거부 — 재테스트는 EXPLAIN ANALYZE로 실행되어 타깃에 쓰기가
  일어날 수 있었음), 소스 `search_path`를 적용해 미한정 이름 재작성이 잘못 거부되지 않게 하며,
  주의문(행 집합 동치가 아니라 비용/실행 가능성만 증명, 제안 인덱스는 생성되지 않음)을 덧붙입니다.
- Schema Conversion의 경고별 AI 아이콘이 이제 일반적인 "이 테이블 변환을 설명해줘"가 아니라 바로 그
  경고를 채팅 질문으로 넣습니다.

## v0.1.369

### Fixed

- **앱 재시작으로 중단된 Evaluation이 "Starting evaluation… 0%"에서 무한 회전하던 문제를
  고쳤습니다.** 재시작이 단계를 ``IN_PROGRESS``로 복원했지만 백그라운드 잡은 살아남지 못해 폴링이
  진행시킬 대상이 없었습니다. 이제 잡이 사라진 stale ``IN_PROGRESS`` 단계를 ``NOT_STARTED``로
  되돌려(“재시작으로 중단됨 — 다시 실행하세요” 안내와 함께) 스피너를 멈추고 Run 버튼을 되살립니다.
  Evaluation은 읽기 전용이라 잃은 것은 없습니다.

## v0.1.368

AI 어시스턴트가 객체별 Q&A 창에서 **마이그레이션을 이해하는 에이전트형 도우미**로 커졌습니다.

### Added

- **도구를 쓰는 AI (인-프로세스 함수 호출, MCP 서버 아님).** general 채팅과 각 객체/finding
  채팅이 읽기 전용·비밀정보 없는 도구를 호출해 마이그레이션의 실제 데이터로 답합니다: 변환된
  테이블 목록, 객체의 변환 DSQL DDL, 분류별 평가 객체 조회, 검증 판정, Full Load/CDC 상태,
  그리고 **타겟 DSQL 라이브 조회**(존재하는 테이블/스키마/행 수). 결과는 마크다운 표·코드로
  렌더링됩니다. 도구는 스키마/개수/판정만 반환하며 행 값·크리덴셜은 절대 반환하지 않습니다(Property 7).
- **활동 피드.** 주요 액션이 패널에 결정적 타임라인 이벤트로 반영됩니다: 평가(자동/검토/미지원
  분포 막대 시각화 포함), 스키마 생성+적용, Full Load 시작, 검증, Cut over, 연결 테스트, 단계 이동.
  접힌 재열기 탭에 안 읽음 개수 배지를 표시합니다.
- **연결 에러 AI 도움말.** 실패한 연결 테스트를 자동 기록하고, 입력한 실제 값 기준으로 진단하는
  "Ask AI to help fix this" 원클릭 버튼을 제공합니다.
- Evaluation의 **finding별 AI 가이드 아이콘**, 스트리밍 답변 **중지 버튼**, 입력창 아래 **연결된 모델 칩**.

### Changed

- **실제 채팅 UI:** 넓은 여러 줄 입력창(Enter 전송, Shift+Enter 줄바꿈; 붙여넣기용 상한 1000→4000),
  전체 너비 답변, 넓어진 패널, 글자 수 카운터, 활동 칩 + 분포 막대의 디자인 시스템 컴포넌트화
  (`ui/design.py` 단일 소스).
- **컨텍스트 기반, 일반론 금지.** 모든 채팅이 결정적 크로스-스텝 컨텍스트(source/target 좌표·버전,
  마이그레이션 유형, 평가/스키마 적용/Full Load/CDC/검증 상태, 연결된 모델)와 공용 응답 스타일
  지시문으로 그라운딩됩니다: 주어진 사실/도구로 스캔하기 쉬운 마크다운으로 답하고 교과서식 일반론은
  금지. 객체별 채팅도 이제 거절하지 않고 도구로 전체 마이그레이션 질문에 답합니다.
- **지속되는 대화.** AI 대화가 브라우저 새로고침뿐 아니라 **예기치 않은 앱 재시작/크래시에도** 유지
  됩니다(세션 스냅샷에 최근 메시지 한도로 저장). "Start over"는 여전히 지웁니다.

### Fixed

- 백그라운드 잡 스레드에서 post된 활동 이벤트가 이제 실시간으로 렌더링됩니다(이전엔 조용히 누락).
  UI 루프 드레인 타이머로 처리; 복원되어 열린 패널에서 입력창이 비활성으로 막히던 문제도 해결.

## v0.1.367

### Changed

- **AI 패널의 입력창을 단일 줄 필드에서 넓은 여러 줄 채팅 상자로 바꿨습니다.** 후속 질문은 붙여넣은
  DDL/SQL 스니펫이거나 몇 문장인 경우가 많으므로, 입력창을 자동 확장 텍스트에어리어로 바꿨습니다: 처음에
  몇 줄 높이로 시작해 입력에 따라 커지고, 긴 붙여넣기는 상자 안에서 스크롤되도록 상한을 두어 전송 버튼이
  화면 밖으로 밀려나지 않습니다. Enter 로 전송하고 **Shift+Enter** 로 줄바꿈을 넣습니다(줄바꿈 억제는
  클라이언트에서 처리하므로 그냥 Enter 를 눌러도 빈 줄이 남지 않습니다).
- **AI 답변이 패널 전체 너비를 사용하고, 답변마다 반복되던 ✨ 아바타 아이콘을 없앴습니다.** 답변별 아바타
  열은 가로 공간만 차지하며 모든 답변을 좁게 만들었으므로, 이제 각 답변을 전체 너비 카드로 렌더링합니다.
  덕분에 긴 안내(및 코드 블록)를 더 넓게 볼 수 있습니다.

## v0.1.366

### Changed

- **옛 화면별 AI 채팅 드로어를 은퇴시켰습니다 — 이제 상시 패널이 유일한 AI 채팅 표면입니다.** 모든 화면이
  앱 전역 패널로 딥링크(v0.1.361/365)하면서 `ai_chat_drawer.build_chat_drawer` 폴백은 프로덕션에서 죽은
  코드였으므로, 5개 화면에서 모두 제거하고 `build_chat_drawer` 다이얼로그 빌더를 삭제했습니다(해당 모듈에는
  패널이 재사용하는 순수·화면 비의존 헬퍼 — 마크다운 세그먼트화, `ChatStreamer` 계약, 가드레일 상수 —만
  남깁니다). 이전에 드로어 존재 여부로만 게이팅되던 두 화면(Schema Conversion, Query Converter)은 이제
  AI-assist 활성 여부로 명시적으로 게이팅하므로, AI가 꺼진 세션에서 이들을 통해 패널이 열리지 않습니다.
  사용자 동작 변화 없음(앱은 이미 어디서나 패널을 사용 중이었음).

## v0.1.365

### Changed

- **남은 4개 AI 채팅(Schema Conversion, Query Converter, Validation, Full Load)이 모두 상시 AI
  패널로 열리고, Evaluation 상단 안내 배너를 제거했으며, "대화당 10회 질문" 제한을 없앴습니다.** 각 화면의
  객체/테이블/주제별 AI 버튼이 이제 앱 전역 패널로 딥링크(`open_ai_scope`)되어 대화가 여정 내내 이어집니다 —
  패널이 배선되지 않은 경우(예: 테스트)에만 기존 화면별 드로어로 폴백하므로 기존 테스트 동작 변화 없음.
  중복이던 Evaluation 안내 문단("Analyze the source against the target … The report can be
  downloaded.")은 제거했습니다 — 여정 헤더, "Ready to evaluate" 카드, 그리고 리포트 자체가 이미 그 내용을
  전달합니다.
- **가드레일 재설계: 임의의 대화 턴 상한(`MAX_CHAT_TURNS = 10`)을 제거했습니다.** 이제 관련성 가드레일은
  도메인 한정 system 프롬프트(모든 채팅이 이 MySQL→Aurora DSQL 마이그레이션에 고정되고 off-topic은 정중히
  거절·주제 복귀)이고, 비용은 턴 수가 아니라 컨텍스트로 bound됩니다: strategist가 매 요청의 트랜스크립트를
  문자 예산으로 트림하므로, 대화가 아무리 길어도 턴당 비용은 bounded입니다. 메시지당 입력 길이 상한과
  단일-진행-턴 락은 유지되고, 답변은 advisory·자격증명 무포함(Property 7)입니다. (denied-topics 하드
  레이어인 Amazon Bedrock Guardrails는 선택적 향후 강화책으로 남겨둡니다.)

## v0.1.364

### Added

- **이제 AI 패널을 헤더에서 열어 "이 마이그레이션에 대해 무엇이든" 물어볼 수 있습니다(화면의 객체 버튼뿐
  아니라) — 마이그레이션 한정 가드레일 포함.** 객체 scope 없이 패널을 열면 현재 단계(`MigrationContext`)에
  그라운딩된 GENERAL 어시스턴트가 활성화되어 입력창을 바로 쓸 수 있습니다. 이 system 프롬프트는 객체별
  채팅과 동일한 가드레일을 가집니다: MySQL→Aurora DSQL 마이그레이션(스키마 변환, 데이터 마이그레이션/CDC,
  검증, 컷오버, DSQL 동작)에 못박고, off-topic 질문은 한 문장으로 정중히 거절하고 주제로 되돌립니다.
  자격증명 무포함(Property 7), 턴/길이 상한. general streamer는 재구성 가능하므로 브라우저 새로고침 후에도
  입력창이 계속 살아 있습니다(화면별 scope의 라이브 streamer는 재구성 불가라 해당 화면에서 다시 열기 전까지
  비활성). 화면 딥링크는 general scope보다 우선합니다.

## v0.1.363

### Changed

- **AI 패널이 접혔을 때 우측 가장자리에 "펼치기" 탭이 보이고, 헤더의 컨트롤이 "닫기"가 아니라 "숨기기"로
  읽힙니다.** 패널이 닫혀 있고 AI가 켜져 있으면 우측 가장자리에 작은 고정 `AI` 탭이 있어 다시 여는 방법이
  분명해집니다(헤더 버튼뿐 아니라). 패널이 열려 있는 동안에는 이 탭이 숨겨집니다. 헤더의 해제 컨트롤은
  X 대신 우측으로 접히는 chevron(툴팁 "Hide the AI assistant")입니다 — 패널은 숨겨질 뿐 대화는 유지되며
  탭이나 헤더 버튼으로 다시 불러옵니다.

## v0.1.362

### Changed

- **헤더의 AI 패널 토글이 이제 아이콘 하나가 아니라 라벨이 있는 "AI assistant" 버튼입니다.** 그래서 사이드
  패널을 여닫는 버튼임이 분명해집니다(`auto_awesome` 아이콘만으로는 무슨 동작인지 알 수 없었음).
  "Start over" 버튼과 동일한 스타일이며, 툴팁도 "Open or close the AI assistant panel"로 명확해졌습니다.

## v0.1.361

### Added

- **상시 AI 어시스턴트 패널이 앱 셸에 실제로 배선되었고, Evaluation 화면의 AI guidance가 이 패널로
  열립니다.** AI 경험 개편의 두 번째 증분: `build_workflow_sidebar`가 패널을 1회 생성(콘텐츠 새로고침에도
  살아남는 우측 드로어)하고, 언제든 열고/닫을 수 있는 상시 `auto_awesome` **헤더 토글**을 추가하며, 기준
  컨텍스트 칩("지금 어디인지")을 표시합니다. 패널 핸들은 `app.py`로 반환되어 화면의 AI 버튼과 단계별
  `MigrationContext`를 패널로 라우팅합니다. Evaluation의 객체별 "AI guidance"는 이제 패널로 딥링크
  (`open_scope`)되어 대화가 여정 내내 유지되며, 패널이 배선되지 않은 경우(예: 테스트)에는 기존 화면별
  드로어로 우아하게 폴백합니다 — 그래서 다른 화면들은 아직 동작/테스트 변경이 없습니다. Schema
  Conversion, Query Converter, Validation, Full Load는 아직 화면별 드로어를 열며, 이들의 이관과 옛 드로어
  은퇴는 다음 증분입니다.

## v0.1.360

### Added

- **(내부용, 아직 사용자 비노출) 전여정 상시 AI 어시스턴트 패널의 기반.** AI 경험 개편의 첫 증분(화면마다
  따로 뜨고 열 때마다 초기화되던 5개 채팅 → 여정 내내 상주하며 대화가 유지되는 패널 1개):
  세션 기반 대화 모델(`SessionConnectionState.ai_conversation`의 `AiConversation`/`AiScope`/
  `MigrationContext`) + `ui/ai_panel.py` 컴포넌트 — 세션에서 렌더하는 Cloudscape 스타일 우측 드로어(그래서
  트랜스크립트·열림상태가 열고닫기·단계이동·브라우저 새로고침에도 유지), 답변 스트리밍, `open_scope`로
  주제별 딥링크(scope 전환 시 구분선, 스트리머는 현재 scope 턴만으로 그라운딩하고 전체 트랜스크립트는
  스크롤백으로 유지). 자격증명 무포함(Property 7), advisory·결정적 우선. 아직 셸/화면에 배선되지 않았고
  (헤더 토글·우측 드로어·5개 화면 이관·옛 드로어 은퇴는 후속), 이번 릴리스에 사용자 동작 변화는 없음.

## v0.1.359

### Changed

- **fresh-clone 기본 이미지를 `0.1.344` → `0.1.358`로 올렸습니다.** `deploy/cloudformation.yaml`의
  `ContainerImageUri` 기본값이 새로 재퍼블리시한 public 이미지
  (`public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.358`)를 가리키도록 바꿔, `git clone` 후 배포하면
  오래된 빌드가 아니라 현재 빌드를 받습니다. `0.1.358` 이미지는 3개 레지스트리(public `z0q0i9j0`,
  private `us-east-1`, private `ap-northeast-2`) 모두에 퍼블리시했고, 배포된 Seoul 스택
  (`mysql-dsql-migrator-seoul`)도 이 이미지로 업데이트했습니다. 드리프트 가드(app patch − default patch,
  0–20 범위 유지)는 이제 1입니다.

## v0.1.358

### Changed

- **Full Load 소스 부하 스로틀(v0.1.357)이 이제 런타임에서 조정 가능한 Settings 노브가 되었고, 일시정지
  상태가 진행 캡션에 표시됩니다.** 옵트인 governor를 Fargate에서 실제로 쓸 수 있게 하는 후속 작업입니다
  (Fargate는 컨테이너 환경변수가 배포 시 고정되고, 앱은 웹 UI로만 접근 가능):
  - **Settings 탭 노브.** `full_load_max_source_threads_running`이 런타임 튜닝 노브(Settings → Full
    Load)가 되어, 운영자가 브라우저에서 켜기/조정/끄기를 할 수 있습니다 — Fargate의 유일한 설정 경로 —
    그리고 다른 Full Load 노브들처럼 다음 Full Load 실행 / "Retry failed tables"부터 적용됩니다(재배포
    불필요). 정수 노브 체계에 맞추기 위해 필드를 `Optional[int]`(미설정=off)에서 **0 = off**인 `int`(기본값
    0)로 변경했습니다. env 키는 그대로이며 0/미설정 모두 "스로틀 없음"입니다. 범위 0–10000.
  - **진행 캡션 힌트.** governor가 어떤 테이블의 읽기를 일시정지시키는 동안, Full Load 진행 캡션에
    "— paused on source load (N table(s): source Threads_running over the configured ceiling)"가
    덧붙습니다. 그래서 의도된 스로틀이 멈춤(hang)으로 오인되지 않습니다. 워커가 pause/resume 전이를 진행
    드레인에 보고하고(테이블 이름만 — Property 7), 드레인이 잡에 테이블별 일시정지-리더 카운트
    (`MigrationJob.throttled_tables`, additive/기본값)를 유지합니다. 이 카운트는 기존 인메모리 잡 스냅샷에
    실려 있고 durable 잡 시그니처를 바꾸지 않으므로, 스로틀 진동이 추가 S3 쓰기를 유발하지 않습니다.

## v0.1.357

### Added

- **옵트인 Full Load 소스 부하 스로틀(`full_load_max_source_threads_running`, 미설정 = OFF)**
  (성능/안정성 + 마이그레이션 도구 리뷰에서 도출, gh-ost `--max-load` 방식). 기존 Full Load은 정적 리더
  상한(`full_load_table_parallelism` × `full_load_reader_shards` × `full_load_batch_parallelism`,
  최대 ~128 동시 리더)으로만 소스 읽기 부하를 제한할 수 있었고, 건강하지만 부하가 있는 프로덕션 소스에 대한
  선제적(proactive) 백오프는 없었습니다. 이 상한을 설정하면 각 리더가 다음 페이지를 가져오기 전에 소스의
  전역 `Threads_running`이 상한을 초과하는 동안 일시정지(PAUSE)하고, 값이 내려가면 재개합니다(협조적 취소와
  동일한 페이지 사이 지점에서 폴링하는, Stop에 즉시 반응하는 슬라이스 대기 — 페이지 도중에는 멈추지 않음).
  마이그레이션 자신의 리더도 `Threads_running`에 포함되므로, 실질적으로 소스의 활성 쿼리 동시성을 상한 근처로
  제한하여 라이브 서비스 중인 소스를 보호합니다. **일시정지 전용**(로드를 실패시키지 않음), **fail-open**
  (`SHOW GLOBAL STATUS` 읽기 실패는 "스로틀 안 함"으로 처리 → 상태 읽기 실패가 마이그레이션을 멈추지 않음),
  그리고 지표는 TTL 캐시(~2초)되어 많은 리더에서도 추가 상태 쿼리 부담이 미미합니다. 기본값 미설정 → 스로틀
  없음, 오버헤드 0. 중요: 애플리케이션의 정상 상태 `Threads_running`에 마이그레이션이 쓸 여유를 더한 값보다
  높게 설정하세요 — 너무 낮으면 읽기가 멈춥니다. 일시정지/재개 상태는 로그로 남깁니다(정지 시 WARNING, 재개
  시 INFO). UI 표면화는 governor의 `on_state_change` 훅을 통한 향후 작업입니다. 설정 키:
  `DSQL_MIGRATOR_FULL_LOAD_MAX_SOURCE_THREADS_RUNNING`.

## v0.1.356

### Changed

- **재개된(append / CDC 공존 / 샤딩된) Full Load이 더 이상 행 수에 비례해 커지는 배치별 재개 상태를
  보관하지 않고, 대신 샤드별 컴팩트 high-water만 유지합니다**(성능/안정성 리뷰에서 도출). 배치 로더의
  인프로세스 소스 드롭 재시도는 *임시* 재개 잡(테이블/샤드 리더마다 생성, 절대 영속화 안 함)으로 재시도 시
  이미 커밋된 keyset 범위를 건너뜁니다. SKIP_EXISTING 경로에서는 이 잡이 첫 행부터 전달되었고, 로더가
  배치마다 `_BatchOutcome` 하나를 보관하고 `ChunkState` 하나를 append했습니다. 그래서 십억 행 비샤딩
  테이블은 수십만 개의 객체를 누적(× 테이블 병렬도)하여 메모리 압박 로거가 경고하는 조용한 Fargate OOM에
  일조했습니다. 배치는 keyset 순서로 흐르므로(배치 `index`가 안정적인 PK 범위에 매핑) 완료된 *연속* 프리픽스는
  그 인덱스까지의 모든 범위가 커밋되었음을 의미합니다. 따라서 재시도에 필요한 재개 지점은 **샤드별로** 가장 높은
  연속 완료 배치 인덱스, 즉 배치당 객체가 아니라 샤드당 int 하나뿐입니다. 이제 로더는 (비재개 경로가 이미
  하던 것처럼) outcome을 러닝 집계로 fold하고 컴팩트한 `_BatchResumeTracker`(신규
  `MigrationJob.resume_batch_watermark`)를 전진시킵니다. 건너뛴 배치 수는 id 리스트가 아니라 단일
  카운터입니다. 순서가 어긋난 완료는 작은 리오더 버퍼가 흡수하고, FAILED 배치는 해당 샤드를 *봉인*(frontier
  고정 + 버퍼 폐기)하여 샤드 중간 실패가 메모리를 다시 키우지 못하게 합니다. 재시도는 frontier 이후를 멱등하게
  재실행합니다. 재개는 이전과 동일한 대상으로 수렴하며, 유일한 동작 변화는 갭 *이후* 완료된 배치가 개별적으로
  건너뛰어지지 않고 재개 시 재실행된다는 점입니다(`INSERT ... ON CONFLICT`로 멱등). 영속화·UI 표시·재시작
  생존 대상인 **테이블** 단위 durable 잡은 변경되지 않으며, 신규 필드는 additive·기본값이 있어 이미 저장된
  잡 스냅샷도 그대로 역직렬화됩니다.

## v0.1.355

### Changed

- **검증(Validation)의 CHECKSUM이 이제 테이블 전체를 한 번에 `SELECT SUM(...)` 스캔하지 않고
  keyset PK 페이지 단위로 계산됩니다. 그래서 대용량 테이블도 Aurora DSQL에서 실제로 체크섬을 낼 수
  있습니다**(성능/안정성 리뷰에서 도출). 테이블별 체크섬은 검증 경로에 마지막으로 남아 있던 무제한
  풀 스캔이었습니다(행 수 비교와 PK 대사(reconcile)는 이미 keyset 페이징). 큰 테이블에 대한 단일
  `SELECT SUM(md5-prefix) FROM table`은 DSQL의 하드한 트랜잭션 ~300초 제한을 초과하므로 체크섬이
  끝나지 않고, 대용량 테이블의 CHECKSUM 모드 검증이 사실상 불가능했습니다. 이제 행별 체크섬 토큰을
  분리해(`_mysql_row_token` / `_pg_row_token` — 전체 테이블 체크섬·행 차이 샘플·신규 페이지 빌더가
  공유하여 서로 어긋날 수 없음), 단일 컬럼 PK인 경우 양쪽 엔진이 `WHERE pk > :last ORDER BY pk
  LIMIT N` 페이지마다 토큰을 합산하고 페이지별 부분합을 Python에서 누적합니다. 토큰이 행별이고 `SUM`은
  순서 무관이며, 단일 컬럼 PK가 행을 서로 겹치지 않고 빠짐없이 덮는 페이지들로 분할하므로, 누적 합계는
  전체 테이블 체크섬과 정확히 같으면서도 모든 statement가 300초 제한 아래에 머물고 메모리는 한 페이지로
  고정됩니다. DSQL 쪽은 v0.1.353의 재연결 프록시와 결합됩니다(~1시간 연결 수명 제한에 걸린 페이지는
  마지막 PK부터 재실행). MySQL 쪽도 동일하게 페이징하여 양쪽 엔진이 같은 방식(정수 합계 반환)으로
  누적하고(따라서 페이징한 쪽과 전체 스캔한 쪽을 비교하는 일이 없음), 제한 없는 단일 `SUM` statement가
  실행되지 않습니다. 소스 페이징은 검증이 테이블마다 이미 여는
  `START TRANSACTION WITH CONSISTENT SNAPSHOT` 안에서 이뤄지므로, 페이징해도 소스 체크섬이 보는
  스냅샷은 달라지지 않습니다. 복합/누락 PK는 전체 테이블 단일 스캔 폴백을 유지합니다(복합 PK
  `COUNT(*)`처럼 문서화된 잔여 항목이며, MySQL은 statement 제한이 없어 폴백이 안전).

## v0.1.354

### Changed

- **Full Load 리더 샤딩이 이제 단일 정수 PK뿐 아니라 선두 컬럼이 정수인 복합 PK 테이블도 병렬화합니다**
  (마이그레이션 도구 아키텍처 리뷰 반영; 적대적 설계·검증 후 범위 확정). 기존에는 단일 정수 PK만
  range-샤딩 가능해, 예컨대 `(tenant_id, id)` 복합 PK 대형 테이블이 단일 스레드로 로드됐습니다 —
  수십억 행 스케일 지향과 모순. `shardable_int_pk`를 `shardable_leading_int_pk`로 일반화: 선두 PK
  컬럼이 정수면 단일·복합 모두 그 선두 컬럼으로 샤딩하고, `keyset_stream`이 복합 키에도 선두-컬럼
  범위 경계(`>= :lo AND < :hi`)를 적용합니다(기존 5.7-안전 렉시코그래픽 disjunction 커서와 AND —
  커서는 무변경). 정확성은 증명 가능하며 적대적으로 검증했습니다: 정수 컬럼은 collation이 없어
  MIN/MAX 산술 경계가 MySQL 수치 순서로 강하게 증가 → K개 샤드 범위가 disjoint + 전체 커버, 경계가
  선두 값에만 적용되므로 같은 선두 값의 모든 행은 한 샤드에 co-locate(복합 키가 샤드 간에 쪼개지지
  않음). 경계 계산은 스캔-프리 유지(선두 컬럼 `MIN`/`MAX` 한 번). 비정수 선두 컬럼(문자열/UUID/
  decimal/시간/binary)은 의도적으로 단일-리더 유지: 이들 정렬은 collation 의존적이고(대소문자/악센트
  무시 collation은 바이트 순서 ≠ 정렬 순서, 설계 검증에서 문자열/타임스탬프 경계 방식에 실제
  overlap/gap/크래시 위험 발견), 단일-리더 폴백은 항상 정확합니다(병렬만 안 될 뿐). 단일 정수 PK
  동작은 불변.

## v0.1.353

### Fixed

- **검증(Validation)이 이제 타깃 DSQL 커넥션이 수명을 다하면 재연결·재개하며, 테이블을 영구 error로
  처리해 cut-over를 막지 않습니다** (성능/안정성 리뷰에서 발견). Aurora DSQL은 ~1시간 최대 커넥션
  수명에서 커넥션을 강제 종료합니다. 검증은 비교 단위마다 타깃 커넥션을 하나 열어(병렬 경로는 테이블당
  하나, 직렬 경로는 전체에 하나) count + checksum + keyset PK reconcile + orphan 읽기 전체에 재사용하고
  재연결이 없었습니다 — 그래서 검증이 ~1h를 넘기면(수십억 행 테이블 하나의 keyset count/reconcile, 또는
  직렬 모드의 다중 테이블 실행) 커넥션 드롭에 걸려 그 테이블이 error로 기록되고, reconcile은 재연결 없이
  재시작하므로 그 테이블은 영영 통과 못 해 cut-over 게이트를 막았습니다. 이는 write 경로에서 이미
  하드닝한 노후-커넥션 클래스(`schema_applier._run_ddls_reconnecting`, 배치 로더 풀, v0.1.344)와 동일한데
  검증 read 경로엔 없던 것입니다. 이제 타깃 커넥션을 투명 재연결 프록시로 감쌉니다: 커넥션 레벨 일시
  오류(SQLSTATE class 08 / no-SQLSTATE, `is_transient_connection_error`)에서 죽은 커넥션을 폐기하고
  재연결(짧은 수명의 IAM 토큰 재발급, 제한된 재시도 + 짧은 백오프)한 뒤 진행 중이던 문장을 재실행합니다.
  모든 타깃 읽기는 읽기전용·멱등이고 keyset 페이저는 자체 `WHERE pk > :last` 경계를 가지므로, 페이지
  도중 드롭돼도 재스캔이 아니라 마지막 PK부터 재개합니다. 실제 쿼리/제약 오류는 그대로 전파됩니다.

### Changed

- **data_migration 패키지 레이아웃을 일관되고 정직하게 정리(동작 변경 없음), 아키텍처 리뷰 반영.**
  이 패키지는 하이브리드(CDC는 `_cdc_*` 피처 슬라이스, 나머지는 레이어)였고 이름 2개가 오해를
  일으켰습니다. 일관·정직한 컨벤션으로 개명: `ui/data_migration/_engine.py` →
  **`_full_load_engine.py`**(Full Load 백엔드 엔진 — 이제 `_full_load_ui.py`와 대칭),
  `ui/data_migration/_status.py` → **`_cdc_status.py`**(사실상 전부 CDC인데 generic 이름이
  이를 숨김). 모든 importer(src+테스트) 갱신; private 서브모듈이라 re-export shim 없음. 의도된
  레이아웃을 패키지 `__init__` docstring에 문서화 — CDC는 더 큰 서브시스템이라 정당하게 더 많은
  파일에 걸침(`_cdc_ui`/`_cdc_monitoring`/`_cdc_state`/`_cdc_status` + `core/cdc*`), Full Load는
  타이트한 파이프라인(`_full_load_engine`/`_full_load_ui` + `core/exporter`/`batched_import`),
  `_models`/`_state`는 Full Load → CDC watermark 핸드오프로 결합된 공용 레이어 — 즉 파일 수는
  강제 대칭이 아니라 본질적 복잡도를 따릅니다. `full_load_error_*` 리더와 `_current_job`은 의도적으로
  `_cdc_status`에서 옮기지 않음: FL/CDC 에러로그 뷰가 `is_cdc_error_record`를 공유하므로(옮기면
  응집이 깨지고 CDC predicate가 FL 모듈로 끌려감), `_current_job`의 주 사용자는 `_cdc_status`
  자신이기 때문 — 대신 모듈 docstring이 이 범위를 정직하게 명시합니다.

## v0.1.351

### Changed

- **유지보수 리팩터(동작 변경 없음), 리팩터 기회 백로그 반영.** `ui/data_migration/_cdc_ui.py`
  (5415 → 3695줄)를 2단계로 세 모듈로 분리: (1) 순수 CDC 상태/단계 predicate
  (`cdc_streaming_started`, `cdc_pipeline_live`, `cdc_monitoring_visible`, `cdc_teardown_badge`,
  `cdc_infra_deploy_in_flight`, `_cdc_is_streaming`, `_CDC_POLL_INTERVAL_SECONDS`) → 새
  `_cdc_state.py`; 이어 (2) ~1600줄의 스트리밍 후 모니터링/DLQ/상태 렌더 패널
  (`_render_migration_table_status`, `_render_cdc_live_monitoring`, `_render_cdc_dlq_panel` +
  하위 패널, 스키마 드리프트 배너, `lob_exclusion_lock`, CDC 핸들링 패널 등) → 새
  `_cdc_monitoring.py`(predicate를 `_cdc_ui`가 아니라 `_cdc_state`에서 import). predicate 분리를
  먼저 해야 했습니다 — 그래야 `_cdc_ui` ↔ `_cdc_monitoring` 순환 import를 만드는 back-edge가
  사라집니다. `_cdc_ui.py`가 이동한 모든 이름을 re-export하므로 모든 소비자/테스트 import는 그대로
  동작합니다. 전 구간 단방향(`_cdc_state` → `_status`; `_cdc_monitoring` →
  `_cdc_state`/`_models`/`_status`/`core`/`ui`). 동작 변경 없음.

## v0.1.350

### Changed

- **유지보수 리팩터(동작 변경 없음), 리팩터 기회 백로그 반영.** `ui/data_migration/__init__.py`
  (5386 → 3384줄)에서 Full Load 렌더 클러스터를 새 형제 모듈 `ui/data_migration/_full_load_ui.py`로
  분리 — watermark·load-status 렌더러, ~830줄 `_render_full_load_step`, 셀/툴팁 포매터, quarantine
  헬퍼, progress/completeness/error-log 렌더러(및 작은 `format_selected_workloads` 헤드라인). 기존
  `_cdc_ui.py` 분리 방식을 그대로 따르며 패키지 `__init__` 하단에서 re-export하므로 `dm.<name>`과
  모든 소비자/테스트 import는 그대로 동작합니다. 단방향(새 모듈은 `_engine`/`_models`/`_status`/
  `_cdc_ui` + 공유 `core`/`ui`만 import, `__init__` 역참조 없음). 이동한 probe가 새 네임스페이스에서
  `DsqlConnector`/`tables_with_rows`/`target_primary_keys`를 조회하므로 테스트 1건의 monkeypatch
  대상을 새 모듈로 변경했습니다. 동작 변경 없음.

## v0.1.349

### Changed

- **유지보수 리팩터(동작 변경 없음), 리팩터 기회 백로그 반영.** `ui/schema_conversion.py`
  (5077 → 3977줄)에서 NiceGUI-무관 스키마 적용 엔진을 새 모듈 `ui/schema_conversion_apply.py`로
  분리: 적용 계약(`ApplyMode`/`ApplyObject`/`SchemaApplier` 프로토콜), OCC 재시도 오케스트레이션
  (`run_schema_apply` + `build_apply_objects`/복합-·항등-변환 계열), AI 보조 변환 단위 빌더,
  `split_sql_statements`, 그리고 `DsqlSchemaApplier` 어댑터 + `default_applier_factory`. 이는
  NiceGUI 의존이 없는 순수 도메인/적용 로직(파일에서 가장 많이 단위 테스트되는 부분)이며, 화면
  빌더와 렌더 헬퍼는 그대로 남습니다. 단방향(새 모듈은 stdlib + `core.*` + `ui.ai_assist`만 import,
  역참조 없음). `schema_conversion.py`가 이동한 모든 이름을 re-export하므로 모든 소비자/테스트
  import은 그대로 동작합니다. 동작 변경 없음.

## v0.1.348

### Changed

- **유지보수 리팩터(동작 변경 없음), 리팩터 기회 리뷰 결과 반영.** `core/cdc_deployer.py`
  (2196 → 1450줄)에서 상태를 가진 AWS/CloudFormation 래퍼를 새 모듈
  `core/cdc_stack_deployer.py`로 분리: `CdcStackDeployer` 클래스, `CdcStackDiscovery`/
  `CdcDeployError` 데이터 타입, `build_cdc_stack_deployer` 팩토리, 그리고 이들이 쓰는
  `_stack_absent_error`/`_parse_unsupported_azs`(+`_UNSUPPORTED_AZ_RE`) 헬퍼. `run_cdc_*` 배포
  오케스트레이션(`_StageDriver`, 스테이지 시더, `_wait_stack_settles`, 커넥터 로그 진단)은
  `cdc_deployer.py`에 남아 래퍼를 단방향으로 의존합니다(새 모듈은 오케스트레이션을 절대
  import하지 않음). 이동한 모든 이름을 `cdc_deployer.py`가 re-export하므로, 모든 UI/테스트
  import(`from dsql_migrator.core.cdc_deployer import CdcStackDeployer`,
  `build_cdc_stack_deployer` 등)는 그대로 동작합니다. 동작 변경 없음.

## v0.1.347

### Changed

- **유지보수 리팩터(동작 변경 없음), 리팩터 기회 리뷰 결과 반영.** `ui/workflow.py`
  (2213 → 1703줄)에서 Start-over 확인 다이얼로그와 CDC-teardown/lifecycle 배너 UI를 새 모듈
  `ui/start_over.py`로 분리: `_start_over_cdc_warning`, `_open_start_over_dialog`,
  `_cdc_teardown_banner_copy`, `_render_cdc_teardown_banner`(및 이들이 쓰는
  `_TEARDOWN_BANNER_POLL_SECONDS` 상수). 이들은 자기완결적인 teardown-safety UI 관심사로,
  각 함수가 NiceGUI `ui` 모듈과 콜백을 명시적 파라미터로 받으므로 새 모듈은 `workflow.py`에
  역의존이 없습니다(단방향으로 `build_workflow_sidebar`가 import). `workflow.py`가 이들을
  re-export하므로 `from dsql_migrator.ui.workflow import _start_over_cdc_warning`(테스트에서
  사용)는 그대로 동작합니다. `_render_reconnect_banner`는 core notice 헬퍼에 의존하므로
  의도적으로 남겨뒀습니다. 동작 변경 없음.

## v0.1.346

### Changed

- **유지보수 리팩터(동작 변경 없음), 리팩터 기회 리뷰 결과 반영.** 안전한 동작 보존
  구조 변경 2건:
  - `core/validator.py`(2066 → 1528줄)에서 순수 크로스엔진 SQL 빌더를 새 모듈
    `core/validation_sql.py`로 분리 — checksum/PK-token/keyset-page 빌더, `_checksum_kind`·
    quoting 헬퍼, `build_orphan_count_sql`, `integer_pk_column`/`single_pk_column`. 이들은
    커넥션/스레드/실행 상태를 건드리지 않는 순수 `TableDef`/`ColumnDef` → SQL 함수라, 가장
    독립적으로 테스트되는 로직을 찾기 쉬워집니다. `validator.py`가 이들을 re-export하므로
    `from dsql_migrator.core.validator import build_mysql_checksum_sql` 등 모든 소비자/테스트
    import는 그대로 동작합니다.
  - 두 개의 지연 S3 클라이언트 빌더(`JobStore._s3`, `SessionStateStore._s3`)가
    `boto3.Session(profile) or boto3.Session()` 선택을 재구현하는 대신 공유
    `aws_session.build_session` 팩토리를 통해 빌드하도록 변경 — 다른 모든 AWS 클라이언트와
    동일한 단일 크리덴셜 컨텍스트를 공유합니다. 동작은 동일합니다.

## v0.1.345

### Changed

- **기본 `ContainerImageUri`가 이제 갓 재퍼블리시한 `0.1.344` ECR Public 이미지를 가리킵니다**
  (이전 `0.1.338`). `0.1.344` 이미지를 세 개 레지스트리(ECR Public `z0q0i9j0`, 그리고 프라이빗
  us-east-1 / ap-northeast-2 저장소)에 모두 재퍼블리시했으므로, 신규 `git clone` 배포가 이제
  로드 후 인덱스 생성 수정과 Validation 리뷰 수정(0.1.340–0.1.344)이 반영된 최신 빌드를
  받습니다(기존 `0.1.338` 기본값 대신). 패치마다 재퍼블리시할 필요는 없으며(드리프트 가드가 몇
  패치 뒤처짐은 허용), 이번엔 동작 수정 묶음 이후 기본값을 갱신하는 것입니다.

## v0.1.344

### Fixed

- **로드 후 인덱스 생성이 이제 수명이 다한/끊긴 DSQL 커넥션에서 복구하며, 남은 인덱스를 전부
  헛되이 실패로 보고하지 않습니다** (커넥션 / UI 배선 리뷰에서 발견). 대용량 테이블 Full Load는
  Aurora DSQL의 최대 커넥션 지속시간(~60분)을 넘길 수 있고, 그 이후 DSQL은 풀의 커넥션을 SQLSTATE
  없이 강제 종료합니다. `_create_indexes`는 `CREATE INDEX ASYNC` 루프 전체에서 커넥션을 하나만
  lease하고, 각 DDL을 기본 조건자(SQLSTATE 40001 전용)의 OCC 재시도로 감쌌기 때문에 루프 도중의
  커넥션 드롭은 (1) 재시도되지 않고 첫 시도에서 그대로 전파되었고, (2) per-index 핸들러가 이를 삼킨
  뒤 남은 모든 DDL에 대해 **같은 죽은 커넥션을 계속 재사용**했습니다. 그 결과, 데이터가 완전하고
  재접속이면 만들어졌을 인덱스인데도 해당 테이블의 2차 인덱스가 전부 실패로 보고되었습니다(데이터
  손실은 없지만 운영자가 인덱스를 수동 재생성해야 했음). 이제 루프는 재시도 단위 **안에서** 매번
  새 커넥션을 lease하고 일시적 커넥션 드롭을 재시도 대상으로 취급합니다
  (`retryable=_is_retryable_load_error`) — 데이터 경로(`_execute_insert`)와 동일 —
  그래서 끊긴/노후 커넥션은 폐기되고 인덱스는 새 커넥션에서 생성됩니다. 진짜로 잘못된 인덱스
  DDL(예: DSQL의 24개 인덱스 한도)은 기존과 동일하게 격리·표면화됩니다.

## v0.1.343

### Fixed

- **검증(Validation)이 이제 값 비교를 하지 않은 컬럼을 공개하고, docstring의 과대주장을
  바로잡습니다** (Validation 리뷰에서 발견). FLOAT/DOUBLE·JSON 컬럼은 바이트 동일한 크로스-엔진
  텍스트 형태가 없어 CHECKSUM이 이들을 제외하므로, **비-키** float/double/json 값에만 국한된
  차이는 어떤 모드로도 감지되지 않습니다(제자리 값 수정은 행 수를 안 바꾸고, reconcile은 PK
  존재만 비교). 기존 docstring은 CHECKSUM 일치가 "데이터 자체가 같음을 의미"하고 float 동등성이
  "row-count와 reconciliation으로 커버된다"(비-키 컬럼엔 거짓)고 주장했고, 운영자에게 알림도
  없었습니다. 이제 테이블별로 제외 컬럼을 기록(`TableValidationResult.checksum_excluded_columns`)
  하고 텍스트 리포트와 cut-over 준비 패널에 표시해, "Data identical" 결과가 "이 컬럼들을 제외한
  모든 컬럼이 값 비교됨"으로 읽히게 합니다. 제외 자체는 그대로입니다(건전한 바이트 동일 크로스-엔진
  float/JSON 비교는 존재하지 않음).

## v0.1.342

### Fixed

- **검증(Validation)의 CHECKSUM이 이제 Schema-Conversion 타깃 타입 리맵을 오탐하지 않고
  존중합니다** (Validation 리뷰에서 발견). 컬럼별 체크섬 렌더링이 소스 타입 기준이라, 도구가
  직접 권장하는 비기본 리맵(예: 0/1 밖 값 때문에 `TINYINT(1)`을 `smallint`로 유지)을 적용한 뒤엔
  소스는 `'true'/'false'`, `smallint` 타깃은 `'0'/'1'`로 렌더링돼 **정상 이관된 컬럼의 모든 행이
  CHECKSUM 모드에서 false MISMATCH**했습니다(cut-over를 막을 수 있는 오탐). 이제 Validator가
  Schema-Conversion 결과에서 적용된 타깃 타입(컨버터 어휘)을 해석해 값이 실제로 저장된 방식대로
  각 컬럼을 렌더링하며, 적용 타입을 알 수 없을 때(예: 재연결 후)는 소스 기반 매핑으로 폴백합니다.
  공간/BIT 소스 기반 처리는 그대로입니다.

## v0.1.341

### Fixed

- **검증(Validation)이 이제 초대형 타깃 테이블에서도 동작합니다 — 타깃 행 수를 단일 `COUNT(*)`가
  아니라 bounded 방식으로 셉니다** (Validation 리뷰에서 발견). Aurora DSQL은 하드 300초 트랜잭션
  한계가 있는데, 검증은 테이블마다(모든 모드에서) `SELECT COUNT(*)` 하나 — 단일 트랜잭션의 전체
  스캔 — 를 실행해, 수 분 분량을 넘기면 `transaction age limit of 300s exceeded`로 실패했고,
  큰 테이블은 절대 MATCH가 안 됐습니다. UUID/`varchar` PK(Aurora DSQL 권장 형태)에서 특히 심했는데,
  이 경우 keyset reconcile도 건너뛰어 테이블을 확인할 경로가 아예 없었습니다. 이제 타깃 count는
  정수 PK면 keyset reconcile가 이미 스트리밍한 정확한 총계를 재사용하고, **임의의 단일-컬럼 PK**
  (int/uuid/varchar/binary)면 직접 keyset-페이징합니다 — 각 페이지가 300초 미만의 bounded 문장,
  메모리는 한 페이지. 복합/누락 PK는 여전히 `COUNT(*)`(문서화된 잔여 갭). 소스 count는 그대로
  (watermark 스냅샷/라이브). 참고: CHECKSUM 모드의 전체-테이블 체크섬 스캔은 별도의 아직-미해결
  잔여 항목(후속)이라, 기본 ROW_COUNT+reconcile 경로는 이제 완전히 bounded지만 CHECKSUM 모드는
  초대형 테이블에서 여전히 timeout날 수 있습니다.

## v0.1.340

### Fixed

- **검증(Validation)이 CHECKSUM 모드에서 nullable boolean(`TINYINT(1)`) 컬럼의 NULL을 더 이상
  잘못 처리하지 않습니다** (Validation 리뷰에서 발견). MySQL 측 체크섬이 NULL boolean을
  `'true'`로 렌더링했는데(`NULL = 0`은 UNKNOWN이라 `CASE`가 `ELSE`로 떨어짐), 타깃은 NULL
  boolean을 SQL NULL(공유 `~N` 센티널)로 렌더링합니다. 이로 인해 (a) 정상 이관된 NULL→NULL
  행을 **false MISMATCH**(정상 데이터에 알람 → cut-over 차단 가능)하고, (b) 소스 NULL vs
  타깃 TRUE 행을 **false MATCH**(실제 값 손상 은폐 — CHECKSUM 모드가 존재하는 바로 그
  케이스의 건전성 구멍)했습니다. 이제 MySQL 렌더가 NULL boolean에 SQL NULL을 반환(`IS NULL`
  가드)해, 다른 모든 타입과 동일한 센티널로 흘러가 양쪽 엔진이 일치합니다.

## v0.1.339

### Changed

- **앱 컨테이너 이미지를 `0.1.338`로 private ECR(us-east-1 및 ap-northeast-2)과 ECR Public에
  재퍼블리시하고, CloudFormation `ContainerImageUri` 기본값을 `0.1.338`로 갱신했습니다**
  (이전 `0.1.334`). 이제 fresh `git clone` 배포가 4 릴리스 뒤처진 기본값 대신 v0.1.335–338
  수정(스키마 변환 경고 + bytea-in-key, ZEROFILL 체크섬, `BIT(1)`/`BIT(64)` CDC 싱크)이
  반영된 이미지를 pull 합니다. 애플리케이션 코드 변경 없음.

## v0.1.338

### Fixed

- **CDC가 2^63 이상의 `BIT(64)` 값을 더 이상 손상시키지 않습니다** (`BIT(1)` 수정으로 해당
  행이 복제되기 시작한 직후, 까다로운-스키마 CDC E2E에서 발견). 싱크의 `bitsToLong`가
  Debezium의 little-endian `Bits` 바이트를 **부호 있는** `long`에 누적해, `BIT(64)` 값이
  2^63 이상이면 음수로 랩(`2^64-1` → `-1`)되어 `numeric(20,0)` 타깃에 `-1`로 저장되는 반면
  Full Load는 올바른 부호 없는 값을 저장 — 조용한 CDC 값 손상. 이제 `BigInteger`로 누적해
  `BIT(≤63)`(정수 타깃)은 `Long`, `Long.MAX_VALUE`를 넘는 `BIT(64)`(numeric 타깃)는
  `BigDecimal`을 반환합니다. DSQL 싱크 플러그인 재빌드(`PLUGIN_VERSION` v32→v33).

## v0.1.337

### Fixed

- **`BIT(1)` 컬럼이 있는 테이블의 행이 CDC에서 더 이상 통째로 유실되지 않습니다** (라이브
  클러스터 대상 까다로운-스키마 CDC E2E에서 발견). Debezium은 MySQL `BIT(1)`을 (논리 스키마
  이름 없는) 순수 Kafka boolean으로 직렬화하지만, 스키마 컨버터는 `BIT(n)`을 DSQL 정수(smallint)로
  매핑하므로, 싱크가 boolean을 smallint 컬럼에 바인딩하려다 해당 테이블의 **모든** 변경 이벤트를
  DLQ로 격리했습니다 (`SQLSTATE 42804 column "b1" is of type smallint but expression is of
  type boolean`) — 조용한 CDC 데이터 손실. 이제 `DsqlSinkTask`가 타깃 컬럼이 정수 타입일 때
  (`ParameterMetaData`로 확인) boolean 바인드를 `0`/`1`로 강제 변환합니다 — 기존 `TINYINT(1)`→
  boolean 변환의 대칭. Full Load와 CDC가 일치합니다. DSQL 싱크 플러그인 재빌드
  (`PLUGIN_VERSION` v31→v32); 새 플러그인 반영에는 CDC 인프라 Delete+Deploy(또는 새 배포)가 필요.

## v0.1.336

### Fixed

- **검증(Validation)이 MySQL `INT ZEROFILL` 컬럼을 더 이상 오탐(false-mismatch)하지 않습니다.**
  컬럼별 CHECKSUM이 소스의 ZEROFILL 정수를 `CAST(col AS CHAR)`로 렌더링해 ZEROFILL 표시
  패딩(예: `00042`)이 붙었지만, 마이그레이션된 타깃은 일반 정수(`42`)를 담고 있어 정상
  이관된 ZEROFILL 컬럼이 데이터 불일치로 보고됐습니다. 이제 소스 측은 일반 숫자값
  (`col + 0` — 표시 속성 제거)으로 렌더링해 타깃과 일치합니다. 실제 Aurora DSQL 클러스터
  대상 까다로운-스키마 변환 E2E에서 발견.

## v0.1.335

_컨버터 자체 출력을 실제 Aurora DSQL 클러스터에 종합 "까다로운 스키마"(BINARY/VARBINARY/
공간 키, PK 없음, 복합/8열 초과/255열 초과, 예약어·유니코드·초과길이 식별자, CHECK,
생성 컬럼, 표현식 인덱스, 주석, 파티션, collation)로 적용해 발견한 스키마 변환 정합성 수정._

### Fixed

- **키에 사용된 `bytea` 컬럼을 이제 조용히 넘기지 않고 명확히 경고합니다.** DSQL은 어떤
  키에든 `bytea` 컬럼을 거부합니다("datatype bytea is not supported in a key", 라이브 확인).
  BINARY/VARBINARY 기본 키(→ `bytea`)는 `CREATE TABLE`을 실패시키고, `bytea`(또는 geometry)
  컬럼의 보조/공간 인덱스는 적재 후 `CREATE INDEX ASYNC`를 실패시키는데, 컨버터는 이를 그대로
  뱉었고 유일하게 낸 경고(1 KiB 키 크기 권고)는 "The DDL itself applies fine"이라 잘못 단언했습니다.
  이제 `bytea` **기본 키**는 UNSUPPORTED로 보고하고(text/uuid/hash로 키를 바꿔 마이그레이션),
  `bytea` **보조 인덱스**는 실패할 문장을 내는 대신 **생략**하고 보고하며, 공간 인덱스 경고는
  geometry 컬럼의 SPATIAL 인덱스가 생성 불가·미발행임을 정확히 알리고, 오해를 주던 키 크기
  경고는 `bytea` 키에 대해 억제합니다.
- **기본 키가 없는 테이블을 정확히 설명합니다.** Aurora DSQL은 실제로 기본 키 없는
  `CREATE TABLE`을 **수락**합니다(라이브 확인). 그래서 경고는 더 이상 DSQL이 기본 키를
  "요구"한다고 말하지 않고, 실제 차단 요인을 설명합니다 — 본 도구의 Full Load는 기본 키
  keyset으로 행을 읽고 CDC는 기본 키로 복제하므로, PK 없는 테이블은 마이그레이션할 수
  없습니다(여전히 UNSUPPORTED; 먼저 기본 키를 추가).

### Added

- **스키마 변환이 이제 기존에 조용히 누락되던 4가지를 경고합니다.** 변환 화면이 깨끗해
  보이면서 무언가를 조용히 잃는 일이 없어집니다:
  - **초과길이/충돌 식별자** — MySQL은 64자 이름을 허용하지만 PostgreSQL·DSQL은 63바이트로
    자릅니다. 앞 63바이트가 같은 두 컬럼명은 충돌하여 `CREATE TABLE`이 거부됩니다("column
    specified more than once") — UNSUPPORTED로 보고; 잘리기만 하는 단일 63바이트 초과 이름은 권고.
  - **소스 CHECK 제약** — DSQL은 CHECK를 지원하지만 컨버터는 임의의 MySQL CHECK 표현식을
    재발행하지 않아 변환 화면에서 경고 없이 드롭되었습니다(Evaluation만 표시). 이제 변환 화면에서도 경고.
  - **함수/표현식 인덱스**(`KEY ((LOWER(email)))`) — 리플렉션이 일반 컬럼 키 파트만 유지해
    전부-표현식 인덱스는 경고 없이 통째로 드롭되었습니다. 이제 경고(적재 후 DSQL 표현식
    인덱스로 재생성).
  - **테이블/컬럼 COMMENT** — 이제 소스에서 캡처해 드롭됨을 보고(외관용; 필요하면 `COMMENT ON`으로 재추가).

## v0.1.334

_여러 CDC 리뷰 수정을 한 패치로 묶습니다 (ECR Public 이미지는 이 배치에 대해 한 번 재게시)._

### 수정 (Fixed)

- **평범한 CDC poison 행이 거짓 "source schema change detected" 배너를 띄우던 문제.**
  `classify_schema_drift`가 모든 class-22 SQLSTATE(`22001` 문자열 초과, `22003` 숫자 범위 초과, `22007` 잘못된
  datetime, `22P02` 잘못된 텍스트)를 `TYPE_CHANGE` 드리프트로 매핑했지만, 이들은 소스 DDL 변경 없이 평범한 잘못된
  데이터가 일으키는 값-단위(per-value) 거부입니다. 그래서 하나의 초과/범위-초과 격리 행이 "소스가 컬럼 타입을 변경함"으로
  보고되어, 실제 문제가 아닌 스키마 조정으로 운영자를 오도했습니다. 이제 드리프트 분류는 세 개의 구조적(structural)
  SQLSTATE(행의 컬럼 집합 / 컬럼의 선언 타입으로 결정 — 소스 DDL 변경이 유발)로 제한됩니다: `42703` → ADD COLUMN,
  `23502` → DROP COLUMN, `42804`(datatype_mismatch) → TYPE CHANGE. class-22 값 오류는 평범한 격리로 남습니다
  (DLQ 깊이에는 여전히 집계, 드리프트로는 표시 안 함).

- **모든 CDC 상태 폴링이 CloudWatch 메트릭 차원을 ~5회 재탐색하고 ~5초마다 `ListMetrics`를 다시 페이징하던 문제.**
  `applied_ops_by_table`(op 메트릭 3개)와 `replication_lag_by_table`/`replication_lag_series`(같은
  `ReplicationLagMs` 메트릭을 두 번)가 폴링마다 각각 bounded `ListMetrics` 페이지네이션을 수행했습니다 — 새 테이블이
  방출을 시작할 때만 바뀌는 데이터에 대해 tick당 5회 탐색으로, CloudWatch 비용/지연이 폴링 속도에 비례해 증가하고
  스로틀링(모니터 공백) 위험이 있었습니다. 이제 `_list_metric_dimensions`가 `(stack, metric)`별로 짧은 TTL 동안
  메모이즈되어, 폴링 내 패스와 폴링 간 재탐색을 창(window)당 메트릭당 1회 페이지네이션으로 축소합니다. 실시간
  `GetMetricData` 데이터 읽기는 캐시하지 않아 수치는 최신으로 유지됩니다.

- **늦은/헤드리스 attach 시 DLQ 뷰가 기존 격리 항목을 놓치던 문제.** 첫 CloudWatch DLQ 읽기가 최근 1시간만
  되돌아봐서, 운영자가 UI를 열기 전에 그보다 오래 dead-letter해온 CDC 실행(예: 헤드리스 `run_e2e_migration.py`
  스트림)은 이전 격리 항목을 조용히 누락했고 — 커서가 앞으로 이동하면 다시는 가져올 수 없었습니다. 이제 첫 읽기
  되돌아보기 창을 넓혀(`_DLQ_INITIAL_LOOKBACK_SECONDS`) 현실적인 late-attach 백로그를 포착합니다. 이후 폴링은
  여전히 커서에서 증분으로 읽습니다(각 읽기는 `limit`으로 제한되므로 매 폴링마다 이력을 다시 스캔하지 않음).

- **"Start CDC" 클릭이 UI 이벤트 루프에서 블로킹 AWS/파일 작업을 실행해 Fargate의 모든 브라우저 세션을 얼리던 문제.**
  Start-CDC 확인 핸들러가 배포-역할 `AssumeRole`(deployer 빌드), STS `GetCallerIdentity`, ~50 KiB 템플릿 읽기,
  config 로드를 모든 세션을 담당하는 단일 asyncio 루프에서 동기적으로 수행해서 — 클릭이 라운드트립 동안 모든 세션을
  멈추게 했습니다(STS 스로틀링 시 더 길게). 이제 그 모든 설정이 제출된 백그라운드 잡 본문(워커 스레드)에서 실행되며,
  형제인 인프라 배포 경로와 동일합니다. 이벤트 루프는 순수 params 구성과 잡 제출만 합니다.

- **CDC 모니터가 ~5초 폴링마다 전체(무제한) DLQ 에러 로그를 4–5회 재스캔하던 문제.**
  깊이 배지, 테이블별 칩, 드리프트 배너, 레코드 목록이 각각 `cdc_dlq_records`를 호출했고, 이는 append-only 에러 로그
  전체를 복사한 뒤 레코드별 CDC/Full-Load 판별을 다시 실행했습니다 — tick당 4–5회 반복되는 O(records) 작업이며,
  로그가 가장 큰 드리프트 폭주 상황에서 무한정 증가했습니다(프로젝트의 bounded-work 원칙에 정반대). 이제
  `cdc_dlq_records`가 로그의 append-only 레코드 개수(새 O(1) `ErrorLogStore.count`)로 메모이즈되어, 새 레코드가
  실제로 도착했을 때만 복사+필터를 수행합니다. 개수가 그대로면 캐시된 뷰를 반환하고, 리셋은 개수를 0으로 떨어뜨려 캐시를
  무효화합니다.

- **커넥터 CREATE_FAILED 롤백이 진단된 원인 대신 불투명한 메시지를 표면화하던 문제.**
  커넥터 실패 시 스택이 롤백되고, 커넥터-패스 대기가 (실제 이름으로 진단하는) 커넥터별 RUNNING 대기에 도달하기 전에
  예외를 던집니다 — 따라서 그 대기 자체의 롤백 진단이 원인을 표면화할 유일한 기회입니다. 그런데 조작된
  `"<src> + <sink>"` 유사 이름이 전달되어 어떤 CloudWatch 로그 스트림과도 매칭되지 않았고(`connector_log_tail`이
  스트림을 부분 문자열로 매칭), worker-log 진단이 이 주요 실패 경로에서 항상 죽어 있어 운영자는 불투명한
  "Stack operation ended in 'UPDATE_ROLLBACK_COMPLETE'"만 받았습니다. 이제 대기가 실제 커넥터 이름 목록을 받아
  각각의 worker log를 스캔하므로, 알려진 실패(소스 도달 불가, 접근 거부, 파티션 쿼터 소진, 플러그인 패키징 결함)가
  실행 가능한 안내로 표면화됩니다.

- **CDC가 MySQL `TIME(1–6)` 값의 서브초 정밀도를 잃던 문제(Full Load ↔ CDC 불일치).**
  sink의 `DebeziumTypeConverter.microsToTime`가 값을 `java.sql.Time.valueOf(LocalTime)`으로 만들었는데,
  `java.sql.Time`은 시/분/초만 담습니다 — JDK 계약상 서브초 필드를 버립니다 — 그래서 CDC로 적용된 소수 `TIME`이
  잘려서 저장됐고(소스 `12:34:56.789012` → `12:34:56`), Full Load 경로(Python `datetime.time(microsecond=…)`)는
  마이크로초를 유지했습니다. 두 쓰기 경로가 어긋나 소수-`TIME` 행마다 Validation이 불일치를 표시했습니다. 이제 컨버터가
  `java.time.LocalTime`을 반환하며, pgjdbc가 이를 `time`/`time(n)` 컬럼에 완전한 마이크로초 정밀도로 바인딩합니다
  (타임존 독립적). DSQL sink jar을 재빌드하고 커넥터 플러그인 `PLUGIN_VERSION`을 `v31`로 올립니다(`PLUGIN_VERSION`
  범프는 CDC 인프라의 Delete + Deploy가 있어야 반영됩니다).

- **CDC 비용 추정이 MSK Connect를 ~3배 과소평가하던 문제.** `estimate_cdc_hourly_cost`가 "커넥터 2개 ×
  1 MCU"($0.22/hr) 고정으로 가정했지만, 기본 배포는 2(소스) + 4(싱크) = 6 MCU라서 MSK Connect를 ~3배,
  전체 시간당 추정치를 ~30–40% 과소평가했습니다 — 툴의 비용-인식 원칙에 정반대. 이제 MSK Connect 구성요소가 실제
  소스+싱크 MCU 수 × MCU당 요율에서 파생되어 실제 배포(및 싱크 리사이즈)를 반영합니다.

- **CDC dead-letter 주의문이 디자인시스템 notice가 아닌 loose red text로 렌더링되던 문제.** "sink가 멈춘
  동안에는 0 카운트가 정상"(멈춘 sink는 격리할 레코드에 도달조차 못하므로 0 depth가 무손실의 증거가 아님) 주의문이
  맨 `text-red-700` 라벨이었는데, 이제 `render_notice(tone="warning", …)`를 사용해 박스 + 앰버 테두리 + 선행
  아이콘이 심각도를 전달합니다(디자인시스템 준수).

- **CDC 배포-역할 세션이 이제 크레덴셜을 자동 갱신하여, 장기 배포가 도중에 만료되지 않습니다(H5 근본 예방).**
  `build_assumed_role_session`이 정적 1시간 `sts:AssumeRole` 크레덴셜을 반환했는데, deployer는 1시간을 넘길 수 있는
  작업 전체(커넥터 RUNNING 대기 각 ≤45분, AZ 재시도 delete + recreate는 1시간 초과)에 대해 단일 세션을 재사용 —
  그래서 크레덴셜이 도중에 만료되고 모든 CloudFormation 읽기가 `ExpiredToken`을 던졌습니다(v0.1.333의 fail-fast가
  표면화하는 경우). 이제 운영 경로는 만료 전에 `AssumeRole`을 재실행하는 botocore `RefreshableCredentials`를 만들어
  (기반 신원에서 체이닝) 장기 작업에 유효한 크레덴셜을 공급합니다. 주입된 `session_factory` 테스트 경로는 정적(botocore
  비의존)으로 유지되어 유닛 테스트 계약을 보존합니다. 이 갱신 경로는 botocore 내부를 사용해 오프라인 end-to-end 검증이
  불가능하므로 — 신뢰하기 전에 라이브 >1시간 배포로 검증하세요. deployer의 fail-fast가 어떤 만료든 여전히 깔끔하게
  표면화합니다.

## v0.1.333

### 수정 (Fixed)

- **1시간짜리 assumed-role 크레덴셜을 초과하는 CDC 배포/시작이 거짓 "Stack operation timed out."을 보고하고 청구성 반쯤-만들어진 스택을 방치하던 문제.**
  deployer는 작업 전체에 대해 단일 `sts:AssumeRole` 세션(정적 1시간 크레덴셜)을 사용하지만, 한 번의 실행이 1시간을
  넘길 수 있습니다(커넥터 RUNNING 대기가 각 최대 45분, AZ 재시도 delete + MSK 재생성은 1시간 초과). 크레덴셜이
  만료되면 모든 CloudFormation 읽기가 `ExpiredToken`을 던졌고, `stack_status`가 이를 `None`으로 삼켰으며,
  스택-정착 대기는 그 `None`을 "일시적 오류, 계속 폴링"으로 읽어 — 스택이 실제로는 `CREATE_COMPLETE`에 도달했는데도 —
  전체 타임아웃을 소진한 뒤 잘못된 타임아웃을 보고했습니다. 이제 대기는 상태를 raising 프로브(`stack_status_checked`)로
  읽고, 종료성(terminal) 크레덴셜/인가 오류에서는 실행 가능한 원인("크레덴셜이 만료되었을 수 있음 … 스택 작업이 AWS에서
  아직 실행 중일 수 있으니 콘솔을 확인 후 재시도")과 함께 즉시 실패하되, 몇 번의 일시적 읽기 blip은 계속 허용합니다 —
  커넥터 RUNNING 대기의 기존 처리와 동일한 방식. `stack_status`는 다른 호출자를 위해 best-effort 삼킴을 유지합니다.
  (근본 예방 — 장기 작업이 중간에 만료되지 않도록 배포-역할 refreshable 크레덴셜 — 은 후속 작업으로 추적.)

## v0.1.332

### 수정 (Fixed)

- **마이그레이션이 500개를 초과하는 테이블을 추적하면 CDC 복제 지연(lag) 모니터가 전체적으로 비던 문제.**
  `applied_ops_by_table`는 CloudWatch `GetMetricData` 쿼리를 ≤500개 요청(API 상한)으로 배치하지만,
  `replication_lag_by_table`와 `replication_lag_series`는 배치 없이 단일 호출을 던졌습니다. 500개를 넘으면 그
  호출이 `ValidationError`를 발생시키고, 두 메서드의 광범위한 `except`가 이를 `{}`/`[]`로 삼켜 — 테이블별 "Stream
  lag" 컬럼과 "Stream lag over time" 추세 차트를 *전체* 파이프라인에 대해(초과분만이 아니라) 공백으로 만들어,
  운영자가 복제-지연 신호가 전혀 없는 상태로 컷오버를 결정하게 했습니다. 이제 두 lag 메서드 모두 ≤500 쿼리 요청으로
  배치하고 배치 간 병합(테이블별 현재 지연은 id로, 추세는 타임스탬프 버킷의 MAX로)하여, `applied_ops_by_table`처럼
  lag 표면이 대규모 테이블 세트로 확장됩니다.

## v0.1.331

### 수정 (Fixed)

- **"Fix target schema…" ADD COLUMN 드리프트 복구가 조용히 no-op이던 문제(주요 케이스 복구 도달 불가).**
  DLQ 로그 파서가 dead-letter된 레코드를 *bare* 테이블명(`orders`)으로 키를 잡았지만, 드리프트 복구의
  `information_schema` 조회는 db-수식된 `db.table`이 필요합니다 — bare 이름은 `schema='orders', name=''`로
  분리되어 0행과 매칭되므로, `plan_add_columns`가 빈 계획을 만들고 다이얼로그는 "타깃에 이미 모든 소스 컬럼이 있음"이라고
  보고하는 사이 누락 컬럼은 절대 추가되지 않고 해당 테이블은 계속 dead-letter되었습니다. 이제 `_table_from_topic`이
  db-수식된 `db.table`(토픽의 마지막 두 세그먼트)을 반환하며, 이는 DLQ 테이블별 표면을 CloudWatch 모니터의 `Table`
  차원, 커넥터의 `table.include.list`, 타깃의 스키마-수식 테이블(모두 이미 `db.table`)과 일치시킵니다. 복구
  다이얼로그도 가드합니다: 소스 컬럼 조회가 비면 이제 거짓 "이미 최신" 대신 명시적인 "could not read source columns
  for '<table>'" 오류를 보고합니다.

## v0.1.330

### 수정 (Fixed)

- **시드 불가능한 워터마크(GTID만 있음)가 복구할 오프셋이 없는데도 `snapshot.mode=recovery`를 선택하던 문제 — 깨진 CDC 시작.**
  `build_source_config`는 워터마크에 binlog 파일 *또는* GTID가 있으면 무조건 `recovery`를 골랐지만, 무중단 핸드오프는
  seeder가 기록한 `connect-offsets` 항목에서 재개하며 seeder는 binlog `file`+`pos`가 **둘 다** 있을 때만 이를 기록합니다
  (`CdcResumePoint.can_seed_offset`). GTID는 있으나 binlog 좌표가 없는 워터마크 — `SHOW MASTER STATUS`가 제한되고
  (`REPLICATION CLIENT` 없음) `@@GLOBAL.gtid_executed`만 읽히는 경우 도달 가능 — 는 seeder가 건너뛰어졌는데도 `recovery`가
  선택되어, 소스 태스크가 시작 시 실패(복구할 것 없음)하거나 조용히 *현재* binlog부터 재개해 Full Load 구간의 모든 변경을
  유실했습니다. 이제 모드 게이트는 seeder와 동일한 `can_seed_offset()` 전제 조건을 사용합니다: 시드 불가능한 워터마크는
  `schema_only`로 폴백(커넥터가 깨끗하게 시작). 그런 워터마크로는 애초에 Full Load 무중단이 불가능했으며, UI가 이를 별도로
  안내합니다.

## v0.1.329

### 수정 (Fixed)

- **CDC 무중단(gapless) 핸드오프의 오프셋 시드가 재개 지점에서 행을 건너뛰어 조용한 유실을 일으킬 수 있었습니다.**
  read-modify-write 시드(운영 경로: no-clobber 가드를 위해 커넥터의 라이브 오프셋을 읽은 뒤 `file`/`pos`를 Full
  Load 워터마크로 덮어씀)가 라이브 오프셋의 `row`/`event` 스킵 카운터를 그대로 남겨두었습니다. 워터마크 위치는 항상
  이벤트 경계(`row=0`/`event=0`)이지만, 라이브 오프셋은 (커넥터가 다중 행 이벤트 중간에 멈춘 경우) 그 이전 위치에서만
  의미 있는 0이 아닌 `row`/`event`를 가질 수 있어, 이를 워터마크 위치로 이월하면 Debezium이 재개 후 첫 이벤트에서 그
  개수만큼 행/이벤트를 건너뛰었습니다 — Full Load에도 CDC에도 없는 행입니다. 앱 빌더(`core/cdc_offset_seed.build_source_offset`)와
  인-VPC Lambda 사본(`deploy/cdc-stack/lambda/seeder._build_source_offset`) 모두 이제 위치를 덮어쓸 때 `row`/`event`를
  `0`으로 초기화합니다(`server_id`는 스킵 카운터가 아닌 소스 식별자이므로 유지). offset-seeder Lambda zip을 재빌드하고
  커넥터 플러그인 `PLUGIN_VERSION`을 `v30`으로 올립니다(`PLUGIN_VERSION` 범프는 CDC 인프라의 Delete + Deploy가
  있어야 반영됩니다).

## v0.1.328

### 수정 (Fixed)

- **Full Load 중 소스 끊김 재시도가 대형 테이블의 이미 적재된 배치를 전부 재스트림·재프로브했습니다(배치 단위
  재개가 휴면).** `import_rows`는 resume job으로 이미 커밋된 keyset 범위를 건너뛸 수 있는데, 워커가 이를 전달하지
  않아 in-process 재시도(예: 10억 행 중간의 Aurora failover)가 테이블 전체를 다시 처리했습니다. 이제 각 워커가
  소스-끊김 재시도 간 테이블별(샤드별) resume job을 재사용해, 재시도가 직전 시도에서 커밋한 배치를 건너뜁니다.
  **안전한 곳에만** 배선: append/`SKIP_EXISTING` 경로와 샤드 경로(재시도 시 타깃을 재생성하지 않아 커밋 행 유지);
  단일 테이블 replace/`NONE` 경로는 여전히 보류(재시도가 빈 타깃을 재생성하므로 스킵하면 데이터 손실). in-process
  한정 — 전체 "Retry failed tables"는 여전히 재생성·재시작. 아울러 resume가 겹치는 프리픽스에서 물게 되는
  `SKIP_EXISTING` 재-probe 낭비도 제거합니다.

## v0.1.327

### 수정 (Fixed)

- **Full Load가 테이블 전체 로드 동안 배치마다 outcome 객체를 보유했습니다.** 임포터가 배치당 `_BatchOutcome`
  (10억 행이면 ~50만 객체)을 누적해 끝에서만 집계했습니다. 이제 각 배치가 해소될 때 러닝 집계로 접어, 행 수와
  무관하게 로더 메모리가 상한을 유지합니다. 배치별 리스트는 job이 전달된 경우(배치 단위 resume / 소규모
  테이블)에만 유지해 배치별 chunk 상태를 예전과 동일하게 upsert하며, 보고되는 결과 총계는 동일합니다.

## v0.1.326

### 수정 (Fixed)

- **Full Load 워커 페이로드 + 진행 정확성(멀티프로세스 경로).** Full Load 리뷰 후속 2건:
  - *워커 제출마다 전체 SourceInventory + 모든 테이블의 변환 DDL을 피클해 O(tables²) 직렬화/IPC였습니다.*
    워커는 한 테이블만 마이그레이션하므로, inputs를 그 테이블의 변환 + 빈 인벤토리(워커 경로에서 안 읽힘)로
    슬림화해 수천 테이블 마이그레이션을 O(tables)로 만들었습니다.
  - *제출 시점에 모든 테이블을 IN_PROGRESS로 표시*해, bounded 워커 풀에서 큰 실행이 실제 실행 중인 것보다
    훨씬 많은 테이블을 "진행 중"으로 보여주고 테이블별 elapsed/ETA를 부풀렸습니다. 이제 워커가 테이블을 실제
    시작할 때 신호를 보내고 부모가 그때 chunk를 IN_PROGRESS로 표시합니다(테이블의 샤드 간 멱등). 시작 신호가
    유실돼도 첫 진행 메시지가 이를 보완합니다.

## v0.1.325

### 수정 (Fixed)

- **Full Load 리뷰 수정(정합성·효율성·메모리 상한).** Full Load 데이터 경로 리뷰 후속:
  - *NONE 모드(clean-load) 배치가 재시도 시 잘못 quarantine될 수 있었습니다.* plain INSERT가 커밋됐지만
    ack가 일시적 끊김으로 유실되면 OCC 재실행이 23505를 만나 이미 존재하는 배치 전체를 이진 분할·quarantine
    (유령 데이터 손실)했습니다. 이제 NONE 모드의 23505는 SELECT-existing + insert-missing으로 멱등 복구합니다.
  - *체계적 데이터 오류가 무한 quarantine될 수 있었습니다.* 컬럼 전체 실패(예: 모든 값이 DSQL 1 MiB 초과)가
    매 배치를 단일 행까지 분할하며 행마다 quarantine 레코드를 무한 추가했습니다. 이제 보존 레코드를 캡하고,
    캡 초과 시 loud 실패해 근본 원인을 고치도록 합니다(테이블 대부분을 조용히 드롭하지 않음).
  - *복합 PK keyset 내보내기가 페이지마다 풀스캔으로 퇴화할 수 있었습니다.* row-value 커서
    `(a, b) > (?, ?)`는 MySQL 8.0.14+에서만 PK 인덱스를 씁니다. 5.7 호환 소스(RDS MySQL 5.7 / Aurora MySQL 2)
    에선 페이지마다 풀스캔(O(n²))이었습니다. 이제 커서는 모든 버전에서 인덱스를 쓰는 명시적 확장
    `(a > ?) OR (a = ? AND b > ?) OR ...`입니다(바인드 파라미터 동일, lexicographic 동치).
  - *SKIP_EXISTING가 배치마다 INSERT 문을 재구성했습니다.* 주요 append/resume/CDC 공존 경로가 이제 다른
    모드처럼 캐시된 문을 재사용합니다(배치마다 ~4만 placeholder 재구성 제거).

## v0.1.324

### 수정 (Fixed)

- **풀 커넥션 생성 중 일시적 연결 실패가 풀을 영구히 줄여 Full Load 전체를 교착시킬 수 있었습니다.**
  `_ConnectionPool.lease`가 큐에서 슬롯 토큰을 꺼낸 뒤, 그것을 되채우는 try/finally **밖에서** 연결을
  생성해, factory 예외(버스트 시 DSQL 신규 연결 rate-limit, IAM 토큰 mint blip)가 슬롯을 영구 유실시켰습니다.
  연결 실패는 transient로 분류돼 재시도되므로 blip이 반복되면 모든 슬롯이 고갈되고, 다음 lease의 타임아웃
  없는 `get()`이 영원히 블록 → 워커 스레드 전체가 에러도 진행도 없이 wedge. 이제 생성 실패 시 예외를
  재-raise하기 전에 슬롯을 되채워, OCC 재시도가 다시 lease해 새 연결을 생성합니다. 생성-실패 경로 테스트 추가.
- **ECR Public 기본 이미지 태그를 `0.1.303` → `0.1.314`로 갱신**(실제 게시된 최신 빌드)해, 신규 고객의
  기본 CloudFormation 배포가 21 릴리스 낡은 빌드를 받지 않도록 했습니다.

## v0.1.323

### 수정 (Fixed)

- **잘못 설정된 DSQL 엔드포인트(해석되지 않는 호스트)가 실패 전까지 OCC 예산 전체를 재시도했습니다.**
  Schema Applier가 SQLSTATE 없는 connect 오류를 모두 transient로 분류(배치 로더와 공유하는 분류기)해,
  오타나 삭제된 클러스터 엔드포인트가 테이블마다 재시도 예산을 전부 소진한 뒤에야 표면화됐습니다. 이제
  명확한 영구 호스트-해석 실패 시그니처(getaddrinfo NXDOMAIN: "could not translate host name", "name or
  service not known" 등)에는 빠르게 실패하고, 일시적 DNS blip("temporary failure in name resolution")과
  refused connect(재부팅 중 클러스터)는 계속 재시도합니다. applier로 한정 — 공유 연결 분류기는 변경하지
  않았습니다.

## v0.1.322

### 수정 (Fixed)

- **숫자/불리언/NULL처럼 보이는 문자열 컬럼 DEFAULT가 따옴표 없이 방출되어 타깃에서 값이 조용히 바뀌었습니다.**
  `_quote_default_literal`이 리터럴의 "모양"만 보고 따옴표 여부를 정했는데,
  `information_schema.COLUMN_DEFAULT`는 문자열 default를 따옴표 없이 돌려줍니다 — 그래서
  default가 `'00000'`, `'007'`, `'NULL'`, `'TRUE'` 같은 문자열인 `VARCHAR`/`CHAR`/`TEXT`
  (ENUM/SET 포함) 컬럼이 bare `DEFAULT 00000` / `DEFAULT NULL` / `DEFAULT TRUE`로 변환됐습니다.
  DDL은 정상 적용되지만 PostgreSQL/DSQL은 `00000`을 정수 0 → 텍스트 `'0'`으로, 4글자 문자열
  `'NULL'`을 SQL NULL로, `'TRUE'`를 `'true'`로 저장합니다 — cutover 후 해당 컬럼을 생략한 모든
  INSERT가 에러 없이 틀린 default를 받았습니다. 이제 따옴표 여부는 리터럴 모양이 아니라 매핑된
  (문자형) 타깃 타입을 기준으로 결정합니다: 문자형 타깃은 항상 리터럴을 single-quote합니다.
  숫자/날짜/불리언 타깃은 그대로입니다(숫자는 여전히 bare).
- **Schema Conversion 리뷰 수정(정합성·안전성·효율성).** Schema Conversion 경로(컨버터·적용기·UI)를
  집중 리뷰해 다음을 수정했습니다:
  - *리터럴 default의 백슬래시가 MySQL 재파싱에서 재해석됨.* `_quote_default_literal`이 따옴표만
    이중화해 `C:\tmp`가 `C:<TAB>mp`가 되고, 백슬래시로 끝나는 값은 테이블 전체 파싱을 중단시켰습니다.
    이제 백슬래시도 이중화합니다.
  - *파괴적 REPLACE가 객체를 조용히 잃을 수 있었음.* DSQL은 각 DDL을 즉시 커밋하므로 커밋된 `DROP`
    뒤 `CREATE` 실패 시 객체가 사라진 채 일반 "apply failed"로 보고됐습니다. 이제 "dropped but not
    recreated"를 명시적으로 표면화합니다.
  - *트랜지언트 연결 실패가 연결 open 중에만 재시도되고 실행 중에는 아니었음.* REPLACE /
    `recreate_table` / drop 경로가 이제 실행 중 트랜지언트 오류에 대해 전체 idempotent 유닛을
    재접속·재실행합니다(40001은 여전히 statement 단위로 흡수).
  - *unquoted 대소문자 혼합 이름의 파괴적 REPLACE가 엉뚱한 relation을 drop함.* DSQL은 unquoted
    `CREATE TABLE Orders`를 `orders`로 폴딩합니다. 이제 존재 키와 `DROP`도 폴딩해 REPLACE가 서버가
    실제로 만든 relation을 대상으로 합니다.
  - *UNSUPPORTED 객체 + 승인된 AI SCHEMA 제안이 두 번 적용/보고됨.* 이제 apply 유닛을 object 이름으로
    dedupe합니다(AI/편집본 우선).
  - *전체 스키마 변환이 매 렌더(0.5초 apply 폴링 포함)마다 재계산됨.* 이제 소스 인벤토리 기준으로
    메모이제이션해 인벤토리당 최대 한 번만 실행합니다.
  - *인라인 "Apply to target" 클릭마다 적용기를 재생성하고 타깃 카탈로그 전체를 재브라우즈함.* 이제
    타깃 연결별로 적용기를 재사용하며 "Refresh target" 시 무효화합니다.
  - *"Refresh target" 후 per-object 존재검사기가 stale해짐.* 이제 타깃 스냅샷이 바뀔 때마다
    재생성합니다(명시적으로 주입된 검사기는 그대로 존중).
  - *default가 없는 컬럼도 타입을 재파싱함.* `_resolve_column_default`가 default 없는 컬럼에 대해
    조기 반환해 불필요한 sqlglot 파싱을 건너뜁니다.

## v0.1.321

### 수정 (Fixed)

- **격리된 행의 값이 CloudWatch Logs로 갈 수 있었고, 이제 sink가 그것을 제거합니다.**
  DSQL sink는 DLQ 격리 사유를 `SQLException.getMessage()`로 만들었는데, pgjdbc는 그것을
  `ServerErrorMessage.toString()`으로 만들며 여기에 서버의 `DETAIL` 필드가 붙습니다.
  not-null 위반에서 DETAIL은 **실패한 행 자체**이고
  (`Failing row contains (42, alice@example.com, …)`), unique 위반에서는 충돌한 키 값입니다.
  이 사유는 `log.warn`으로 남으므로 커넥터의 CloudWatch 로그 그룹에 들어갔습니다 — 그 행이
  달리 존재하지 않는 곳입니다. Kafka DLQ 레코드는 애초에 문제가 아니었고(그 값이 이미 행
  자체입니다) 지금도 원본 예외를 그대로 받습니다.

  `DsqlSinkTask.safeCauseMessage()`가 cause 체인을 따라가며 서버 오류에 대해서는 **primary
  메시지만** 취하고, 서버가 제약 이름을 준 경우 그것(값이 아니라 식별자)을 덧붙입니다.
  클라이언트 측 실패(연결 종료, 토큰 만료)는 서버 메시지가 없으므로 그대로 통과시킵니다.
  단위 테스트 2개로 고정했으며, 그중 하나는 **원본 드라이버 메시지가 실제로 행을 유출한다**는
  전제까지 단정합니다 — pgjdbc가 DETAIL을 더 이상 붙이지 않게 되어 이 가드가 죽은 코드가 되면
  테스트가 깨집니다.

  이전 주석이 과잉 주장했으므로 정확히 적습니다: 이 조치는 노출을 **줄이는** 것이고 없애는 것이
  아닙니다. 일부 SQLSTATE에서는 서버가 문제의 리터럴을 primary 메시지에 넣습니다
  (`22P02: invalid input syntax for type integer: "abc"`). 즉 최대 한 개의 값은 여전히 나타날
  수 있지만, 실패한 행 전체는 더 이상 로그에 도달하지 않습니다.

  같은 변경에서 그 강한 거짓 주장을 담고 있던 주석 두 곳을 정정했습니다: 격리 사유 생성부의
  Javadoc과 `core/cdc_dlq.py`의 `parse_dlq_log_message` 독스트링입니다.

  **배포**: sink jar 변경이므로 `PLUGIN_VERSION`을 `v29`로 올렸습니다. MSK Connect 커스텀
  플러그인은 immutable이라, 이미 배포된 CDC는 **Delete CDC infra → Deploy CDC infra**를 해야
  반영됩니다(Start CDC만으로는 플러그인이 재등록되지 않습니다).

## v0.1.320

### 수정 (Fixed)

- **CDC 배포 역할로 계정 관리자가 될 수 있던 경로를 막았습니다.** `iam:AttachRolePolicy`가
  `role/mysql-dsql-cdc-*`에 대해 **어떤 정책을 붙일지 제약 없이** 허용돼 있었고, 같은 역할이
  `iam:CreateRole`·`iam:PassRole`(Lambda 대상)·`lambda:CreateFunction`/`InvokeFunction`도
  갖고 있었습니다. 완전한 상승 체인입니다: `mysql-dsql-cdc-<아무거나>` 역할을 만들고
  **`AdministratorAccess`를 붙이고**, 이 역할이 만들 수 있는 Lambda에 PassRole해서 호출.
  이제 Attach/Detach는 별도 문장으로 분리해 `iam:PolicyARN`이
  `AWSLambdaVPCAccessExecutionRole`(= `deploy/cdc-stack/cdc-stack.yaml`의 **유일한**
  `ManagedPolicyArns` 값)인 경우로 조건화했습니다. `iam:SimulateCustomPolicy`로 검증:
  해당 정책 부착은 **allowed**, `AdministratorAccess`·`PowerUserAccess`는 **implicitDeny**,
  `iam:CreateRole`은 영향 없음.

  불편하지만 분명히 적어둡니다: 이 경로는 스코핑 작업 **이전부터** 있었고, **v0.1.319가
  이것에 대한 스캐너 신호를 없앴습니다** — 와일드카드를 스코핑한 순간
  `CKV_AWS_109`("permissions management without constraints")가 더 이상 발동하지 않는데
  상승 경로는 남아 있었습니다. 어떤 룰도 잡아주지 않으므로 테스트로 조건을 고정했습니다.
  의도적으로 남긴 잔여: `iam:PutRolePolicy`는 여전히 `mysql-dsql-cdc-*` 역할에 임의 내용의
  인라인 정책을 쓸 수 있고, IAM에는 정책 내용 조건이 없습니다(`iam:PermissionsBoundary`만
  존재) — 두 스택에 걸쳐 boundary를 도입해야 하는 작업이라 분리했습니다.

- **모든 cdc-stack 배포에서 거부되던 읽기 권한 2개를 추가했습니다.** 라이브 스택의
  CloudTrail에 `ec2:DescribeSecurityGroupRules`(`AWS::EC2::SecurityGroupIngress`/`Egress`
  리소스마다 1회)와 `ec2:DescribeNetworkAcls`가 `Client.UnauthorizedOperation`으로,
  `cloudformation.amazonaws.com` 호출로, create와 delete 양쪽에서 남아 있었습니다. 애초에
  허용된 적이 없습니다. CloudFormation이 `Authorize*` 응답으로 대체하기 때문에 배포는
  성공하지만, 고객 트레일에 AccessDenied가 쌓이고 그 비문서화된 관용에 의존하게 됩니다.
  둘 다 읽기 전용이고 리소스 레벨 형태가 없어 `Ec2NetworkReads` 문장에 넣었습니다.

- **CDC 워크로드 생성기가 보간하는 스키마 이름을 검증합니다.**
  `scripts/cdc_workload_customers_sample_new.py`는 `--schema`(또는 `CDC_WORKLOAD_SCHEMA`)를
  받아 `_q()` 헬퍼를 통해 모든 문장에 보간합니다. v0.1.315 스윕이 이 파일을 놓친 이유는
  스윕이 **`execute()` 호출 지점의 f-string**만 grep했고 이 스크립트는 헬퍼에서 SQL을 먼저
  만들기 때문입니다 — 올바른 스윕은 문법이 아니라 **데이터 흐름**을 따라야 한다는 교훈입니다.
  행 값은 이미 바인딩돼 있었고, 스키마·테이블·PK 컬럼 식별자가 이제
  `_common.validate_identifier()`를 거칩니다.

### 변경 (Changed)

- 위 v0.1.319 항목의 두 가지 서술을 정정했습니다: 와일드카드 문장은 **CDC 배포 역할에서
  8개 → 6개**(태스크 역할의 읽기 전용 4개를 합치면 12개 → 10개, 그쪽은 변경 없음)이며
  12개 → 6개가 아닙니다. 그리고 ALB의 잘못된 헤더 폐기 속성이 충족하는 룰은
  **`CKV_AWS_131`**이고 `CKV_AWS_103`이 아닙니다 — 후자는 리스너의 TLS 버전 검사로
  `SslPolicy`가 충족합니다. 템플릿 주석에도 같은 오표기가 있었습니다.

### 문서 (Docs)

- VPC와 서브넷은 배포하는 계정이 소유해야 합니다: RAM으로 공유된(교차 계정) 서브넷은
  **지원하지 않습니다.** v0.1.319에서 배포 역할의 EC2 권한을 `${AWS::AccountId}` 리소스로
  스코핑했기 때문에, 공유 서브넷에 커넥터의 네트워크 인터페이스를 만들면 `AccessDenied`로
  실패합니다(타 계정 소유 서브넷 ARN으로 시뮬레이션해 확인). `deploy/DEPLOYMENT.md`와
  3개 언어 매뉴얼 §1에 명시했습니다.

## v0.1.319

### 변경 (Changed)

- **권한이 높은 CDC 배포 역할이 더는 EC2 네트워크 쓰기 권한을 `Resource: "*"`로 갖지 않습니다.**
  콘텐츠 보안 검토가 이 역할의 제약 없는 쓰기·권한 관리 접근을 지적했고(`CKV_AWS_111` /
  `CKV_AWS_109`), 템플릿 주석에는 EC2 create/delete가 "ARN 레벨 조건이 없다"고 적혀 있었습니다.
  **그 주석이 틀렸습니다.** AWS 머신리더블 service reference에는 해당 28개 액션 전부에 리소스
  타입이 있습니다. 그래서 cdc-stack이 실제로 만들거나 건드리는 9개 타입 —
  `security-group`, `security-group-rule`, `subnet`, `route-table`, `vpc`, `natgateway`,
  `elastic-ip`, `vpc-endpoint`, `network-interface` — 의 이 계정·리전 ARN으로 고정했습니다.
  리소스 레벨 형태가 정말 없는 `ec2:Describe*` 10개는 읽기 전용 문장으로 분리하고, ARN을 받는
  `ec2:DescribeVpcAttribute`는 스코핑된 쓰기 쪽에 남겼습니다.

  같은 점검에서 두 곳을 더 좁혔습니다: 커스텀 플러그인·워커 컨피그의
  `kafkaconnect:Delete`/`Describe`가 `"*"` 대신
  `custom-plugin|worker-configuration/mysql-dsql-cdc-*/*`를 향하고(**create** 액션과 CFN
  핸들러가 create 중에 수행하는 태깅만 매칭할 ARN이 없습니다), `cloudwatch:DescribeAlarms`는
  알람 쓰기가 이미 쓰던 `alarm:mysql-dsql-cdc-*` 패밀리를 향합니다.

  추측이 아니라 검증했습니다: `iam:SimulateCustomPolicy` 결과 EC2 28개 액션 전부가 자신이
  만드는 타입의 ARN에 대해 **allowed**, 다른 계정·다른 리전·다른 리소스 타입
  (`ec2:DeleteVpc`, `ec2:RunInstances`)·cdc 패밀리 밖 플러그인·타인의 알람에 대해서는
  **implicitDeny**였습니다. 이 역할의 와일드카드 문장은 8개 → **6개**로 줄었고(태스크 역할의
  읽기 전용 4개까지 합치면 12개 → 10개, 그쪽은 변경 없음), 남은 6개는
  "이 API에 리소스 레벨 형태가 없다"는 이유와 함께 **명시적 allowlist로 테스트에 고정**되어
  새 `"*"` 문장이 들어오면 스위트가 깨집니다. `cloudformation.yaml`과
  `cloudformation-ec2.yaml`이 같은 역할을 부여하므로, 둘이 어긋나지 않도록 하는 테스트도
  추가했습니다.

  특정 VPC·서브넷 ARN은 여전히 고정할 수 없습니다 — VPC는 이 역할이 만들어진 뒤에 운영자가
  cdc-stack 파라미터로 지정하므로, 역할 생성 시점에 가능한 가장 좁은 형태가 계정+리전+타입입니다.
  의도적으로 제외한 타입(`ipam-pool`, `ipv4pool-ec2`, `ipv6pool-ec2`, `internet-gateway`,
  `vpn-gateway`)은 이 스택이 절대 전달하지 않는 파라미터에서만 평가됩니다. `cdc-stack.yaml`에서
  그중 하나를 쓰게 되면 여기에 ARN을 추가해야 하며, 그러지 않으면 배포가 `AccessDenied`로
  실패합니다.

## v0.1.318

### 변경 (Changed)

- **CDC 사전 요건 프로브가 조회할 변수 이름을 SQL 문장에 넣지 않고 바인딩합니다.**
  `SHOW GLOBAL VARIABLES WHERE Variable_name IN (...)`이 `_CDC_VARIABLES`를 문자열로
  포매팅해 목록을 만들고 있었습니다. 이 목록에는 외부 입력이 닿을 수 없지만(모듈 상수),
  이름들은 **값**이고, 스키마·테이블 이름(애초에 바인드 파라미터가 될 수 없음)과 달리 값은
  그냥 바인딩하면 됩니다. 이제 바인딩하며, 문장 텍스트는 순수 리터럴로 남습니다.
  `_CDC_VARIABLES` 항목 수와 플레이스홀더 수가 일치하는지 테스트로 고정했으므로, 변수를
  추가했을 때 쿼리에서 조용히 빠지는 일이 없습니다. 동작 변화는 없습니다(같은 변수 4개를 읽음).

## v0.1.317

### 변경 (Changed)

- **클라우드 빌드 스택이 ECR 리포지토리를 KMS로 암호화하고, ECR Public 퍼블리시 권한을
  리포지토리 하나로 스코핑합니다.** `deploy/codebuild.yaml`의 콘텐츠 보안 검토 지적 2건 중,
  논쟁이 아니라 실제로 고칠 수 있었던 항목입니다. 리포지토리는 ECR 기본값 AES256을 쓰고
  있었는데, `KmsKey` 없이 `EncryptionType: KMS`만 지정하면 AWS 관리형 키 `aws/ecr`를 쓰므로
  만들 CMK도, 월 비용도 없습니다. 그리고 `ecr-public:*` 퍼블리시 문장이 `Resource: "*"`였는데,
  이 액션들은 리포지토리 ARN을 받습니다 — 바로 옆 프라이빗 `ecr:` 블록의 동일한 액션 이름들은
  이미 스코핑돼 있었습니다. 이제 릴리스 빌드는 릴리스 이미지만 푸시할 수 있습니다. 계정 전역으로
  남는 것은 로그인 토큰 API(`ecr:GetAuthorizationToken`,
  `ecr-public:GetAuthorizationToken`, `sts:GetServiceBearerToken`)뿐이며, 이들은 리소스
  레벨 형태가 없고, 그 토큰으로 **무엇을 할 수 있는지**는 위의 스코핑된 권한이 정합니다.
  `tests/test_deployment_artifacts.py`가 둘 다 고정하며, 스코핑 없이 남아도 되는 액션 집합까지
  정확히 검증합니다.

  **기존 빌드 스택 업데이트는 실패합니다** — 우리 규칙이 아니라 CloudFormation의 규칙 때문입니다:
  `EncryptionConfiguration`은 immutable이라 이름이 고정된 리포지토리를 교체하려 합니다. 빌드
  스택을 삭제하고 재배포하세요 — 상태를 갖지 않으며(`EmptyOnDelete: true`) 다음 빌드가 이미지를
  다시 푸시합니다. 앱 스택과 `ContainerImageUri`는 영향이 없습니다. ECR Public 리포지토리는
  프라이빗 리포지토리와 이름이 같아야 하며, 이는 `buildspec.yml`이 이미 문서화한 관례입니다
  (`public.ecr.aws/<alias>/mysql-dsql-migrator`).

## v0.1.316

### 변경 (Changed)

- **`hashlib.md5` 호출 두 곳에 `usedforsecurity=False`를 전달합니다.** 두 곳 모두 S3의
  **non-multipart ETag**를 비교하는데, 그 ETag가 곧 객체의 MD5입니다 — 즉 이 다이제스트는
  보안 프리미티브가 아니라 프로토콜 요구사항입니다(`core/s3_provision.py`의 `_local_md5`는
  커넥터 플러그인이 이미 업로드돼 있는지 판단해 재업로드를 건너뛰는 데 씁니다). 이 플래그로
  의도를 명시하면 FIPS 활성 인터프리터에서도 동작하고, 콘텐츠 보안 검토가 모든 `hashlib.md5`
  호출 지점에 올리는 high 등급 finding도 해소됩니다. 다이제스트 값은 그대로이므로(동일함을
  확인) 기존 객체에 대한 업로드 스킵 판정도 동일하게 동작합니다.

## v0.1.315

### 변경 (Changed)

- **콘텐츠 보안 검토(CSR) 하드닝: ALB가 잘못된 형식의 HTTP 헤더를 폐기하고, HTTPS 리스너가
  TLS 1.3 정책을 명시합니다.** 둘 다 조용한 AWS 기본값이었습니다. ALB는 기본적으로 유효하지
  않은 헤더 필드를 타깃까지 그대로 전달하는데, 이것이 ALB와 앱이 "한 요청이 어디서 끝나는지"를
  다르게 해석하는 HTTP desync / request smuggling 경로입니다. 또 `SslPolicy`가 없는 HTTPS
  리스너는 `ELBSecurityPolicy-2016-08`을 상속해 TLS 1.0/1.1까지 협상합니다. 이제
  `deploy/cloudformation.yaml`이 로드 밸런서에
  `routing.http.drop_invalid_header_fields.enabled=true`를, 리스너에
  `SslPolicy: ELBSecurityPolicy-TLS13-1-2-2021-06`을 설정합니다(이 정책은 TLS 1.2를 폴백으로
  유지하므로 일반 브라우저는 그대로 접속됩니다). 앱 자체는 바뀌지 않고 워크벤치는 평범한
  브라우저 + WebSocket 헤더만 보내므로 사용자에게 보이는 변화는 없으며, 기존 스택은 다음
  업데이트에서 두 설정을 반영합니다. 평소에는 드러나지 않는 설정이라 누가 지워도 아무도 모르기
  때문에 `tests/test_deployment_artifacts.py`로 고정했습니다.

- **커맨드라인 스크립트가 SQL에 보간하는 식별자를 모두 검증합니다.** 스키마·테이블·컬럼
  이름은 바인드 파라미터로 넘길 수 없어서 `scripts/compare_rows.py`,
  `scripts/cdc_consistency_check.py`, `scripts/verify_conversion_on_dsql.py`는
  ``... FROM `{schema}`.`{table}` `` (마지막 스크립트는 `DROP`/`CREATE SCHEMA "{scratch}"`
  까지) 를 문자열 보간으로 만들어야 하고, 그 이름을 커맨드라인의 `--table` / `--schema` /
  `--scratch-schema`에서 받습니다. 이제 보간되는 모든 이름(`information_schema`에서 다시
  읽어오는 PK 컬럼·타깃 스키마, 소스에서 리플렉션한 테이블 이름까지)이 공용
  `_common.validate_identifier()` 허용목록을 거칩니다 — `[A-Za-z_][A-Za-z0-9_]*`로,
  MySQL/PostgreSQL이 실제로 허용하는 범위보다 의도적으로 더 엄격하며, SQL이 발행되기 전에
  예외를 던집니다. PK **값**은 원래부터 파라미터로 바인딩됐고 그대로 유지됩니다. 배포되는 앱
  자체는 영향이 없습니다 — 앱의 소스 조회는 인트로스펙터의 바인딩된 쿼리를 씁니다.

### 문서 (Docs)

- CDC 장(§4.3)의 단정적 표현을 완화했습니다(3개 언어 모두): 무손실 Full Load → CDC 핸드오프를
  "누락된 변경도 중복도 없음을 **보장**한다"가 아니라 "**없도록 설계된**"으로 서술합니다 —
  동작은 그대로이고, 모든 소스에 대해 결과를 약속하지 않도록 문구만 바꿨습니다.

## v0.1.314

### 추가 (Added)

- **스키마 드리프트로 감지된 소스 `ADD COLUMN`을 DLQ 패널에서 타깃에 적용할 수 있습니다 —
  실행할 DDL을 먼저 보여주고 승인받습니다.** `v0.1.313`은 **감지**까지만 했고, 어떤 컬럼이
  빠졌는지 파악해 `ALTER TABLE`을 직접 작성하는 건 실무자 몫이었습니다. 이제 "Source schema
  change detected" 배너의 `add-column` 항목에 **Fix target schema…** 액션이 붙습니다: 소스와
  타깃의 컬럼 목록을 읽어 빠진 컬럼마다 `ALTER TABLE ... ADD COLUMN`을 한 문장씩,
  스키마 변환과 **동일한 MySQL→DSQL 타입 매핑**으로 렌더링해 확인 다이얼로그에 그대로 보여줍니다.
  그 다이얼로그를 승인하기 전까지는 아무것도 적용되지 않으며(Property 6 — 툴이 스스로 타깃
  스키마를 바꾸는 일은 여전히 없습니다), Aurora DSQL이 한 트랜잭션의 DDL 두 개를 거부하므로
  (`multiple ddl statements not supported in a transaction`, 라이브 확인) 각 문장을 **개별
  트랜잭션**으로 실행합니다.

  의도된 제약: 각 컬럼은 **NULL 허용·기본값 없음**으로 추가합니다 — 행이 있는 테이블에
  기본값 없는 `NOT NULL`은 거부되고, 기본값을 임의로 만들면 CDC가 이미 적용한 행에 데이터를
  날조하는 셈이기 때문입니다. 따라서 기존 행은 backfill 전까지 NULL로 읽힙니다. 컨버터가
  매핑할 수 없는 소스 타입은 **건너뛰고 이름을 알려주며**(절대 근사하지 않음), 손실 있는
  매핑(예: 공간 타입 → `bytea`)은 다이얼로그에 경고를 표시합니다. 이 액션은 `add-column`
  **에만** 제공됩니다 — 소스 `DROP COLUMN`이나 비호환 타입 변경은 타깃 데이터를 재작성·파괴할
  수 있어 계속 alert-only입니다. DDL 적용이 이미 격리된 행을 재생하지는 않으므로, 다이얼로그와
  알림 모두 해당 backfill은 per-table Reload로 안내합니다.

## v0.1.313

### 추가 (Added)

- **CDC가 소스 스키마 변경(DDL)을 감지해 표면화한다 — 알 수 없이 쌓이는 DLQ 카운트로
  방치하지 않는다.** CDC는 DDL을 전파하지 않는다: 소스가 `ALTER TABLE`을 실행하면
  타깃은 그대로이고, 새 스키마로 쓰인 첫 행이 Aurora DSQL에 거부되어 DLQ로 격리된다.
  이제 sink는 각 격리 로그 라인 앞에 `sqlstate=<state>`를 붙이고, 컨트롤 플레인이 그
  SQLSTATE를 드리프트 종류로 분류한다 — `42703` → 소스가 컬럼을 **추가**(타깃에 없음),
  `23502` → 소스가 컬럼을 **삭제**(타깃은 여전히 NOT NULL로 요구), `42804` / `22xxx`
  클래스 → 컬럼 **타입이 비호환 변경**. DLQ 패널에 "소스 스키마 변경 감지" 배너가 추가되어
  영향받은 테이블·무엇이 바뀌었는지·수동 런북(타깃 스키마에 동일 변경 적용 후 테이블별
  Reload로 격리된 행 backfill, 삭제/타입변경은 CDC 먼저 중지)을 안내한다. **감지 전용** —
  툴은 타깃을 자동으로 ALTER하지 않으며(Property 6, 조용한 스키마 변경 금지), 드리프트
  SQLSTATE가 없는 일반 poison 행은 드리프트로 표면화하지 않는다. `PLUGIN_VERSION`이 `v28`로
  올라간다(sink jar 변경, `sqlstate=` 프리픽스). Debezium/시더 아티팩트는 불변이며, 정상
  스트림에는 배너가 뜨지 않는다.

## v0.1.312

### 수정 (Fixed)

- **"CDC teardown failed" 배너가 스택이 실제로 삭제된 뒤에도 계속 남던 문제.** `DELETE_FAILED`
  teardown(예: 커넥터 보안그룹을 붙잡는 Lambda ENI 잔여물)은 백그라운드 잡 기록과 캐시된 스택
  상태를 모두 "실패"로 고정하고, 이 배너는 self-poll을 하지 않습니다 — 그래서 운영자가 out of
  band로 정리를 끝내도(막고 있던 리소스 종료, CLI/콘솔로 삭제 재실행), 일부 화면에서는 배너를
  없앨 방법 없이 영원히 남았습니다. 이제 배너 getter는 "실패"를 보여주려 할 때마다 read-only
  `DescribeStacks` 체크를 한 번 수행하며(복원 세션 re-verify 안내가 쓰는 것과 동일한 probe 재사용),
  **CloudFormation이 스택이 존재하지 않는다고 확정할 때에만** 마커를 정리하고 dismiss 가능한
  "CDC 인프라 삭제됨" 완료 알림을 표시합니다. 스택이 아직 존재하거나(어떤 상태든, `DELETE_FAILED`
  포함) 애매한/에러 응답이면 실패 배너를 그대로 두어, 실제로 아직 과금 중인 실패를 절대 숨기지
  않습니다.
## v0.1.311

### 수정 (Fixed)

- **`SeedMode=External` CDC 경로가 이제 실제 CloudFormation에 배포되고, EC2 호스트가
  end-to-end로 배선됩니다.** v0.1.307/v0.1.310 작업의 두 갭: (1) `run_cdc_start`가 `SeedMode`
  파라미터로 소문자 `"external"`을 보냈는데, 템플릿의 대소문자 구분 `AllowedValues`
  `["Lambda","External"]`에 걸려 CloudFormation이 거부합니다(단위 테스트는 검증을 건너뛰는
  fake deployer라 못 잡음) — 이제 `"External"`을 보냅니다. (2) CDC **인프라 생성** 패스가
  `SeedMode`/`HostSubnetCidr`를 전혀 전달하지 않아, EC2 호스트에서 UI로 배포해도 스택이 Lambda
  모드로 생성되고(시더 Lambda를 만들었다가 첫 Start에서 삭제) MSK 9098 포트도 안 열렸습니다.
  이제 `build_cdc_infra_params`가 생성 시점에 둘 다 방출하며(소문자 config 값을 템플릿의 대문자
  토큰으로 매핑), 값은 EC2 user-data가 호스트 자신의 서브넷에서 자동 해석하는 새
  `DSQL_MIGRATOR_CDC_HOST_SUBNET_CIDR` 설정 키에서 옵니다. 결과: Lambda 없는 호스트에서 "CDC
  인프라 배포"가 `SeedMode=External` 스택(시더 Lambda 없음)을 만들고 호스트를 9098에 admit
  합니다; Fargate/로컬은 기본 Lambda·ingress 없음(무변경).

## v0.1.310

### 변경 (Changed)

- **"EC2 + MSK만" 배포 모드가 이제 소스에서 직접 실행됩니다 — Docker·ECR 없음.** 컨테이너
  레지스트리를 쓸 수 없는 고객을 위해 `deploy/cloudformation-ec2.yaml`이 더 이상 컨테이너
  이미지를 pull 하지 않습니다. 대신 호스트가 `git` + `uv`를 설치하고, 앱 소스를 받아
  `uv sync --extra cdc-external`을 실행한 뒤 `systemd` 서비스(`dsql-migrator.service`)로
  앱을 띄웁니다 — 접속 방식(SSM 포트포워드), 보존형 EBS 상태, `SeedMode=External`은 동일합니다.
  소스 취득은 새 `SourceMode` 파라미터로 선택합니다: `git`(기본 — 공개 repo를 HTTPS로
  `git clone`, 또는 SSM의 읽기전용 배포키(`DeployKeySsmParam`)로 내부 Git 호스트를 SSH로 clone;
  이 키 관련 IAM 권한·22번 포트 egress는 repo가 공개되면 자동으로 사라짐) 또는 `s3`(소스
  tarball을 `SourceS3Uri`에서 받아 전개 — repo 공개 전 로컬 작업본을 실행하는 간단한 방법).
  `ContainerImageUri` 파라미터와 모든 Docker 단계는 제거됐습니다. Fargate 앱 스택
  (`deploy/cloudformation.yaml`)은 무변경이며 여전히 이미지 기반이고, Dockerfile은
  `--extra cdc-external`을 유지합니다(`SeedMode=External`이 아니면 inert).

## v0.1.309

### 수정 (Fixed)

- **CDC 스택이 배포되지 않던 문제** — `Template error: YAML aliases are not allowed in
  CloudFormation templates`. v0.1.307의 싱크 커넥터 split이 Lambda/External 두 변형이 본문을
  공유하도록 YAML 앵커/alias(`&DsqlSinkProps` / `*DsqlSinkProps`)를 썼습니다. PyYAML은 앵커를
  정상 resolve 하므로 구조 단위 테스트는 통과했지만, **CloudFormation은 앵커/alias를 거부**하기
  때문에 실제 `create-change-set`/배포가 차단됐습니다. 이제 공유 본문을 두 변형에 그대로
  복제하고(차이는 External 변형이 `CdcStartPrepResource` 의존을 빼는 것뿐), 두 본문이
  바이트 단위로 동일함을 테스트로 강제하며, 모든 배포 템플릿의 원문을 스캔해 YAML 앵커/alias를
  거부하는 가드를 추가해 이 배포 차단이 재발하지 않게 했습니다.

## v0.1.308

### 추가 (Added)

- **AWS Lambda를 쓸 수 없는 고객을 위한 "EC2 + MSK만" 배포 모드** — v0.1.307의
  `SeedMode=External` 기계장치 위에 구성. 새 배포 템플릿 `deploy/cloudformation-ec2.yaml`이
  컨트롤 플레인 전체(웹 UI + Full Load 엔진 + 인프로세스 CDC 시드)를 **CDC VPC 내부의 단일
  EC2 인스턴스**에서 실행하며, **SSM 포트포워드**로 접속합니다 — ALB·ACM 인증서·Cognito 없음.
  상태(job/session SQLite)는 Fargate가 쓰는 S3 저장소 대신 **보존형 EBS 볼륨**에 두어 인스턴스
  교체에도 살아남습니다. 이 호스트는 VPC 안에 있어 MSK에 직접 도달하므로 **"호스트가 곧
  모드"**입니다: EC2 호스트의 user-data가 `DSQL_MIGRATOR_CDC_SEED_MODE=external`(새 설정 키)을
  설정해 Lambda 없이 CDC를 실행하고, 기존 Fargate/로컬 배포는 이를 설정하지 않아 그대로 in-VPC
  시더 Lambda를 씁니다(무변경). 부수 요소: Start CDC에 연결된 새 `DSQL_MIGRATOR_CDC_SEED_MODE`
  설정 키(기본 `lambda`); 호스트를 9098 포트로 MSK에 서브넷 CIDR 기준으로 허용하는 CDC 스택의
  추가·조건부 `HostSubnetCidr` 파라미터(빈 기본값 → 규칙 없음, 기존 배포 무변경); 컨테이너
  이미지에 `cdc-external` extra(`kafka-python` + MSK IAM SASL 서명자, 둘 다 pure-Python이며
  `SeedMode=External`이 아니면 inert)를 포함. Fargate 앱 스택·Lambda 기본 모드·`PLUGIN_VERSION`은
  모두 무변경.

## v0.1.307

### 추가 (Added)

- **CDC 스택에 `SeedMode` 추가 — Lambda 없이("EC2 + MSK만") CDC Kafka 준비를 하는 opt-in
  방식.** 무결점 Full Load → CDC 핸드오프에는 커넥터 생성 전에 VPC 안에서 Kafka 준비 3단계
  (compact 오프셋 토픽 + 테이블별 데이터 토픽 + DLQ 토픽 사전 생성, connect-offsets 레코드
  시드)가 필요합니다. 현재는 VPC 내부 시더 Lambda가 이를 수행합니다. 새 `SeedMode` 파라미터
  (기본값 `Lambda` = 기존 동작, 변경 없음)에 `External` 모드가 추가되어, 이 모드에서는 배포
  앱이 MSK IAM bootstrap을 통해 커넥터 생성 전에 준비 단계를 **인프로세스로** 수행합니다 —
  즉 AWS Lambda를 쓸 수 없는 고객이 VPC 내부 호스트에서 CDC를 돌릴 수 있습니다. `External`
  모드에서는 시더 Lambda·역할·`CdcStartPrepResource` 커스텀 리소스를 생성하지 않고,
  `CdcStartPrepResource` 의존성이 없는 싱크 커넥터 변형을 선택합니다. 두 싱크 변형은 YAML
  앵커로 본문을 공유해 서로 어긋날 수 없습니다. 인프로세스 Kafka 클라이언트(`kafka-python`
  + MSK IAM SASL 서명자)는 **선택적 extra**(`pip install ".[cdc-external]"`)라 기본 설치와
  컨테이너 이미지는 그대로입니다. **모두 기본값 뒤에 숨겨져 있습니다:** `SeedMode=Lambda`
  (기본값)이면 앱 측 시드가 실행되지 않고 `SeedMode`도 전송되지 않으며, 배포되는 리소스
  집합은 이전과 동일합니다 — 이번 릴리스는 기계장치만 추가합니다. 실제 호스트가 9098 포트로
  클러스터에 도달하게 하는 보안 그룹 / IAM / VPC 동일 배치 설정은 EC2 호스트와 함께 별도로
  적용됩니다. `PLUGIN_VERSION`은 변경 없음(커넥터/시더 아티팩트 무변경).

## v0.1.306

### 내부 (Internal)

- **CDC Kafka 준비 단계의 순수 결정 로직을 앱의 단일 정본 모듈로 추출**했습니다
  (`core/cdc_kafka_prep.py`). 이는 곧 추가될 Lambda 없는 최소 배포 옵션("EC2 + MSK만
  사용")의 토대입니다. VPC 내부 오프셋 시더 Lambda(`deploy/cdc-stack/lambda/seeder.py`)는
  순수 헬퍼 3종(`parse_partitions_map`, `binlog_seq`, `offset_already_at_or_past`)과
  토픽 구성 결정을 인라인으로 중복 보유해 왔는데, 이제 앱 쪽에 단위 테스트가 붙은 단일
  정본(`TopicSpec` / `plan_topics()` 플래너 포함)이 생겼고, 오프셋 레코드 빌더는
  `core/cdc_offset_seed.py`에서 re-export합니다(빌더의 정본은 그대로 유지). 이 변경은
  **앱 쪽 전용**입니다 — Lambda 소스, 커밋된 커넥터/시더 ZIP, `PLUGIN_VERSION`은 전혀
  건드리지 않으므로 **기존 배포는 모두 동일하게 동작**합니다. drift 가드 테스트가 Lambda
  인라인 복사본이 정본 모듈과 양방향으로 동일하게 동작함을 검증하고, 새 패키징 가드가
  커밋된 오프셋 시더 ZIP이 현재 디스크의 Lambda 소스를 그대로 담고 있음을 검증합니다.

## v0.1.305

### 추가

- **활동 로그(activity log)를 ECS에서 CloudWatch Logs로 보낼 수 있습니다.** 새 배포
  파라미터 `EnableActivityLogCloudWatch`(기본 off)로 켭니다. 활동 로그는 태스크의
  임시(ephemeral) `/tmp`에 rotating 파일로 남으므로, Fargate 태스크가 교체되면(재배포·
  크래시·rebalance) 사라집니다. 이 옵션을 켜면 앱이 각 이벤트를 JSON 라인으로 stdout에도
  미러링하고, 컨테이너의 `awslogs` 드라이버가 이를 스택의 기존 CloudWatch 로그 그룹
  (`/ecs/<stack>-mysql-dsql-migrator`)으로 전달합니다 — 태스크 교체에도 살아남는 durable
  하고 조회 가능한 사본입니다. 추가 IAM이나 로그 그룹은 필요 없습니다(태스크는 이미
  CloudWatch로 로깅). 로컬 rotating 파일과 앱 Diagnostics 패널의 런타임 토글은 그대로이며,
  이 변경은 그 미러를 배포 시점부터 켤 수 있게 한 것입니다(런타임 토글은 재시작 시 초기화됨).

## v0.1.304

### 수정

- **CDC sink가 초과 크기 행을 격리(dead-letter)할 때 죽던 문제를 고쳤습니다.** sink가
  DSQL의 1 MiB 값 한계를 넘어 거부된 변경 이벤트를 격리하는데, 그 레코드 자체가 1 MiB보다
  큽니다. 그런데 DLQ Kafka 토픽이 Kafka Connect에 의해 브로커 기본값(~1 MiB)으로 자동
  생성되어, DLQ produce가 `RecordTooLargeException`으로 실패하고 sink **task가 죽었습니다**
  (`Stopped — a task is not running`) — poison 행을 적용도 격리도 못 하는 상태. 그 뒤의
  같은 파티션 이벤트가 전부 멈췄습니다. (라이브에서 `product_media.full_description`의 한계
  초과 행 하나가 sink 전체를 세우는 것으로 확인.)

  offset-seeder 커스텀 리소스(`CdcStartPrepResource`)가 이제 **sink DLQ 토픽을**
  데이터 토픽과 동일한 `max.message.bytes`(기본 4 MiB, MSK Serverless 최대 8 MiB)로
  **사전 생성**합니다. 그래서 1~4 MiB 격리 레코드가 들어갈 곳이 생기고, sink는 poison 행만
  격리한 뒤 스트리밍을 계속합니다. seeder의 `CreateTopic` IAM 범위도 DLQ 토픽 이름을
  포함하도록 넓혔습니다(DLQ 이름은 Debezium topic prefix 아래가 아님). 반영하려면 CDC
  커넥터 재배포(plugin `v27`)가 필요합니다. 이미 실행 중인 스택은 기존 DLQ 토픽의
  `max.message.bytes`를 직접 올려 즉시 복구할 수 있습니다.

## v0.1.303

### 추가

- **CDC DLQ 격리 로그에 실패한 행의 기본 키(primary key)를 기록합니다.** 마이그레이션
  실무자가 poison 이벤트가 나온 소스 행을 정확히 찾아 고칠 수 있도록 하기 위함입니다.
  이게 중요한 이유는 **격리된 이벤트는 자동으로 재시도되지 않기 때문**입니다 — sink는
  해당 Kafka offset을 다시 소비하지 않고 Debezium도 이미 발행한 binlog 이벤트를 다시
  내보내지 않으므로, 누군가 소스에서 그 행을 다시 건드리기 전까지(예: 초과 크기 LOB을
  줄이고 `UPDATE` → 새 binlog 이벤트 발생) 영구히 치워져 있습니다. 로그의 Kafka offset
  으로는 소스 행을 역추적할 수 없지만, 기본 키로는 가능합니다. (격리된 이벤트 *뒤*의
  이벤트는 계속 복제됩니다 — permanent 실패는 poison 행만 격리하고 offset은 그 뒤로
  전진합니다.)

  Property 7(로그/리포트에 민감한 행 값 금지)을 지키기 위해, PK **컬럼명은 항상**
  표시하되 PK **값은 대리 키(정수·UUID)일 때만** 표시합니다. 민감할 수 있는 자연 키 값
  (예: 이메일·계정번호 PK)은 `email=<withheld>`로 가립니다. 복합 키는 컬럼별로 판단합니다.
  PK는 기존 격리 사유 문자열 안에 실려 흐르므로(기존 SQL 템플릿과 동일 방식) DLQ 패널과
  영구 활동 로그에 리더 변경 없이 표시됩니다. 반영하려면 CDC 커넥터 재배포(plugin `v26`)가
  필요합니다.

## v0.1.302

### 수정

- **CDC DLQ 깊이 / "격리된 레코드(Quarantined records)" 표시가 실제로 데드레터 큐에
  poison 레코드가 쌓여도 항상 0(비어 있음)으로 표시되던 문제를 고쳤습니다.** Fargate
  태스크 역할은 커넥터 워커 로그(`logs:DescribeLogStreams` + `logs:GetLogEvents`)는
  읽을 수 있었지만, DLQ 읽기(`MskConnectController.dlq_errors`)는 같은
  `/msk-connect/<cdc-stack>-cdc` 로그 그룹에 대해 `logs:FilterLogEvents`를 사용하는데
  이 action이 부여돼 있지 않았습니다. 런타임에 이 호출이 `AccessDenied`를 받고, 리더가
  이를 삼켜(`except Exception: return []`, 설계상 fail-closed) UI는 CloudWatch 실제
  내용과 무관하게 DLQ 깊이를 0으로 보고했습니다. 라이브 Seoul 배포에서 IAM 정책
  시뮬레이션으로 확인했습니다: `/msk-connect/mysql-dsql-cdc-stack-cdc`에 대한
  `logs:FilterLogEvents`는 `implicitDeny`, 이미 부여된 두 action은 `allowed`였습니다.

  배포 템플릿의 `ReadConnectorWorkerLogs` 구문에 `logs:FilterLogEvents`를 추가했습니다.
  리소스 범위(`/msk-connect/mysql-dsql-cdc-*:*`)는 이미 CDC 로그 그룹을 포함하고 있어
  ARN 패턴 변경 없이 빠진 action만 추가했습니다. 기존 배포에 반영하려면 스택 업데이트가
  필요합니다.

## v0.1.301

### 수정

- **"Sink stalled" 경고가 정상 파이프라인에서 부하가 막 끝난 직후 오탐으로 뜨던 문제를 고쳤습니다.**
  `0.1.296`에서 추가한 신호는 소스·싱크 rate를 **한 번의 폴링**으로 비교했는데, 두 값 모두
  CloudWatch의 트레일링 윈도 평균입니다: 부하가 끝나는 순간 소스는 잔여값(+ Debezium 하트비트 —
  idle 임계값이 `0`이 아니라 `0.1`인 이유)을 유지하는데 싱크는 적용할 것이 없어 정당하게 조용해집니다.
  이 과도 상태가 진짜 정지와 구분되지 않아, 정상 복제 중인 파이프라인에 빨간
  "changes are NOT reaching DSQL" 경고와 durable 활동 로그의 `FAILURE` 줄이 남았습니다(CDC 데모
  부하를 생성하다 실제로 관측 — 타깃 행 수는 계속 늘고 있었고 `Commit of offsets timed out`은
  한 번도 나오지 않았습니다).

  이제 divergence가 **연속 3회 폴링**(CDC 폴링 ~5초 기준 약 10~15초) 유지될 때만 보고합니다.
  `sink_stalled`는 폴링별 관측으로 남고, UI와 활동 로그는 새로 추가된 `sink_stall_confirmed`를
  기준으로 동작합니다. 탐지력은 그대로입니다 — 축출된 컨슈머는 스스로 복귀하지 않으므로 진짜 정지는
  영구적이고, 몇 폴링 기다리는 비용이 없습니다. 싱크가 무엇이든 보내면 즉시 카운트가 초기화되며,
  rate가 unknown이 될 때도 초기화됩니다(읽을 수 없는 메트릭은 데이터 장애가 아니라 모니터링 장애).

## v0.1.300

### 변경

- **앱 스택의 기본 이미지를 `0.1.299`로 갱신**하고, 세 레지스트리(ECR Public + private
  `us-east-1` / `ap-northeast-2`)에 모두 발행했습니다. `0.1.298`과 `0.1.299`는
  `deploy/cloudformation.yaml`만 변경했기 때문에 이미지가 빌드되지 않았고, 기본값이 여전히
  `0.1.297`을 가리키고 있었습니다 — 코드는 동일하지만 배포되는 태그가 프로젝트 버전보다 2개
  뒤처진 상태였습니다. 태그를 릴리스와 일치시키면 "실제로 어떤 코드가 돌고 있나"를 의심할 일이
  없어집니다. 이 프로젝트에서 이미 두 번 시간을 쓴 문제입니다(서울 스택이 27개 릴리스 뒤처짐,
  UI 표시 버전이 7개 릴리스 뒤처짐).

## v0.1.299

### 수정

- **Cognito 로그인이 `/oauth2/idpresponse`에서 아무 설명 없는 `500`으로 실패했습니다: ALB에 아웃바운드
  HTTPS가 없어 OIDC 토큰 교환을 완료할 수 없었습니다.** `EnableCognitoAuth=true`이면 ALB가 자체 ENI에서
  Cognito hosted UI(`/oauth2/token`, `/oauth2/userInfo`)를 직접 호출합니다. 그런데 ALB 보안그룹에
  `SecurityGroupEgress`를 **하나라도** 선언하면 기본 allow-all egress가 대체되는데, 템플릿에는
  "ALB → 태스크 앱 포트" 규칙만 있었습니다. 그래서 로그인 흐름이 콜백까지 도달한 뒤
  `500 Internal Server Error`로 죽고, **앱 로그는 전혀 남지 않았습니다** — 요청이 앱에 도달하지조차
  못하기 때문입니다. (첫 실제 Cognito 배포에서 "새 비밀번호 설정" 단계에서 발생) 이제 템플릿이
  `AlbHttpsEgress` 규칙(443 → `HttpsEgressCidr`)을 추가하며, Cognito가 켜진 경우에만 생성됩니다 —
  인증 없는 ALB는 아웃바운드 인터넷이 필요 없기 때문입니다. 테스트로 고정했습니다.

## v0.1.298

### 변경

- **앱 스택의 기본 이미지를 `0.1.297`로 갱신했습니다**(기존 `0.1.287`, 10개 릴리스 뒤처짐).
  `ContainerImageUri`는 발행된 ECR Public 이미지를 기본값으로 쓰기 때문에 일반 배포에는 빌드가
  필요 없는데, 그만큼 기본값이 낡으면 이 값을 덮어쓰지 않은 사용자에게 조용히 구버전 코드가
  배포됩니다 — `0.1.288` 이후의 모든 수정이 빠진 상태로.

## v0.1.297

### 수정

- **CDC 싱크의 CloudWatch 모니터가 더 이상 offset 커밋 경로에서 실행되지 않습니다 — 관찰만 해야 할 커밋을
  타임아웃시킬 수 있었습니다.** Kafka Connect는 `SinkTask.flush()`를 offset 커밋 *안에서* 호출하고 그 커밋을
  `offset.flush.timeout.ms`로 제한하는데, 싱크는 거기서 테이블별 메트릭을 **동기적으로** emit했습니다.
  `PutMetricData`는 네트워크 호출이고 — 첫 호출은 자격증명·엔드포인트 해석까지 포함하며, cdc-stack에서는
  모니터링 VPC 엔드포인트 없이 NAT 게이트웨이로 나갑니다 — 따라서 CloudWatch가 느리면 커밋 예산을 전부
  소모해 반복되는 `Commit of offsets timed out`으로 나타날 수 있었습니다. 최선노력(best-effort) 모니터가
  복제를 저해하는, 정확히 거꾸로 된 상황입니다. 이제 `flush()`는 해당 윈도를 단일 데몬 스레드에 넘기고 즉시
  반환합니다. 동시에 진행 중인 emission은 최대 1개이므로 느린 CloudWatch가 윈도를 적체시킬 수 없고, 건너뛴
  윈도가 있어도 손실은 없습니다 — 각 카운터는 원자적으로 read-and-clear되므로 건너뛴 값은 다음 윈도에
  합산됩니다. `stop()`은 마지막 윈도를 여전히 인라인으로 emit합니다(teardown은 커밋 경로가 아니고, 그 값들은
  데몬 스레드와 함께 사라질 것이기 때문). emission이 다시 인라인으로 돌아가면 실패하는 Java 테스트로
  고정했습니다.

  `PLUGIN_VERSION` → `v25`(싱크 jar 재빌드; Debezium 플러그인과 seeder zip은 변경 없음). v24의 worker-config
  변경도 함께 실려 있으므로, **CDC 인프라 Delete + Deploy** 한 번으로 두 변경이 모두 반영됩니다.

## v0.1.296

### 수정

- **정지한 CDC 싱크를 정상으로 렌더링하지 않고 이제 보고합니다.** 소스는 변경을 생산하는데 싱크가 아무것도
  적용하지 않는 상태에서, 세 개의 패널이 각각 "정상"을 단정했습니다 — 테스터가 타깃 행 수를 직접 조회하지
  않고는 복제 정지를 알 수 없었던 바로 그 이유입니다:
  - **Pipeline health**가 "Streaming — changes are flowing"이라고 표시했습니다. 이 판정은 `idle`에서 나오고,
    `idle`은 두 rate 중 *하나라도* 0이 아니면 False이므로 소스 rate만으로 정상으로 읽혔습니다. 사실 이
    divergence는 이미 화면에 있었습니다(바 두 개, "Source poll 5.00 rec/s" / "Sink send 0.00 rec/s") —
    간극을 해석하는 코드가 없었을 뿐입니다. 새 `sink_stalled` 신호가 이를 명시합니다:
    "Sink stalled — changes are NOT reaching DSQL", 그리고 이 상황에서도 커넥터가 `RUNNING`으로 보고될 수
    있다는 점, 싱크 로그의 반복되는 `Commit of offsets timed out`을 확인하라는 점, send rate가 회복되기
    전에는 전환하지 말라는 점을 담은 error 노티스를 함께 표시합니다. `idle`은 의도적으로 그대로 뒀습니다 —
    cut-over의 "drained" 판정을 담당하므로 이 상황에서 계속 False로 읽혀야 합니다.
  - **Stream lag**이 초록색 "Caught up — no replication lag in the recent window."를 표시했습니다. 싱크는
    적용 중에만 `ReplicationLagMs`를 emit하므로 *죽은* 싱크는 데이터포인트를 만들지 않아 가장 강한 형태의
    all-clear를 받았습니다. 이제 같은 입력이 "No lag data because the sink is applying nothing — this is a
    stall, not being caught up."로 렌더됩니다.
  - **Dead-letter queue**가 depth 0에서 초록 success 밴드를 표시했습니다. 정지한 싱크는 격리할 레코드에
    도달조차 못 하므로 0은 "아무것도 잃지 않았다"가 아니라 "아무것도 시도되지 않았다"입니다 — 톤을 낮추고,
    정지 중에는 0이 예상되는 값이라고 명시합니다.

  정지는 durable 활동 로그 이벤트도 남깁니다(`sink stalled` FAILURE에 두 rate 포함, 복구 시
  `sink recovered` SUCCESS). 수초 간격 폴링이 로그를 범람시키지 않도록 **상태 전환 시에만** 기록합니다.
  새 AWS 호출은 없습니다 — 모두 이미 읽고 있던 메트릭에서 파생됩니다.

## v0.1.295

### 수정

- **CDC 싱크가 `RUNNING`으로 보고하면서 영구 정지하는 문제를 수정했습니다: 컨슈머 poll/session 타임아웃을
  Kafka 기본값에 두지 않고 느린 DSQL 적재에 맞게 산정합니다.** 테스터가 Start CDC 후 ~15~20분에 복제가
  완전히 멈추는 것을 관찰했습니다 — DSQL에 새 행이 전혀 늘지 않는데도 커넥터는 `RUNNING`이고 로그에는
  `Commit of offsets timed out`만 반복됐습니다. 근본 원인: 싱크는 `SinkTask.put()` 한 번에 최대
  `SinkMaxPollRecords`(3000)개 레코드를 받는데, 청크 안의 어느 행이라도 permanent SQL 에러를 만나면
  커넥터가 의도적으로 그 청크를 **행 단위로, 각각 하나의 DSQL 트랜잭션으로** 재적용합니다(poison 행을
  격리하고 정상 행은 그대로 적재하기 위해). 왕복 ~50 ms면 그 한 번의 호출이 ~450초가 되어 Kafka의
  `max.poll.interval.ms` 기본값 300000(5분)을 넘고, 그룹 코디네이터가 **컨슈머를 축출**해 파티션을
  회수하므로 이후 offset을 커밋할 수 없습니다. 싱크가 `errors.tolerance=all`로 동작하고 Connect는 커밋
  실패를 *경고만* 하기 때문에 태스크가 죽지 않습니다: 커넥터는 `RUNNING`인 채 복제가 죽은 상태로
  `Commit of offsets timed out`만 반복합니다. 이제 싱크 worker config가
  `consumer.max.poll.interval.ms=900000`, `consumer.session.timeout.ms=60000`,
  `consumer.heartbeat.interval.ms=20000`, `offset.flush.timeout.ms=120000`을 설정합니다(Connect의 5초
  기본값도 지나치게 촉박했습니다 — 커밋 경로가 태스크의 `flush()`를 호출하고, 거기서 모니터 메트릭을 NAT
  게이트웨이 경유로 CloudWatch에 보냅니다). 네 값 모두 cdc-stack 파라미터로 노출했고, 조용히 회귀하지
  않도록 테스트로 고정했습니다.

  이전에는 템플릿이 MSK Connect에서 `consumer.*` 튜닝이 불가능하다고 단정했습니다. 이는 per-*connector*
  `.override.` 형식에만 해당합니다(MSK Connect가 `connector.client.config.override.policy`를 제외) —
  **worker** 레벨 allowlist에는 `consumer.max.poll.interval.ms`, `consumer.session.timeout.ms`,
  `consumer.heartbeat.interval.ms`가 명시적으로 포함됩니다. 반대로 적혀 있던 주석 2곳을 바로잡았습니다.

  `PLUGIN_VERSION`을 **아티팩트 변경 없이** `v24`로 올립니다: `SinkWorkerConfiguration`은 플러그인 버전이
  이름에 박힌 불변 리소스라, 새 설정이 배포된 스택에 도달하려면 새 토큰이 필요합니다 — 즉 이 수정은 Start
  CDC만으로는 반영되지 않고 **CDC 인프라 Delete + Deploy**가 필요합니다. 매뉴얼 §7.2에 타임아웃 값들과
  Kafka 기본값과 다른 이유, 그리고 `SinkMaxPollRecords`를 낮추면 처리량 손실 없이 `put()` 한 번의 상한을
  줄 수 있다는 점을 문서화했습니다.

## v0.1.294

### 수정

- **1 KiB 키 크기 예산을 선언된 컬럼 폭으로 추정해 경고하고, 바이트 추정이 모든 문자열 컬럼을
  255바이트로 세지 않도록 고쳤습니다.** Aurora DSQL은 기본 키 — 그리고 각 보조 인덱스 — 를
  **합산 1 KiB**로 제한합니다(error 54000 `key size too large`). 8컬럼 제한과 달리 이 제약은 DDL이
  아니라 **`INSERT`/`UPDATE` 시점의 값**에 강제되므로, `varchar(2000)` 키는 정상 생성되고 값이 실제로
  너무 긴 행에서만 실패합니다. 두 가지 문제가 있었습니다:
  - 이에 대한 경고가 전혀 없었습니다. 선언된 폭으로는 도저히 맞을 수 없는 키를 마이그레이션 중 행 단위로
    발견했습니다 — PK 값이 너무 크면 Full Load에서 그 행이 격리(CDC에서는 dead-letter)되고, 인덱스 값이
    너무 크면 적재 후 `CREATE INDEX ASYNC`가 실패합니다. 이제 Schema Conversion이 위험한 각 키와 최악의
    크기를 명시하는 **MANUAL 권장** 노트를 발행합니다. 차단하지는 않습니다 — 선언이 넓어도 실제 값이 짧으면
    정상 마이그레이션되므로, 변환을 거부하면 오탐이 됩니다.
  - 추정기가 **Aurora DSQL이 문서화하지 않은 255바이트 per-column 키 캡**을 가정하고 있었습니다(실제로는
    `varchar`를 65,535바이트, `char`를 4,096바이트까지 인덱싱). 이 가정은 양방향으로 틀렸습니다: 넓은 단일
    컬럼을 과소 계산하고(`varchar(2000)` 키가 255점을 받아, 복합키 선택기가 맞을 수 없는 키를 허용),
    좁은 컬럼 여러 개를 과대 계산했습니다(5 × `varchar(10)`이 1,275점을 받아, ~200바이트를 넘을 수 없는
    키가 거부됨). 이제 **선언 길이 × 문자당 4바이트**(utf8mb4 최악의 경우)를 쓰고, 길이가 없는 `text`는
    예산 전체로 폴백합니다. 존재하지 않는 같은 255바이트 제한을 근거로 삼던 prefix 인덱스 경고도 문서화된
    1 KiB 예산과 에러 코드를 인용하도록 고쳤습니다.

## v0.1.293

### 수정

- **Aurora DSQL의 8컬럼 키 제한을 넘는 키를 이제 Evaluation과 Schema Conversion에서 잡아냅니다 —
  적용 시점(또는 인덱스의 경우 Full Load가 모든 행을 쓴 뒤)에 실패하는 대신.** MySQL은 인덱스당 최대
  16컬럼을 허용하지만 DSQL은 **8**컬럼입니다(error 54011 `more than 8 column keys are not allowed`).
  이를 검사하는 곳이 없었습니다: 8컬럼 상수는 선택 사항인 복합키 선택기의 검증 안에만 있었기 때문에,
  9~16컬럼 키를 가진 소스는 Evaluation을 깨끗하게 통과하고 변환도 깨끗하게 끝난 뒤 실패했습니다 —
  넓은 **기본 키**는 `CREATE TABLE`이 거부되어 아무것도 마이그레이션되지 않고, 넓은 **보조 인덱스**는
  적재 후 `CREATE INDEX ASYNC`에서 실패했습니다. 즉 수 시간 적재가 끝난 최악의 시점입니다. 이제:
  - Evaluation에 `TOO_MANY_KEY_COLUMNS` 규칙이 추가됩니다 — 기본 키가 초과하면 **UNSUPPORTED**
    (데이터가 전혀 적재될 수 없음), 보조 인덱스만 초과하면 **MANUAL** — 각 문제 키의 컬럼 수, 마주칠
    에러, 그리고 *언제* 실패하는지를 명시합니다.
  - Schema Conversion이 동일한 노트를 표시하고, 적재 후 반드시 실패할 DDL을 내보내는 대신 넓은
    `CREATE INDEX ASYNC`를 **생략**합니다. 따라서 적용 스크립트는 성공 가능한 것이 되고, 어떤 인덱스가
    빠졌는지 사용자에게 알려줍니다.
  - 테이블당 24 인덱스 예산이 이제 실제로 발행되는 인덱스만 셉니다. 생략된 넓은 인덱스 때문에만 원시
    개수가 초과인 테이블은, 적용 스크립트가 도달할 수 없는 초과를 더 이상 경고하지 않습니다.

  매뉴얼 §6.1(3개 언어)에 두 제한을 문서화했습니다 — 8컬럼 키 제한과, 역시 문서화되어 있지 않았던
  테이블당 24 인덱스 제한.

## v0.1.292

### 변경

- **배포 가이드와 CloudFormation 파라미터가 Fargate 태스크 크기를 어떻게 잡아야 하는지 알려줍니다 —
  기본값의 의미를 OOM kill로 알게 되는 상황을 없앴습니다.** `ContainerCpu` / `ContainerMemory` 기본값
  (`512` / `1024` MiB)은 평가용 크기인데 배포 시점에 그 사실을 알려주는 곳이 없었고,
  `ContainerMemory`는 Fargate **hard limit**입니다 — 초과하면 커널이 앱 로그도 없이 태스크를
  종료합니다. 이제 템플릿의 파라미터 설명(및 콘솔 라벨)이 메모리가 hard limit임과 각 크기가 어떤
  워크로드에 맞는지 명시하고, `DEPLOYMENT.md`(+ `.ko` / `.ja`)에 유효한 CPU↔메모리 조합표와
  워크로드별 권장을 담은 **태스크 사이징** 섹션을 추가했습니다: 평가용 0.5–1 vCPU / 1 GiB, 실제
  Full Load 2–4 vCPU / ≥ 2 GiB, 큰 LOB 적재나 병렬도 상향 시 ≥ 8 GiB. 매뉴얼 §7.2
  (`07-performance-and-tuning`, 3개 언어) 역시 축소된 메모리 설명을 같은 OOM 인지 안내로 교체하고 그
  섹션을 링크합니다. 크기 변경은 재배포입니다 — Fargate는 실행 중 태스크의 메모리를 스케일하지 않습니다.

## v0.1.291

### 추가

- **Full Load이 이제 컨테이너 메모리 압박을 로깅해, ECS Fargate OOM kill을 조용히 넘기지 않고 진단
  가능하게 합니다.** 한 테스터가 Full Load 중 OOM kill을 겪었습니다: 메모리가 안정적이다가 약 1분 만에
  태스크 hard limit까지 급등해 커널이 태스크를 죽였는데, **앱 로그가 전혀 없었습니다**(OOM kill은 graceful
  shutdown이 아님). CloudWatch 메트릭 급등과 ELB "Request timed out"만 남았습니다. 멀티프로세스 로드의
  메모리는 전체 cgroup(부모 + 모든 워커 프로세스)이며, 워커별 read-ahead 큐와 in-flight 쓰기 배치가 넓은/
  대형 LOB 행을 만나면 한계까지 오를 수 있는데 아무것도 계측되지 않았습니다. 이제 부모의 progress-drain
  스레드가 컨테이너 메모리 cgroup(`/sys/fs/cgroup/memory.current` + `memory.max`, cgroup v2, v1 폴백;
  Fargate 밖(로컬/macOS)에선 조용한 no-op — 신규 의존성 없음)을 샘플링합니다: 새 메모리 high-water마다
  `INFO`(실행 피크를 항상 기록), 사용량이 한계의 ~80%를 넘으면 `WARNING`(현재 로딩 중 테이블명 + 대응책:
  `full_load_table_parallelism`/`full_load_batch_parallelism` 낮추기, 대형 LOB 컬럼 제외, 메모리 늘려
  재배포)을 남깁니다. 80% 교차는 **durable 활동 로그**(`[full_load] memory pressure` 이벤트)에도 기록되어
  UI 활동 타임라인·다운로드 리포트에 표시되고 **태스크가 죽어도 살아남습니다** — OOM kill은 앱과 CloudWatch
  워커 로그를 함께 없애지만 활동 로그는 영속됩니다. 값 미노출(Property 7); WARNING은 메모리가 ~70% 아래로
  내려간 뒤에만 재-arm되어, 임계 근처를 맴도는 실행이 로그를 도배하지 않습니다.

### 변경

- **CDC 인프라 배포에서 잘못된 VpcId를 넣었을 때, 리전으로 오도하지 않고 VPC ID를 가리키는 메시지를 줍니다.**
  VpcId는 툴이 추론할 수 없는 유일한 값이라 오타가 흔한 실수이며, 이미 프리플라이트 네트워크 진단(VpcId에서
  subnet을 해석)이 과금되는 CloudFormation 생성 전에 일찍 잡아냅니다. 그러나 존재하지 않는 VPC와 실재하지만
  subnet이 없는 VPC가 똑같이 "No subnets found in VPC 'X'. Ensure the VPC is in the same region…" 문구를 냈고,
  이는 VPC가 존재한다고 전제해 단순히 id를 잘못 친 사용자를 엉뚱한 방향으로 보냈습니다. 이제
  `diagnose_cdc_network`이 둘을 구분합니다: VpcId가 subnet을 하나도 못 찾으면 VPC 존재 여부를
  확인(`describe_vpcs`)해 "VPC 'X' was not found in this account and region — check the VPC ID (a typo is the
  usual cause)…" 또는 "VPC 'X' exists but has no subnets. Add subnets (in >=2 AZs…)" 중 하나를 반환합니다.
  진짜로 불확실한 조회(`describe_vpcs`의 권한 오류/스로틀)는 "존재함"으로 처리해, 무관한 API 실패가 "VPC 없음"
  으로 위장하지 않게 합니다 — 그 경우 real-VPC 메시지로 흘러가고 차단형 submit 경로가 API 오류 자체를 표시합니다.
  (프리플라이트 게이트, 배포 중 실패 표면화, `ROLLBACK_COMPLETE` delete-후-재배포 복구는 이미 갖춰져 있었고,
  이번엔 가장 흔한 잘못된-VpcId 메시지만 정교화합니다.)

### 변경

- **CDC 인프라 배포 예상 시간을 실측에 맞춰 "~15-20분"에서 "~10-15분"으로 정정했습니다.** 반복된 실제 배포에서
  전체 `infra` 생성(MSK Serverless 프로비저닝이 지배적)이 ~10분에 끝났는데, 배포 확인 다이얼로그·prerequisite/
  오버랩 안내·프로비저닝 배너·재배포 프롬프트가 모두 ~15-20분으로 표기해 실제보다 대기가 길게 읽혔습니다. 이제
  운영자 향 문구를 모두 ~10-15분으로 바꾸고, 스테이지별 진행 ETA 모델
  (`_CDC_STAGE_ETA_SECONDS["infra"]["stack_create"]`)을 18분에서 9분으로 낮춰 스테이지 힌트와 총 ETA가
  다이얼로그와 일치하게 했습니다. 여전히 대략치(AWS 프로비저닝은 계정·리전·시간대에 따라 변동)라, 느린 실행은
  힌트를 초과할 뿐 잘못 표시되지 않습니다. 인프라 삭제(teardown) 예상치(~15-25분, 자체 실측 근거가 있는 별개
  경로)는 변경하지 않았습니다.

### 수정

- **Full Load이 이미 특정 제외 셋으로 데이터를 적재한 뒤에는 oversized-LOB 제외를 더 이상 편집할 수 없습니다
  — `full_load_only` → `cdc_only` 경로의 조용한 split-brain을 차단합니다.** 이 제외는 Full Load과 CDC가
  공유하는 마이그레이션 전역 단일 선택입니다. Full Load 화면에서는 적재 후 올바르게 잠깁니다
  (`selection_lock_reason`의 `has_job or status is DONE`). 그러나 `full_load_only` 마이그레이션이 어떤 컬럼을
  제외한 채 완료되고(그 컬럼은 `NULL`로 적재됨) 운영자가 복제를 추가하려고 migration type을 `cdc_only`로
  전환하면 — full-load-only 완료 후 툴이 직접 권하는 경로 — 카드가 CDC 단계의 자리로 옮겨가는데, 그쪽 잠금
  (`lob_exclusion_lock`)은 CDC 스트리밍/인프라 배포 상태만 확인하고 "Full Load이 이미 이 셋으로 커밋함"
  조건이 **없었습니다**. 그래서 배포 전 창에서 운영자가 그 컬럼을 **제외 해제**할 수 있었고, 그러면 CDC가
  스냅샷 이후 변경 행에 대해 그 컬럼을 채우는 동안 이미 적재된 행은 `NULL`로 남거나(조용한 부분 데이터),
  반대로 적재된 컬럼에 **제외를 추가**하면 CDC가 그 갱신을 버려 타깃이 stale해졌습니다. 이제
  `lob_exclusion_lock`이 `full_load_committed` 신호(`FULL_LOAD` 스텝이 `DONE`이거나 job 존재 — 둘 다 type
  전환에도 유지)를 받아, 적재가 커밋됐으면 **양방향** 모두 카드를 잠그고 유일한 올바른 재스코프로 *Start over*를
  안내합니다(CDC 스택 삭제로는 해제되지 않음 — 적재가 실제로 이 셋으로 실행됨). 아무것도 적재하지 않은 순수
  `cdc_only` 실행은 영향 없고(배포 전까지 편집 가능), 단일 `full_load_and_cdc` 실행도 원래 영향 없었습니다(카드가
  Full Load 화면에 남아 잠김). 커밋된-적재 잠금에 대한 회귀 테스트를 추가했습니다.

### 변경

- **배포 템플릿의 기본 `ContainerImageUri`를 현재 릴리스로 올립니다
  (`public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:0.1.287`).** 기본값이 게시된 이미지보다 여러 릴리스 뒤처져
  있어, override 없이 새로 `aws cloudformation deploy`하면 오래된 앱을 pull했습니다. 이제 현재 게시된 ECR
  Public 태그를 가리킵니다.

## v0.1.286

### 추가

- **활동 로그가 이제 Full Load 데이터 경로뿐 아니라 모든 단계에 걸쳐 여정의 핵심 결정과 판정을 기록합니다.**
  다운로드한 `migration_activity.log`가 무엇을 담는지 감사한 결과, 마이그레이션을 *증명하고 종결하는* 단계가
  대부분 빠져 있었습니다 — 로그는 적재는 기록했지만 결과가 검증됐는지, 운영자가 사인오프했는지는 남기지
  않았습니다. 네 가지 갭을 메웁니다:
  - **Validation 판정(4단계).** 검증 실행이 이제 `[validation] validation started` 이벤트(모드 + 테이블 수)와
    `[validation] validation completed` 판정 — `MATCH`/`MISMATCH`, 모드(ROW_COUNT vs CHECKSUM), 일치/불일치
    테이블 수(reconcile 시 errored/missing/extra 포함), 실패 테이블, cut-over 준비 여부 — 을 기록합니다. 깨끗한
    일치는 `SUCCESS`, 불일치는 `FAILURE`로 기록해 no-go가 분명히 드러납니다. 이전엔 identity-sync만 로깅되고
    판정 자체는 UI에만 있었습니다.
  - **Cut-over 확인(5단계).** "I've cut over" 클릭이 이제 운영자가 사인오프한 release 상태를 지목하는
    `[validation] cut over acknowledged` 이벤트를 기록합니다 — 깨끗한 일치, 또는 명시적으로 ACCEPT한 갭(영구
    드롭된 행을 알고서 없이 마이그레이션). 마이그레이션의 결론이 이전엔 기록되지 않았습니다.
  - **Schema apply 실행 요약(2단계).** 기존 객체별 라인에 더해, 이제 `[schema_conversion] schema apply started`와
    `schema apply completed`에 롤업 — "N of M object(s) applied (C created, S skipped), F failed" — 을 기록합니다
    (Full Load의 run started/completed 브래킷과 동일).
  - **Assessment 시작 + migration type.** Evaluation이 이제 `STARTED` "run assessment" 이벤트를 기록하고(이전엔
    성공/실패만), migration-type 선택(Full Load only / CDC only / both)이 선택 시점에 `[full_load] migration type
    selected`로 기록됩니다 — 실제 변경 시에만이라 refresh로 재기록되지 않습니다.

  모든 이벤트는 값이 없습니다(카운트·모드·테이블 이름만, 행 값은 없음 — Property 7).

### 추가

- **Full Load 워터마크(무손실 CDC 핸드오프의 정합성 지점)가 이제 활동 로그에 기록됩니다.** 워터마크는
  스냅샷이 반영하는 정확한 소스 위치 — 이후 CDC 캐치업이 재개하는 좌표 — 를 고정하지만, 그동안 메모리상
  job 레코드에만 저장돼서 다운로드한 `migration_activity.log`(변경 티켓에 첨부하는 산출물)에는 마이그레이션이
  어느 소스 시점을 캡처했는지 기록이 없었습니다. 이제 Full Load가 스냅샷 직후 `[full_load] watermark
  captured` 이벤트를 `INFO`로 기록합니다: GTID가 있으면 GTID(없으면 `binlog_file:position`, 그것도
  없으면 바이너리 로깅 off/제한 시 "no coordinate available"), 스냅샷 UTC 타임스탬프, 카운트된 테이블 수,
  그리고 그 카운트가 근사치 `information_schema` 추정인지 여부. 재실행도 재개한 원본 워터마크를 기록하므로
  재실행에 걸쳐 감사 추적이 완전합니다. 이벤트는 로그 위치와 타임스탬프만 담습니다 — 행 값은 없음(Property 7).

### 추가

- **제외된 대형 LOB 컬럼이 이제 활동 로그에 기록됩니다 — 의도적 데이터 누락은 마이그레이션 감사 추적에
  남아야 합니다.** "Oversized LOB columns" 카드에서 컬럼을 체크하면 그 컬럼 데이터가 Full Load에서
  빠지지만(타깃에는 `NULL`로 도착), 활동 로그에는 아무것도 기록되지 않아 다운로드한
  `migration_activity.log`만 봐서는 어떤 컬럼이 의도적으로 제외됐는지 알 수 없었습니다 — 로그가 변경
  티켓에 첨부하는 산출물인 만큼 거버넌스 공백입니다. 행 단위 quarantine은 이미 로깅되고 있었고, 컬럼
  단위 제외도 이제 로깅됩니다. Full Load 실행(및 재실행은 재실행한 테이블로 범위 한정)이 이제 제외된
  컬럼마다 `[full_load] column excluded` 이벤트를 `INFO`로(예상된, 사용자가 선택한 누락 — 결함 아님)
  기록하며, `table.column`을 지목하고 그 컬럼이 타깃에서 `NULL`로 남음을 명시합니다. 해당 테이블의
  `load table` 라인에도 반영됩니다 — 예: `15 rows newly loaded (1 column excluded: content)`. 이벤트는
  컬럼 이름만 담습니다(행 값 없음 — Property 7).

### 변경

- **DSQL 타깃측 Full Load 실패도 이제 원시 드라이버 메시지만이 아니라 "다음에 무엇을 할지"를 설명합니다(감사 발견 U6).**
  테이블별 실패 경로는 소스측 힌트(연결 끊김, too-many-connections)만 덧붙여, *타깃* 에러 — 낙관적 동시성 재시도
  예산 소진(`40001`), 테이블당 구조적 한계(`54000`, 예: 인덱스 24개 초과), 제약/데이터 거부(`23xxx`/`22xxx`) —
  는 에러 로그·활동 로그·인라인 테이블 메시지에 그대로 원시 드라이버 문구로 노출됐습니다. 신규 `target_error_hint`가
  SQLSTATE를 기준으로(없으면 이미 값이 제거된 메시지 텍스트로 폴백) 소스 경로와 동일한 "무슨 일이 있었고 / 어떻게
  대응할지" 안내를 붙입니다 — 예: "OCC 재시도 소진 → 병렬도/배치 크기를 낮춰 재실행; 로드는 멱등적". 어떤 행 값도
  노출하지 않습니다(Property 7).
- **`KEEP_INTEGER` 기본키 권고가 이제 cut-over 후 DSQL이 키를 자동 생성하지 않음을 경고합니다(감사 발견 U5).**
  `AUTO_INCREMENT` 컬럼의 정수 키를 유지하면 깨끗하게 변환되지만, Aurora DSQL은 그 위에 identity/default를 두지
  않습니다 — 따라서 DB가 키를 생성해 주리라 믿던 애플리케이션은 cut-over 후 insert에서 실패하거나 충돌합니다. 이제
  Schema Conversion 메시지가 이를 분명히 알리고, DSQL이 키를 채우길 원하는 경우 "Server-generated (IDENTITY)"
  전략을 안내합니다(기존엔 처리량 노트만 제공).

## v0.1.282

### 수정

- **소스 `CHECK` 제약이 더 이상 조용히 드롭되지 않고 Evaluation에서 표면화됩니다(감사 발견).** introspector가
  CHECK 제약을 반영하지 않아, DSQL 관련 특징이 CHECK뿐인 테이블이 `AUTO`/"호환성 문제 없음"으로 분류되면서
  제약이 타깃에서 사라졌습니다. 이제 CHECK 제약을 반영하고(`TableDef.check_constraints`, SQLAlchemy
  `get_check_constraints` 경유), 신규 `CHECK_CONSTRAINT_DROPPED` 평가 룰이 해당 테이블을 `MANUAL`로
  플래그하며 제약 이름을 지목하고 타깃에 수동 재생성(표현식이 DSQL 호환일 때)이나 애플리케이션 계층 시행을
  권고합니다. 변환기는 임의의 CHECK 표현식을 자동 변환하지 않습니다(MySQL 표현식이 DSQL과 다른 함수/연산자를
  쓸 수 있어 무조건 복사는 잘못된 DDL 위험) — 목표는 완전성: 소스 제약을 표면화 없이 드롭하지 않는 것(Property 8).

## v0.1.281

### 수정

- **스키마 변환 정확성 수정(감사 C11, U1, U2, U3).**
  - *C11 — `TIMESTAMP DEFAULT CURRENT_TIMESTAMP` 타임존.* MySQL `TIMESTAMP`는 DSQL `timestamptz`로
    매핑되는데, `CURRENT_TIMESTAMP` 기본값이 `now() AT TIME ZONE 'UTC'`(naive)로 감싸져 timestamptz
    컬럼에서 세션 TimeZone으로 재해석되어 defaulted insert가 offset만큼 이동했습니다. naive-UTC 래퍼는
    이제 DATETIME → plain `timestamp` 타깃에만 적용; timestamptz는 plain instant 유지.
  - *U1 — `TINYINT(1) UNSIGNED` 오표기.* Evaluation이 "boolean 매핑"으로 표시(발생하지 않는 0/1 로드
    실패 경고)했으나 변환기는 `smallint`로 매핑. assessor가 이제 unsigned 형을 제외해 변환기와 일치.
  - *U2 — `TIME` 범위.* MySQL `TIME`은 duration(−838:59:59..838:59:59), DSQL `time`은 time-of-day.
    범위 초과 값이 사전 신호 없이 로드 중 행 단위로 실패했습니다. Schema Conversion이 이제 사전 경고
    (duration 저장 시 interval/text로 remap), ENUM/BIT/YEAR 패턴과 일치.
  - *U3 — COMPOSITE_KEY에서 24-index cap off-by-one.* 인덱스 한계 경고가 COMPOSITE_KEY가 추가하는
    UNIQUE 인덱스를 무시해, 소스 인덱스 23개를 composite key로 변환하면 25개(> 24)인데도 사전 체크를
    통과하고 로드 후 추가 CREATE INDEX ASYNC가 실패했습니다. 이제 변환-추가 인덱스를 계산에 포함.

## v0.1.280

### 수정

- **CDC offset-seeder가 binlog 파일명 롤오버에서 전진한 커넥터를 되감지 않습니다(감사 C9).** 이미
  워터마크 이상으로 전진한 커넥터의 재-seed를 건너뛰는 no-clobber 가드가 binlog 파일명을 사전식으로
  비교했습니다. MySQL binlog suffix는 zero-pad이지만 롤오버 시 자릿수가 늘어(`mysql-bin.999999` →
  `mysql-bin.1000000`), 여기서 문자열 비교가 뒤집혀(`'1000000' < '999999'`) 전진한 커넥터를 뒤처진
  것으로 오판해 재배포 시 되감아 이미 스트리밍한 변경을 재생했습니다. 이제 파싱된 숫자 binlog 시퀀스로
  비교합니다(파싱 불가 suffix만 사전식 fallback). offset-seeder Lambda zip을 재빌드하고 `PLUGIN_VERSION`
  을 `v23`으로 bump했습니다(`PLUGIN_VERSION` bump은 CDC 인프라 Delete + 재배포가 있어야 반영됨).

### 비고

- 감사 C10(composite-key re-keying이 leading 컬럼 변경 시 행 중복 가능)은 코드 변경 불필요: composite-key
  전략이 이미 원본 PK에 UNIQUE 인덱스를 발행하므로, 변경 UPDATE는 조용한 중복이 아니라 unique-violation /
  DLQ 이벤트로 표면화되고, immutability 요건은 opt-in 시점에 이미 경고됨.

## v0.1.279

### 수정

- **Full Load 배치 byte-cap이 크기 편중 배치에서도 지켜집니다(감사 C7/P1).** 단일 쓰기 트랜잭션이 DSQL의
  10 MiB 한계를 넘지 않도록 배치를 분할합니다. 기존 분할기는 각 배치의 **첫 행만** 샘플링해, 그 외삽값이
  예산 이하이면 나머지 행의 per-row 바이트 체크를 건너뛰었습니다 — 그래서 첫 행이 작고(빈/NULL 텍스트)
  이후 행이 큰(BLOB/JSON) 배치가 cap을 크게 초과했습니다. 하류의 재귀 split로 복구되긴 했으나 광고된 cap이
  조용히 미집행됐습니다. 이제 분할기는 실제 러닝 바이트 합계를 유지(모든 행을 한 번씩 추정해 누적)하고
  다음 행이 예산을 넘길 시점에 즉시 flush합니다. 단일 초과 행은 여전히 자체 배치를 이룹니다. 메모리는
  배치 하나 단위로 bounded 유지.

## v0.1.278

### 수정

- **검증 건전성: "match"인데 실제로는 다른 데이터를 통과시킬 수 있던 여러 경로를 닫거나 명시(감사 C1~C6, U4).**
  - *checksum 토큰 충돌(C4).* 각 컬럼 값을 `|` 구분자로 join하기 전에 이스케이프(`~`→`~~`, `|`→`~|`)하여,
    `|`를 포함한 값이 컬럼 경계를 넘어 구분자를 밀어내지 못하게 했습니다(`CONCAT_WS('|','a|','b')`와
    `CONCAT_WS('|','a','|b')`가 둘 다 `a||b`가 되던 문제). NULL 센티넬은 이제 위조 불가능한 `~N`
    (이스케이프된 실제 값이 절대 만들 수 없음)로, 기존 literal-`<NULL>` vs SQL NULL 충돌을 닫았습니다.
    이스케이프는 양 엔진에서 바이트 동일하고 backslash-free입니다(예전에 backslash 방식이 MySQL/PG 간
    갈렸음).
  - *DATETIME 타임존(C3).* plain `timestamp`(DATETIME) checksum 항을 이제 `AT TIME ZONE 'UTC'` 없이
    직접 렌더합니다 — `timestamp without time zone`에서 그건 no-op가 아니라(세션 TimeZone을 거쳐 변환되어
    wall-clock을 이동) 시프트를 유발했습니다. `timestamptz`는 계속 사용합니다. DSQL 연결에 `TimeZone=UTC`도
    고정해 비교가 세션 기본값에 의존하지 않게 했습니다.
  - *정직한 라벨/명시(C5, C1/C2, C6, U4).* readiness 체크가 ROW_COUNT 모드에선 "Row counts match"
    (값 미비교), CHECKSUM 모드에서만 "Data identical"로 표기되며 후자는 FLOAT/DOUBLE·JSON이 값 비교되지
    않음을 명시합니다. PK reconcile 체크는 "No missing or extra records"로 개명(값 동등이 아니라 키 집합
    검증), composite/비정수 PK footnote는 ROW_COUNT 모드에서 "row count only"로 표기(기존 "count/checksum"
    과대 표현 교정).

## v0.1.277

### 수정

- **`FLOAT UNSIGNED` / `FLOAT(M,D) UNSIGNED` 컬럼이 더 이상 테이블 전체 변환을 중단시키지 않습니다.**
  sqlglot의 MySQL dialect가 `float unsigned`를 독립 타입으로 파싱하지 못해, 이를 포함한 테이블이
  "auto-convert 불가" 플레이스홀더(CREATE TABLE 없음)로 떨어졌고 — 그런데 Evaluation은 여전히
  AUTO/호환으로 평가해, 운영자가 진단할 수 없는 모순이었습니다(감사 B1). 근사 수치형의 unsigned는
  표현 불가하고 저장 의미도 없어, 이제 제거하고 `real`로 매핑합니다 — `DOUBLE UNSIGNED`와 동일한 처리.
  정수 `UNSIGNED`(범위 확장)와 `DECIMAL UNSIGNED`는 건드리지 않습니다.
- **MySQL prefix 인덱스(`KEY (col(N))`)가 조용히 full-column 인덱스가 되어 로드 후 실패하는 대신 표면화됩니다.**
  Aurora DSQL엔 prefix 인덱스 등가물이 없어 변환기가 컬럼 전체를 인덱싱하는데, 값이 DSQL의 ~255바이트
  인덱스 키 한계를 넘는 가변 길이 컬럼은 테이블과 데이터가 이미 로드된 **후에** `CREATE INDEX ASYNC`가
  실패하며 사전 신호가 없었습니다(감사 B2). 이제 소스에서 prefix 길이를 반영하고
  (`IndexDef.prefix_lengths`), Schema Conversion이 인덱스와 컬럼을 지목하는 경고를 표시해, 운영자가 값이
  맞는지 확인하거나 — 경계 있는 substring 표현식 인덱스로 교체 — 할 수 있게 합니다. 인덱스 DDL은 여전히
  발행됩니다(경고는 권고).

## v0.1.276

### 수정

- **Full Load가 torn read를 재조정할 수단이 없는 테이블을 더 이상 reader 샤딩하지 않습니다 — 프로덕션
  경로의 cross-shard torn-read 데이터 손실 창을 닫음.** reader 샤딩은 큰 테이블의 읽기를 K개의 disjoint
  PK 범위로 나눠 동시 스트리밍하는데, 각 샤드가 자신만의 독립 타이밍 `START TRANSACTION WITH CONSISTENT
  SNAPSHOT`을 엽니다. 로드 중 소스에 쓰기가 일어나면 다중 행 소스 트랜잭션이 샤드 간에 찢어질 수 있습니다
  (한 행은 샤드 A의 스냅샷에, 그 형제 행은 아직 샤드 B에 없음). 이는 CDC 스트림이 스냅샷 이후 쓰기를
  재조정할 때만 안전합니다. 깨끗한 **replace**(plain INSERT, CDC 없음)나 **비-CDC append**는 재조정할
  것이 없으므로 단일 reader로 읽어야 합니다(스냅샷 하나 = 한 시점 컷). 단일프로세스 경로는 replace만
  가드했고 비-CDC append 샤딩은 여전히 허용했으며, 더 심각하게 **멀티프로세스 경로(테이블 병렬 > 1일 때의
  프로덕션 기본)**는 순전히 "단일 정수 PK 있음"만으로 샤딩을 결정해 replace/CDC 상태와
  `full_load_reader_shards` off-switch/상한을 모두 무시하고 replace와 비-CDC append를 그대로 샤딩했습니다
  (감사 D1 + C12). 이제 두 경로 모두 **CDC-coexisting일 때만** 샤딩하고, 멀티프로세스 플래너는 샤드 수를
  워커 풀 예산이 아니라 (소스 연결 상한으로 클램프된) `full_load_reader_shards`에서 도출합니다. 샤딩하지
  않는 로드는 동작 변화 없음.

## v0.1.275

### 수정

- **실패한 identity 시퀀스 동기화가 더 이상 성공으로 표시되지 않습니다.** 컷오버 전에 도구는 각
  `GENERATED BY DEFAULT AS IDENTITY` 시퀀스를 마이그레이션된 행 뒤로 전진시켜(`RESTART WITH max+1`),
  애플리케이션의 첫 insert가 중복 키에 걸리지 않게 합니다. 이 `ALTER`는 DSQL의 낙관적 동시성 하의
  DDL이라 40001/concurrent-DDL을 던질 수 있고 IAM 토큰도 세션 중 만료될 수 있는데, 실패가
  `except: pass`로 삼켜져 "이 테이블엔 서버 생성 키 없음"과 구별 불가능해졌고, 컷오버 런북이 초록색
  *"Done — no server-generated key needed advancing."* 로 칠했습니다. 그러면 운영자가 뒤처진 시퀀스
  위로 앱을 재지정(repoint)해, 동기화가 막으려던 바로 그 중복 키 장애를 맞을 수 있었습니다(감사 D2).
  `sync_identity_sequences`는 이제 테이블별로 구분되는 결과를 반환합니다 — `int`(전진됨) /
  `None`(할 일 없음) / `str`(`RESTART` **실패**, 값이 없는 이유 포함) — 신규 `partition_identity_sync`
  헬퍼가 분류합니다. 모든 호출부(컷오버 버튼, 검증 자동 동기화, Full Load / accept-quarantine 로드 후
  동기화)가 이제 실패를 표면화합니다: 런북이 성공 줄 대신 **error** notice("Identity sequence sync
  failed — do not cut over yet", 재시도 / 수동 `RESTART WITH` 안내)를 표시하고, activity log에
  `FAILURE`로 기록합니다. identity-sync 설정 예외 메시지도 값이 없는 sanitizer를 거칩니다(Property 7,
  v0.1.274와 일관).

## v0.1.274

### 수정

- **Full Load 에러 로깅이 더 이상 실패한 행의 컬럼 값을 디스크에 기록하지 않습니다 (Property 7).**
  드라이버(psycopg) 에러의 `str()`은 서버 `DETAIL:` / `Failing row contains (...)` 줄을 보존하는데,
  이 줄은 문제가 된 행의 컬럼 값(중복 이메일, 토큰 등)을 담고 있습니다. 이 raw 텍스트가 quarantine
  레코드, 테이블별 실패 메시지, 디스크 NDJSON activity log, 그리고 (미러링된) CloudWatch에 그대로
  저장되고 있었습니다. 이제 모든 로드 실패 지점(quarantine 레코드, 배치 결과의 `first_error`, 테이블별
  실패 핸들러)에서 단일 라인 sanitizer(`safe_error_message`)를 거칩니다 — 실행 가능한 주 메시지
  (`duplicate key value violates unique constraint "…"`)와 SQLSTATE는 유지하고, 값이 담긴 `DETAIL`
  줄은 제거합니다. 기존 `" ".join(str(exc).split())` 방식은 도움이 안 됐습니다 — DETAIL 줄을 한 줄로
  접을 뿐 값은 그대로 남았습니다. DEBUG 전용 activity-log 스택트레이스도 같은 방식으로 수정 — 이제
  (값이 없는) 스택 프레임 + `Type: 첫줄` 꼬리만 유지하고 `format_exception`의 값 포함 메시지 줄은 뺍니다.

## v0.1.273

### 변경

- **오버사이즈 LOB 제외가 CDC 인프라 배포 후 잠길 때, 이제 조용히 얼지 않고 잠긴 이유를 설명합니다.**
  이전에는 cdc-stack이 존재하면(Stop CDC로 스택과 MSK committed offset이 유지된 경우 포함) 제외
  체크박스가 아무 메시지 없이 비활성화됐는데, CDC를 중지한 사용자에게는 이유 없이 얼어붙은 박스가
  버그처럼 보였습니다. 잠금 자체는 올바르며 유지됩니다: 이미 스트리밍한 파이프라인에서 제외 컬럼을 바꾸면
  (resume offset이 Stop 후에도 살아남으므로) 이미 마이그레이션된 행과 이후 처리되는 행이 어긋나므로,
  제외는 인프라 수명 동안 고정됩니다. 이제 박스가 그 이유와 유일한 안전 조치 — CDC 인프라를 삭제하고 새
  구성으로 재배포 — 를 명시하며, 이는 테이블 피커가 동일한 스택 phase에서 잠기는 방식과 일치합니다. 이
  안내는 neutral 톤으로 표시됩니다(배포된 파이프라인은 정상 상태이지 경고가 아님). CDC 시작점과 테이블
  선택 동작은 변경되지 않았습니다.

## v0.1.272

### 추가

- **오버사이즈 LOB 컬럼 제외가 이제 마이그레이션 전체에 적용됩니다 — CDC뿐 아니라 Full Load도
  이 선택을 따릅니다.** 값이 Aurora DSQL의 값당 ~1 MiB 한계를 넘을 수 있는 MySQL
  `mediumtext`/`longtext`/`mediumblob`/`longblob` 컬럼을 빼는 opt-in "오버사이즈 LOB 컬럼"
  컨트롤은 그동안 CDC 캡처(Debezium `column.exclude.list`)에만 반영됐습니다. 이제는 단일한
  마이그레이션 전역 선택입니다: 체크한 컬럼은 Full Load INSERT 컬럼 목록과 CDC 캡처 **양쪽에서**
  빠지므로, gapless 핸드오프를 사이에 두고 두 데이터 경로가 어긋나는 일이 없습니다(한쪽에서만 빠지면
  은밀한 부분 데이터가 남습니다). Full Load가 포함된 마이그레이션에서는 이 카드가 이제 Full Load
  화면의 **테이블 선택 직후·사전 점검 직전**에 표시되어, 컬럼을 실을 로드 전에 미리 제외할 수 있습니다.
  CDC 전용은 카드를 CDC 하위 흐름에 그대로 둡니다(`column.exclude.list` 미리보기 포함). 제외는
  스트리밍 전에 유효 테이블에서 컬럼을 떨어뜨리는 방식으로 적용됩니다 — 익스포터의 `SELECT` 목록과
  임포터의 `INSERT` 목록이 모두 여기서 파생되므로 — 소스에서 그 컬럼을 읽지도, 타깃에 쓰지도 않습니다.
  타깃 스키마는 여전히 그 컬럼을 유지하며(적용된 DDL로 재생성), 기본값/NULL을 취합니다. **기본 키 컬럼은
  절대 제외되지 않으며**, **로드 가능성 사전 점검이 제외 후 컬럼 집합을 평가**합니다: 타깃에서 `NOT NULL`
  이고 기본값이 없는 컬럼을 제외하면 로드 도중 매 배치가 실패하는 대신 사전 게이트가 올바르게 실패합니다
  (더는 채울 수 없으므로). 카드는 **로드가 커밋되기 전까지 편집 가능**합니다(테이블 피커와 동일한 시점에만
  잠깁니다 — Full Load 시작, CDC 스트리밍, 또는 CDC infra 배포 시 — read-only 점검이 돌았다는 이유만으로
  잠기지 않습니다). 점검 통과 후 제외를 변경하면 Run 버튼이 "사전 점검을 다시 실행하라"며 새로 제외된 컬럼을
  지목해 막으므로, stale 통과 상태로 점검되지 않은 컬럼 집합에 로드가 시작되는 일이 없습니다(테이블 피커와
  같은 비대칭 가드 — 제외 해제는 절대 막지 않음). 기본 동작은 그대로입니다 — 체크하지 않으면 아무것도
  제외되지 않고, 오버사이즈 단일 값은 여전히 행 단위로 격리(quarantine)됩니다.

### 수정

- **"Start Full Load" 확인 다이얼로그가 이제 첫 클릭에 열립니다.** 이전에는 다이얼로그 엘리먼트 생성과
  열기가 한 번의 클라이언트 업데이트로 합쳐져, Quasar `QDialog`가 열림 애니메이션에 필요한 `false→true`
  전이를 보지 못해 첫 클릭이 조용히 무시됐고, 두 번째 클릭(엘리먼트가 이미 등록된 상태)에만 떴습니다. 이제
  열기를 한 tick 뒤로 미뤄 첫 클릭에 다이얼로그가 나타납니다.
- **"Change migration type" 점프 링크가 이제 다른 내비게이션 버튼(Back / Next / Continue)과 동일한
  외곽선 테두리를 갖습니다** — 이전에는 flat 스타일이라 테두리가 없었습니다.
- **"Start Full Load" 직전 타깃 probe가 훨씬 빨라졌습니다(DSQL 연결 수 감소).** 선택한 각 테이블의 실제
  기본 키를 테이블마다 별도 연결로 읽어서, N개 테이블이면 N+1개 연결을 열었습니다 — DSQL 연결은 매번 IAM
  토큰 생성 + (리전 간) TLS 핸드셰이크(개당 ~1초)라, 확인 다이얼로그가 뜨는 데 수 초가 걸린 원인이었습니다.
  이제 모든 테이블의 기본 키를 **단일 연결**로 읽어(신규 `target_primary_keys`), 테이블 수와 무관하게 probe를
  2개 연결로 줄였습니다. 서울 리전 7개 테이블 기준 실측: PK 읽기가 ~9.5초 → ~2.8초로 감소.

## v0.1.271

### 변경

- **컷오버 전 identity 시퀀스 동기화가 이제 렌더 시 자동 실행이 아니라, Cut-over 런북의 명시적 "Sync
  identity sequences" 버튼입니다.** v0.1.270은 이 동기화를 Cut-over 화면이 렌더되는 side-effect로
  실행했습니다 — 페이지를 보기만 해도 클릭 없이 타깃에 `ALTER TABLE … RESTART WITH`가 나갔는데, 이는 좋지
  않은 설계(읽기/조회가 쓰기를 유발)이고 "컷오버는 오퍼레이터의 명시적 행위"라는 이 단계의 원칙과도 맞지
  않습니다. 이제 런북은 repoint 스텝 직전에 **"Sync identity sequences"** 버튼을 표시하며, 오퍼레이터가
  최종 drain/reload 후 repoint 전에 클릭합니다. 모든 identity 키를 현재 타깃 `MAX(pk)` 위로 전진시키고
  (멱등, 여러 번 클릭해도 안전), 클릭이 UI를 막지 않도록 백그라운드로 실행되며, 결과(어떤 시퀀스가 전진했는지,
  또는 "전진할 것이 없었음")를 표시합니다. 이로써 v0.1.270이 노린 안전망 — 런북에 도달해 버튼 한 번 누르면
  마지막 Validation 이후 CDC가 전달한 행까지 커버, 재검증을 기억할 필요 없음 — 은 유지하면서 렌더 시 타깃
  쓰기는 제거했습니다. (v0.1.270은 배포되지 않았으며, 이 버전이 이를 대체합니다.)

## v0.1.270

### 수정

- **Cut-over 런북이 열릴 때 identity 시퀀스를 마지막으로 한 번 더 재동기화하여, 깨끗한 컷오버가 "먼저
  재검증하기"를 기억하는지에 더 이상 의존하지 않습니다.** Validation은 이미 `GENERATED BY DEFAULT AS
  IDENTITY` 시퀀스를 현재 `MAX(pk)` 위로 재동기화하지만(v0.1.266), 이는 최종 CDC drain 이후 사용자가
  검증을 실행할 때만입니다. 그 마지막 검증 *이후에* CDC가 전달한 행이 있으면 시퀀스가 뒤처진 채 남아, 컷오버
  후 앱의 첫 INSERT가 충돌(중복키, SQLSTATE 23505)합니다 — count/checksum은 맞아 컷오버 후에야 드러나는
  조용한 실패입니다. 이제 Cut-over 단계는 런북이 열리는 시점(release가 clean 또는 accepted)에 best-effort
  identity 시퀀스 재동기화를 실행합니다 — 사용자가 앱을 repoint하기 직전, 그리고 타깃 `MAX(pk)`가 최종
  확정되는, 툴이 통제하는 마지막 지점입니다. verdict당 1회 실행(재검증 시 재무장)되며, 검증된 테이블에 대해
  백그라운드로 현재 `MAX(pk)` 기준으로 돕니다. 타깃 카탈로그의 `is_identity`로 identity가 아닌 테이블은
  건너뜁니다. 이제 런북에 도달하는 것만으로 충분하며, Validation을 다시 실행할 필요가 없습니다. ("I've cut
  over" 확인 시점에 동기화하는 방안 대신 선택 — 그 시점은 앱이 이미 라이브라 첫 충돌을 막기엔 너무 늦습니다.)

## v0.1.269

### 수정

- **격차(quarantine) 수용 시에도 identity 시퀀스를 동기화합니다 — v0.1.268이 "로드 후 수용" 흐름에 남긴
  구멍을 막습니다.** v0.1.268은 로드가 *이미 수용된 상태로 실행*될 때 시퀀스를 동기화했지만, 실제 워크숍
  흐름은 그 반대입니다: 먼저 로드가 실행되고(아직 아무것도 수용 안 함 → `_finalize_run`이 incomplete로 보고
  동기화를 건너뜀), 그 다음 사용자가 **"Accept quarantined rows & continue"** 를 클릭하는데, 이 버튼은
  단계를 완료 처리하고 CDC를 풀어줄 뿐 동기화를 전혀 트리거하지 않았습니다. 그 결과 `GENERATED BY DEFAULT
  AS IDENTITY` 키가 `nextval` = 1에 머문 채 이미 적재된 id들이 존재해, 컷오버 후 앱의 첫 INSERT가
  충돌(중복키, SQLSTATE 23505)했습니다 — 0.1.268에서도 실제 이벤트에서 재현됨. 이제 수용 액션이 마이그레이션
  범위 전체에 대해 백그라운드 identity 시퀀스 동기화를 제출하며, 현재 타깃 `MAX(pk)` 기준으로 맞춥니다(격리된
  행은 영구 드롭이라 최종값). 타깃 카탈로그의 `is_identity`로 identity가 아닌 테이블은 건너뜁니다. 로드 시점
  동기화(클린/로드시 수용)와 검증 재동기화(v0.1.266)와 함께, 이제 로드를 완료하는 모든 경로가 시퀀스를
  전진시킵니다.

## v0.1.268

### 수정

- **격리(quarantine)를 수용한 Full Load 이후에도 identity 시퀀스를 동기화합니다(완전히 클린한 로드에서만
  하던 것을 개선).** 로드 후 identity 시퀀스 동기화(=`GENERATED BY DEFAULT AS IDENTITY` 키를 적재된
  `MAX(pk)` 위로 전진)는 완전 클린 완료 경로에서만 실행됐습니다. 행이 하나라도 격리되면 — 영구 드롭, 예: DSQL
  값당 ~1 MiB 한계 초과 — 실행이 "격리 수용" 경로로 완료되는데, 이 경로가 **동기화 없이** 반환해 시퀀스가
  시작값(`nextval` = 1)에 머물렀습니다. 그 결과 컷오버 후 앱의 첫 자동 INSERT가 이미 적재된 id와 충돌해
  중복키(SQLSTATE 23505)로 실패했습니다. 격리된 행은 영구 드롭되어 다시 채워지지 않으므로 현재 `MAX(pk)`가
  최종값이고 그 기준으로 동기화하는 것이 안전합니다 — 이제 동기화 게이트를 "완전 클린"이 아니라
  `real_failed == 0`(격리 수용 포함) 기준으로 완화했습니다. 진짜 부분 실패(`real_failed > 0`)는 여전히
  동기화를 건너뜁니다(이후 재시도가 행을 더 채울 수 있으므로). 이는 v0.1.266의 "검증 시 재동기화"를 보완합니다:
  이전에는 격차를 수용한 로드가 검증을 건너뛰고 바로 컷오버로 가면 그 안전망을 잃었지만, 이제는 로드 시점에
  동기화가 실행됩니다.

## v0.1.267

### 수정

- **`bigint unsigned` AUTO_INCREMENT 키를 서버 생성 IDENTITY로 변환할 때, 범위가 축소된다는 경고를
  이제 표시합니다(조용히 처리하지 않음).** Aurora DSQL identity 컬럼은 `bigint`여야 하는데, `bigint
  unsigned`는 전체 `0..2^64-1` 범위를 보존하려고 `numeric(20,0)`로 매핑됩니다 — 따라서 이를 identity로
  만들면 `bigint`의 `0..2^63-1`로 좁혀집니다. 새로 생성되는 id는 영향이 없지만, *기존* 소스 값이 2^63-1
  (9223372036854775807)을 초과하면 더 이상 들어가지 않아 해당 행이 Full Load에서 numeric 범위 초과
  오류(SQLSTATE 22003)로 실패합니다 — 로드 시점까지 드러나지 않는 실질적 실패입니다. 이제 변환은 정확한
  임계값과 안전한 대안(소스 PK 유지, 또는 UUID 키 사용)을 명시하는 별도의 LOSS 경고를 내며, 처리량 조언과
  섞이지 않고 Schema Conversion의 "gaps" 섹션에 표시됩니다. 무손실 확장(`int`/`bigint`/`int unsigned`
  → `bigint`)은 변경 없이 이 경고를 내지 않으며, 소스 PK를 유지하면 `bigint unsigned`는 전체 범위를 가진
  `numeric(20,0)`로 남습니다.

## v0.1.266

### 수정

- **Identity(AUTO_INCREMENT) 시퀀스를 검증(Validation) 시 다시 동기화하여, Full Load + CDC
  마이그레이션에서 컷오버 후 발생할 수 있던 중복키 문제를 막습니다.** `GENERATED BY DEFAULT AS IDENTITY`
  키의 경우 Full Load와 CDC 모두 *명시적* id를 삽입하는데, 명시적 id는 identity 시퀀스를 전진시키지
  않습니다. Full Load는 로드 완료 시점에 시퀀스를 이미 동기화하지만, 이후 CDC가 계속 삽입하므로 컷오버
  시점에는 시퀀스가 실제 `MAX(pk)`보다 다시 뒤처지고, 컷오버 후 앱의 첫 자동 INSERT가 중복키(SQLSTATE
  23505)로 실패할 수 있었습니다. 이는 최악의 실패 형태였습니다 — 행 수·체크섬은 일치해서 Validation은
  깨끗하게 통과하고, 소스가 동결된 컷오버 이후에야 드러났습니다. 이제 전체 검증 실행 시 모든 identity
  테이블에 대해 멱등한 `ALTER TABLE … ALTER COLUMN … RESTART WITH max(pk)+1`를 다시 실행합니다(타깃
  카탈로그의 `is_identity`로 판별하므로 identity가 아닌 테이블은 건드리지 않음). 검증은 CDC drain 이후
  컷오버 직전에 사용자가 거치는 단계이며, 그때가 타깃 `MAX(pk)`가 최종 확정되는 시점입니다. 시퀀스가
  전진되면 결과 화면에 "Identity sequences advanced for cut-over" 안내와 새 `RESTART WITH` 값을
  표시하고, CDC 컷오버 런북의 마지막 "재검증" 단계도 이 동작을 명시합니다. 비교 자체는 읽기 전용을
  유지하며, 시퀀스 전진은 리포트를 실패시키지 않는 별도의 (보고되는) 타깃 쓰기입니다.

## v0.1.265

### 추가

- **Schema Conversion 기본키 피커가 AUTO_INCREMENT 테이블에 "Server-generated (IDENTITY)" 타일을
  제공합니다.** 변환기에는 이미 identity 전략(`BIGINT ... GENERATED BY DEFAULT AS IDENTITY (CACHE
  65536)`)이 end-to-end로 구현돼 있었고 — Full Load 이후 identity 시퀀스 동기화까지 포함 — 다만 타깃
  DDL을 수동 편집해야만 도달할 수 있었습니다. 단일 컬럼 AUTO_INCREMENT 키의 경우, 피커에 세 번째 타일이
  나타나 한 번의 클릭으로 이 전략을 적용합니다. 키에 gap·느슨한 순서가 생긴다는(각 DSQL 노드가 자체 값
  블록을 사용) 안내를 함께 표시하며, Full Load는 여전히 소스 id를 그대로 유지합니다. 이는 AUTO_INCREMENT의
  가장 충실한 이식이며 데이터 경로를 그대로 보존합니다(`BY DEFAULT`라 로더가 소스의 id를 삽입 가능). 타일은
  적용 가능한 경우(단일 컬럼 AUTO_INCREMENT 키)에만 노출되고, 선택은 복합키 선택과 동일한 편집 DDL 필드에
  저장되어 별도 상태 없이 재개(resume) 안전합니다.
- UUID는 피커 타일로 **제공하지 않습니다**: UUID 전략은 키 컬럼을 `uuid`로 재타입하는데, 이 툴의 Full
  Load는 소스의 정수 id로 그 컬럼을 채울 수 없어(int→uuid 삽입 실패) 여기서 노출하면 데이터 마이그레이션을
  깨진 로드로 유도하게 됩니다. 스키마 전용/그린필드 용도로 수동 DDL 편집을 통해서는 여전히 사용할 수 있습니다.

## v0.1.264

### 변경

- **Validation "Validating" 카드에서 "Migration type" 행을 더 이상 표시하지 않습니다.** 검증은 소스와
  타깃을 비교하는 순수 동작이며 — 엔진(`validator.validate`)은 마이그레이션 타입을 인자로 받지 않고, 데이터가
  어떤 경로(Full Load / CDC)로 들어왔든 동일하게 동작합니다 — 타입이 이 화면의 동작을 바꾼 적이 없습니다.
  게다가 세션은 마지막에 선택한 타입만 기록하므로, Full Load → CDC only 순서로 진행한 경우 "CDC only"만
  표시되어 실제로 무엇이 마이그레이션되었는지 잘못 전달했습니다. 마이그레이션 타입은 이미 Data Migration
  단계와 상단 배너에서 전달되므로 여기서는 제거했습니다. (cut-over 런북과 드리프트 판정은 CDC 사용 여부로
  계속 분기하며, 그 로직은 변경되지 않았습니다.)

## v0.1.263

### 변경

- **Validation 결과 화면의 섹션 사이에 작게 표시되던, 불필요한 문구 두 가지를 제거했습니다.** (1) "For a
  definitive zero-loss verdict, quiesce the source first" 경고를 격차 복구 카드에서 제거했습니다 —
  스냅샷 이후 소스가 변경되었는지, 그리고 소스 쓰기 중단 / CDC 드레인 후 재검증하라는 안내는 전용 "Source
  changes since the comparison" 섹션이 이미 다루고 있어, 복구 카드에도 넣는 것은 섹션 간 중복이었습니다.
  (2) 옵션 블록 아래의 "Changing options applies on the next run — use Re-run (top right) to apply
  them." 문구를 제거했습니다 — 옵션 블록은 명백히 실행 전 설정 영역이고 Re-run 버튼은 우측 상단에 항상
  보입니다. (3) 검증 결과 아래의 "Completed in Xs" 실행 시간 문구를 제거했습니다. 실행 중일 때 표시되는
  회색의 "Options apply to the next run." 안내는 유지됩니다 — 실행 중 토글이 비활성인 이유를 설명하기
  때문입니다.

## v0.1.262

### 수정

- **Validation 표별 결과 표의 Result 열이 항상 대시(—)로 표시되던 문제를 고쳐, 이제 각 행에 match /
  mismatch / ERROR 뱃지가 나타납니다.** Result 열은 실패 행을 위로 올리기 위해 정수 키(`result_sort`)로
  정렬하는데, 색상 뱃지 슬롯이 그 열의 필드 값 — 즉 정수 — 을 `{text, color}` 뱃지 페이로드인 것처럼
  읽고 있었습니다. 정수에는 `.text`가 없으므로 모든 행이 "—" 자리표시자로 흘러버렸습니다. 이제 Result에는
  행에서 직접 뱃지 페이로드를 읽는 전용 셀 슬롯이 생겼고, 열은 계속 `result_sort`로 정렬합니다(실패·오류
  행이 여전히 맨 위로 정렬됨). 행 수(row-count)와 체크섬 열은 변경되지 않았습니다.

## v0.1.261

### 변경

- **Cut-over readiness 카드가 같은 설명을 세 번 반복하지 않습니다.** 격차가 완전히 설명된 경우, 카드
  상단 리드인이 이미 "아래 Heads-up 항목은 모두 마이그레이션이 보고한 드롭 행"이라고 밝히는데,
  "Data identical"과 "No mismatched records" 체크가 각각 "…is exactly the N rows dropped during
  the migration — already reported, not new data loss" 꼬리를 다시 붙였습니다. 이제 리드인이 커버할
  때(완전 설명)는 체크별 꼬리를 생략하고 각 체크에 숫자 사실만 남깁니다. 부분 설명 런은 리드인이
  없으므로 체크가 꼬리를 유지해 원인을 직접 담습니다. 섹션 간 반복(판정, 테이블별 등)은 그대로 —
  그 중복은 각 섹션의 독립 판독성을 위한 것입니다.

## v0.1.260

### 변경

- **"소스를 먼저 정지하라" 경고가 영구 격차에서 clean match를 약속하지 않습니다.** 이 경고(라이브
  소스 드리프트 시 표시)는 두 복구 분기에 공통으로 걸리지만, 마무리 문구 — "re-validate — a clean
  match then truly means no data was lost" — 는 설명 안 된, 적재 가능한 격차에서만 참입니다. 완전히
  설명된 격차에서는 그 행들이 영구적 Aurora DSQL 한도를 초과해 무엇을 하든 계속 빠지므로, 얼리고
  재검증해도 clean match에 도달할 수 없습니다 — 이 약속은 같은 카드의 "이 행들은 그대로 저장 불가 —
  값을 줄이거나 격차 인정"과 모순됐습니다. 이제 마무리 문구가 분기별로 나뉩니다: 완전 설명 →
  "재검증해 다른 드리프트 행이 없는지 확인 — 설명된 격차는 값을 줄이거나 인정할 때까지 남음";
  미설명 → 기존 clean-match 문구(그쪽에선 올바른 목표). 드리프트 게이트 자체는 그대로입니다.

## v0.1.259

### 변경

- **복구 섹션의 제목과 아이콘이 이제 acceptable 격차의 내용과 일치합니다.** v0.1.258이 섹션 본문을
  격차의 완전 설명 여부로 분기했지만, 제목은 렌치 아이콘의 "How to recover"로 남아 있었습니다.
  완전히 설명된 격차에서는 그 행들을 아예 저장할 수 없어 인정이 정당한 최종 선택인데, "recover"·렌치가
  결정을 수리처럼 보이게 해 판정 배너 및 섹션 본문("shrink the value or accept the gap")과
  충돌했습니다. 이제 완전 설명 케이스는 Cut over 단계와 동일한 제목·아이콘 "Acknowledge the known
  gap" / fact_check를 사용해 두 화면이 같은 어휘로 말합니다. 진짜 설명 안 된(적재 가능) 격차는, 한
  테이블은 설명되고 다른 테이블은 실제 손실인 mixed 케이스를 포함해, "How to recover"와 렌치를
  유지합니다.

## v0.1.258

### 수정

- **"How to recover" 섹션이 acceptable(완전히 설명된) 격차를 잘못된 해법으로 유도했습니다.** 모든
  누락 행이 마이그레이션이 이미 보고한 드롭 행 — 영구적 Aurora DSQL 한도(예: ~1 MiB 값 한도) 초과 —
  일 때 Full Load를 다시 돌려도 또 격리되는데, recovery 섹션은 "Re-run Full Load + CDC to backfill
  the gap. Full Load는 누락 행만 채운다" + Stop CDC → reload → 재개 런북을 렌더했습니다. 이 행들에
  대해선 사실이 아니고 바로 위 판정 배너와도 모순됐습니다. 이제 섹션이 격차가 완전히 설명됐는지에
  따라 분기합니다: 영구 격리 격차에는 "이 행들은 그대로 저장할 수 없다"고 알리고 두 가지 실제 경로 —
  소스 값을 한도 아래로 줄인 뒤(예: 큰 객체를 Amazon S3로 이전) reload, 또는 격차 인정 후 진행 — 를
  제시하며 reload 런북은 생략합니다. 진짜 설명 안 된(적재 가능) 격차는, 한 테이블은 설명되고 다른
  테이블은 실제 손실인 mixed 케이스를 포함해, 기존 reload 런북을 그대로 받습니다.
- **판정 배너 본문도 "reload로 완전 일치"라는 함의를 담고 있었습니다.** 이제 "reload만으로는 안 됨 —
  DSQL이 원래 값을 여전히 저장할 수 없기 때문"을 앞세운 뒤 소스 값 축소 또는 격차 인정을 안내해,
  recovery 섹션 및 Cut over 단계와 정합합니다.

## v0.1.257

### 변경

- **Validation 복구 섹션의 "소스를 먼저 정지하라" 안내가 실제 드리프트가 있을 때만 표시됩니다.**
  "How to recover"는 no-go 섹션으로, 남은 문제는 설명되지 않은 실제 불일치이고 해법은 순서화된
  Full Load 재적재 단계입니다. 소스를 멈추라는 조언은 라이브 드리프트로 인해 불일치 일부가 in-flight일
  수 있을 때(재적재가 움직이는 대상을 쫓을 수 있을 때)만 이 화면에 적합합니다. 이 notice는 드리프트가
  없어도 `info`로 무조건 렌더되어, 구체적 격차를 고치는 화면에 일반적인 컷오버 곁다리를 붙였습니다.
  그 폴백을 제거합니다. 드리프트 없는 경우의 정지 안내는 소스 변경 섹션과 Cut over 단계가 이미
  다루므로, 이는 조언이 아니라 중복을 없애는 것입니다.

## v0.1.256

### 변경

- **Validation 판정이 더 이상 acceptable 격차를 "blocked"라고 부르지 않습니다.** 모든 차이가
  마이그레이션이 이미 보고한 드롭 행과 정확히 일치할 때 툴은 이 상태를 *acceptable*(격차 인정 후
  cut-over 진행 가능)로 분류하는데, 노란 판정 헤더는 "Cut-over blocked only by rows dropped
  during the migration"으로 표시됐습니다. "blocked"는 빨강급 "완전 정지" 단어라 툴 자신의 게이트와
  모순되고 실제 빨강 "Not ready" 판정보다 더 심각하게 읽혔으며, 같은 상태를 "Every difference is
  explained"로 부르는 Cut over 단계와도 어긋났습니다. 이제 헤더가 결정을 명시합니다 — "Every
  difference is explained — accept the gap or fix the source and reload" — Cut over 단계와
  맞춰 두 화면이 같은 상황으로 읽힙니다. 초록 "Ready for cut-over"와 빨강 "Not ready for cut-over"
  헤더는 그대로입니다.
- **Cut-over readiness 패널이 판정과 연결하는 리드인 한 줄로 시작합니다.** v0.1.255부터 이 패널이
  맨 아래(증거 뒤)에 렌더되어 "Heads-up" 행이 새로운 약한 신호처럼 읽힐 수 있었습니다. 모든 차이가
  알려진 드롭 행일 때, 이제 패널이 "Same conclusion as the verdict above — nothing unexplained.
  Each 'Heads-up' item below is the same rows the migration already reported dropping, not a
  new problem."로 시작합니다. (설명 안 된 차이가 없을 때만 표시)

## v0.1.255

### 변경

- **Validation 섹션 순서가 요약이 아니라 근거를 먼저 보여주도록 바뀌었습니다.** no-go일 때
  "How to recover"와 "Cut-over readiness" 체크리스트가 그 판정의 근거인 비교 결과보다 *위*에 떠서,
  해법과 요약이 "왜"보다 먼저 나왔습니다. 판정(상단 배너)과 그 복구 안내는 헤드라인 답으로 함께
  유지하되, 근거에서 요약된 readiness 체크리스트는 이제 그 뒤로 이동합니다: 판정 → 복구 방법 →
  주의가 필요한 테이블 → 테이블별 결과 → orphan 레코드 → 소스 변경 → **cut-over readiness** →
  내보내기. 위에서 아래로 읽으면 "cut over 가능한가?", "무엇을 해야 하나?", "왜?", 그리고 마지막
  집계 순서가 됩니다.

## v0.1.254

### 수정

- **Full Load 후 Validation/Cut over 단계에서 migration-type 배너가 "CDC only"로 표시됐습니다.**
  배너가 "one journey" 헤더를 따라 모든 단계에 표시됐지만, 세션의 migration type은 하나뿐입니다 —
  그래서 안내된 경로(Full load only 실행 후 "CDC only"로 전환해 적재된 대상에 스트리밍)를 따르면
  이후 단계에서 "Migration type: CDC only" + "no Full Load in this session" 설명이 떠, 방금 한 일과
  모순되는데도 그 화면에서는 바로잡을 방법이 없었습니다. 이제 배너는 선택기가 있는 Data Migration
  단계에서만 표시되며, 그곳에서는 라벨이 항상 현재 상태와 일치합니다(Full Load 중에는 Full load
  only, 전환 후에는 CDC only). 단계별 진행 스테퍼는 모든 단계에서 계속 연속성을 제공합니다.

## v0.1.253

### 수정

- **CDC 삭제 중 seeder ENI 대기 구간의 로그가 여전히 약 18분간 비어 있었습니다.** v0.1.251에서
  보고 기능을 넣었지만 인터페이스 개수가 *변할 때만* 기록했기 때문에, 실제 관측된 삭제에서는
  "MskCluster DELETE_COMPLETE"(02:46) → 아무것도 없음 → "Seeder network interfaces
  released."(03:05) 순으로 나타났습니다. 사용자는 상황을 끝난 뒤에야 알게 되어, 이 기능이 없애려던
  "멈춘 것처럼 보이는" 증상이 그대로 남았습니다. 이제 개수가 그대로여도 약 2분마다 다시 보고하며
  경과 시간을 함께 표시합니다("Waiting for AWS to reclaim 2 seeder network interfaces —
  6 min so far"). 그래서 회수가 오래 걸려도 진행 중임이 드러납니다. 그 간격 안의 빠른 폴링은
  여전히 한 줄만 남기므로 스택 이벤트가 묻히지 않습니다.

## v0.1.252

### 수정

- **CDC 인프라를 삭제해도 파이프라인이 계속 스트리밍 중인 것처럼 보였습니다.** "Delete CDC
  infrastructure"를 누르면 삭제가 시작되지만 CloudFormation이 커넥터를 즉시 제거하지는 않으므로,
  약 20분의 삭제 동안 탐색은 두 커넥터를 계속 RUNNING으로 보고했습니다. 그래서 카드 본문은
  "Deleting infrastructure"인데 그 옆에 초록색 **"Streaming"** 뱃지가 붙어 있었고, Live status
  패널과 그 안의 dead-letter queue, 테이블별 마이그레이션 상태 표까지 모두 화면에 남아 해체 중인
  파이프라인의 복제 수치를 보여줬습니다. 이제 사용자가 요청한 제거 작업이, 앞으로 1~2분만 참인
  커넥터 상태보다 우선합니다: 뱃지는 "Deleting…"(MSK를 남기는 Stop CDC는 "Stopping…")으로 바뀌고,
  세 모니터링 화면은 제거가 끝날 때까지 숨겨집니다. 세 화면은 하나의 표시 조건을 공유해 서로
  어긋날 수 없으며, Start CDC 진행 중에는 그대로 표시됩니다 — 그 구간이 가장 필요한 시점입니다.

## v0.1.251

### 추가

- **CDC 인프라 삭제 시 seeder 네트워크 인터페이스 회수 상황을 deploy log에 표시합니다.** 삭제에서
  가장 오래 걸리는 구간은 MSK 클러스터가 사라지기 전에 AWS가 VPC 내 offset-seeder Lambda의 ENI를
  해제하는 시간(약 15-20분)인데, 이 동안 CloudFormation은 아무 이벤트도 내지 않아 로그가 멈춘 것처럼
  보였습니다. 이제 삭제 대기 중 그 ENI를 읽기 전용으로 폴링하며 변경 시에만 로깅합니다 — 남아 있는
  동안 "Waiting for AWS to reclaim N seeder network interface(s)…", 모두 해제되면
  "Seeder network interfaces released." — 그래서 조용한 구간에도 무엇을 기다리는지 보입니다. 이를
  위해 앱 스택의 CDC deploy role에 `ec2:DescribeNetworkInterfaces`(읽기 전용)를 추가했으며, CDC
  인프라 재배포는 필요 없습니다.

## v0.1.250

### 수정

- **CDC 인프라 삭제 시 계속 초과하는 정확한 ETA를 표시했습니다.** 단계 진행 카드가 "est. ~5 min
  remaining"으로 표시했지만, 삭제는 MSK 클러스터가 사라지기 전에 AWS가 VPC 내 seeder Lambda의
  ENI를 회수하는 데 걸리는 시간에 좌우됩니다 — 예측 불가능하며 실측상 추정치를 크게 초과합니다 —
  그래서 4배 짧은 카운트다운이 멈춘 UI처럼 보였습니다. 이제 삭제는 단계별 ETA 힌트 없이 정직한 상한
  ("can take up to ~20 min")을 표시합니다. 타이밍이 안정적인 다른 작업은 카운트다운을 유지합니다.

## v0.1.249

### 변경

- **테이블별 Consistency 컬럼: 이를 채우는 Refresh 버튼과 연결했습니다.** Consistency 판정은
  source/target 행 수와 high-water PK로 계산되며, 이 값은 오직 명시적 "Refresh source/target
  counts" 액션(의도적으로 자동 폴하지 않는, 소스를 스캔하는 COUNT(*))에서만 옵니다. 버튼을 누르기
  전까지 각 행의 Consistency는 "refresh to check"로 표시되는데, 이는 사용자가 스스로 연결해야 하는
  버튼을 가리켰습니다. 이제 표 위 info 안내가 첫 조회 전에는 그 연결을 명시하고("Consistency
  컬럼은 'Refresh source/target counts'를 누를 때까지 'refresh to check'로 표시됩니다") 조회 후에는
  그 안내를 뺍니다. 컬럼과 버튼을 유지할 가치가 있는지 검토했습니다: 이 컬럼은 Validation의 정밀
  검증과는 구별되는 실시간 컷오버 신호이고, 그것을 채우는 것이 이 버튼이므로 — 둘은 하나의 기능이라
  둘 다 유지하되, 그 관계를 제거하는 대신 명시적으로 드러냈습니다.

## v0.1.248

### 수정

- **CDC 단계 시각 요소: "Live status" 섹션과 펼침 패널들에 테두리가 없었습니다.** CDC 시작 전
  "Live status"는 빈 차트와 "커넥터가 감지되면 표시됩니다"라는 맨 회색 문구 위에 테두리 없는
  제목으로 렌더되어, 주변의 테두리 카드들과 어울리지 않는 빈 공간이었습니다. 이제 CDC가 시작될
  때까지 섹션 전체를 숨기며(테이블별 표와 동일), 표시된 뒤 아직 준비 중인 상태의 안내는 제대로 된
  테두리 info notice로 나옵니다. 또한 펼침 패널들(Connector configuration, cdc-stack 파라미터
  파일, Delete CDC infrastructure, Infrastructure inputs, 배포 로그 등)에 테두리가 없어 카드
  섹션 옆에서 스타일 없는 제목처럼 보였는데, 이제 design system의 단일 `EXPANSION_PANEL_CLASSES`
  테두리 토큰을 공유합니다.

## v0.1.247

### 수정

- **CDC 인프라 생성 중에도 migration type을 전환할 수 있었습니다.** 생성 작업은 커넥터를 만들지
  않고 아무것도 스트리밍하지 않는다는 이유로 제외되어 있었지만, 그것이 곧 "선택이 자유롭다"는
  뜻은 아닙니다: 이는 과금되는 Amazon MSK 클러스터를 프로비저닝하는 약 15-20분짜리 작업이며,
  진행 상황 화면과 "Delete CDC infrastructure" 제어가 모두 CDC 하위 단계에 있습니다 — "Full load
  only"로 전환하면 그 하위 단계가 아예 사라져, 계정에서 클러스터가 계속 생성되는데도 진행 상황도
  완료 신호도 삭제 수단도 화면에 없게 됩니다. 툴 내부도 일관되지 않았습니다: oversized-LOB 제외는
  이미 인프라 생성 중에 잠깁니다. 이제 그 작업이 실행되는 동안 타입이 잠기며 비용과 제어 위치를
  함께 알리고, 작업이 끝나면 다시 열립니다(유휴 인프라는 여전히 사용자가 감수하는 trade-off입니다).
- **CDC 단계의 "Per-table migration status" 표가 CDC 시작 전에 나타났습니다.** CDC 하위 단계가
  표시되는 즉시 — 인프라 생성 내내 포함 — 함께 나타났는데, 그 시점에는 커넥터가 없어 모든 CDC
  열(Stream lag, Quarantined, Inserts/Updates/Deletes, Consistency)이 비어 있으므로 "CDC가
  동작 중인데 아무것도 복제하지 않는다"로 읽혔습니다. 이제 CDC가 실제로 시작된 뒤에 나타나며(위쪽
  라이브 상태 패널과 동일한 기준), 커넥터가 약 10-20분의 준비를 마친 뒤가 아니라 Start CDC를 누른
  시점부터 표시됩니다. 정보 손실은 없습니다: Full Load의 자체 테이블별 표는 Full Load 단계에
  그대로 있습니다.

## v0.1.246

### 수정

- **"Accept quarantined rows & continue" 클릭 후에도 빨간 "Migration failed" 배너가 남았습니다.**
  격리 행 수락은 사용자가 바로 그 오류를 해결하는 행위입니다 — Full Load가 DONE이 되고 해당 단계는
  "Full Load complete — with an accepted gap"을 표시합니다 — 그런데 원본
  `FullLoadIncompleteError`가 그 위에 그대로 붙어 있었습니다. 한 화면이 세 가지 판정(실패 /
  격차를 수락한 완료 / DONE)을 동시에 보여주고, 사용자가 이미 처리한 일을 다시 문제로 표시했으며,
  방금 따른 "'Accept quarantined rows & continue'를 선택하세요"라는 지시까지 포함하고 있었습니다.
  이제 격차를 수락하면 배너가 사라지며, 마이그레이션 타입을 전환해도 계속 숨겨집니다(해결된 오류는
  이전 타입의 참고 정보도 아닙니다). 정보 손실은 없습니다: 수락 안내가 이미 삭제된 행 수, 해당
  테이블, Validation이 여전히 격차를 보고한다는 사실을 담고 있고, 오류 로그에는 삭제된 모든 행이
  기본 키로 남아 있습니다. 수락 전에는 배너가 그대로입니다 — 그때는 실제 실패이므로 분명히
  표시해야 합니다.

## v0.1.245

### 추가

- **Full Load 완료 후 "CDC를 이어서?" 안내에 이동 링크를 추가했습니다.** 안내는 "위의 migration
  type을 변경하세요"라고 알렸지만, Full Load가 끝난 시점에 그 선택기는 긴 페이지의 맨 위에 있어
  대개 화면 밖입니다 — 안내가 요구하는 유일한 행동을 사용자가 직접 찾아가야 했습니다. 이제
  "Change migration type" 링크가 선택기로 바로 스크롤하고 잠시 테두리를 표시하므로, 도착했을 때
  어떤 컨트롤인지 분명합니다. 문구도 방향을 알려주는 대신 링크를 가리키도록 바꿨습니다. 순수하게
  이동만 합니다: 타입은 여전히 타일을 직접 클릭해서 변경합니다.

## v0.1.244

### 수정

- **"Generate DDL for selected"가 낡은 스냅샷으로 타깃 존재 여부를 판정했습니다.** 각 diff의
  "'x' already exists on the target — SKIP 또는 REPLACE(파괴적)를 선택하세요" 경고가 캐시된 타깃
  인벤토리에서 답을 얻었는데, 이 캐시는 SQL을 발행하지 않으며 Evaluation의 브라우즈나 수동
  "Refresh target" 버튼으로만 채워집니다. 그래서 타깃을 모두 비운 뒤에도 이미 사라진 객체에 대해
  경고가 나타나 사용자를 아무 이유 없이 파괴적 선택으로 몰았습니다. 반대 경우가 더 나빴습니다 —
  스냅샷 이후 생성된 객체에는 경고가 전혀 없어 예상치 못한 SKIP이 발생했습니다. 이제 Generate가
  타깃 카탈로그를 먼저 다시 읽습니다 — 읽기 전용, UI 스레드 외부, 조용히(토스트나 이중 렌더 없이)
  — 따라서 사용자가 갱신 단계를 기억할 필요 없이 모든 판정이 실제 타깃을 반영합니다. 재조회가
  실패해도 생성은 막지 않습니다: DDL diff는 그대로 생성되며, 실제 적용 경로는 라이브 브라우즈로
  존재 여부를 독립적으로 다시 확인하므로 낡은 판정이 실제 DDL을 잘못 처리한 적은 없습니다.

## v0.1.243

### 수정

- **CDC 단계의 테이블별 "Quarantined" 열이 여전히 Full Load 격리 행을 집계했습니다.**
  v0.1.241이 dead-letter 카드를, v0.1.242가 Full Load 로그를 필터했지만 이 열이 누락되어 있었고,
  그 결과 한 화면이 같은 세션에 대해 모순된 두 숫자를 보여줬습니다: 카드는 "0 quarantined"인데 바로
  위 열은 3이었습니다. 이제 카드와 같은 필터를 공유하므로 두 값이 항상 일치합니다. Full Load
  활동 로그의 테이블별 실패 원인도 함께 필터했습니다 — 그대로 두면 dead-letter 행의 원인이
  FULL_LOAD 로그 줄에서 특정 테이블의 원인으로 기록될 수 있었습니다. 공유 오류 로그를 직접 읽는
  나머지 지점도 모두 점검했습니다: 필터되지 않은 두 곳은 필터 자체에 바로 공급되는 읽기이고,
  격리 카운터는 Full Load 기록자만 생성하는 메시지 접두사를 사용하므로 이미 안전했습니다.

## v0.1.242

### 수정

- **Full Load 오류 로그가 CDC dead-letter 행을 Full Load 실패로 집계했습니다.** v0.1.241의
  거울상으로, 방향만 반대입니다: Full Load가 실행된 세션에서는 CDC가 그 job id 아래에 기록하므로,
  필터 없이 읽으면 Full Load 격리 3건과 dead-letter 2건이 합쳐져 "Download Full Load error log
  (5 errors)"가 되고 파일에 CDC 행이 섞였습니다. 컷오버 시점에는 실제로 3행을 잃었는데 "Full
  Load가 5행을 잃었다"로 읽힙니다. 테이블별 실패 원인에도 같은 결함이 있었습니다 — 테이블별로
  마지막 메시지만 보관하므로, dead-letter 행이 Full Load가 정상 적재한 테이블의 "원인"을 제공할 수
  있었습니다. 이제 Full Load 표시(건수, 테이블별 행과 원인, 격리 목록, 다운로드의 라벨 *및* 파일
  내용)가 자신의 레코드만 보고하므로 두 화면이 오류 로그를 정확히 분할합니다: Full Load + CDC가
  전체와 일치하며, 누락도 중복 집계도 없습니다.

## v0.1.241

### 수정

- **CDC dead-letter queue 카드가 Full Load 격리 행을 DLQ 레코드로 집계했습니다.** DLQ 패널의
  오류 로그 키는 Full Load가 실행된 세션에서는 그 job id이므로 두 출처가 하나의 키를 공유했고,
  배치 로더가 격리한 행이 "Dead-letter queue (poison records)"에 나타났습니다 — 스트림에 들어간
  적도 없고 커넥터가 존재하기 몇 시간 전에 격리된 행에 대해 "DLQ로 격리했고 파이프라인은 계속
  동작한다"고 설명하면서요. Full Load에는 DLQ가 없습니다. 특히 해로운 경우는 방금 대용량 LOB
  컬럼을 제외한 사용자입니다: 0이 아닌 격리 건수를 보고 제외가 실패했다고 판단하지만, CDC 격리가
  0인 것이 바로 제외가 작동했다는 증거입니다. 이제 모든 DLQ 표시 — 건수 뱃지, 테이블별 칩, 레코드
  표, 다운로드의 라벨 *및* 파일 내용 — 이 CDC 출처 레코드만 보고하며, 단일 필터를 거치므로 건수와
  그 아래 행이 어긋날 수 없습니다. Full Load 격리 행을 숨기지는 않습니다: 대상에 도달하지 못한
  행은 컷오버 판단에 여전히 중요하므로, 패널이 Full Load 섹션을 가리키는 중립적인 한 줄로
  상호 참조합니다.

## v0.1.240

### 수정

- **Stop CDC 또는 인프라 삭제 후에도 Data Migration 뱃지가 "CDC: IN_PROGRESS"에 머물렀습니다.**
  커넥터가 감지되면 CDC 워크플로 단계를 NOT_STARTED → IN_PROGRESS로 승격했지만 되돌리는 경로가
  없었기 때문에, 커넥터가 사라진 뒤에도 뱃지는 CDC가 실행 중이라고 표시했습니다 — 워크플로는
  영속되므로 세션을 복원할 때마다 그 낡은 값이 다시 나타났습니다. 이제 단계 상태가 커넥터의 실제
  존재 여부를 양방향으로 따라갑니다: 제거 시 NOT_STARTED로 내려가며, 이것이 정확한 정지 상태입니다
  (스트리밍 중인 것이 없고 Start CDC가 다시 제공됩니다). CDC에는 여전히 종료 상태 DONE이 없습니다 —
  명시적인 Stop/Delete로만 끝나는 연속 복제이기 때문입니다. 다른 경로가 기록한 FAILED는 일상적인
  탐색 과정에서 덮어쓰지 않고 그대로 둡니다.

## v0.1.239

### 수정

- **CDC 인프라 삭제가 약 24분 걸렸고, 그 대부분은 MSK 클러스터를 삭제하지 *않는* 데 쓰였습니다.**
  두 IAM 역할이 클러스터 수준 MSK 권한의 범위를 `Fn::GetAtt: [MskCluster, Arn]`로 지정했습니다.
  CloudFormation은 이를 의존성으로 읽어 역순으로 삭제하므로, 클러스터는 자신을 참조하는 모든
  역할을 기다려야 했습니다 — offset-seeder의 역할도 포함되는데, 이 seeder는 VPC 내 Lambda라
  AWS가 ENI를 회수하는 데 약 15-20분이 걸립니다. 실측 결과 클러스터 자체 삭제(93초)가 시작되기도
  전에 seeder에서 18분 30초를 대기했고, 그동안 UI는 계속 "Deleting infrastructure"를 표시했습니다.
  삭제 시점에 그 정책들은 전혀 필요하지 않습니다 — 커넥터는 이미 사라졌고 IAM은 호출 시점에만
  평가됩니다 — 따라서 이제 역할이 클러스터 ARN을 이름으로 구성합니다(`Fn::Sub`, AWS가 붙이는 UUID
  접미사는 와일드카드 처리). 권한은 동일하지만 클러스터와 seeder가 병렬로 삭제됩니다. 생성 순서는
  그대로입니다 — 커넥터는 여전히 클러스터에 `DependsOn` 합니다.
- **삭제가 끝나는 순간 CDC 카드가 곧바로 배포 폼을 다시 내밀었습니다.** 과금되는 MSK 클러스터가
  제거되기를 20분 기다린 사용자가 원하는 답은 "제거되었습니다"이며, 방금 없앤 것을 다시 만들려는
  듯한 20줄짜리 BYO-VPC 폼이 아닙니다. 이제 카드가 삭제 완료(및 과금 중단, 마이그레이션 데이터는
  영향 없음)를 먼저 알리고, 재구축은 비용을 명시한 명시적 선택(약 15-20분, 과금)으로 제공합니다.
  최초 배포는 게이트하지 않으며(그 경우 폼이 곧 다음 단계입니다), 두 번째 삭제 때는 이전 답을
  재사용하지 않고 다시 묻습니다.

## v0.1.238

### 수정

- **oversized-LOB 제외 체크박스가 이미 확정된 뒤에도 클릭 가능한 상태로 남아 있었습니다.**
  잠금이 아예 없었습니다 — 체크가 먹고 상태도 실제로 바뀌지만, `column.exclude.list`는 인프라
  생성 시 cdc-stack의 `ColumnExcludeList` 파라미터로 구워지고 Start CDC 때 소스 커넥터로
  전달되므로, 그 이후의 변경은 조용히 버려지면서도 체크박스는 반영된 것처럼 보였습니다. 이제
  체크박스를 실제로 비활성화합니다 — 회색 처리와 클릭 차단을 함께 하므로 겉모습과 동작이
  일치합니다. 일시적인 두 경우에는 사용자가 아직 선택 중일 수 있으므로 이유와 해결 방법을 함께
  표시합니다: 인프라 생성 중에는 스택과 함께 제출됨, CDC가 시작되면 커넥터로 전달됨(변경하려면
  Stop CDC). 인프라가 배포된 상태에서는 문구 없이 잠깁니다 — CDC 진행의 정상 상태이고, 회색으로
  비활성화된 체크박스만으로도 선택이 닫혔음이 전달되기 때문입니다.
- **앱 재시작 후 CDC 파이프라인 카드가 비어 보이고 새 배포 폼을 제시했습니다.** 카드가
  "아직 조회하지 않음"과 "스택이 없음"을 같은 상태로 취급했습니다. 실제 CDC 상태를 읽는 읽기 전용
  AWS 프로브는 target 리전이 필요하고 없으면 조용히 반환하며, 복원된 세션은 재확인 전까지 이전
  연결을 신뢰하지 않습니다 — 그래서 실제 파이프라인이 스트리밍 중인데도 상태가 미지가 되고,
  카드는 중복 MSK 클러스터(과금)를 만들도록 유도했습니다. 이제 두 상태를 구분해, 상태가 정말
  확인되지 않은 경우에는 그 사실과 "실행 중인 파이프라인은 영향 없음"을 밝히고 복구 방법(target
  연결 재확인)을 안내합니다.

## v0.1.237

### 수정

- **CDC 커넥터가 생성되는 중에도 마이그레이션 타입을 전환할 수 있었습니다.** 전환하면 잠시 뒤
  커넥터가 나타나며 곧바로 잠겼습니다. 기존 잠금 조건 두 개가 모두 커넥터 생성 중을 놓칩니다 —
  커넥터가 아직 만들어지지 않아 발견된-커넥터 검사가 비어 있고 스택 단계도 아직 `running`이
  아니며, CDC only 계획에서는 `full_load` 스텝도 `IN_PROGRESS`가 아닙니다. 시작 지점과 테이블
  집합은 Start CDC를 누른 순간 확정되므로, 이제 그 시점에 선택이 잠깁니다 — 테이블 선택기가
  이미 사용하던 `cdc_streaming_started` 신호를 그대로 씁니다. 인프라 생성 중에는 의도적으로
  잠기지 않습니다: `create_stack`은 MSK·네트워킹·플러그인만 만들고 커넥터를 만들지 않으므로,
  15~20분 동안 아무것도 확정되지 않고 스트리밍도 없어 계획을 바꿀 수 있어야 합니다. 함께 고친
  사항: 잠금 설명이 job manager 없이 따로 재계산되어, 새 조건으로 잠길 때 타일은 비활성인데
  이유가 표시되지 않았습니다. 이제 비활성 상태와 설명이 한 번의 계산에서 나와 서로 어긋날 수
  없습니다.

## v0.1.236

### 수정

- **Start / Re-run Full Load 버튼이 두 번 눌러야 반응하는 것처럼 보였습니다.** CDC를 포함하는
  계획에서는 Data Migration 화면 렌더 약 0.05초 후 계정 전체 CDC 탐색이 실행되어 워커 스레드에서
  AWS를 조회하고, 끝나면 화면 전체를 무조건 다시 그렸습니다. 이때 모든 위젯이 재생성되므로,
  렌더와 재렌더 사이에 누른 클릭은 이미 사라진 요소로 전달되어 조용히 유실됐습니다. 이제 탐색
  결과가 실제로 바뀐 경우에만 다시 그립니다 — 재방문 시에는 보통 같은 스택과 커넥터를 찾으므로
  재렌더가 아무 의미가 없었습니다. 실제로 바뀐 경우에는 여전히 다시 그리므로 중복 MSK 방지
  안내는 제때 나타납니다. Full load only는 원래 해당되지 않았습니다(탐색이 실행되지 않음).
- **복원된 CDC only 세션에서 CDC를 실행한 적 없는데 "CDC: DONE"으로 표시됐습니다.** 배지의
  상태값은 모든 마이그레이션 타입이 공유하는 단일 `full_load` 워크플로 스텝에서 왔고, 워크플로는
  통째로 저장·복원되므로, 이전에 Full Load를 완료한 세션이 "CDC" 라벨에 그 Full Load의 DONE을
  달고 돌아왔습니다. 한 단계의 이름에 다른 단계의 값을 붙이는 것은 v0.1.231에서 라벨로 대체하려
  했던 모호한 "DONE"보다 더 나쁩니다. 이제 CDC only는 별도로 관리되는 `cdc` 스텝을 읽어
  NOT_STARTED와 IN_PROGRESS 사이를 오갑니다 — 연속 복제는 완료 개념이 없고 명시적 Stop/Delete로만
  끝나므로 이것이 CDC의 실제 동작입니다. 표시만 바뀌며 `full_load` 스텝은 여전히 Validation
  게이트입니다.
- **CDC 단계에 CDC 인프라 카드가 두 번 표시됐습니다.** v0.1.235에서 그곳에 준비 섹션 호출을
  추가했지만, 해당 단계의 라이프사이클 카드가 스택이 없을 때 이미 같은 BYO-VPC 배포 폼(또는
  adopt 선택)을 렌더하므로 동일한 폼이 두 번 나왔습니다. 준비 섹션은 *추가* 진입점이며 —
  15~20분 걸리는 MSK 생성을 Full Load와 겹치게 하려고 Prerequisites에 제공됩니다 — 겹칠 Full
  Load가 없는 CDC only에서는 계속 억제됩니다.

## v0.1.235

### 변경

- **CDC only에서는 CDC 인프라 카드가 Prerequisites 대신 CDC 단계에 표시됩니다.**
  Prerequisites에 둔 이유는 15~20분 걸리는 MSK 생성을 Full Load와 겹치게 하기 위함인데,
  Full Load가 없는 CDC only에는 해당하지 않습니다. 그대로 두면 하나의 연속된 작업이 두 섹션으로
  쪼개져, 사용자가 Prerequisites에서 인프라를 만든 뒤 Start CDC를 다른 섹션에서 찾아야 했습니다.
  이제 시작 지점 결정보다 앞에 배치됩니다 — 스택 없이는 이후 단계를 진행할 수 없기 때문입니다.
  Full load + CDC는 그대로입니다: Prerequisites 배치와 그 이유인 오버랩을 유지합니다. 카드는
  마이그레이션 타입별로 정확히 한 곳에만 표시되며, 두 곳에 동시 표시되지 않습니다 — 과금이
  발생하는 배포 폼이 두 번 보이면 안 되기 때문입니다.

## v0.1.234

### 수정

- **CDC 인프라를 조작한 직후 CDC 섹션이 접혀 다음 행동이 숨었습니다.** 인프라 카드는
  Prerequisites 하단에 있어 cdc-stack 배포·삭제가 거기서 일어나는데, CDC 섹션은 활성
  서브스텝이 `cdc`일 때만 열리고 이를 옮기는 로직이 없었습니다. 두 경우가 여기 해당했습니다 —
  **CDC only에서 인프라가 준비된 상태**: "CDC infrastructure is ready"는 Prerequisites 안에
  표시되는데 Start CDC는 접힌 CDC 섹션 안에 있었습니다. **삭제를 제출한 직후**: 작업 중인데도
  화면이 Prerequisites로 되돌아갔습니다. 기존에 CDC 실행 중인 경우를 처리하는 고정 로직이
  있었지만 커넥터 존재를 조건으로 해서, 커넥터가 아직 없는 이 두 경우를 놓쳤습니다. 이제 인프라
  생성·삭제가 진행 중일 때, 그리고 CDC only에서 인프라가 준비된 때도 CDC 섹션에 고정합니다.
  Full load + CDC는 준비 상태만으로 전환하지 않습니다 — 완료된 Full Load는 결과를 화면에
  남기고 "Continue to CDC"로 진행하는 설계이므로, 여기서 전환하면 스냅샷의 행 수와 워터마크가
  시야에서 사라집니다.
- **준비 완료 안내가 CDC only 사용자에게 "Full Load 이후" 스트리밍을 시작하라고 했습니다.**
  그 계획에는 Full Load가 없어 충족되지 않은 사전 조건처럼 읽혔습니다. 이제 CDC 단계의
  Start CDC를 가리킵니다.

## v0.1.233

### 추가

- **Full Load 사전 검사가, 소스가 채울 수 없는 target의 NOT NULL 컬럼을 로드 중이 아니라
  로드 전에 잡습니다.** Full Load는 INSERT 컬럼 목록을 소스 테이블에서 만들므로, target에만
  있는 컬럼(예: Schema Conversion에서 target DDL을 편집하며 추가한 컬럼)은 INSERT에 포함되지
  않습니다. 그 컬럼이 nullable이거나 DEFAULT가 있거나 identity면 문제없습니다(라이브 클러스터로
  확인: 로드가 NULL/기본값으로 채웁니다). 하지만 DEFAULT 없는 `NOT NULL` 컬럼이면 치명적입니다 —
  넣을 값이 없어 target에 일부 데이터가 적재된 뒤 not-null 위반으로 실패합니다. 새 검사
  `TARGET_COLUMNS_LOADABLE`(필수)는 target의 값-필수 컬럼에서 소스 컬럼을 뺀 나머지에만
  실패합니다 — 소스에도 있는 컬럼은 INSERT가 채우므로 걸리지 않습니다. target 테이블이
  없거나 읽을 수 없으면 `TARGET_SCHEMA_READY`에 맡기고 통과시켜, 같은 원인을 이중으로 보고하지
  않습니다.

## v0.1.232

### 추가

- **설정한 모델을 계정에서 사용할 수 없으면 AI assist가 Claude Sonnet 4.6으로 대체합니다.**
  Bedrock의 `global.` 추론 프로필이 리전에서 `ACTIVE`라는 것은 그 계정이 호출할 수 있다는
  뜻이 아닙니다. 모델 접근 권한은 계정별로 부여되므로, 새 계정에서는
  `global.anthropic.claude-sonnet-5`가 활성 상태로 보이면서도 model-not-enabled 오류가
  납니다. 이 경우 "Verify AI access"가 막다른 길이 되어 모델 ID를 직접 고쳐 넣는 수밖에
  없었습니다. 이제 사전 검사가 대체 모델로 재시도하고, 실제로 응답한 모델이 무엇인지와 원래
  선택한 모델을 되살리는 방법을 함께 알려줍니다. 의도적으로 좁게 적용합니다 — 재시도는
  model-not-enabled 실패에만 발동합니다. IAM 권한 부족, 스로틀링, 연결 오류는 호출자나
  네트워크의 문제이므로 다른 모델로 재시도해도 지연만 늘고 실제 원인이 묻힙니다. 대체 모델로
  통과한 경우는 초록색 성공이 아니라 경고로 표시합니다 — 정상 통과처럼 보이면 사용자가 고른
  모델이 동작한다고 오해하게 됩니다.

## v0.1.231

### 수정

- **마이그레이션 타입을 전환하면 "Success" 헤더 옆에 빨간 "Migration failed" 배너가 남았습니다.**
  행이 격리된 Full Load 이후 CDC only를 선택하면 판정이 세 개나 동시에 표시됐습니다 — 헤더는
  `Success`, 상태는 `DONE`, 배너는 여전히 `Migration failed`. 사용자는 "성공했는가"에 대한
  답을 얻을 수 없었습니다. 배너가 마지막 오류 메시지만 보고 렌더되었고, 타입을 전환해도 그
  메시지를 지우는 경로가 없었기 때문입니다. 다만 이 메시지는 불필요한 잡음이 아닙니다 —
  target에서 실제로 누락된 행을 알려주며, CDC는 이후 변경만 스트리밍하고 Full Load의 공백을
  메우지 않으므로 CDC를 시작하려는 사람이 반드시 알아야 하는 사실입니다. 그래서 다른
  마이그레이션 타입에서 기록된 오류는 지우지 않고 error에서 warning으로 낮추어, 이전 작업에서
  이어진 상황임을 밝히고 해결 방법(Full Load 재실행)을 함께 안내합니다. 출처를 알 수 없는
  오류(이전 세션에서 복원된 경우)는 조용히 완화하지 않고 error로 유지합니다.

### 변경

- **Data Migration 상태 배지가 어느 단계의 상태인지 함께 표시합니다.** 예를 들어 그냥 `DONE`
  대신 `Full Load: DONE`으로 표시합니다. 모든 마이그레이션 타입이 하나의 내부 단계를 공유하므로,
  Full Load를 끝낸 뒤 CDC only로 전환하면 CDC가 완료된 것처럼 읽혔습니다. Full load + CDC의
  경우 실제 진행에 따라 표시되며, 파이프라인이 실제로 스트리밍할 때만 `CDC`가 됩니다.

## v0.1.230

### 수정

- **v0.1.229를 기존 스택에 적용할 수 없었습니다.** ALB에 이름을 지정하면(Cognito 로그인 수정)
  ALB가 교체되는데, CloudFormation의 교체는 "새로 만들기 → 참조 재지정 → 옛것 삭제" 순서로
  진행됩니다. 타깃 그룹에는 이름이 없어 변경 사항이 없었으므로 **재사용**되었고, 새 리스너가
  옛 ALB에 아직 붙어 있는 그룹을 붙이려 했습니다. ELBv2는 타깃 그룹을 하나의 로드 밸런서에만
  연결할 수 있으므로
  `The following target groups cannot be associated with more than one load balancer`
  (`ServiceLimitExceeded`)로 실패하고 롤백됐습니다 — 신규 배포는 되지만 기존 스택은 모두 옛
  릴리스에 갇히는 상태였습니다. 이제 타깃 그룹에 `${AWS::StackName}-tg` 이름을 지정합니다.
  이 속성도 create-only이므로 같은 업데이트에서 타깃 그룹이 함께 교체되고, 새 리스너는 어떤
  로드 밸런서도 갖고 있지 않은 그룹을 붙입니다. 실제 스택을 업그레이드해 검증했습니다 —
  변경 세트에 `TargetGroup`이 나타나고(이전에는 아예 없었습니다), 3초 만에 실패하던 리스너가
  통과해 스택이 `UPDATE_COMPLETE`에 도달했습니다. 일회성 대응이 아니라 구조적 수정입니다 —
  앞으로 ALB가 교체되는 어떤 변경(예: 역시 create-only인 `AlbScheme` 변경)도 같은 벽에
  부딪혔을 것입니다. 다만 타깃 그룹에 고정 이름이 붙으므로, 이후 그룹의 create-only 속성
  (`AppPort`, `VpcId`, `TargetType`)을 바꾸면 교체되는 대신
  `DuplicateTargetGroupName`으로 실패합니다 — 이름을 지정한 ALB에서 이미 받아들인 것과 같은
  트레이드오프입니다.

## v0.1.229

### 수정

- **이미 선택한 프라이머리 키를 가진 빈 대상 테이블을 "키를 적용하려고" 다시 만들었습니다.**
  Schema Conversion에서 복합 키를 선택하고 Apply all to target을 실행한 뒤 첫 Full Load를
  시작하면, 방금 그 키로 만들어진 테이블에 대해 확인 대화 상자가
  `1 empty table will be recreated to apply the chosen primary key`라고 안내했습니다.
  모순인 데다 불필요한 DROP+CREATE가 실행됩니다(DSQL은 트랜잭션당 DDL이 1문장이므로 테이블마다
  별도 왕복입니다). 대화 상자의 안내와 엔진의 승격 판정이 모두 적용된 DDL과 **소스** 키만
  비교하고 대상의 실제 키는 읽지 않았습니다 — 바로 아래 append 경로는 이미 읽고 있었는데도
  그랬습니다. 이제 둘 다 대상의 실제 프라이머리 키를 확인해 이미 일치하면 재생성을
  건너뜁니다. 키는 대화 상자가 열리기 전에 이미 실행되는 프로브가 한 번에 함께 읽으므로 화면을
  그리는 경로에는 대상 조회가 추가되지 않습니다. 의도적으로 비대칭입니다 — 확실히 일치할 때만
  건너뛰고, 키를 읽을 수 없으면 "안전"이 아니라 "알 수 없음"으로 보아 재생성합니다.

- **Cognito 로그인이 아예 되지 않았습니다 — ALB와 앱 클라이언트가 콜백 URL의 대소문자를
  서로 다르게 봤습니다.** `EnableCognitoAuth=true`로 배포하면 로그인이 항상 실패하고
  hosted UI가 `Client is not enabled for OAuth2.0 flows.` 메시지와 함께 되돌려보냈습니다.
  `AllowedOAuthFlowsUserPoolClient`는 처음부터 끝까지 `true`였는데도 그랬습니다. ALB에
  이름을 지정하지 않으면 CloudFormation이 대소문자 섞인 이름
  (`mysql--LoadB-u9DQdeKlckt9`)을 만들고 `DNSName`이 그 대소문자를 그대로 물려받습니다.
  앱 클라이언트의 `CallbackURLs`는 `GetAtt DNSName`으로 만들어지니 역시 대소문자가
  섞입니다. 그런데 ALB는 OAuth `redirect_uri`의 호스트를 소문자로 변환해 보내고, Cognito는
  두 문자열을 정확히 비교합니다. `/oauth2/authorize`는 이 불일치를 허용하기 때문에 로그인
  화면은 정상 표시되고 제출만 실패했으며, 최초 로그인에서는 "비밀번호는 변경됐는데 에러가
  뜨는" 것처럼 보였습니다 — 리다이렉트가 거부된 시점에 비밀번호 변경은 이미 적용된
  뒤였기 때문입니다. 이제 ALB 이름을 `${AWS::StackName}-alb`로 지정하므로 DNS 이름이
  (소문자인) 스택 이름을 따라가고 두 문자열이 일치합니다.

### 추가

- **스택이 첫 Cognito 로그인 사용자를 생성합니다.** 사용자 풀은 `AllowAdminCreateUserOnly`를
  설정하므로, 사용자가 없으면 `EnableCognitoAuth=true` 배포가 성공하고도 아무도 로그인할 수
  없는 앱을 돌려줬습니다. 새 필수 파라미터 `CognitoAdminEmail`이 그 사용자를 만들고 Cognito가
  임시 비밀번호를 이메일로 보냅니다. 값이 없으면 템플릿 `Rules` 단정문이 배포 전에 거부합니다.
  사용자를 더 추가할 수 있도록 풀 ID도 출력하며(`CognitoUserPoolId`),
  `CognitoHostedUiDomain`은 접두사만이 아니라 전체 로그인 URL로 바뀌었습니다.

### 변경

- **배포 가이드에 스택 이름 제약을 명시했습니다.** ALB 이름이 스택 이름에서 파생되므로 스택
  이름은 소문자로 28자 이내여야 합니다. 더 길면 약 2분간 롤백한 뒤에야
  `The load balancer name '<스택이름>-alb' cannot be longer than '32' characters`로
  실패하고, 대문자가 섞이면 위와 같이 Cognito 로그인이 깨집니다.

## v0.1.228

### 수정

- **재구성된 소스 DDL이 문자열 DEFAULT를 인용부호 없이 렌더해 유효하지 않은 SQL이 되던 문제.**
  `information_schema.COLUMN_DEFAULT`는 값을 인용부호 없이 저장하는데 그것을 그대로 출력해서, MySQL이
  `DEFAULT 'pending'`으로 표시하는 컬럼이 `DEFAULT pending`으로 나왔습니다. 이 패널에는 **Copy Source
  DDL** 버튼이 있으므로 복사해 준 텍스트를 실행할 수 없었습니다 — MySQL은 인용 없는 `pending`을 컬럼 참조로
  해석합니다. 최초 공개 릴리스부터 있던 문제입니다.

  이제 인용 여부를 `default_is_expression`으로 결정합니다 — 컨버터가 쓰는 것과 같은 신호입니다. MySQL의
  `DEFAULT_GENERATED` 플래그에서 오며, 리터럴 문자열 `'CURRENT_TIMESTAMP'`와 같은 이름의 함수 호출을
  구분할 수 있는 유일한 근거입니다(값의 모양으로는 구분 불가). 값에 포함된 인용부호도 이스케이프합니다.
  라이브 소스로 검증했습니다: 재구성된 `ecommerce.orders` DDL이 이제 MySQL에서 실행되고 컬럼이 동일하게
  라운드트립됩니다.

## v0.1.227

### 수정

- **Schema Conversion 화면이 Evaluation에서 이미 지적한 것들에 대해 침묵하던 문제.** 워크숍에서
  `AUTO_INCREMENT`로 제기됐고, 수집되는 모든 필드와 모든 assessor 규칙을 변환 결과와 대조한 결과 **9건**의
  동일한 형태를 발견했습니다 — Evaluation에서는 문제를 알려주고, 변환 화면에서는 깨끗해 보이는 상태입니다.

  재구성된 **소스 DDL**이 이제 타겟이 재현할 수 없는 것들을 표시합니다: `AUTO_INCREMENT`,
  `ON UPDATE CURRENT_TIMESTAMP`, `COLLATE`, `FULLTEXT`/`SPATIAL` 인덱스 종류, 그리고 생성 컬럼과 네이티브
  파티셔닝 마커(둘 다 boolean만 수집되므로 구문을 만들어내지 않고 표시만 합니다). 일반 테이블은 이전과 동일하게
  렌더됩니다.

  **변환 경고**가 아무 알림도 없던 6개 규칙을 커버합니다:

  - **FULLTEXT / SPATIAL 인덱스** → 같은 컬럼에 일반 `CREATE INDEX ASYNC`로 나가, 일반 인덱스와 DDL이
    동일합니다. 인덱스는 생성되지만 `MATCH … AGAINST`는 이를 쓸 수 없습니다. Evaluation은 UNSUPPORTED /
    SIGNIFICANT로 평가합니다.
  - **네이티브 파티셔닝** → 올바르게 제거되지만(DSQL은 기본 키로 분산), 파티션 범위 SQL과
    `DROP`/`TRUNCATE PARTITION` 아카이빙은 이전되지 않습니다.
  - **255 컬럼 한도**, **24 인덱스 한도**(기본 키 포함) → 하드 한도이므로 *apply에서 거부*됩니다. 인덱스는
    테이블 생성 성공 후 실패해 타겟이 부분 인덱싱 상태로 남습니다.
  - **대용량 LOB/TEXT** → DDL은 문제없고, ~1 MiB 한도가 마이그레이션 중 **행 단위로** 작용해 초과 값은
    영구히 드롭됩니다.
  - **생성 컬럼** → 일반 컬럼이 됩니다. Full Load가 소스가 계산한 값을 복사하므로 타겟은 처음엔 정확하고,
    값을 공급하지 않는 첫 쓰기부터 어긋납니다.
  - **대소문자 무시 collation** → DSQL은 대소문자를 구분하므로 equality, `LIKE`, `ORDER BY`, `UNIQUE`
    동작이 바뀌는데 행 수와 체크섬은 계속 일치합니다. `_ci`만 보고하고 `_cs`/`_bin`은 이미 타겟과 동일합니다.
  - **`ON UPDATE CURRENT_TIMESTAMP`** → `DEFAULT`는 유지되지만 `UPDATE` 시 값을 갱신하는 것이 없어
    `updated_at`이 삽입 시점에 고정됩니다.

  생성되는 DDL은 하나도 바뀌지 않았습니다 — 알림입니다. 한도와 타입 집합은 assessor에서 가져오고, 두 엔진을
  같은 테이블에 돌려 규칙이 발동했는데 변환 알림이 없으면 실패하는 테스트를 추가했으므로 향후 규칙이 같은
  공백으로 회귀할 수 없습니다.

## v0.1.226

### 수정

- **Schema Conversion 트리가 Evaluation 보고서에서 이미 명명한 객체를 다른 이름으로 표시하던 문제.**
  Evaluation은 **Stored procedures**와 **Functions**로 나열하는데(`KIND_LABELS`), 오브젝트 브라우저는
  둘을 **Routines (n)** 노드 하나로 묶었습니다 — 같은 객체가 다음 화면에서 다른 이름으로 나타나고, 한 화면의
  목록을 다른 화면과 대조할 방법이 없었습니다. 워크숍에서 발견됐습니다.

  이제 트리가 이를 분리하고, 제목을 `assessor.KIND_LABELS`에서 가져옵니다 — Evaluation 목록, UI 차트 축,
  HTML 내보내기가 이미 공유하는 그 매핑입니다. 여기서 레이블을 하드코딩한 것이 두 화면이 어긋난 원인이었습니다.
  introspector는 처음부터 `PROCEDURE`와 `FUNCTION`을 구분했으므로, 트리는 이미 가진 정보를 버리고 있었던
  것입니다. MySQL이 둘 중 어느 것으로도 보고하지 않는 루틴은 명명된 종류로 단정하지 않고 계속 **Routines**로
  묶입니다.

  노드 ID는 그대로입니다(종류와 무관하게 `routine:<name>`): 선택 해석 시 파싱되고 체크/생성 집합이 렌더 간에
  이를 통해 유지되므로, 종류별로 키를 바꾸면 복원된 선택과 DDL 생성 범위가 조용히 무효화됩니다.

## v0.1.225

### 수정

- **"Generate DDL for selected"를 누르면 오브젝트 브라우저가 초기 상태로 모두 접히던 문제.** 스키마를 펼쳐
  테이블을 찾아 체크한 뒤 생성하면 트리가 닫혀 버려서, 방금 작업하던 행들이 사라졌습니다. 트리는 매 렌더마다
  (Generate, apply, 진행 폴링) 다시 만들어지고 NiceGUI는 열림/닫힘 상태를 클라이언트 측에 두므로, Python에서
  복원하지 않은 것은 접힌 상태로 돌아갑니다. 체크된 집합은 이미 렌더 간에 유지되고 있었고, 펼침 상태가 빠진
  나머지 절반이었습니다. 이제 소스·타겟 두 브라우저 패널 모두 이를 기록하고 복원합니다. "Clear"는 생성된 DDL,
  편집, AI 제안은 계속 버리지만 — 어디까지 탐색했는지는 분석 결과가 아니므로 유지합니다.

## v0.1.224

### 수정

- **캐시된 identity 기본 키가 Full Load 이후 시퀀스를 전진시키지 않아, cut-over 후 애플리케이션의 첫
  INSERT가 중복 키로 실패하던 문제.** 컨버터의 identity 전략은 `GENERATED BY DEFAULT AS IDENTITY`를
  emit하고, `BY DEFAULT`는 바로 Full Load가 소스의 원래 키 값을 쓸 수 있게 해 주는 부분입니다. 그런데
  **명시적으로 지정된 값은 시퀀스를 전진시키지 않습니다.** 그래서 적재 후에도 시퀀스는 시작점에 남아 있고
  그 값들은 이미 점유된 상태였습니다.

  실제 `ap-northeast-2` 클러스터에서 재현했습니다: id 1~3을 적재한 뒤 id 없는 INSERT를 실행하면
  `duplicate key value violates unique constraint`가 발생합니다.

  이것은 마이그레이션 실패 중 가장 나쁜 형태였습니다. 행 수와 체크섬이 **일치**하므로 Validation은 깨끗하게
  통과하고, cut-over 후 — 소스를 이미 정지시켜 롤백이 간단하지 않은 시점에 — 비로소 드러납니다.

  이제 Full Load가 적재한 행보다 앞으로 각 타겟 identity 시퀀스를 전진시키고
  (`ALTER TABLE … ALTER COLUMN … RESTART WITH max(pk)+1`, 이 역시 라이브 검증) 활동 로그에 기록합니다.
  **완전히 끝난** 적재 후에만 실행됩니다 — `MAX(pk)`가 시퀀스가 넘어서야 할 값이므로 부분 적재에서 동기화하면
  아직 들어올 행과 충돌이 남을 수 있습니다. 적재를 완료시키는 재시도는 동기화를 수행합니다. 일반 정수 키
  (`KEEP_INTEGER` 기본값)를 쓰는 테이블은 시퀀스가 없어 건드리지 않고, 빈 테이블도 마찬가지입니다 —
  NULL인 `MAX(pk)`에서 재시작하면 시퀀스를 오히려 뒤로 옮기게 됩니다. 이 단계가 실패해도 적재는 실패로
  처리하지 않지만, 미보정 시퀀스는 cut-over 후 장애이므로 정확한 수동 명령과 함께 FAILURE로 기록합니다.

## v0.1.223

### 변경

- **CloudFormation 템플릿의 기본 앱 이미지를 `0.1.222`로 갱신**했습니다(기존 `0.1.209`, 13개 릴리스
  뒤처짐). 이것은 새로 `git clone`한 사용자가 배포할 때 쓰이는 기본값이므로, 방치하면 새 배포가 조용히 옛
  앱을 올립니다 — 0.1.218~0.1.222의 Start CDC 재시작 수정과 validation/cut-over 수정이 빠진 상태로.

## v0.1.222

### 수정

- **여러 스택을 대상으로 한 Start over teardown이 첫 스택만 표시하고, 나머지가 삭제 중인데 조용해지던 문제.**
  v0.1.214에서 Start over가 발견된 **모든** cdc-stack을 삭제하도록 했지만, durable teardown 마커는 슬롯이
  하나이고 첫 job만 그것을 차지합니다 — 그래서 배너는 스택 1만 추적하고 그것이 끝나는 순간 사라졌으며,
  나머지는 여전히 삭제 중이고 MSK / NAT 과금이 계속되는데 화면에는 아무것도 없었습니다. 이제 배너는 실행된
  모든 teardown의 큐를 따라갑니다: 추적 중인 스택이 끝나면 다음 미완료 스택으로 넘어가고, 여러 개가 대기
  중이면 어느 것인지 표시합니다(*"Deleting 'cdc-b' (2 of 3; the rest follow)"* — 그리고 마지막 스택에서는
  *"(3 of 3, the last one)"*, 운영자가 기다릴지 판단하는 지점이므로).

- **완료된 teardown이 새로고침 후 아무 흔적도 남기지 않던 문제.** 완료는 `ui.notify` 토스트로만 알렸고,
  이는 `ui.timer`에 매달려 페이지와 함께 사라집니다 — 15~45분이 걸리고 자리를 떠나도록 설계된 작업인데
  *"완료됨"*과 *"애초에 실행 안 됨"*을 구분할 방법이 없었습니다. 이제 배너가 결과를 durable하게 표시하고
  (**"CDC infrastructure deleted — MSK / NAT billing has stopped"**, 모든 스택 이름 포함) 운영자가
  **✕** 버튼으로 닫을 때까지 유지합니다. 자동으로 숨지 않으며, 진행 중인 teardown이 있으면 이전 완료
  알림보다 우선합니다.

## v0.1.221

### 수정

- **남은 차이가 DSQL이 저장할 수 없는 행뿐일 때 cut-over에 도달할 수 없었던 문제 — 게이트 문구는 가능하다고
  약속하면서.** 메시지는 *"Cut over only when Validation reports a clean MATCH (**or every
  difference is explained**)"*라고 했지만, 게이트는 단순 일치인 `ready_for_cutover`를 검사했습니다.
  "explained" 경로는 어디에도 없었습니다. 그래서 유일한 발견이 영구 격리된 행(DSQL의 값당 ~1 MiB 한도
  초과)인 마이그레이션은 워크플로를 끝낼 수 없었고, 재적재로도 고칠 수 없었습니다 — DSQL이 그 값을 아예
  저장할 수 없기 때문입니다. 이 단계는 운영자의 결정이 아니라 설계상 도달 불가였습니다.

  약속된 경로를 명시적 사인오프로 구현했습니다: 모든 차이가 마이그레이션이 이미 보고한 드롭 행과 정확히
  일치하면, 해당 단계가 **"Accept the N-row gap and continue to cut-over"**를 제시하며 테이블,
  행 수, 그리고 재적재로는 바뀌지 않는다는 사실을 함께 알립니다. 수락하면 런북이 해제되고, 대안(소스 값을
  고쳐 Validation 재실행으로 완전 일치)도 함께 제시됩니다.

  **자동 해제하지 않습니다** — 그 행들은 실제로 대상에 없고 이는 운영자의 판단입니다 — 그리고 수락 후에도
  런북은 완전 일치처럼 읽히지 않도록 **"Cutting over with an accepted gap"**으로 시작합니다. 가장
  중요한 순간에 사인오프가 조용히 잊히지 않도록.

  사인오프는 부족분이 **전부** 설명될 때만 제시됩니다. 설명되지 않은 불일치, 비교조차 못 한 테이블, 또는
  설명된 테이블 하나가 진짜 잘못된 테이블과 함께 있는 경우 모두 cut-over를 막고, 수락이 이후의 더 나쁜
  실행으로 전이되지 않습니다.

## v0.1.220

### 수정

- **Validation이 마이그레이션에서 이미 드롭한 행을 설명되지 않은 실패로 보고하며, 같은 화면에서 스스로
  모순되던 문제.** 한 테이블이 격리된 행 수만큼 정확히 부족한 상황에서 패널은 **Not ready for cut-over —
  "1 of 8 table(s) did not pass. Review the failing checks"**와 그 행들을 세는 빨간 **Failed** 검사
  2개를 표시했습니다 — 바로 아래 테이블별 항목은 *"Fully explained: 3 rows were permanently dropped …
  this deficit is expected, not new data loss."*라고 적혀 있었는데도요. 검토자는 이미 발견되고 보고되고
  Full Load 단계에서 명시적으로 수락된 결함을 조사하도록 내몰렸습니다.

  테이블별 모델은 이미 이를 알고 있었지만(`deficit_explained_by_quarantine`) 집계하는 곳이 없어 요약과
  준비 상태 검사가 그것을 보지 못했습니다. 이제 봅니다:

  - **판정**이 실제로 남은 것을 말합니다 — *"Cut-over blocked only by rows dropped during the
    migration … Nothing unexplained"* — 그리고 실제 선택지 두 개를 제시합니다: 소스 값을 고쳐 재적재,
    또는 갭을 의도적으로 수락.
  - **준비 상태 검사**가 원인을 문구에 담고 **Failed**에서 **Heads-up**으로 내려갑니다.

  의도적으로 **통과로 보고하지 않습니다**: 그 행들은 실제로 대상에 없으므로, cut-over는 툴이 통과시켜 줄
  것이 아니라 운영자가 내려야 할 결정으로 남습니다.

  완화는 부족분이 **전부** 설명될 때만 적용됩니다. 1행을 드롭했는데 3행이 부족한 테이블은 강한 실패로
  유지되고, 설명된 테이블 하나가 진짜 불일치 테이블과 함께 있는 실행도 빨갛게 남습니다 — 알려진 손실 뒤에
  실제 손실을 숨기는 것은 이 귀속 로직이 절대 만들어서는 안 되는 결과입니다.

## v0.1.219

### 수정

- **Validation 진행 중 패널에서 Cancel 버튼의 툴팁이 레이블로 렌더링되던 문제.** 문장 전체 —
  *"Stop the comparison. Tables not yet started are skipped; the ones already running finish
  first. Read-only, so nothing is left half-changed."* — 가 버튼 캡션이 되어 버튼이 패널 전체로
  늘어나고, 실제 동작을 나타내는 문구("Cancel validation")는 사라졌습니다.

  원인: NiceGUI의 `Element.tooltip()`은 툴팁을 생성한 뒤 체이닝을 위해 **`self`**(소유 엘리먼트)를
  반환합니다 — 툴팁을 돌려주지 않습니다. 따라서 그 반환값을 받아 `set_text()`로 실행 중/중지 중 문구를
  교체하려던 코드가 실제로는 **버튼의** 텍스트를 바꾸고 있었습니다. 이제 버튼 컨텍스트 안에서
  `ui.tooltip()`으로 핸들을 얻습니다(이쪽은 툴팁 엘리먼트를 반환). 텍스트는 여전히 제자리에서
  교체되므로 폴링이 hover 중인 툴팁을 파괴하지 않습니다.

  이 문제가 테스트에서 보이지 않았던 이유는 NiceGUI 더블이 `Element.tooltip()`을 툴팁 객체를 반환하는
  것으로 모델링했기 때문입니다 — 실제 API와 정반대입니다. 그래서 잘못된 호출이 테스트에서는 올바르게
  보이면서 화면에서는 깨져 있었습니다. 이제 더블이 실제 반환값을 반영하고, 회귀 테스트가 툴팁 문구가
  버튼 텍스트로 절대 나타나지 않음을 검증합니다. 버그를 되살려 확인: 테스트 3개가 실패합니다.

## v0.1.218

### 수정

- **Full Load 작업 레코드가 사라진 상태에서 Stop 후 Start CDC가 비활성 — 실제로는 완벽히 이어갈 수 있는데도.**
  버튼의 준비 조건이 시작 지점(Full Load 워터마크 또는 수동 입력 좌표)을 요구했는데, 워터마크는 Full Load
  **작업 레코드**에서 읽습니다. 그래서 앱 재시작(작업 레코드 소멸) 후나 CDC 전용 세션에서는 워터마크가 없어
  Start CDC가 *"Set the CDC start point above first"*와 함께 비활성화됐습니다.

  실제로 잃은 것은 없었습니다. CDC 중지는 커넥터 2개만 삭제합니다: 소스 커넥터의 오프셋 토픽은 인스턴스별
  UUID 토픽이 아니라 고정 이름(`<stack>-debezium-source-offsets`)으로 핀되어 있어 Stop을 넘어 살아남고,
  다음 Start에서 seeder가 그 오프셋을 읽어 워터마크 이상이면 재시딩을 *건너뜁니다*. 중지된 바로 그 지점부터
  스트리밍이 재개됩니다. 즉 게이트가 백엔드는 이미 지원하는 재시작을 막고 있었고, 운영자를 binlog 좌표
  수동 입력이나 Full Load 전체 재실행으로 몰아넣고 있었습니다 — 커넥터가 여전히 갖고 있던 위치를 되찾기 위해.

  이제 스택에 커밋된 재개 오프셋이 있으면 Start CDC가 함께 해제됩니다. 신호는 `MskBootstrapServers`가 빈
  값이면서 `DeploySink=true`인 조합이고, 이는 모호하지 않습니다: 인프라 생성은 `DeploySink=false`로 고정하고,
  `true`로 바꾸는 것은 Start CDC뿐이며, Stop은 *부트스트랩만* 덮어씁니다(나머지는 `UsePreviousValue`로
  전달) — 따라서 그 조합은 "시작했다가 중지함"으로만 도달합니다. 한 번도 스트리밍하지 않은 스택은 여전히
  시작 지점을 요구하며, 이것이 최초 시작이 소스의 현재 binlog부터 시작해 Full Load 구간 전체를 조용히
  잃는 것을 막습니다.

- **재시작을 재시작으로 표현합니다.** 패널이 최초 시작 문구("…begins streaming")를 보여주고, 시작 지점 카드는
  **Action needed** 배지와 *"Automatic — needs a Full Load watermark (unavailable)"*를 제시했습니다 —
  그 아래 버튼은 활성이고 정상 동작하는데도. 재개 시에는 선택할 시작 지점이 없으므로(위치는 그 카드가 설정할
  수 없는 오프셋 토픽에 있음) 이제 재개 사실을 표시합니다: *"Resuming from the last streamed position"*.

- **Stop CDC 다이얼로그가 스트림 위치 보존을 명시합니다.** 기존에는 MSK와 플러그인이 유지되어 "so you can
  restart with Start CDC"라고만 했는데, 이는 **인프라**를 말하고 **위치**는 말하지 않아 운영자가 추측하게
  됩니다. 그 합리적 추측(커넥터를 삭제하면 위치도 사라진다)은 틀렸고, 그대로 행동하면 재적재 비용이 듭니다.
  이제 Start CDC가 중지된 바로 그 지점부터 이어지며 갭도, 재적용도, Full Load나 시작 지점 재입력도 없다는
  것을 명시하고, 중지/재시작을 자유롭게 반복할 수 있다고 안내합니다.

## v0.1.217

### 변경

- **Activity log 탭의 Download 버튼을 다시 정상 크기의 주요 액션으로 되돌렸습니다.** 이전 릴리스에서
  공용 폼 행을 통과시켰는데, 그러면 버튼이 우측 **컨트롤 슬롯**에 들어갑니다 — 숫자 입력 크기에 맞춰져
  있고, 입력 **칼럼**이 정렬되도록 우측 정렬된 슬롯이라 버튼 하나에는 의미가 없습니다. 결과적으로 작은
  버튼이 오른쪽 끝에 떨어져 있고 설명이 그 아래로 감겼습니다. 이 탭은 필드 모음이 아니라 액션이므로,
  이제 설명이 있는 섹션 아래에 액션이 놓이는 형태이고, 맨 동사가 아니라 대상을 명시합니다
  ("Download activity log").

- **Settings 헤더의 주의 문구를 회색 미세 텍스트에서 info 알림으로 승격했습니다.** 이 문구는 필요합니다 —
  실제 실수를 막습니다: 값을 조정하고 자리를 떠난 운영자는 그 값이 유지된다고 가정하지만, 재시작(본인이
  시작하지 않은 Fargate 태스크 교체 포함)이 일어나면 조용히 배포 시점 기본값으로 되돌아가, 다음 실행이
  이유 없이 다르게 동작합니다. 제목 아래 캡션 상태로는 상투적 문구로 읽혀 건너뛰어졌습니다. 이제 결과를
  앞세우고("These settings are not permanent") 영속적인 대안(배포에서 `DSQL_MIGRATOR_*` 환경
  변수 설정)을 명시합니다.

- **Start CDC가 정상 경로에서 같은 비중의 알림 2개를 쌓지 않습니다.** "Ready to start CDC" 아래에
  "This table set is now fixed" 헤더의 전체 너비 파란 박스가 또 있었습니다 — 첫 시작이라는 평범한
  상태에 알림이 2개였고, 운영자가 실제로 찾는 한 줄(**어떤** 테이블이 스트리밍되는지)이 MSK 파티션
  회계에 관한 문단 속에 묻혔습니다. 이제 테이블 목록은 체크 글리프 옆의 일반 텍스트입니다 — 검증 가능한
  사실이므로 **계속 보이게** 두었고 — 불변성 근거와 범위 변경 방법은 info 툴팁으로 옮겼습니다(많아야
  한 번 필요한 배경 지식). 재시작 경고(amber)는 그대로입니다: 반복적인 start/stop이 회수되지 않는 MSK
  용량을 실제로 소모하므로 그것은 진짜 경고입니다.

## v0.1.216

### 변경

- **Settings 다이얼로그가 탭 전환 시 더 이상 크기가 변하지 않습니다.** 패널 컨테이너가 min/max 높이
  범위를 써서 각 탭의 자연 높이를 따랐고(Full Load는 노브 3개, Validation은 1개), 카드가 전환마다
  커지고 작아졌습니다. 중앙 정렬 다이얼로그는 중심을 기준으로 배치되므로 **탭 스트립 자체가 포인터
  아래에서 움직였고**, 탭을 눌러 넘길 때마다 패널 전체가 튀었습니다. 이제 가장 큰 패널에 맞춘 고정
  높이라 스트립이 고정되고 내용만 바뀝니다(뷰포트 상한과 내부 스크롤은 유지 — 작은 화면에서 다이얼로그가
  화면 밖으로 밀리지 않습니다).

- **탭 순서를 마이그레이션 여정에 맞췄습니다: Full Load → CDC → Validation.** CDC는 Full Load와
  한 쌍이고(둘 다 데이터 이동 처리량), Validation은 사후 검증입니다. CDC가 마지막이었던 건 그 노브가
  나중에 추가됐기 때문일 뿐입니다. 순서는 config 레지스트리의 속성이고 탭 스트립이 그것을 따릅니다.

- **"Sink compute (MCU)"에 한 줄로 담기지 않는 도움말을 info 툴팁으로 추가했습니다:** 언제 올릴지
  (소스는 따라가는데 싱크가 밀릴 때 — **소스** MCU를 올려도 소용없음), 비용(단계마다 커넥터가 도는 동안
  계속 과금, 8이 MSK Connect API 상한), 언제 적용되는지(다음 Start CDC. 리사이즈만을 위해 재실행하는
  것은 안전 — 커넥터 용량은 in-place 업데이트라 복제 gap도, MSK 파티션 쿼터 비용도 없음). 보이는
  레이블·설명·허용값은 그대로이므로 hover 전용으로 되돌아간 것이 아니라 깊이를 더한 것입니다.

- **Activity log 탭이 다른 탭들과 통일되었습니다.** 문단 하나에 버튼이 아래 붙은 형태여서 다른 종류의
  화면처럼 보였습니다. 이제 동일한 폼 행(레이블 + 설명 + 컨트롤)이고, 행이 이미 무엇인지 말하므로 버튼은
  "Download"로 줄였습니다. 툴팁에는 ECS에서 이 파일이 임시 태스크 스토리지에 있다는 점과, durable한
  CloudWatch 사본은 Diagnostics → Mirror to stdout이라는 안내를 담았습니다.

## v0.1.215

### 변경

- **Settings에 튜닝 카테고리별 탭 — Full Load, Validation, CDC — 을 만들었습니다.** 기존에는
  "Performance" 탭 하나에 전부 들어 있었습니다. "Performance"는 운영자가 생각하는 범주가 아닙니다 —
  Full Load를 바꾸려고, 또는 CDC 싱크를 바꾸려고 옵니다. 통합 패널은 다른 그룹을 지나쳐 읽게 만들었고,
  각 그룹의 적용 시점 문구("다음 실행" vs "다음 Start CDC")가 목록 중간에 놓여 바로 뒤 필드에 대한
  설명처럼 읽혔습니다. 이제 각 탭이 자기 적용 시점으로 시작하고, Full Load의 커넥션 곱셈 경고는 해당
  탭에만 표시합니다(Validation·CDC의 단일 필드 옆에서는 의미가 없습니다). 탭 목록은 config 레지스트리에서
  파생되므로, 새 그룹에 노브를 추가하면 탭이 자동으로 생깁니다.

- **모든 설정 컨트롤이 AWS 스타일(Cloudscape) 폼 필드가 되었습니다: 보이는 레이블, 설명, 허용값을
  명시한 constraint 텍스트.** 이전에는 각 노브를 한 줄에 유지하려고 설명을 **hover 전용** info
  글리프 뒤에 숨겼는데, 그래서 폼을 한눈에 읽을 수 없었고(무엇을 하는 값인지 알려면 다섯 필드를 차례로
  hover해야 했습니다) hover가 없는 터치 환경에서는 접근조차 불가능했습니다. 컨트롤은 우측 정렬해 입력
  칼럼이 패널 아래로 정렬되고, constraint는 monospace로 렌더해 허용값이 데이터로 읽힙니다. 인라인
  스타일링이 아니라 `ui/design.py`의 `form_field`(단일 소스)로 추가했습니다.

- **Diagnostics 탭도 동일한 폼 행을 사용합니다.** floating 레이블 select 옆에 맨 switch가 놓여
  하나의 폼이 아니라 무관한 위젯 둘로 읽혔습니다. 이제 둘 다 레이블과 설명을 갖습니다(stdout 미러가
  CloudWatch에 도달하는 경로라는 점도 포함 — 로그 파일 자체는 임시 태스크 스토리지에 있습니다).

- **모달 헤더가 더 이상 "changes apply to the next run"이라고 하지 않습니다** — Full Load /
  Validation 노브에만 맞는 말입니다. 이제 다이얼로그 전체에 참인 것만 표시합니다: 배포 시점 파라미터가
  아니며, 재시작하면 값이 초기화됩니다.

## v0.1.214

### 수정

- **계정에 cdc-stack이 2개 이상일 때 Start over가 "Delete all CDC infrastructure"를 제안하고
  아무것도 삭제하지 않던 문제.** 제안은 발견된 모든 스택을 세었지만, teardown은 이름을 *하나만*
  해석하고 발견된 스택이 정확히 1개일 때만 채택했습니다 — 여러 개면 이 세션의 자기 스택 이름으로
  폴백했는데, 그 분기는 애초에 프로브가 그 이름을 **찾지 못했을 때만** 도달합니다. 그래서 삭제는
  대상을 못 찾고 성공으로 보고했고, 운영자는 이를 가리키는 것이 툴에 아무것도 없는 상태로 MSK / NAT
  비용을 계속 지불했습니다. 이제 제안·다이얼로그 목록·teardown이 하나의 리졸버를 공유하며 **모든**
  스택을 처리합니다. 공유되는 source 자격증명 시크릿은 여전히 정확히 한 번만 정리합니다(스택 외부에서
  생성되므로, 스택마다 삭제를 다시 예약하면 추가 스택마다 실패합니다).

- **Start over teardown 타일이 삭제할 cdc-stack 이름을 표시합니다.** "Delete all CDC
  infrastructure"는 *무엇을* 삭제하는지 말하지 않았습니다. 스택에 소유자 태그가 없어서 계정에 다른
  창이 사용 중인 파이프라인이 있을 수 있고 툴은 이를 구분할 수 없으므로, 운영자가 안전하게 답할 수
  있는 유일한 근거가 이름입니다. 타일 위 notice에 이름이 있었지만 거기서는 삭제 대상이 아니라 질문의
  배경으로 읽힙니다. 이제 두 파괴적 타일 모두 이름을(2개 이상이면 개수까지) 담고, 문구 전체가 복수형으로
  전환됩니다.

- **Start CDC 안내가 이미 락된 상태에서 테이블을 고르라고 하던 문제.** "Pick all your tables
  before you start … Choosing everything you need up front keeps this smooth"는 카드 phase가
  `infra`일 때만 렌더되고, 이는 프로브된 `cdc_stack_phase`가 `infra`여야 하며 — 바로
  `selection_lock_reason`이 테이블 picker를 동결하는 조건입니다(이 버튼에 도달 가능한 모든 마이그레이션
  타입에서). 체크박스가 비활성인데 안내가 그것을 가리키고 있었습니다.

  이제 사실과 **실제로 통하는** 해결책을 상황별로 표시합니다: Full Load 이후에는 **Start over**만
  범위를 바꿉니다(Full Load 락 절이 우선하며 cdc-stack 삭제로 풀리지 *않습니다* — 이 수정의 첫 초안은
  운영자를 ~45분 teardown으로 보내고도 picker가 그대로 락인 상태로 남겼을 것입니다). CDC only
  세션에서는 인프라 삭제 후 재배포가 실제로 동작합니다. Full Load 이후 문구에는 집합이 고정된 **이유**도
  담았습니다 — 스냅샷과 일치해야 gapless 핸드오프가 성립합니다.

## v0.1.213

### 추가

- **CDC 싱크의 컴퓨트를 UI에서 조정 — Settings → Performance → CDC → "Sink compute (MCU)".**
  매뉴얼은 오래전부터 싱크가 따라오지 못하면 (소스가 아니라) `SinkMcuCount`를 올리라고
  안내해 왔습니다. 싱크가 파이프라인의 CPU 바운드 절반이고, 단일 태스크 Debezium 소스는
  CPU에 여유가 있기 때문입니다. 그런데 앱은 그 파라미터를 **한 번도 보내지 않았습니다** —
  `grep SinkMcuCount src/` 결과가 0건이라 모든 배포가 조용히 템플릿 기본값을 쓰고,
  `submit_update`가 `UsePreviousValue`로 그대로 이어받았습니다. 매뉴얼의 조언을 실행할
  유일한 방법이 CloudFormation 콘솔에서 스택 파라미터를 직접 수정하는 것이었고, 이는
  "핵심 기능은 모두 브라우저에서 도달 가능"이라는 원칙과 충돌했습니다. 이제 세 경로 모두에서
  `SinkMcuCount`를 전달합니다(인프라 생성, Start CDC, 그리고 읽기 전용 파라미터 미리보기 —
  미리보기가 실제 배포와 다른 값을 광고하지 않도록).

  제공값은 1 / 2 / 4 / 8뿐이며 숫자 입력이 아닌 드롭다운으로 렌더합니다. 이는 MSK Connect
  API의 `mcuCount` 유효값(워커당 최대 8)이므로, 숫자 필드라면 3도 받아들이고 CloudFormation이
  과금이 시작된 Start CDC 수 분 뒤에 거부합니다. 저장 전에 이 집합으로 정확히 검증합니다.

  툴의 기본값은 의도적으로 템플릿과 동일(4)합니다. 값이 다르면, 이 파라미터를 보내기 전에
  배포된 스택에서는 실제 설정 변경으로 읽혀 다음 Start CDC 때 RUNNING 커넥터 둘을 불필요하게
  재생성하고, 회수되지 않는 MSK 파티션 쿼터를 소모합니다.

### 변경

- **Settings → Performance 폼을 섹션으로 분리하고 각 섹션이 자신의 적용 시점을 명시합니다.**
  이전에는 전부 "applies to the next run"으로 표시했는데, 이는 Full Load / Validation 노브에만
  맞습니다(로더와 검증기가 실행마다 `load_config()`를 호출). CDC 노브는 CloudFormation
  파라미터이므로 다시 읽는 주체가 없고, 이미 스트리밍 중인 싱크는 Start CDC가 커넥터를
  업데이트할 때까지 현재 용량을 유지합니다. 그래서 CDC 섹션은 "applies to the next Start CDC"로
  표시하고, 확인 토스트도 각 노브의 실제 시점을 반복합니다. 그룹핑을 config 레지스트리로
  옮기면서 잠재 렌더 버그도 제거했습니다: 기존 루프는 튜플을 순회하며 그룹이 바뀔 때마다
  헤더를 냈으므로, 한 그룹의 노브가 연속되지 않으면 두 헤더로 쪼개졌습니다.

- **매뉴얼 §7(성능 및 튜닝)에 싱크 MCU 변경의 적용 시점을 문서화**했습니다. 싱크 리사이즈만을
  위해 Start CDC를 다시 실행하는 것이 안전하다는 점도 포함: 커넥터 `Capacity`는 in-place
  업데이트이므로 싱크가 재생성이 아니라 리사이즈됩니다 — 테이블 집합 변경과 달리 파티션 쿼터
  비용도, 복제 gap도 없습니다.

## v0.1.212

### Fixed

- **gapless 시작이 불가능한 워터마크에도 "Automatic — gapless from Full Load"를 제시했습니다.** 이
  옵션이 "재개 좌표가 하나라도 있는가"로 판정됐는데, 핸드오프는 MSK `connect-offsets`에 binlog
  **file:position**으로 키가 잡힌 레코드를 시드하는 방식입니다 — in-VPC seeder는 그것이 없는 워터마크를
  거부하고, `build_watermark_params`가 전부 빈 값을 반환해 템플릿이 seeder를 건너뛰며 커넥터가 소스의
  **현재** binlog부터 시작합니다. 따라서 GTID만 있으면 "gapless (recommended)" + *Ready*로 표시되면서
  Full Load 중의 모든 변경이 조용히 유실되고, Validation이나 컷오버 후에야 드러났습니다.

  이는 이론적 상황이 아닙니다: 두 좌표는 독립적으로 degrade하는 별개 쿼리에서 나옵니다 —
  `SHOW MASTER STATUS`는 `REPLICATION CLIENT` 권한이 필요한데(RDS/Aurora에서 흔히 제한됨)
  `@@GLOBAL.gtid_executed`는 일반 전역 읽기입니다. 이제 Automatic은 `can_seed_offset()`으로 판정하고,
  GTID만 있는 경우는 별도 문구를 씁니다 — "needs a Full Load watermark"라고 하지 않고(워터마크는 있음)
  빠진 binlog 위치와 그 결과, 그리고 해결책(`REPLICATION CLIENT` 부여 후 Full Load 재실행)을 명시합니다.
- **CDC 스텝은 여전히 다른 테이블을 스트리밍하는 파이프라인에 Attach를 제안했습니다.** v0.1.211은
  플랜 단계 배너를 보호했는데, 이 패널은 별개 렌더 경로여서 검사가 전혀 없었습니다. 이제 같은 범위
  검사로 Attach를 보류합니다.

### Changed

- **attach가 안전하지 않을 때는 배포를 진행 경로로 제시합니다.** 배포 폼이 "Deploy a separate CDC
  pipeline instead"라는 이름으로 경고 삼각형 뒤에 접혀 있었습니다 — 그래서 후보가 불일치일 때 운영자는
  누르면 안 되는 파란 Attach 버튼을 크게 보고, 올바른 액션은 위험한 것처럼 보이면서 **숨겨져** 있었습니다.
  attach 가능한 후보가 없으면 이제 펼쳐진 상태로 "Deploy a CDC pipeline for this table set" 제목과
  경고 글리프 없이 표시됩니다. attach가 **유효할** 때는 접힌 채 경고를 유지합니다 — 두 번째 MSK
  클러스터는 비싸고 의도된 경우가 드물기 때문입니다.

### Tests

- UI의 gapless 주장이 seeder가 실제로 배포되는지와 일치하는지를 워터마크 4가지 형태 전부에 대해
  검증하는 불변식 테스트를 포함합니다. 변이 4개 검출, 처음 하나는 통과했습니다 —
  `can_seed_offset()`을 `has_coordinates()`로 되돌리는 변이 — 다른 모든 테스트가 플래그를 미리 계산해
  넘기므로 배선이 미검증이었습니다.

## v0.1.211

### Fixed

- **다른 테이블 집합을 스트리밍하는 CDC 파이프라인에도 "Attach"를 제안했습니다.** attach는 세션을 살아
  있는 파이프라인에 연결하고, 그 파이프라인이 스트리밍 중이므로 Data Migration을 `DONE`으로 승격시켜
  Validation을 엽니다. 라이브 계정에서 확인: 어떤 스택이 `ecommerce_demo.*` 11개 테이블을 복제하는 중인데
  세션은 방금 `ecommerce.*` 8개 테이블을 적재한 상태였습니다. attach했다면 마이그레이션이 완료됐다고
  보고하고 컷오버로 진행하게 하면서, **이 세션이 적재한 모든 테이블에는 CDC가 전혀 붙지 않아** 워터마크
  이후의 모든 소스 변경을 조용히 잃게 됩니다.

  이제 후보 파이프라인이 이 세션이 적재한 테이블을 복제하지 않으면 attach를 제공하지 않고, 어떤 테이블이
  커버되지 않는지 정확히 명시하는 알림과 두 가지 진행 방법(이 테이블 집합용 CDC 배포, 또는 선택을 그
  파이프라인에 맞추기), 그리고 유휴 인프라가 계속 과금 중이라는 안내를 표시합니다. 의도적으로 비대칭입니다:
  파이프라인이 선택보다 **더 넓은** 경우는 불일치가 아닙니다 — 다른 테이블 집합을 병행 서비스할 수 있고,
  이 세션이 소유한 것은 하나도 커버되지 않은 채 남지 않습니다. 그리고 테이블 집합을 읽을 수 없는 후보는
  attach 가능하게 유지합니다 — 미조사 스택을 차단하면 두 번째 값비싼 MSK 클러스터를 배포하도록 유도하게
  되는데, 그것이 바로 이 배너가 막으려는 것입니다.

### Changed

- **Start over가 실행 중인 CDC 파이프라인을 이 세션의 것이라고 암시하지 않습니다.** 이제 스택 이름을
  명시하고, 이전 세션이 남긴 것이거나 같은 계정을 보는 다른 창에서 사용 중일 수 있음을 분명히 말합니다 —
  스택에 소유자 태그가 없어 도구가 판별할 수 없습니다. "Leave CDC untouched"는 다른 것이 그 파이프라인을
  쓰고 있을 때의 올바른 선택으로 설명되며, 미루기처럼 읽히지 않습니다.

## v0.1.210

### Fixed

- **Start over가 다른 이름으로 배포된 cdc-stack의 삭제를 제안하지 않았습니다.** CDC가 전혀 없다고
  보고하다가, CDC 단계로 이동하면 `mysql-dsql-cdc-stack-0729-new`에 *연결*할지 물었습니다 — 계정에
  실제로 존재하는 스택에 대해 두 프롬프트가 서로 모순된 것입니다. Start over의 두 신호
  (`cdc_stack_phase`, `cdc_connector_names`)는 **이** 세션이 target하는 이름으로 한정되므로, 이전
  세션이 배포했거나 커스텀 접미사를 가진 스택은 보이지 않았습니다 — 그리고 침묵한 쪽이 바로 MSK / NAT
  과금을 멈출 수 있었던 프롬프트입니다. 이제 Start over도 발견된 스택을 함께 확인하며, 삭제 대상은
  제안한 **바로 그** 스택으로 해석됩니다(제안만 발견 목록에 맞추면, 삭제를 제안한 뒤 존재하지 않는 이름을
  target해 조용히 아무것도 하지 않고 인프라 과금을 남기게 됩니다). 발견된 스택이 여러 개면 제안은 하되
  선택하지 않습니다 — 각각이 별개 파이프라인일 수 있으므로, 무엇을 삭제할지는 CDC 단계에서 운영자가
  결정합니다.

### Deployment

- `0.1.209`를 ECR Public에 발행하고 템플릿의 `ContainerImageUri` 기본값을 그것으로 갱신했습니다. 기본값이
  `0.1.188`까지 밀려 있었고(21개 릴리스 뒤처짐) 이는 새로 `git clone`한 사용자가 배포하는 이미지이므로,
  이를 강제하는 가드 테스트가 다시 통과합니다. 서울 Fargate 스택도 같은 빌드로 업데이트했습니다
  (change set: TaskDefinition + Service만, 파라미터 24개 전부 유지).

## v0.1.209

### Fixed

- **드롭된 행마다 "Reload" 버튼이 있었지만 Reload는 테이블 전체에 작용합니다.** 3행이 드롭되면 카드
  3개가 생기고 각각의 Reload가 완전히 같은 동작을 하면서도 해당 행만 처리하는 것처럼 보였습니다. 이제
  드롭된 행들이 **테이블당 카드 하나로 그룹화**되고 Reload도 하나입니다.

### Changed

- **한 테이블의 드롭된 행을 카드 하나씩이 아니라 압축해서 표시합니다.** 카드마다 테이블명과 같은 사유를
  반복해서, 3행 드롭이 거의 동일한 박스 3개로 화면을 채웠습니다. 이제 테이블당 카드 하나가 테이블명과
  사유를 한 번만 말하고, 개수를 표시하고("3 rows dropped"), PK를 monospace 칩으로 나열합니다 — 개수가
  늘어도 읽을 수 있는 형태입니다. 칩 12개를 넘으면 "+N more"로 잘리며, 개수 배지는 항상 실제 총합을
  보고하고 전체 목록은 다운로드 가능한 에러 로그에 있습니다. 한 테이블 안에서 사유가 실제로 다르면 모두
  유지합니다 — 중복 제거가 두 번째 원인을 숨겨선 안 되므로 — PK를 파싱할 수 없는 메시지도 사라지지 않고
  사유를 남깁니다.

### Tests

- 변이 6개 검출 — 그룹화 제거, 서로 다른 두 사유를 하나로 뭉개기, 칩 제한 제거, 개수 배지가 실제 총합
  대신 잘린 수를 보고하는 경우 포함.

## v0.1.208

### Fixed

- **여러 행이 드롭됐는데 목록에는 한 행만 나왔습니다.** 개수는 "3 rows permanently dropped"인데 아래
  목록엔 정확히 하나만 표시됐습니다 — 패널이 `latest_messages()`로 만들어졌고 이 함수는 **테이블당**
  메시지 하나만 남기므로(마지막 것이 이김), N행을 드롭한 테이블이 1행만 나열되어 같은 화면의 두 숫자가
  어긋났습니다. 이제 드롭된 모든 행이 각자의 PK와 함께 표시됩니다 — PK가 각 항목의 실행 가능한
  부분(소스에서 찾을 때 쓰는 값)이기 때문입니다. 행별 레코드가 없는 호출자(구버전 호출부, 또는 in-memory
  로그가 사라진 복원 세션)는 아무것도 없는 대신 테이블 단위 표시를 유지합니다.

### Changed

- **갭 수락 시 거의 동일한 초록 박스 두 개가 나오지 않습니다.** 확인 알림이 바로 위 완전성 배너가 이미
  말하는 내용(개수, 테이블, 다음 단계 해제, Validation이 갭 보고)을 되풀이했습니다. 이제 배너에 없는
  사실 하나만 담은 한 줄로 표시됩니다 — 소스 값을 고쳐 테이블을 리로드하면 갭이 닫힌다는 점 — 클릭
  확인용 체크 표시와 함께.
- **에러 로그 다운로드를 수락 버튼 아래에서 옮겼습니다.** "Accept quarantined rows & continue" 바로
  아래에 있어 그 결정의 부차적 선택지처럼 읽혔는데, 실제로는 같은 행별 정보를 가져가는 수단일 뿐입니다.
  이제 그것이 직렬화하는 상세 옆에 위치합니다.
- **워터마크의 테이블별 카운트가 주변 패널과 어울립니다.** Quasar 기본 확장 헤더(회색 전체 폭 바 + 큰
  선행 글리프)가 평평한 패널을 가로지르는 무거운 띠였고, 카운트 행은 위쪽 좌표와 다른 정렬을 썼습니다.
  이제 둘 다 라벨-monospace 값의 같은 형태를 쓰고, 헤더도 필드 라벨과 같은 크기입니다.
- **"Workloads to migrate" 아래 상시 문구를 제거했습니다.** 세 가지 주장이 각각 독자에게 더 도움이 되는
  곳에서 이미 전달됩니다: picker 캡션이 선택 출처를 말하고(바로 위에 배지로 나열됨), Export watermark
  패널이 약속이 아니라 실제 좌표를 보여 주고, 확인 다이얼로그가 커밋 시점에 소스는 읽기 전용임을 명시합니다.

## v0.1.207

### Changed

- **갭 수락 액션이 판정 아래로 이동했습니다.** 격리 패널 안에 렌더링됐는데 이 패널은 완전성 배너보다
  *먼저* 나옵니다 — 그래서 운영자가 판단 대상인 결론을 읽기 전에 결정을 요구받았습니다. 이제 순서는
  행별 상세 → 판정 → 판정이 설명한 액션 → 다운로드입니다.
- **"Data errors" 헤딩과 개수를 제거했습니다.** 에러가 있으면 이미 위에 테이블·PK·이유와 함께 전부
  나열되므로 개수를 되풀이하는 헤딩은 같은 사실의 네 번째 반복이었고, 없으면 "No data errors recorded."
  위에 섹션 헤더를 찍어 부재를 주장하는 블록이 됐습니다. 이 섹션의 고유 가치는 다운로드이므로 버튼만
  남겼습니다.
- **다운로드 버튼 이름을 파일 형식이 아니라 읽는 사람 기준으로 바꿨습니다.** "Download error log
  (NDJSON)"는 아무도 묻지 않은 형식을 앞세우고, Full Load와 CDC 양쪽에 다운로드가 있는데도 어느 쪽
  에러인지 말하지 않았습니다. 이제 "Download Full Load error log (3 errors)" /
  "Download CDC error log (N errors)"로 표시하고, 형식과 줄 단위 내용은 툴팁으로 옮겼습니다.

### Fixed

- **"Accept quarantined rows & continue" 버튼이 아무 반응 없어 보였습니다.** 클릭은 **동작했습니다** —
  단계를 완료로 표시하고 다음 단계를 열고 activity log에도 기록합니다 — 그런데 렌더 경로가 수락 플래그를
  아무도 읽지 않아서(다음 적재 실행 때만 소비됨) 패널과 버튼이 똑같이 다시 그려졌습니다. 이제 버튼이
  초록색 "Gap accepted — Full Load marked complete" 알림으로 **교체**되고, 이제 무엇이 가능해졌는지도
  함께 알려 줍니다 — 두 번째로 눌러도 역시 보이지 않을 클릭을 유도하는 컨트롤을 남기지 않습니다.
- **수락한 갭이 여전히 문제로 보고됐습니다.** 앰버 "Full Load finished with issues" 배너가 초록 확인
  알림 바로 아래에 남아, 운영자가 방금 명시적으로 해결한 바로 그것을 다시 문제로 표시했습니다. 이제
  "Full Load complete — with an accepted gap"으로 표시하며 드롭된 행을 명시하고 Validation을
  가리킵니다 — 단, 모든 행이 적재됐다고는 결코 말하지 않습니다(사실이 아니므로). **진짜 실패**가 있는
  실행은 플래그가 설정돼도 경고를 유지하므로, 갭 수락이 재시도 가능한 작업을 덮을 수 없습니다.

### Changed

- **Snapshot row counts가 워터마크 패널과 어울리도록 개선했습니다.** 패널 *아래에* 전체 폭 확장으로
  매달려 테두리 있는 `ui.table`을 감싸고 자체 정렬 헤더까지 갖고 있었습니다 — 화면의 다른 어디에서도
  쓰지 않는 스타일의 두 번째 시각적 컨테이너였습니다. 테이블당 값 하나이므로, 이제 패널 안의 라벨 붙은
  행으로 위쪽 좌표들과 같은 형태로 표시되고, 우측 정렬 monospace + 천단위 구분으로 숫자가 자리를 맞춰
  한눈에 비교됩니다. 목록이 길 수 있으므로 기본 접힘은 유지합니다.

### Tests

- 변이 6개 검출. 처음에 하나가 통과했습니다 — 렌더 호출에서
  `quarantine_accepted=migration_state.accept_quarantined_rows`를 삭제하는 변이 — 다른 모든 테스트가
  플래그를 직접 넘기므로 **배선**이 미검증이었습니다. 이번 세션에서 state→render 배선 공백이 통과한 것이
  세 번째라, 두 렌더 호출을 모두 덮는 구조 단언을 넣었습니다.

## v0.1.206

### Changed

- **같은 드롭을 여덟 곳에서 알리던 것을 정리했습니다.** 3행 격리가 요약 칩, 행의 Status 배지,
  Attempts 셀, 섹션 헤더, 행별 카드, 완전성 배너, data-error 개수, 그리고 빨간 "Load failed" 박스까지
  여덟 곳에서 보고됐습니다. 이제 각 박스가 하나의 역할만 맡습니다:
  - **Attempts** 셀은 반복하지 않습니다 — 같은 행의 Status 배지가 이미 "3 dropped" 칩(hover 설명 포함)을
    갖고 있어 한 테이블 행에서 같은 사실을 두 번 말했습니다(그 외 에러는 여전히 `1 · 3 errors`);
  - 격리 섹션의 **개수 헤더**를 제거했습니다. 이 섹션은 다른 어디에도 없는 행별 상세(어느 행, 왜,
    Reload)를 보여 주고, 판정은 배너가 담당합니다;
  - 격리가 **유일한** 불완전성일 때 빨간 **"Load failed"** 박스를 숨깁니다. 배너 내용을 예외 클래스명과
    함께 빨간색으로 되풀이하며 앰버의 "나머지는 적재됨" 프레이밍과 모순됐고, 절대 적재될 수 없는 행뿐인
    실행에 "failed"는 과장입니다. 진짜 실패는 원문 그대로 계속 표시됩니다.
- **Export watermark가 통계 테이블 아래로 이동하고 컴팩트해졌습니다.** 구분선과 테이블별 진행 사이에
  있어서 진행 테이블(그리고 완료된 실행에서는 완전성 판정과 격리 상세)을 정적 참조 데이터 아래로
  밀어냈습니다. 한 번 읽는 출처 정보이므로 이제 라이브 상세 뒤에 오며, 여전히 refreshable 영역
  **밖에서** 렌더링되어 ~1.5초 폴이 행 개수 확장을 접을 수 없습니다. 고정 좌표 4개는 4개 행을 위해
  "Field"/"Value" 헤더까지 있는 정렬 가능한 2열 `ui.table`이었는데, 이제 하나의 테두리 패널 안에
  라벨이 붙은 monospace 줄로 표시되고, 식별용 요약은 헤더 줄에, 사용 불가한 좌표는 누락된 값처럼
  보이지 않도록 흐리게 처리합니다. 테이블별 스냅샷 개수는 진짜 표 형태이므로 접힌 테이블로 유지합니다.

### Tests

- 변이 4개 검출. 처음에 하나가 통과했습니다: 렌더 순서 단언이 `src.index("_live_detail()")`를 썼는데
  이는 `def` 줄에 먼저 매칭되어 두 호출을 뒤바꿔도 통과했습니다. 이제 AST로 **호출** 줄 번호를 비교하며,
  실제로 뒤바꿔 검증했습니다.

## v0.1.205

### Fixed

- **격리 헤더가 행이 아니라 테이블 수를 셌습니다.** 바로 아래 배너가 "3 rows permanently dropped"라고
  하는데 헤더는 "Quarantined rows (1)"로 표시돼, 한 화면의 두 박스가 같은 숫자를 다르게 말했습니다.
  헤더가 센 목록은 *테이블*당 한 항목(해당 테이블의 최신 메시지)입니다. 이제 행 수와 테이블 수를 구분해
  보고합니다: *"3 rows permanently dropped across 1 table — the rest of each table loaded"*.

### Changed

- **드롭된 행이 한 줄 로그가 아니라 라벨이 붙은 세 가지 사실로 읽힙니다.** 이전에는 원시 로그 텍스트
  (`quarantined row pk[id=3]: datatype limit greater than 1048576 bytes not supported for bytea`)로
  표시되고, 테이블명은 위쪽 배지에, PK는 문장 중간에 묻혀 있었습니다. 이제 앰버 카드로 표시됩니다:
  테이블명을 눈에 띄는 텍스트로, **PK를 독립된 monospace 칩으로**(소스에서 찾을 때 쓰는 실행 가능한
  핸들이므로), "dropped" 배지, 그리고 그 아래에 중복되는 `quarantined row pk[...]` 접두를 뗀 기술적
  이유. 파싱할 수 없는 메시지는 변형하지 않고 그대로 보여 줍니다.
- **Attempts 열이 그 숫자의 의미를 말해 줍니다.** `1 · 3 err`는 재시도 횟수처럼 읽히고, 그것이 *대상이
  영구히 갖지 못할 행 수*라는 힌트가 전혀 없었습니다. 이제 영구 격리 행은 `1 · 3 rows dropped`,
  그 외에는 `1 · 3 errors`로 표시합니다.
- **"Accept quarantined rows & continue" 옆의 중복 문구를 제거했습니다.** 완전성 배너의 조치 안내와
  같은 내용("소스 값을 고쳐 해당 테이블을 Reload하거나 갭을 수락")이어서 한 화면에 같은 조언이 두 번
  나왔습니다. 배너가 판정과 조치를 함께 담고 있으므로 배너 쪽을 유지합니다.

### Tests

- 변이 5개 검출 — 테이블 수 헤더 복원, 난해한 `err` 표기 복원, 비정형 메시지에서 잘못된 PK 추출 포함.

## v0.1.204

### Fixed

- **복원된 세션에서 "Accept quarantined rows & continue" 버튼이 사라졌습니다 — 완전한 막힘.**
  Full Load는 `FullLoadIncompleteError`로 끝나고 그 메시지는 운영자에게 바로 그 버튼을 쓰라고
  안내하는데, 앱 재시작 후에는 버튼이 렌더링되지 않았습니다. quarantine-only 판정이 **in-memory**인
  `ErrorLogStore`의 행을 세었기 때문에, 재시작하면 카운트가 0이 되고 판정이 `False`가 됐습니다. 다른
  복구 경로도 없습니다 — 영구 거부된 값은 재시도해도 절대 적재되지 않으므로 — 남는 것은 "Start over"
  뿐이었습니다. 이제 카운트를 **job의 chunk**에서 가져오며(job 저장소는 영속적), 구버전이 기록한 job도
  동작하도록 에러 로그 스캔으로 폴백합니다. 미완료 테이블이 있으면 override를 보류하는 가드는 그대로입니다.

### Added

- **실패가 이제 영속적인 activity log에 진단 정보를 담습니다.** activity log는 세션보다 오래 남는
  기록인데, 실패 항목 세 종류가 그것만으로는 트러블슈팅이 불가능했습니다:
  - **격리된 각 행**이 in-memory 에러 로그에만 기록되어, 재시작 후에는 *어느* 행이 손실됐는지 알 수
    없었습니다 — 개수만 남았습니다. 이제 드롭된 모든 행이 PK, 거부 이유, 그리고 나머지 행은 정상
    적재됐다는 사실을 기록합니다. 공유 헬퍼로 세 적재 경로(in-process, 샤드 워커, 단일 테이블 워커)
    전부에 배선했습니다 — 샤드 테이블은 큰 테이블이고, 수작업 확인 가능성이 가장 낮은 경우입니다.
  - **"1 of 8 table(s) did not fully load"** 는 개수일 뿐 진단이 아니었습니다. 이제 실행 요약이 영향받은
    테이블과 이유를 명시하며, 중복 제거 후 8개로 제한하고("+N more" 표기) 대규모 실행이 로그를 넘치게
    하지 않도록 했습니다.
  - **"connector X failed"** 는 원인을 말하지 않았습니다. 이제 다른 커넥터들의 상태(파이프라인의 어느
    쪽이 깨졌는지), DLQ 깊이, 테이블별 에러 수, 그리고 스택 트레이스를 볼 CloudWatch 로그 그룹
    포인터를 담습니다. 폴이 아직 진단 정보를 수집하지 못했을 때는 우아하게 축약되며, 실제로 읽지 않은
    DLQ 깊이를 보고하지 않습니다.

### Tests

- 변이 6개 검출. 처음에 하나가 통과했고 이제 덮었습니다: 커넥터 전환이 `detail=None`을 넘기는 변이 —
  다른 모든 테스트가 상세 생성 함수를 직접 호출했으므로 **배선**이 미검증이었습니다. 앞서 복원 세션
  테이블 선택 버그를 배포한 것과 같은 종류의 공백입니다.

## v0.1.203

### Added

- **Full Load 테이블에서 행이 드롭된 테이블을 표시합니다.** 격리가 발생한 테이블도 `DONE`으로 끝나므로
  Status 배지가 정상 테이블과 **동일**했습니다 — 유일한 신호는 테이블 전체 아래의 노란 패널 하나였고,
  그것은 *어느 행*인지 말해 주지 않으며 스크롤하면 사라집니다(해당 행이 다른 페이지에 있을 수도 있습니다).
  두 가지 표시를 추가했고, 둘 다 앰버색이며 hover 시 스스로 설명합니다:
  - 행의 `Done` 배지 옆 외곽선 **"N dropped"** 배지 — 툴팁이 무슨 일이 있었는지, 나머지 행은 정상
    적재됐다는 것(실패가 아니라 `DONE`), 갭을 닫는 방법(소스 값 수정 후 해당 테이블 Reload)을 설명합니다;
  - 테이블 위 상태 요약의 **"Dropped: N rows"** 칩 — 스크롤하기 전에 `Done: 8`과 같은 시야에서 손실이
    보이도록. 보고된 실행이 완벽해 보였던 바로 그 요약입니다.

  둘 다 실제로 드롭이 있을 때만 렌더링되며, 정상 실행은 변화가 없습니다.

### Tests

- 요약 칩(존재/부재/복수형), 행별 툴팁, 그리고 Quasar 슬롯 템플릿의 계약 검사를 덮었습니다 — 템플릿이
  읽는 모든 `props.row.*` 키는 행 매핑이 제공해야 합니다. 마지막 항목이 중요한 이유: 슬롯의 키가 틀리면
  **런타임에 빈 화면으로 렌더링되는데 스위트는 통과**합니다. 키 이름을 바꾸는 변이가 이제 잡힙니다.
  변이 4개 검출.

## v0.1.202

### Added

- **Validation이 타깃 부족분을 마이그레이션이 드롭한 행에 귀속시킵니다.** 행이 격리된 테이블(DSQL이
  저장할 수 없는 값)은 타깃이 부족하므로 Validation은 그냥 `MISMATCH` / "investigate"로 보고했고,
  매뉴얼은 운영자에게 *"부족분을 Full Load 에러 로그 / CDC DLQ와 교차 확인하라"*고 안내했습니다 —
  도구가 이미 갖고 있던 정보인데도 말입니다. Validation에는 격리에 대한 지식이 **전혀** 없었습니다.
  이제:
  - 부족분이 드롭된 행 수와 **정확히** 일치하면 *"Fully explained: N rows were permanently dropped
    during the migration … this deficit is expected, not new data loss"*로 표시됩니다;
  - 부족분이 **더 크면** *"Partly explained: … but N more are missing and are NOT accounted for"*로
    표시되어 조사가 필요한 부분을 정확히 지목합니다. 정확히 일치할 것을 요구하는 것이 안전장치입니다:
    4행 부족한데 1행을 드롭했다면 3행이 미해명이며, 그것을 "예상됨"으로 부르는 것이 바로 진짜 손실이
    이 검사를 통과하는 경로입니다.
  - 판정은 의도적으로 여전히 **실패**입니다. 그 행들은 실제로 없으므로, 이 귀속은 갭을 해명하는 것이지
    면제하는 것이 아닙니다 — 격리가 테이블을 `matched`로 뒤집어 손실된 데이터 위에서 컷오버를 열어
    줄 수는 없습니다.
  - 앱 재시작 후에는 테이블별 건수가 사라지므로(영속되지 않음), 부족분을 추측하지 않고 미해명으로
    보고합니다.

  건수는 Full Load 작업의 chunk(`quarantined_rows_by_table`)에서 흘러와 완성된 리포트에 한 번 부착되며,
  소스-타깃 비교는 두 데이터베이스만의 순수 함수로 유지됩니다.

### Docs

- 매뉴얼 §4.5에 Full Load가 격리한 행이 이후 변경될 때 CDC 동작을 문서화했습니다: `DELETE`는 0행에
  매칭되어 조용히 적용되고(정상 — 의도한 최종 상태가 이미 성립하며, 에러로 취급하면 멱등성이 깨짐),
  값을 1 MiB 아래로 줄이는 `UPDATE`는 싱크의 upsert로 **갭을 치유**하며, 여전히 초과하는 `UPDATE`는
  DLQ로 재격리됩니다. 두 가지 귀결도 명시: 갭은 스스로 알려 주지 않으며(Validation이 보고), 0행 delete는
  정상 재생과 구분할 수 없다(멱등성을 위한 의도적 트레이드오프).
- 매뉴얼 §5의 수작업 교차 확인 안내를 새 귀속 설명으로 교체(en/ko/ja).

## v0.1.201

### Fixed

- **행을 영구 드롭한 Full Load가 여전히 "모든 소스 행을 적재했다"고 보고했습니다.** 실제 실행에서
  보고됨: "Quarantined rows (1) — these rows were permanently dropped" 노란 박스 바로 아래에
  "Full Load complete — All 8 tables loaded every source row" 초록 박스가 있었고, 해당 테이블은
  `12 / 15`로 표시됐습니다. 원인 두 가지를 모두 수정했습니다:
  - 테이블별 `complete` 검사가 적재량 대 소스 추정치만 비교해 드롭을 보지 못했고, 추정치의 20%
    샘플링 허용오차(`information_schema` 값이 샘플 기반이라 양방향으로 어긋나므로 존재)가 15행
    테이블의 3행 부족을 조용히 흡수했습니다. 격리된 행은 추정 노이즈가 아니라 **확정된** 손실이므로,
    이제 기준값 비교보다 **먼저** 검사에 실패시킵니다 — 추정치가 아예 없을 때도 잡힙니다.
  - 그 건수가 판정까지 도달하지 못했습니다: `ChunkState`/`FullLoadTableRow`에 격리 필드가 없어
    실행 단위 요약이 **구조적으로** 볼 수 없었습니다. 엔진은 이미 드롭을 에러 로그에 기록하고 불완전
    적재로 취급하고 있었고, 이제 chunk에도 건수를 기록해 완전성 요약이 읽습니다.
- **드롭된 행이 예상된 추정치 편차로 보고될 수 있었습니다.** 기준값이 근사치일 때 개수 차이는 (정당하게)
  "counts differ from the pre-load estimate … This is expected" 정보 알림으로 표시됩니다. 격리된
  행은 결코 여기 속할 수 없으므로(샘플 추정치로는 적재 실패한 행을 설명할 수 없음) 이제 항상
  "Full Load finished with issues"로 표시되며, 테이블명과 건수가 함께 명시되고 별도의 row-count
  mismatch로 중복 보고되지 않습니다.
- **해결 안내가 해당되지 않는 컨트롤을 가리키지 않습니다.** 격리가 발생한 테이블은 `DONE`으로 끝나므로
  재시도 대상이 아닌데, 배너는 실패가 없어도 "Retry the failed tables"라고 안내했습니다. 이제 소스 값을
  고쳐 해당 테이블을 Reload하라고(또는 갭을 수락하라고) 안내하고, 실제로 실패한 테이블이 있을 때만
  재시도를 언급합니다.

## v0.1.200

### Fixed

- **Prerequisites의 가드 메시지가 우측 정렬로 표시됐습니다.** 사전검사 이후 테이블을 추가하면
  "Re-run the prerequisite checks — … was added to the selection after the checks ran…"가 오른쪽
  끝에 붙어 나타났습니다. 이 행은 원래 primary "Continue" 버튼만 담기 때문에 `justify-end`이고
  (디자인 시스템상 primary 액션은 오른쪽), 그 버튼을 **대체하는** 가드 문장이 정렬을 그대로 물려받은
  것입니다. 이제 버튼이 있을 때만 우측 정렬하고 메시지는 좌측 정렬해, 설명하는 내용 옆에서 산문으로
  읽히게 했습니다. Data Migration·Schema Conversion·Validation의 다른 `justify-end` 행도 확인했고
  모두 버튼만 담고 있어 같은 결함은 없었습니다.

## v0.1.199

### Fixed

- **복원된 세션에서는 여전히 모든 대상 테이블이 체크됐습니다.** v0.1.198은 기본값을
  `generated_node_ids`에 맞췄는데, 이 필드는 "Generate DDL for selected"를 눌러야만 설정됩니다 — 그래서
  그것 없이 Apply만 한 세션(또는 이후 Clear를 누른 세션)은 이 필드가 빈 상태로 복원되어 곧바로 "대상의
  모든 테이블" 폴백으로 떨어지며 전부 다시 체크했습니다. "Start over"가 해결해 보인 것은 새 세션이
  generated ids를 다시 채우기 때문일 뿐입니다. 이제 기본값은 Schema Conversion의 apply가 쓰는 것과 같은
  방식(`_selected_apply_names`)으로 2단계 범위를 결정합니다: 커밋된 generated ids가 있으면 그것,
  **없으면 ticked ids** — 둘 다 영속되므로 재시작을 견딥니다. 대상 존재 폴백은 둘 다 없을 때만 쓰입니다.

### Tests

- 빠져 있던 배선 검증을 추가했습니다: 호출 지점에서 `ticked_node_ids`를 제거하는 변이가 모든 테스트를
  통과했는데, 이게 바로 이 버그가 배포된 경로입니다 — 순수 헬퍼는 맞고 테스트도 있었지만 UI는 여전히
  과다 체크했습니다. 새 테스트는 화면의 `default_migration_selection(...)` 호출을 파싱해 ticked 범위를
  빠뜨리면 실패합니다. 변이 3개 검출(ticked 폴백 제거, generated보다 ticked 우선, 호출 지점 배선 해제).

## v0.1.198

### Fixed

- **"Tables to migrate"가 Schema Conversion에서 선택한 항목이 아니라 모든 테이블을 체크했습니다.**
  기본값이 "대상에 이미 존재하는 모든 테이블"이어서, 이전 실행에서 남은 테이블을 가진 대상은 그것들을
  조용히 전부 다시 선택하고 의도적인 2단계 선택을 버렸습니다 — 실제 세션에서 3개를 골랐는데 11개가
  체크되어 있다고 보고되었습니다. 게다가 요청보다 **더 많이** 마이그레이션하는 방향의 기본값이었는데,
  장시간 실행되는 적재에서는 잘못된 방향입니다.

  이제 이 세션의 Schema Conversion 선택이 기본값이 되고, 이 세션에서 생성한 것이 없을 때만
  (재연결이거나 스키마가 외부에서 적용된 경우) 대상 존재 집합으로 폴백합니다 — 그 경우 2단계 선택을
  알 수 없고, 빈 기본값은 아무 설명 없이 0개 체크된 화면을 남기기 때문입니다. 4개 호출 지점이
  `default_migration_selection()` 헬퍼 하나를 공유하므로 서로 어긋날 수 없습니다.
- **선택기 캡션이 실제 체크된 것이 아니라 기본값을 설명했습니다.** 항상 "Pre-selected: N table(s)
  already on the target"로 표시됐는데, 기본값이 Schema Conversion을 따르게 되면서 사실이 아니게
  되었습니다. 이제 실제 사전 체크 개수를 전체 대비로 보여주고 출처를 명시합니다("selected in Schema
  Conversion" vs "already on the target"). 두 집합이 다른지로 판정하므로, 재연결한 사용자에게 이
  세션에서 하지 않은 2단계 선택이라고 말하지 않습니다.

## v0.1.197

### Fixed

- **스키마 적용 중 앱을 재시작하면 해당 단계가 영원히 스피닝했습니다.** 실제 세션에서 보고됨:
  "Applying converted DDL to the target..." 진행 중에 UI를 재시작했고, 다시 연결한 뒤 스피너가
  멈추지 않고 Apply 컨트롤이 계속 잠겨 있었습니다. 적용은 in-process로 실행되고 그 job id는 의도적으로
  영속되지 않으므로, 재시작은 작업을 죽이면서 **핸들까지 잃어버립니다** — 단계는 스냅샷에서 여전히
  `IN_PROGRESS`로 복원되어(스피너를 그림) 있는데, 상태를 마무리해줄 폴 타이머는 job id가 없으면 즉시
  반환했습니다. 그래서 무엇도 이걸 해제할 수 없었습니다.

  이제 살아있는 적용 핸들이 없는 재연결은 단계를 `FAILED`로 조정하고(`DONE`이 아님: 완료를 증명하는
  리포트가 없고, 실제로 끝나지 않았으므로) 무슨 일이 있었는지 설명합니다 — 재시작 전에 생성된 객체는
  이미 대상에 있고, "Skip if exists"로 재실행하면 기존 객체를 건드리지 않고 나머지를 마칩니다. job id를
  여전히 들고 있는 **진짜 진행 중인** 적용은 그대로 둡니다. 4단계(Validation)에는 이미 있던 조정이
  2단계에는 없었습니다.

### Changed

- **일괄 Apply가 이제 위쪽 Generated DDL 목록에 대한 액션으로 읽힙니다.** 이 카드는 목록 아래에 있고
  제목이 문자 그대로 "Apply to target" — 각 행의 개별 버튼과 같은 세 단어 — 이어서 별개 기능처럼
  보였고, 안내문이 "…in the Generated DDL list above"로 두 번이나 위를 가리켜야 했습니다. 이제 카드
  제목은 "Apply generated DDL to target"이고, 본문이 실시간 개수로 범위를 명시하며("Applies the 7
  objects from the Generated DDL list above"), 버튼도 무엇을 적용하는지 이름을 밝힙니다
  ("Apply all 7 generated objects to target" — 범위가 모호했던 "Apply all to target (7)" 대체).
  범위가 객체 1개일 때는 개별 적용 안내문을 생략합니다 — 버튼이 이미 하는 일을 지시할 뿐이므로.

### Docs

- `CLAUDE.md`: UI가 **표시하는** 버전은 `pyproject.toml`이 아니라 설치된 패키지 메타데이터
  (`importlib.metadata`)에서 온다는 점을 기록했습니다 — editable 설치는 코드 편집은 즉시 반영하지만
  버전은 갱신하지 않으므로, 버전 범프 후 재시작 전에 **`uv sync`**(`uv lock`만으로는 부족)가 필요합니다.
  이 문제로 로컬 UI가 6개 릴리스 뒤처져 있었습니다.

## v0.1.196

### Fixed

- **대상 PK 조회가 실제 Aurora DSQL에서 모든 테이블의 모든 컬럼을 반환했습니다.**
  v0.1.192에서 추가한 `target_primary_key_columns()`가 `pg_index.indkey` 전체를 unnest했지만,
  실제 키는 앞쪽 `indnkeyatts`개뿐이고 나머지는 인덱스의 비-키 stored/included 컬럼입니다. DSQL에서는
  이것이 예외 상황이 아닙니다: 모든 primary index가 테이블의 남은 컬럼을 payload로 싣고 있어서, 11개
  테이블 스키마에서 `indnatts`가 최대 14인데 `indnkeyatts`는 전부 1이었고, 이 함수는
  `information_schema.key_column_usage`와 **11개 중 11개** 테이블에서 불일치했습니다.

  결과는 v0.1.192의 의도와 정반대였습니다: 전체 컬럼 목록은 적용된 복합 키와 결코 같아질 수 없으므로,
  데이터가 있는 대상에 키가 변경된 append는 **모두 거부**되고 터무니없는 "실제 PK"가 메시지에 인용될
  상황이었습니다. unnest를 `indnkeyatts`로 제한해 수정했고, 같은 클러스터로 재검증해 11/11 일치,
  없는 테이블은 여전히 `None`을 반환합니다.

  라이브 클러스터(`ap-northeast-2`)에 **읽기 전용**으로 검증: `unnest … WITH ORDINALITY`,
  `JOIN LATERAL`, `pg_index.indisprimary/indkey/indnkeyatts`, `pg_table_is_visible`,
  `pg_attribute`가 모두 DSQL에서 동작하며, `indkey`가 `'2 1'`인 실제 2-키 인덱스가 컬럼을
  **인덱스 순서**로 반환함을 확인했습니다 — 복합 키 전략이 의존하는 바로 그 보장입니다.

### Tests

- `_PkCursor` 더블이 미리 정해둔 PK를 그대로 돌려주는 대신 쿼리의 키 컬럼 제한을 실제로 반영합니다.
  즉 statement에 `indnkeyatts`가 없으면 stored 컬럼까지 반환해 라이브 클러스터의 형태를 재현합니다.
  새 테스트 2개(payload 제외, 복합 키 순서 유지 + payload 제거)는 제한을 없애면 실패합니다. 이전
  fake로는 실제 모든 테이블에서 틀린 함수를 두고도 2394개가 전부 통과했습니다.

## v0.1.195

### Tests

- **Full Load 확인 다이얼로그를 실제로 열어서 검증합니다.** v0.1.194의 알림은 순수 헬퍼와 클로저
  구조 검사로만 덮여 있었습니다 — 다이얼로그가 Start 핸들러 안에서 지연 생성되기 때문입니다. 이제
  실제로 구동합니다: NiceGUI의 `context.client`(Context 인스턴스의 읽기 전용 프로퍼티)와 다이얼로그
  직전의 `run.io_bound` 대상 프로브를 패치하고, 캡처한 Start 핸들러를 await한 뒤 렌더된 텍스트와
  버튼 라벨을 단언합니다 — 테이블 이름과 "데이터 손실 없음" 설명을 담은 알림, 그리고 재생성이 없을
  때의 기존 `"Confirm and start"` 경로. 두 변이(알림 제거, 버튼 라벨 미변경) 모두 소스 텍스트가
  아니라 렌더 결과로 잡힙니다.

## v0.1.194

### Fixed

- **Full Load 확인 다이얼로그가 스키마를 재생성할 테이블을 이제 알려줍니다.** v0.1.193은 적용된
  PK가 소스와 다를 때 빈 대상을 재생성하는데, 그 판단이 확인 다이얼로그**보다 나중에** 엔진 안에서
  일어났습니다. 그래서 다이얼로그는 `"Confirm and start"`만 표시하고 테이블이 드롭·재생성된다는
  사실을 전혀 언급하지 않았습니다. 잃는 것은 없지만(대상이 비어 있고, DDL도 Schema Conversion에서
  이미 승인한 것), Schema Conversion 외부에서 대상 테이블에 손으로 가한 변경은 대체되므로 실행
  전에 알려야 합니다. 이제 다이얼로그가 해당 테이블을 정보 알림으로 나열하고 버튼을
  `"Recreate and load"`로 표시합니다. **데이터가 있는** 테이블은 영향이 없고 기존의
  Append / Drop & reload 선택(파괴적 라벨과 빨간 버튼)을 그대로 따릅니다.

### Added

- `schema_recreate_tables()` — 적재가 PK를 재생성할 빈 대상을 알려주는 순수 헬퍼. 다이얼로그와
  엔진이 같은 집합을 보게 합니다.

### Tests

- 알림 헬퍼(빈 대상의 키 변경, 데이터 보유 테이블 제외, 변환/인벤토리 없을 때 침묵)와, 그 목록이
  파라미터로 다이얼로그에 전달되어 클로저에 잡히는지 확인하는 구조 검사를 덮었습니다. 마지막
  테스트가 존재하는 이유: 이 알림을 처음엔 다이얼로그 클로저 안에서 `conv_state`/`inventory`를
  읽도록 작성했는데 그 스코프에 없는 이름이라, **Start 클릭마다 `NameError`가 발생**하면서도
  스위트는 전부 통과했을 것입니다(다이얼로그를 여는 테스트가 없으므로). 그 결함 복원을 포함해
  4개 변이가 잡혔습니다.

## v0.1.193

### Fixed

- **변경된 primary key를, 대상의 현재 형태에 append하는 대신 스키마를 다시 생성해서 반영합니다.**
  v0.1.192는 "충돌할 것이 없다"는 근거로 빈 대상의 적재를 허용했는데, 행 충돌에 대해서는 맞지만
  핵심을 놓쳤습니다: PK 변경은 **스키마** 변경이고, append로는 기존 테이블에 키를 소급 적용할 수
  없습니다. 따라서 원래의 단일 컬럼 키를 그대로 가진 빈 대상은 모든 행을 받아들이고 성공으로
  보고했습니다 — 핫 파티션을 피하려고 Composite key 전략을 고른 사용자가 옛 방식으로 키가 잡힌
  테이블을 얻고, 그것도 이미 데이터가 채워진 상태여서 파괴적 재적재만이 해결책이 되는 상황입니다.
  잘못된 형태로 데이터를 조용히 적재하는 것은 거부하는 것보다 나쁩니다.

  적용된 DDL이 다른 키를 요구하고 대상이 **비어 있으면** 이제 replace 경로로 승격됩니다: 적용된
  DDL로 대상을 다시 생성하고(파괴되는 것이 없음) plain `INSERT`로 적재하므로, 선택한 키가 구조적으로
  보장됩니다. **데이터가 있는** 대상은 v0.1.192와 동일합니다 — 실제 키를 기준으로 판정하고 불일치
  시 거부합니다(그곳에서의 `DROP`은 사용자가 동의하지 않은 데이터를 파괴하므로). 거부 메시지는 이제
  실제로 사용 가능한 해결책을 제시합니다: 평시에는 `Drop & reload`, sink가 스트리밍 중이면 테이블
  재생성이 불가능하므로 "먼저 CDC를 중지하라"로 안내합니다.
- **샤딩된 적재가 잘못된 컬럼으로 skip 필터를 걸었습니다.** 샤딩은 *소스* PK를 기준으로 결정되므로
  단일 정수 `id`를 가진 테이블은 *대상* 키가 복합 `(leading, id)`여도 샤딩됩니다 — 그런데 샤드
  워커는 `key_columns`를 아예 전달하지 않았습니다. importer가 소스 키로 폴백해, 대상이
  `(leading, id)`로 키가 잡힌 상태에서 `WHERE (id) IN (…)`으로 필터링했고, `id` 단독은 대상에서
  유일하지 않으므로 **다른 행에 매칭되어 기록되지 않은 소스 행을 건너뛸 수** 있었습니다. 샤드 임계값
  (기본 100만 행) 이상의 테이블만 해당되며, 이는 수동으로 검증할 가능성이 가장 낮은 적재입니다.
  이제 샤드 워커가 대상 키를 전달하고, 키가 동일할 때는 소스 키 폴백을 유지합니다.

### Tests

- 빈 대상의 스키마 재생성(옛 키를 가진 경우 포함), CDC 공존 append와 그 구분된 거부 문구, 두 가지
  샤드 워커 키 경로를 덮었습니다. 재생성 승격 제거, 데이터 보유 대상에 적용(파괴적), 라이브 sink
  하에서 적용, 샤드 키 누락을 포함해 6개 변이가 잡혔습니다.

## v0.1.192

### Fixed

- **권장 방식인 Composite key 전략을 적용한 테이블을 빈 대상에 적재할 수 없었습니다.** Schema
  Conversion에서 "Composite key"(도구 자신이 핫 파티션 회피책으로 권하는 방식)를 고르고 적용한
  뒤 첫 Full Load를 돌리면 *"configured with a changed primary key … Load it fresh (Drop &
  reload)"*로 해당 테이블이 실패했습니다. 가드는 append라면 "대상이 아직 원래 키를 갖고 있을
  것"이라고 가정했지만, Schema Conversion이 방금 복합 키를 적용했으므로 대상은 실제로 그 키를
  갖고 있었습니다. 안전한 적재를 위험하다고 오판해 거부한 것입니다.

  게다가 오류가 지시한 해결책에 도달할 수 없었습니다. "Drop & reload" 선택지는 이미 데이터가 있는
  테이블에만 렌더링되고, replace 집합도 바로 그 집합에서 *파생*되므로 — 빈 대상에서는 고를 방법이
  없었습니다. **Full load + CDC**는 더 심각했습니다: 이 경우 append 경로가 강제되므로(DROP은
  라이브 sink와 경쟁하게 됨) 아예 어떤 경로도 없었습니다.

  이제 Full Load는 가정하지 않고 라이브 대상을 기준으로 키를 판정합니다: **빈 대상**은 적용된
  키로 적재하고(충돌할 대상이 없으며, 소스 키로 유일한 행은 그 키를 포함하는 복합 키에서도 유일함),
  **데이터가 있는 대상**은 카탈로그에서 읽은 *실제* PK와 비교해 일치하면 그것을 사용합니다. 대상이
  진짜로 다른 키를 가졌을 때(실제 키를 메시지에 명시), 또는 키를 아예 읽을 수 없을 때는 여전히
  거부합니다("알 수 없음"을 안전으로 취급하지 않습니다). 대상 키가 소스 키와 같은 테이블은 영향이
  없고 대상 조회도 발생하지 않습니다.

### Added

- `target_primary_key_columns()` — 대상 테이블의 실제 PK 컬럼을 키 순서대로 반환하는 읽기 전용
  카탈로그 조회(스키마·테이블명은 바인드 파라미터로 전달). "판정 불가"는 `None`이며, 호출자는 이를
  안전하지 않음으로 취급해야 합니다.

### Tests

- append 키 판정의 모든 분기(빈 대상, Full load + CDC, 일치하는 데이터 보유 대상, 옛 키를 가진
  대상, 읽을 수 없는 키, 그리고 대상을 조회하지 않음을 단언하는 키 동일 경로)와 새 조회의 키 순서·
  비정규화 이름 처리·인젝션 안전성·불명 경로를 덮었습니다. 옛 일괄 거부 복원과 불명 키를 일치로
  취급하는 변이를 포함해 8개 변이가 각각 잡혔습니다.

## v0.1.191

### Fixed

- **Data Migration 테이블 선택기가 너무 일찍 잠기고, 그 해제 방법도 막다른 길이었습니다.**
  전제조건 체크가 실행되는 순간 잠겼는데 — 체크는 *미리보기*일 뿐 확정이 아니므로, 어떤 마이그레이션도
  시작하기 전에 대상 범위가 잠겨버렸습니다. 게다가 잠금 툴팁은 "마이그레이션할 테이블을 바꾸려면
  체크를 다시 실행하세요"라고 안내했지만, 재실행은 같은 집합을 다시 고정하므로 Start over 외에는
  빠져나갈 길이 없었습니다. 이제 선택기는 되돌릴 수 없는 무언가에 실제로 커밋되기 전까지 편집
  가능한 상태로 유지되며, 각 잠금은 자신의 원인과 해제 방법을 설명합니다:
  - 이 집합으로 Full Load가 실행됨 (해제: Start over);
  - CDC가 스트리밍 중이라 소스 커넥터의 테이블 목록이 고정됨 (해제: CDC 중지);
  - CDC 인프라가 배포되었거나 배포 중임 — 각 테이블의 Kafka 토픽 파티션은 토픽 생성 시점에
    확정되므로, 이후에 추가된 테이블은 영원히 단일 파티션으로 스트리밍됩니다 (해제: CDC 인프라 삭제).
    이 잠금은 MSK 생성이 Full Load와 겹치는 ~15-20분 구간을 보호하며, 이전에는 무방비였습니다.
- **체크 이후에 추가된 테이블이 Full Load 전체를 조용히 실패시킬 수 있었습니다.** 전제조건
  리포트는 그것이 커버한 선택보다 오래 살아남습니다(아무것도 지우지 않고, 이제 선택기는 편집
  가능하므로). 이후 추가된 테이블은 대상 스키마 검사를 받은 적이 없으며, 테이블 하나의 실패가 작업
  전체를 실패시킵니다. 이제 Run 버튼은 검사되지 않은 테이블 이름과 함께 차단되고, Prerequisites
  패널에도 일치하는 알림이 표시되며, 체크를 다시 실행할 때까지 유지됩니다. 테이블 제거는 갭으로
  간주하지 않습니다 — 그 경우 리포트가 상위집합이므로 여전히 선택된 모든 것이 이미 검사되었습니다.

### Tests

- 지금까지 커버리지가 전혀 없던 테이블 선택기 잠금에 테스트를 추가했습니다: 모든 커밋 상태에서의
  순수 `selection_lock_reason`(리포트만 있을 때는 편집 가능; 실행 중/완료된 Full Load, 라이브
  CDC, 배포됨/배포 중인 CDC 인프라로 인한 잠금; Full-load-only 실행이 무관한 CDC 스택으로 얼지
  않도록 스코프됨), 원인별 사유를 담은 렌더된 잠금 툴팁, 그리고 비대칭 `prereq_scope_gap`(제거는
  괜찮고 추가는 차단). 모든 테스트를 변이 테스트로 확인했습니다 — 옛 조기-잠금 재도입을 포함한 9개
  변이가 각각 잡혔습니다.

## v0.1.190

### Fixed

- **Edit 모드의 Copy 버튼이 편집 전 DDL을 복사했습니다.** 에디터 헤더가 에디터 생성 시점의 DDL
  문자열을 캡처해서, 수정을 입력한 뒤 "Copy Target DDL"이 원본을 돌려줬습니다 — 긍정 "복사됨"
  토스트와 함께 — 반면 "Apply to target"은 편집본을 보냈습니다. 같은 버튼 줄이 서로 어긋난 것입니다.
  `_render_copy_ddl_button`이 이제 클릭 시점에 읽는 콜러블을 받고, 에디터 헤더가 편집 버퍼를 읽는
  콜러블을 넘깁니다. 브라우저로 확인: 입력 후 복사하면 편집본이 나옵니다.

### Tests

- **코드 리뷰가 변이 테스트로 찾아낸 5개 공백을 메웠습니다** — 테스트가 렌더 결과가 아니라
  `inspect.getsource(...)` 문자열을 검사하고, `_NotesUi`/`_DdlPaneUi` 더블이 `props()`/
  `classes()`/`on_click`을 버려서, 회귀가 나도 스위트가 통과하던 동작들입니다. 각각 변이를 다시
  돌려 잡히는 것을 확인했습니다:
  - 변환 노트 톤 반전(진짜 `LOSS`가 차분한 sky-blue, 선택적 권장이 중립 회색 — 이 시리즈가
    고치려던 심각도 역전);
  - 권장 배지를 `negative`로(빨간 조언);
  - `dialog.open()` 삭제 / 렌더 가드 반전 / 확대 핸들러 raise(확대 기능 전체가 무동작);
  - `current`를 생성 DDL로 되돌림(저장한 편집이 화면에서 사라지는데 Apply는 여전히 편집본 전송);
  - 인라인 `.ddl-pane` 높이 규칙 삭제(비교 패널이 CodeMirror 256px 기본값으로 복귀).
  `_NotesUi`와 `_DdlPaneUi` 더블이 이제 카드-배지 짝, 에디터 클래스, 버튼 클릭, 다이얼로그 열림을
  기록하므로, 소스 텍스트가 아니라 실제 렌더를 검증합니다.

## v0.1.189

### Changed

- **공개된 ECR Public 기본값이 `0.1.188`을 가리킵니다.** 두 리전 ECR(`ap-northeast-2`,
  `us-east-1`)과 ECR Public 모두 `0.1.188`을 갖고 있으며, 신규 배포가 사용하는 익명 pull 경로까지
  확인했습니다.

## v0.1.188

### Fixed

- **Schema Conversion의 노트 카드가 Evaluation 결과와 같은 스타일이 되었습니다.** 각 변환 경고와
  권장사항이 색 지정 없는 `border`를 써서 Tailwind 기본값인 거의 검정으로 렌더됐습니다 — 이 앱의
  카드가 아니라 테두리 친 표 셀처럼 읽혔고, 선택적인 권장사항에 Evaluation이 `UNSUPPORTED` 항목에
  두르는 것보다 더 진한 선을 그렸습니다. 이제 두 화면이 같은 틴트 표면과 대응하는 `*-200` 테두리를
  씁니다 — 실제 갭은 중립 회색, 조언은 차분한 sky 톤(Evaluation이 쓰는 것과 같은 짝), `rounded-md`
  라운딩과 같은 여백까지 동일합니다. 두 화면을 함께 묶는 테스트를 추가해, 한쪽 스타일을 바꾸면 다른
  쪽이 뒤처졌다는 사실이 드러나게 했습니다.

## v0.1.187

### Changed

- **공개된 ECR Public 기본값이 `0.1.186`을 가리킵니다.** 새로 clone한 사용자가 이미지를 빌드하지
  않고도 코드 에디터 기반 DDL 비교와 정렬된 Bedrock 기본값으로 배포됩니다. 두 리전 ECR
  (`ap-northeast-2`, `us-east-1`)과 ECR Public 모두 `0.1.186`을 갖고 있습니다.

## v0.1.186

### Changed

- **확대한 DDL이 화면을 다 덮는 대신, 내용 크기에 맞춘 다이얼로그로 본문 위에 열립니다.** 최대화는
  1440x900 화면을 다 덮으면서 정작 **가장 클 때도 약 1060x800**만 필요한 패널을 보여줬고(실제
  소스로 측정한 최장 줄 144자, 최장 DDL 29줄), 뒤 페이지가 사라져 비교 화면이 놓여 있던 문맥도
  함께 잃었습니다. 이제 다이얼로그 폭은 `min(1100px, 92vw)`이고 높이는 DDL에 따라
  `min(44rem, 74vh)`까지 늘어납니다 — 29줄 객체는 679px, 4줄 객체는 160px, 둘 다 잘리지 않습니다.
  이를 가능하게 하는 것이 래퍼의 `height: auto`입니다 — 없으면 CodeMirror가 256px로 고정되어 길이와
  무관하게 모든 DDL이 같은 높이가 됩니다.

## v0.1.185

### Added

- **각 DDL 패널을 전체 화면으로 확대할 수 있습니다.** 비교 화면은 좌우 분할이라 각 패널이 창의
  절반만 쓰는데, 실제 소스로 측정해보니 **18개 테이블 중 14개가 그 폭에 담기지 않는 줄**을 갖고
  있었고 4개는 패널 높이를 넘었습니다. 둘 다 스크롤은 되지만, 144자짜리 `CHECK` 제약을 절반 폭
  창구로 읽는 일이 바로 운영자가 여기서 검토하는 대신 DDL을 에디터로 복사해 나가게 만드는 이유
  입니다. 각 패널의 복사 버튼 옆 확대 아이콘이 그 DDL을 최대화 다이얼로그로 엽니다 — 전체 폭,
  약 82vh 높이, 같은 방언 하이라이팅, 읽기 전용. 패널을 더 높이는 대신 전체 화면인 이유는 제약이
  **폭**이기 때문입니다. 옵트인이므로 이미 잘 담기는 객체에서는 기본 2패널 화면이 그대로입니다.
  Edit 모드에는 의도적으로 넣지 않았습니다 — 다이얼로그는 읽기 전용이고, 편집 중인 에디터 옆에
  두면 닫으면 버려지는 복사본에 편집을 유도하게 됩니다.

## v0.1.184

### Fixed

- **DDL 에디터가 어느 쪽을 편집하는지 알려줍니다.** **Edit**를 누르면 헤더 밴드가 둘 다 사라져
  아무 이름 없는 코드 박스만 남았습니다 — 소스 패널은 설계상 읽기 전용이므로, source 대 target이
  핵심인 화면에서 "내가 지금 어느 쪽을 고치는가"는 당연한 의문이었습니다. 이제 에디터가 읽기 전용
  비교와 **같은 `Target — Aurora DSQL` 헤더 밴드**를 복사 버튼과 함께 갖고, `Editing` 배지도 그
  밴드 위 제목 옆으로 옮겼습니다. 타깃 헤더만 전체 폭으로 표시합니다 — 소스는 화면에 없어 혼동할
  대상이 아니고, 함께 표시하면 소스도 편집 가능하다는 오해를 줍니다. 헤더는 이제 공유 헬퍼 하나라
  두 모드가 어긋날 수 없습니다.
- **에디터가 비교 패널과 같은 처리를 씁니다.** 기존에는 범용 `SQL`로 하이라이팅되고 줄바꿈이
  켜져 있어서, 옆 패널(`PostgreSQL`, 줄바꿈 없음)과 같은 DDL이 다르게 읽혔습니다. 이제 둘 다 타깃
  방언을 쓰고 한 논리적 줄을 한 줄로 유지합니다.

## v0.1.183

### Changed

- **Schema Conversion의 DDL 비교가 양쪽 모두 실제 코드 에디터가 되었습니다.** 기존에는 두 DDL을
  줄 단위로 정렬해 보여주는 수작업 diff 표였는데, 줄이 길어지면 무너졌습니다 — `break-all`로
  줄바꿈하면서 토큰 중간을 잘라 `ENUM` 목록이 `'cancel` / `led')`로 쪼개졌고, 한 논리적 줄이 여러
  행을 차지하면서 애초에 그 표가 제공하려던 좌우 정렬이 오히려 어긋났습니다. 이제 각 패널은 NiceGUI
  내장 CodeMirror이며, 표에는 없던 것들을 함께 얻습니다 — **방언별 실제 SQL 하이라이팅**(왼쪽
  MySQL, 오른쪽 PostgreSQL이라 백틱 식별자와 이중 따옴표 식별자가 각각 올바르게 렉싱됨), 줄 번호,
  코드 폴딩, 그리고 깨끗한 줄로 복사되는 텍스트 선택. 긴 줄은 한 줄로 유지되고 마크다운 코드
  블록처럼 가로 스크롤됩니다.
  - 포기한 것은 줄 단위 대응입니다. 각 패널이 1행부터 시작하므로 바뀐 줄이 상대 줄 옆에 물리적으로
    놓이지 않습니다. 이 패널은 객체 하나의 DDL을 담고, 아래 변환 노트가 이미 무엇이 바뀌었는지
    (제거된 외래 키, async 인덱스, 재매핑된 타입) 명시하므로, 그 대응은 행 위치로 추측하는 대신
    말로 서술됩니다.
  - 패널은 `readonly`가 아니라 `disable`입니다. NiceGUI의 CodeMirror에는 readonly prop이 없고
    넘겨도 조용히 무시되므로, 비교 화면이 편집 가능한 상태로 남아 있었습니다 — 사용자가 타이핑하면
    다음 렌더에서 사라지는데 **Apply to target**은 편집 전 DDL을 그대로 보냈습니다. 편집은 여전히
    **Edit** 버튼 뒤의 자체 모드에서 하고 Apply는 그 버퍼를 보냅니다. 둘 다 브라우저로 종단
    검증했습니다.
  - 기존 뷰의 diff 엔진(`diff_ddl_lines`, `DiffRow`, `DiffKind`, 셀 렌더러와 `DIFF_*` 디자인
    토큰)은 다른 호출자가 없어 제거했습니다 — 순 139행 감소.

## v0.1.182

### Changed

- **공개된 ECR Public 기본값이 `0.1.181`을 가리킵니다.** 새로 clone한 사용자가 이미지를 빌드하지
  않고도 정렬된 Bedrock 기본값과 Sonnet 5로 배포됩니다. 두 리전 ECR(`ap-northeast-2`,
  `us-east-1`)과 ECR Public 모두 `0.1.181`을 갖고 있습니다.

## v0.1.181

### Fixed

- **기본 설정으로 배포하면 AI Assist가 `AccessDenied`로 실패했습니다.** CloudFormation 템플릿의
  `BedrockModelId` 기본값은 `us.anthropic.claude-sonnet-4-6`인데 앱 자체 기본값은
  `global.anthropic.claude-sonnet-4-6`이었습니다. 태스크 역할의 `bedrock:InvokeModel` 범위는
  템플릿 값에서 **파생**되지만, Connect 폼의 Model ID를 비워 두면 앱은 *자기* 기본값으로
  호출합니다 — 그래서 기본 배포는 정책이 허용하지 않는 프로필을 호출했고, "Verify AI access"는
  두 기본값이 어긋난 문제를 IAM 정책 결함처럼 보이게 하는 권한 오류를 냈습니다. 두 값이 어긋날 수
  없다는 것과 기본값이 `AllowedValues`에 포함된다는 것을 테스트로 고정했습니다.
- **AI Assist를 켠 뒤에는 `BEDROCK_MODEL_ID`가 폼에 반영되지 않았습니다.** prefill이 설정 *전체*를
  깨끗한 `AiAssistConfig()`와 비교했기 때문에, Enable 스위치를 켜기만 해도 값이 달라져 이후 모든
  렌더에서 seed가 조용히 건너뛰어졌습니다 — IAM은 배포 값으로 범위가 잡혀 있는데 앱은 내장 기본값을
  쓰는 상태가 됩니다. 이제 필드별로 검사합니다: 모델 ID는 아직 내장 기본값일 때, 리전은 설정되지
  않았을 때만 seed하며, 사용자가 입력한 값은 절대 덮지 않습니다.

### Changed

- **기본 모델이 Claude Sonnet 5**(`global.anthropic.claude-sonnet-5`)가 되었고 Opus 5도 함께
  제공합니다. 실제로 검증했습니다 — 프로필이 `ACTIVE`이고 `ap-northeast-2`에서 호출이 성공하며,
  템플릿이 파생하는 IAM 범위(`inference-profile/global.anthropic.claude-sonnet-5` +
  `foundation-model/anthropic.claude-sonnet-5`)가 실재하는 모델로 연결됩니다.
- **이제 `global.` 추론 프로필만 제공합니다.** `us.` 계열은 `us-east-1` / `us-east-2` /
  `us-west-2`에서만 동작하고 그 밖에서는 실패하는데, `global.`은 그 세 리전에서도 동작합니다 —
  `us-east-1`, `us-west-2`, `ap-northeast-2`에서 확인했습니다. 선택지가 아니라 함정이었고, 애초에
  템플릿 기본값이 앱과 어긋난 원인도 지역 접두어가 둘이었기 때문입니다. 저장소 어디에도 `us.`
  모델 ID가 남아 있지 않으며, 배포 가이드·매뉴얼(EN/KO/JA)과 README도 함께 갱신했습니다.

## v0.1.180

### Fixed

- **같은 화면에서 한 객체 종류를 두 가지로 부르지 않습니다.** 상단 집계는 `3 Routines`인데 아래
  목록과 차트는 바로 그 객체들을 **Stored procedures**와 **Functions**로 나눠 보여줬습니다 — 존재
  하지 않는 헤딩의 개수를 세게 만든 셈입니다. MySQL은 실제로 둘을
  `information_schema.ROUTINES`로 묶으므로 인벤토리 필드명은 정확합니다. 평가 쪽이 나누는 이유는
  DSQL이 둘을 다르게 다루기 때문입니다(`LANGUAGE SQL` 함수는 살아남을 수 있지만 plpgsql은 불가).
  이제 집계가 목록의 어휘를 씁니다 — `2 Stored procedures · 1 Functions`. 서브타입을 정말 알 수
  없을 때만 `Routines`로 표시하고, 개수가 0인 종류는 타일을 만들지 않습니다.
- **차트 축이 원시 enum 값을 보여줬습니다.** UI 차트와 HTML 내보내기 차트 모두 막대를
  `PROCEDURE` / `FUNCTION`으로 표시하면서 바로 아래 목록 헤딩은 `Stored procedures`였습니다 —
  같은 불일치가 한 줄 아래에 있었던 것입니다. 라벨 맵을 UI에서 `core/assessor.py`
  (`KIND_LABELS`)로 옮겨, 목록 헤딩·두 차트·집계가 모두 하나의 출처를 읽습니다. UI가 복사본이
  아니라 같은 객체를 갖는다는 것도 테스트로 고정했습니다.

## v0.1.179

### Changed

- **공개된 ECR Public 기본값이 `0.1.178`을 가리킵니다.** 이 이미지는 새로 `git clone`한 사용자가
  아무것도 빌드하지 않고 배포하는 대상인데, 11개 릴리스 동안 `0.1.167`에 고정돼 있었습니다 —
  즉 신규 배포에는 `0.1.168` 이후의 Evaluation 개선이 하나도 포함되지 않았습니다. 두 리전 ECR
  (`ap-northeast-2`, `us-east-1`)과 ECR Public 모두 이제 `0.1.178`을 갖고 있습니다.

## v0.1.178

### Changed

- **접힌 객체 행이 대표 배지 하나 대신 카테고리별 라벨 배지를 갖습니다.** 대표 배지는 가장 심각한
  분류만 말하고 나머지에 침묵했기에, `Unsupported`로 표시된 행이 6개 항목을 숨기면서 그중 4개는
  단순 검토, 1개는 선택적 조언인 경우가 있었습니다 — 대부분이 막히지 않았는데 객체 전체가 막힌
  것처럼 보였습니다. 이제 각 행이 `1 Unsupported · 4 Review needed · 1 Recommended`를 색 배지로
  보여줍니다(빨강, 호박, 그리고 조언이 카드 안에서 쓰는 차분한 info-blue). 숫자만 두지 않고 라벨을
  유지하므로 심각도가 색에만 의존하지 않습니다 — 그러지 않으면 모노크롬 스크린샷이나 색맹 독자는
  차트 legend를 찾아야 합니다. 첫 배지는 기존 대표 배지가 보여주던 분류이므로 행은 여전히
  심각한 것부터 읽히고, 이를 대체한 별도의 회색 요약 줄은 사라졌습니다.

### Fixed

- **클러스터 수준 항목이 `concerns` 도입 이전 스타일로 렌더되고 있었습니다.**
  `Database / cluster-level` 행(다중 소스 데이터베이스, 테이블 수 한계)이 **Risk** /
  **Recommendation** 문단을 그대로 보여주는 반면 옆의 모든 테이블은 라벨 카드 스타일을 써서,
  목록의 한 행만 다른 앱처럼 보였습니다. 원인은 스타일이 아니라 데이터였습니다 — inventory 수준
  검사는 `concerns`를 채우는 집계를 거치지 않고 `AssessmentItem`을 직접 만들면서 그 필드를 비워
  두었습니다. 이제 자신의 발견을 concern으로 담으므로, 다른 테이블과 동일한 카테고리 배지·세로
  스파인·Risk/Recommendation 패널을 갖습니다. 텍스트·HTML 내보내기도 같은 목록을 렌더하므로 함께
  개선됩니다. `AUTO` 객체만 concern이 없을 수 있다는 리포트 전체 불변식도 테스트로 고정했습니다.

## v0.1.177

### Changed

- **접힌 객체 행이 배지가 숨기던 항목 구성을 함께 보여줍니다.** 헤더 배지는 *대표* 분류만 말하고
  나머지에 대해서는 침묵합니다. 실제 소스로 측정했을 때 18개 테이블 중 16개가 배지 하나 뒤에
  혼합 구성을 갖고 있었고(대개 진짜 갭 + `AUTO_INCREMENT` 권장사항), `Unsupported`로 표시된 행이
  6개 항목을 숨기면서 그중 4개는 단순 검토, 1개는 선택적 조언인 경우도 있었습니다. 대부분이
  막히지 않았는데도 객체 전체가 막힌 것처럼 보였습니다. 이제 각 행에
  `1 Unsupported · 3 Review needed · 1 Recommended`가 붙습니다 — 바로 위 kind 그룹 헤더가 이미
  쓰는 `N Label · M Label` 표기와 같고, 조언 항목은 카드 안의 배지와 같은 단어인 `Recommended`로
  셉니다. 배지를 그대로 반복하게 되는 경우(대표 분류의 단일 항목, 또는 문제 없는 객체)에는
  표시하지 않습니다.
- **객체 단위 effort 배지가 접힌 행에서 사라졌습니다.** 이 배지는 객체 전체를 설명하는데 행은 이제
  항목 구성을 요약하며, `SIMPLE` 하나와 `SIGNIFICANT` 하나는 평균을 내도 쓸모 있는 숫자가 되지
  않습니다. 각 항목은 펼치면 여전히 자기 견적을 갖고 있고, 스키마 전체 분포는 목록 위 요약에
  그대로 남아 있습니다.

## v0.1.176

### Changed

- **작업량(effort) 배지가 모든 곳에서 같은 중립 외곽선으로 표시됩니다.** 기존에는 요약 행만
  녹/호박/적 램프로 레벨별 색을 입혔고, 객체 행과 항목 카드는 같은 값을 회색으로 그렸습니다 —
  하나의 값에 두 가지 표현이었습니다. 게다가 이 램프는 잘못된 신호입니다. 이 화면에서 램프는
  *호환성*을 뜻하며(차트, 분류 배지, Risk/Recommendation 패널이 모두 사용), 작업량은 심각도가
  아니라 시간의 순서 척도입니다. 색을 입히면 그 의미가 희석되고, 객체 행에서 충돌합니다 —
  호박색 `Review needed` 옆에 호박색 `effort: MEDIUM`, 빨간 `Unsupported` 옆에 빨간
  `effort: SIGNIFICANT`가 놓였습니다. 이제 세 곳이 상수 하나를 공유하므로 색은 호환성 전용으로
  남고, 다시 갈라질 수 없습니다.

## v0.1.175

### Changed

- **작업량(effort) 요약이 리포트 헤더에서 객체 목록 옆으로 이동했습니다.** 기존에는 분류 행 바로
  아래, 즉 분류 기준으로 나뉜 차트 위에 있었습니다 — 차트가 아무것도 말하지 않는 요약이 차트의
  근거가 되는 요약과 나란히 놓여 있던 셈입니다. 더 나쁜 것은 두 행이 똑같이 생겼는데 합계가
  달랐다는 점입니다(`SIMPLE 1 · MEDIUM 3 · SIGNIFICANT 2` = 6인데 객체는 8개). 필수 작업이 없는
  객체 — 전부 `AUTO`이거나, v0.1.174부터는 권장사항만 있는 객체 — 는 작업량 견적이 없어 어느
  버킷에도 들어가지 않기 때문입니다. 모든 객체를 합산하는 분류 행 옆에서 읽히니, 다른 질문이라기
  보다 객체가 누락된 것처럼 보였습니다. 작업량은 목록을 다루는 도구이므로 이제 그 목록과 작업량
  필터 옆에 놓이며, "(*n* of *m* objects need work)"로 스스로 설명합니다. 작업이 필요한 객체가
  없으면 아예 표시되지 않습니다. 헤더에는 분류 개수만 남아 차트와 문구가 정확히 일치합니다.

## v0.1.174

### Changed

- **객체의 발견 항목이 우선순위대로 정렬됩니다 — 실제 갭이 먼저, 조언이 마지막.** 기존의
  심각도 단독 정렬은 둘을 섞어버렸습니다. 조언인 `AUTO_INCREMENT`도 분류가 `MANUAL`이라,
  단지 룰 선언 순서 때문에 진짜 `MANUAL` 갭보다 위에 놓였고, 테이블을 펼친 사용자는 실제로
  처리해야 하는 외래 키보다 선택적인 처리량 조언을 먼저 마주쳤습니다. 이제 갭이 모든 권장사항보다
  앞에 오고, 갭끼리는 심각도 순(`UNSUPPORTED` → `MANUAL`)을 유지합니다. 목록이 위에서 아래로
  "지금 조치할 것"에서 "선택적으로 튜닝할 것"까지 읽힙니다. 부수 효과도 유용합니다 — 행 헤더의
  대표 룰이 갭이 있는 객체에서는 항상 갭이 되므로, 권장사항이 객체의 대표 항목처럼 표시되지
  않습니다. 발견이 조언 하나뿐인 객체는 그대로 그것을 보고합니다. 화면·텍스트 내보내기·HTML
  내보내기가 같은 목록을 렌더하므로 세 곳이 함께 정렬됩니다.

## v0.1.173

### Changed

- **Evaluation이 권장사항과 실제 변환 갭을 구분합니다.** `Classification`은 "일이 얼마나 많은가"에
  답하지만 "실제로 뭔가 잘못됐는가"에는 답하지 않는데, 이 둘이 뭉쳐 있어서 조언이 결함처럼 보였습니다.
  이제 각 발견이 **note kind**를 함께 가집니다 — `LOSS`(옮기지 못했거나 의미가 바뀜) 또는
  `RECOMMENDATION`(변환은 완전하고 정확하며, 무시하면 성능을 잃지만 정확성은 잃지 않음).
  `AUTO_INCREMENT`가 그 권장사항입니다 — 이 키는 깨끗하게 변환되고, UUID/랜덤 키나 캐시된 identity로
  바꾸는 것은 insert 처리량을 얻기 위한 선택입니다.
  - enum은 `ConversionNoteKind`이며 `core/converter.py`에서 `core/models.py`로 옮겨 **두** 평가가
    공유합니다. v0.1.151에 도입될 때 converter 전용이었고, 바로 그래서 Schema Conversion만 이 구분을
    갖고 Evaluation은 `AUTO_INCREMENT` 키를 계속 위험이라고 불렀습니다 — 두 화면이 같은 키에 대해
    20개 릴리스 동안 서로 다르게 말했습니다. enum 하나를 공유하면 이런 종류의 어긋남이 한 번 고쳐지는
    게 아니라 구조적으로 불가능해집니다. `core.converter`가 재수출하므로 기존 import는 그대로 됩니다.
  - **권장사항이 객체의 예상 작업량을 부풀리지 않습니다.** 작업량은 "이걸 마이그레이션하려면 내가 얼마나
    일해야 하는가"에 답하는데, 선택적인 처리량 조언은 마이그레이션이 요구하는 일이 아닙니다. 외래 키
    우회만 필요한 테이블(`SIMPLE`, 2시간 미만)이 `AUTO_INCREMENT` 키도 있다는 이유만으로
    `MEDIUM`(2~6시간)으로 보고됐고, MySQL 테이블은 대부분 그 키를 가지므로 가장 흔한 테이블 형태의
    견적이 부풀려졌습니다. 실제 7개 테이블 스키마로 측정했을 때 2개가 `MEDIUM`에서 `SIMPLE`로
    내려갔습니다. 발견이 *전부* 조언인 객체는 이제 작업량을 아예 갖지 않습니다. 조언을 채택할 때의
    비용은 계속 표시되므로("effort if you take it") 판단 정보는 유지됩니다.
  - 조언 발견은 차분한 info-blue로 렌더됩니다 — `RECOMMENDED` 배지, `Risk` 대신 `Note` 라벨 — 화면,
    텍스트 내보내기(`[RECOMMENDED]`), HTML 내보내기(녹/호박/적 심각도 램프 밖의 info-blue 셀) 모두에
    적용됩니다. 발견의 기본값은 `LOSS`이므로 다른 모든 룰은 그대로이고, 이 변경 이전에 저장된 리포트도
    이전과 똑같이 렌더됩니다.

### Fixed

- **KO 매뉴얼의 깨진 링크 3개 추가 수정.** `ko/11-customer-faq.md`가 여전히 `10-conclusion.md`를
  영어 앵커로 가리키고 있었고, v0.1.166에서 16개를 고칠 때 누락된 것들입니다. 이제 `docs/manual/`의
  모든 장 간 앵커가 정상적으로 연결됩니다.

## v0.1.172

### Fixed

- **Evaluation이 `AUTO_INCREMENT` 키를 결함처럼 표시하지 않습니다.** 기존에는 호박색 **Risk**
  제목 아래에 *"AUTO_INCREMENT column 'id' produces monotonic keys that cause hot partitions
  in Aurora DSQL"*로 나왔지만, 이 키는 깨끗하게 변환되고 정상 동작합니다 — 누락되는 것도 없고
  쿼리 결과가 달라지지도 않습니다. UUID/랜덤 키나 캐시된 identity로 바꾸는 것은 **insert
  처리량**을 얻기 위한 선택입니다(DSQL은 행을 기본 키 순서로 저장하므로 단조 증가 키는 쓰기를
  한 파티션에 집중시킵니다). 이제 문구가 테이블에 대해 사실인 것부터 말하고("converts cleanly
  and works as-is") 변경이 선택 사항임을 명시합니다 — Schema Conversion이 v0.1.151에서 이미
  적용한 수정(`ConversionNoteKind.RECOMMENDATION`)과 같은 방향이며, 당시 이 룰이 누락되어 두
  화면이 같은 키에 대해 서로 다르게 말하고 있었습니다.

## v0.1.171

### Changed

- **호환성 차트가 객체 종류를 개수 많은 순으로 정렬합니다.** 기존의 "문제 비율" 기준 정렬은
  `UNSUPPORTED` 트리거 한 개를 테이블 200개보다 위에 올려서, 짧은 막대가 긴 막대 위에 떠 있는
  모양이 됐습니다 — 우선순위로 읽히기보다 차트가 깨진 것처럼 보였습니다. 이제 막대가 길이순으로
  내려가고(`TABLE`, `PROCEDURE`, …), 각 막대는 여전히 자체 빨간 구간과 "*n*% need attention"
  설명을 달고 있으므로 심각도 신호는 그대로입니다. HTML 내보내기도 같은 집계를 쓰므로 동일하게
  정렬되며, 두 순서가 어긋나지 않도록 테스트로 고정했습니다.
- **Evaluation의 각 항목이 문제와 해결책을 뚜렷이 구분된 두 블록으로 표시합니다.** 기존에는
  위험이 그냥 한 문장이고 해결책은 그 아래 작은 화살표만 붙은 흐린 문장이어서, 둘이 한 문단처럼
  읽히고 해결책을 지나치기 쉬웠습니다. 이제 각각 자체 틴트 패널 위에 글리프와 라벨을 달고 놓입니다
  — 호박색 **Risk**, 녹색 **Recommendation**으로, 앱 전반의 호박색=주의 / 녹색=해결 톤을 따릅니다.
  텍스트·HTML 내보내기는 이미 둘을 구분해 표시하고 있었으므로(`Risk:` / `Fix:`, 그리고 각자의 표
  열), 이번 변경으로 화면이 내보내기 수준을 따라잡았습니다.

## v0.1.170

### Changed

- **Evaluation 차트가 작업량(effort) 대신 호환성(classification) 기준으로 막대를 나눕니다. 내보낸
  리포트도 화면을 따릅니다.** 이 막대는 분류 요약과 Auto-converted / Review needed / Unsupported
  뱃지가 달린 목록 바로 위에 있는데도, 막대 자체는 Simple / Medium / Significant actions로
  나뉘어 있었습니다 — 하나의 그림에 두 가지 어휘가 섞여, "내 스키마 중 실제로 넘어가는 건 얼마나
  되는가?"에 답하려면 둘을 머릿속에서 변환해야 했습니다. 이제 세 가지 분류가 그 순서대로 쌓이므로
  막대가 왼쪽에서 오른쪽으로 "스스로 넘어감"에서 "넘어갈 수 없음"까지 읽히고, 객체 종류별 행은
  가장 많이 막힌 것부터 정렬됩니다. HTML 내보내기도 같은 집계·같은 라벨·같은 색을 쓰며 제목을
  **Compatibility by object kind**로 맞췄고, 막대별 설명은 "*n*% need attention"(자동 변환되지
  않는 전부)으로 바뀌었습니다. 작업량은 그대로 유지되며 자체 요약 뱃지, 필터, 객체별 표시에서
  계속 보고됩니다.
- **Evaluation을 펼쳤을 때 각 항목이 하나의 들여쓰기 세로선 뒤에 테두리 카드로 표시됩니다.** 기존
  에는 항목이 평평한 구분선으로만 나뉘어, 객체 두 개를 펼치면 블록들이 뒤섞여 어떤 항목이 어느
  객체의 것인지 알기 어려웠습니다. 세로선 + 카드는 Schema Conversion의 객체 트리가 쓰는 것과 같은
  포함 관계 표현입니다.
- **HTML 리포트가 각 항목에 별도의 표 행을 부여합니다.** 이전 버전은 위험 목록을 한 셀에, 해결책
  목록을 다른 셀에 넣어서, 여전히 목록의 순서를 세어 짝을 맞춰야 했습니다. 이제 각 항목이 자체
  rule id·분류·작업량을 가진 하나의 행이 되고 객체·종류 셀이 그 그룹을 걸쳐 병합됩니다. 필터는
  그룹 전체를 함께 숨기고, 개수 표시는 그대로 객체 수를 셉니다.

## v0.1.169

### Changed

- **Evaluation이 각 위험과 그에 대응하는 해결책을 항목별로 나눠 보여줍니다.** 하나의 객체가 서로
  독립적인 규칙 여러 개에 걸리는 일은 흔합니다 — 외래 키, `AUTO_INCREMENT` 키, 대소문자 구분 없는
  collation, `ENUM` 컬럼, `ON UPDATE` 타임스탬프는 각각 별개의 판단이고 해결책도 각각 다릅니다.
  기존에는 모든 규칙의 문구가 하나의 **Risk** 문단과 하나의 **Recommendation** 문단으로 합쳐져,
  보고할 내용이 가장 많을 때 오히려 읽을 수 없게 되었고 *n*번째 위험과 *n*번째 해결책을 짝지어
  읽는 일이 사용자에게 떠넘겨졌습니다. 이제 규칙마다 자체 블록으로 표시되며 각자의 rule id, 분류,
  작업량을 함께 보여줍니다 — Evaluation 화면, 텍스트 내보내기, HTML 리포트(두 열이 정렬된 목록이
  됩니다) 모두에 적용됩니다. 항목별 분류 뱃지도 붙어서, 하나가 `UNSUPPORTED`이고 나머지가
  `MANUAL`인 상황이 드러납니다 — 행 헤더는 가장 심각한 분류만 보여주므로 그 사실이 가려져
  있었습니다. 합쳐진 `risk`/`recommendation` 문자열은 하위 호환과 단순 내보내기를 위해 그대로
  채워지며, 이 변경 이전에 저장된 리포트는 그 문자열을 그대로 렌더링합니다.

## v0.1.168

### Changed

- **공개 ECR Public 기본값이 `0.1.167`을 가리킵니다.** 새로 CloudFormation으로 배포할 때 받아가는
  이미지이므로 배포 버전을 따라가야 합니다 — v0.1.166/v0.1.167의 컬럼 `DEFAULT` 보존과 DDL 거부
  수정 3건이 담겨 있으며, 이것들이 없으면 신규 배포는 클러스터가 거부하는 스키마를 만들거나(또는
  적용은 되지만 모든 기본값이 사라진 스키마를) 조용히 생성합니다.

## v0.1.167

### Fixed

- **`ON UPDATE CURRENT_TIMESTAMP`가 생성된 `CREATE TABLE`을 실패시키던 문제를 수정했습니다.**
  v0.1.166에서 컬럼 기본값을 생성하기 시작했지만, SQLAlchemy의 MySQL 리플렉션은 `ON UPDATE` 절을
  기본값 *안에* 접어 넣습니다 — `datetime DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP`가
  `"CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP"` 하나의 문자열로 반환됩니다 — 그래서 그대로
  통과되어 타깃이 *`syntax error at or near "ON"`* 으로 거부했습니다. 가장 흔한 감사 컬럼에서
  기본값 누락이 변환 실패로 바뀐 셈입니다. 근본 원인을 소스에서 수정했습니다: 컬럼 기본값을
  이제 **`information_schema.COLUMN_DEFAULT`** 에서 읽으며, `ON UPDATE` 부분은 `EXTRA`에 남아
  `auto_update_timestamp`가 이미 읽고 있습니다(그리고 assessor가 이미 MANUAL로 보고합니다 —
  DSQL에는 `ON UPDATE` 절도 트리거도 없습니다).
- **같은 리플렉션 경로가 유발한 결함 2건.** MySQL 8은 *표현식* 기본값을 괄호로 감싸 보고하므로
  `DEFAULT (uuid())`가 `"(uuid())"`로 도착해 리터럴로 오판되었고, `bit(1) DEFAULT b'1'`은
  리플렉션 정규식이 **조용히 버렸습니다**. `information_schema`는 둘 다 정확히 보고합니다.
  표현식/리터럴 판별은 이제 따옴표 추론이 아니라 MySQL의 `DEFAULT_GENERATED` 플래그가 결정합니다 —
  추론으로는 리터럴 문자열 `'CURRENT_TIMESTAMP'`와 함수 호출을 구분할 수 없었습니다.
- **identity 전략에서 `bigint unsigned AUTO_INCREMENT` 키가 실패하던 문제를 수정했습니다.**
  unsigned 정수 키는 범위 보존을 위해 `DECIMAL(20,0)`으로 매핑되는데 DSQL identity 컬럼은
  `BIGINT`여야 합니다 — 그래서 참조 스키마 11개 테이블 중 6개가 *`identity column type must be
  bigint`* 로 거부되었습니다. 이제 좁은 정수 타입과 함께 `DECIMAL`도 확장합니다. DSQL의 identity
  시퀀스는 어차피 BIGINT 범위이므로 생성 가능한 값의 손실은 없습니다.
- **`DATETIME`의 `CURRENT_TIMESTAMP` 기본값을 UTC로 고정합니다.** `DATETIME`은 타임존 없는
  `timestamp`로 매핑되고 로더는 의도적으로 마이그레이션 행을 naive UTC로 정규화합니다. 맨몸
  `CURRENT_TIMESTAMP` 기본값은 세션 `TimeZone`을 따르므로, 컷오버 후 애플리케이션이 쓴 행이
  마이그레이션된 행과 몇 시간씩 어긋날 수 있었습니다.

### Changed

- **지원하는 인벤토리 형식은 하나, 휴리스틱은 없습니다.** 컨버터는 `introspector.enrich_columns`가
  만드는 형식(따옴표 없는 값 + `DEFAULT_GENERATED` 플래그)만 읽습니다. 모든 MySQL 소스는 이
  보강을 무조건 거칩니다. 따옴표 기반 폴백은 추측에 맡기는 대신 제거했습니다. 검증 스크립트도
  이제 보강을 수행합니다 — 그것이 없으면 앱이 결코 쓰지 않는 코드 경로를 시험하게 되고, 실제로
  거기서만 존재하는 실패를 보고했습니다.
- **드문 리터럴/타깃 불일치에는 의도적으로 전용 분기를 두지 않았습니다.** 정수 타깃의 비트 문자열
  기본값, `bytea`의 이진 기본값, MySQL의 `0000-00-00` 제로 날짜 — 실제 스키마에는 하나도 없으며,
  각각 아무도 겪지 않는 케이스를 위해 코드 경로와 테스트를 늘립니다. 일반 규칙으로 흘려보내
  거부가 발생하면 변환 시점에 조용하지 않게 드러납니다.
- **매뉴얼에 기본값 처리를 문서화했습니다**(EN/KO/JA) — 2장의 "변환이 해주는 일" 목록에 기본값이
  빠져 있었고, 4장 제약 표에는 DSQL이 기본값을 *지원한다*는 사실과 `ON UPDATE CURRENT_TIMESTAMP`는
  재현 불가라는 점을 기록했습니다.

### Added

- **`scripts/verify_conversion_on_dsql.py`를 이제 배포에 포함합니다**(`scripts/*` 무시 규칙에
  제외돼 있었습니다). `scripts/README.md`에 고객용 읽기 전용 검증 도구로 문서화했습니다: 자신의
  스키마를 변환해 마이그레이션 *전에* Aurora DSQL이 무엇을 거부하는지 확인합니다. 합성 매트릭스는
  위의 모든 기본값 형태를 포함해 53 케이스로 늘었습니다.

## v0.1.166

### Fixed

- **스키마 변환에서 컬럼 `DEFAULT` 값이 조용히 사라지던 문제를 수정했습니다.** Aurora DSQL은
  컬럼 기본값을 지원합니다(`DEFAULT default_expr`가 문서화된 `CREATE TABLE` 문법에 있고,
  리터럴·표현식·`CURRENT_TIMESTAMP`/`now()`·`gen_random_uuid()`·`NOT NULL DEFAULT`를 실제
  클러스터에서 모두 확인) — 컨버터가 그것을 생성하지 않았을 뿐입니다: `ColumnDef.default`는
  introspector가 채우지만 읽는 코드가 없었습니다. 마이그레이션된 행은 영향이 없지만(로더가 명시적
  값을 씀), 컷오버 후 **애플리케이션**이 쓰는 행은 다릅니다: MySQL은 기본값이 있는 `NOT NULL`
  컬럼을 생략한 `INSERT`를 받아주지만, 타깃은 같은 `INSERT`를 not-null 위반으로 거부합니다.
  참조 스키마에서 기본값을 가진 22개 컬럼이 **전부** `NOT NULL`이었으므로 코너 케이스가 아닙니다.
  이제 기본값이 보존되며, 단순 통과로는 틀리는 세 가지를 변환합니다:
  `tinyint(1) DEFAULT '1'`은 `DEFAULT TRUE`로(boolean에 `DEFAULT 1`은 DSQL에서 오류),
  `AUTO_INCREMENT` 컬럼에는 기본값을 넣지 않고(identity 컬럼의 DEFAULT는 거부됨), generated
  컬럼에도 넣지 않습니다(값이 계산됨). 정말로 번역할 수 없는 기본값(MySQL `UUID()`,
  0/1을 벗어난 `tinyint(1)` 기본값)은 **경고와 함께** 드롭하며, 컷오버 후 어떤 결과가 되는지
  명시합니다 — 기존에는 아무 보고도 없었습니다.
- **Identity 기본 키가 Aurora DSQL이 거부하는 DDL을 생성하던 문제를 수정했습니다.** 두 개의
  별개 결함이며, 둘 다 `IDENTITY_WITH_CACHE` 전략에서 발생하고 테스트가 생성된 DDL *텍스트*를
  검사하기 때문에 보이지 않았습니다:
  - `CACHE 100` — DSQL은 `CACHE`를 명시하도록 요구하며 `1` 또는 `>= 65536`만 받습니다
    (*"CACHE (100) must be greater than or equal to 65536 or equal to 1"*). 이제 65536이며,
    이는 허용되는 최소 캐시값이자 이 전략의 목적에도 맞습니다.
  - `INT` identity 컬럼 — DSQL 시퀀스는 BIGINT 전용이며(*"datatype integer not supported,
    identity column type must be bigint"*), MySQL `int AUTO_INCREMENT`는 가장 흔한 기본 키라
    전형적인 테이블이 깨졌습니다. 좁은 정수 identity 컬럼은 이제 `BIGINT`로 확장됩니다(무손실).
- **Aurora DSQL 정밀도 상한을 넘는 `DECIMAL`이 적용되지 않던 문제를 수정했습니다.** MySQL은
  `DECIMAL(65,30)`까지 허용하지만 DSQL은 정밀도 38, 소수 자릿수 37이 상한입니다. 이제 스펙을
  클램프하며 — 범위가 손실되므로 경고와 함께 — 정밀도가 줄면 과대한 소수 자릿수도 함께
  줄입니다(`scale > precision`은 그 자체로 오류).

### Added

- **`scripts/verify_conversion_on_dsql.py`** — 컨버터의 출력을 실제 Aurora DSQL 클러스터에
  적용해 클러스터가 거부하는 것을 보고합니다. 빠져 있던 바로 그 검증입니다: 단위 테스트는 생성된
  DDL 텍스트를 검사하므로(그래서 스냅샷이 잘못된 `CACHE 100`을 그대로 고정하고 있었습니다)
  E2E는 위 형태들을 하나도 포함하지 않는 손으로 만든 스키마 하나만 돕니다. MySQL 방언의 *롱테일*
  49 케이스(`SET`, `BIT`, 공간 타입, 넓은 `DECIMAL`, 따옴표/빈/음수 리터럴 기본값, generated
  컬럼 등)를 훑고, 선택적으로 실제 소스 스키마의 모든 테이블도 훑습니다 — 세 결함 중 둘이
  비기본 전략에서만 닿았으므로 모든 기본 키 전략에 대해 수행합니다. 소스는 읽기 전용이며,
  타깃에서는 스크래치 스키마에 테이블을 만들고 삭제합니다. 실패 시 non-zero로 종료하므로
  릴리스 게이트로 쓸 수 있습니다.

## v0.1.165

### Fixed

- **공개된 ECR Public 이미지 — 새 배포가 실제로 받아가는 이미지 — 가 130 릴리스나 낡아 있었습니다.**
  `deploy/cloudformation.yaml`은 `ContainerImageUri` 기본값을
  `public.ecr.aws/.../mysql-dsql-migrator:<태그>`로 두어 일반 배포에 이미지 빌드가 필요 없게 하는데,
  그 태그가 앱이 `0.1.164`인 상황에서도 여전히 `0.1.34`(2026-07-02)였습니다. 템플릿으로 배포한
  사람은 7월 2일 빌드를 받았습니다 — Query Converter 이름 변경, Settings 다이얼로그, CDC 보안 그룹
  수정 등 이후 모든 변경이 빠진 상태로. ECR Public 발행은 빌드 스크립트에 `PUBLIC_IMAGE_URI=…`를
  주는 옵트인 추가 단계라 빠뜨리기 쉬웠고, 그 결과를 확인하는 장치가 없었습니다. 이제 `0.1.164`를
  발행하고 기본값이 그것을 가리키며, 기본값이 배포 버전과 같은 major.minor 라인에 있고 패치 20개
  이내로 유지되는지 검사하는 테스트를 추가했습니다 — 실패 메시지에 재발행 명령까지 담았습니다.
  기본값이 `latest`가 아닌 고정 숫자 태그인지도 확인하므로, "같은 템플릿" 재배포가 조용히 다른
  이미지를 쓰는 일이 없습니다.

## v0.1.164

### Changed

- **사이드바 하단이 "Settings" 하나로 정리되어, 클릭하면 탭이 있는 다이얼로그가 열립니다.**
  Performance tuning, Diagnostics, 활동 로그 다운로드는 기존에 인라인 확장 패널 2개와 버튼으로
  사이드바에 놓여 있었습니다 — 9개 입력 필드가 폭 약 16rem의 사이드바에 밀려들어갔고, 한 패널을
  열면 나머지가 밀려났습니다. 세 항목 모두 성격이 같으므로(앱 전역 런타임 설정이며 마이그레이션
  흐름의 일부가 아님) 이제 하나의 톱니 항목 뒤로 모았습니다. 다이얼로그는 이를
  **Performance / Diagnostics / Activity log** 탭으로 묶습니다 — 여기 오는 이유는 세 카테고리를
  모두 읽기 위해서가 아니라 하나를 변경하기 위해서이기 때문입니다. 본문은 한 번만 생성되므로 입력
  중이던 값이 닫고 다시 열어도 유지되며, 다이얼로그는 persistent이고 명시적인 닫기 버튼이 있어
  바깥 클릭으로 사라지지 않습니다. 각 패널은 상한(`max-height` + 스크롤)이 있지만 공통 높이로
  늘리지는 않습니다 — 컨트롤이 두 개뿐인 패널이 화면 한가득 빈 공간을 만들지 않습니다. 여유가
  생긴 만큼, 문구도 "live, app-wide" 주의를 세 번 반복하는 대신 각 섹션이 실제로 무엇에 영향을
  주는지 설명하도록 바꿨습니다.

## v0.1.163

### Changed

- **Query Converter의 SQL 편집창을 우측 하단 모서리를 드래그해 크기를 조절할 수 있습니다.** 긴
  구문을 고정된 박스 안에서 스크롤할 필요가 없습니다. 이를 위해 Quasar의 `autogrow`를 제거했습니다 —
  입력 이벤트마다 textarea의 인라인 높이를 내용 높이로 다시 써서, 타이핑하는 순간 수동 드래그가
  되돌려졌습니다. 두 기능은 공존할 수 없습니다. 편집창은 기존과 같은 기본 높이로 시작하고,
  `max-height`를 두어 아주 큰 붙여넣기가 Convert 버튼을 화면 밖으로 밀어내지 않으며, 타이핑 중에도
  드래그한 크기가 유지됩니다(실제 브라우저에서 검증). 리사이즈 핸들도 필드 모서리로 당겨야 했습니다 —
  Quasar가 필드 내용을 좌우 12px 안쪽으로 밀어넣어, 브라우저가 그리는 핸들이 둥근 테두리 아래에
  깔려 절반만 보였습니다.

## v0.1.162

### Changed

- **"Query validation" 도구의 이름을 "Query Converter"로 변경했습니다.** 기존 이름은
  *Validation* 을 재사용했는데, 이는 4단계의 고유 명칭이며 완전히 다른 작업입니다 — **마이그레이션된
  데이터** 를 정확한 `COUNT(*)`, 체크섬, 테이블별 PK 재조정으로 비교하는 작업입니다. 그래서 선택적
  보조 도구가 워크플로 단계를 다시 하는 것처럼 읽혔습니다. 또한 부차적 동작을 화면 이름으로 삼고
  있었습니다: 변환은 이 화면이 항상 수행하는 유일한 동작이고(타깃 테스트는 검증된 타깃 연결이
  필요하며, AI 리뷰와 AI DBA 튜닝은 그 위에 추가로 선택하는 기능입니다), 이제 제목이 핵심 동작을
  가리킵니다. 2단계의 **Schema Conversion** 과 짝을 이룹니다 — 거기서는 스키마, 여기서는 쿼리입니다.
  캡션은 여전히 *"Convert & test app queries"* 이므로 좁아진 제목이 무언가를 숨기지 않습니다.
  매뉴얼 3개 언어를 모두 갱신했습니다. 챕터 파일명은 여러 곳에서 링크되므로 변경하지 않았고, 코드는
  `query_playground` 모듈명을 유지하되 두 표기가 서로 다른 화면으로 오해되지 않도록 해당 모듈
  독스트링에 명시했습니다.

## v0.1.161

### Fixed

- **백그라운드 작업 실행 중 툴팁이 깜빡여서 읽을 수 없던 문제를 수정했습니다.** Quasar 툴팁은 부착된
  요소의 *자식* 이므로, 영역을 다시 렌더링하면 포인터가 올라가 있던 요소가 파괴됩니다 — Quasar가
  툴팁을 닫고, 다시 호버해야만 열립니다. 1초 미만 간격의 폴링 두 곳이 매 틱마다 조건 없이 전체를
  다시 렌더링했고, 그 결과 툴팁이 초당 2~3회 재생성되었습니다:
  - **Validation의 "Cancel validation"** (0.5초 폴링). 실행 중 실제로 변하는 것은 진행 라벨, 진행률
    바, 취소/중지 상태 세 가지뿐이므로, 이제 패널을 한 번만 만들고 폴링이 그 세 가지를 제자리에서
    갱신하며(`set_text` / `set_enabled` / `set_value`) 자체 타이머를 다시 설정합니다 — Connect
    단계가 Next 버튼을 제어하는 방식과 동일합니다. 작업이 종료 상태가 되면 화면 전체가 결과 화면으로
    바뀌므로 그때는 여전히 다시 렌더링합니다.
  - **Query playground의 "Test on target"** (0.4초 폴링). 프로빙 분기에서는 틱 사이에 바뀌는 것이
    없으므로(스피너와 고정 텍스트), 이제 프로브가 끝날 때까지 기다렸다가 결과를 그려야 하는 시점에
    정확히 한 번만 다시 렌더링합니다.
  `render_notice`가 헤더/본문 라벨을 반환하도록 하여 폴링 영역이 문구를 제자리에서 교체할 수 있게
  했습니다. 정적 알림을 그리는 기존 호출부는 영향을 받지 않습니다.

### Notes

- 더 느린 폴링에는 같은 패턴이 남아 있습니다 — Full Load 진행률(1.5초)과 CDC 모니터링(5초).
  해당 간격에서는 방해가 훨씬 적어 별도 변경으로 남겨두었습니다.

## v0.1.160

### Fixed

- **소스 변경 확인 기능이 RDS MySQL에서 동작하게 되었습니다 — 기존에는 항상 "unavailable"이었습니다.**
  drift를 GTID로만 판정했지만 RDS MySQL 8.0에서는 GTID를 켤 수 없습니다 — 그래서 이 툴의 주
  지원 소스에서 매 실행마다 *"could not be determined (GTID unavailable)"* 만 표시되어, 이 섹션은
  자기가 묻는 질문에 한 번도 답할 수 없었습니다. 워터마크는 이미 binlog `file:position`을 기록하고
  있고(CDC도 그것으로 재개합니다), 필요한 좌표를 수집해두고도 쓰지 않던 상태였습니다. 이제 양쪽에
  GTID가 있으면 GTID로, 없으면 binlog `file:position`으로 판정하며, 어떤 기준을 썼는지 리포트에
  기록합니다. 비교는 순서가 아니라 동일성을 검사합니다 — 그래서 로그 로테이션에서도 올바릅니다
  (position은 새 파일마다 다시 시작하므로 나중 파일이 더 작은 값을 가질 수 있습니다) — 그리고 좌표가
  뒤로 이동한 경우(소스 복원, `RESET MASTER`)도 정상이 아니라 "변경됨"으로 처리합니다.

### Changed

- **이 섹션이 원시 사실을 나열하는 대신 마이그레이션 유형에 맞춰 해석합니다.** 소스가 계속 변하는
  것은 CDC가 살아 있을 때의 정상 상태인데, 패널은 유형과 무관하게 "소스가 스냅샷 이후 전진했다"고만
  말해서 문제처럼 읽혔습니다. 이제 CDC가 있으면 `info`("정상 — CDC가 복제 중이며, 최종 확인 전에
  지연을 0으로 배출하세요"), CDC가 없으면 `warning`으로 해당 행들이 타깃에 **없으며** 지금 컷오버하면
  유실된다고 분명히 말합니다. 변경이 없으면 `success`, 판정 불가면 경고하지 않고 `info`입니다.
- **헤더와 상세 표시를 평이하게 바꿨습니다.** "Drift since snapshot"은 두 단어 모두 전문 용어였습니다 —
  "drift"는 복제 용어이고 "snapshot"은 워터마크의 내부 명칭입니다 — 그래서 섹션 이름을
  **"Source changes since the comparison"** 으로 변경했습니다. 원시 좌표는 접힌 "Technical detail"
  블록으로 이동했고(그 값으로 "얼마나 뒤처졌는지"는 알 수 없습니다 — GTID는 거리가 아닙니다), 실제로
  판정을 만든 좌표를 먼저 보여주며 GTID가 꺼져 있으면 그 *이유* 까지 밝힙니다 — "unavailable" 두 줄을
  맨 위에 두고 실제 근거를 묻어버리던 기존 방식을 바꿨습니다.

## v0.1.159

### Changed

- **Validation의 "Objects to validate" 단축 버튼이 다른 객체 선택 화면과 일치하게 되었습니다.**
  Schema Conversion과 Data Migration은 "Select all"/"Unselect all"을 동일한 방식으로 —
  긍정 동작은 primary + `done_all`, 해제 동작은 grey + `remove_done` — 렌더링하는데,
  Validation의 "Include all"/"Exclude all"에는 색상도 아이콘도 없어서 다른 화면과 나란히 두면
  다른 앱처럼 보였습니다. 이제 공용 규약을 따르며, 세 화면이 다시 어긋나지 않도록 다른 화면의
  소스와 비교해 검증하는 테스트를 추가했습니다. 활성화 조건은 그대로입니다 — 실행 중에는 둘 다
  비활성이고, 각 버튼은 실제로 무언가를 바꿀 수 있을 때만 활성화됩니다.

## v0.1.158

### Changed

- **"Cancel validation"이 무엇을 기다리는지 알려줍니다.** 취소는 협조적(cooperative) 방식이며
  폴링 지점이 두 곳뿐입니다 — 각 테이블 시작 전, 그리고 PK 재조정 중 수천 행마다. 그래서 대형
  테이블에서 이미 실행 중인 `COUNT(*)`나 체크섬은 중단 지점이 없어 끝까지 수행되며(수 분), 동시에
  비교 중인 다른 테이블들도 마찬가지입니다. 화면에는 "Stopping…"만 표시되고 그 옆에는
  "Comparison in progress — safe to leave running" 패널이 그대로 남아 있어서, 실제로는 정상적으로
  종료 중인 취소가 클릭이 무시된 것처럼 보였습니다. 이제 라벨은
  *"Stopping… waiting for the in-flight table comparisons to finish."*로 표시되고, 패널은 종료
  과정을 설명하도록 바뀌며(무엇이 건너뛰어지는지, 실행 중인 쿼리를 왜 중단할 수 없는지, 부분
  리포트는 생성되지 않는다는 점), 버튼은 "Stopping…"으로 이름을 바꾸지 않고 원래 이름을 유지합니다
  — 그렇게 하면 상태 라벨과 중복되고 어떤 동작을 요청했는지 알려주는 표시가 사라지기 때문입니다.
  진행률 바는 취소 중에는 숨깁니다. 테이블 *완료* 수를 추적하므로 "Cancelling" 메시지와 상충하며
  계속 올라가기 때문입니다. 동작 자체는 변경되지 않았습니다 — 새로운 중지 메커니즘이 아니라 정직한
  피드백이며, 검증은 처음부터 끝까지 읽기 전용입니다.

## v0.1.157

### Fixed

- **CDC start을 누르는 순간 — 아직 데이터가 흐르기도 전에 — Data Migration이 "Success"로
  표시되던 문제를 수정했습니다.** 이 스텝(과 상단 스테퍼 헤더·화면 내 상태 칩의 뱃지)은 CDC가
  라이브가 되면 Done으로 승격되며 Validation도 함께 열립니다. 그런데 승격 판단을 CDC *입력*을
  잠그는 것과 같은 신호에 걸어두었습니다 — 그 신호는 의도적으로 Start를 누르는 즉시 발동해(시작
  지점·테이블 셋을 더 이상 편집하지 못하도록) 커넥터가 MSK Connect에서 올라오는 동안(~10–20분,
  아직 어떤 행도 타깃에 도달하지 않음)에도 켜져 있습니다. 그래서 start 도중에 헤더가 Success로
  보였습니다. 이제 승격은 별도의 더 좁은 신호 — 커넥터가 실제로 감지되었거나 cdc-stack phase가
  `running` — 를 사용하므로 "Success"는 데이터가 실제로 흐른다는 의미가 됩니다. 입력 잠금 래치는
  그대로(원래대로 Start 시점에 발동)이고, Full Load가 끝나면 예전처럼 스텝이 Done이 됩니다.

## v0.1.156

### Fixed

- **CDC 템플릿의 아포스트로피 하나 때문에 CDC 배포가 매번 실패하고, 실패한 스택은 수동 정리가
  필요한 상태로 남았습니다.** `ConnectorSecurityGroup`의 인라인 HTTPS egress 규칙 설명에 S3에
  도달하는 경로를 "via the *customer's* own NAT"로 적어두었습니다. EC2는 보안 그룹 **규칙**
  설명에 `a-zA-Z0-9`와 `. _-:/()#,@[]+=&;{}!$*`만 허용하는데 아포스트로피는 여기에 없습니다.
  더구나 이 문자 집합은 같은 템플릿의 `Parameters`나 리소스 설명에 허용되는 자유 텍스트보다
  좁아서, 문장으로는 전혀 이상해 보이지 않았습니다. 그 결과(`mysql-dsql-cdc-stack-0729`에서
  확인) `ConnectorSecurityGroup CREATE_FAILED - Invalid rule description`으로 스택이
  롤백되었고, 롤백마저 `ROLLBACK_FAILED`가 되었습니다 — `CustomPlugin` 두 개가 아직
  `CREATING` 상태였고 MSK Connect는 그 상태의 플러그인 삭제를 거부하기 때문입니다. 즉 문자
  하나가 단순 재시도가 아니라 수동 스택 정리를 요구했습니다. 해당 문구를 수정했고, 템플릿의 모든
  보안 그룹 규칙 설명(인라인 규칙과 독립 `AWS::EC2::SecurityGroup{Ingress,Egress}` 리소스
  모두)을 EC2 허용 문자 집합과 255자 제한으로 검증하는 테스트 2개를 추가해 다음 실수는 배포까지
  도달할 수 없게 했습니다.

## v0.1.155

### Fixed

- **VPC ID를 입력하기 전에는 "Deploy CDC infrastructure"가 더 이상 준비된 것처럼 보이지 않습니다.**
  VpcId는 이 툴이 유추할 수 없는 유일한 배포 입력값입니다 — 서브넷/NAT, 플러그인 S3 버킷, DSQL
  클러스터 ARN, 소스 호스트와 그 자격 증명 시크릿은 모두 배포 시점에 자동으로 해석됩니다 — 그런데
  검증이 제출 경로에만 있었습니다. 그래서 버튼은 활성처럼 보였고, 클릭하면 확인 대화상자가 열려
  VPC 네트워크 진단과 비용 추정까지 수행한 뒤, 마지막 Deploy를 누른 다음에야 *"Enter your VPC ID."*
  토스트가 떴습니다. 이제 필드가 채워지기 전까지 버튼이 비활성이며, 무엇이 빠졌는지 한 줄 힌트로
  알려주고, ID를 입력하면 곧바로 활성화됩니다. 폼을 다시 그리는 대신 버튼 상태를 제자리에서
  갱신하므로, 입력 중인 필드가 커서 아래에서 재생성되지 않고 첫 Deploy 클릭도 삼켜지지 않습니다 —
  ID를 입력한 사용자의 다음 동작이 곧 Deploy 클릭이고, 아직 비활성인 버튼을 누르면 그 클릭은 조용히
  사라지기 때문입니다. 공백만 남긴 필드도 제출 경로 검증과 정확히 동일하게 비어 있는 것으로
  처리하며, 선행 조건 검사 미충족이 여전히 우선하므로 차단 사유는 항상 하나만 표시됩니다.

### Changed

- **사이드바 Connect 항목이 실제 연결 상태를 보여줍니다.** 기존 아이콘은 Connect가 선택된 화면인지만
  나타냈기 때문에, 앱 재시작으로 자격 증명이 사라진 세션(자격 증명은 절대 영구 저장하지 않습니다 —
  Property 7)이 정상 세션과 완전히 똑같이 보였고, 무언가를 실행하기 전에 Connect를 다시 거쳐야 한다는
  단서가 전혀 없었습니다. 이제 아이콘이 연결 상태를 담습니다: 소스와 타깃이 모두 검증되면 초록색 링크와
  "Connected", 복원된 진행 상태가 재검증을 필요로 하면 앰버색 끊어진 링크와 "Reconnect to resume",
  새 세션이 아직 연결하지 않은 상태면 중립적인 회색 링크입니다. 빨강이 아니라 앰버인 것은 의도된
  선택입니다 — 데이터는 그대로이고 자격 증명을 다시 입력하면 해결되므로, 디자인 시스템의 심각도 기준에
  따르면 진행을 막는 오류가 아니라 복구 가능한 경고이며, 같은 상태를 설명하는 기존 앰버색 재연결 배너와
  다이어그램 배지와도 일치합니다. 아이콘은 그 배너와 동일한 신호로 구동되므로 둘이 서로 어긋날 수 없습니다.

## v0.1.154

### Fixed

- **Full load + CDC 실행이 끝난 뒤 "Deploy CDC infrastructure"가 차단되던 문제를 수정했습니다.**
  v0.1.145에서 추가한 CDC 선행 조건 게이트가 CDC 모드 리포트를 요구했지만, 그 리포트는 프로세스
  메모리에만 존재합니다 — 의도적으로 영구 저장하지 않으며, Full Load가 시작될 때 초기화됩니다.
  그래서 정상 흐름(CDC 선행 조건 실행 → 적재 완료 → 배포)에서 방금 실행한 점검을 두고
  *"Run the CDC prerequisite checks first"*가 표시되었습니다. 이제 게이트가 적재 시작 시 기록되는
  durable 신호도 인정합니다: Full Load는 CDC 상위 집합 점검이 통과했을 때만 **시작될 수** 있기
  때문입니다. 리포트가 존재하지만 **실패**한 경우는 여전히 차단되고(라이브 신호), Full-load-only
  통과로는 CDC 게이트가 면제되지 않으며, 한 번도 점검하지 않은 세션도 여전히 차단됩니다. CDC
  라이프사이클 게이트 두 곳(Deploy infrastructure, Start CDC) 모두 적용했습니다.

## v0.1.153

### Fixed

- **"Stop Full Load"가 영구히 멈출 수 있었고, 그러면서 거의 끝난 것처럼 표시했습니다.** 실제로
  관측됨: 화면이 *"Stopping… finishing the current batch."* 상태로 진행 없이 머물렀고 — job은
  `RUNNING`, 워커 프로세스 4개는 CPU 0%로 유휴, 행 수는 변하지 않았습니다. 느린 종료가 아니라
  데드락이었습니다: progress drain이 소비를 멈추자 워커들이 IPC 큐를 채우고 블로킹 `queue.put`
  안에 갇혔고, **그 지점에서는 취소 이벤트를 확인하는 코드에 도달할 수 없습니다** — 따라서 취소가
  관측될 수 없었습니다. 부모는 timeout 없는 `as_completed(futures)`에서 대기했습니다. 세 가지를
  수정해 각 연결을 끊었습니다:
  - 워커의 progress는 `put_nowait`으로 보내고 큐가 가득 차면 버립니다. progress는 텔레메트리이며 —
    카운터는 다음 flush가 다시 누적하는 델타이고, 최종 합계는 워커의 반환값에서 옵니다 — 메시지를
    잃어도 진행률 표시가 약간 오래된 값이 될 뿐입니다. 블로킹은 살아있음(liveness)을 잃었습니다.
  - 정리용 sentinel도 non-blocking으로. `finally` 경로에서 큐가 가득 차면 job을 정리해야 할 그
    teardown 자체가 멈출 수 있었습니다.
  - 부모는 이제 취소 후 제한된 유예 시간 동안 조각 단위로 대기합니다. 워커가 제때 종료하지 않으면
    대기를 중단하고 풀을 정리하며, 미완료 테이블을 재시도 가능으로 표시합니다(적재는 멱등).
- **중지 메시지가 실제보다 과장하지 않습니다.** "Stopping… finishing the current batch"는 도구가
  지킬 수 없는 약속처럼 읽혔습니다. 이제 진행 중인 배치를 기다린다고 말하고, 응답하지 않는 워커는
  유예 시간 후 정리되며 해당 테이블은 재시도 가능해진다고 툴팁에서 설명합니다.

## v0.1.152

### Fixed

- **Full Load 진행 테이블의 "Records per page" 설정이 이제 유지됩니다.** 적재가 진행되는 동안
  테이블별 진행 테이블은 약 1.5초 폴링마다 다시 만들어지는데, 그 재생성 과정에서 *페이지*만
  유지되고 rows-per-page는 10으로 하드코딩되어 있었습니다. 그래서 값을 올려도 바로 다음 폴링에서
  되돌아갔습니다 — 설정이 동작하지 않는 것처럼 보이고, 선택값이 되돌아가면서 테이블이 계속
  새로고침되는 느낌을 주었습니다. 이제 폴링을 견디는 홀더가 `rowsPerPage`도 함께 유지하며,
  Quasar의 "All" 옵션(`0`)도 지원합니다. 테이블이 줄어들 때 페이지는 여전히 클램프되어 빈 페이지에
  남지 않습니다.

## v0.1.151

### Fixed

- **고객이 제공한 서브넷에서의 CDC teardown이 과금되는 MSK 클러스터를 남기지 않습니다.**
  offset-seeder Lambda는 S3로 HTTPS PUT을 보내 CloudFormation에 응답하므로, 커스텀 리소스가
  삭제되는 시점에도 커넥터 보안 그룹이 443을 허용하고 있어야 합니다. 바로 이 이유로 해당 규칙을
  보안 그룹의 **인라인** 규칙으로 만들어 두었는데(인라인 규칙은 Lambda의 ENI가 SG를 참조하는 동안
  삭제될 수 없음), 그것이 스택이 자체 네트워크를 소유한 경우로 한정되어 있었습니다. BYO-subnet
  배포에서는 SG가 *standalone* `ConnectorHttpsEgress` 리소스에 의존했는데, CloudFormation은 이를
  커스텀 리소스와 **병렬로** 삭제합니다. `mysql-dsql-cdc-stack-0727`에서 실제로 관측됨: seeder의
  `Delete`가 실행되기 전에 송신 규칙이 사라져 응답이 3회(각 5분) 타임아웃되고 스택이
  `DELETE_FAILED`로 끝나면서 **ACTIVE 상태의 MSK Serverless 클러스터가 과금**되고 있었습니다.
  이제 인라인 규칙을 **두 네트워크 모드 모두**에서 생성하고, 경쟁 상태를 다시 만들 수 있는 중복
  standalone 리소스는 제거했습니다.

## v0.1.150

### Fixed

- **반쯤 삭제된 CDC 스택을 더는 "Attach" 대상으로 제시하지 않으며, 조용히 사라지지도 않습니다.**
  teardown이 `DELETE_FAILED`로 끝난 뒤, Data Migration 단계는
  **"Attach to &lt;stack&gt; (DELETE_FAILED)"** 버튼을 그럴듯하게 보여주었습니다. 그런 스택에
  attach하는 것은 동작할 수 없고(리소스가 일부 삭제되어 스트리밍이 불가), 그 버튼은 정작 중요한
  사실을 가렸습니다 — 남아 있는 **Amazon MSK / NAT가 계속 과금**되고 있는데 이를 추적하는 세션이
  없다는 점입니다. 이제 발견된 스택을 상태로 분리합니다: 실패/롤백/삭제 중인 스택은 과금 위험을
  명시하고 삭제를 마치라고 안내하는 **error** 알림으로 표시되며 attach 버튼이 **없습니다**.
  정상 스택만 attach 대상입니다.
  - 화면 간 teardown 배너가, *스택*은 여전히 깨져 있는데 *작업*이 끝났다는 이유로 스스로 사라지지
    않습니다. `DELETE_FAILED` 결과나 앱 재시작으로 유실된 작업 기록은 이전에는 마커를 지우고 배너를
    완전히 감췄습니다. 이제 마지막으로 확인된 스택 상태도 함께 보므로, 남아 있는 과금 인프라가
    계속 보이고 조치할 수 있습니다.

- **뷰의 source DDL이 한 줄로 이어지지 않고 포맷되어 표시됩니다.** MySQL의 `SHOW CREATE VIEW`는
  전체 정의를 한 줄로 반환하며 앞에 서버 메타데이터(`ALGORITHM=`, `DEFINER=`, `SQL SECURITY`)가
  붙는데, 이것을 그대로 보여주고 있었습니다 — 읽을 수 없는 텍스트 덩어리였고, 타깃 쪽은
  pretty-print되므로 좌우 diff에서 서로 정렬될 수 없었습니다. 이제 소스를 sqlglot MySQL 방언으로
  다시 렌더하고 서버 메타데이터를 제거합니다(변환과 무관하며, `DEFINER=\`user\`@\`host\`를
  왕복시키면 backtick이 double quote로 바뀌어 유효하지 않은 MySQL이 사용자에게 노출됩니다).
  파싱할 수 없는 정의는 그대로 표시합니다 — 바로 그때가 원본을 봐야 하는 경우입니다.
- **스키마 적용이 실행되는 동안 객체 브라우저가 잠깁니다.** 적용 워커는 시작 시점에 고정된 객체
  목록을 받으므로, 실행 중 다시 선택해도 실제로 기록되는 내용은 바뀌지 않고 화면만 타깃과
  어긋났습니다. 더 나쁜 것은 실행 중 "Generate DDL"이나 "Reset all"을 누르면 진행 중인 적용이
  실행하고 있는 DDL이 교체되거나 폐기된다는 점입니다. 이제 적용이 진행되는 동안 트리, 일괄 선택
  버튼, 필터, 소스 새로고침, Generate, Reset이 모두 설명과 함께 비활성화됩니다.

### Changed

- **객체 브라우저의 좌우 패널이 같은 위치에서 시작합니다.** "Select all" / "Unselect all"을
  **Source (MySQL)** 헤더 행(새로고침 옆)으로 옮기고, primary key 범례를 트리 아래로 옮겼습니다.
  둘 다 소스 트리 위에 있어서 소스 트리를 아래로 밀었고, 타깃 트리는 필터 바로 뒤에서 시작했기
  때문에 좌우 비교가 눈에 띄게 어긋나 보였습니다.

- **"drop & replace" 실패 시, 데이터베이스의 위험한 힌트를 반복하는 대신 해결 방법을 알려줍니다.**
  뷰가 참조하는 테이블을 교체하려 하면 드라이버 원본 오류(`cannot drop table … because other
  objects depend on it … HINT: Use DROP ... CASCADE`)가 그대로 표시되었습니다. 이 힌트는 여기서는
  잘못된 조언입니다 — CASCADE는 이 도구가 재생성하지 못할 수도 있는 뷰를 조용히 삭제합니다. 적용
  과정은 테이블을 재생성하기 전에 **선택된 범위 안의** 뷰를 미리 DROP하므로, 막고 있는 뷰는 단지
  선택되지 않았을 뿐입니다(보통 이전 적용에서 생성된 것). 이제 실패 메시지가 막고 있는 뷰의 이름을
  알려주고, 객체 브라우저에서 그 뷰도 선택해 다시 실행하라고 안내하며(그러면 pre-pass가 먼저 DROP하고
  해당 뷰의 적용 단위가 다시 생성합니다) `DROP ... CASCADE`는 피하라고 명시합니다. 의존성 실패는
  OCC 재시도도 하지 않습니다 — 의존성은 일시적 충돌이 아니라 고정된 상태입니다.

### Changed

- **Schema Conversion이 권고와 실제 변환 손실을 분리해서 보여줍니다.** 기존에는 모든 항목이
  **"Conversion warnings"** 아래 같은 노란색 `MANUAL` 배지로 나열되어, 성능 권고가 결함처럼
  보였습니다: 유지된 `AUTO_INCREMENT` 키는 완벽하게 변환되고 정상 동작하며, UUID/랜덤 키나 캐시된
  identity로 바꾸는 것은 DSQL 파티셔닝을 위한 *성능* 제안일 뿐 고쳐야 할 문제가 아닙니다. 그런데
  그것이 "외래 키 제약이 DDL에서 제거되었습니다"(실제로 무언가를 잃은 항목) 바로 옆에 놓여
  있었습니다. 이제 변환 노트에 `kind`(`LOSS` / `RECOMMENDATION`)가 있고 UI가 두 섹션으로 나눕니다:
  **Conversion warnings**(옮기지 못했거나 의미가 바뀐 것 — MANUAL/UNSUPPORTED 심각도 유지)와
  **Recommendations**(차분한 info 파란색 `RECOMMENDED` 배지 + 변환은 완료되었다는 안내 문구).
  객체 헤더의 개수도 따로 세므로, 권고만 있는 테이블이 "Review needed · 1 warning"으로 읽히지
  않습니다.
  - 노트는 기본값이 `LOSS`(기존 모든 노트의 의미)이므로 AUTO_INCREMENT 키 노트만
    `RECOMMENDATION`을 명시합니다. composite key 노트는 `LOSS`로 유지됩니다 — 애플리케이션이
    키를 잡는 방식이 실제로 바뀌기 때문입니다.
  - AUTO_INCREMENT 문구를 "hot partitions를 유발한다"로 시작하는 대신 무슨 일이 있었는지("정수
    키가 유지되었고 깔끔하게 변환됨")로 시작하도록 다시 썼습니다. 위험을 실패처럼 서술하고
    있었습니다.
- **Primary key 선택 UI가 segmented control에서 AWS 스타일 타일로 바뀌었습니다.** Keep source PK
  와 Composite key는 지속적인 결과를 낳는 설계 결정이므로(composite key는 모든 쿼리·조인·upsert를
  바꾸고, DSQL 키는 생성 후 변경 불가) 각 옵션이 트레이드오프를 설명하는 Cloudscape "Tiles" 카드를
  갖습니다 — AWS가 결과가 따르는 선택에 쓰는 패턴이고, segmented control은 뷰 전환용입니다.
  이 스타일의 단일 소스로 `ui/design.py`에 `radio_tiles`를 추가했습니다.
- **source/target DDL diff가 AWS Console의 코드 서피스 방식으로 바뀌었습니다.** 기존에는 변경된
  모든 행을 진한 빨강/초록으로 채웠는데, MySQL→DSQL 이종 변환은 거의 모든 행을 다시 쓰기 때문에
  패널 전체가 칠해졌습니다. 검토 화면이 아니라 오류 보고서처럼 읽혔고, 진한 배경이 monospace
  텍스트와 경쟁했습니다. 이제 코드 영역은 **중립**(흰 배경, 차분한 헤더)이고 변경은 좁은
  **`+` / `−` 상태 거터**와 거의 보이지 않는 행 음영(`-50` 계열 40% 알파)이 전달합니다. 색이
  유일한 신호가 아니므로 흑백 스크린샷에서도, 색약 사용자에게도 diff가 읽힙니다. 실제로 바뀐 쪽만
  표시하므로 재작성된 행은 두 개의 요란한 블록이 아니라 하나의 before/after 쌍입니다. 관련 토큰은
  단일 소스로 `ui/design.py`(`CODE_*` / `DIFF_*`)로 옮겼습니다.
- **"Recommendations" 설명이 고정 텍스트에서 툴팁으로 바뀌었습니다.** "고칠 문제가 아니라 선택적
  튜닝 제안"이라는 문구는 이제 제목 옆 도움말 글리프에 있습니다 — `RECOMMENDED` 배지와 제목이 이미
  그 의미를 전달하고, 이 블록은 객체마다 반복되기 때문입니다.

## v0.1.149

### Fixed

- **Evaluation 단계가 사용자가 고르지도 않은 마이그레이션 타입을 띄우는 문제를 수정했습니다.**
  Migration plan 단계를 폐지(v0.1.147)하면서 여정 헤더의 마이그레이션 타입 배너가 모든 단계에
  렌더되기 시작했는데, `migration_type`은 full-load-only가 *기본값*이라 항상 값을 돌려줍니다.
  그래서 첫 단계부터 "Migration type: Full load only"와 전체 설명이 떠서, 선택 기회가 세 단계
  뒤에나 오는데도 손대지 않은 기본값을 확정된 결정처럼 보여주었습니다. (폐지된 단계에서는 선택이
  먼저였으므로 발생할 수 없었던 문제입니다.) 이제 세션이 타입을 **명시적으로 선택했는지**를
  추적하고, 배너는 그 시점 이후에만 표시됩니다 — 그 전 단계는 진행 스테퍼만 보여줍니다.
  - 이미 선택된 타일을 다시 누르는 것도 선택으로 인정됩니다. 타입에는 기본값이 있으므로
    "Full load only"를 클릭하는 것이 곧 확정 행위인데, 기존 선택기는 "변경 없음"으로 조기
    반환해서 그 사용자에게는 배너가 아예 뜨지 않았습니다. 하위 단계 초기화는 실제 변경에만
    적용되므로 확정만 하는 경우 화면은 그대로입니다.
  - 이 플래그는 영구 저장되므로, 이미 선택한 세션은 재접속 후에도 배너가 유지되고, 선택하지
    않은 세션에는 없던 선택이 만들어지지 않습니다. 이전 스냅샷은 "미선택"으로 복원되며 이것이
    안전한 방향입니다.

## v0.1.148

### Changed

- **진행 중인 백그라운드 작업을 알리는 notice에 애니메이션 스피너와 "In progress" 배지가
  표시됩니다.** 화면 간 CDC 배너("'<stack>'을 백그라운드에서 삭제 중(~15~45분)…")에는 정적 info
  아이콘만 있어서, 15~45분이 걸리는 teardown이 멈춰 있는 것과 구분되지 않는 무반응 메시지처럼
  보였습니다. `render_notice`에 `busy` 플래그를 추가해 정적 글리프를 톤 색상의 스피너로 바꾸고
  헤더 옆에 **In progress** 배지를 고정합니다. 진행 중인 teardown/stop 배너와 Data Migration의
  Prerequisites 하위 단계에 있는 CDC 인프라 배포 notice가 모두 이를 사용합니다. **실패한**
  teardown은 정적으로 남아 Retry/Dismiss 액션을 유지합니다 — 거기에 스피너를 쓰면 아직 작업이
  진행 중이라는 잘못된 인상을 주기 때문입니다.

## v0.1.147

### Changed

- **워크플로가 5단계가 되었습니다: "Migration plan" 단계를 폐지했습니다.**
  `Connect → Evaluation → Schema Conversion → Data Migration → Validation → Cut over`.
  이 단계는 "CDC를 포함할지?"라는 질문 하나를 **정보가 가장 적은 시점에** 물었습니다: 그 답을
  이후 3개 단계 동안 아무도 사용하지 않았고, (예를 들어 CDC가 절대 복제할 수 없는 캐스케이딩
  외래 키를 감지하는) Evaluation은 아직 실행되지도 않은 상태였습니다. 또한 Data Migration이 이미
  가지고 있는 결정을 중복했습니다: 같은 CDC 선택이 거기에 3-way 마이그레이션 타입 선택기로
  존재했고 잠기지도 않았으므로, 타입을 두 번 결정하는 구조였습니다. 이 단계가 하던 일은 모두
  실제로 조치 가능한 곳으로 옮겼습니다:
  - **마이그레이션 타입**은 Data Migration에서, 호환성 리포트로 상황을 파악한 뒤에 선택합니다.
  - **CDC 인프라 배포**는 Data Migration의 Prerequisites 하위 단계에서 제공됩니다(v0.1.146).
    여기는 여전히 Full Load보다 앞이므로, 약 15~20분의 MSK 생성이 Evaluation보다 먼저 앞당겨지는
    대신 스냅샷과 겹쳐서 진행됩니다.
  - Connect는 이제 곧바로 **Evaluation**으로 넘어가며, 중복된 "Include CDC?" 컨트롤은 삭제되었습니다.
- **마이그레이션 타입 배너가 이제 모든 단계에 표시됩니다.** 폐지된 단계가 이 배너를 숨겨야 했던
  유일한 화면이었기 때문에(2択 "Include CDC?" 컨트롤이 3값 배너와 충돌하는 것처럼 읽혔습니다),
  이제 여정 헤더가 드디어 모든 곳에서 동일합니다.
- **"Start over"가 고아가 된 CDC 인프라를 더 많은 경우에 경고합니다.** 이 경고는 마이그레이션
  타입이 **여전히** CDC 모드를 가리킬 것을 요구했는데, 이는 구멍이었습니다: 타입은 자유롭게 바꿀 수
  있으므로, MSK를 배포한 뒤 Full-load-only로 되돌린 사람은 아무 경고도 받지 못하고 과금되는
  클러스터를 조용히 남길 수 있었습니다. 이제 입력된 인프라 값 — 또는 새 세션이 절대 다시 발견하지
  못하는 기본값이 아닌 스택 이름 — 만으로도 충분합니다.

### Fixed

- **읽을 수 없는 저장된 세션이 더는 페이지를 깨뜨리지 않습니다.** SQLite 세션 저장소가 payload를
  오류 처리 없이 파싱했고, `SessionSnapshot`과 `WorkflowState` 둘 다 `extra="forbid"`이므로 —
  더 새로운 빌드가 쓴(또는 이후 제거된 필드를 담은) 스냅샷은 페이지 빌드에서 예외로 터져 복원된
  진행 상황만 잃는 게 아니라 도구 전체를 쓸 수 없게 만들었습니다. 이제 경고를 남기고 새로
  시작하며, S3 저장소와 동일하게 동작합니다.

### Compatibility

- `WorkflowStep.MIGRATION_PLAN`과 `WorkflowState.migration_plan`은 **back-compat 전용으로
  유지**됩니다(기존 `data_migration` 별칭과 동일). 필드를 제거하면 이를 담고 있는 기존 스냅샷이
  모두 검증에 실패합니다. 참조 세션 저장소의 19개 스냅샷은 전부 그대로 로드됩니다.
- 폐지된 단계에 **파킹된 세션**은 복원 시 Evaluation으로 리디렉션됩니다(19개 중 8개가 해당).
  이전처럼 조용히 Connect 화면으로 떨어지지 않습니다.
- 발표 자료(`docs/tech-talk-*`, `docs/full-load-cdc-slides-*`)는 저장소에서 제거되었습니다.
  이제 `docs/`에는 사용자 매뉴얼과 UI 스크린샷만 남습니다.
- README/배포 문서의 스크린샷이 **정적 PNG**(`docs/demo-ui.png`)로 바뀌었고, 5단계 UI에서 다시
  캡처했습니다. 기존 애니메이션 GIF는 폐지된 6단계 사이드바와 낡은 버전 칩이 프레임에 박혀
  있었습니다.

## v0.1.146

### Added / Changed

- **이제 Data Migration 단계에서 CDC 인프라를 배포할 수 있어, 약 15~20분의 MSK 생성이 Full Load와
  겹쳐서 진행됩니다.** 기존에는 배포 폼이 CDC 하위 단계 안에만 있었는데, Full Load + CDC
  마이그레이션에서 그 지점은 스냅샷이 **끝난 뒤에야** 도달합니다. 그래서 대기가 직렬화되었습니다:
  적재가 끝나고 나서야 약 15~20분의 프로비저닝이 시작됐습니다. 이제 **Prerequisites** 하위 단계
  하단에서 제공되며(여전히 Full Load보다 앞), 배포가 백그라운드로 돌아가니 스냅샷을 지금 시작하라고
  명시적으로 안내합니다. 깊은 CDC 하위 단계의 폼도 그대로 유지됩니다(아무것도 배포하지 않은 채로 CDC에
  도달하는 세션이 여전히 가능합니다).
  - 마이그레이션 타입 타일이 아니라 Prerequisites가 올바른 위치입니다: 점검을 실행하는 행위가 확정된
    테이블 셋을 고정하고 잠그며, 커넥터의 테이블 목록과 토픽 파티션 계획이 모두 그것을 필요로 합니다.
  - 이 섹션은 상황에 맞게 바뀝니다: 미배포 → 폼, 배포 중 → 실시간 진행 + "지금 Full Load를
    시작하세요", 이미 배포됨 → 짧은 "준비됨, 여기서 할 일 없음", 다른 이름으로 발견됨 → 두 번째 MSK
    클러스터 비용을 내지 말고 attach. 계정 전체 탐색이 보고하기 전에는 **아무것도** 렌더하지 않으므로,
    중복 클러스터 가드가 채워지기 전에 신규 배포 폼이 나타나는 일은 없습니다.
- **선행 조건 점검이 이제 실제로 커버한 테이블 셋을 기록합니다.** 리포트가 생기는 순간 선택기가
  잠기므로 그 셋이 곧 마이그레이션 범위인데, 사용자가 선택기를 건드리지 않은 경우에는 기본값으로만
  암시되어 저장된 선택이 비어 있었습니다. 그러면 이를 읽는 모든 곳이 "테이블 없음"으로 해석되었습니다:
  Full Load watermark가 생기기 전에 시작한 CDC 배포는 커넥터 테이블 목록이 비고 토픽 파티션 계획이
  균일하게 처리되었습니다.
- **진행 중인 CDC 인프라 배포가 이제 모든 화면에서 보입니다.** 사용자가 자리를 떠도 되는 유일한 CDC
  작업인데, 화면 간 배너는 stop/delete만 다루고 있었습니다 — 그래서 Data Migration을 벗어나면 아직
  돌아가는지 알 방법이 없어 사용자가 그것을 기다리며 앉아 있을 수 있었습니다. 이제 배너가 진행 중인
  배포도 알리고, Full Load가 막히지 않는다는 점을 다시 강조합니다.
- **Evaluation의 CDC 전용 외래 키 발견 항목을 CDC를 선택하는 지점에서 보여줍니다.** 평가는 자동
  `ON DELETE`/`ON UPDATE` 동작이 걸린 외래 키를 이미 감지합니다: MySQL은 이를 InnoDB 내부에서 자식
  행에 적용하므로 바이너리 로그에 남지 않고, CDC는 볼 수 없으며, DSQL(외래 키 없음)은 다시 수행할 수도
  없습니다 — 자식 행이 대상에 조용히 남겨집니다. 이 항목의 권고는 "CDC를 시작하기 전에"로 시작하는데,
  정작 사용자가 CDC 사용 여부를 알기 **전에** 읽는 Evaluation 리포트에만 나타났습니다. 이제 CDC
  마이그레이션 타입을 선택하면 영향받는 테이블을 바로 알려줍니다.

### Fixed

- **CDC 인프라 배포의 진행 예상 시간이 더는 실제보다 짧게 표시되지 않습니다.** `ensure_bucket`과
  `upload_plugins` 단계는 약 43 MiB의 커넥터 플러그인을 업로드하는데도 예상치가 없어서, 배포 중
  사용자의 유일한 신호인 총 ETA가 콜드 스타트 기준 약 1분가량 짧게 표시되었습니다.

## v0.1.145

### Fixed

- **Full Load만 실행한 뒤 CDC를 추가할 때 CDC 선행 조건 점검을 건너뛰던 문제를 수정했습니다.**
  선행 조건 리포트는 의도적으로 저장하지 않기 때문에, 한 번 적재가 실행된 뒤에는 리포트가 없어도
  실행 가드가 이를 면제해 줍니다 — 재접속한 사용자가 완료된 Full Load를 다시 실행할 수 있게 하는
  장치입니다. 그런데 이 면제가 **실제로 게이트를 통과시킨 모드로 한정되지 않아서**, "Full Load만
  먼저 하고 나중에 CDC 추가" 경로에서 Full Load의 통과가 **CDC** 모드에까지 상속되었습니다:
  Prerequisites가 "완료"로 접히고, **바이너리 로그 형식이 한 번도 검증되지 않은 채로** CDC
  하위 단계가 열렸습니다. `STATEMENT`/`MIXED` 형식이거나 `binlog_row_image=FULL`이 아닌 소스는
  절대 스트리밍할 수 없으므로, 이 문제는 과금되는 커넥터 생성 약 26분 뒤에 진단 불가한 실패로만
  드러났습니다. 이제 실행을 게이트한 모드를 기록(및 영구 저장)하고, 다른 점검이 필요한 전환에는
  그 점검을 요구합니다. 이전 스냅샷에는 이 필드가 없으므로 기존의 관대한 동작이 유지되어 재접속이
  강제로 막히는 일은 없습니다.
- **사이드바의 Data Migration 실행 가드가 화면 내 가드와 일치하게 되었습니다.** 모드를 넘기지
  않고 가드를 호출해 조용히 Full Load로 기본값 처리되었기 때문에, CDC 마이그레이션 타입에서는
  사이드바 Run 버튼이 활성화되어 보이는데 화면 안의 버튼은 (CDC 상위 집합으로 올바르게 게이트되어)
  비활성인 상태였습니다. 이제 두 곳 모두 선택된 마이그레이션 타입에서 모드를 유도합니다.

### Added

- **Deploy CDC infrastructure와 Start CDC에 자체 선행 조건 게이트가 추가되었습니다.** 두 액션은
  지금까지 하위 단계 순서(Prerequisites → Full Load → CDC)에 의존해 점검이 먼저 실행되었음을
  보장받았습니다 — 마이그레이션 타입을 이른 시점에 고르기 때문에만 성립하던 암묵적 보장입니다.
  이제 두 액션 모두 CDC 모드 점검이 실행되고 **`BINLOG_ROW_FORMAT`이 통과**했을 것을 명시적으로
  요구하며, 과금 인프라가 만들어지기 전에 무엇을 고쳐야 하는지(RDS라면 파라미터 그룹 변경 + 재부팅)
  설명합니다. 이 게이트는 무관한 필수 실패(예: 테이블별 대상 스키마 점검)는 의도적으로 무시합니다 —
  그건 Full Load 가드가 이미 보고하므로 한 문제를 두 번 알리지 않습니다.
- **Start CDC가 스냅샷 시점의 바이너리 로그가 이미 삭제된 경우 경고합니다.** watermark는 Full Load
  **시작** 시점에 캡처되므로, 긴 적재 시간 + 약 15~20분의 인프라 생성 + 커넥터 생성이 모두 지난
  뒤에야 Debezium이 그 위치를 읽습니다. 그 사이 소스가 해당 로그를 삭제했다면 무손실(gapless)
  인계는 불가능하고, 올바른 복구 방법은 새 스냅샷뿐입니다. 이제 커넥터 생성 전에 읽기 전용
  `SHOW BINARY LOGS`를 한 번 실행해서 사라진 로그, 아직 남아 있는 가장 오래된 로그, 보존 기간을
  늘리는 명령을 함께 알려줍니다 — 약 26분 뒤 진단 불가한 `CREATE_FAILED`(MySQL 오류 1236)로
  실패하는 대신입니다. 이는 **차단이 아니라 경고**이며(간극을 알고도 시작하는 것은 의도적일 수
  있습니다), 판단할 수 없는 경우에는 조용히 넘어갑니다 — watermark가 없거나, 수동 시작 위치를
  쓰거나, 해당 구문/권한을 쓸 수 없는 경우입니다.

## v0.1.144

### Fixed

- **CDC 인프라 배포가 더는 "CDC 스트리밍 중"으로 위장하지 않습니다.** 약 15~20분이 걸리는
  인프라 배포(`create_stack`: MSK Serverless, 네트워킹, 플러그인, IAM)는 **커넥터를 만들지
  않습니다** — 템플릿이 두 커넥터를 모두 `HasBootstrapServers` 조건에 걸어두고, 인프라 패스는
  그 값을 비워두기 때문입니다. 따라서 배포 중에는 아무것도 스트리밍되지 않습니다. 그런데 "CDC가
  스트리밍 중인가?" 판정이 진행 중인 **모든** CDC 라이프사이클 작업을 인프라 배포까지 포함해
  세고 있었기 때문에, (예: Migration plan 단계에서) 배포를 시작한 뒤 Data Migration을 열면
  파이프라인이 살아 있는 것처럼 동작했습니다:
  - **Data Migration이 `Success`로 승격**되어 **한 행도 적재되지 않은 상태로 Validation이
    열렸습니다.** 이 승격은 되돌아오지 않으므로 잘못된 상태가 **영구 저장**되어 재시작 후에도
    남았습니다.
  - **Start Full Load가 비활성화**되고 "CDC가 스트리밍 중 — 먼저 CDC를 중지하세요"라는 잘못된
    툴팁이 떴으며, 테이블 선택기도 잠겼습니다.
  - **"Drop & reload" 재실행이 조용히 append로 바뀌었습니다**: 라이브 sink가 대상에 쓰는 동안은
    DROP이 억제되므로, 재적재가 오래된 행을 갱신하지 않고 건너뛰었습니다("신규 0건 + 기존 N건").
  - Schema Conversion 단계에서 **스키마 적용이 차단**되었습니다. Data Migration(CDC를 중지할 수
    있는 유일한 곳)은 그 단계를 선행 조건으로 잠겨 있으므로 사용자는 갇히게 됩니다.
  이제 `kind="infra"` 작업은 제외됩니다. **커넥터 수준** 작업(Start / Stop / Delete CDC)이나
  실제로 스트리밍 중인 파이프라인만 인정됩니다. 탐지된 커넥터와 스택 phase `running`은 여전히
  우선하므로, CDC 라이브 안전장치는 모두 그대로입니다.
- **인프라 배포 내내 선행 조건 "Check" 버튼이 비활성화되던 문제를 수정했습니다.** 별개의 두 번째
  경로가 있었습니다: 패널이 CloudFormation의 모든 `*_IN_PROGRESS` 상태를 진행 중인 마이그레이션
  작업으로 취급해서, `CREATE_IN_PROGRESS` 동안 약 15~20분간 읽기 전용 점검을 쓸 수 없었습니다 —
  정작 그때가 점검을 돌려야 할 시점입니다. 첫 배포만 `create_stack`을 쓰므로(Start / Stop CDC는
  `update_stack` → `UPDATE_IN_PROGRESS`), 이제 `CREATE_IN_PROGRESS`는 "인프라 프로비저닝 중,
  아직 스트리밍 없음"으로 인식되어 점검을 그대로 쓸 수 있습니다. `UPDATE_IN_PROGRESS` /
  `DELETE_IN_PROGRESS`는 여전히 진행 중인 작업으로 셉니다.

이 두 수정으로 약 15~20분의 MSK 생성이 Full Load 뒤에 직렬화되지 않고 **겹쳐서** 진행됩니다 —
스냅샷을 적재하는 동안 배포가 백그라운드로 돌아갑니다.

## v0.1.143

### Fixed

- **적재 후 인덱스 생성 실패가 더는 완전히 적재된 테이블을 실패로 만들지 않습니다.** secondary
  index는 모든 행을 쓴 **뒤에** `CREATE INDEX ASYNC`로 생성되는데, 그 오류가 import 밖으로
  전파되어 **데이터가 완전히 적재된** 테이블이 `FAILED`로 표시됐습니다. 그 결과 빠진 것이 없는
  테이블 때문에 **Validation 게이트가 막혔습니다.** 재실행도 도움이 되지 않았습니다 — 주된
  원인(DSQL의 24개 인덱스 제한)이 일시적 오류가 아니어서 매번 같은 지점에서 실패했습니다.
  - 인덱스 실패를 **격리**합니다: 데이터 적재는 성공으로 보고되고(`failures=0`, 모든 행 존재),
    실패는 `BatchedImportResult.index_failures`로 따로 전달됩니다.
  - **하나가 실패해도 나머지는 계속 생성합니다.** 각 DDL을 독립적으로 시도하므로 남은 인덱스가
    만들어집니다(기존에는 첫 실패에서 루프가 중단됐습니다).
  - Full Load 결과에 **info** 톤 블록으로 표시합니다 — *"Indexes not created (N) — the data
    loaded completely"*. 데이터가 빠진 게 아니므로 실패 목록·격리 행과 분리했습니다. 에러 로그에
    어떤 인덱스가 왜 실패했는지, 그리고 재실행이 필요 없다는 점이 담깁니다.
  - 멀티프로세스 적재 경로에도 적용되어 워커 모드에 따라 동작이 달라지지 않습니다.

## v0.1.142

### Added

- **Evaluation이 Aurora DSQL의 테이블당 인덱스 제한을 검사합니다**(`TOO_MANY_INDEXES`).
  DSQL은 테이블당 **인덱스 24개**를 허용하며(MySQL은 64개), **PK 인덱스가 이 한도에
  포함됩니다** — 실제 클러스터로 검증했습니다(PK가 있는 테이블에서 24번째 `CREATE INDEX`가
  실패하고, 그때 `pg_indexes`가 PK를 포함해 24행을 보였습니다). 따라서 이관된 테이블은
  **secondary index를 최대 23개**까지 가질 수 있고, 소스에서 읽은 인덱스 목록을 이 값과
  비교합니다.
  - 계획 단계에서 잡는 이유: 그러지 않으면 최악의 시점에 드러납니다. secondary index는
    **적재 후** `CREATE INDEX ASYNC`로 생성되므로, 한도 초과는 **Full Load가 모든 행을 다 쓴
    뒤에야** 발생합니다 — 수 시간짜리 적재가 실패 테이블로 끝나고, 재실행으로도 해결되지
    않습니다(한도는 일시적 오류가 아님).
  - **MANUAL**로 분류: 사용되지 않거나 중복인 인덱스가 흔하므로 보통 몇 개를 삭제하면
    해결됩니다(표시 내용이 `sys.schema_unused_indexes`를 안내). 메시지에 양쪽 개수, 정확한
    오류 코드(`54000`), 그리고 언제 터질 문제인지가 담깁니다.

- **Evaluation이 CDC로 복제되지 않는 cascade 외래 키를 표시합니다**(`FK_CASCADE_CDC_GAP`).
  MySQL은 `ON DELETE/UPDATE CASCADE`(및 `SET NULL`/`SET DEFAULT`)를 **InnoDB 엔진 내부에서**
  수행하므로, 그 결과로 바뀐 자식 행 변경이 바이너리 로그에 기록되지 않습니다 — cascade 동작이
  트리거를 발동하지 않는 것과 같은 이유입니다. Debezium은 바이너리 로그를 읽으므로 이를 볼 수
  없고, Aurora DSQL은 외래 키가 없어 cascade를 대신 수행할 수도 없습니다. 결과적으로 자식 행이
  **오류도 경고도 없이** 대상에 남습니다. (MySQL 버그 #32506 — 코드 수정 없이 "문서화된 동작"으로
  종결. 이 도구만이 아니라 binlog 기반 CDC 도구 전체의 한계입니다.)
  - 참조 동작을 인트로스펙션 시 수집합니다(`ForeignKeyDef.on_delete`/`on_update`). 소스
    리플렉션이 이미 반환하는 정보를 읽으므로 추가 소스 쿼리는 없습니다.
  - **MANUAL**로 분류(UNSUPPORTED 아님): 테이블 자체는 문제없이 이관되지만 cascade를
    애플리케이션으로 옮겨야 합니다 — DSQL에는 외래 키가 없으므로 어차피 필요한 작업입니다.
    표시 내용에 구체적 동작, CDC가 놓치는 이유, 그리고 임시 안전망(Validation의 orphan 레코드
    검사 + 최종 비교 전 소스 쓰기 정지)이 함께 담깁니다.
  - `RESTRICT`/`NO ACTION`은 표시하지 **않습니다**: 부모 변경을 거부할 뿐이라 기록되지 않는
    자식 쓰기를 만들지 않습니다.

## v0.1.141

### Fixed

- **CDC 라이프사이클 액션이 활동 로그에 "started"만이 아니라 결과까지 기록합니다.** Deploy
  infrastructure / Start CDC / Stop CDC / Delete infrastructure는 각각 수 분~수십 분이
  걸리는데 제출 시점만 기록되어, 성공했는지·실패했는지·얼마나 걸렸는지가 남지 않았습니다.
  그래서 컷오버 시점에 가장 중요한 질문 — *Stop이 정말 성공했는가, 언제?* — 에 감사 로그로
  답할 수 없었습니다. 커넥터 상태 전이가 유일한 대리 지표였는데 그건 UI 폴러가 기록하므로,
  운영자가 다른 화면에 있는 동안 완료된 액션은 아예 기록되지 않았습니다(Start CDC 소요 시간을
  로그에서 복원하려면 이후 폴링 줄로 추측해야 했습니다).
  - 각 라이프사이클 잡 본문을 감싸서 **잡 스레드에서** 결과를 기록합니다(UI 표시 상태와
    무관): 경과시간과 함께 `success`, 경과시간+오류와 함께 `failure`, 협조적 취소는 `info`
    (`run_cdc_*`는 취소 시 정상 반환하므로 예외가 아니라 잡 핸들이 "중단"과 "완료"를 구분).
  - 실패는 계속 재던져지므로 JobManager가 잡을 `FAILED`로 표시하는 동작은 그대로입니다.
  - `core` 배포자는 건드리지 않았습니다 — `core`는 의도적으로 활동 로그에 의존하지 않으므로
    로깅은 UI 계층에 둡니다(Full Load와 동일한 패턴).
  - 알려진 한계: 액션 중간에 프로세스가 죽으면 그 잡은 `started` 줄만 남습니다(재시작 시
    JobManager가 `FAILED`로 정리하지만 활동 이벤트는 남기지 않음).

## v0.1.140

### Fixed

- **실패한 소스 읽기가 재시도 대기 중에 MySQL 연결을 계속 붙잡던 문제 수정.** 소스 행 스트림은
  제너레이터이고 자체 `finally`에서 엔진을 dispose하므로, 버려진 스트림은 close되거나 GC될
  때까지 연결을 유지합니다 — 그리고 예외를 던진 프레임이 그 참조를 잡고 있습니다. 그래서
  v0.1.139의 재시도는 죽은 연결을 열어둔 채 failover 백오프(최대 60초)를 전부 기다린 뒤 다시
  읽기 위해 또 하나를 열었습니다. 16 테이블 × 8 샤드에서는 **방금 승격된 Aurora writer가 가장
  취약한 순간에 소스 연결 수가 두 배**가 되어 `1040 Too many connections` 위험이 있었고, 그
  경우 테이블이 그대로 실패했습니다.
  - `migrate_table`이 로드 실패 시 자신이 만든 행 스트림을 닫으므로, 예외가 빠져나갈 때 연결이
    해제됩니다.
  - 재시도의 백오프 대기를 `except` 블록 **밖으로** 옮겨, 대기 전에 traceback(그리고 실패한
    시도의 프레임과 제너레이터)이 정리됩니다.
  - 실제 코드 경로에서 검증: 대기가 시작되기 **전에** 연결이 dispose됩니다.

### Added

- **소스의 `Too many connections`도 재시도하며, 전용 안내를 제공합니다.** MySQL 1040/1203은
  자기유발적이고 자연히 해소되므로(failover 시 모든 리더가 동시에 재연결하고, 다른 리더가
  끝나면 슬롯이 빕니다) transient로 분류합니다. 다만 안내는 failover와 다릅니다 — 기다리는 것이
  해결책이 아니므로 `FULL_LOAD_TABLE_PARALLELISM`/`FULL_LOAD_READER_SHARDS`와 소스의
  `max_connections`를 짚어줍니다.
- **reader shard 수가 clamp되면 이를 알립니다.** 동시 소스 리더는 32개로 제한되는데
  (`table_parallelism × reader_shards`), 이 상한이 설정값을 줄일 때 이전/이후 값과 이유를
  로그에 남깁니다. 기존에는 조용히 더 적은 리더로 로드해서 설정이 무효인 것처럼 보였습니다.

## v0.1.139

### Added

- **Full Load이 소스 Aurora failover를 견딥니다.** writer 승격(패치, 인스턴스 교체, AZ
  이벤트)은 열린 MySQL 연결을 모두 끊으므로 수 시간짜리 로드는 이를 만나게 되는데, 기존에는
  진행 중인 테이블이 그냥 실패하고 사람이 Re-run을 누를 때까지 기다렸습니다. 이제 해당
  테이블을 **자동으로 다시 읽습니다**(기본 3회, 15초 → 30초 → 60초 백오프 — DNS가 승격된
  writer로 재지정될 시간을 줍니다).
  - 재시도는 죽은 읽기를 마지막 PK에서 **이어받지 않고, 새 consistent snapshot으로 테이블을
    처음부터 다시 읽습니다.** 이어받으면 서로 다른 두 MySQL 스냅샷이 한 테이블에 섞여 어떤
    단일 시점에도 대응하지 않게 되고, gapless Full Load → CDC 핸드오프는 각 테이블이 런의
    워터마크 시점으로 일관되다는 전제에 의존합니다. 이미 쓰인 행은 idempotent 로드가
    건너뛰므로 재시도 비용은 재읽기 I/O뿐이고 중복은 생기지 않습니다. (reader 샤딩을 쓰면
    각 샤드가 이미 자체 스냅샷을 가지므로 해당 샤드만 다시 읽어 비용이 더 줄어듭니다.)
  - **연결 수준** 실패만 재시도합니다(MySQL 2013/2006/2003/2002/2055/1053/1077/1079/1927 및
    소켓 타임아웃). 데이터/스키마 오류는 이전처럼 즉시 실패합니다 — 재시도해도 같은 실패까지
    지연만 늘 뿐입니다.
  - 단일 프로세스 경로뿐 아니라 **멀티프로세스 로드 경로(대규모 기본값)에도 적용**되어 워커
    모드에 따라 런이 다르게 동작하지 않습니다. 재시도 시 대상이 방금 비워졌다는 가정을
    올바르게 해제하므로, 실패한 시도가 이미 쓴 행과 재읽기가 충돌하지 않습니다.
  - 백오프 대기 중에도 사용자 **Stop**이 즉시 반영됩니다(대기가 끝난 뒤가 아니라).
  - 조정 가능: `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS`(1 = 끄기, 기존 동작),
    `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_BACKOFF_SECONDS`.

### Changed

- **소스 연결 끊김이 스스로를 설명합니다.** 재시도가 모두 소진되면, 테이블 오류가 더는
  `OperationalError: (2013, 'Lost connection to MySQL server during query')` 같은 원시
  텍스트로만 보이지 않습니다. 이것이 보통 Aurora failover이며, 소스는 변경되지 않았고(로드는
  읽기만 함), 로드가 idempotent하고 PK 기준으로 재개되므로 재실행이 안전하다(빠진 부분만
  채움)는 설명이 함께 표시됩니다.

## v0.1.138

### Fixed

- **완전히 로드된 Full Load 테이블이 소스 추정치의 과대추정 때문에 미완료로 보고되던 문제 수정.**
  테이블별 `Progress`와 완료 판정이 워터마크의 scan-free `information_schema` 카운트를 분모/
  비교 대상으로 썼습니다. 이 추정치는 InnoDB 인덱스 샘플링에서 나오며 **양방향으로** 틀리므로,
  과대추정이 발생하면 로더가 끝까지 스트리밍한 테이블이 **"91%"로 표시되고 mismatched로
  집계**되어 유실이 없는데도 유실을 암시했습니다.
  - `DONE` 테이블은 이제 정의상 **100%**입니다: export는 PK keyset으로 테이블을 소진할 때까지
    스트리밍하므로 완료 자체가 완전성의 증거이며, 추정치와의 일치에 의존하지 않습니다.
  - `complete`는 부족분이 추정치의 샘플링 허용범위를 넘지 않는 한 완료된 테이블에 `True`를
    반환합니다. 따라서 실제로 잘린 로드는 계속 표시되고, 수 % 차이는 더는 표시되지 않습니다.
  - 추정치보다 **많이** 로드된 경우(흔한 과소추정)는 100% 캡에 가려지지 않고 Rows 툴팁에
    퍼센트와 함께 정상임이 명시됩니다.

### Changed

- **Full Load 테이블이 소스 수치가 근사치임을 명시합니다.** 열 헤더가 **Rows (target / source
  est.)**로 바뀌고, 샘플링 오차·타깃이 소스를 초과하는 것이 정상인 이유·완료 테이블이 100%인
  것은 두 숫자가 일치해서가 아니라 로더가 소진했기 때문임을 설명하는 ⓘ 툴팁이 추가됐습니다.
  정확한 비교는 여전히 Validation(4단계)입니다.

- **CDC 상태 테이블이 정상 테이블을 "target ahead"로 오탐하던 문제 수정.** 이 화면의 Source
  rows는 scan-free `information_schema` **추정치**인데(대규모 소스에 `COUNT(*)` 풀스캔을 하지
  않기 위함), consistency 판정이 여기서 정확한 타깃 `COUNT(*)`를 빼고 그 차이를 이상으로
  취급했습니다. InnoDB는 이 추정치를 인덱스 샘플링으로 구하므로 흔히 수 %를 *적게* 세고,
  따라서 완전히 정상인 타깃이 추정치를 초과합니다 — 실제 11개 테이블 스키마에서 **8개가
  amber "target ahead" 배지**를 달았고, quarantined는 0이고 스트림도 전부 caught up이었습니다.
  - `"target ahead"` 판정을 **제거**했습니다. 타깃이 추정 소스 카운트를 넘는 것은 정상입니다.
  - 판정은 실제로 정확하고 저비용인 신호에 의존합니다: DLQ, 시간 기반 `ReplicationLagMs`,
    `MAX(pk)` 선두 위치. *추정치* 대비 부족분은 샘플링 허용범위를 넘을 때만 "rows missing"으로
    올라가므로, 실제 데이터 유실은 계속 보고되고 통계 노이즈는 보고되지 않습니다.
  - 등호 주장은 **정확한** 소스 카운트일 때만 허용됩니다(`counts_comparable`). `in_sync`는
    소스가 추정치면 거짓 음성 대신 "판정 불가"를 반환합니다.

### Changed

- **CDC 테이블이 Source rows가 근사치임을 명시합니다.** 열 헤더가 **Source rows (est.)**로
  바뀌고, 샘플링 오차를 설명하며 정확한 비교는 Validation(4단계)로 안내하는 ⓘ 툴팁이
  추가됐습니다. 셀마다 반복되던 `(est.)` 접미사는 제거했습니다(이제 드문 *exact* 경우만 표시).
  Consistency 툴팁과 "How to read this table" 범례도 초록색이 "이상 없음"이지 정확한 일치의
  증명은 아니라고 밝힙니다.

## v0.1.137

### Added

- **Fast sweep로 "row count만 검증된" 테이블도 그 자리에서 깊게 재검증 가능.** 기존에는 해당
  각주가 *"Fast sweep을 끄고 전체를 re-run하라"*고만 안내했습니다. 이제 **Deep-check N
  count-only table(s)** 버튼이 생겨, 그 테이블들만 이번 런이 건너뛴 checksum / record
  reconciliation으로 다시 비교하고 결과를 기존 리포트에 머지합니다 — v0.1.136이 실패
  테이블에 도입한 것과 같은 개별 테이블 메커니즘입니다. 통과한 테이블 중에서 재검증이
  실제로 의미 있는 유일한 경우입니다(행 단위 동일성이 증명된 적 없으므로).
  - 무의미한 경우에는 버튼을 숨깁니다: `ROW_COUNT` 모드 + reconciliation 없음이면 더 깊게
    돌릴 검사가 없어 같은 count 비교를 반복할 뿐이므로, 버튼 대신 기존의 정직한 "Fast
    sweep 끄고 re-run" 안내를 그대로 둡니다.
  - 그 외 통과한 테이블에는 여전히 재검증 버튼이 없습니다 — 검사가 추가되는 곳(실패 테이블,
    또는 count-only fast-sweep 테이블)에만 노출됩니다.

## v0.1.136

### Added

- **Validation에서 전체 재실행 없이 개별 테이블만 다시 검증.** row count나 checksum이
  mismatch된 테이블은 "Tables needing attention"의 각 항목에 **Re-check** 버튼이 생깁니다
  (실패 테이블이 여러 개면 **Re-check all N tables**도 함께). 해당 테이블만 다시 비교한 뒤
  결과를 기존 리포트에 **머지**하므로 나머지 테이블의 판정과 전체 cut-over go/no-go가 그대로
  유지되면서 갱신됩니다 — 마지막 실패 테이블을 고치면 몇 시간짜리 전체 재실행 없이 판정이
  "Ready for cut-over"로 바뀝니다.
  - 재검증은 **원래 런의 옵션**(비교 모드, reconciliation, orphan check)을 리포트 자체에서
    복원해 사용하므로 머지된 리포트가 자기모순에 빠지지 않고, 재접속으로 복원된 리포트도
    재검증할 수 있습니다. Fast sweep은 재검증에서 **강제 off** — 이미 다르다고 아는 테이블이라
    checksum/reconciliation이야말로 돌려야 하는 검사입니다.
  - 시점이 섞인 사실을 명시합니다: **"N table(s) re-checked at &lt;시각&gt; — newer than the rest
    of this run"**(대상 테이블 나열). 판정이 두 시점을 함께 반영하기 때문이며, 이 표시는
    재접속 후에도 유지됩니다.
  - 재검증은 완료된 스텝 위에서 돌아갑니다(스텝은 **Done** 유지, 리포트도 화면에 남고) 해당
    행에만 "Re-checking…" 인라인 표시가 붙습니다. validation job 슬롯을 하나만 공유하므로
    재검증 중에는 "Re-run validation"이 비활성화되고 그 역도 같습니다 — 전체 재실행이 재검증
    작업을 고아로 만들거나 머지 대상 리포트를 지우는 일이 없습니다.
  - 재검증을 시작할 수 없는 경우(예: 리포트 생성 이후 단수명 DSQL 타깃 토큰 만료)는 **"Could
    not re-check those tables"** 별도 notice로 알리고 기존 리포트를 건드리지 않습니다 —
    "Validation failed"로 표시되지 않습니다.

## v0.1.135

### Fixed

- **CDC 이후 JSON 컬럼 때문에 Validation이 "data differs"로 오탐하던 문제 수정.** MySQL `JSON`은
  Postgres `json` 컬럼으로 매핑되고 checksum이 원문 텍스트를 비교하는데, MySQL은 공백 있는
  정규형(`{"k": "v"}`), CDC로 쓰인 행은 Debezium compact(`{"k":"v"}`) — 논리적으로 같지만 텍스트가
  달라 JSON 있는 CDC-touched 행이 실패했습니다(Full Load 행은 일치). 이제 JSON을 checksum에서
  제외(FLOAT/DOUBLE처럼)하며 row count·그 외 컬럼은 계속 검증합니다. `customers`/`products`/
  `suppliers` 오탐의 원인이었습니다.

### Changed (checksum 크로스엔진 하드닝)

- **소스 MySQL 세션을 UTC로 고정**(`SET time_zone='+00:00'` — 연결 테스트/인트로스펙션/validation/
  Full Load 스트림의 모든 소스 엔진). MySQL `TIMESTAMP`는 UTC로 저장되지만 세션 타임존으로 읽혀,
  UTC가 아니면 대상의 UTC 렌더링과 checksum에서 어긋날 수 있었습니다. (`DATETIME`은 wall-clock이라
  영향 없음.)
- **Validation이 마이그레이션 제외 컬럼을 스킵**(예: CDC oversized-LOB 제외): 대상에 쓰이지 않은
  컬럼은 checksum에서 빼서 항상 "다름"으로 뜨지 않게 합니다(PK는 절대 제외 안 함).

## v0.1.134

### Changed

- **CDC 스트리밍 중 적용 불가한 액션을 툴팁 경고만이 아니라 시각적으로 비활성(grey out) 처리:**
  - **Start / Re-run Full Load**를 CDC 실행 중엔 **비활성화**(기존엔 경고만 뜨고 클릭 가능했음)
    — 실행 시 스트림과 충돌. 툴팁/힌트로 "Stop CDC 먼저" 안내.
  - **CDC start point**는 잠금 상태였지만 잠긴 것처럼 안 보였는데, 이제 라디오 선택과 수동
    GTID/binlog 입력을 **명확히 흐리게(muted + not-allowed 커서)** 처리해 "Locked" 배지와
    일치시킴.

## v0.1.133

### Changed

- **Inserts / Updates / Deletes 셀을 색상 있는 숫자만 표시** — 앞의 아이콘(＋ / 연필 / −)을
  제거했습니다(컬럼 헤더 + 초록/파랑/빨강 색상으로 이미 구분됨). 헤더 ⓘ 툴팁도 한 문장으로
  간결화했습니다.

## v0.1.132

### Changed

- **테이블별 CDC 모니터에 Inserts / Updates / Deletes 컬럼을 각각 분리**(DMS 스타일)해,
  기존의 단일 "Changes since Full Load" 셀을 대체했습니다. 각 컬럼은 CDC가 스트리밍을 시작한
  이후의 **누적 카운터**이며 색상 코딩(초록 insert / 파랑 update / 빨강 delete)됩니다.

### Fixed

- **I/U/D 카운트가 떴다 사라지는 깜빡임 수정.** applied-ops 읽기는 best-effort라, 폴 한 번이
  비거나 실패하면(CloudWatch throttle/타임아웃, 테이블 일시적 빈 값) 저장값을 빈 맵으로
  덮어써 컬럼이 blank됐습니다. 카운트는 누적(단조 증가)이므로, 이제 비어있지 않은 읽기는
  마지막 값에 **병합**하고 빈 읽기에는 **덮어쓰지 않아** 카운터가 유지되며 증가만 합니다.
- **테이블 헤더 ⓘ 툴팁(Stream lag, Consistency 등)이 hover 중 닫히던 문제 수정.** 기존엔 ~5초
  폴마다 테이블 전체가 다시 그려져 툴팁이 사라졌습니다. 이제 테이블 요소 + 헤더 툴팁은 **한 번만**
  생성하고 행 데이터만 **제자리에서 교체**하므로, 툴팁을 읽는 동안 닫히지 않습니다.
- **Stream lag / Consistency 설명을 더 이해하기 쉽게** 개선(헤더 툴팁과 범례 모두, 딱딱한
  메트릭 정의 대신 평이한 표현으로).

## v0.1.131

### Fixed

- **drain된 파이프라인을 세션 복원했을 때 Stream lag 패널이 사라지던 문제 수정.** 라이브 lag
  추세는 메모리상 롤링 버퍼라 영속화되지 않아, 재연결 시 CloudWatch `ReplicationLagMs`에서
  다시 시드합니다 — 그런데 이 지표는 이벤트 기반이라 소스를 멈춰(caught up) 최근 datapoint가
  없으면 시드할 게 없고, 차트는 ≥2 포인트가 필요하므로 **패널 전체가 숨겨져** 재연결 후
  stream-lag 신호가 아예 안 보였습니다. 이제 CDC가 살아있지만 그릴 추세가 없을 때 **"Caught up
  — no replication lag in the recent window"** 줄을 표시해 지표가 항상 존재하도록 했고,
  스트리밍 시작 전에만 완전히 숨깁니다.

## v0.1.130

### Changed

- **Validation 화면 텍스트 정리.** 5줄짜리 인트로를 한 문장으로 축약하고, 세 개의 상태 알림
  (No export watermark / CDC still streaming / Comparison in progress)은 헤더는 유지하되
  본문을 각각 핵심 한 줄로 줄였습니다. 그래서 세 상태가 동시에 뜨는 경우(watermark 없음 +
  CDC 활성 + 실행 중)에도 더 이상 텍스트 벽이 되지 않습니다. 알림 박스 자체는 실제 조건부
  상태를 전달하므로 유지하되 간결하게만 바꿨습니다.

## v0.1.129

### Changed

- **파이프라인이 drain되면 Change flow가 "idle"로 표시되도록 — 소스 커넥터의 heartbeat
  바닥을 흡수.** 소스(Debezium) 커넥터는 완전히 조용해지지 않습니다 —
  `heartbeat.interval.ms=300000`(5분)이 주기적으로 heartbeat을 방출해
  `SourceRecordPollRate`가 0이 아니라 작은 바닥(CloudWatch 평균 ~0.03/s)에 머뭅니다. 기존
  idle 임계값이 `0.01/s`라 이 heartbeat 잔량 때문에 소스를 멈춘 뒤에도 change-flow가
  "streaming"으로 보였습니다. 임계값을 `0.1/s`로 상향 — heartbeat 바닥 위, 실제 변경
  트래픽(보통 ≥1/s)보다는 훨씬 아래. 판정은 여전히 **source-poll·sink-send 둘 다** 임계값
  미만이어야 하므로, stall(소스는 생산 중인데 sink가 못 보냄)은 idle로 오분류되지 않고
  정확히 "streaming"으로 유지됩니다.

## v0.1.128

### Fixed

- **파이프라인이 drain된 뒤 Stream lag이 마지막 값에 고정되던 문제 수정.** `ReplicationLagMs`
  는 이벤트 기반 지표(싱크가 변경을 적용할 때만 datapoint 방출)라, cut-over를 위해 소스를
  quiesce하면 파이프라인이 방출을 멈춥니다. 그런데 reader가 15분 window 안에 남아있는 마지막
  datapoint를 계속 "현재" lag으로 반환해서, source-poll / sink-send rate는 이미 idle(0)로
  떨어졌는데도 Stream lag 차트/열이 최대 ~15분간 예: 1068 ms 에 flat하게 머물렀습니다. 이제
  최신 datapoint가 freshness 컷오프(~3분)보다 오래됐으면 없는 것으로 처리해, drain된
  파이프라인은 **caught up**으로 읽히고 소스가 조용해진 직후 차트가 0으로 떨어집니다.
  reader 측 수정(싱크 재배포 불필요).

### Changed

- **Data Migration / CDC 화면 정리: 상시 노출되던 장문 설명을 hover ⓘ 툴팁으로 이동(중복은
  삭제).** 상시 안내문은 화면에 익숙해지면 노이즈가 되므로, 설명은 hover로 옮기고 화면을 더
  깔끔하게 했습니다:
  - **Stream lag** 차트 캡션 → 제목 옆 ⓘ (제목 + `lag (ms)` 축이 기본 정보 전달).
  - **Tables to migrate** — "왜 테이블만(뷰/트리거/루틴 제외)" 문단 → 제목 ⓘ; "Locked —
    prerequisite 체크 재실행…" 줄 → 잠금 아이콘 툴팁으로 통합; 사전 선택 안내는
    `Pre-selected: N table(s) already on the target — untick any to skip.` 로 축약.
  - **CDC start point** — "스트리밍 시작 지점 / Automatic은 gapless" 문단 → 제목 ⓘ;
    "CDC has started — locked…" 줄 → **Locked** 배지 툴팁으로 통합.
  - **Stop CDC** — "커넥터가 스트리밍 중… Stop은 커넥터만 제거…" 상시 문단 삭제(스트리밍
    여부는 live status로, 영향은 Stop 확인 대화상자에 이미 명시), 버튼에는 짧은 안심 툴팁만.
  - **Change flow** — "변경이 계속 흐르는지 / cutover 시 idle로 떨어지는지 지켜보라" 문단과
    "CloudWatch, ~last few min" 출처 표기 → "Change flow" 헤더의 ⓘ 하나로 통합, 상태 줄 +
    source/sink rate 게이지만 남김.

## v0.1.127

### Changed

- **테이블별 CDC 모니터가 DMS 스타일 변경 분해(I/U/D)를 표시합니다.** "Net rows since
  Full Load" 열을 **"Changes since Full Load"** 로 교체 — 테이블마다 라이브 카운터 3개:
  **insert**(초록 `add`), **update**(파랑 `edit`), **delete**(빨강 `remove`). 이제 UPDATE
  트래픽이 처음으로 보입니다: 기존 net-rows 값은 insert − delete 만 합산하고 update 는
  건너뛰어서 update 위주 테이블이 유휴처럼 보였습니다. 여전히 스캔 프리(`COUNT(*)` 없음):
  DSQL 싱크가 단일 `NetRowsApplied` 대신 CloudWatch 메트릭 3개 — `InsertsApplied` /
  `UpdatesApplied` / `DeletesApplied`(네임스페이스 `MysqlDsqlMigrator/CDC`, 디멘션
  `Stack` + `Table`) — 를 방출하고, 컨트롤 플레인이 창(window) 단위로 각각 합산합니다.
  net rows 는 필요 시 여전히 (insert − delete)로 파생됩니다. 재빌드된 싱크 플러그인이
  필요하므로(`PLUGIN_VERSION` v21 → v22), 반영하려면 CDC 인프라를 **Delete + Deploy**
  해야 합니다.

## v0.1.126

### Changed

- **CDC Live status 폴리시(가독성↑·노이즈↓):**
  - **Change flow** rate 게이지가 Pipeline health 카드를 벗어나던 문제 수정(고정폭 막대 +
    안쪽 패딩), rate 단위를 `/s` 대신 **`rec/s`**(초당 변경 이벤트 레코드 —
    `SourceRecordPollRate` / `SinkRecordSendRate`)로 명시.
  - **Connectors**에 상태 **색상 배지**(초록 "Running" 등)를 되살려 한눈에 보이게(콤팩트
    한 줄 레이아웃 유지).
  - **"CDC behavior & limits"** 참고 섹션을 **기본 접힘**으로 — 정보성·장문이라 매 방문마다
    노이즈가 되지 않도록.
  - **"Runs on … cdc-stack"** 오리엔테이션 배너는 **cdc-stack 배포 전에만** 표시(배포됨/미확정
    시 숨김) — 매 방문 반복·재연결 시 깜빡임 방지.

## v0.1.125

### Fixed

- **이미 실행 중인 CDC 파이프라인에 재연결했을 때 CDC per-table 상태 뷰(및 라이브 지표)가
  비어 보이던 문제 수정.** per-table 테이블 집합(net rows·stream lag·라이브 lag 차트의 지표
  읽기 범위도 됨)이 **Full Load 잡의 chunk에서만** 유도돼서, Full Load 잡이 없는 세션(실행 중
  파이프라인에 재연결, 또는 CDC-only)은 파이프라인이 실제로 스트리밍 중인데도 빈 테이블 +
  lag/차트 없음으로 보였습니다. 이제 잡이 없으면 **라이브 스택 구성에서 reconcile된 테이블**로
  폴백합니다.

## v0.1.124

### Changed

- **Stream lag 차트가 라이브 in-place 시계열**이 되었습니다(기존엔 5초 폴링마다 통째로 다시
  그려져 깜빡였음). 차트 요소를 유지하고 제자리에서 갱신하므로 CloudWatch 그래프처럼 라인이
  끊김 없이 연장됩니다. **x=시간축, y=lag(ms)**. 데이터는 하이브리드 롤링 시계열 — CloudWatch
  1분 history로 시드(리로드에도 유지) 후 매 ~5초 폴링의 현재 최대 lag으로 연장(따라잡으면 0),
  ~15분으로 bounded. Live status 상단의 전용 "Stream lag" 패널로 이동.
- **Change flow(source poll / sink send)를 비주얼화** — 평문 대신 **동일 스케일의 막대 게이지
  2개**로 표시해, sink가 source를 따라잡는지(막대 일치)/뒤처지는지 한눈에 보입니다.
- **Full Load·CDC 통계 테이블의 상태 배지 통일** — 둘 다 동일한 **아웃라인 칩 + title-case**
  라벨로. (Full Load "Status" 배지는 솔리드·대문자였는데, CDC 테이블의 아웃라인 스타일 및
  디자인 시스템 규칙에 맞춤.)
- **Live status의 "Connectors" 목록을 미니멀하게** — 커넥터당 한 줄(상태 아이콘 + 역할 이름
  + 흐린 detail; raw 커넥터 id는 hover 툴팁으로 이동)로, 기존의 2줄(id + 아웃라인 배지)
  표기를 대체.

## v0.1.123

### Added

- **Stream lag 추세 라인 차트 — CDC "Pipeline health" 카드에 추가.** per-table "Stream lag"
  컬럼은 *현재* lag만 보여줘서, 스트림이 따라잡는 중인지 벌어지는 중인지(정확히 cutover
  판단 질문)를 알 수 없었습니다. 이 차트는 sink의 `ReplicationLagMs` 지표에서 **최근 ~15분
  동안 1분 버킷별 테이블 전체 최대 lag**(초 단위)를 그립니다 — 0 근처에서 평평하면 따라잡음
  (cutover 안전), 우상향이면 파이프라인이 뒤처지는 중. per-table read가 이미 가져오던
  CloudWatch 데이터포인트를 재사용(추가 상태 없음, 리로드에도 유지)하고 앱 내장 ECharts를
  씁니다(신규 의존성 0). 해상도는 ~1분(CloudWatch Period)이라 실시간이 아니라 추세용입니다.

## v0.1.122

### Fixed

- **CloudFormation 삭제 실패가 더 이상 CDC 인프라를 조용히 방치하지 않습니다.** in-VPC
  seeder Lambda의 CloudFormation 응답 PUT이 이제 한 번 실패하면 포기하지 않고 **재시도**
  합니다(바운드, ~4회). 기존에는 teardown 중 PUT이 한 번 실패하면 CloudFormation이 응답을
  받지 못해 자체 ~1시간 커스텀 리소스 타임아웃을 기다렸고, 결국 cdc-stack 전체가
  `DELETE_FAILED`로 빠져 MSK/NAT 과금이 남았습니다. 재시도로 ENI/라우트가 정리되는 동안의
  일시적 S3 게이트웨이 egress 순단을 넘깁니다. (새로 배포되는 CDC 인프라에 적용;
  `PLUGIN_VERSION` v21로 상향.)

### Added

- **teardown 배너가 `DELETE_FAILED`에서 복구합니다.** CDC teardown이 CloudFormation
  `DELETE_FAILED`로 끝나면, 지속 배너가 "진행 중"에서 **"CDC teardown 실패 — 조치 필요"**
  (에러 스타일) 상태로 전환되고, 원클릭 **Retry cleanup**(막힌 리소스를 retain하고 삭제를
  재실행해 MSK/NAT까지 정리)과 **Dismiss**를 제공합니다. Start over로 세션이 초기화된
  뒤에도 재시도가 동작합니다 — 필요한 region/배포 역할/프로필을 durable teardown 마커에
  함께 저장합니다.

## v0.1.121

### Fixed

- **CDC 인프라 삭제(teardown)가 완료될 때까지 화면에 계속 표시됩니다.** Start over에서
  "Delete all CDC infrastructure"(또는 "Remove connectors, keep infrastructure")를
  선택하면 세션은 곧바로 초기화되어 Connect 화면으로 돌아가고 teardown은 백그라운드에서
  진행됩니다. 기존에는 진행 중이라는 표시가 전혀 없어 MSK/NAT가 아직 과금 중인지, 인프라가
  이미 삭제됐는지 알 수 없었습니다. 이제 **모든 화면(Connect 포함)** 상단에 지속 배너
  ("CDC infrastructure teardown in progress…")가 뜨고, teardown이 끝나면 자동으로
  사라집니다. CDC 단계의 Delete/Stop 버튼으로 시작한 teardown도 포함되므로, 다른 단계로
  이동해도 표시가 사라지지 않습니다.
- **Start over가 진행 중인 CDC teardown과 경쟁하지 않습니다.** stop/delete가 도는 중
  reset은 이미 막혀 있었지만, Start over → delete 직후 CloudFormation 스택이 아직
  `DELETE_IN_PROGRESS`로 바뀌기 전의 짧은 창에서 두 번째 reset이 빠져나가 중복 teardown을
  일으킬 수 있었습니다. 세션 초기화에도 살아남는 durable teardown 마커가 이 창을 닫습니다.

### Changed

- CDC 인프라 배포 또는 Start CDC 작업이 진행 중일 때 Start over가 (조용히 진행하는 대신)
  **경고**합니다. 해당 작업은 재검색(re-discover) 가능하고 막으면 stuck 상태 탈출을
  가로막게 되므로 reset은 여전히 허용하되, 백그라운드에서 계속 실행된다는 점을 알려줍니다.

## v0.1.120

### Changed

- **CDC Start가 이제 소스·싱크 커넥터를 한 번의 병렬 pass로 생성**해 커넥터 생성 시간을 대략
  절반으로 줄입니다. 기존에는 순차 2-pass였습니다 — 소스 커넥터 생성 → RUNNING 대기(그래야
  Debezium이 per-table 토픽 자동 생성) → 싱크 생성 — 토픽이 없을 때 싱크가 시작하면
  empty-partition-assignment race에 걸리기 때문이었습니다. 이제 cdc-stack의 start-prep 커스텀
  리소스(일반화된 seeder Lambda)가 매 start마다 **per-table 싱크 토픽을 미리 생성**합니다 —
  도구가 이미 계산하는 결정적 이름 `<prefix>.<db>.<table>` + 파티션 수로 — 그래서 두 커넥터가
  서로가 아니라 미리 생성된 토픽에만 의존해 동시에 배포됩니다. seeder는 여전히 gapless
  Full-Load handoff(watermark 있음)에서만 connect-offsets 레코드를 seed하고, 토픽 선생성은
  무조건이라 CDC-only start도 혜택을 봅니다. Start 진행이 source-then-sink 6스텝에서 단일
  "Waiting for connectors (source + sink)" 스텝으로 축약되며, 커넥터별 상태는 라이브 칩에 유지됩니다.

## v0.1.119

### Fixed

- **샤드 분할된 단일 대형 테이블이 이제 FAILED로 표시되지 않고 정상 적재됩니다.** PK-range 샤드
  워커가 결과를 `rows_skipped=result.rows_skipped`로 만들었는데, `BatchedImportResult`에는 그
  속성이 없습니다(`conflicts`가 있음). 모든 샤드가 반환 지점에서 `AttributeError`를 내고, 잡혀서
  `rows_loaded=0`인 `FAILED`로 보고 → 큰 단일 테이블(엔진이 코어당 1샤드로 분할)이 **모든 행이
  적재됐는데도 FAILED**로 표시됐습니다. 샤드 경로만 영향받았고, 비-샤드 테이블은
  `rows_skipped = result.conflicts`로 올바르게 매핑하므로 멀티테이블 로드(테이블당 1워커, 비샤드)는
  무영향이었습니다. 이제 샤드 워커도 `rows_skipped`를 `conflicts`에서 매핑합니다.
- **샤드 테이블 실패 시 모든 실패 샤드의 status/rows/message를 error log에 기록**합니다(메시지가 있는
  샤드만이 아니라) — "one or more shards failed"가 항상 진단 가능해집니다(이전엔 메시지 없이 실패한
  샤드는 원인이 남지 않음).

## v0.1.118

### Fixed

- **`measure_performance` 하니스가 실패한 런에서 테이블/샤드/배치별 에러 레코드를 덤프합니다.**
  샤드 분할된 테이블은 샤드 중 하나라도 실패하면 `FAILED`로 표시되는데, 샤드의 실제 사유는
  error log에만 기록돼 perf 런은 "one or more shards failed"만 찍고 원인이 없었습니다. 이제
  `FAILURE REASON`과 함께 각 `DATA ERRORS` 항목(테이블/청크·코드·메시지)을 출력해, 대형
  단일 테이블 로드의 막판 단일-샤드 실패까지 로그만으로 진단할 수 있습니다.

## v0.1.117

### Fixed

- **DSQL의 "클러스터당 스키마 10개" 한도가 이제 actionable 에러로 표시됩니다.** 타깃
  클러스터가 이미 10개 한도에 도달하면 마이그레이션 스키마용 `CREATE SCHEMA`가
  `program_limit_exceeded`(SQLSTATE 54000, "more than 10 schemas not allowed")로 실패합니다 —
  `IF NOT EXISTS`가 있어도 DSQL이 존재 확인보다 한도를 먼저 검사하기 때문입니다. 이는 하드
  리밋(재시도해도 안 풀림)이라 즉시 명확한 메시지로 번역해, 미사용 스키마 제거
  (`DROP SCHEMA ... CASCADE`) 또는 다른 클러스터 사용을 안내합니다(불투명한 드라이버 에러 대신).
  OCC/transient 재시도 경로에는 일부러 넣지 않았습니다.
- **`measure_performance` 하니스가 job 실패 사유를 출력합니다.** `run_full_load` 밖으로
  전파된 실패(예: 위의 pre-pass 스키마/DDL 에러 — 테이블 워커가 돌기 전)는 JobManager가
  잡은 예외로만 보관돼, 런이 `status=FAILED`에 모든 테이블 `PENDING`·사유 없음으로 찍혔습니다.
  이제 `FAILURE REASON: <예외>`를 남겨 실패한 perf 런을 로그만으로 진단할 수 있습니다.

## v0.1.116

### Fixed

- **모든 replace 테이블을 병렬 데이터 로드 시작 전에 한 번, 순차적으로 DROP+recreate** 하도록
  바꿔 최대 병렬에서의 startup DDL storm을 막았습니다. 기존에는 각 테이블 워커가 자기 프로세스
  안에서 타깃을 recreate해서, 높은 table-parallelism에선 모든 워커가 동시에 공유 스키마 카탈로그에
  `CREATE SCHEMA`/`DROP`/`CREATE`를 실행했습니다. DSQL은 트랜잭션당 DDL 하나를 낙관적 동시성으로
  처리하므로 이 동시 카탈로그 쓰기가 OC001(`SQLSTATE 40001`, "schema has been updated by another
  transaction")로 충돌하고, DDL 재시도 예산을 소진해 한 행도 적재하기 전에 테이블을 실패시킬 수
  있었습니다. 이제 메타데이터 전용 DROP+recreate를 기존 pre-pass에서 (sharded뿐 아니라) **모든**
  replace 테이블에 대해 수행하고, 워커는 이미 비워진 타깃에 DDL을 다시 실행하지 않고 로드합니다
  (post-load `CREATE INDEX ASYNC` DDL은 적용된 conversion에서 그대로 유도). 최대 병렬 Full Load가
  카탈로그를 경합하지 않고 결정적으로 시작됩니다.

## v0.1.115

### Fixed

- **테이블별 DROP+recreate 연결이 이제 일시적 연결 실패 시 재시도됩니다.** 연결 storm에서
  테이블이 실패하던 마지막 갭을 막습니다. 최대 병렬 Full Load(table-parallelism 16, 테이블
  20개)에서 큐에 대기하던 4개 테이블은 앞선 16개가 완료될 때 비로소 시작되는데, 이 16개가
  거의 동시에 끝나므로 4개가 한꺼번에 새 DSQL 연결을 열어 DSQL의 초당 신규연결 ~100개
  한도를 초과합니다. `recreate_table`(및 `schema_applier`의 다른 DDL 연결 경로)은 이 연결을
  **어떤 재시도로도 감싸지 않고** 열었기 때문에, 발생한 `ConnectionTimeout: connection
  timeout expired`가 **배치 하나 실행되기도 전에 0행으로 테이블 전체를 실패**시켰습니다(OCC
  재시도도, give-up 로그도 없음 — 이전 수정이 강화한 배치 루프 바깥에서 실패). 이제 연결
  open을 배치 로더 풀이 이미 쓰는 것과 동일한 일시적-연결 재시도로 감싸 storm을 견딥니다.
- 일시적-연결 분류기를 `core/target_connection.py`(`is_transient_connection_error`)로 옮겨
  **모든** DSQL 연결/실행 경로가 하나의 정의를 공유합니다(배치 로더 풀 lease와 DDL 연결 모두).
  `batched_import`에는 하위호환 alias를 남겼습니다.

## v0.1.114

### Changed

- **OCC/연결 재시도 루프가 재시도와 give-up을 로깅**하도록 해, 배치 실패를 타이밍
  추론이 아니라 로그로 직접 진단할 수 있습니다. `with_occ_retry`는 조용했지만, 이제
  각 재시도를 DEBUG(attempt N/max, 에러 타입 + SQLSTATE, 백오프 지연)로, budget
  소진 시 WARNING(**재시도 횟수, 총 경과 시간, 마지막 에러 + SQLSTATE**)으로
  남깁니다. 이 WARNING이 *"재시도 budget이 부족했다"* vs *"일시적 스톰이 budget보다
  길었다"* vs *"재시도 불가 에러였다"* 를 구분하는 직접 증거입니다 — 예:
  `occ-retry gave up after 30 attempts over 131.4s; last=ConnectionTimeout
  sqlstate=None`. 순수 추가 로깅이며 재시도 동작 자체는 변경 없음.

## v0.1.113

### Changed

- **Full Load의 배치당 재시도 budget을 더 인내심 있게(10 → 20) 하고 운영자 조정
  가능하게 했습니다** — 배치가 더 긴 일시적 DSQL 연결 스톰을 견디고 테이블 실패로
  가지 않도록. 이 budget(`occ_max_attempts`)은 OCC(`40001`) 충돌과 v0.1.110/112에서
  추가한 일시적 연결 재시도가 공유하는데, 높은 병렬도에서 로드 전환 시(다수 테이블이
  동시에 끝나며 재연결이 몰림) 스톰이 기존 10회(~20초) budget보다 길어져 소진되면,
  오류가 올바르게 재시도 대상으로 분류됐어도 테이블이 `ConnectionTimeout`으로
  실패했습니다. 기본값을 20(지수 백오프로 ~70초 재시도)으로 올리고 — 대규모 로드는
  수 시간 실행되며 이런 블립을 반드시 만납니다 — `DSQL_MIGRATOR_FULL_LOAD_OCC_MAX_ATTEMPTS`
  (1–100)로 노출했습니다. 각 재시도는 여전히 새 연결로 멱등 배치를 재실행하므로,
  인내심만 늘 뿐 중복은 없습니다.

## v0.1.112

### Fixed

- **Full Load가 알려진 메시지 시그니처뿐 아니라 SQLSTATE 없는 연결 오류를 전부
  재시도합니다.** v0.1.110에서 SQLSTATE 없는 연결 드롭을 재시도하도록 했지만
  libpq/OpenSSL 메시지 부분문자열 목록으로 매칭했습니다. 높은 병렬도의 연결 폭풍
  (여러 테이블이 동시에 끝나며 수백 개 동시 연결)에서 DSQL은 드롭을 *다양한* 형태로
  던집니다 — "SSL error: unexpected eof", "Network is unreachable", 그리고
  **"connection timeout expired"** — 목록에 없는 메시지는 영구 실패로 새어나갔습니다
  (512 연결 1TB 실행이 `connection timeout expired`로 테이블을 잃음). 이제 분류기가
  **`sqlstate=None`인 psycopg `OperationalError`/`InterfaceError`는 전부** 일시적
  연결 오류로 취급하며(실제 데이터/제약 오류는 항상 SQLSTATE를 가짐), 예외 타입으로
  게이트해 도구 자체의 SQLSTATE 없는 구조적 오류는 여전히 재시도하지 않습니다.
  메시지 시그니처 목록은 타입이 유실된 래핑 오류용 폴백으로만 유지합니다.

## v0.1.111

### Fixed

- **DSQL 연결을 IPv4로 고정해, IPv4-only 네트워크에서 재연결이 엔드포인트의 도달
  불가능한 IPv6 주소로 실패하지 않도록 했습니다.** Aurora DSQL 엔드포인트는
  dual-stack(A + AAAA 레코드)입니다. IPv4-only VPC(예: IPv6 egress가 없는 ECS
  태스크)에서 libpq가 재연결을 IPv6(AAAA) 주소로 시도하면 *"connection to server
  at … failed: Network is unreachable"* 로 실패합니다. 평소엔 드러나지 않다가,
  일시적 DSQL 이벤트(예: 순간 `XX000 server unavailable`)로 재연결이 한꺼번에
  발생할 때 IPv4가 멀쩡히 도달 가능함에도 IPv6 시도들이 진행 중인 Full Load를
  실패시킵니다(실측: in-VPC 1TB 적재가 DSQL 블립 직후 IPv6 `Network is
  unreachable`로 테이블들을 잃음). 이제 `DsqlConnector.connect`가 엔드포인트의 IPv4
  주소를 resolve해 `hostaddr`로 전달(DNS 이름은 TLS SNI/인증서 검증용으로 `host`에
  유지)하므로, 모든 연결·재연결이 도달 가능한 주소 계열에 머뭅니다. IPv4가 없으면
  기존 host 기반 resolve로 폴백(IPv6-only 환경은 영향 없음). Full Load·Validation·
  프로브 등 모든 DSQL 연결에 적용됩니다.

## v0.1.110

### Fixed

- **Full Load가 SQLSTATE 없는 쿼리 도중 연결 드롭(예: TLS 끊김)에서 테이블 전체를
  실패시키지 않고 복구하도록 수정했습니다.** 배치 로더는 일시적 연결 드롭을 새
  연결로 멱등 배치를 재실행해 재시도하도록 설계돼 있지만, `_is_transient_connection_error`가
  **서버가 보고한 SQLSTATE class `08`** 만 인정했습니다. TLS 소켓이 쿼리 도중 끊기면
  서버가 에러 코드를 못 보내 psycopg가 `sqlstate=None` 인 `OperationalError`와
  *"SSL error: unexpected eof while reading"* / *"server closed the connection
  unexpectedly"* 같은 메시지만 던집니다. 이게 **영구 오류로 오분류** → 재시도 안 함
  → 배치(및 테이블 전체) 실패로 이어졌습니다. 특히 높은 쓰기 병렬수에서 심각(동시
  연결이 많을수록 DSQL이 피크에 일부 연결을 끊음): in-VPC 1TB 적재를
  `table_parallelism=16 × batch_parallelism=32`(512 연결)로 돌리자 완료 직전
  16/20 테이블이 `SSL error: unexpected eof`로 유실됐습니다. 이제 분류기가
  **SQLSTATE 없는 연결 끊김 오류**(libpq/OpenSSL 드롭 시그니처로 매칭)도 transient로
  인정해 재연결·재시도합니다 — CDC sink의 transient 재연결에 대응하는 Full Load판.
  SQLSTATE를 가진 실제 데이터/제약 오류나, 연결 드롭이 아닌 SQLSTATE 없는 구조적
  오류는 영향 없음(계속 표면화, 무한 재시도 안 함).

## v0.1.109

### Changed

- **CDC 테이블별 상태의 "How to read this table"를 훨씬 스캔하기 쉽게 개선하고,
  까다로운 컬럼은 그 자리에서 스스로 설명하도록 했습니다.** 기존 범례는 작은 회색
  글머리표가 통짜로 나열되어 컬럼명이 설명 문장 속에 묻히고, consistency 색상은
  글자로만 서술됐습니다. 이제 옅은 테두리 패널의 **정의 행(definition rows)** 으로
  바뀌어 각 용어가 테이블 헤더와 일치하므로 매핑이 한눈에 보이고, Consistency 항목은
  색상을 글자로 쓰는 대신 테이블 셀과 **동일한 색의 실제 배지 칩**(`consistent` /
  `replicating…` / `rows missing` / `data quarantined`)을 그대로 렌더합니다. 또한
  의미가 자명하지 않은 세 컬럼 헤더(**Net rows since Full Load**, **Stream lag**,
  **Consistency**)에 한 줄 설명이 담긴 **ⓘ 툴팁**을 추가해, 도움말이 눈이 보는 그
  자리에 있게 했습니다. 범례 레이아웃용 재사용 컴포넌트 `definition_row`를 디자인
  시스템(단일 소스)에 추가했습니다.

## v0.1.108

### Fixed

- **부하가 소수 테이블에 집중된(skewed) CDC 워크로드에서 hot 테이블이 하나의 sink
  task에 직렬화되던 문제를 수정 — Kafka 토픽 파티션을 테이블 크기에 비례해
  배분합니다.** 기존 스케일링 기본값은 파티션을 균등 분산했는데, 이는 쓰기 부하가
  테이블에 고르게 분포한다고 가정합니다. 테이블이 많으면(sink 병렬성 상한 이상)
  **토픽당 파티션이 1개**로 줄고, 파티션 1개짜리 토픽은 최대 1개 sink task만
  소비할 수 있습니다. 그래서 소수의 hot 테이블이 대부분의 쓰기를 담당할 때(예:
  9개 중 4개 테이블만 때리는 sysbench) 각 hot 테이블이 단일 task로만 처리되고
  나머지는 유휴 상태가 되어 순수 throughput 손실이 발생했습니다(DSQL은 거의
  유휴). 이제 스캔 없는 테이블별 row-count 추정치(Full Load 워터마크의 값, 또는
  Full Load 전에 CDC 인프라를 배포한 경우 `information_schema`에서 즉석 추정)를
  읽어 큰 테이블에 Debezium `topic.creation` 그룹으로 **파티션을 더** 부여합니다
  (hot 테이블은 2 또는 4개; 단일 테이블은 동시 DSQL upsert 경합으로 이득이
  평탄해지는 4개가 상한). 덕분에 hot 테이블이 여러 task로 병렬 스트리밍됩니다.
  부하가 균등하면 동작하지 않으며(no-op), 크기 신호가 없거나
  `DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` 오버라이드가 설정되면 기존 균등 기본값으로
  폴백합니다. 파티션 수는 토픽 생성 시 고정되므로 CDC 인프라 배포 시점에
  결정되며, 순서는 영향받지 않습니다(Debezium이 각 레코드를 PK로 키잉하므로 같은
  키는 항상 같은 파티션). 적용하려면 CDC 인프라를 새로 배포해야 합니다(기존
  토픽의 파티션 수는 변경 불가).

## v0.1.107

### Changed

- **Evaluation의 "Objects by importance" 필터를 혼동스러운 단일 컨트롤 대신 카테고리
  기반의 명확한 두 개 드롭다운으로 변경했습니다.** 기존 세그먼트 컨트롤은 파생된
  "Needs attention" 묶음과 분류(classification)별 값을 한 축에 섞어 놓아 모호하게
  읽혔습니다(예: "Needs attention" vs "Review needed"). 이제 AWS 콘솔 스타일의 필터
  드롭다운 두 개 — **Classification**(Automatic / Review needed / Unsupported)과
  **Estimated manual effort**(Simple / Medium / Significant) — 로 대체했으며, 이는
  요약 배지에 이미 표시되는 색상 구분 카테고리와 동일합니다. 두 필터는 AND로
  결합되며, 필터가 하나라도 활성화되면 **Clear filters** 링크가 나타납니다.
  드롭다운이 Cloudscape "filtering" 스타일과 일치하도록 재사용 가능한
  `filter_select` / `filter_bar`를 디자인 시스템(단일 소스)에 추가했습니다.

## v0.1.106

### Fixed

- **MSK Serverless가 자동 선택된 서브넷의 가용 영역을 거부할 때 CDC 인프라 배포가
  스스로 복구합니다.** MSK Serverless는 리전의 일부 AZ만 지원하며 이를 조회하는
  API가 없습니다. 그래서 배포가 AZ마다 NAT 이그레스 서브넷을 하나씩 자동 선택할 때
  지원되지 않는 AZ(예: `ap-northeast-2d`)의 서브넷을 고를 수 있고, 이 경우
  `MskCluster`가 `CREATE_FAILED … unsupported availability zones: [ap-northeast-2d]`
  로 실패하며 스택 전체가 롤백됩니다. 이제 배포기가 이 특정 실패를 감지해 스택
  이벤트에서 거부된 AZ를 파싱하고, 롤백된 스택을 삭제한 뒤 해당 AZ를 제외하고
  커넥터 서브넷을 다시 선택하여 생성을 자동으로 재시도합니다(무한 반복을 막도록
  횟수 제한). 지원되지 않는 AZ를 제외했을 때 NAT 이그레스 AZ가 2개 미만으로
  남으면, 반복하지 않고 제외된 AZ를 명시한 명확한 메시지와 함께 중단합니다. 새로
  입력할 값은 없으며 사용자는 여전히 VpcId만 제공하면 됩니다.

## v0.1.105

### 추가 (Added)

- **정확한 시간 기반 CDC replication lag — 부정확한 `MAX(pk)` "Stream lag"를 대체.** 기존
  테이블별 "Stream lag (newest)"는 양쪽 `MAX(pk)`를 비교했는데, 이는 PK 개수(시간 아님)이고,
  insert만 반영(UPDATE/DELETE 지연은 못 봄)하며, 단일 정수 PK에서만 동작했습니다. 이제 DSQL 싱크가
  각 변경의 **소스 커밋 시각**(Debezium `source.ts_ms`)을 읽어, 테이블별 **`ReplicationLagMs`**
  CloudWatch 메트릭 = 적용시각 − 소스 커밋시각(오프셋 커밋 창당 최악 lag, 밀리초)을 발행합니다.
  마이그레이션 모니터의 **"Stream lag"** 컬럼이 이제 실제 시간값("8.5s behind", "2m 10s behind",
  "caught up")을 라이브·스캔프리로 보여줍니다 — PK 타입 무관하고 최신 insert뿐 아니라 update/delete
  지연도 반영. 시간 메트릭을 쓸 수 없을 때(구버전 플러그인)나 카운트 미갱신 시에만 기존 `MAX(pk)`
  leading-edge 체크("N behind (PK)")로 폴백합니다. 발행은 철저히 best-effort(복제에 영향 없음)이고
  v18 메트릭 배관/IAM(`cloudwatch:PutMetricData`, `metrics.stack`)을 재사용 — 신규 IAM 없음.
- 반영하려면 재빌드된 커넥터 플러그인(`PLUGIN_VERSION` → `v19`)과 CDC 재배포가 필요하며, 그 전까지는
  컬럼이 `MAX(pk)` 폴백을 사용합니다.

## v0.1.104

### 수정 (Fixed)

- **Query Playground의 "Test on target"이 스키마 없는(unqualified) 테이블 이름을 이제 제대로
  찾습니다 — `relation "orders" does not exist` (42P01) 실패 해결.** MySQL 데이터베이스 대상으로
  작성한 쿼리는 테이블을 스키마 없이 씁니다(`SELECT * FROM orders`). 그런데 마이그레이션은 각 MySQL
  데이터베이스를 같은 이름의 PostgreSQL **스키마**(`ecommerce_demo`)로 매핑하므로, DSQL에선 테이블이
  그 스키마에 있습니다 — 프로브가 돌던 기본 `public` search_path엔 없어서 unqualified 참조가 전부
  거부됐습니다. 이제 프로브가 `EXPLAIN`/dry run 전에 `search_path`를 소스 데이터베이스의 스키마(그 다음
  `public`)로 설정해, MySQL 실행 컨텍스트를 재현하고 변환된 쿼리가 마이그레이션된 테이블 대상으로
  검증되게 합니다. 소스 연결에 데이터베이스가 지정되지 않았으면 영향 없음(search_path 그대로).

## v0.1.103

### 수정 (Fixed)

- **재실행 중 다른 스텝으로 이동했다가 돌아왔을 때 Validation이 "In progress"에 갇혀 "Re-run
  validation" 버튼이 잠기는 문제 수정.** Re-run을 누른 뒤 실행 중에 화면을 벗어나면(예: Data
  Migration 스텝으로 가서 Stop CDC), 스텝을 `DONE`으로 넘기는 poll 타이머가 페이지와 함께 사라집니다
  — 그래서 백그라운드에서 실행이 끝난 뒤 Validation으로 돌아오면 스텝이 **content 렌더 안에서**
  `DONE`으로 정리되는데, 이는 상단 shell(스텝 헤더 배지 + Re-run 버튼)이 이미 stale "In progress"로
  그려진 뒤라 shell이 다시 안 그려집니다. 이제 content 안의 정리가 저장 상태를 바꿀 때마다(실행-중-
  이탈 케이스 및 v0.1.102의 재연결 케이스) **one-shot refresh를 예약해 shell을 다시 그리도록** 했습니다
  → 완료 리포트가 표시되고 Re-run 버튼이 활성화됩니다. (다음 렌더는 `DONE`/`NOT_STARTED`를 보므로
  루프 없음.)

## v0.1.102

### 수정 (Fixed)

- **재연결 후 Validation이 "In progress"에 갇혀 "Re-run validation" 버튼이 영구 잠기는 문제
  수정.** 검증이 막 끝나는 순간 브라우저가 재연결되면(또는 실행 중에 세션이 저장되면), 스텝이
  `IN_PROGRESS`로 복원되면서 완료된 리포트도 함께 복원됩니다 — 그런데 검증 job id는 저장되지 않아
  이를 `DONE`으로 넘겨줄 라이브 job이 없습니다. content 안의 `DONE` 정리는 **너무 늦게**(상단 shell이
  이미 stale "In progress" 배지 + 비활성 Re-run 버튼을 그린 뒤, 그리고 shell이 다시 렌더되지 않음)
  일어나, 완료 리포트가 "In progress" 헤더 아래 표시되고 Re-run이 영구 잠긴 채 남았습니다. 이제
  세션 복원 시 **IN_PROGRESS인데 완료 리포트가 있으면**(리포트가 있다는 건 실행이 끝났다는 증거)
  **shell 렌더 전에** 스텝을 `DONE`으로 정리 → 완료 결과가 표시되고 Re-run 버튼이 활성화됩니다.
  실제 실행 중인 런은 리포트가 없으므로(실행 시작 시 지워짐) 라이브 런을 가리는 일은 없습니다.

## v0.1.101

### 수정 (Fixed)

- **CDC 인프라를 삭제한 뒤 재연결하면, 예전 "Infrastructure deleted" 로그에 갇히지 않고 다시
  "Deploy CDC infrastructure" 버튼이 나타납니다.** 재연결 시 세션 복원이 **완료된** CDC lifecycle
  작업 링크를 다시 적용해(끝난 삭제 작업의 스테이지 로그가 계속 렌더링됨) + 삭제 이전의 **낡은
  커넥터 이름**을 복원해(카드가 파이프라인을 잘못 분류) 재배포 경로를 못 보여줬습니다. 이제 마지막
  CDC 액션이 **teardown(`delete`/`stop`)**이면 복원 시 그 **완료-작업 링크와 낡은 커넥터 이름을
  건너뜁니다** → 카드가 새 읽기 전용 AWS phase 프로브로 구동됩니다: **absent → Deploy CDC
  infrastructure**, **infra → Start CDC**. 스택 식별자는 계속 복원되어 프로브가 어떤 스택을 볼지
  알 수 있고, 진행 중인 teardown은 낡은 작업이 아니라 프로브의 실시간 스택 상태로 반영됩니다.

## v0.1.100

### 추가 (Added)

- **내구성 있는 S3 job 스토어 — 중단된 Full Load와 테이블별 마이그레이션 모니터가 이제 Fargate
  재배포에도 살아남습니다.** JobManager의 작업 상태가 태스크의 **임시 `/tmp`** SQLite 파일에
  있어서, 앱 재배포(ECS 태스크 교체) 시 초기화됐습니다: 중단된 Full Load가 resume 불가였고,
  Full Load 작업에 묶인 **테이블별 모니터가 재배포 후 빈 화면**이 됐습니다(S3 세션 스토어는
  `job_id` 링크만 저장하고 작업 자체는 저장 안 함). 새 `S3JobStore`는 각 작업 스냅샷을 툴의
  **관리형 플러그인 버킷**(세션 스토어와 같은 버킷, 자동 프로비저닝 — 추가 설정 없음) `jobs/`
  접두사에 JSON 객체로 저장해, 태스크 교체에도 작업/resume 상태가 유지됩니다. Fargate에선
  `DSQL_MIGRATOR_JOB_STATE_BUCKET` → 관리형 버킷으로 연결; 로컬 개발은 기존 SQLite 스토어 유지
  (둘 다 `JobStore` 프로토콜 충족이라 JobManager는 무변경).
- **스케일 안전 쓰기(PUT storm 없음).** Full Load drain은 progress tick마다 저장하는데, 로컬
  SQLite엔 저렴하지만 대형 테이블에선 S3를 폭주시킵니다. resume엔 chunk/job **상태 전이만**
  중요하므로(비-`DONE` chunk는 통째 재실행, 하위 progress는 표시용이며 중단된 chunk는 reload 시
  `FAILED`로 조정), `S3JobStore`는 상태 시그니처가 바뀔 때 즉시 PUT하고 순수 progress 쓰기는
  5초당 최대 1회로 throttle합니다 — 행 수와 무관하게 PUT을 상태 전이 수 수준으로 bound. best-effort
  (S3 오류가 라이브 마이그레이션을 절대 깨지 않음), 신규 IAM 없음(태스크 역할의 기존 버킷 `/*`
  권한이 `jobs/` 접두사를 커버). 템플릿+코드 변경만 있고 커넥터/플러그인 변경은 없음 — 다음 앱
  재배포 시 반영.

## v0.1.99

### 수정 (Fixed)

- **테이블별 순증 행수 모니터가 이제 cluster 모드뿐 아니라 single-database 모드에서도
  동작합니다.** DSQL 싱크는 `NetRowsApplied` 메트릭의 `Table` 차원을 항상 **스키마 정규화된**
  형태(`db.table`, 예: `ecommerce_demo.orders`)로 발행하는데, single-database 모드에서는 툴이
  테이블을 **bare** 이름(`orders`)으로 지칭하므로 모니터의 정확 차원 CloudWatch 조회가 빗나가
  "Full Load 이후 순증 행수" 컬럼이 조용히 `COUNT(*)` 기반 값으로 폴백했습니다. 이제 reader가
  해당 스택에 대해 싱크가 실제로 발행한 `Table` 차원 값들을 `ListMetrics`로 발견한 뒤, 요청된
  테이블을 정확 이름으로, 없으면 **모호하지 않은 bare** 테이블 이름으로 매칭합니다 — 그래서 정규화
  방식을 가정하지 않고 cluster(이미 정규화됨)와 single-database(bare) 양쪽에서 스캔 없는 컬럼이
  동작합니다. bare 이름이 모호한 경우(두 스키마에 같은 테이블 이름)는 잘못 귀속시키지 않도록
  건너뜁니다(해당 테이블은 COUNT로 폴백). 앱 태스크 역할에 `cloudwatch:ListMetrics`를 부여합니다
  (리소스 수준 스코핑이 없어 Resource `*`). reader + IAM 변경만 있고 커넥터/플러그인 변경은
  없습니다: 배포하면 역할이 갱신되고 reader가 반영됩니다 — 플러그인 재빌드나 CDC 재배포 불필요.

## v0.1.98

### 추가 (Added)

- **테이블별 "Full Load 이후 순증 행수"를 이제 `COUNT(*)` 없이 표시합니다 — 소스 스캔이
  아니라 싱크 메트릭에서 가져옵니다.** DSQL 싱크 커넥터가 테이블별 `NetRowsApplied` CloudWatch
  메트릭(네임스페이스 `MysqlDsqlMigrator/CDC`, 디멘션 `Stack` + `Table`)을 발행합니다. 커밋마다
  insert − delete를 기록하므로(insert는 +1, update는 0, delete는 −1), 이 메트릭을 합산하면 CDC가
  스트리밍을 시작한 이후 각 테이블에 적용한 순증 행수가 됩니다. 테이블별 마이그레이션 상태 모니터가
  기존 ~5초 CDC 폴링에서 이 값을 읽어 그대로 보여주므로, "Full Load 이후 순증 행수" 컬럼은 더 이상
  소스/타깃에 `COUNT(*)`를 돌릴 필요가 없습니다 — 가볍고, (수십억 행일 수 있는) 소스를 절대 스캔하지
  않습니다. CDC가 스트리밍 중일 때는 테이블별 표가 이제 그 폴링 주기에 맞춰 다시 렌더링되므로(저장된
  메트릭만 읽고 네트워크 호출 없음), "Refresh source/target counts"를 눌러야만 갱신되던 이전과 달리
  컬럼이 **실시간으로** 갱신됩니다(그 버튼은 여전히 정확한 소스/타깃 `COUNT(*)`를 실행하며, 해당
  컬럼들은 그대로입니다). 싱크의 메트릭 발행은 철저히 best-effort이며(메트릭 실패가 복제나 오프셋
  커밋에 전혀 영향을 주지 않음), 메트릭을 쓸 수 없을 때(구버전 플러그인이거나 싱크가 아직 발행 전)는
  기존 `타깃 − Full Load` 값으로 폴백합니다. 이 값은 실시간 진행 모니터이지 최종 정합성 판정이
  아닙니다: Kafka Connect가 이미 적용된 배치를 재전송하면(at-least-once) 약간 과다 집계될 수 있으므로,
  정확한 소스-타깃 판정은 여전히 Validation(4단계)입니다.
- 반영되려면 재빌드된 커넥터 플러그인(`PLUGIN_VERSION` → `v18`)과 CDC 재배포가 필요하며, 그
  전까지는 모니터가 `COUNT(*)` 기반 폴백을 사용합니다. 템플릿 변경으로 싱크의 커넥터 실행 역할에
  네임스페이스 조건으로 범위를 제한한 `cloudwatch:PutMetricData`를 부여하고, 앱 태스크 역할의
  `cloudwatch:GetMetricData`(v0.1.97에서 추가)가 이를 다시 읽습니다.

## v0.1.97

### 수정 (Fixed)

- **라이브 CDC 파이프라인 헬스의 처리율이 이제 실제로 표시됩니다.** UI는 change-flow 패널에서
  커넥터의 `AWS/KafkaConnect` CloudWatch 메트릭(`SinkRecordSendRate`, `SourceRecordPollRate`,
  running/errored 태스크 수)을 읽는데, 앱 태스크 역할에 `cloudwatch:GetMetricData` 권한이 없어서 모든
  읽기가 `AccessDenied`로 실패하고 best-effort로 삼켜져 처리율이 빈 값/unknown으로 보였습니다.
  `cloudwatch:GetMetricData`(Resource `*` — 이 API는 리소스 스코프 미지원)를 부여해 실제 send/poll
  rate가 표시되도록 했습니다. **소스 스캔이 없는** 경량 CDC 활동 신호이며, 다음에 추가할 테이블별
  net-rows 커스텀 메트릭 읽기 준비도 됩니다. 템플릿 IAM 변경만 — 배포로 역할 갱신(이미지 재빌드 불필요).

## v0.1.96

### 수정 (Fixed)

- **CDC 시작/정지가 `kafkaconnect:ListConnectors`에 대한 `AccessDeniedException`으로 더 이상
  실패하지 않습니다.** CDC 배포 역할이 `ListConnectors`를 커넥터 ARN(`connector/mysql-dsql-cdc-*/*`)으로
  스코프했는데, `ListConnectors`는 **계정 수준** list 작업이라 `.../v1/connectors`에 대해 인가되므로 ARN
  스코프로는 아무 권한도 부여되지 않았습니다. deployer는 2-pass Start CDC(및 Stop) 중 소스/싱크 상태를
  읽으려 커넥터를 list하는데, 이 읽기가 AccessDenied로 막혀 작업이 오류("could not read … state")로
  끝났습니다. v0.1.86에서 커넥터 상태 읽기가 (조용히 `None` 반환 대신) 예외를 던지도록 바뀌면서 드러났습니다.
  이제 `ListConnectors`는 별도 문장에서 `Resource: "*"`로 부여되고(태스크 역할의 discovery 권한과 동일),
  나머지 커넥터 작업은 `mysql-dsql-cdc-*` 패밀리로 스코프 유지됩니다. 역할 갱신을 위해 앱 스택 배포 필요(이미지
  재빌드는 불필요).

## v0.1.95

### 수정 (Fixed)

- **스냅샷 직렬화 오류가 UI를 깨뜨리지 못하도록 S3 세션 스토어를 강화.** `S3SessionStateStore.save()`
  에서 `model_dump_json()` 직렬화가 "호출자에게 예외를 절대 던지지 않는다"를 보장하는 `try`/`except`
  바로 바깥에서 실행되어, (평소엔 발생하지 않지만 이론상 가능한) 직렬화 실패가 새어나가 세션 상태를
  저장하는 라이브 UI 요청을 깨뜨릴 수 있었습니다. 직렬화를 가드 안으로 옮겨 모든 경우에 best-effort
  계약을 지키도록 했습니다 — 정상 경로 동작은 그대로. (v0.1.93 변경의 자체 적대적 리뷰에서 발견.)

## v0.1.94

### 수정 (Fixed)

- **CDC 정지가 더 이상 잘못된 "Stack operation timed out"로 보고되지 않습니다.** Stop CDC는
  `MskBootstrapServers`를 비워 커넥터를 제거하는데, 예전엔 in-VPC 오프셋 seeder Lambda까지 함께
  제거했고, 그 Lambda의 Hyperplane ENI 회수가 ~20–40분 걸려 컨트롤 플레인의 10분 정지 대기예산을
  크게 초과했습니다. 그래서 커넥터는 이미 제거됐는데도(= CDC 실제 정지) 정지가 실패로 보고되고,
  스택은 몇 분 뒤 알아서 `UPDATE_COMPLETE`에 도달했습니다. 이제 cdc-stack 템플릿이 새
  `DeploySeederFunction` 조건(seeder 키 + 워터마크에만 의존, `MskBootstrapServers`와 무관)으로
  **정지 중에도 seeder Lambda(+역할)를 유지**하고, 정지 시에는 빠른 `OffsetSeedResource` invoker만
  제거합니다. 그러면 정지 정리는 커넥터 2개 + invoker(모두 빠름)뿐이라 타임아웃 안쪽에서 마무리되고,
  VPC-Lambda ENI 철거는 전체 스택 삭제(그쪽 타임아웃은 이미 이를 수용) 때만 발생합니다. 갱신된
  템플릿이 배포된 뒤 — 즉 다음 Start CDC부터 — 적용됩니다.

## v0.1.93

### 추가 (Added)

- **재배포를 넘어 유지되는 durable 세션 재개 (S3 기반 세션 스토어).** 재연결한 브라우저가
  세션별 워크벤치(워크플로 진행·Step-1 Evaluation 결과·Schema Conversion 선택·CDC 시작점/adopt한
  스택)를 Evaluation 재실행 없이 이어서 작업합니다. 이 스냅샷이 이전엔 컨테이너 **임시 디스크**의
  로컬 SQLite 파일에 있어, Fargate **태스크 교체**(모든 재배포)가 이를 지웠고 — 배포할 때마다
  Evaluation을 다시 해야 했습니다. 새 `S3SessionStateStore`(기존 `SessionStateStore` protocol
  구현)가 각 비밀-아님 스냅샷을 툴의 관리형 플러그인 버킷(`mysql-dsql-migrator-plugins-<account>-<region>`,
  자동 프로비저닝 — 새 파라미터·고객 설정 없음)의 `sessions/` 프리픽스에 기록해, 이제 재배포를 견딥니다.
  Fargate 배포에서 새 `DSQL_MIGRATOR_SESSION_STATE_BUCKET`(템플릿이 관리형 버킷으로 지정)으로 자동
  선택되고, 로컬 dev는 SQLite 경로 유지. 비밀 아닌 상태만 저장(Property 7 — 소스 DB 비밀번호는 Connect에서
  재입력); 영속화는 best-effort(일시적 S3 오류는 로깅만·UI 안 깨짐). 태스크 역할에 세션 삭제/prune용
  `s3:DeleteObject` 추가.

## v0.1.92

### 수정 (Fixed)

- **기존 CDC 파이프라인을 attach하면 이제 테이블 집합까지 reconcile되어, CDC 단계가 "테이블
  미선택"이 아니라 실제 실행 중인 파이프라인을 반영합니다.** 세션이 기존 cdc-stack에 연결
  ("Attach to &lt;stack&gt;", 예: 세션 리셋 후)하거나 파이프라인이 세션 밖에서 시작된 경우,
  세션엔 Full Load 워터마크도 세션 내 테이블 선택도 없어서 — 파이프라인이 실제로 복제 중인데도 —
  CDC 단계가 "Select at least one table before starting CDC"를 띄우고, 빈 집합으로 config
  미리보기를 만들며, 테이블별 상태를 채우지 못했습니다. 이제 렌더 시점 스택 프로브가 라이브 스택의
  `TableIncludeList`(소스 커넥터의 `table.include.list` = 각 테이블 이름)를 읽어 세션에
  reconcile하고, `_cdc_tables_for_config`가 이를 (세션 내 워터마크/선택 다음의) 최종 폴백으로
  사용합니다. 그래서 adopt/out-of-band 파이프라인도 어떤 테이블을 복제 중인지 정확히 해석해 —
  "테이블 선택" 경고가 사라지고, config 미리보기·테이블별 상태가 실제와 일치합니다 — 반면 일반적인
  세션 내 Full Load → Start CDC 흐름은 그대로입니다. 다른 스택을 재adopt하면 이전 reconcile 집합은
  비워지고 새 프로브가 다시 채웁니다.

## v0.1.91

### 수정 (Fixed)

- **CDC "Deploy log"가 라이프사이클 작업 중 몇 초마다 저절로 접히던 문제 수정.** 라이브
  CDC 패널은 새 deploy 로그 라인과 커넥터 상태를 스트리밍하려고 ~5초마다 다시 렌더됩니다.
  "Deploy log" 확장 패널의 열림/닫힘 상태가 패널 렌더 함수의 **지역 변수**에 담겨 있어, 전체
  재렌더 때마다 접힌 상태로 새로 만들어졌습니다 — Start/Stop/Deploy를 지켜보려고 펼쳐 둔 로그가
  몇 초 뒤 스스로 닫혔습니다. 이제 열림/닫힘 상태를 **세션 범위 마이그레이션 상태**에 저장하여
  모든 단계의 재렌더(내부 refreshable + 외부 패널 폴링)를 견디고, 사용자가 닫기 전까지 열린
  채로 유지됩니다.

## v0.1.90

### 수정 (Fixed)

- **Schema Conversion 단계의 "CDC 실행 중이라 스키마 적용 불가" 차단이 이제 막다른 길이
  아니라 실행 가능한 안내로 바뀌었습니다.** CDC 파이프라인이 이미 타깃으로 스트리밍 중이면
  스키마 변환 적용은 (정상적으로) 차단됩니다 — 싱크가 해당 테이블에 쓰고 있고 DDL은 복제되지
  않으므로, REPLACE는 그 테이블을 drop하거나 손상시킬 수 있기 때문입니다. 이전에는 이 안내가
  Apply를 눌렀을 때 잠깐 뜨는 토스트로만 나타나 "먼저 CDC를 중지하라"고만 했는데, CDC를 중지할
  수 있는 유일한 곳인 Data Migration은 Schema Conversion을 선행 조건으로 잠겨 있어 그 화면에서
  앞으로 나아갈 방법이 없었습니다. 이제 Schema Conversion은 CDC가 살아 있을 때 단계 상단에
  **상시 표시되는 경고 알림**을 보여 줍니다 — 타깃 스키마는 (CDC가 스트리밍 중이므로) **이미
  적용된 상태**임을 설명하고, 안전한 한 가지 경로인 **"Skip conversion & continue to Data
  Migration"**(스키마 변환 건너뛰고 Data Migration으로 진행)을 제시합니다. 이 버튼은 진행과
  동시에 Data Migration을 잠금 해제하여, 스키마를 정말로 바꿔야 한다면 그곳에서 CDC를 중지할 수
  있게 합니다. Apply 시 뜨는 토스트도 동일한 실행 가능 안내(계속하려면 Skip, 스키마를 바꾸려면
  Data Migration에서 CDC 중지)를 담도록 바뀌었습니다.

## v0.1.89

### 수정 (Fixed)

- **"기존 CDC 인프라에 연결" 배너가 실제로 CDC를 선택하는 Migration Plan 단계에도 표시됩니다.**
  v0.1.88이 배너를 추가했지만 **Data Migration 단계의 migration-type 선택기에만** 있었습니다.
  **Migration Plan** 단계는 별도 화면("CDC 포함? — 예, keep in sync")인데 거기서 배너가 안 떠서,
  거기서 keep-in-sync를 선택하면 이미 존재하는 파이프라인인데도 여전히 "CDC 인프라 배포" 플로우(그리고
  "already exists" 에러)로 떨어졌습니다. 이제 Migration Plan의 CDC-인프라 섹션이, 다른 스택 이름으로
  기존 `mysql-dsql-cdc-*` 파이프라인이 발견되면 **"Attach to &lt;스택&gt;"** 배너를 보여줍니다(그
  단계에서 이미 도는 phase probe가 발견 결과도 채웁니다). 거기서 연결하면 세션이 그 스택을 대상으로
  잡고, 다음 probe가 배포됨으로 인식해 "CDC infrastructure ready"를 표시합니다. Data Migration 쪽
  노출도 유지됩니다.

## v0.1.88

### 추가 (Added)

- **기존 CDC 인프라를 CDC 단계 깊숙한 곳이 아니라 Migration Plan 단계에서 바로 표시합니다.** 직전
  릴리스가 계정 범위 CDC 발견 + "기존에 연결" 선택을 추가했지만, 그 affordance는 **활성 CDC
  서브스텝 안에서만** 렌더돼, 세션 리셋 후에는 거기까지 도달이 어려웠습니다(앞 단계들을 먼저 통과해야
  함). 이제 **plan에 CDC가 포함되는 순간**, migration-type 선택 옆에 배너가 떠 기존
  `mysql-dsql-cdc-*` 파이프라인을 이름과 함께 **"Attach to &lt;스택&gt;"** 액션으로 보여줍니다 —
  CDC 서브스텝까지 가서 중복 배포 위험을 만나지 않고 그 자리에서 연결할 수 있습니다. 발견은 이미
  plan 시점에 돌고 있었고(plan에 CDC 포함 여부로 게이팅), 이번 변경은 그 결과를 사용자가 있는 곳에
  노출할 뿐입니다. 연결은 read/attach-only이며, 의도적인 두 번째 파이프라인 배포(다른 스택 이름
  suffix)는 여전히 CDC 단계에서 가능합니다 — 즉 선택이지 하드 블록이 아닙니다.

## v0.1.87

### 추가 (Added)

- **CDC 화면이 기존 CDC 인프라를 발견해 "연결(attach)"을 제안합니다 — 무작정 재배포하지 않습니다.**
  도구는 마이그레이션이 쓰는 CDC 스택 이름을 세션 상태에만 두는데, 단일 태스크 앱 재시작
  (ECS/Fargate 태스크 교체)으로 그 값이 사라지면, 재접속 세션이 **다른 이름으로 이미 CDC가 돌고
  있어도** 기본 "CDC 인프라 배포" 플로우로 떨어져 **두 번째(과금되는) MSK 클러스터**를 만들 위험이
  있었습니다. 이제 CDC 단계가 계정에서 `mysql-dsql-cdc-*` 스택을 조회해, 세션이 대상으로 삼지 않는
  스택이 있으면 **"&lt;스택&gt;에 연결" 주 액션**으로 노출합니다(새 배포는 expansion 안으로
  de-emphasize). 연결하면 파이프라인의 **라이브 상태를 AWS에서 재도출**(running/provisioning/infra)
  하므로, 실행 중이면 곧바로 모니터링 뷰로 착지합니다. 스택/커넥터를 절대 변경하지 않으며, 새로
  시작하려면 **Stop CDC**(커넥터만 제거·MSK 유지) 또는 **Delete CDC infrastructure**의 명시적
  경로를 씁니다. 계정 범위 조회를 위해 CDC 배포 역할에 `cloudformation:ListStacks`가 필요합니다(앱
  스택에 추가); 조회는 best-effort라 권한이 없으면 그냥 아무것도 안 보여줍니다.

## v0.1.86

### 수정 (Fixed)

- **CDC가 커넥터 상태를 못 읽을 때 조용히 멈추지 않고 원인을 드러냅니다.** CDC 시작 시 도구는
  소스 커넥터가 `RUNNING`이 될 때까지 기다린 뒤 싱크 커넥터를 요청합니다. 그 대기가 커넥터 상태를
  읽는 헬퍼가 **모든 오류**(자격증명 만료, 스로틀, 일시적 네트워크)를 `None`으로 삼켰는데, 이는
  "아직 생성 중"과 구분되지 않아 — 읽기 실패 시 "creating…"만 영원히 반복하고, 싱크는 요청되지
  않으며, 오류도 표시되지 않았습니다(배포가 멈춘 것처럼 보임). 복구하려면 앱 태스크를 재시작해야
  했는데, Fargate에선 이게 진행 중 세션을 초기화해 모든 워크플로 단계를 다시 해야 했습니다. 이제
  상태 읽기 오류가 **전파**되며, `RUNNING` 대기는 일시적 읽기 실패를 몇 번까지만 관용한 뒤 **실제
  원인과 함께 실패**하고, 회복 불가한 자격증명/인가 오류에는 "Start CDC 재시도" 안내와 함께 **즉시
  실패**합니다. 진짜로 커넥터가 없으면 여전히 `None`으로 읽혀(변경 없음) 정상 프로비저닝 폴링은
  영향받지 않습니다.

## v0.1.85

### 수정 (Fixed)

- **CDC 배포 실패: CDC 배포 역할에 CloudWatch 알람 권한이 없었음.** v0.1.84에서 CDC 스택에
  커넥터별 CloudWatch 알람(`ErroredTaskCount`)을 추가했으나, 앱의 `cdc-deploy` 역할에
  `cloudwatch:PutMetricAlarm` / `DeleteAlarms` / `DescribeAlarms` 권한을 부여하지 않았다.
  그래서 CDC 시작 시 알람 생성에서 `AccessDenied`로 실패하고 CDC 스택이 롤백됐으며(롤백도
  `cloudwatch:DeleteAlarms`에서 실패), 커넥터가 하나도 생성되지 않았다. 이제 역할이 CDC 스택
  계열의 알람 ARN으로 스코프된 알람 권한을 갖는다. **app-stack을 재배포해 권한을 반영한 뒤 CDC
  시작을 재시도**하면 된다(새 이미지 빌드 불필요 — IAM만 바뀌는 템플릿 변경).

## v0.1.84

### 수정 (Fixed)

- **CDC 싱크가 일시적 DSQL 연결 오류에 죽지 않고 자가 복구 (커넥터 재빌드, `PLUGIN_VERSION` v17).**
  일시적 실패(OCC 재시도 예산 소진, 또는 DSQL의 1시간 유휴 종료·IAM 토큰 만료·MSK Connect 워커
  재활용으로 연결이 끊긴 경우) 시 싱크가 일반 `ConnectException`을 다시 던졌는데, Kafka Connect의
  `WorkerSinkTask`는 이를 **치명적**으로 간주해 태스크를 죽이고 오프셋을 전진시키지 않아, 사람이
  커넥터를 재시작할 때까지 CDC가 멈췄다. 이제 이런 일시적 경우에는 `RetriableException`을 던지며,
  `WorkerSinkTask`가 이를 잡아 같은 배치를 재전송(일시정지 후 재시도)하므로 재연결을 거쳐 파이프라인이
  스스로 복구된다. 적용은 멱등이라 같은 오프셋 재생은 안전하다. 일시/영구 분류는 그대로이며, 진짜
  poison 행은 여전히 DLQ로 간다.
- **저트래픽 소스에서의 gapless 재개: Debezium 소스 커넥터에 `heartbeat.interval.ms` 추가.**
  Debezium은 레코드를 방출할 때만 커밋된 binlog 오프셋을 전진시킨다. 캡처 대상 테이블은 유휴인데 다른
  테이블이 binlog를 갱신하면 커밋 오프셋이 live binlog head보다 뒤처질 수 있고, 이후 소스 binlog
  리텐션이 그 지점을 지나 정리(purge)하면 재시작 시 재개가 불가능해진다(갭 → 강제 재-Full-Load).
  주기적 heartbeat가 오프셋을 계속 전진시킨다. `heartbeat.action.query`는 의도적으로 설정하지 않는다
  — 읽기 전용 소스에 쓰기를 하게 되며, MySQL은 heartbeat 레코드 방출만으로 충분하다.

### 추가 (Added)

- **CloudWatch 알람으로 실패한 CDC 커넥터를 자동 감지.** 각 커넥터(Debezium 소스, DSQL 싱크)에
  `AWS/KafkaConnect`의 `ErroredTaskCount` 메트릭 알람을 추가해, 사람이 콘솔을 지켜보지 않아도 errored
  태스크가 드러난다 — 기존에는 복구가 전적으로 누군가 FAILED 커넥터를 발견하는 데 의존했고, 그 공백이
  소스 binlog 리텐션을 넘길 수 있었다. 알람은 항상 생성된다(CloudWatch에서 확인 가능). 새 선택 파라미터
  `AlarmNotificationTopicArn`에 SNS 토픽 ARN을 지정하면 알림도 받는다. 배포에 SNS 연결은 필요 없다
  (기본값은 빈 값).

## v0.1.83

### 수정 (Fixed)

- **미국 외 리전에서도 AI 어시스트 동작: 기본 Bedrock 모델을 리전 무관 `global.*` 프로파일로 변경.**
  코드 기본 모델 id가 `us.anthropic.claude-sonnet-4-6`(미국 geo 전용 교차리전 추론 프로파일)이라
  비-미국 리전에서 `InvokeModel`이 거부했다. 예로 ap-northeast-2(서울)에 배포하고 AI 어시스트를
  켠 뒤 모델 id를 비워두면(자연스러운 경로) 실패했다. 이제 기본값은
  `global.anthropic.claude-sonnet-4-6`(모든 상용 리전에서 호출 가능)로, CloudFormation 템플릿의
  권장과 일치한다. `BEDROCK_MODEL_ID`로 재정의 가능. (리전 이식성 감사로 발견 — 배포 템플릿·리전
  파싱·STS/토큰 리전·S3 엔드포인트/LocationConstraint는 이미 리전-정상이었고, 이 코드 기본값만
  미국 고정이었음.)

## v0.1.82

### 수정 (Fixed)

- **AI 어시스트: 만료/무효 AWS 자격증명이 이제 실행 가능한 메시지를 줌.** 세션 만료·서명 오류
  (`ExpiredTokenException`, `InvalidSignatureException`, `InvalidClientTokenId` 등)가 일반적인
  "unavailable"/"unknown"으로 오분류되어, 재인증하라는 힌트 없이 "AI 없이 계속"만 안내했다. 이제
  이런 오류는 제안 경로와 "Verify AI access" 경로 양쪽에서 `ACCESS_DENIED`로 분류되고, 두 메시지
  모두 자격증명/세션 만료 시 재인증하라고 안내한다.
- **클러스터 전체 스키마 조사: 크로스-스키마 외래키 대상이 이제 스키마로 한정됨.** 클러스터 전체(여러
  스키마)를 조사할 때 테이블명은 `schema.table`로 한정됐지만 외래키의 참조 테이블은 한정되지 않아,
  하위의 고아행 검사/DDL 쿼리가 부모를 search_path(또는 다른 스키마의 동명 테이블)로 잘못 해석했다.
  이제 FK 대상은 FK 자신의 `referred_schema`(동일 스키마 FK는 조사 중인 스키마)로 한정되어 테이블명
  한정 방식과 일치한다.

### 변경 (Changed)

- **AI 어시스트 견고화.** Bedrock 클라이언트에 연결/읽기 타임아웃(10초/60초)을 설정해, 연결이 멈춰도
  "AI is writing…"/"Verifying…" 상태가 무한정 도는 일이 없도록 했다(멈춘 소켓은 분류된 네트워크/타임아웃
  오류로 표면화). "Verify AI access"는 이제 클라이언트 *생성* 중 오류(예: 리전 해석 불가)도 포착해
  예외를 UI로 흘리지 않고 실행 가능한 결과로 보고한다. 연결 화면의 상시 AI 상태 줄은 회색 평문 대신
  디자인 시스템 팔레트로 심각도를 표시한다.
- **소스 개요: 리더가 아니라 Aurora writer의 인스턴스 클래스 표시.** Aurora 클러스터 엔드포인트의
  소스 메타데이터 조회가 임의 멤버가 아니라 `DescribeDBClusters`(`IsClusterWriter`)로 writer를 찾도록
  해, writer/reader 크기가 다른 구성에서 소스 용량을 잘못 표시하지 않는다(best-effort, 실패 시 첫 멤버로 폴백).
- **스키마 적용: `CREATE SCHEMA`가 중복 레이스를 self-heal.** 스키마 생성 시 `42P07`을 이제
  테이블/뷰/인덱스 경로와 동일하게 `CREATED`(스키마 존재)로 흡수해, 잘못된 `FAILED` 대신 수렴한다.

## v0.1.81

### 수정 (Fixed)

- **Evaluation: `TINYINT(1)`·`BIT(n)`·`YEAR`가 더 이상 "완전 자동 호환"으로 보고되지 않음.**
  호환성 assessor에 이 세 타입 규칙이 없어, 이런 컬럼만 있는 테이블이 `AUTO`/`COMPATIBLE`(위험
  0)로 분류됐다 — 스키마 컨버터는 셋 다 의미가 바뀐 *다른* DSQL 타입(`MANUAL`)으로 매핑하고,
  특히 `TINYINT(1)` 값이 `{0,1}` 밖이면 Full Load가 중단되는데도. 즉 Evaluation이 적재에서
  실패할 수 있는 테이블을 "완전 호환·위험 0"으로 보여줘 assessor의 "조용히 호환 처리 안 함"
  보장과 모순됐다. 이제 `TINYINT_BOOLEAN`/`BIT_TYPE`/`YEAR_TYPE` 규칙이 각각을 컨버터 분류에
  맞춰 구체적 위험과 함께 `MANUAL`로 표면화한다.

### 변경 (Changed)

- **Evaluation: 공간(spatial) 컬럼이 `UNSUPPORTED`가 아니라 `MANUAL`로 분류됨.** 공간
  타입(`GEOMETRY`, `POINT`, `POLYGON` 등)이 "타입 치환 또는 컬럼 재설계" 권고와 함께
  `UNSUPPORTED`로 분류돼 테이블이 차단된 것처럼 보였다. 하지만 컨버터는 이미 각 공간 컬럼을
  `bytea`로 자동 치환(원본 WKB 바이트를 Full Load·CDC 전 구간 보존)하므로 테이블은 마이그레이션된다.
  새 `SPATIAL_TYPE` 규칙이 이를 `MANUAL`(원본 `bytea`로 충분한지 검토; 공간 연산자/인덱스는 손실)로
  재분류해, 이미 마이그레이션되는 테이블을 재설계하러 보내지 않는다.

## v0.1.80

### 변경 (Changed)

- **UI: 상태 표시를 임의 글리프/색상 대신 디자인 시스템 팔레트로 통일.** Data Migration ·
  Evaluation 화면 전반의 디자인 시스템 일관화 패스:
  - Full Load "CDC 스트리밍 중" 경고 카드와 CDC 일관성 / 스트림 지연 컬럼에서 리터럴
    `✓`/`✗`/`⚠` 글리프 제거(해당 글리프가 없는 폰트에서 두부(tofu) 박스로 깨질 위험).
    심각도는 기존 색상 알림 박스 / 상태 배지가 전달하며, 헬스 테이블 레전드는 글리프 대신
    색상 배지를 설명하도록 문구를 수정.
  - busy 버튼(Fetch current position, Start CDC, Apply to target)은 디자인 시스템이 금지한
    Quasar `loading` prop 대신 버튼 비활성화 + 라벨 교체(예: "Applying…")로 진행 상태 표시.
  - 경고/파괴적 큐는 orange 대신 디자인 시스템의 amber 사용(Stop CDC 버튼, 점수 게이지,
    노력/충돌 배지).
  - 렌더링되지 않던 죽은 `_format_complete_cell` 헬퍼 제거.

## v0.1.79

### 수정 (Fixed)

- **앱 셸: 단계 렌더링 크래시가 이제 파란 info가 아닌 빨간 error 알림으로 표시됨.**
  최상위 "단계를 표시할 수 없음" 폴백이 `render_notice(tone="negative")`를 호출했는데,
  `negative`는 정의된 알림 톤이 아니어서 조용히 차분한 파란 `info` 스타일로 폴백했다 —
  실제로는 앱에서 가장 경보해야 할 상태(처리되지 않은 렌더링 예외)인데도. 이제 심각도에 맞게
  `tone="error"`(빨강)를 사용한다.

### 정리 (Housekeeping)

- 오픈소스 공개 위생: 내부 세션 핸드오프 노트와 발표 자료의 내부 작성자/리포 식별자를 제거하고,
  커넥터 소스·CloudFormation 템플릿·CDC read-model에서 내부(비공개) 설계/스펙 문서에 대한
  깨진 인용을 인라인 요약으로 대체했다. `CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`,
  `SECURITY.md`를 추가했다.

## v0.1.78

### 수정 (Fixed)

- **스키마 변환: `DOUBLE(M,D)`가 이제 유효한 DSQL DDL을 생성함.** MySQL `DOUBLE(M,D)`
  컬럼(예: `DOUBLE(10,2)`)이 타입 매퍼를 그대로 통과했다(sqlglot이 이를 `DOUBLE` 종류로
  파싱하는데 `UDOUBLE`/`FLOAT` 특수 케이스 모두 이를 놓침). 그 결과 두 인자를 가진
  `FLOAT(10, 2)`로 렌더링되었다. PostgreSQL/DSQL의 `double precision`은 인자를 받지
  않으므로 이는 문법 오류였고, 적용 시점에 **테이블 전체**의 `CREATE TABLE`을 실패시켰다.
  이제 `DOUBLE(M,D)`는 (표시용 `(M,D)` 스펙은 저장 의미가 없으므로) 기존 `FLOAT(M,D) -> real`
  처리와 동일하게 순수 `double precision`으로 매핑된다.
- **검증: 큰 `BIGINT UNSIGNED` / `DECIMAL` 값이 더 이상 잘못된 체크섬 불일치를 만들지 않음.**
  PostgreSQL 측 `to_char` 숫자 마스크가 정수 자리를 18개만 제공했지만, MySQL 측은
  `CAST(... AS DECIMAL(65, scale))`로 렌더링하고 `BIGINT UNSIGNED`는 `numeric(20, 0)`으로
  저장된다. 약 10^18 이상의 정수 크기(예: `18446744073709551615`)는 마스크를 넘쳐
  `to_char`가 자릿수 대신 오버플로 표시(`####...`)를 출력했고, 바이트 단위로 동일한 값이
  **체크섬 불일치**로 보고되어 컷오버를 잘못 차단할 수 있었다. 이제 마스크는
  `DECIMAL(65,0)`의 전체 65자리 정수 범위를 커버한다.

## v0.1.77

### 수정 (Fixed)

- **CDC가 소스 재부팅을 수동 개입 없이 견딤.** 소스 RDS/Aurora 인스턴스가 재부팅되면(유지보수 패치,
  페일오버, 인스턴스 클래스 변경) Debezium 소스 커넥터가 retriable binlog 에러를 만나 1회 재시작하고,
  그 재시작이 "Error reading MySQL variables: Communications link failure"(소스가 아직 부팅 중)로
  실패하는데, `errors.retry.timeout`이 기본값 `0`(재시도 안 함)이라 Kafka Connect가 **task를 영구
  종료**("will not recover until manually restarted")시켰습니다 — 조용한 스톨(`SourceRecordWriteRate=0`),
  Stop/Start로만 복구 가능. 이제 소스 커넥터도 sink처럼 `errors.retry.timeout=600000`(10분) +
  `errors.retry.delay.max.ms=60000`을 설정해, 재부팅 구간 내내 재시도하다가 소스가 돌아오면 커밋된
  binlog offset부터 gapless로 재개합니다(사람 개입 불필요). 2026-07-08 소스 2→8 vCPU 스케일업 재부팅에서
  관측·수정.

### 변경 (Changed)

- **CDC: sink MCU를 source와 분리해 별도 지정 (`SinkMcuCount`).** 행당 왕복이 제거된 뒤 sink가 CPU
  바운드가 됨(플러그인 v16: 4 MCU에서 CPU ~80% / ~21,000 rows/s)에 반해 단일 task인 source는 CPU 여유가
  있습니다. 새 `SinkMcuCount` CFn 파라미터(기본 4)로 sink를 독립적으로 스케일; `ConnectorMcuCount`는 이제
  source에만 적용. 측정: sink 4→8 MCU로 처리량 ~21,000 → ~26,200 rows/s, CPU 80% → ~34%.

## v0.1.76

### 변경 (Changed)

- **CDC 싱크: 파라미터 메타데이터를 statement당 1회만 조회 (플러그인 `v16`) — 싱크 처리량 ~9.7배.**
  `bind()`가 모든 change event마다 `getParameterMetaData()`를 호출했는데, pgjdbc에서 이는 서버측
  Parse/Describe 왕복이라 싱크가 **적용 행마다 읽기 전용 트랜잭션 1개**를 발생시키고 있었습니다 —
  DSQL `ReadOnlyTransactions` 메트릭이 ~115,000/분(쓰기 속도의 약 60배)인 반면 `OccConflicts`는
  줄곧 0인 것으로 확인. 즉 진짜 천장은 서버측 쓰기 경합이 아니라 이 숨은 왕복이었고, v13/v15의 배치
  이득 대부분을 상쇄하고 있었습니다. 메타데이터는 같은 SQL이면 모든 행에 동일하므로 이제 prepared
  statement당 1회만 조회해 `bind()`에 전달합니다. 측정 DSQL 적용 속도가 ~1,925 → **~18,672 rows/s**
  (8 파티션/태스크)로 상승; 읽기 전용 트랜잭션 ~150배 감소, 싱크 CPU 10% → ~65%. 싱크 JAR 변경만
  (`PLUGIN_VERSION` → `v16`).

## v0.1.75

### 변경 (Changed)

- **CDC 싱크: multi-row INSERT 재작성 (플러그인 `v15`) — 싱크 처리량 +30%.** 싱크의 JDBC URL이
  이제 pgjdbc `reWriteBatchedInserts=true`를 활성화하여, 단일행 `INSERT` 묶음을 하나의 multi-row
  `INSERT ... VALUES (..),(..) ON CONFLICT ..` 문장으로 접습니다 — N번의 execute 왕복이 1번으로.
  DSQL은 지연 바운드라 이로써 측정 싱크 처리량이 ~1,500 → ~1,925 rows/s(8 파티션/태스크)로
  올랐고, DSQL 적용 속도로 교차검증했습니다. 재작성을 안전하게 하기 위해 `applyChunkBatched`가 각
  동일 SQL run을 PK별 마지막 행으로 먼저 dedup합니다(last-write-wins — 멱등, 순서 보존). 이것이
  없으면 재작성된 multi-row `ON CONFLICT`가 중복 충돌 키를 거부합니다("cannot affect row a second
  time"). 싱크 JAR 변경만(`PLUGIN_VERSION` → `v15`).

## v0.1.74

### 변경 (Changed)

- **CDC 커넥터 스케일링을 하드코딩 대신 추론.** 툴이 테이블별 토픽 파티션 수, 싱크 `tasks.max`,
  MSK Connect MCU 수를 캡처 대상 테이블 수로부터 계산(`compute_cdc_scaling_defaults`)해 cdc-stack
  생성 시 전달합니다. 총 싱크 병렬수(`파티션 × 테이블`)가 상한 8에 도달하는 가장 작은 토픽당
  파티션 수를 고릅니다 — 예: 테이블 1개 → 파티션 8, 4개 → 각 2, ≥8개 → 각 1 — 싱크가 DSQL 쓰기
  지연 바운드라 그 지점을 넘으면 sublinear하게만 증가하기 때문입니다. 파티션 수는 비가역적(토픽
  파티션은 늘리기만 가능)이라 생성 시점에 설정합니다. 이전에는 `topic.creation.default.partitions`가
  `4`로 하드코딩돼 있었으나 이제 `TopicDefaultPartitions` CFn 파라미터입니다. 고급 사용자는
  `DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS`, `DSQL_MIGRATOR_CDC_SINK_TASKS_MAX`,
  `DSQL_MIGRATOR_CDC_MCU_COUNT`로 추론을 재정의할 수 있습니다. 매뉴얼 §7.2(CDC)에 모델을 문서화.

## v0.1.73

### 변경 (Changed)

- **CDC 소스 처리량 튜닝 (플러그인 `v14`).** v0.1.72 싱크 배치 이후 병목이 Debezium
  소스로 이동했습니다(~2,000 rec/s, CPU ~12% — binlog 파싱이 아니라 produce/큐 바운드).
  소스 파이프라인 노브를 CFn 파라미터로 노출하여 재배포만으로 넓힐 수 있게 했습니다:
  `SourceMaxBatchSize`(8192)와 `SourceMaxQueueSize`(32768)는 스트리밍 반복당 더 많은 binlog
  이벤트를 배출하고, `SourceProducerBatchSize`(256 KiB) · `SourceProducerLingerMs`(20) ·
  `SourceProducerCompression`(`lz4`)는 Kafka produce 배치를 키우고 압축합니다. producer
  노브는 **소스 워커 설정**에 `producer.*`로 지정합니다 — MSK Connect가 커넥터별 `.override.`
  키를 거부하기 때문입니다 — 따라서 불변 워커 설정은 `PLUGIN_VERSION`을 `v14`로 올려 이름을
  교체합니다(커넥터 JAR 변경 없음).

## v0.1.72

### 변경 (Changed)

- **CDC 싱크 처리량: 배치 적용 (플러그인 `v13`).** DSQL 싱크 커넥터가 이제 동일한 SQL로
  렌더링되는 *연속된* 변경 이벤트의 최대 구간을 행별 `executeUpdate()` 대신 하나의 JDBC
  `executeBatch()`로 묶어서 적용합니다. DSQL은 지연(latency) 바운드입니다 — 각 문(statement)이
  분산 왕복이며, 싱크 태스크는 CPU ~5% / ~550 rec/s로 관측되었습니다(연산이 아니라 왕복에
  묶임). 행별 왕복을 배치 전송으로 접는 것이 처리량의 핵심 지렛대입니다. **적용 순서는
  보존됩니다**: 연속된 동일 SQL 이벤트만 묶이므로 같은 PK에 대한 upsert 뒤의 delete도 도착
  순서대로 적용되고, 테이블/컬럼셋/종류가 바뀌면 구간이 끊깁니다. poison-row 격리, OCC 재시도,
  멱등 재적용은 그대로입니다(영구 실패 시 여전히 행별 적용으로 폴백). `PLUGIN_VERSION`을
  `v13`으로 올림.
- **CDC 싱크 `consumer.max.poll.records` 기본값 3000으로 변경.** 새 `SinkMaxPollRecords`
  CFn 파라미터(기본 3000, 싱크 워커 설정에 지정). Kafka 기본값(500)이 한 `put()` 호출에
  도달하는 레코드 수 — 따라서 하나의 ≤3000행 DSQL 트랜잭션에 배치할 수 있는 수 — 를 제한해
  배치 적용이 덜 채워졌습니다. 트랜잭션 한도에 맞추면 한 번의 poll이 하나의 왕복을 가득
  채웁니다.
- **대규모 소스를 위한 CDC 처리량 기본값 상향:** `ConnectorMcuCount` 4, `SinkTasksMax` 4,
  테이블별 `topic.creation.default.partitions` 4로 설정하여 싱크가 데이터 토픽을 4개
  파티션에 걸쳐 병렬 소비할 수 있게 했습니다(유효 싱크 동시성은 파티션 수로 제한). 앱 스택은
  이제 8/16 vCPU 태스크 크기도 허용합니다.

### 수정 (Fixed)

- **CDC: 非-GTID 소스가 file:position 모드로 안정적으로 폴백.** Debezium이 모든 GTID를
  제외(`gtid.source.excludes=.*`)하고 GTID 부재 시 DML을 필터링하지 않도록
  (`gtid.source.filter.dml.events=false`) 설정하여, `gtid_mode=OFF`인 소스(예: GTID를
  켤 수 없는 RDS MySQL)가 0개 레코드 대신 binlog file:position으로 변경을 캡처합니다.

### UI

- **Start CDC 즉시 피드백:** 배포 요청이 진행 중일 때 버튼이 무응답처럼 보이던 것을, 클릭 시
  로딩 상태와 토스트를 표시하도록 변경.
- **중단된 CDC 단계에 FAILED 아이콘 표시:** 작업이 종료된 후 진행 중 스피너에 멈춰 있던 것을
  실패 아이콘으로 표시.

## v0.1.71

### 수정 (Fixed)

- **CDC: `SnapshotMode`가 실제 CloudFormation 템플릿에 전달되도록 수정.** v0.1.70에서
  Python이 올바른 모드를 계산했지만 CFn 템플릿에 `snapshot.mode: recovery`가 하드코딩.
  `SnapshotMode` 파라미터를 추가하고 Start CDC 시 새 템플릿도 함께 전달하여 기존 스택
  에서도 새 파라미터를 인식. "Could not find existing redo log information" 실패의
  실제 원인 수정.

- **CDC: 소스 DB 포트가 세션에서 실제 값을 읽도록 수정.** 기존에는 항상 3306 기본값
  사용하여 비표준 포트에서 connector 타임아웃 실패 유발.

## v0.1.70

### 수정 (Fixed)

- **CDC: 새 connector에 `snapshot.mode=schema_only` 올바르게 적용.** 기존에는
  `recovery`로 하드코딩되어, schema-history 토픽이 없는 상황에서 "Could not find
  existing redo log information" 에러로 실패. 이제 실제 Full Load 워터마크(binlog
  좌표 포함)가 있을 때만 `recovery` 사용; 그 외(수동 시작, 세션 리셋, CDC-only)는
  모두 `schema_only`.

- **CDC: 배포 전 서브넷 NAT egress 사전 검증.** MSK Connect는 프라이빗 IP만 할당하므로
  NAT 없는 서브넷에서는 Secrets Manager 접근 불가. 사용자 입력 및 자동 발견 서브넷 모두
  배포 제출 전 검증. 다른 스택 삭제로 NAT가 사라지는 race condition도 방지.

- **CDC: deploy/start 진행 중 prerequisites 버튼 비활성화.** CDC 스택 작업 진행 중에도
  Check 버튼이 잠기도록 개선.

## v0.1.69

### 추가 (Added)

- **CDC: Manual 모드에서 "Fetch current position" 버튼 추가.** Full Load 워터마크가
  없는 CDC-only 플로우에서 수동으로 GTID/binlog 위치를 입력해야 할 때, 소스 MySQL에
  `SHOW MASTER STATUS`를 실행해 현재 위치를 자동으로 채워주는 버튼 추가. 사용자가 직접
  소스에서 SQL을 실행하고 복사-붙여넣기할 필요 없음.

## v0.1.68

### 변경 (Changed)

- **Full Load: 멀티프로세스 병렬화 (GIL 우회).** 테이블을 `ProcessPoolExecutor`로
  별도 OS 프로세스에서 로드하여 각 테이블(또는 shard)이 자체 GIL + CPU 코어를 사용.
  단일 정수 PK를 가진 대형 테이블은 자동으로 PK range shard 분할. ECS Fargate 8 vCPU
  측정 결과:
  - 4 테이블 혼합 (tp=8): **34,800 rows/s**, CPU 561% (기존 12,277, CPU 110%)
  - 단일 33.6M행 테이블 shard (tp=8): **51,000 rows/s**, CPU 777%
  - 200GB 테이블 예상: **~2.5시간** (기존 ~46시간, **18× 단축**)
  - 하위 호환: test double은 자동으로 ThreadPool fallback 사용.

## v0.1.67

### 변경 (Changed)

- **Full Load 단일 테이블 처리량 최적화 (GIL-aware).** GIL hold 시간과 네트워크
  round-trip을 줄이는 5가지 변경을 복합 적용:
  1. MySQL keyset page size 1,000 → 5,000행 — 소스 round-trip 5배 감소.
  2. `build_insert_statement` SQL 템플릿 배치 shape별 캐싱 — 배치당 ~40,000
     객체 할당 제거 (대형 테이블에서 99.99% 캐시 적중).
  3. `_iter_batches` 바이트 추정 lazy화 — 배치 첫 행만 샘플링 후 8 MiB 예산
     근처에서만 행별 확인, `_estimate_row_bytes` 호출 90%+ 제거.
  4. `_flatten_params`를 리스트 컴프리헨션으로 전환 (CPython에서 ~40% 빠름).
  5. `convert_row` passthrough fast path — 타입 변환 불필요한 컬럼(int, varchar,
     numeric, text)은 `convert_value`를 건너뜀.

### 수정 (Fixed)

- **"Retry unfinished tables" 버튼 즉시 피드백 제공.** target probe 중
  "Checking target…" 표시 + hourglass 아이콘 + disabled. 재시도 시작 시 toast.
- **Schema Conversion 개별 "Apply to target"이 기존 테이블 감지 후 Replace/Skip
  다이얼로그 표시** (이전: existence checker 미연결로 silent SKIP).
- **"Keep integer PK" → "Keep source PK"** 레이블 수정.
- **"Apply converted to target" → "Apply all to target"** 레이블 수정.

## v0.1.66

### 변경 (Changed)

- **Migration overview 다이어그램을 하나의 통합 패널로 재설계.** 기존 세 개의 개별
  bordered 카드(Source / Migration Tool / Aurora DSQL)를 하나의 공유 surface 안에
  borderless column segment로 통합. 상태 표시는 bordered chip badge 대신 경량
  dot + text 패턴(Cloudscape "StatusIndicator")을 사용하고, flow connector는
  dashed 화살표 + plain text caption으로 단순화. 전체 chrome을 줄이면서 모든 정보
  (endpoint, engine, region, connection state)는 그대로 유지. Design system
  (`ui/design.py`)에 재사용 가능한 `render_status_dot` 컴포넌트 추가.

## v0.1.65

### 변경 (Changed)

- **이미 존재하는 단일 객체를 적용할 때, 조용히 건너뛰지 않고 어떻게 처리할지 묻습니다.**
  Schema Conversion(2단계)에서, 타깃에 이미 존재하는 테이블(그리고 DDL을 편집하지 않은
  경우)에 대해 객체별 **Apply to target**을 누르면 이전에는 그냥 `SKIPPED`로 보고하고
  타깃을 그대로 두었습니다 — 알아채기 어렵고, 그 버튼에서 결정을 바꿀 방법도 없었습니다.
  이제 **Replace / Skip / Cancel** 다이얼로그를 띄워 적용 시점에 명시적으로 선택하게 합니다.
  이는 선택을 **되돌릴 때** 특히 중요합니다 — 예: 복합 키로 바꿨던 테이블을 다시 정수 키로
  되돌리는 경우, SKIP이면 기존 복합 키 테이블이 그대로 남지만 Replace는 새 DDL로 드롭 후
  재생성합니다. (객체의 DDL을 편집했거나 전역 REPLACE 모드인 경우는 기존의 파괴적 교체
  확인 절차를 그대로 탑니다.)
- **객체별 Apply to target 버튼이 실행 중임을 표시합니다.** 적용이 진행되는 동안(잠시
  걸릴 수 있는 타깃 왕복, 또는 확인 다이얼로그 대기) 버튼이 비활성화된 로딩 스피너 상태로
  바뀌고, 적용이 끝나면 원래대로 돌아옵니다 — 느린 적용이 더 이상 먹통 클릭처럼 보이지
  않습니다. 적용이 실패해도 이 상태는 항상 해제됩니다.

## v0.1.64

### 추가 (Added)

- **테이블별 선택형 복합 기본 키(쓰기 핫 파티션 해소).** Aurora DSQL은 기본 키
  순서로 행을 저장하므로, 단조 증가하는 `AUTO_INCREMENT` 키는 모든 삽입을 하나의
  파티션으로 몰아넣어(쓰기 핫 파티션) 처리량 상한을 만듭니다. 이제 Schema
  Conversion(2단계)에서 테이블별 **기본 키** 선택기를 제공합니다: 정수 키 유지(기본,
  변경 없음) 또는 사용자가 고른 고카디널리티 컬럼을 앞에 붙인 **복합 키**(예:
  `(customer_id, id)`)로 전환하여 쓰기를 여러 파티션으로 분산합니다. 소스 MySQL
  스키마는 절대 변경하지 않으며, DSQL 타깃 키만 바뀝니다. 선두 컬럼 후보로는 NOT
  NULL이면서 기존 키에 없는 컬럼만 제시하고, 결과를 DSQL 키 제한(≤ 8개 컬럼, ≤ 1
  KiB)에 대해 검증하며, 원래 키의 유일성을 보존하도록 `CREATE UNIQUE INDEX ASYNC`를
  생성합니다. 선택 시점에 결과를 명시적으로 안내합니다: 전환(cutover) 이후에는
  애플리케이션의 쿼리·조인·업서트가 새 복합 키를 사용해야 하며, 선두 컬럼은 불변이어야
  합니다.
  - **Full Load**는 복합 키 테이블을 올바르게 적재합니다: 멱등 `INSERT ... ON
    CONFLICT`가 이제 **타깃** 기본 키를 기준으로 동작하므로(이전에는 항상 소스 키
    사용), 키가 달라져도 타깃 제약과 불일치하지 않습니다. 타깃 키가 다른 기존
    테이블에 이어붙이기(append)는 명확한 메시지와 함께 거부됩니다(새 키를 적용하도록
    먼저 새로 적재).
  - **CDC**는 커넥터/플러그인 변경 없이 복합 키 테이블을 복제합니다: Debezium
    소스를 `message.key.columns`로 재키잉하여 각 변경 레코드의 키가 타깃 복합 키와
    일치하게 하고, 싱크의 멱등 업서트/삭제가 그대로 적용됩니다. 복합 키 컬럼을 LOB
    제외 대상으로도 선택한 경우에만(키 생성을 위해 반드시 캡처되어야 함) CDC 시작을
    실행 가능한 안내와 함께 막습니다.

## v0.1.63

### 변경 (Changed)

- **Full Load가 큰 테이블을 여러 리더로 동시에 읽을 수 있습니다(reader range
  sharding).** 단일 keyset 리더는 CPU-bound(행마다 타입 변환)이라 한 코어 근처에서
  한계에 이르므로, 큰 테이블의 읽기를 K개의 disjoint 기본 키 범위로 나눠 동시에
  스트리밍하고 모두 하나의 쓰기 풀에 먹입니다. 기본 꺼짐
  (`DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS=1`). 단일 **정수** PK이면서 추정 행수가
  `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS`(기본 1,000,000) 이상인 테이블에만 적용 —
  복합/비정수 PK와 더 작은 테이블은 항상 단일 리더. 총 소스 리더 수
  (`table_parallelism × shards`)가 안전 상한을 넘지 않도록 제한됩니다. 단일 일관
  스냅샷을 유지해야 하는 clean replace 로드(plain INSERT, CDC 없음)에는 샤딩을
  적용하지 않고, watermark + 멱등 재적재로 샤드별 스냅샷 시점 차이가 안전한 기존
  데이터/CDC 경로에만 적용합니다. 재개·OCC 처리·쓰기 측 동작에는 변화 없음.

## v0.1.62

### 변경 (Changed)

- **Full Load가 쓰기 풀보다 앞서 읽습니다(bounded prefetch 큐).** 소스 리더가
  전용 백그라운드 스레드에서 bounded 큐를 채워, page N+1 읽기가 page N 쓰기와
  겹칩니다(기존에는 읽기·쓰기가 직렬). 큐 상한이 쓰기 병렬도의 ~2배로 잡혀 메모리는
  여전히 bounded이고, 적재 순서는 그대로(배치는 여전히 고정 PK 범위에 매핑),
  중단/취소 시 리더 스레드를 join하므로 스레드 누수도 없습니다. 기본 켜짐이며,
  측정용 seam(`DSQL_MIGRATOR_FULL_LOAD_PREFETCH=0`)으로 끄면 이전 경로를 그대로
  재현해 A/B 벤치마크를 할 수 있습니다. 적재 정확성·재개 동작에는 변화 없음.

## v0.1.61

### 변경 (Changed)

- **Full Load 진행 테이블 간소화.** 9열 → 6열로 줄여 한눈에 읽히고 줄바꿈이 사라졌습니다:
  "Rows on target"와 "Source rows"를 **Rows (target / source)** 한 열로 병합하고 큰
  숫자는 축약(`1.18M / 33.6M`), 정확한 수치와 new/already-there 분해는 hover 툴팁으로
  옮겼습니다. **Errors** 열은 **Attempts**에 합쳤고(예: `5 · 1 err`), 중복이던
  **Complete** 열은 제거했습니다(Status + Progress가 이미 표시). **Time** 헤더도 더 이상
  줄바꿈되지 않습니다. 작은 숫자는 천단위 쉼표로 전체 표시됩니다.

## v0.1.60

### 변경 (Changed)

- **Full Load 실행 중에는 사전 조건 검사를 다시 실행할 수 없음.** 이전에는 로드 도중
  Prerequisites 단계로 돌아가 "Check"를 누를 수 있었습니다. 검사는 읽기 전용이고 실행
  중인 job을 건드리지 않아(새 결과는 *다음* 실행에만 적용) 무해했지만, 무의미하고
  혼란스러웠습니다 — 새로 실패한 검사가 로드가 도는 중에 빨간 "차단" 판정을 띄웠고,
  소스에 불필요한 읽기 부하를 더했습니다. 이제 Full Load가 IN_PROGRESS인 동안 Check
  버튼이 비활성화되며, 검사가 다음 실행에 적용되고 실행 중 로드에는 영향을 주지 않는다는
  짧은 안내가 함께 표시됩니다 — migration-type 셀렉터가 이미 실행 중 잠기는 것과 동일한
  방식입니다. 검사를 다시 하려면 로드를 멈추세요.

## v0.1.59

### 변경 (Changed)

- **Full Load "Failure details"를 더 깔끔하게, 긴 에러에도 버튼이 밀리지 않도록 개선.**
  각 실패 행의 per-row "Reload" 버튼을 제거했습니다 — 재시도는 이제 아래의 단일
  "Retry unfinished tables" 체크리스트로만 제어되므로, 두 개의 경쟁하는 컨트롤 대신
  일관된 하나의 방법이 됩니다. 각 실패 행은 안정적인 레이아웃(왼쪽에 테이블 이름 +
  줄바꿈되는 에러 메시지, 오른쪽에 "AI Assist" 액션 고정)이라, 긴 에러 메시지가 버튼을
  두 번째 줄로 밀거나 행마다 정렬이 어긋나던 문제가 사라졌습니다. 격리(quarantine) 행은
  자체 "Reload"를 유지합니다(격리된 테이블은 "미완료"가 아니라 DONE이라 재시도 체크리스트가
  다루지 않음).

## v0.1.58

### 수정 (Fixed)

- **로드 실행 중 Full Load 진행 테이블이 더 이상 1페이지로 되돌아가지 않음.** 테이블별
  진행 테이블은 ~1.5초마다 새로고침되는데, 매번 처음부터 다시 만들어져서 2페이지 이상으로
  넘겨도 다음 tick에 1페이지로 돌아갔습니다. 이제 선택한 페이지가 새로고침 사이에
  유지됩니다(그리고 테이블이 줄어들어 빈 페이지에 갇히지 않도록 범위를 보정).

## v0.1.57

### 수정 (Fixed)

- **실패한 실행이 PENDING으로 남긴 테이블을 이제 재시도할 수 있음(이전엔 갇힘).**
  Full Load가 일부 테이블을 시도하기도 전에 실패로 끝나면 그 테이블들이 `FAILED`가
  아니라 `PENDING`으로 남았는데, 복구 UI가 `FAILED` 청크만 보고 있어서 "Retry" 동작이
  안 뜨고 유일한 탈출구가 전체 "Re-run Full Load"뿐이었습니다. 이제 복구가 **미완료**
  테이블 전체(FAILED 또는 PENDING)를 대상으로 합니다: 종료된 실행에 미완료 테이블이
  있으면 재시도 행이 나타나고, 버튼은 "Retry unfinished tables (N)"으로 표시되며,
  체크리스트가 각 테이블을 이유와 함께 보여줍니다(에러 메시지, 또는 PENDING 테이블은
  "Not loaded yet — the previous run ended first."). 이미 로드된(DONE) 테이블은 그대로
  유지되고 불필요하게 다시 실행되지 않습니다. (v0.1.56 크래시의 복구 경로입니다 —
  업데이트 후 "Retry unfinished tables"를 눌러 PENDING 테이블을 이어서 로드하세요.)

## v0.1.56

### 수정 (Fixed)

- **"Drop & reload"가 `SchemaApplier` TypeError로 전체 실행을 중단시키던 문제 수정.**
  의존 뷰를 드롭/재생성해야 하는 테이블에 Drop & reload를 선택하면
  `TypeError: SchemaApplier.__init__() missing 1 required positional argument:
  'introspector'`가 발생해 Full Load 전체가 중단되고 테이블별 진행 상황 화면이 사라진
  채 "Migration failed"만 표시됐습니다. 이제 의존 뷰 pre-drop/recreate가
  `SchemaApplier`를 잘못 생성하지 않고 introspector가 필요 없는 DDL 헬퍼
  (`drop_object` / `recreate_table`)를 사용해 클린 리로드가 성공합니다. 또한 선택적
  뷰 pre-drop/recreate 단계는 이제 방어적으로 처리되어, 그곳에서 예기치 않은 실패가
  나도 로그만 남기고 건너뛰며 실행을 실패시키지 않습니다 — 그래서 뷰 처리 문제가 다시는
  Full Load 진행 상황을 날리지 않습니다(정말 드롭이 안 되는 테이블은 여전히 일반적인
  테이블별 실패로 표시되어 대응 가능).
- **CDC가 라이브이고 실행 가능한 상태일 때 Full Load 단계가 오류 나던 문제 수정.**
  CDC가 스트리밍 중이고 Start/Re-run 버튼이 활성인 특정 경우에 Full Load 단계 렌더가
  깨지던 `NameError`(오래된 `cdc_live` 참조)를 수정했습니다.

## v0.1.55

### 변경 (Changed)

- **"Retry failed tables"에서 재시도할 실패 테이블을 선택할 수 있습니다.** 재시도
  대화상자가 각 실패 테이블을 체크박스(전부 미리 체크됨)와 실패 이유와 함께 목록으로
  보여줘서, 아직 재시도할 준비가 안 된 테이블(예: 아직 안 고친 소스 값, 미해결
  의존성)은 체크를 풀고 나머지만 재시도할 수 있습니다. 확인하면 체크된 부분집합만
  재시도하고 — "이미 데이터 있음" 읽기 전용 프로브와 Append/Drop 선택도 그 부분집합에
  맞춰집니다. 체크된 게 없으면 확인 버튼이 비활성됩니다. 전부 재시도(가장 흔한 경우)는
  그대로: 전부 체크된 채 확인하면 됩니다. 테이블별 "Reload" 단축 동작도 그대로입니다.

## v0.1.54

### 변경 (Changed)

- **"Retry failed tables"와 테이블별 "Reload"도 이제 Start와 동일한 Drop vs Append
  선택을 제공합니다.** 이전에는 초기 Start Full Load에서만 선택했고 retry는 그 선택을
  조용히 재사용해서, append로 실패한 뒤 깨끗이 다시 로드하려면 전체 Start over밖에
  없었습니다. 이제 retry와 Reload도 동일한 읽기 전용 프로브(재시도할 테이블만 대상)를
  돌리고 동일한 확인 대화상자를 열어, retry 시점에도 **Append** 또는 **Drop & reload**를
  고를 수 있습니다.
- **Drop & reload 선택지가 "편집한 스키마가 반영됨"을 명시합니다.** 대화상자에
  drop & reload는 각 테이블을 **적용된 Schema Conversion(변환 화면에서 편집한 내용
  포함)** 으로 재생성하고 로드 후 보조 인덱스를 다시 만든다는 안내를 추가했습니다.
  스키마 변경이 클린 리로드에 반영된다는 점이 명확해집니다(원래도 반영됐고, 이제
  눈에 보이게 했습니다).

## v0.1.53

### 수정 (Fixed)

- **Full Load에서 기존 데이터가 있는 테이블에 대해 Drop vs Append를 선택할 수 있고,
  retry도 그 선택을 유지합니다.** 이전에는 선택한 타깃 테이블에 이미 데이터가 있으면
  도구가 임의로 결정했고(첫 실행 시 DROP+recreate), **retry는 조용히 append로
  되돌아가** stale 데이터 위에서 "0 new + N already there"로 보고했습니다 — 실패한
  로드가 실제로는 아무것도 갱신하지 않았는데도 깨끗하게 끝난 것처럼 보였습니다. 이제
  Start Full Load 대화상자가 런당 한 번 묻습니다: **Append**(기존 행 유지, 없는 행만
  로드 — 멱등, 기본값) 또는 **Drop & reload**(각 테이블을 먼저 DROP+recreate해 깨끗이
  로드). 이 선택은 저장되어 **retry와 테이블별 Reload가 동일하게 동작**합니다.
- **뷰가 테이블에 의존해도 "Drop & reload"가 더 이상 실패하지 않습니다.** 의존 뷰
  (예: `customer_order_summary`)가 `DROP TABLE`을 `DependentObjectsStillExist`로 막아
  옛 행이 그대로 남던 문제를, 이제 drop 경로가 의존 뷰를 먼저 드롭하고(뷰가 병렬 로드되는
  여러 테이블에 걸칠 수 있으므로 런 레벨 사전 처리) **로드 후 다시 생성**합니다. 그래서
  깨끗한 리로드가 성공하고 뷰도 보존됩니다 — 무딘 `DROP … CASCADE` 없이. CDC 스트리밍
  중에는 억제됩니다(DROP이 라이브 sink와 충돌).

## v0.1.52

### 추가 (Added)

- **Full Load 실패 테이블마다 AI Assist.** Full Load "Failure details" 목록의 각
  테이블에 "Reload" 옆으로 "AI Assist" 버튼이 생겼습니다. 누르면 AI 채팅 드로어가
  열려 해당 실패의 원인과 해결법을 설명합니다 — 실제 에러 텍스트(예: 의존 뷰
  때문에 발생한 `DependentObjectsStillExist` 드롭 충돌, 또는 일시적
  `InternalError_: server unavailable`)뿐 아니라 **이 마이그레이션의 상황**까지
  이해합니다: 마이그레이션 유형(Full Load 전용 vs Full Load + CDC), 해당 테이블이
  기존 타깃을 DROP+재생성 중이었는지, CDC가 이미 스트리밍 중인지. 그래서 일반적인
  답이 아니라 이 마이그레이션에 특화된 안내를 주고, 올바른 복구 방법(스키마 의존성
  수정, 소스 값 수정, 또는 일시적 오류면 그냥 Reload)을 가리킵니다. 옵트인 —
  Connect에서 AI Assist를 켰을 때만 활성화되고, 꺼져 있으면 그쪽을 안내하는
  비활성 버튼이 보입니다. 기존 채팅 드로어/Bedrock 스택을 재사용합니다(새 자격
  증명 경로 없음).

## v0.1.51

### 수정 (Fixed)

- **재접속한 세션에서 "Check"를 눌러도 Prerequisites 섹션이 접히지 않음.** 앱
  재시작 후에는 사전 조건 검사를 (다시) 실행해야 할 수 있습니다. 그런데
  Prerequisites 섹션을 펼치고 Check를 누르면 곧바로 접혔습니다 — 클릭이 재렌더를
  일으키는데, 섹션은 "활성(active)" 하위 단계일 때만 펼쳐진 상태였고, 재접속 후에는
  활성 단계가 더 뒤 단계이기 때문입니다. 이제 이 섹션이 지금 조치가 필요한 상태인
  동안(검사 실행 중이거나 아직 실행을 막고 있을 때)에는 펼쳐진 채로 유지되어,
  실행 중 스피너와 결과가 계속 보입니다.

## v0.1.50

### 변경 (Changed)

- **Schema Conversion의 object browser를 "Tables to migrate"와 동일한 스타일로 통일.**
  2단계의 소스/타깃 브라우저가 이제 3단계 테이블 피커와 같은 모습을 씁니다: 흰
  배경·테두리 스크롤 패널, 연결선 없는(connector-less) 트리. 각 소스 테이블 리프에
  동일한 기본 키 표시가 붙습니다(있으면 초록 체크, 없으면 앰버 경고 — Aurora DSQL은
  기본 키가 필수), 필터 아래에 범례도 있습니다. 뷰/트리거/루틴에는 PK 표시가 붙지
  않습니다(기본 키 개념이 없음). 선택 및 DDL 생성 동작은 그대로입니다.

## v0.1.49

### 수정 (Fixed)

- **"Tables to migrate" 필터가 이제 동작하고, 기본 키 아이콘에 범례를 추가.**
  테이블 트리 위의 이름 필터 입력창이 렌더는 됐지만 트리에 연결되어 있지 않아
  아무 것도 걸러지지 않았습니다. 이제 트리의 필터에 연결되어, 입력하면 일치하는
  테이블 리프만 좁혀 보여줍니다. 또한 헤더 아래에 각 테이블 아이콘을 설명하는 작은
  범례를 추가했습니다: 초록 체크는 기본 키가 있음, 앰버 경고는 기본 키가 없음
  (Aurora DSQL은 기본 키가 필수)을 뜻합니다.

## v0.1.48

### 변경 (Changed)

- **"Tables to migrate" 피커: 다시 스키마 트리로, 모던한 스타일은 유지.** 평면
  데이터 테이블(v0.1.47)을 스키마 → Tables → 리프의 object browser 트리로
  되돌렸습니다. 다만 동일한 AWS/Cloudscape 스타일로 감쌌습니다 — 이름 필터,
  Select all / Unselect all, 그리고 흰 배경·테두리 스크롤 패널 위의 실시간
  "N / M개 선택됨" 카운터. 각 테이블 리프에는 기본 키 표시가 작게 붙습니다(있으면
  초록 체크, 없으면 앰버 경고 — Aurora DSQL은 PK가 필수). 테이블 뷰에 있던 다른
  메타데이터 컬럼(컬럼 수·인덱스·타깃 배지)은 트리를 가볍게 유지하기 위해
  제거했습니다. PK 표시는 클라이언트 측 Quasar 슬롯이라 노드마다 추가 부담이
  없습니다. 선택 동작과 잠금(흐려지고 비활성) 상태는 그대로입니다.

## v0.1.47

### 변경 (Changed)

- **"Tables to migrate"(마이그레이션할 테이블) 피커를 컴팩트한 AWS 콘솔
  (Cloudscape) 데이터 테이블로 개선.** 3단계의 테이블 피커는 스키마 → Tables →
  테이블 리프로 이어지며 각 단계마다 체크박스가 있는 트리였습니다. 이제 체크박스
  열 하나에 테이블당 한 행인 정렬 가능한 데이터 테이블로 바뀌어, 한눈에 더 많은
  정보를 보여줍니다: 스키마, 컬럼 수, 기본 키 유무(있으면 초록 체크, 없으면
  앰버 경고 — DSQL은 PK가 필수), 보조 인덱스 수, 그리고 "exists"/"new" 타깃 상태
  칩. 위에는 이름 필터와 실시간 "N / M개 선택됨" 카운터가 있습니다. 체크박스는
  줄고 정보 밀도는 높아졌지만 선택 동작은 동일합니다 — 선택한 집합이 그대로 Full
  Load / CDC / 사전 조건 검사 대상이 되고, 검사가 실행됐거나 CDC가 라이브면
  피커는 여전히 잠깁니다(흐려지고 비활성).

## v0.1.46

### 변경 (Changed)

- **앱 재시작 후 "사전 조건 다시 실행" 안내 문구 개선.** 데이터 마이그레이션의
  사전 조건(prerequisite)을 이미 통과했지만 아직 Full Load를 시작하지 않은
  상태에서 앱이 재시작되면, 처음 사용자에게 보이는 것과 똑같은 무뚝뚝한 "먼저
  사전 조건 검사를 실행하세요" 문구로 실행이 막혀 마치 진행 상황이 사라진 것처럼
  보였습니다. 검사는 여전히 다시 실행해야 하지만(읽기 전용이고, 재접속 시 소스
  연결이 새로 맺어지므로 이전 결과를 신뢰할 수 없음), 이제 문구가 상황을 정확히
  설명합니다: "재접속됨 — 사전 조건 검사를 다시 실행하면 이어서 진행할 수 있습니다.
  읽기 전용이고 빠릅니다. 진행 상황은 사라지지 않았지만, 검사 결과는 앱 재시작
  간에 보관되지 않습니다." 실제 신규 사용자에게는 기존 문구가 그대로 보입니다.
  (검사를 통과해야만 도달 가능한, 영속화된 활성 하위 단계로 두 경우를 구분합니다.)

## v0.1.45

### 변경 (Changed)

- **성능 튜닝 컨트롤을 콤팩트한 AWS 콘솔(Cloudscape) 폼 스타일로 개선.** 사이드바의
  "Performance tuning" 패널이 이제 숫자 입력 4개를 그냥 나열하지 않습니다. 먼저
  운영 주의사항을 담은 한 줄짜리 info Alert(다음 실행부터 적용, 실시간·앱 전체,
  재시작 시 초기화, 연결 수 ≈ 테이블 수 × 배치 수)를 보여주고, 그 아래에 노브들을
  "Full Load" / "Validation" 섹션 소제목으로 묶어 폼 필드로 배치합니다. 각 노브는
  한 줄로 표시됩니다 — 라벨, 긴 설명을 툴팁으로 담은 info 아이콘, 허용 범위,
  범위가 제한된 숫자 입력 — 좁은 사이드바에서도 패널이 빽빽하지 않게 유지됩니다.
  노브 메타데이터(그룹 / 라벨 / 설명 / 범위)는 모두 `config.py`에 두어 UI와 검증
  메시지가 하나의 기준을 공유합니다. 노브의 동작 자체는 변경되지 않았습니다.

## v0.1.44

### 수정 (Fixed)

- **"Start Full Load"를 두 번 눌러도 확인 팝업이 두 개 뜨지 않음.** 확인 팝업을 열기 전에 ~1~2초
  읽기 전용 프로브(어떤 타깃 테이블에 이미 데이터가 있는지)가 도는데, 빠르게 두 번 누르면 팝업이 두 번
  떴습니다. 이제 프로브가 진행 중이면 두 번째 클릭을 무시하고(재진입 가드), 클릭한 버튼이 비활성화되며
  "Checking…"(모래시계)로 바뀌었다가 팝업이 열리면 복원됩니다. 초기 Start 버튼과 종료 후 Re-run 버튼
  모두에 적용됩니다.

## v0.1.43

### 변경 (Changed)

- **Deploy 로그 타임스탬프에 `UTC` 타임존 표시.** CDC 배포/철거 로그의 각 줄이 `HH:MM:SS UTC - …`로
  표시됩니다(이전에는 타임존 없는 `HH:MM:SS - …`). 모호함이 없어지고, 다운로드하는 활동 로그·
  CloudWatch·CloudFormation 이벤트(모두 UTC)와 일치합니다.

## v0.1.42

### 수정 (Fixed)

- **CDC 스택 이름 필드 정렬 수정.** 고정 `mysql-dsql-cdc-` 접두사를 Quasar `prefix` prop으로 입력창
  **안쪽에**(입력 텍스트와 같은 베이스라인, 금액 앞의 `$`처럼) 렌더하도록 변경했습니다. 이전에는 별도
  왼쪽 라벨로 붙어 입력창 자체 라벨과 정렬이 어긋났습니다. 아래에 완성될 전체 스택 이름을 보여 주는
  한 줄 도움말도 추가했습니다.

## v0.1.41

### 변경 (Changed)

- **CDC 스택 이름 필드를 접미사(suffix) 전용으로 변경 — 커스텀 이름이 조용히 거부되지 않음.** 필수
  `mysql-dsql-cdc-` 접두사를 읽기 전용 고정 애드온으로 보여 주고, 사용자는 접미사만 입력합니다(예:
  `orders` → `mysql-dsql-cdc-orders`). 이전에는 접두사 없는 이름(예: `abcde`)을 넣으면 거부되어
  `mysql-dsql-cdc-stack`으로 되돌아가며 경고가 떴는데 — 접두사는 배포 역할의 IAM 스코프상 필수라
  혼란스러웠습니다. 이제 `abcde`는 그대로 유효한 `mysql-dsql-cdc-abcde`가 되고, 문자 규칙을 위반한
  접미사만 거부됩니다.

## v0.1.40

### 변경 (Changed)

- **"Start over"가 CDC를 프로브하는 동안 "Checking…" 상태를 표시.** Start over를 열면 CDC stop/delete
  타일을 보여줄지 판단하기 위해 ~1~2초 읽기 전용 AWS 프로브가 돌아갑니다. 이제 그동안 버튼이
  비활성화되고 라벨/아이콘이 "Checking…"(모래시계)로 바뀌었다가 다이얼로그가 열리면 복원됩니다 —
  진행 상태를 눈에 보이게 하면서 중복 열림도 막습니다. (앱 관례에 맞춰 라벨/아이콘 교체 방식 —
  flat 버튼에서 테두리 아티팩트를 내는 Quasar `loading` prop은 사용하지 않음.)

## v0.1.39

### 수정 (Fixed)

- **CDC 인프라가 이미 없는데 Start over가 "CDC 과금 계속"을 경고하던 문제 수정.** 라이브 프로브가
  CDC 인프라가 없음을 확인하면(예: 방금 스택 삭제를 마친 경우), Start over 다이얼로그가 더 이상
  "리셋해도 CDC 인프라는 삭제되지 않음 — MSK/NAT 과금 계속" 경고를 표시하지 않습니다. 이미 철거된
  인프라에 대한 오해를 주던 문구였습니다. 프로브가 불확실할 때는(안전 차원의 힌지) 여전히 표시되고,
  CDC가 실제로 배포돼 있으면 당연히 stop/delete 타일 경로가 대신 나옵니다.

## v0.1.38

### 변경 (Changed)

- **CDC 카드가 삭제 중임을 명확히 표시.** cdc-stack이 `DELETE_IN_PROGRESS`인 동안, 파이프라인 카드가
  이전에는 애매하게 "Busy" / "cdc-stack needs cleanup — 현재 작업이 끝나길 기다리세요"로 보였습니다.
  이제 **"Deleting…"** 배지와 함께 안심 알림 — *"CDC 인프라를 삭제하는 중입니다(~15~25분 소요 — VPC
  내부 Lambda의 네트워크 인터페이스 detach에 시간이 걸림); 완료되면 MSK / NAT 과금이 중단됩니다"* — 을
  계속 표시하고, 폴링을 이어가 완료 시 "Not deployed"로 자동 전환됩니다. 정착됐지만 막힌 스택
  (`ROLLBACK_COMPLETE` / `DELETE_FAILED`)은 여전히 "정리 필요 — 삭제 후 재배포" 안내를 보여줍니다.
  (새 순수 헬퍼 `cdc_unstable_message`가 배지와 알림을 한곳에서 결정.)

## v0.1.37

### 수정 (Fixed)

- **"Start over"가 진행 중인 CDC 정리와 더 이상 경쟁하지 않음.** Start over에서 CDC 파이프라인
  stop/delete를 선택하면 CloudFormation 스택이 ~15~25분간 `DELETE_IN_PROGRESS` 상태인데, 그동안
  헤더 "Start over" 버튼이 계속 눌렸고, 리셋이 이미 세션을 지워 버려 두 번째 시도에서는 진행 중인
  정리를 인식하지 못했습니다(혼란스럽고, 커스텀 스택명이면 MSK/NAT 고아 과금 위험). 이제 **CDC
  stop/delete가 실제로 진행 중이면 Start over를 차단**합니다: 다이얼로그가 정리가 진행 중임을 알리고
  Close만 제공(RESET 없음). 감지는 좁게 — 라이브 `*_IN_PROGRESS` 스택 상태 또는 PENDING/RUNNING인
  stop/delete 작업 — 이라, 정착됐지만 막힌 스택(`ROLLBACK_COMPLETE` / `DELETE_FAILED`)은 여전히
  리셋해 정리할 수 있습니다. `run_cdc_delete`의 already-deleting 백스톱은 그대로입니다.

## v0.1.36

### 추가 (Added)

- **UI에서 런타임 성능 튜닝.** 사이드바 푸터에 **Performance tuning** 컨트롤(Diagnostics 옆)을 추가해,
  Full Load / Validation 병렬수 4종(`FULL_LOAD_TABLE_PARALLELISM`, `FULL_LOAD_BATCH_PARALLELISM`,
  `FULL_LOAD_BATCH_ROWS`, `VALIDATE_MAX_WORKERS`)을 **재배포·재시작 없이 실행 사이에** 재튜닝할 수
  있습니다 — 로더와 검증기가 매 실행마다 설정을 다시 읽으므로 여기서 바꾼 값이 다음 실행에 반영됩니다.
  각 필드는 config와 동일한 한도로 제한되고(단일 소스), 앱 전역(단일 태스크)이며 재시작 시 배포/시작
  값으로 리셋됩니다. 영구히 유지할 값은 태스크 정의 `environment`에, 실험은 이 컨트롤로.

## v0.1.35

### 수정 (Fixed)

- **비(非)US 리전(예: 서울 / ap-northeast-2)에서도 AI 어시스트 배포 가능.** `BedrockModelId`
  배포 파라미터가 `us.` 추론 프로파일만 허용했고, 태스크 역할의 `bedrock:InvokeModel` 범위를
  `"us."` 기준으로 분해해 US 멤버 리전(us-east-1/2, us-west-2)에 하드코딩했습니다 — 그래서 US
  밖에서는 AI를 켤 수 없었습니다(비-`us.` ID는 파라미터 검증에서 거부, 파생 IAM 범위도 다른
  지역에는 잘못됨). 이제 파라미터가 `global.` 프로파일(전 리전 이식 가능)도 제공하고,
  foundation-model ID는 `"anthropic."` 기준으로 분해하며(모든 `us.`/`global.`/`apac.` 프로파일
  ID에 존재), foundation-model ARN은 멤버 리전을 열거하는 대신 **리전 무관(`*`, 정확한 모델
  ID)** 으로 범위를 잡습니다. 여전히 최소 권한 — `*`는 리전 필드에만, 모델 ID는 정확히 유지.
- **CDC 배포가 기본적으로 소스 DB에 `0.0.0.0/0` egress를 열지 않음.** CDC 인프라 배포 시 소스
  DB의 보안 그룹을 자동 발견(RDS `DescribeDBInstances`, 읽기 전용)해 커넥터의 소스행 egress를
  그 SG로 범위 제한합니다. 최선 노력 — 비-RDS 호스트나 권한 부재 시 비워 둠(문서화된 폴백).
- **CDC 싱크 로그 정정 + 죽은 인메모리 S3 CSV export 제거.** DLQ 없이 영구 거부된 레코드는
  "logged and skipped"가 아니라 **태스크를 실패**시킨다는(실제 동작) 문구로 정정, 그리고 도달
  불가한 전체-파일-메모리 적재 S3 CSV export 경로를 삭제(실제 경로는 페이지 단위 스트리밍).

### 변경 (Changed)

- **기본 컨테이너 이미지를 `0.1.34`로 상향.** app-stack 기본 `ContainerImageUri`가 아직
  `0.1.31`을 가리켜, 새 배포가 옛 이미지를 실행하던 문제 수정.

### 문서 (Docs)

- **일본어(日本語) 매뉴얼·문서** 추가 및 매뉴얼/README/배포 가이드/체인지로그 전반에 영어/한국어/
  일본어 3중 언어 스위처.
- **한국어 매뉴얼 자연스러움 개선**(문장·용어 통일), 테스트 장 재작성, 성능 장에 실측 예시 추가.
- **아키텍처 다이어그램 PNG**를 README에 임베드(전체 토폴로지는 클릭 확대), 편집용 `.drawio`
  소스는 더 이상 공유하지 않음.
- **배포 가이드**: AWS CLI 예시에 AI 어시스트 인라인 설정(`EnableAiAssist`/`BedrockRegion`/
  `BedrockModelId`), Apache-2.0 `LICENSE` 저작권 기입, 내부 작업 문서 제거.

## v0.1.34

### 추가 (Added)

- **Query Playground의 AI DBA 쿼리 튜닝.** 변환된 `SELECT`가 "Test on target"을 통과하면, 새
  **Tune with AI DBA** 액션으로 우측 AI 채팅 드로어가 열려 해당 쿼리를 Aurora DSQL에 맞게 효율적으로
  재작성합니다. 재작성은 이 쿼리의 **실제 EXPLAIN 플랜과 DPU 비용**, 그리고 Aurora DSQL의 실행 모델(기본
  키가 곧 테이블, 3단계 필터 푸시다운, `Full Scan` vs `Index`/`Index Only Scan`, 비용 단위인 DPU)에
  근거합니다. 무엇을·왜 바꿨고 왜 DSQL에서 더 저렴한지 상세히 설명하며, DSQL에 맞지 않는 일반
  PostgreSQL 튜닝 조언은 명시적으로 배제됩니다. 각 재작성 제안에는 **Test rewrite on target** 액션이
  있어 타깃에서 읽기 전용으로 재실행하고, 개선 전/후 DPU를 같은 채팅에서 AI가 보고합니다. opt-in(AI는
  기본 꺼짐), advisory 전용 — 자동 적용되지 않으며, 개선의 증거는 모델의 설명이 아니라 실측 DPU입니다.

## v0.1.33

### 수정 (Fixed)

- **"Start over"가 어느 단계에서 눌러도 배포된 CDC 파이프라인의 제거 옵션을 제대로 보여줍니다.** 리셋
  다이얼로그는 감지된 CDC 배포 상태를 보고 중지/삭제 선택지를 띄우는데, 그 감지가 CDC 스텝을 열었을 때만
  갱신됐습니다. 그래서 다른 단계에서(또는 재접속 세션에서) Start over를 누르면, 실제로 CDC가 배포돼 있어도
  제거 동작 없이 "리셋해도 CDC 인프라는 삭제되지 않습니다" 경고만 나올 수 있었습니다. 이제 Start over를 열 때
  읽기 전용 AWS 확인을 수행해 실제 배포 상태를 반영합니다.
- **running 상태가 아니어도, 존재하는 CDC 리소스는 모두 제거 대상으로 안내합니다.** 실패했거나 아직
  프로비저닝 중인 커넥터, 멈춰 있거나 롤백된 cdc-스택, 커넥터 없이 인프라만 있는 스택(MSK 클러스터 + NAT)도
  모두 과금되지만 항상 제거 대상으로 안내되지는 않았습니다. 이제 상태(정상 여부)가 아니라 **존재 여부**로
  판단하며, 이는 이미 멈춘/불안정 스택에 Delete를 제공하던 CDC 스텝과 동작을 맞춘 것입니다.
- **커스텀 cdc-스택 이름을 Start over 경고에 명시합니다.** CDC를 커스텀 스택 이름으로 배포했다면(CDC 스텝의
  "Advanced — CDC stack name", 예: 두 번째 병렬 마이그레이션용), 새 세션이 그 이름을 다시 찾지 못합니다(기본
  이름으로 되돌아감). 이제 경고가 정확한 스택 이름을 알려주어, 무엇을 삭제해야 하는지(도구에서 또는 AWS
  콘솔에서) 분명히 알 수 있습니다.
- **작업이 진행 중인 스택에 대해 무리한 삭제 요청을 보내지 않습니다.** CloudFormation 작업이 아직 진행
  중이면 삭제가 그 작업과 충돌해 불투명하게 실패할 수 있었습니다. 이제 진행 중인 작업이 있으면 명확한 "완료 후
  다시 시도" 안내로 멈추고(이미 삭제가 진행 중이면 그대로 완료를 기다림), 안정/실패/롤백 상태의 스택은
  종전처럼 정상적으로 삭제합니다.

## v0.1.32

### 수정 (Fixed)

- **NULL이 포함된 행에서 Validation 체크섬이 잘못 불일치로 나오던 문제 수정.** 행 단위 체크섬은
  NULL을 `'\0'`(NUL) 구분자로 이어 붙였는데, 이 바이트가 두 엔진에서 다르게 표현됩니다 — MySQL에서는 NUL
  한 글자지만, PostgreSQL(`standard_conforming_strings`, DSQL 기본값)에서는 두 글자 문자열 `0x5C30`으로
  나옵니다. 그래서 NULL이 하나라도 든 행은 소스와 타깃의 해시가 달라져, 실제로는 같은데도 차이로
  보고됐습니다. 구분자를 평범한 텍스트 `<NULL>`로 바꿔(PG 텍스트에서 허용되지 않는 NUL도 함께 회피) 같은
  데이터가 두 엔진에서 동일하게 해시되도록 했습니다.
- **binary 및 BIT 컬럼에서 Validation 체크섬이 일치하도록 수정.** MySQL은 `BINARY`/`VARBINARY`/`BLOB`
  (및 공간 타입)을 원시 바이트로 표현하는데 타깃은 16진수를 썼고, `BIT`은 원시 비트 vs 정수로 비교돼 —
  저장된 데이터가 같아도 무조건 엔진 간 불일치가 발생했습니다. 이제 binary 컬럼은 양쪽 모두 소문자
  16진수로 해시하고(MySQL `LOWER(HEX(…))`가 PG `encode(…, 'hex')`와 일치), `BIT(n)`은 정수 값으로
  비교합니다(`CAST(… AS UNSIGNED)` vs `::text`).
- **범위를 벗어난 MySQL `TIME` 값이 타깃 컬럼을 손상시키는 대신 명확히 실패하도록 수정.** MySQL `TIME`은
  `-838:59:59..838:59:59` 범위를 갖지만, DSQL `time` 컬럼은 `00:00:00..23:59:59.999999`만 담을 수
  있습니다. 이 범위를 벗어난 값은 `time`으로 표현할 방법이 없어, 조용히 interval(또는 time이 아닌 텍스트
  셀)로 바인딩되며 컬럼을 손상시켰습니다. 이제 Full Load가 해당 컬럼과 값을 명시한 명확한
  `ValueConversionError`를 발생시키고 해결 방법(Schema Conversion에서 타깃 타입을 `interval`/`text`로
  변경하거나 소스 값 범위를 제한)을 안내합니다 — 기존 `TINYINT(1)` 범위 초과 가드와 동일한 방식으로,
  데이터가 조용히 뭉개지는 일이 없습니다.

## v0.1.31

### 수정 (Fixed)

- **CDC-only 실행 중 Validation 접근 가능(더 이상 "Complete Data Migration first" 아님).** Data
  Migration 스텝은 오직 Full Load 완료로만 DONE에 도달해서, CDC-only 플랜 — 또는 Full Load를 로컬에서
  실행한 적 없는 재접속 세션 — 은 CDC가 실제로 타깃에 복제 중인데도 Validation이 영구 잠겼습니다. 이제
  CDC 스트리밍 중이면 Data Migration 스텝을 다운스트림 게이팅상 DONE으로 취급합니다(순수 함수
  `data_migration_step_after_cdc`; 승격만 하고 터미널 DONE/FAILED는 절대 다운그레이드 안 함).

### 알려진 이슈 (Known issues)

- **재접속한 CDC-only 세션에서 object browser가 여전히 "전부 선택"(잠김)으로 보일 수 있음.** CDC는
  실행 중이지만 이 세션에 Full Load watermark도, 로컬 확정 selection도 없으면(예: Connect부터 새로 시작 후
  재접속) 로컬 상태로 실제 스트리밍 테이블 집합을 알 수 없어, 잠긴 브라우저가 target-existing 기본값으로
  폴백합니다. 완전한 수정은 CDC 상태 discovery 중 배포된 커넥터의 실제 테이블 집합(`describe_connector`)을
  이벤트 루프 밖에서 읽어야 함 — 후속 작업으로 추적. (v0.1.30에서 watermark/selection을 아는 일반 케이스는 이미 수정.)

## v0.1.30

### 수정 (Fixed)

- **Data Migration object browser가 CDC 실행 중 "전부 선택"으로 보이던 문제 수정.** picker가 잠긴
  상태(CDC 스트리밍)에서 재접속하면 "타깃에 있는 전체" 기본값으로 폴백해 모든 테이블이 체크됐고 — 실제 CDC가
  복제 중인 대상을 잘못 표시(게다가 잠겨서 고칠 수도 없음). 이제 잠긴 브라우저는 target-existing 기본값이
  아니라 **실제 스트리밍 대상**(CDC 커넥터의 테이블 집합 = Full Load watermark / 확정 선택)을 반영합니다.
- **CDC 실행 중에는 Schema Conversion "Apply to target"을 차단.** 라이브 CDC 중 스키마 적용은 — 특히
  테이블을 DROP 후 재생성하는 REPLACE — sink가 쓰고 있는 테이블을 손상/절단시켜(Debezium은 DDL을 복제하지
  않음) 데이터 유실/파이프라인 파손 위험이 있습니다. bulk apply와 per-object 인라인 apply 모두 이제 경고와
  함께 중단하고 "CDC를 먼저 중지하라"고 안내합니다. (앱에서 주입된 CDC 상태 프로브로 가드; 없으면 apply는
  영향 없음.)

## v0.1.29

### 추가/변경 (Added / Changed)

- **Schema Conversion: Source/Target DDL 원클릭 복사.** 각 DDL 블록에 클립보드 복사 아이콘을
  추가했습니다 — Source/Target side-by-side diff(각 측 헤더 바)와 편집 불가한 view/trigger/routine
  미리보기("Source DDL" / "Target DDL" 라벨 옆). 복사 성공 시 positive 토스트로 확인하며, 브라우저
  클립보드를 쓸 수 없으면(예: 비HTTPS) "블록에서 선택 복사" 안내로 폴백합니다.

## v0.1.28

### 수정 (Fixed)

- **offset-seeder Lambda의 잔여 ENI로 `DELETE_FAILED`에 걸린 CDC teardown을 자동 복구.**
  offset-seeder는 VPC 안에서 실행돼야 하고(MSK Serverless 부트스트랩이 VPC-private이라 VPC 밖에서는 gapless
  seed 레코드를 produce할 수 없음), VPC Lambda는 AWS 관리형 hyperplane ENI를 남기며 AWS가 이를 비동기로만
  회수합니다(수 분~수십 분). 그 사이 커넥터 서브넷/보안그룹 삭제가 실패해 스택이 `DELETE_FAILED`에
  빠졌습니다 — 이전엔 CLI에서 ENI를 수동 삭제하고 delete-stack을 재실행해야 하는 dead-end였고(이번 세션에
  반복됨) 그동안 MSK/NAT는 계속 과금됐습니다. 이제 `run_cdc_delete`가 `DELETE_FAILED`를 감지해, 실패한
  서브넷/SG를 붙든 *detached(available)* ENI를 삭제하고 delete를 재발행(여전히 막힌 리소스는 retain)해
  teardown을 완료합니다. 아직 회수 중인 in-use ENI는 건드리지 않으며 전 과정 best-effort입니다.
  (offset-seeder ENI known-issue의 현실적 해결책 — Lambda를 VPC 밖으로 옮길 수 없으니, 도구가 teardown을
  스스로 치유하도록 함.)

## v0.1.27

### 수정 (Fixed)

- **CDC 배포가 `UPDATE_ROLLBACK_FAILED`에 빠진 cdc-stack을 자동 복구.** 커넥터
  `UpdateConnector`가 실패하면 커넥터가 RUNNING이 아닌 상태로 남고, CloudFormation의 롤백도 그 리소스에서
  다시 실패("only valid for RUNNING")해 스택이 `UPDATE_ROLLBACK_FAILED`에 고착됩니다 — 이 상태에서는 어떤
  업데이트도 제출할 수 없습니다(이전엔 CLI에서 수동 `continue-update-rollback` 필요). 이제 `discover_stack`이
  이 상태를 감지해 실패 리소스를 스킵하며 롤백을 이어가, 스택을 `UPDATE_ROLLBACK_COMPLETE`로 되돌려 다음
  Start/Retry가 진행됩니다. best-effort: 복구 호출 자체가 실패하면 기존의 "안정 상태 아님" 오류를 표시합니다.

## v0.1.26

### 수정 (Fixed)

- **CDC UI: "테이블 미선택" 가드를 화면에 표면화하고, retry가 Prerequisites로 튕기던 문제 수정.**
  v0.1.25 백엔드 가드에 이어, CDC 스텝이 이제 "테이블을 하나 이상 선택하세요" 안내를 명확히 보여주고(설정
  미리보기가 깨지거나 배포 몇 분 뒤 커넥터 생성에서 실패하는 대신), Start CDC도 job 제출 전에 같은 메시지로
  막습니다. 단, 조기 "인프라 프로비저닝" 배포는 빈 선택을 여전히 허용합니다(`allow_empty=True`) — 커넥터를
  아직 만들지 않으므로; `SinkTopics`는 Start CDC 때 채워집니다.
- **커넥터 배포 후 retry/재렌더 시 CDC 서브스텝이 Prerequisites로 접히던 문제 수정.** active 서브스텝
  resolver에 "cdc"를 영속화하는 곳이 없어, 재렌더(CDC retry, 재접속)마다 full_load/prerequisites로
  폴백해 사용자를 라이브 CDC 화면에서 밀어냈습니다. 플랜에 CDC가 포함되고 커넥터가 존재하면 이제 CDC
  서브스텝을 고정·영속화합니다.

## v0.1.25

### 수정 (Fixed)

- **테이블 미선택 시 CDC start가 깨진 sink를 배포하지 않고 조기 실패하도록 가드 추가.**
  `build_sink_config`가 테이블 목록이 비면 예외를 던집니다: Kafka Connect sink는 비어 있지 않은 topic
  목록이 필수라, 빈 선택은 `SinkTopics=""`를 만들고 MSK Connect가 배포 몇 분 뒤 `POST /connectors`에서
  불투명한 HTTP 400으로 커넥터를 거부했습니다(v0.1.24 참고). 이 가드는 그것을 느리고 비용 드는 배포 이전에
  "테이블을 하나 이상 선택하라"는 명확한 조기 오류로 바꿉니다. (source config는 그대로 — 빈
  `table.include.list`는 유효하며 "전체 테이블"을 뜻함.)

## v0.1.24

### 수정 (Fixed)

- **CDC 커넥터 배포: 커넥터가 실제로 RUNNING에 도달하도록 CdcDeployRole/태스크 롤 IAM을 완성.**
  MSK Connect 커넥터 생성은 여러 권한을 연쇄로 요구하는데, 하나씩 빠져 있어 그때마다 커넥터 CREATE가
  실패(또는 UI가 멈춤)했습니다. 라이브 cdc-stack에 대해 end-to-end로 검증 — Debezium source 커넥터가
  이제 RUNNING에 도달합니다. 추가한 권한:
  - **CdcDeployRole**에 `ec2:CreateNetworkInterface`/`DescribeNetworkInterfaces`/`DeleteNetworkInterface`
    — MSK Connect가 커넥터 ENI를 *호출자(배포 롤)* 자격으로 만듭니다(CloudTrail로 확인:
    `CreateNetworkInterface`가 `kafkaconnect.amazonaws.com`에 의해 호출되나 배포 롤로 authorize).
    커넥터의 ServiceExecutionRole도 MSK Connect service-linked role도 아님. (cdc-stack의
    `ConnectorExecutionRole`에 잘못 넣었던 ENI 권한은 제거 — service execution role엔 불필요.)
  - CdcDeployRole에 CloudWatch Logs *delivery* 액션(`logs:CreateLogDelivery`, `ListLogDeliveries`,
    `PutResourcePolicy` 등) — 커넥터가 CloudWatch 워커 로그 delivery를 켜는데, 이게 없으면 커넥터가
    `InvalidInput.WorkerLogsError`로 FAILED가 되고 워커 로그도 전혀 안 남았습니다.
  - CdcDeployRole에 `kafkaconnect:DescribeConnectorOperation`/`ListConnectorOperations`를 `connector/*`
    **와** `connector-operation/*` 두 ARN 모두로 부여 — UpdateConnector는 비동기이고 그 폴링이 두 ARN 중
    어느 쪽으로든 authorize되어, 둘 다 없으면 CDC 재시도가 롤백됐습니다.
  - **태스크 롤**에 `kafkaconnect:ListConnectors`/`DescribeConnector` — 앱이 커넥터 상태를 폴링해 CDC UI를
    구동(source→sink 전환)하는데, 이게 없으면 AccessDenied가 조용히 삼켜져 실제 RUNNING인 커넥터가
    "creating…"으로 무한 표시됐습니다.
- **DSQL sink 커넥터가 RUNNING 도달 — source→MSK→sink→DSQL 전체 파이프라인을 end-to-end 검증.**
  IAM/인프라가 완성된 뒤 sink가 `POST /connectors` HTTP 400으로 실패했는데, 근본 원인은 **빈 `SinkTopics`**
  파라미터였습니다(Kafka Connect sink는 `topics`/`topics.regex`가 필수라 빈 값은 등록 단계에서 거부).
  `SinkTopics`가 비었던 이유는 2-pass Start가 그 값을 채우지 못했기 때문(아래 UI 알려진 이슈 참고). 이를
  `<TopicPrefix>.<db>.<table>`로 채우니 sink 커넥터가 생성·RUNNING됩니다.

### 알려진 이슈 (Known issues)

- **UI: "Retry CDC"가 배포를 실행하지 않고 화면을 Prerequisites로 리셋**할 수 있고, source→sink 2-pass가
  긴 stack cleanup 이후 재개되지 않으며, 테이블 선택을 건너뛴 Start는 `SinkTopics`/`TableIncludeList`를 빈
  값으로 남깁니다(source는 허용 — 전체 테이블 캡처 — 하지만 sink는 그 뒤 `POST /connectors` HTTP 400 실패).
  후속 UX/가드레일 작업에서: 선택된 테이블이 없으면 CDC start를 막고, 빈 topics 상태를 커넥터 생성 시점이
  아니라 배포 전에 표면화해야 합니다.

## v0.1.23

### 추가/변경 (Added / Changed)

- **"CDC 시작 전" 안내를 더 친화적이고 적절한 타이밍으로 개선.** 이제 Start 버튼 자리에서 어떤 테이블이
  스트리밍될지 바로 보여줍니다(예: "Will stream 3 tables: …") — "선택을 확정하라"를 위로 스크롤하지 않고
  한눈에 확인할 수 있습니다. MSK 용량 주의는 새로 배포한 뒤 첫 시작(happy path)에서는 차분한 info 팁으로
  두고(겁주지 않음), 커넥터가 실제로 존재한 적이 있을 때(이전 start/stop 또는 복원된 실행)에만 warning으로
  승격합니다 — 그때가 커넥터 반복 생성/삭제가 실제로 MSK의 반환되지 않는 용량을 소모하기 시작하는 시점이기
  때문입니다. 문구도 "partition quota … exhaust … force a full teardown" 대신 쉬운 말("MSK의 한정된
  용량이 다시 반환되지 않음")로 바꿨습니다.

## v0.1.22

### 수정 (Fixed)

- **CDC 커넥터 배포가 "Access denied for operation 'AWS::KafkaConnect::Connector'"로 실패하던 문제 수정.**
  `kafkaconnect:CreateConnector`는 리소스 레벨 권한을 지원하지 않는데(생성 시점엔 커넥터 ARN이 없음)
  CdcDeployRole이 `connector/mysql-dsql-cdc-*` ARN으로 좁혀 놔서 DebeziumSourceConnector CREATE가
  거부됐습니다. 이제 (생성 시점 `TagResource`와 함께) `Resource: "*"`로 부여하며 — CreateCustomPlugin /
  CreateWorkerConfiguration과 동일 부류 — 나머지 커넥터 작업은 스코프를 유지합니다.
- **CDC 커넥터 배포가 "not authorized to perform ec2:CreateNetworkInterface"로 실패하던 문제 수정.**
  MSK Connect는 커넥터의 ServiceExecutionRole을 assume해 커넥터 서브넷에 ENI를 배치하는데, 그 롤
  (cdc-stack의 `ConnectorExecutionRole`)에 EC2 네트워크 인터페이스 권한이 없었습니다. MSK Connect의
  `EC2NetworkAccess` 세트(`ec2:CreateNetworkInterface`/`DescribeNetworkInterfaces`/`DeleteNetworkInterface`
  + attach/detach/permission, `Resource: "*"`)를 추가해 커넥터가 ENI를 만들고 정리할 수 있게 했습니다.
  (이 둘은 잠복 이슈였음 — 이전 CDC 실패는 커넥터 CREATE 단계 이전에 멈춰서, 커넥터가 실제로 생성된 적이
  없었기 때문.)

### 추가/변경 (Added / Changed)

- **Full-load-only 실행 완료 후 Full Load 단계가 CDC를 제안.** Full-load-only 마이그레이션은 CDC 단계가
  없어("Continue to CDC" 버튼 없음), 완료 시 실시간 복제 추가 방법을 info 노티스로 안내합니다 — migration
  type을 "CDC only"로 바꾸면 이 Full Load의 watermark부터 이미 적재된 타깃으로 스트리밍(재스냅샷 없음),
  CDC 인프라가 없으면 먼저 배포가 필요하다는 점도 함께.

## v0.1.21

### 추가/변경 (Added / Changed)

- **Migration Plan이 3택 migration-type 타일 대신 "CDC 포함?" 단일 질문으로 변경.** 이 단계의 유일한
  실질 효과는 CDC 스트리밍 인프라(MSK, ~15~20분)를 미리 프로비저닝하느냐이므로, 과한 3택 대신 그것만
  (Yes/No) 묻습니다 — 타입은 Data Migration에서 자유롭게 바꿀 수 있고 Full Load는 항상 실행됩니다.
  No → `FULL_LOAD_ONLY`, Yes → `FULL_LOAD_AND_CDC`이며, Full Load + CDC vs CDC-only 세부 선택은 Data
  Migration 단계에 남습니다(Yes 재선택이 CDC-only 선택을 덮어쓰지 않음). 내부 `migration_type` enum,
  서브스텝, prerequisite, 세션 스냅샷은 무변경입니다.
- **Migration Plan 단계에서는 "Migration type:" 배너를 숨김**(이후 단계에서는 연속성을 위해 계속 표시).
  플랜 단계에서는 바로 아래 "CDC 포함?" 컨트롤이 진실의 원천이라, 2값 결정 위에 3값 배너
  ("Full load + CDC")가 겹쳐 보이는 것이 중복이며 혼란스러웠습니다.

## v0.1.20

### 수정 (Fixed)

- **IPv4-only Fargate 태스크에서 Aurora DSQL 연결이 타임아웃되던 문제 수정.** DSQL 클러스터
  엔드포인트는 dual-stack이라 DNS가 A와 AAAA 레코드를 모두 반환하는데, IPv4-only 서브넷/ENI(IPv6 CIDR
  없음, IPv6 SG egress 없음)의 Fargate 태스크는 IPv6 주소로 가는 경로가 없습니다. glibc가 AAAA를 먼저
  돌려주면 드라이버(psycopg/libpq)가 도달 불가한 IPv6에 `connect_timeout`까지 묶여, IPv4:5432는
  열려 있는데도 UI에는 "Connection failed: connection timeout expired"로 나타났습니다. 이제 컨테이너
  이미지가 모든 아웃바운드 이름 해석에서 IPv4를 우선하도록 하여(`/etc/gai.conf`:
  `precedence ::ffff:0:0/96 100`) `getaddrinfo`가 도달 가능한 IPv4 주소를 먼저 반환해 연결이 성공합니다.
  진짜 dual-stack 태스크에서도 무해합니다(IPv4를 먼저 시도할 뿐).
- **teardown 이후 CDC 소스 시크릿 재프로비저닝이 AccessDenied로 실패하던 문제 수정.** 태스크 롤의
  `provision-cdc-source-secret` 정책에 `secretsmanager:RestoreSecret`이 빠져 있었는데, upsert는 이전
  teardown이 삭제 예약(recovery window)한 동일 이름 시크릿을 먼저 복구한 뒤 새 값을 씁니다. 이제 삭제 이후
  CDC 소스 시크릿 재생성이 성공하며, 액션은 `mysql-dsql-migrator/cdc/*` prefix로만 스코프됩니다.

### 추가/변경 (Added / Changed)

- **배포 가이드 + 스택 세부 정보 폼 정리.** "Specify stack details"가 필수 필드 표와 self-signed 인증서
  1줄 명령으로 시작하도록 개선; 데스크톱 브라우저 접속 조합(`AlbScheme=internet-facing` + 퍼블릭
  `AlbSubnetIds` + `AllowedIngressCidr=<내IP>/32`)을 명시; `HttpsEgressCidr`는 "`0.0.0.0/0` 기본값
  유지"로 문서화(PrivateLink일 때만 좁힘). `ServiceSubnetIds`는 VPC에 프라이빗/NAT 서브넷이 없으면
  ALB 서브넷 재사용 + `AssignPublicIp=ENABLED`가 가능하다고 안내.

## v0.1.19

### 수정 (Fixed)

- **완료된 Validation이 "in progress"로 표시되고 새로고침 시 "not started"가 되던 문제 수정.**
  IN_PROGRESS→DONE 전이는 Validation 화면에서만 도는 폴 타이머가 담당해서, 실행 중 다른 화면(예: Data
  Migration)으로 이동하면 잡이 끝나도 IN_PROGRESS에 고착되고, orphan 상태 reconcile이 완료 리포트를
  "not started"로 버렸습니다. 이제 **실행이 실제로 끝났고(리포트 존재) 라이브 잡이 없으면 DONE으로
  reconcile**하여 리포트를 표시합니다.

### 추가/변경 (Added / Changed)

- **CDC 라이프사이클 + 커넥터 상태전이 activity 로깅.** 컨트롤플레인 액션(deploy/start/stop/delete CDC
  infrastructure)과 커넥터 RUNNING/FAILED 전이를 **이산 마일스톤**으로 activity log에 기록(중복 제거;
  연속 lag/throughput는 로그가 아니라 라이브 패널에 유지).
- **Cut over: "Steps to cut over" 1~6 런북 폰트 확대**(중요한 가이드가 너무 작았음) — cut-over 런북에만 적용.
- **배포 가이드: 완전 teardown 순서.** Teardown 섹션에 전체 해체 순서를 추가 — 비용 큰 **cdc-stack 먼저**
  제거("Start over → Delete all CDC infrastructure" 또는 수동 `delete-stack`), 이어서 app-stack,
  build-stack, 그리고 `mysql-dsql-*` 스택/Route 53/빌드 버킷 잔여 확인 — 리소스·비용이 남지 않도록.

## v0.1.18

### 수정 (Fixed)

- **Full Load 재실행이 CDC 시작 전이라면 "Full load + CDC" 패턴이어도 확인한 테이블을 DROP+재생성합니다.**
  기존엔 패턴이 Full load+CDC이기만 하면 DROP+재생성을 비활성화해서, **CDC 시작 전 "Re-run all tables"가
  깨끗이 재적재하지 않고 기존 행을 남긴 채 병합**(이전 행이 "already there"로 잔존)됐습니다. 이제 억제 조건을
  **CDC가 실제 스트리밍 중인지**로 변경했습니다: CDC 시작 전 재실행은 확인한 테이블을 DROP+재생성(깨끗이
  재적재)하고, **실제 스트리밍 중일 때만** 안전하게 기존 행은 건너뛰는 `SKIP_EXISTING`(DROP 없음)으로 적재해 라이브 싱크와의
  충돌을 막습니다. 확인창의 "will be DROPPED" 경고도 **실제로 DROP될 때(CDC 미시작)에만** 표시됩니다.
  (DROP 없이 재적재해도 중복은 생기지 않습니다 — `INSERT ... ON CONFLICT (PK) DO NOTHING` — 다만 소스에서
  삭제된 행이 잔존할 수 있어, 깨끗한 재적재가 그 모호함을 없앱니다.)

## v0.1.17

### 수정 (Fixed)

- **"Start / Re-run Full Load" 확인 다이얼로그가 몇 초 뒤 사라지던 문제 수정.** 다이얼로그가
  주기적으로 재렌더되는 콘텐츠 안에서 생성되고 일회성 플래그로 열려, 약 1.5초 진행 폴링 재렌더가
  뜨자마자 닫아버렸습니다. 이제 **클라이언트 최상위 컨텍스트에서 on-demand로 생성·오픈**하여,
  Confirm/Cancel 할 때까지 유지됩니다.

## v0.1.16

### 수정 (Fixed)

- **Full Load 재실행이 커스터마이즈한 타깃 스키마를 더 이상 되돌리지 않습니다.** 객체별
  **편집한 타깃 DDL**(예: `TINYINT(1)` → `smallint` 리매핑)을 durable 세션 스냅샷에 영속화하고
  재접속/재시작 시 복원합니다. 이전엔 편집이 메모리에만 있어, 재시작 후 "Re-run all tables"가
  기본(결정적) 변환으로 테이블을 재생성(예: `smallint`을 다시 `boolean`으로)해 범위를 벗어난 값이
  다시 적재 실패했습니다. 이제 재실행의 DROP+재생성이 커스터마이즈한 DDL을 사용합니다.

> 참고: 복원은 세션 ID로 매칭되므로, 재시작에도 세션(과 편집)이 유지되려면
> `DSQL_MIGRATOR_STORAGE_SECRET`을 설정하세요. 컨테이너 재배포는 새 임시 스토리지를 쓰므로,
> 재배포 후에는 편집을 다시 적용하세요.

## v0.1.15

### 수정 (Fixed)

- **Schema Conversion: "Apply to target"가 이제 REPLACE 확인 다이얼로그를 확실히 표시합니다.**
  다이얼로그가 객체별 에디터의 (중첩) 슬롯 안에서 생성돼 페이지 오버레이로 안 뜨는 경우가 많아
  버튼이 무반응처럼 보였습니다. 이제 **클라이언트 최상위 컨텍스트**에서 생성되어 항상 표시됩니다.
- **Schema Conversion: 느린 apply가 "parent slot deleted"로 더 이상 크래시하지 않습니다.**
  await 이후 UI 피드백(notify/refresh)이 원래 client 컨텍스트로 재진입하고 best-effort로 동작합니다.
- **우측 상단 UI 버전이 실제 릴리스 버전을 표시합니다.** `__version__`을 하드코딩 대신 설치된 패키지
  메타데이터에서 읽어, 빌드된 이미지가 항상 실제 버전을 보여줍니다.

### 추가/변경 (Added / Changed)

- **Schema Conversion·Data Migration: Select all / Unselect all** — 두 object 브라우저에서
  일괄 선택/해제.
- **Schema Conversion: "Generate DDL for selected"가 생성 후 잠기고**, "Reset all" 후 다시
  활성화됩니다(같은 범위를 두 번 눌러 조용히 재실행되는 혼란 제거).
- **Data Migration: 사전 선택 캡션 명확화** — 몇 개가 왜(타깃에 이미 존재) 미리 선택됐는지 표시 +
  Select all/Unselect all.
- **격리(quarantine) 행을 "실패"가 아니라 재프레이밍** — 적재 가능분은 다 적재했고 DSQL 하드
  리밋(예: 값당 ~1 MiB 초과)으로 한 행을 영구 드롭한 테이블은 **"Done — quarantined"**(앰버)로,
  재시도 가능한 실제 실패(레드)와 분리 표시.
- **테이블별 Reload** — 한 테이블만(DONE이어도) Full Load 재실행. 예: 초과 소스 값을 고친 뒤
  이전에 격리된 행을 적재. 나머지 테이블은 그대로 유지.
- **격리 행 인지 후 CDC 진행(오버라이드)** — Full Load가 **영구 격리 행 때문에만** incomplete일 때,
  갭을 인지하고 재실행 없이 CDC를 진행할 수 있습니다(갭은 Validation에 계속 표시). 재시도 가능한
  실제 실패는 여전히 차단됩니다(오버라이드가 복구 가능한 실패를 가리지 않음).

## v0.1.14

### 수정 (Fixed)

- **Schema Conversion: 편집이 이제 REPLACE로 확실히 적용됩니다(이전엔 여전히 SKIP되기도 함).**
  v0.1.13은 자동 REPLACE를 UI 측 존재 검사에 의존했는데, 그 값이 오래됐거나 없으면 편집한 객체가
  여전히 "SKIPPED — already existed; left unchanged"로 처리됐습니다. 이제 편집한 객체 Apply는
  **항상 REPLACE 확인 경로**로 가며(REPLACE의 `DROP ... IF EXISTS`가 아직 없는 객체도 안전 처리),
  확인하면 편집이 적용됩니다.
- **Schema Conversion: Apply 시 열려 있던 Generated DDL 패널이 더 이상 접히지 않습니다.** apply 후
  재렌더가 객체별 펼침/접힘 상태를 보존합니다.

### 참고 (Notes)

- UI 수정 — `:0.1.14` 이미지에 포함.

## v0.1.13

### 변경 (Changed)

- **Schema Conversion: 편집한 기존 객체를 Apply하면 이제 조용히 SKIP하지 않고 REPLACE(확인 후)로
  적용됩니다.** 이전엔 변환 DDL을 편집(예: 컬럼 타입 리매핑)하고 기본 SKIP 모드로 "Apply to target"을
  눌러도, 타깃에 이미 있는 객체는 건드리지 않아 **편집이 조용히 반영되지 않았고**, 피드백도 짧은 SKIPPED
  토스트뿐이라 "반응이 없다"고 느껴졌습니다. 이제 per-object Apply가 **기존 객체에 대한 편집을 감지하면
  REPLACE 확인 다이얼로그**("DROP 후 재생성 …")로 보내, 확인하면 변경이 실제로 적용됩니다. 편집하지 않은
  기존 객체는 여전히 SKIP(다시 적용해도 그대로), 아직 없는 편집 객체는 정상 생성됩니다.

### 참고 (Notes)

- UI/동작 변경 — `:0.1.13` 이미지에 포함.

## v0.1.12

### 변경 (Changed)

- **DSQL 미지원 소스 컬럼을 차단/NULL 대신 `bytea`로 보존 — Full Load와 CDC 양쪽에서.** MySQL
  spatial 컬럼(geometry/point/…)이 있는 테이블이 이전엔 Schema Conversion에서 통째로 실패
  (UNSUPPORTED 읽기전용 주석)했습니다. 이제:
  - **Schema Conversion**: spatial 컬럼을 `bytea`로 매핑해 실제 편집 가능한 `CREATE TABLE` 생성
    (MANUAL + "원본 바이트(WKB)로 보존" 경고). 원하면 `text`(WKT)/드롭/`bytea` 유지로 편집 가능.
  - **Full Load**: `ST_AsBinary(col)` → WKB 바이트 → `bytea`.
  - **CDC**: 커스텀 DSQL 싱크가 Debezium geometry 로지컬 타입
    (`io.debezium.data.geometry.Geometry`/`Geography`/`Point`)의 WKB 바이트를 추출 → `bytea`.
    **Full Load와 동일한 바이트**(SRID는 양쪽 모두 드롭, plain WKB) → FL/CDC 일치. 예상치 못한
    형태는 그대로 바인딩되어 DLQ로 시끄럽게 실패 — **조용한 NULL 없음.**
  - 공유 write contract(`converter.DSQL_WRITE_CONTRACT_CASES`)에 geometry → `bytea`를 기록해
    Full Load(Python)와 CDC(Java) 쓰기 경로가 어긋나지 않게 함.

### 참고 (Notes)

- CDC geometry 처리가 라이브 파이프라인에 반영되려면 DSQL 싱크 커넥터 플러그인 재빌드/재게시가
  필요하며, 다음 이미지+플러그인 빌드에 포함됩니다.

## v0.1.11

### 변경 (Changed)

- **Full Load 값 변환이 적용된 타깃 스키마를 따릅니다.** 이전엔 값 변환기가 각 컬럼의 타깃 타입을
  *소스* MySQL 타입에서 재유도해, Schema Conversion에서 리매핑한 컬럼(예: `TINYINT(1)` ->
  `boolean` 대신 `smallint`)을 무시하고 0/1이 아닌 값이 테이블 전체를 실패시켰습니다. 이제 Full
  Load는 *적용된* 타깃 타입(변환/편집된 DDL에서 parse)에 맞춰 값을 변환하므로, smallint/integer로
  리매핑한 컬럼은 0/1이 아닌 값도 정수로 적재됩니다(진짜 boolean 컬럼은 영향 없음).
- **fresh/replace 재적재가 custom 리매핑 스키마를 보존합니다.** fresh-load 재생성이 deterministic
  재유도가 아니라 적용된(편집된) DDL로 DROP+재생성하므로, full re-load 시 사용자의 리매핑이 덮이지
  않습니다.

### 수정 (Fixed)

- boolean 값 변환 충돌 메시지가 이제 "Schema Conversion에서 해당 컬럼 타깃 타입을 smallint/integer로
  리매핑(이제 실제로 적용됨) 후 재시도"로 안내합니다(소스 변경만 제안하던 것에서 개선).

### 참고 (Notes)

- 아직 새 컨테이너 이미지를 발행하지 않았습니다(v0.1.10과 함께 배치). 로컬은 UI 재시작으로 반영,
  ECS는 다음 이미지 빌드에 포함됩니다.

## v0.1.10

### 수정 (Fixed)

- **Schema Conversion 미리보기: 자동 변환 불가 객체를 "Unsupported"로 라벨링하고 "Apply to target"
  버튼을 제거.** 특정 플레이스홀더(예: MySQL spatial 타입)를 쓰는 테이블이 이전엔 단순 "N warning"으로만
  표시되고, 편집 가능하며, Apply 버튼까지 제공됐습니다(눌러도 no-op/SKIP). 이제 미리보기는 (1) 객체 헤더에
  변환 심각도("Unsupported" / "Review needed")를 표기하고, (2) generic 미변환 주석뿐 아니라 **CREATE가
  아닌 모든 플레이스홀더**를 미변환으로 취급합니다 — 읽기 전용으로 재설계 사유와 AI 제안 옵션만 보이고 apply
  대상이 되지 않습니다. apply 경로에서 이미 SKIP 처리하는 v0.1.9를 보완합니다.

## v0.1.9

### 수정 (Fixed)

- **Schema Conversion: 자동 변환 불가 테이블이 FAILED가 아니라 SKIPPED로 표시.** 컨버터가 자동
  변환할 수 없는 테이블(예: MySQL spatial/geometry 컬럼 — Aurora DSQL에 대응 타입 없음)은
  `target_ddl`이 `CREATE`가 아닌 **주석 플레이스홀더**여서, apply 시 모호한
  `SchemaApplyError: target DDL must be a CREATE ...`가 발생했습니다. 이제 해당 테이블은 applier로
  보내지 않고 **SKIPPED + 재설계 사유**(평가 결과와 동일)로 보고되며, 함께 선택한 나머지 테이블은
  정상 적용됩니다.

## v0.1.8

### 수정 (Fixed)

- **CDC offset-seeder(무손실 Full Load -> CDC 핸드오프) 배포 가능.** Full Load watermark로 CDC를
  배포하면(`SeedOffset`) cdc-stack이 in-VPC offset-seeder Lambda와 그 IAM 역할을 만들고
  커스텀 리소스가 이를 호출합니다. 앱이 assume하는 `CdcDeployRole`에 권한이 없어
  `AccessDenied`로 실패·롤백되던 문제. `CdcDeployRole`에 추가:
  - `function:mysql-dsql-cdc-*`에 대한 `lambda:*` 라이프사이클
    (`CreateFunction`/`DeleteFunction`/`InvokeFunction` 등);
  - IAM 역할 관리 스코프를 `*-ConnectorExecutionRole-*` → `role/mysql-dsql-cdc-*`로 확장해
    자동 명명되는 offset-seeder 역할까지 포함;
  - `lambda.amazonaws.com`으로의 `iam:PassRole`(MSK Connect에 추가).
- **CDC 인프라: MSK Serverless 클러스터 생성.** MSK Serverless 생성은 caller 자격으로 VPC를
  검증하므로 assume된 `CdcDeployRole`에 `ec2:DescribeVpcAttribute`(및
  `ec2:DescribeAvailabilityZones`)도 필요합니다. 없으면 `DescribeVpcAttribute 권한 없음`으로
  실패·롤백됩니다.
- **CDC 인프라: 커넥터 역할 생성 + 롤백 정리.** `logs:DescribeLogGroups`(CFN이 `!GetAtt`로
  LogGroup `Arn`을 해석할 때 호출)는 리소스 레벨 스코프를 지원하지 않아, 특정 로그 그룹에
  고정하지 않고 계정/리전 로그 그룹 범위의 별도 문장으로 부여; MSK Serverless 클러스터 삭제는
  `kafka:DeleteCluster`가 필요(`DeleteClusterV2`는 없는 액션) — 없으면 롤백/teardown이 클러스터를
  고아로 남깁니다.
- **죽은 Glue Schema Registry 권한 제거**: 파이프라인은 (v0.1.5부터) 내장 JSON 컨버터를 쓰고 Glue
  레지스트리를 만들지 않으므로 `glue:*` 권한은 미사용이었습니다.

### 참고 (Notes)

- 배포 템플릿(app-stack IAM)만 변경 — **컨테이너 이미지 변경 없음**. 게시된 `:0.1.7` 이미지가
  그대로 기본값입니다.

## v0.1.7

### 수정 (Fixed)

- **CDC 인프라(cdc-stack) 배포 성공.** 앱이 assume하는 `CdcDeployRole`의 IAM 권한 누락과
  템플릿 버그로 cdc-stack 배포가 실패·롤백되던 문제. 수정:
  - `CdcDeployRole` IAM: 오버사이즈 템플릿을 플러그인 버킷에 stage(`s3:PutObject`/`GetObject`);
    MSK Connect 플러그인/워커설정 태그 권한(`kafkaconnect:TagResource`/`ListTagsForResource`/
    `UntagResource`)과 리소스 레벨 미지원 create 액션을 위한 `Resource: "*"`; VPC 엔드포인트
    권한(`ec2:CreateVpcEndpoint` 등).
  - `cdc-stack.yaml`: 잘못된 `!GetAtt ConnectorS3Endpoint.PrefixListId` 제거
    (`AWS::EC2::VPCEndpoint`엔 없는 속성), 보안그룹 규칙 설명을 EC2 제약(256자 미만/제한 문자셋)에
    맞게 단축.

### 변경 (Changed)

- 기본 `ContainerImageUri` -> 게시된 `:0.1.7` 이미지.

> 참고: CDC **인프라** 경로는 end-to-end 검증 완료. 커넥터 시작("Start CDC")과 offset-seeder
> (watermark/무손실 핸드오프) 경로는 별도로 보강 중.

## v0.1.6

### 수정 (Fixed)

- **공개 이미지에서 CDC 인프라 배포가 동작.** "Deploy CDC infrastructure"가 런타임에 읽는
  cdc-stack CloudFormation 템플릿(`deploy/cdc-stack/cdc-stack.yaml`)이 컨테이너 이미지에
  포함되지 않아(Dockerfile 미복사 + `.dockerignore`가 `deploy/` 제외) 깨끗한 이미지에서
  "Could not read the cdc-stack template"로 실패하던 문제. 이제 템플릿을 이미지에 포함.

### 변경 (Changed)

- 기본 `ContainerImageUri`를 게시된 `:0.1.6` 이미지로 갱신(새로 배포해도 CDC 템플릿 수정 포함).

## v0.1.5

### 변경 (Changed)

- **CDC 배포 비용 추정을 월(month)이 아닌 시간(hour) 단위로 표시** — 이 도구는 cut-over 기간
  동안만 CDC를 띄우는 특성에 맞춤. 그리고 파이프라인이 사용하지 않는 **Glue를 비용 항목에서 제거**.

## v0.1.4

### 수정 (Fixed)

- **Schema Conversion이 미지원 spatial 타입에서 더 이상 전체가 멈추지 않음.** MySQL
  spatial 타입(`POINT`, `LINESTRING`, `POLYGON` 등)을 쓰는 테이블이 `sqlglot`
  `ParseError`를 일으켜 Schema Conversion 스텝 전체가 렌더되지 않던 문제. 이제 테이블
  단위로 실패를 격리해, 해당 테이블만 사유(문제 컬럼명 포함)와 함께 `UNSUPPORTED`로
  분류하고 나머지 테이블은 정상 변환합니다.
- **Migration plan의 "Deploy CDC infrastructure" 버튼 동작.** async 확인
  다이얼로그/배포 핸들러를 `await` 없이 호출해(코루틴 미실행) 클릭이 조용히 무시되던
  문제. 이제 await 처리되어 확인 다이얼로그가 열리고 배포가 시작됩니다.

### 변경 (Changed)

- **app-stack 네트워크 가드레일.** `AllowedIngressCidr` 안내를 명확화(공개 ALB →
  본인 공인 IP `x.x.x.x/32`)하고, 태스크가 소스 DB로 나갈 egress 경로를 항상 갖도록
  `SourceDbSecurityGroupId` / `SourceDbCidr` 중 최소 하나를 요구하는
  `SourceReachabilityRequired` 규칙을 추가(배포 후 "소스 연결 불가"가 조용히 생기는 것 방지).
- **AI 보조 모델 선택.** `BedrockModelId`를 Anthropic 큐레이션 드롭다운으로 만들고,
  선택한 모델로부터 태스크 역할의 `bedrock:InvokeModel` 스코프를 자동 도출합니다.
  `BedrockModelArns`는 선택적 override가 됩니다.
- **`CertificateArn` 테스트 경로 문서화.** 배포 가이드(EN/KO) 정리: optional 섹션 명확화,
  공인 IP / 테스트 인증서 사전 준비를 앞쪽에 노출.

## v0.1.3

- 이전 게시 베이스라인(ECR Public 이미지 `:0.1.3`).
