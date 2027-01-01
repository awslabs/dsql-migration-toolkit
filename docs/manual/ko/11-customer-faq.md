# 11. 고객 FAQ

[사용자 매뉴얼](README.md) › 11. 고객 FAQ

_언어: [English](../en/11-customer-faq.md) | **한국어** | [日本語](../ja/11-customer-faq.md)_

고객이 가장 많이 묻는 질문에 짧게 답합니다. 자세한 내용은 답변마다 연결된 장에 있습니다. 아직 시작하지
않았다면 [0장 — 시작하기 전에](00-before-you-begin.md)를 먼저 읽으세요.

**이 페이지의 내용**

- [A. 시작하기 & 일반](#a-시작하기--일반)
- [B. Full Load (벌크 복사)](#b-full-load-벌크-복사)
- [C. CDC (스트리밍 복제)](#c-cdc-스트리밍-복제)
- [D. 스키마 & 타입 변환](#d-스키마--타입-변환)
- [E. 검증 & 정확성](#e-검증--정확성)
- [F. Cut over, 롤백 & 운영](#f-cut-over-롤백--운영)
- [G. 다음으로](#g-다음으로)

## A. 시작하기 & 일반

**Q1. 이 도구는 무엇을 어느 방향으로 마이그레이션하나요?**

Amazon RDS와 Aurora 데이터베이스를 Amazon Aurora DSQL로 마이그레이션합니다. 반대 방향은 지원하지 않습니다.

| 소스 | 처음부터 끝까지 테스트한 버전 |
|---|---|
| RDS for MySQL, Aurora MySQL | 5.7, 8.0, 8.4 |
| RDS for PostgreSQL, Aurora PostgreSQL | 13–18 |

도구는 소스의 데이터를 절대 바꾸지 않습니다. **Full load only** 마이그레이션은 소스에 아무것도 쓰지
않습니다. 진행 중인 변경까지 복사하는 **CDC**(변경 데이터 캡처)를 쓰면 다음 작업을 합니다.

- **MySQL:** Full load + CDC 실행이 `FLUSH BINARY LOGS`를 한 번 실행합니다. 소스가 `gtid_mode=ON`이면
  실행하지 않습니다. 이 명령에는 소스 사용자의 `RELOAD` 권한이 필요합니다.
- **PostgreSQL:** CDC가 복제 슬롯과 publication을 만듭니다. CDC 인프라를 삭제하면 도구가 이 둘도
  제거합니다. Aurora DSQL에 맞춰 테이블의 키를 바꿨다면, 그 소스 테이블에 `REPLICA IDENTITY FULL`도
  설정합니다.

정확한 목록은 [§1.1](01-setup.md#11-사전-요구사항)에 있습니다.

**Q2. Aurora DSQL을 내 소스 엔진(Aurora MySQL / PostgreSQL) 대신 그대로 쓸 수 있나요?**

아니요. 스키마를 바꿔야 하고, 애플리케이션도 일부 바꿔야 합니다. 주요 차이는 다음과 같습니다.

- PostgreSQL 와이어 프로토콜을 씁니다. MySQL 애플리케이션이라면 PostgreSQL 드라이버와 SQL 방언으로
  바꿔야 합니다.
- 비밀번호가 아니라 수명이 짧은 IAM 토큰으로 로그인합니다.
- 낙관적 동시성 제어를 씁니다. 두 트랜잭션이 충돌하면 하나가 SQLSTATE `40001`로 실패합니다. 그
  트랜잭션은 애플리케이션이 다시 실행해야 합니다.
- 트랜잭션 하나가 바꿀 수 있는 행은 최대 3,000개이고, 값 하나의 크기는 최대 1 MiB입니다.
- 이벤트 스케줄러가 없습니다.

외래 키, 트리거, PL/pgSQL 루틴은 지원합니다([Q20](#d-스키마--타입-변환)). 스키마에서 무엇을 바꿔야
하는지는 **Evaluation** 단계가 알려 줍니다.
[§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)을 참고하세요.

**Q3. 로컬 실행, ECS Fargate 배포, 단일 EC2 호스트 중 무엇을 골라야 하나요?**

평가할 때는 로컬에서 실행하고, 실제 마이그레이션은 ECS Fargate에서 하세요. 웹 UI는 세 방식 모두
같습니다.

| 방식 | 알맞은 경우 | 여는 방법 |
|---|---|---|
| **로컬 실행** | 평가 또는 소규모 마이그레이션 | `http://127.0.0.1:8080` |
| **ECS Fargate** | 실제 마이그레이션, 또는 팀이 도구를 함께 쓸 때 | Application Load Balancer. Amazon Cognito 로그인을 추가할 수 있습니다. |
| **단일 EC2 호스트** | ECS Fargate가 맞지 않는 네트워크나 계정 | Session Manager 포트포워드 |

단일 EC2 호스트는 다음 두 경우에 유용합니다.

- VPC로 연결되는 VPN도, 도메인 이름도 없는 경우
- 계정에서 컨테이너를 쓸 수 없는 경우

각 방식의 설정 방법은 [1장](01-setup.md)과 [배포 가이드](../../../deploy/DEPLOYMENT.ko.md)에 있습니다.

**Q4. 소스와 타깃은 같은 AWS 리전이어야 하나요?**

네. 소스, Aurora DSQL 클러스터, 그리고 CDC를 쓴다면 CDC 파이프라인까지 모두 같은 리전에 있어야 합니다.
리전 간 마이그레이션은 지원하지 않습니다.

**Q5. 두 가지 데이터 경로는 무엇이고, 저는 어느 것이 필요한가요?**

애플리케이션이 쓰기를 얼마나 오래 멈출 수 있는지로 고르세요.

| 상황 | 선택 |
|---|---|
| 데이터를 적재하고 검증하는 동안 쓰기를 멈출 수 있음 | **Full load only** |
| 쓰기를 잠깐만 멈출 수 있음 | **Full load + CDC** |

- **Full load only**는 테이블을 한 번 복사합니다. 비용이 드는 스트리밍 인프라가 없습니다.
- **Full load + CDC**는 테이블을 복사한 뒤, 소스가 계속 서비스되는 동안 Aurora DSQL을 최신 상태로
  유지합니다. Amazon MSK와 MSK Connect가 추가되며, 배포되어 있는 동안 비용이 듭니다.

예를 들어 적재와 검증에 6시간이 걸린다면, **Full load only**에서는 6시간 이상 쓰기를 멈춰야 합니다.
[0장](00-before-you-begin.md#마이그레이션-유형-선택하기)을 참고하세요.

**Q6. 도구가 애플리케이션 전환까지 해 주나요?**

아니요. *Cut over*는 애플리케이션을 소스에서 Aurora DSQL로 전환하는 일입니다. 언제 할지는 직접 정하고,
애플리케이션의 연결 정보도 직접 바꿉니다. **Cut over** 단계가 할 일을 순서대로 보여 줍니다.
[10장](10-cut-over.md)을 참고하세요.

## B. Full Load (벌크 복사)

**Q7. Full Load는 어떻게 동작하고, 아주 큰 테이블에도 안전한가요?**

Full Load는 각 테이블을 기본 키 순서로 한 페이지씩 읽고, 읽는 대로 씁니다. 테이블 전체를 메모리에 올리지
않으므로, 테이블이 커도 메모리 사용량은 늘지 않습니다. [3장](03-full-load.md)을 참고하세요.

**Q8. Full Load를 여러 번 실행해도 안전한가요? 중간에 멈추면 어떻게 되나요?**

네, 안전합니다. 같은 행을 다시 적재해도 중복이 생기지 않습니다. 적재를 중지했거나, 앱이 비정상
종료되었거나, 태스크가 교체되었다면 **Retry unfinished tables**를 선택하세요.

- 적재가 끝난 테이블은 그대로 둡니다.
- 끝나지 않은 테이블은 아무리 커도 처음부터 다시 읽습니다. 이미 쓴 행은 건너뜁니다.
- **Drop & reload**를 쓰면 끝나지 않은 테이블을 먼저 다시 만듭니다.

테이블 하나가 실패해도 나머지 테이블은 계속 적재됩니다. [§3.7](03-full-load.md#37-재개-가능성)을
참고하세요.

**Q8a. 적재 중에 소스 Aurora 클러스터가 페일오버되면 어떻게 되나요?**

대개는 할 일이 없습니다. 도구가 영향받은 테이블을 스스로 다시 읽고, 이미 쓴 행은 건너뜁니다. 처음 시도를
포함해 최대 3번 시도합니다. 첫 대기 시간은 15초이고, 그다음부터는 더 길어집니다.

다음 두 경우에는 직접 조치해야 합니다.

- **Full load only이고, 적재 중에 소스에 쓰기가 있었던 경우.** 두 번의 읽기 사이에 바뀐 행이 최신 값이
  아닐 수 있습니다. **Drop & reload**로 다시 적재하세요. Full load + CDC에서는 CDC가 그 행을
  바로잡습니다.
- **MySQL에서 Full load + CDC를 실행하고, *Reader shards per large table*을 2 이상으로 설정한 경우.**
  여러 부분으로 나누어 읽던 테이블은 다시 읽지 않고 실패합니다. **Retry unfinished tables**를
  선택하세요. [§3.8](03-full-load.md#38-병렬-적재)을 참고하세요.

연결이 끊긴 경우에만 이렇게 재시도합니다. 데이터나 스키마 오류가 나면 테이블이 바로 실패합니다.

시도 횟수는 `DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS`로 바꿉니다. 1로 설정하면 재시도하지 않습니다.

**Q9. Full Load를 하려면 소스에 바이너리 로깅이 필요한가요?**

아니요. 소스를 읽을 수 있는 사용자만 있으면 됩니다. 바이너리 로깅, 논리 복제, 복제 사용자는 CDC에만
필요합니다(Q12).

**Q10. Full Load 처리량을 튜닝할 수 있나요?**

네. 하지만 먼저 기본값으로 시작하세요. 큰 데이터를 적재한다면 *Tables in parallel*부터 바꾸세요.

- *Tables in parallel*(`DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM`, 기본 4): 태스크의 vCPU 수(최대
  16)로 설정하세요. 바쁜 소스를 보호하려면 낮추세요.
- *Rows per batch*(`…_BATCH_ROWS`, 기본 2000): 바꿀 일이 거의 없습니다. 최댓값은 Aurora DSQL의 트랜잭션당
  한도인 3000입니다.
- *Batches per table*(`…_BATCH_PARALLELISM`, 기본 8): 바꿀 일이 거의 없습니다. 테이블 하나가 동시에 쓰는
  배치 수이며, 도구는 이보다 적게 쓸 때가 많습니다.

동시에 쓰는 배치 수는 도구가 제한합니다.

- 키 범위당 최대 2개입니다. 다만 *Batches per table*이 더 작지 않으면 테이블 또는 부분당 최소 4개는
  허용합니다. *키 범위*는 서로 이웃한 기본 키 값의 묶음입니다.
- 실행 전체에서 최대 128개입니다.

세 설정은 두 곳에서 바꿀 수 있습니다.

- **Settings → Full Load:** 재시작 없이 다음 실행부터 적용됩니다. 앱을 재시작하면 사라집니다.
- **환경 변수:** 앱을 재시작해야 적용됩니다. Fargate에서는 다시 배포해야 합니다. 다시 바꿀 때까지
  유지됩니다.

범위를 벗어난 값이나 정수가 아닌 값은 거부됩니다. [§7.2](07-performance-and-tuning.md#72-병렬수-튜닝)와
[환경 변수](../../../deploy/REFERENCE.ko.md#환경-변수)를 참고하세요.

**Q11. 병렬수를 올려도 왜 빨라지지 않을 때가 있나요?**

같은 키 범위에 쓰는 배치는 늘려도 도움이 되지 않기 때문입니다. Aurora DSQL은 테이블을 기본 키 기준으로
저장하며, 키 범위마다 쓰기를 처리하는 속도에 한계가 있습니다. 배치를 더 늘리면 대기 시간과 비용만
늘어납니다.

2026년 10월에 측정했을 때는 키 범위 하나당 약 20,000 rows/s였습니다. Aurora DSQL의 2026년 11월 스토리지
업그레이드 전에 측정한 값이며, AWS는 이 업그레이드로 쓰기 처리량이 높아진다고 설명합니다.

Full Load는 기본적으로 큰 테이블을 이미 여러 키 범위에 나누어 씁니다. MySQL 소스에서는 태스크의 CPU가
한계일 수도 있습니다. 적재 중인 테이블마다 코어 하나 정도를 계속 쓰기 때문입니다.

**Cut over 후에는 애플리케이션에도 같은 한계가 적용됩니다.** `AUTO_INCREMENT`나 `serial`을 쓰면 새 키가
항상 이전 키보다 크므로, 모든 insert가 한 키 범위에 몰립니다. Evaluation이 이런 키를 알려 주고, Schema
Conversion에서 다른 키 전략을 고를 수 있습니다.
[§7.1](07-performance-and-tuning.md#기본-키-전략--핫-파티션-회피)을 참고하세요.

## C. CDC (스트리밍 복제)

**Q12. CDC를 쓰려면 소스에 무엇이 필요한가요?**

소스의 변경 로그와, 그 로그를 읽을 수 있는 사용자가 필요합니다. 변경 로그는 MySQL에서는 binlog,
PostgreSQL에서는 WAL입니다. 필수 설정이 갖춰질 때까지 도구의 사전 점검이 CDC를 막습니다. 설정 순서는
[§1.6](01-setup.md#16-cdc를-위한-소스-준비)에 있습니다.

**MySQL 소스**

- `binlog_format=ROW`와 `binlog_row_image=FULL`을 설정하고, `binlog_row_value_options`는 비워 두세요. RDS와
  Aurora에서는 파라미터 그룹으로 설정합니다.
- 복제 권한이 있는 사용자를 쓰세요. Full load + CDC에는 `RELOAD`도 필요합니다. 소스가 `gtid_mode=ON`이면
  필요 없습니다.
- `mysql.rds_set_configuration`으로 binlog 보존 기간을 늘리세요. CDC를 시작할 때, Full Load를 시작한
  시점부터의 로그가 소스에 남아 있어야 합니다. 보존 기간을 설정하지 않으면 Aurora MySQL은 대개 하루 안에
  로그를 지우고, RDS for MySQL은 로그를 보존하지 않습니다. 사전 점검은 이 항목을 경고만 합니다.
  [§1.6](01-setup.md#16-cdc를-위한-소스-준비)을 참고하세요.

**PostgreSQL 소스**

- 사용자 지정 파라미터 그룹에서 `rds.logical_replication=1`을 설정하고 writer를 재부팅하세요. 그러면
  `wal_level=logical`이 됩니다.
- 복제 권한이 있는 사용자로 writer에 연결하세요.
- 복제하는 모든 테이블과 모든 파티션에 사용할 수 있는 `REPLICA IDENTITY`가 있어야 합니다. PostgreSQL은 이
  설정으로 바뀐 행을 식별합니다. `DEFERRABLE`이 아닌 유효한 기본 키가 있으면 충분합니다.
- 그런 키가 없는 테이블이나 파티션에는 `REPLICA IDENTITY FULL`을 설정하세요. 어떤 테이블에든 쓸 수
  있지만, PostgreSQL 18에서 생성 컬럼이 있는 테이블은 예외입니다.
- 복제 슬롯과 WAL sender를 하나씩 비워 두세요. 남은 것이 없어도 사전 점검은 경고만 합니다.

> [!WARNING]
> PostgreSQL에서는 CDC가 WAL을 읽을 때까지 도구의 복제 슬롯이 소스에 WAL을 붙잡아 둡니다. 아무도 읽지 않는
> 슬롯은 소스의 디스크를 가득 채울 수 있습니다. `wal_status`를 지켜보고, CDC 인프라가 더 이상 필요 없으면
> 삭제하세요.

**Q13. Full Load에서 CDC로 넘어갈 때 어떻게 누락 없이 이어지나요?**

CDC가 Full Load를 시작한 시점부터 읽기 때문에 두 단계 사이에 빠지는 변경이 없습니다. Full Load는 복사를
시작할 때 소스 로그의 위치를 기록합니다. 이 위치를 **워터마크**라고 합니다.

- **MySQL:** GTID 또는 binlog 위치.
- **PostgreSQL:** WAL 위치.

예를 들어 10:00에 시작한 적재 중에 어떤 행이 10:05에 바뀌었다고 합시다. CDC는 10:00부터 읽으므로 이
변경을 적용합니다. 적재가 새 값을 이미 복사했다면 CDC가 같은 행에 같은 값을 다시 씁니다. 중복은 생기지
않습니다.

이렇게 이어지려면 워터마크 이후의 로그가 소스에 남아 있어야 합니다.
[§4.3](04-cdc-and-dsql-constraints.md#43-무손실-full-load--cdc-핸드오프)을 참고하세요.

**Q14. CDC는 무엇을 복제하고, 무엇을 복제하지 않나요?**

CDC는 `INSERT`, `UPDATE`, `DELETE`로 바뀐 행을 복제합니다. 스키마 변경(DDL)은 복제하지 않습니다.

CDC가 실행되는 동안 소스의 스키마를 바꾸면, Aurora DSQL에도 같은 변경을 직접 하세요.

- **컬럼을 추가했거나 이름을 바꾼 경우:** CDC 단계에서 **Fix target schema…** 버튼을 선택하세요.
- **그 밖의 변경:** [§4.2](04-cdc-and-dsql-constraints.md#42-cdc는-스키마가-아니라-데이터를-복제--중요)를
  참고하세요.

그때까지 테이블과 맞지 않는 행은 대개 따로 빼 둡니다. 이런 행을 **dead letter**라고 합니다. 보고는 되지만
Aurora DSQL에 쓰이지는 않습니다. 그 테이블이 체크섬 검증에서 일치할 때까지 Cut over는 열리지 않습니다.

일부 스키마 변경은 dead letter를 남기지 않습니다. 소스의 스키마를 바꿨다면 매번 **Row count + checksum**으로
검증하세요(Q22).

**Q15. 왜 일반 JDBC 싱크가 아니라 전용 DSQL 싱크 커넥터를 쓰나요?**

일반 싱크는 Aurora DSQL의 규칙 세 가지를 처리하지 못하기 때문입니다. *싱크 커넥터*는 CDC에서 변경을 Aurora
DSQL에 쓰는 부분이며, 다음 일을 해야 합니다.

- **충돌을 재시도합니다.** 쓰기 충돌(`40001`)이 나면 트랜잭션 전체를 다시 실행해야 합니다.
- **로그인 토큰을 갱신합니다.** 토큰의 수명이 짧아서, 오래 실행되는 스트림에는 새 토큰이 계속 필요합니다.
- **절대 쓸 수 없는 행을 따로 빼 둡니다.** 예를 들어 크기 한도를 넘는 행이 있어도 스트림을 멈추지
  않습니다.

커넥터는 도구가 배포해 줍니다. [§4.1](04-cdc-and-dsql-constraints.md#41-파이프라인)을 참고하세요.

**Q16. CDC를 멈춰 둘 수 있나요? 비용이 드나요?**

CDC를 멈췄다가 다시 시작할 수 있습니다. 하지만 멈춰 있는 동안에도 비용은 듭니다. **Stop CDC**는 커넥터 두
개만 제거합니다. MSK Serverless 클러스터는 남아서 계속 과금되고, 도구가 NAT 게이트웨이를 만들었다면 그것도
마찬가지입니다.

비용을 끝내려면 cut over 후에 인프라를 삭제하세요. 사이드바 맨 아래의 **Start over**를 열고 **Delete all CDC
infrastructure**를 선택하면 됩니다. 가격은
[예상 비용](../../../deploy/DEPLOYMENT.ko.md#예상-비용)에 있습니다. Full Load만 하면 이런 인프라를 만들지
않습니다.

**Q17. CDC 단계는 얼마나 걸리고, 왜 그렇게 오래 걸리나요?**

배포는 2–5분, 시작은 5–6분 걸릴 때가 많습니다. 두 단계는 별개이므로 시간을 따로 잡고, 아래 표의 긴
시간을 기준으로 계획하세요. 대부분은 AWS가 리소스를 만들거나 제거하는 시간입니다. Full load + CDC라면 Full
Load가 실행되는 동안 배포하세요. 그러면 시작만 남고, 시작은 도구가 자동으로 할 수도
있습니다([§4.3](04-cdc-and-dsql-constraints.md#cdc-시작하기)).

| 작업 | 소요 시간 | 기다리는 대상 |
|---|---|---|
| **Deploy CDC infrastructure** | 2–5분. 20분까지 잡으세요. | MSK Serverless 클러스터 |
| **Start CDC** | 5–6분. 30분까지 잡으세요. | MSK Connect 커넥터 두 개 |
| **Delete CDC infrastructure** | 2–5분 | 스택의 리소스를 삭제하는 시간 |

작업마다 결과와 소요 시간이 활동 로그에 기록됩니다.

**CDC를 다시 시작하려면** **Stop CDC**를 선택한 다음 **Start CDC**를 선택하세요. 삭제하고 다시 배포할 필요는
없습니다. CDC는 멈춘 곳부터 이어 갑니다.

> [!IMPORTANT]
> CDC를 오래 멈춰 두지 마세요. 아직 적용하지 않은 변경은 Amazon MSK의 CDC 토픽에서 기다리고, 다음 시작 때
> 적용됩니다. 따라서 토픽이 그 변경을 보존하는 동안에만 누락 없이 이어집니다. 보존 기간은
> [§4.3](04-cdc-and-dsql-constraints.md#다시-시작하기)에 있습니다.

## D. 스키마 & 타입 변환

**Q18. 도구는 무엇을 옮길 수 있는지 어떻게 판단하나요?**

**Evaluation** 단계가 모든 객체에 세 분류 중 하나를 매깁니다.

| 분류 | 의미 | 할 일 |
|---|---|---|
| **Automatic** | 도구가 변환합니다. | 없음 |
| **Review needed** | 결정이 필요하거나 애플리케이션을 바꿔야 합니다. | 적재하기 전에 결정하세요. |
| **Unsupported** | 도구가 변환할 방법이 없습니다. | 적재하기 전에 다시 설계하세요. |

[2장](02-evaluation-and-schema-conversion.md)을 참고하세요.

**Q19. 소스의 데이터 타입은 Aurora DSQL에서 어떻게 바뀌나요?**

대부분은 그대로 대응하는 타입이 있고, 살펴봐야 할 타입은 Evaluation이 알려 줍니다. Full Load와 CDC는 같은
매핑을 씁니다.

**MySQL 소스.** 고객이 가장 많이 묻는 타입입니다.

| MySQL 타입 | Aurora DSQL 타입 | 알아 둘 점 |
|---|---|---|
| `TINYINT(1)` | `boolean` | 0이나 1이 아닌 값이 있으면 그 테이블의 적재가 멈춥니다. |
| 부호 없는(unsigned) 정수 | 모든 값을 담을 수 있는 다음 크기의 타입 | `BIGINT UNSIGNED`는 `numeric(20,0)`이 됩니다. |
| `BIT(n)` | 정수 타입 또는 `numeric(20,0)` | Aurora DSQL에는 `bit` 컬럼 타입이 없습니다. |
| `DECIMAL(p,s)` | `numeric(p,s)` | 정밀도와 스케일을 유지합니다. |
| `DATETIME` | `timestamp` | 시간대를 변환하지 않고 값을 그대로 복사합니다. |
| `ENUM` | `CHECK`가 있는 `text` | Aurora DSQL에는 `ENUM`이 없습니다. |
| `BLOB`, `BINARY` | `bytea` | 바이트를 그대로 유지합니다. `BINARY(16)` 컬럼은 `uuid`로 바꿀 수 있습니다. |
| `JSON` | `json` | Validation의 체크섬에서 빠집니다(Q22). |

소스가 UTC로 동작하지 않고 `DATETIME` 컬럼의 기본값이 `CURRENT_TIMESTAMP`처럼 시계를 읽는다면,
Evaluation의 `SOURCE_TIME_ZONE` 항목을 읽으세요.

**PostgreSQL 소스.** Aurora DSQL이 지원하는 타입은 그대로 유지됩니다. 예외가 하나 있습니다. 길이가 없는
`character varying`은 `text`로 만듭니다. Aurora DSQL에서 그런 `varchar`는 값 하나에 최대 65,535바이트를
담지만, `text`는 1 MiB까지 담기 때문입니다.

그 밖의 타입은 검토해야 합니다.

| PostgreSQL 타입 | 처리 방식 | 분류 |
|---|---|---|
| 배열 | `jsonb` 또는 자식 테이블 | **Review needed** |
| `money` | `numeric(23,4)` | **Review needed** |
| `enum`, 기하 타입, `xml`, `bit`, `tsvector`, 범위 타입 | `text` | **Review needed** |
| 도메인 | Aurora DSQL에 도메인을 먼저 만드세요. | **Review needed** |
| 복합(composite) 타입, pgvector 같은 확장 타입 | 변환하지 않습니다. 컬럼을 다시 설계하세요. | **Unsupported** |

`STORED` 생성 컬럼은 유지됩니다. `VIRTUAL` 생성 컬럼은 일반 컬럼이 되므로, 값을 애플리케이션이 계산해야
합니다.

모든 타입은 [§2.3](02-evaluation-and-schema-conversion.md#23-타입-매핑-참조)에 있습니다.

**Q20. 외래 키, 트리거, 저장 프로시저는 어떻게 되나요?**

외래 키는 도구가 다시 만듭니다. 트리거와 루틴은 직접 다시 만들어야 합니다.

**외래 키.** Aurora DSQL은 외래 키를 지원하고 강제합니다. 도구는 데이터가 들어간 뒤, **Apply foreign keys**를
선택하면 외래 키를 추가합니다.

- **Full load only:** Full Load가 끝난 뒤.
- **CDC 마이그레이션:** cut over 시점.

추가한 키는 새로 쓰는 행에 바로 적용됩니다. 이미 적재된 행은 Aurora DSQL이 그 뒤에 백그라운드에서
검사합니다.

외래 키는 애플리케이션에 다음과 같은 영향을 줍니다.

- 쓰기마다 읽기가 추가되고, 충돌하면 `40001`로 실패합니다. 이때는 재시도하세요.
- `CASCADE`, `SET NULL`, `SET DEFAULT`가 바꾸는 행도 3,000행 한도에 포함됩니다.
- 외래 키를 빼고 애플리케이션에서 무결성을 강제할 수도 있습니다.

PostgreSQL의 `MATCH FULL`, `DEFERRABLE`, `INITIALLY DEFERRED`는 유지됩니다. PostgreSQL 18의 다음 두 가지
키는 만들지 않습니다.

- `NOT ENFORCED`(`PG_FK_NOT_ENFORCED` 항목).
- `FOREIGN KEY … PERIOD`(`PG_FK_PERIOD` 항목). 이 키는 애플리케이션에서 강제하세요.

**트리거, 함수, 프로시저.** Aurora DSQL은 SQL과 PL/pgSQL로 작성한 것을 지원하지만, 도구가 마이그레이션하지는
않습니다. Evaluation이 하나하나 나열하고 다시 만드는 방법을 알려 줍니다.

- **MySQL 소스:** PL/pgSQL로 다시 작성하세요.
- **PostgreSQL 소스:** 대개 기존 정의로 그대로 만들 수 있습니다.
- **트리거를 만드는 시점:** 데이터 적재가 끝난 뒤에만 만드세요. CDC 마이그레이션이라면 마지막 변경까지
  도착한 뒤 cut over 시점에 만듭니다. 더 일찍 만들면, 이미 트리거의 결과가 담긴 행에 트리거가 다시
  실행됩니다.

PostgreSQL에는 드물게 다음 경우가 있습니다.

- Aurora DSQL에는 `TRUNCATE`가 없습니다. `TRUNCATE` 트리거는 테이블을 비우는 삭제에서만 동작하는 문장 단위
  `DELETE` 트리거로 다시 만드세요.
- 직접 정의한 PostgreSQL 집계 함수나 윈도 함수, 그리고 SQL이나 PL/pgSQL이 아닌 언어로 작성한 루틴은
  **Unsupported**입니다.

**예약 작업.** Aurora DSQL에는 스케줄러가 없으므로 작업을 EventBridge / Lambda로 옮기세요.

- **MySQL 소스:** Evaluation이 이벤트를 하나하나 **Unsupported**로 표시합니다.
- **PostgreSQL 소스:** Evaluation은 `pg_cron`의 작업을 나열하지 않고, 확장 자체만
  표시합니다(`PG_EXTENSION_UNSUPPORTED`). 작업 목록은 `cron.job` 테이블에서 직접 확인하세요.

[§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)을 참고하세요.

**Q21. 테이블에 기본 키가 없습니다. 마이그레이션할 수 있나요?**

소스에 기본 키를 추가하기 전에는 할 수 없습니다. 도구는 기본 키로 행을 읽고 적용합니다. 그래서 Evaluation은
이런 테이블을 **Unsupported**로 표시하고, Full Load는 적재를 거부합니다.

`NOT NULL` 컬럼으로 된 `UNIQUE` 인덱스가 이미 각 행을 식별한다면 Evaluation이 그 인덱스를 알려 줍니다. 그
컬럼을 기본 키로 쓰면 됩니다.

## E. 검증 & 정확성

**Q22. 마이그레이션이 정확한지 어떻게 아나요?**

**Validation** 단계를 실행하세요. 소스와 Aurora DSQL을 테이블별로 비교합니다. 얼마나 깊이 볼지는 직접
고릅니다.

| 옵션 | 비교하는 것 | 찾아내는 것 |
|---|---|---|
| **Row count** (기본값) | 정확한 행 수 | 빠지거나 남는 행이 있는지 |
| **Row count + checksum** | 모든 행의 값 | 값이 다른 행이 있는지 |
| **Reconcile every record** | 모든 기본 키. 단일 컬럼 정수 키가 있는 테이블이 대상입니다. | 어떤 행이 빠지거나 남는지 |

Cut over 전 마지막 확인에는 **Row count + checksum**을 쓰세요. 행 수가 같다고 값까지 같은 것은 아닙니다.

**테이블을 고친 뒤에는** 그 테이블에서 **Re-check**를 선택하세요. 검증 전체를 다시 실행할 필요가 없습니다.

**Cut over는 일치할 때만 열립니다.** 예외가 하나 있습니다. 빠진 행이 모두 적재하지 못했다고 이미
보고된 행인 경우입니다. 이때는 Cut over 단계가 그 차이를 받아들일지 묻습니다.

알아 둘 한계가 두 가지 있습니다.

- **체크섬은 일부 컬럼을 비교하지 않습니다.** 빠지는 컬럼의 이름은 리포트에 나옵니다. MySQL 소스에서는
  `FLOAT`, `DOUBLE`, `JSON`이고 PostgreSQL 소스에서는 `json`입니다. 타깃 타입을 바꾼 컬럼 중에도 빠지는
  것이 있습니다([§5.1](05-validation.md#체크섬에서-빠지는-컬럼)).
- **Fast sweep**은 행 수가 다른 테이블만 깊이 검사해서 시간을 줄입니다. 리포트가 행 수로만 확인한 테이블을
  알려 주며, 그 테이블은 나중에 깊이 검사할 수 있습니다.

[5장](05-validation.md)을 참고하세요.

**Q23. 마이그레이션 중에 소스가 계속 바뀌면 검증 결과가 틀리지 않나요?**

아직 도착하지 않은 변경 때문에 차이가 보일 수 있습니다. 최종 판단을 하려면 소스의 쓰기를 멈추고, CDC가
끝나기를 기다린 다음 Validation을 실행하세요(Q27).

- **MySQL 소스:** Full Load 이후 소스가 바뀌었는지 리포트가 알려 줍니다. 이것을 *드리프트*(drift)라고
  합니다.
- **PostgreSQL 소스:** 리포트가 알 수 없습니다. CDC가 따라잡을 때까지 기다린 뒤 검증하세요.

[§5.2](05-validation.md#52-라이브-소스-드리프트)를 참고하세요.

**Q24. Aurora DSQL이 저장할 수 없는 행(예: 1 MiB를 넘는 값)은 어떻게 되나요?**

그 행만 따로 빼서 보고하고, 나머지 행은 그대로 들어갑니다.

- **Full Load 중에는** 그 행을 *격리*(quarantine)합니다. 행이 Aurora DSQL에는 없고, 오류 로그에 기본 키와
  사유가 남습니다. 한 테이블에서 격리된 행이 약 1,000개가 되면 그 테이블은 실패합니다.
- **CDC 중에는** 그 행이 *dead letter*가 됩니다(Q14).

1 MiB 한도를 재는 기준은 타입에 따라 다릅니다. `text`나 JSON 값은 Aurora DSQL이 압축한 뒤의 크기로
재므로, 더 큰 값도 들어갈 수 있습니다. `bytea` 값은 원래 크기로 잽니다.

**아주 큰 값이 있는 컬럼을 제외하려면**

변경 이벤트 하나가 4 MiB를 넘으면 모든 테이블의 CDC가 멈춥니다. MySQL의 `UPDATE` 이벤트에는 이전 행과 새
행이 모두 들어가므로, 약 2 MiB인 값만으로도 그렇게 될 수 있습니다. 이런 컬럼은 CDC 인프라를 배포하기 전에
제외하세요([§4.5](04-cdc-and-dsql-constraints.md#45-1-mib-값당-한도-그리고-dlq)).

1. Data Migration 단계에서 **Exclude tables & columns...** 버튼을 선택합니다.
2. *Oversized-LOB candidates*에서 **Check sizes**를 선택해 컬럼의 크기를 측정합니다.
3. 제외할 컬럼에서 **+ add rule**을 선택한 다음 **Save**를 선택합니다.

키 컬럼과, 도메인이 `NOT NULL`인 컬럼은 제외할 수 없습니다.

도구가 쓰는 행에서 제외한 컬럼은 NULL입니다. CDC를 시작하기 전에 Aurora DSQL에 있던 행은 그 값을
유지합니다. [§13.5](13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)를 참고하세요.

**Q25. "조용히 넘어가지 않고 알린다(loud over silent)"는 실제로 무슨 뜻인가요?**

도구는 말없이 값을 바꾸는 대신, 멈추고 알립니다. 예를 들어 MySQL의 다음 값은 그 테이블의 적재를 멈춥니다.

- `boolean` 컬럼에 들어갈 `TINYINT(1)` 값이 0이나 1이 아닌 경우
- `TIME` 값이 음수이거나 24시간을 넘는 경우

계속하려면 다음 중 하나를 한 뒤 그 테이블을 다시 실행하세요.

- 소스에서 값을 고칩니다.
- 그 값을 담을 수 있는 타입을 고릅니다. 예를 들어 `boolean` 대신 `smallint`를 씁니다.
- 컬럼을 제외합니다.

끝나지 않은 적재는 실패로 표시하며, 절대 성공으로 표시하지 않습니다.

**예외.** 다음 세 경우에는 오류 없이 값이 바뀝니다.

- 소수 자릿수가 더 적은 `numeric` 컬럼에 들어가는 `FLOAT`나 `DOUBLE` 값.
- 정밀도 없이 선언한 PostgreSQL `numeric`. 기본적으로 `numeric(18,6)`으로 저장됩니다.
- 값의 일부만 저장하는 타입을 직접 고른 경우. `date` 컬럼에 들어가는 날짜와 시각이 그 예입니다.

[§3.6](03-full-load.md#36-실패를-격리하는-방식과-한-가지-예외)을 참고하세요.

## F. Cut over, 롤백 & 운영

**Q26. Cut over할 때 다운타임이 있나요?**

네. 얼마나 되는지는 경로에 따라 다릅니다.

- **Full load only:** 적재와 검증이 모두 끝날 때까지 쓰기가 멈춥니다.
- **Full load + CDC:** 마지막 변경이 도착하고, 검증하고, 애플리케이션을 전환해 테스트하는 동안에만 쓰기가
  멈춥니다.

**Q27. 안전한 cut over 순서는 무엇인가요?**

CDC 마이그레이션은 다음 순서로 진행하세요.

1. CDC가 따라잡을 때까지 기다립니다.
2. 소스의 쓰기를 멈춥니다.
3. 마지막 쓰기 후 최소 5분을 기다립니다. 그런 다음 행 수를 새로 고쳐, 뒤처진 테이블이 없는지와 싱크가 멈추지
   않았는지 확인합니다.
4. **Row count + checksum**으로 Validation을 다시 실행합니다. 일치할 때만 계속합니다. 행 수가 같아도 반영되지
   않은 update는 드러나지 않습니다.
5. 외래 키를 적용하고, 애플리케이션에 필요한 트리거와 루틴을 만듭니다.
6. 애플리케이션을 Aurora DSQL에 연결하고 테스트합니다.
7. CDC 인프라를 삭제합니다.

각 단계의 자세한 내용은 [§10.3](10-cut-over.md#103-cdc를-쓰는-cut-over)에, **Full load only**의 순서는
[§10.2](10-cut-over.md#102-full-load-only-실행-후-cut-over)에 있습니다.

**Q28. 롤백할 수 있나요?**

네. 얼마나 쉬운지는 애플리케이션이 Aurora DSQL에 썼는지에 달려 있습니다.

| 롤백하는 시점 | 필요한 일 |
|---|---|
| 애플리케이션이 Aurora DSQL에 쓰기 전 | 애플리케이션을 다시 소스에 연결합니다. 잃는 데이터가 없습니다. |
| Aurora DSQL에 쓴 뒤 | 새 행은 Aurora DSQL에만 있습니다. 직접 옮기거나, cut over 전에 준비해 둔 복제 도구로 되돌려 복사해야 합니다. |

Cut over 전에 다음을 준비하세요.

- 어떤 상황이면 롤백할지 정합니다.
- Aurora DSQL을 계속 쓰기로 확정할 때까지 소스를 읽기 전용으로 두고 삭제하지 않습니다.
- Aurora DSQL 클러스터의 특정 시점 복구(point-in-time recovery)를 켭니다(기본값은 꺼져 있음). 또는 AWS
  Backup으로 클러스터를 백업합니다.

복원은 Aurora DSQL에서 잘못된 변경을 되돌리는 방법입니다. 새 엔드포인트를 가진 새 클러스터가 만들어지며,
소스로 돌아가는 것은 아닙니다.

**Aurora DSQL에 쓴 데이터를 가지고 롤백하기**

이 도구는 Aurora DSQL 방향으로만 복제합니다. 별도의 오픈 소스 프로젝트인
[dsql-fallback-replicator](https://github.com/awslabs/dsql-fallback-replicator)는 반대 방향으로 복제합니다.
Cut over 후에 Aurora DSQL에서 일어난 변경을, 원래 Aurora 또는 RDS 데이터베이스를 복제한 클론에 복사합니다.
롤백하면 애플리케이션이 이 클론으로 옮겨 가고, Aurora DSQL에 쓴 데이터도 그대로 유지됩니다.

선택하기 전에 다음을 확인하세요.

- **버전.** 클론은 Aurora MySQL 버전 3, Aurora PostgreSQL 15, RDS for MySQL 8.0.23, RDS for PostgreSQL 15
  이상이어야 합니다.
- **위치.** 클론은 같은 계정과 같은 리전에 있어야 합니다.
- **비용.** EC2 호스트, Kinesis 데이터 스트림, 클론의 비용이 듭니다.
- **사전 테스트.** 롤백 예행연습까지 포함해 먼저 테스트하세요. AWS 서비스가 아니며 AWS Support의 지원
  대상도 아닙니다. 이 프로젝트의 README에 따르면 RDS 타깃은 아직 처음부터 끝까지 테스트하지 않았습니다.
- **준비 시점.** Cut over 며칠 전에 준비하세요. Aurora DSQL 변경 스트림이 활성화된 뒤의 변경만 캡처합니다.

Cut over 당일에는 이 도구의 CDC를 멈춘 다음 복제 도구를 시작하세요. 둘이 함께 실행되면 서로의 변경을
되돌립니다. 순서는 다음과 같습니다.

1. 소스의 쓰기를 멈춥니다.
2. CDC가 끝나기를 기다린 뒤 검증합니다.
3. **Stop CDC**를 선택합니다.
4. 클론을 만듭니다.
5. 애플리케이션을 전환하고 복제 도구를 시작합니다.

전체 절차는 [§10.5](10-cut-over.md#aurora-dsql에-쓴-데이터를-가지고-돌아가기)에 있습니다.

**Q29. 어떤 자격증명과 권한이 필요하고, 데이터는 어떻게 보호되나요?**

소스에는 데이터베이스 사용자가, Aurora DSQL에는 IAM 자격증명이 필요합니다.

- **소스:** 사용자 이름과 비밀번호를 씁니다. 직접 입력하거나 AWS Secrets Manager에서 읽습니다. IAM 인증은
  지원하지 않습니다. Full Load에는 읽기 권한만 있으면 됩니다. CDC에는 복제 권한이 더
  필요합니다([§1.6](01-setup.md#16-cdc를-위한-소스-준비)).
- **Aurora DSQL:** IAM 토큰을 씁니다. 데이터베이스 비밀번호가 없습니다.

**데이터를 보호하는 방법**

- Aurora DSQL 연결에는 항상 TLS를 씁니다. 도구는 토큰을 보내기 전에 클러스터의 인증서와 호스트 이름을
  검증합니다. CDC도 싱크 플러그인 v61부터 똑같이 검증합니다.
- 소스 연결은 소스가 TLS를 지원할 때 TLS를 씁니다. TLS를 강제하려면 Connect 화면에서 **Require TLS**를
  켜거나([§1.5](01-setup.md#소스-필드)), 소스에서 `require_secure_transport`(MySQL)나
  `rds.force_ssl`(PostgreSQL)을 설정하세요. 소스의 인증서는 검증하지 않습니다.
- 도구는 자격증명을 메모리에만 둡니다. 디스크, 로그, 리포트, 저장된 상태에는 남기지 않습니다. 유일한
  예외는 아래에서 설명하는 CDC 소스 시크릿입니다.
- 로그와 리포트에는 기본 키와 건수가 있고 행 전체는 없습니다. Full Load 오류 로그는 키 값이 정수,
  boolean, UUID일 때만 그 값을 보여 줍니다. 예를 들어 이메일 주소는 숨깁니다.
- 오류에는 Aurora DSQL이 거부한 값 하나가 들어 있을 수도 있습니다. `uuid` 컬럼에 들어온 텍스트가 그
  예입니다. 소스에서 그 행을 찾는 데 필요하므로 오류 로그는 이 값을 남깁니다.
- AI 어시스트(Amazon Bedrock)는 기본적으로 꺼져 있습니다. 조언만 하며 데이터 경로에는 관여하지 않습니다.
  거부된 값은 받지 않습니다([§9.5](09-query-validation.md#95-ai-dba--앱-전역-어시스턴트)).

**IAM 권한이 필요한 주체**

- **로컬 실행:** 실행하는 사람의 AWS 자격증명에 권한이 있어야 합니다. CDC를 쓴다면 범위가 넓은 CDC 권한도
  포함됩니다.
- **ECS Fargate 또는 EC2 호스트:** 스택이 역할을 만듭니다. 그래서 앱 스택을 배포하는 사람에게 IAM 역할을
  만들 권한이 필요합니다. 앱 자체의 역할은 권한 범위가 좁습니다. CDC 배포 역할은 CDC 스택을 다루는 작업에만
  맡습니다. CDC를 배포, 시작, 중지, 삭제할 때와 CDC 상태를 읽을 때입니다.

기능별로 필요한 권한은 다음과 같습니다. Full Load에는 CDC 권한이 전혀 필요 없습니다.

| 용도 | IAM 권한 |
|---|---|
| Aurora DSQL (항상) | `dsql:DbConnect`, `dsql:DbConnectAdmin`, `dsql:GetCluster` |
| Secrets Manager에 있는 소스 비밀번호 | `secretsmanager:GetSecretValue`, `rds:DescribeDBInstances`, `rds:DescribeDBClusters` |
| AI 어시스트 | `bedrock:InvokeModel`, `bedrock:InvokeModelWithResponseStream` |
| CDC | 아래에 나열한, 범위가 넓은 CDC 권한 |

CDC 권한은 다음 리소스를 만들고, 업데이트하고, 삭제하는 권한입니다.

- CloudFormation 스택, EC2 네트워킹, IAM 역할
- MSK와 MSK Connect 리소스
- CloudWatch와 S3 리소스
- Secrets Manager의 소스 시크릿

정확한 CDC 작업(action) 목록은 [`deploy/cloudformation.yaml`](../../../deploy/cloudformation.yaml)의 역할을
보세요.

**CDC 소스 시크릿**

소스 비밀번호를 직접 입력한 경우에만 해당합니다. CDC 커넥터는 비밀번호를 Secrets Manager에서 읽습니다.
그래서 **Deploy CDC infrastructure**가 비밀번호를 시크릿
`mysql-dsql-migrator/cdc/<CDC 스택 이름>/source`에 저장합니다. **Delete CDC infrastructure**는 이 시크릿의
삭제를 예약합니다.

나중에 소스 사용자나 비밀번호가 바뀌면 다음과 같이 하세요.

1. Connect 단계에서 새 사용자 이름과 비밀번호로 소스 연결을 테스트합니다.
2. CDC가 실행 중이면 **Stop CDC**를 선택합니다.
3. **Start CDC**를 선택합니다. 커넥터가 시작되기 전에 사용자 이름과 비밀번호가 시크릿에 저장됩니다.

**Start CDC**는 현재 연결된 사용자를 저장합니다. 따라서 CDC 인프라가 쓰는 소스 호스트 이름과 CDC용 사용자로 연결한 다음 선택하세요.

시크릿은 AWS 관리형 키 `aws/secretsmanager`로 암호화됩니다. 이것으로 충분하면 다음 질문으로 넘어가세요.

자신의 KMS 키를 쓰려면 첫 **Deploy CDC infrastructure** 전에 `DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`를 그
키의 ID, ARN 또는 별칭으로 설정하세요. 이 설정은 시크릿을 새로 만들 때만 적용됩니다.

- 이미 있는 시크릿은 원래 키를 그대로 씁니다.
- 삭제를 예약한 지 7일이 지나지 않은 시크릿도 원래 키를 그대로 씁니다. 다음 배포가 그 시크릿을 복원하기
  때문입니다.

**자신의 KMS 키를 쓰려면**

1. 키 정책에서 다음 두 주체를 허용합니다.
   - 앱을 실행하는 자격증명: `kms:GenerateDataKey`와 `kms:Decrypt`
   - CDC 커넥터의 역할: `kms:Decrypt`

   커넥터 역할의 이름은 CDC 스택이 생성하므로 미리 알 수 없을 수 있습니다. 대신 다음 두 조건을 붙여 자신의
   계정에 있는 보안 주체를 허용할 수 있습니다.
   - `kms:CallerAccount`가 자신의 계정 ID입니다.
   - `kms:ViaService`가 `secretsmanager.<region>.amazonaws.com`입니다.
2. 앱이 실행되는 곳에서 변수를 설정합니다.
   - **로컬:** 앱을 시작하는 셸에서 export 하세요. 앱은 이 값을 `.env`에서 읽지 않습니다.
   - **EC2 호스트:** Session Manager 세션에서 다음 명령을 실행하세요. `/etc/dsql-migrator.env`는 열지 마세요.
     앱의 쿠키 서명 시크릿도 들어 있습니다.

     ```bash
     echo 'DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID=<key>' | sudo tee -a /etc/dsql-migrator.env >/dev/null
     ```

     그런 다음 `sudo systemctl restart dsql-migrator`로 앱을 재시작하세요.
   - **ECS Fargate:** 템플릿에 이 설정을 위한 파라미터가 없습니다.
3. **Deploy CDC infrastructure**를 선택합니다.

**Q30. 여러 마이그레이션을 동시에 하거나 도구를 수평 확장할 수 있나요?**

아니요. ECS Fargate에서 도구는 태스크 하나로 실행되며, 태스크 수를 늘리면 안 됩니다.

태스크가 교체되어도 저장된 진행 상황은 Amazon S3에 남습니다. 실행 중이던 Full Load는 중단됩니다. **Retry
unfinished tables**를 선택해 이어 가세요(Q8). [§6.3](06-limitations.md#63-배포-한계-aws-호스팅-형태)을
참고하세요.

**Q31. AWS 인프라를 전부 제거하고 완전히 처음부터 다시 시작하려면 어떻게 하나요?**

CDC 인프라를 먼저 삭제하고, 그다음 앱을, 마지막으로 S3 버킷과 직접 추가한 것을 삭제하세요. 같은 배포에서
마이그레이션만 다시 하려면 [마이그레이션만 다시 시작하기](#마이그레이션만-다시-시작하기)를 보세요.

**모두 제거하려면**

1. **CDC 인프라를 삭제합니다.** CDC를 배포했다면 앱이 실행 중일 때 하세요. 사이드바 맨 아래의 **Start over**를 열고
   **Delete all CDC infrastructure**를 선택합니다. CDC 소스 시크릿도 함께 삭제되고, PostgreSQL이라면 복제
   슬롯과 publication도 삭제됩니다.

   이 선택은 연결된 Aurora DSQL 클러스터에 쓰는 CDC 스택에만 적용되므로, 먼저 타깃 연결을 테스트하세요. 다른
   클러스터의 CDC 스택에는 **Also delete** 상자가 따로 있고 기본으로 꺼져 있습니다. 다른 마이그레이션이 아직 쓰고
   있을 수 있기 때문입니다.

   **PostgreSQL 소스에서 Full load + CDC를 실행했다면** CDC 인프라를 배포하지 않았어도 앱이 실행 중일 때
   **Start over**를 선택하세요. Full Load가 소스에 복제 슬롯을 만들었고, 이 슬롯은 소스에 WAL을 계속 쌓습니다.
   대화 상자에서 슬롯과 publication을 삭제할 수 있습니다.

   복제 슬롯을 삭제하지 못하면 그 시크릿은 남겨 둡니다. 슬롯을 직접 삭제할 때 그 자격증명이 필요하기
   때문입니다.

   이 삭제가 실패해서 CloudFormation 콘솔에서 스택을 삭제하면 시크릿과 슬롯은 남습니다. 그러면 앱에
   *CDC cleanup is not finished*가 표시됩니다. 거기서 **Finish cleanup**을 선택하세요. 앱이 다른 마이그레이션의
   것이라고 알려 준 스택은 콘솔에서도 삭제하지 마세요.

   앱이 더 이상 실행되지 않으면 CDC 스택을 직접 삭제하세요. [앱이 이미 없다면](#앱이-이미-없다면)을
   참고하세요.
2. **앱 스택을 삭제합니다.** 다음 명령은 삭제할 것을 보여 주고 확인을 받습니다.

   ```bash
   uv run dsql-migration-toolkit destroy
   ```

   단일 EC2 호스트라면 `--stack-name dsql-migration-toolkit-ec2`를 추가하세요. 스택 이름을 직접 정했다면 그
   이름을 쓰세요. 상태를 저장하는 볼륨은 남으며, 삭제할 때까지 비용이 듭니다.
3. **빌드 스택을 삭제합니다.** CodeBuild로 자체 이미지를 빌드한 경우에만 하세요.
4. **도구의 S3 버킷을 삭제합니다.** 같은 계정과 리전에 이 도구의 배포가 하나도 남아 있지 않을 때만 하세요.
   모든 배포가 이 버킷을 함께 쓰고, 삭제는 되돌릴 수 없습니다. 버킷에는 CDC 플러그인 파일이 있고, ECS
   Fargate라면 저장된 진행 상황도 있습니다. 이름은 다음 중 하나입니다.
   - `mysql-dsql-migrator-plugins-<계정>-<리전>-an`
   - `mysql-dsql-migrator-plugins-<계정>-<리전>`: 이전 버전이 만든 버킷이거나, me-south-1과 me-central-1의
     버킷입니다.

   먼저 `aws s3api head-bucket --expected-bucket-owner`로 버킷이 자신의 계정 소유인지 확인하세요. 그런 다음
   `aws s3 rb`에 `--force`를 붙여 삭제하세요.
5. **자체 서명 테스트 인증서**를 썼다면 삭제하고, 직접 추가한 Route 53 레코드도 삭제합니다.
6. **남은 스택이 없는지 확인합니다.** 이름이 `mysql-dsql-*`, `dsql-migration-toolkit*`, `dsql-cdc-*`로
   시작하는 스택이 하나도 없어야 합니다.

전체 명령은 [모두 직접 제거하기](../../../deploy/REFERENCE.ko.md#모두-직접-제거하기)에 있습니다.

### 앱이 이미 없다면

CDC 스택을 직접 삭제하세요. 기본 이름은 `dsql-cdc-stack`이고, 오래된 스택은 이름이
`mysql-dsql-cdc-stack`일 수 있습니다.

스택을 삭제해도 다음은 남으니 직접 삭제하세요.

- Secrets Manager의 CDC 소스 시크릿.
- PostgreSQL이라면 복제 슬롯. 삭제할 때까지 소스에 WAL을 붙잡아 둡니다.
- PostgreSQL이라면 publication.

명령은 [앱 없이 CDC 인프라 제거하기](../../../deploy/REFERENCE.ko.md#앱-없이-cdc-인프라-제거하기)에 있습니다.
슬롯과 publication의 이름은 스택에 들어 있으므로 스택을 삭제하기 전에 그 절차부터 시작하세요. 그런 다음
위의 2단계부터 계속하세요.

### 마이그레이션만 다시 시작하기

사이드바 맨 아래의 **Start over**를 선택하세요. 창이 좁으면 왼쪽 위의 메뉴 아이콘으로 사이드바를
여세요. Start over는 연결, 계획, 진행 상황 등 세션을 비웁니다. AWS 리소스는 대화 상자에서 삭제를
선택한 경우에만 삭제합니다. 다른 Aurora DSQL 클러스터에 쓰는 CDC는 그 상자를 따로 선택하지 않으면 그대로 둡니다.

Start over는 실행 중인 평가, Full Load, 검증도 중지합니다. 중지된 Full Load는 쓰고 있던 배치까지만 마칩니다.
이미 쓴 행은 Aurora DSQL에 그대로 남습니다. 실행 중인 스키마 적용은 중지할 수 없으므로 백그라운드에서
끝까지 실행됩니다.

다음 두 경우에는 한 가지를 더 해야 합니다.

- **남겨 두는 스택에서 CDC가 스트리밍한 적이 있는 경우**, 새 Full load + CDC를 실행하려면 스택을 다시 배포해야
  합니다. **Delete CDC infrastructure**를 선택한 다음 다시 배포하세요. 그때까지 Full Load 단계가 새 시작
  지점을 거부합니다([§3.5](03-full-load.md#새-시작-지점에는-새-cdc-토픽이-필요합니다)).
- **타깃 테이블에 이전 실행의 행이 남아 있는 경우**, Start Full Load 대화 상자에서 **Drop & reload**를
  선택하세요. 기본값인 *Append*는 그 행을 그대로 둡니다.

## G. 다음으로

- **마이그레이션 계획과 유형 선택:** [0장 — 시작하기 전에](00-before-you-begin.md).
- **한계 확인:** [6장 — 한계](06-limitations.md).
- **Cut over:** [10장 — Cut over](10-cut-over.md).

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [10. Cut over](10-cut-over.md) | [부록: 성능 테스트 결과](12-performance-test-results.md) |
