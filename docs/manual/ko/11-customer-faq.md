# 11. 고객 FAQ

_언어: [English](../en/11-customer-faq.md) | **한국어** | [日本語](../ja/11-customer-faq.md)_

> **이전:** [10. 결론](10-conclusion.md)

고객이 가장 많이 묻는 질문 — **Full Load**, **CDC**, **제약(Limitation)**, **고려해야 할 점** — 에
짧게 답합니다. 각 항목은 상세 내용이 있는 장으로 연결됩니다. 딱 하나만 먼저 읽는다면
[0장 — 시작하기 전에](00-before-you-begin.md)를 읽으세요.

---

## A. 시작하기 & 일반

**Q1. 이 도구는 무엇을 어느 방향으로 마이그레이션하나요?**

Amazon **RDS / Aurora MySQL 또는 PostgreSQL → Amazon Aurora DSQL**, 단방향입니다. 지원 소스는 **RDS
for MySQL**과 **Aurora MySQL**(**5.7 / 8.0 / 8.4**), 그리고 **RDS for PostgreSQL**과 **Aurora
PostgreSQL**(**PG 13–18**; 도구는 하드한 버전 하한/상한을 강제하지 않음)입니다. 두 경로 모두 —
Schema Conversion, Full Load, CDC, cut over — 테스트에서 체크섬까지 포함해 **end-to-end로
검증**되었습니다. 버전 업그레이드가 아니라 **이기종(heterogeneous)** 마이그레이션입니다: MySQL에서는
**MySQL → PostgreSQL 방언 → DSQL 제약**, PostgreSQL에서는 **거의 동일한(near-identity) PG → DSQL**
패스스루 경로입니다.

**소스는 읽기 전용**이며, 예외는 CDC의 몇 가지 부수적 쓰기뿐입니다: PostgreSQL의 논리 복제 슬롯과
publication(teardown 시 삭제), 재키잉된 테이블의 `REPLICA IDENTITY FULL`, 그리고 `gtid_mode=ON`이
아닌 소스에서의 MySQL Full load + CDC 실행이 하는 `FLUSH BINARY LOGS` 한 번(`RELOAD`가 필요하고
데이터는 쓰지 않음)입니다. 정확한 목록은 [0장](00-before-you-begin.md)에 있습니다.

**Q2. Aurora DSQL을 내 소스 엔진(Aurora MySQL / PostgreSQL)의 드롭인 대체로 그대로 쓸 수 있나요?**

아니요. DSQL은 **PostgreSQL** 와이어 프로토콜을 쓰고, 짧은 수명의 **IAM 토큰**으로 인증(비밀번호
없음)하며, 락 대신 **낙관적 동시성 제어**(OCC)를 사용하고, 수평 확장에 맞지 않는 기능을 의도적으로
제외합니다 — **트랜잭션당 행 수 제한, 값당 1 MiB 제한, 이벤트 스케줄러 없음** 등(트리거와
PL/pgSQL 함수·프로시저는 지원되지만, 도구가 마이그레이션하지는 않습니다). 따라서
애플리케이션을 코드 변경 없이 DSQL로 그냥 연결할 수는 없고, 스키마와 일부 애플리케이션 로직을 DSQL에
맞게 바꿔야 합니다. 어디를 바꿔야 하는지는 Evaluation(1단계)이 정확히 알려줍니다.

**Q3. 로컬 실행, ECS Fargate 배포, 단일 EC2 호스트 실행 중 무엇을 골라야 하나요?**

셋 다 같은 웹 UI이며, 용도에 따라 고르면 됩니다:

| 선택지 | 이럴 때 | 내용 |
|---|---|---|
| **로컬 실행** | 빠른 평가나 소규모 작업 | 노트북/워크스테이션에서 띄우는 웹 UI(기본 `http://127.0.0.1:8080`). 시작이 가장 빠릅니다 |
| **AWS(ECS Fargate) 배포** | 실제 운영 마이그레이션 | Application Load Balancer 뒤의 단일 태스크(선택적으로 Amazon Cognito 인증). 팀이 함께 접근하고 오래 걸리는 마이그레이션을 안정적으로 진행할 수 있습니다 |
| **단일 EC2 호스트 실행**(소스에서) | 컨테이너/ECR나 AWS Lambda를 쓸 수 없는 계정 | 같은 엔진이 VPC 안에서 소스 그대로(`git clone` + `uv` + systemd 서비스) 실행됩니다. SSM 포트포워드로 접속하고 상태는 보존형 EBS 볼륨에 두며, Fargate의 ALB/ECR/Cognito 프런트도어는 없습니다 |

어느 쪽이든 소스는 읽기 전용으로만 접근합니다. 로컬·Fargate 실행 방법은
[1장 §1.2·§1.3](01-setup.md)에, EC2 호스트 경로는
[배포 가이드](../../../deploy/DEPLOYMENT.ko.md#단일-ec2-호스트에서-실행-소스에서-lambda-free)에
있습니다.

**Q4. 소스와 타깃은 같은 AWS 리전이어야 하나요?**

**네.** 소스와 타깃은 **같은 리전**이어야 하고, 선택적 CDC 파이프라인도 단일 리전/VPC에서
실행됩니다. **교차 리전 마이그레이션은 지원하지 않습니다.**

**Q5. 두 가지 데이터 경로는 무엇이고, 저는 어느 것이 필요한가요?**

| 상황 | 사용 |
|---|---|
| 일회성 마이그레이션; 짧은 유지보수 쓰기 정지 허용 가능 | **Full Load만** — 스트리밍 인프라 없음, 상시 비용 없음. |
| 대규모 / 지속적; **거의 무중단** 컷오버 필요 | **Full Load + CDC** — 누락 없이 이어지는 인계(gapless handoff)로 소스가 살아 있는 동안 DSQL이 수렴. |

CDC는 실제 구성요소(MSK, MSK Connect, 싱크 커넥터)를 추가하며 **배포된 동안 비용이 발생**합니다.
지속 복제가 정말 필요할 때만 쓰세요; 아니면 Full Load만으로 더 단순하고 저렴합니다.
[10장 §10.1](10-conclusion.md#101-어떤-경로가-필요한가) 참조.

**Q6. 도구가 애플리케이션 컷오버까지 해주나요?**

아니요. 도구는 **평가·변환·적재·스트리밍·검증**까지 해 주지만, 애플리케이션을 *언제* 어떻게 DSQL로
전환할지는 고객만이 내릴 수 있는 운영 판단입니다. 대신 도구는 전환해도 되는지를 **증거로 뒷받침**해
줍니다 — Validation의 최종 판정과, CDC를 쓰는 경우 누락 없이 이어지는 복제 스트림을 제공합니다. 실제
전환은 도구가 화면에 보여 주는 **단계별 안내**(runbook)를 따라 직접 수행하면 됩니다
([10장 §10.3](10-conclusion.md#103-cut-over-애플리케이션을-dsql로-전환) 참조).

---

## B. Full Load (벌크 복사)

**Q7. Full Load는 어떻게 동작하고, 초대형 테이블에도 안전한가요?**

Full Load는 도구의 **자체 벌크 로더**(Debezium 스냅샷이 아님)입니다. 소스 행을 **기본 키 keyset
페이지네이션**(`OFFSET` 안 씀)으로 **스트리밍**하며 흐르는 대로 씁니다. 따라서 **테이블 크기와
무관하게 메모리는 한 페이지로 제한**되어 전체 테이블이 RAM에 올라가지 않습니다. **대용량** 소스와
초대형 테이블을 위해 설계됐습니다. [3장 — Full Load](03-full-load.md) 참조.

**Q8. Full Load를 여러 번 실행해도 안전한가요? 중간에 멈추면 어떻게 되나요?**

네, 몇 번을 다시 실행해도 안전합니다. 행은 제한된 병렬도로 배치 단위로 적재되며, 이미 들어간 행은
다시 넣어도 중복되지 않습니다(`INSERT … ON CONFLICT` 방식). 로드가 **중간에 멈추면**(크래시·정지·
태스크 교체) 끝난 테이블은 그대로 유지되고, **Retry unfinished tables**가 끝나지 않은 테이블마다
**처음부터** 다시 적재하면서 이미 쓴 행은 건너뜁니다(**Drop & reload**면 테이블을 먼저 다시 만듦).
한 번도 안 멈춘 것과 똑같은 결과로 수렴합니다 — **중복도 누락도 없습니다.** 다만 끝나기 직전에 멈춘
아주 큰 테이블도 처음부터 다시 읽습니다. 테이블별 실패는 서로 격리되어, 한 테이블에 문제가 생겨도
나머지 테이블 적재는 계속됩니다.

**Q8a. 적재 중에 소스 Aurora 클러스터가 failover되면 어떻게 되나요?**

자동으로 처리됩니다. writer 승격(패치, 인스턴스 교체, AZ 이벤트)은 열려 있는 소스 연결을 모두
끊으므로 수 시간짜리 적재는 이를 만나게 됩니다. 해당 테이블은 새 consistent snapshot으로 **자동으로
다시 읽습니다**(기본 3회, 15초 → 30초 → 60초 백오프 — DNS가 승격된 writer로 재지정될 시간을 줍니다).
이미 쓰인 행은 건너뛰므로 재시도 비용은 재읽기 I/O일 뿐 행이 중복되지는 않습니다.

Full load + CDC에서는 실행의 시작 지점부터 재생되는 스트림이 두 읽기 사이에 바뀐 모든 행을
바로잡습니다. Full load only에서는 소스에 쓰기가 있었다면 **Drop & reload**로 다시 실행하세요.
별도 스냅샷 부분으로 나누어 읽는 MySQL 테이블(*Reader shards per large table*을 2 이상으로 명시,
[§3.8](03-full-load.md#38-병렬-적재))은 다시 읽지 않습니다: 그 테이블이 실패하고,
**Retry unfinished tables**가 다시 적재합니다.

**연결 수준** 실패만 재시도하며, 데이터·스키마 오류는 즉시 실패합니다. 재시도가 모두 소진되면 테이블
오류 메시지가 그렇게 알려 주며, 다시 실행하는 것은 안전합니다.
`DSQL_MIGRATOR_FULL_LOAD_SOURCE_RETRY_ATTEMPTS`로 횟수를 조정할 수 있습니다(1 = 재시도 없음).

**Q9. Full Load는 소스에 바이너리 로깅이 필요한가요?**

**아니요.** Full Load만이라면 CDC 전제조건이 전혀 필요 없습니다(MySQL은 바이너리 로그·복제 사용자
불필요; PostgreSQL은 `wal_level=logical`·복제 슬롯·publication 불필요). 어느 엔진이든 일반 읽기 전용
연결로 소스를 읽습니다. 그 전제조건은 **CDC**에만 필요합니다(Q12).

**Q10. Full Load 처리량을 튜닝할 수 있나요?**

네. 다만 기본값에 이미 실측 결과가 반영되어 있습니다: 큰 테이블은 기본 키 구간으로 나누어 읽고 쓰며,
동시 진행 배치는 키 범위당 2개(*Batches per table*이 더 작지 않으면 테이블 또는 부분당 최소 4개),
실행당 128개로 제한되므로 실행의 DSQL 연결 수는 클러스터 쿼터 안에 넉넉히 머뭅니다. 큰 실행에서 올릴
설정은 `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM`(*Tables in parallel*, 기본 4)입니다: 태스크의
vCPU 수(최대 16)로 설정하고, 바쁜 소스를 보호하려면 낮추세요. `…_BATCH_PARALLELISM`(테이블당 동시
진행 배치 수, 기본 8)과 `…_BATCH_ROWS`(쓰기당 행 수, 기본 2000, DSQL의 3000행으로 하드 상한)는 바꿀
일이 드뭅니다. 범위를 벗어나거나 정수가 아닌 값은 무시되지 않고 거부되며, 바꾼 환경 변수는 재시작한
뒤에야(Fargate에서는 재배포) 반영되지만, **Settings → Full Load**에서 바꾼 값은 재시작 없이 다음
실행에 반영되고 재시작 시 초기화됩니다. README의
[환경 변수 레퍼런스](../../../README.ko.md#설정-고급--보통은-건드릴-필요-없음)와
[7장 §7.2](07-performance-and-tuning.md#72-병렬수-튜닝)를 참조하세요.

**Q11. 병렬도를 올려도 왜 빨라지지 않을 때가 있나요?**

DSQL은 데이터를 **기본 키 기준으로** 여러 노드에 나눠 저장하며, 테이블의 키 범위 하나에 대한 쓰기는
배치 크기나 동시 진행 배치 수와 관계없이 약 20,000 rows/s로 처리되기 때문입니다(2026년 10월, Aurora
DSQL의 2026년 11월 스토리지 업그레이드 이전에 측정한 값이며, AWS에 따르면 이 업그레이드는 쓰기
처리량을 높이고 기본 키가 항상 증가하는 테이블에서 가장 크게 높입니다): 동시 진행을 늘려도
그 범위에서 기다리기만 하고, 커밋 지연과 비용만 늘어납니다. 처리량을 늘리는 것은 테이블의 쓰기를 여러
키 범위로 분산하는 것이며, Full Load는 큰 테이블에 대해 기본으로 이를 합니다. MySQL에서는 태스크의
CPU(동시에 적재되는 테이블마다 코어 약 하나)도 한계가 될 수
있습니다([§7.2](07-performance-and-tuning.md#72-병렬수-튜닝)). 컷오버 후에는 단조 증가하는 PK(MySQL
`AUTO_INCREMENT`, 또는 PostgreSQL `serial` / `IDENTITY` / 시퀀스 기반 키)가 모든 삽입을 **맨 끝(가장
큰 키) 구간 한 곳에만 몰리게 하는** 쓰기 핫스팟을 만듭니다. 그래서 Evaluation 단계에서 소스 엔진과
무관하게 그런 단조 증가 PK를 미리 짚어 주고, Schema Conversion에서 **PK 전략**(캐싱 적용 identity
컬럼 — 생성 키의 기본값 / 정수 그대로 유지 / 복합 키)을 선택할 수 있게 해 줍니다.
[7장 §7.1](07-performance-and-tuning.md#기본-키-전략--핫-파티션-회피) 참조.

---

## C. CDC (스트리밍 복제)

**Q12. CDC는 소스에 무엇을 요구하나요?**

소스 엔진에 따라 다릅니다. 전제조건 게이트는 필수 항목이 갖춰지기 전까지 **CDC 시작을 막고**,
나머지는 **경고**(비차단)만 합니다.

**MySQL 소스**

- **필수:** **행 전체 이미지를 남기는 ROW 포맷** 바이너리 로그(`binlog_format=ROW`,
  `binlog_row_image=FULL`)와 **복제 권한**을 가진 사용자. RDS/Aurora에서는 `my.cnf`가 아니라
  파라미터 그룹과 `mysql.rds_set_configuration`으로 설정합니다.
- Full Load가 기록한 워터마크 시점의 로그가 CDC를 시작할 때까지 남아 있도록 **binlog 보존 기간을
  늘리세요**(Aurora MySQL은 기본적으로 약 24시간만 보관). 보존 기간이 너무 짧아 보이면 경고만
  합니다.

**PostgreSQL 소스**

- **필수:** `wal_level=logical`(RDS/Aurora: 커스텀 파라미터 그룹에서 `rds.logical_replication=1`을
  설정한 뒤 writer 재부팅), **복제 권한을 가진 사용자**, standby/reader가 아닌 클러스터 **writer**,
  그리고 복제되는 모든 테이블의 쓸 수 있는 **`REPLICA IDENTITY`**(`FULL`은 어떤 테이블에도 동작하되
  PostgreSQL 18에서 생성 컬럼이 있는 테이블은 예외; 파티션된 테이블은 모든 파티션에 필요).
- 복제 슬롯 / `max_wal_senders` 여유는 **경고**만 합니다.
- 설정할 **binlog 보존 개념은 없습니다**: 도구가 publication과 논리 슬롯을 자동으로 만들고 WAL은
  슬롯이 고정하므로 `wal_status`를 지켜보세요. 비활성·미소비 슬롯이 소스 디스크를 채울 수 있습니다.

[§1.6](01-setup.md#16-cdc를-위한-소스-준비)과
[6장 §6.2](06-limitations.md#62-마이그레이션-프로세스-한계)를 참조하세요.

**Q13. Full Load에서 CDC로 넘어갈 때 어떻게 누락 없이 이어지나요?**

Full Load는 일관된 스냅샷 지점에서 **워터마크**(복제를 이어갈 위치 표시)를 기록합니다 — MySQL 소스는
**binlog/GTID 위치**, PostgreSQL 소스는 미리 생성한 논리 복제 슬롯에 고정된 **WAL LSN**입니다. CDC는
**바로 그 지점부터** 스트리밍을 시작하고, 변경을 PK 기준으로 적용하기 때문에 스냅샷과 스트림이 일부
겹치더라도 **같은 행이 두 번 들어가지 않습니다.** 그래서 빠진 구간(gap)도, 중복 적용도 없이 매끄럽게
이어집니다. [4장 — CDC](04-cdc-and-dsql-constraints.md) 참조.

**Q14. CDC는 무엇을 복제하고, 무엇을 복제하지 않나요?**

CDC가 복제하는 것은 **행 데이터가 실제로 어떻게 바뀌었는지의 결과**(INSERT/UPDATE/DELETE로
추가·변경· 삭제된 행)입니다. 반대로 다음 두 가지는 복제하지 **않습니다.**

- **소스에서 실행한 SQL 문 자체는 재실행하지 않습니다.** 예를 들어 소스에서
  `UPDATE orders SET status='done' WHERE ...` 같은 조건부 대량 UPDATE를 돌려도, 그 SQL을 DSQL에서
  다시 실행하는 게 아니라 **그 결과로 바뀐 개별 행들만** 하나씩 반영합니다(결과는 같지만 방식이
  다릅니다).
- **스키마 변경(DDL)은 복제하지 않습니다.** 그래서 CDC가 도는 **도중에 소스 스키마를 바꾸면**(예:
  컬럼 추가) 그 변경은 DSQL로 자동 반영되지 않으므로, **Aurora DSQL에 대응하는 변경을 직접** 해
  주어야 합니다 (추가되거나 이름이 바뀐 컬럼은 **Fix target schema…**, 그 밖에는 `ALTER` 또는 §4.2의
  재생성. CDC가 스트리밍하는 동안 Schema Conversion의 Apply는 차단됨).

타깃 테이블 구조와 더 이상 맞지 않는 행은 대부분 **DLQ(데드레터 큐)로 격리**되고, 그 테이블이
CHECKSUM으로 일치할 때까지 Cut over를 보류합니다. 하지만 일부 변경은 dead letter 없이 쓰이므로, 소스
DDL 뒤에는 CHECKSUM으로 검증하세요.
[4장 §4.2](04-cdc-and-dsql-constraints.md#42-cdc는-스키마가-아니라-데이터를-복제--중요)를
참조하세요.

**Q15. 왜 표준 JDBC 싱크가 아니라 커스텀 DSQL 싱크 커넥터인가요?**

표준 싱크가 처리하지 못하는 DSQL 고유의 사유가 3가지 있습니다. (1) 쓰기 충돌(`40001`)이 나면 **배치
트랜잭션 전체**(멱등적이고 PK 기준인 upsert/delete)를 **지수 백오프 + 풀 지터(full jitter)**와 함께
다시 실행해야 합니다. (2) 짧은 수명의 **IAM 토큰을 발급·갱신**해 수 시간짜리 스트림이 인증 만료
때문에 멈추지 않게 해야 합니다. (3) DSQL의 3000행 / 1 MiB 한도를 지키고 처리 불가한(poison) 행은
DLQ로 보내야 합니다. 자세한 내용은 [4장 §4.1](04-cdc-and-dsql-constraints.md#41-파이프라인)을
참조하세요.

**Q16. CDC를 일시정지할 수 있나요? 비용이 드나요?**

CDC 스트리밍 파이프라인(MSK Serverless + MSK Connect, 도구가 만들었다면 NAT 게이트웨이 포함)은 **떠
있는 동안 계속 비용이 발생**하며, 비용 없이 잠시 멈춰 두는 "일시정지" 기능은 없습니다. 그러니
컷오버가 끝나면 CDC 스택을 내려 주세요(**Start over(우측 상단)** → *Delete all CDC infrastructure*;
Cut over 런북이 이곳으로 안내합니다). 참고로 **Full Load만** 쓰는 경우에는 이런 스트리밍 인프라를
**아예 만들지 않으므로** 상시 비용이 없습니다.
[6장 §6.2](06-limitations.md#62-마이그레이션-프로세스-한계)를 참조하세요.

**Q17. CDC 단계들은 얼마나 걸리고, 왜 그렇게 오래 걸리나요?**

CDC에는 오래 걸리는 작업이 **세 개** 있고, 서로 별개입니다. 세 개를 모두 감안해 계획하세요(인프라가
이미 올라와 있으니 *Start CDC*는 금방 끝난다고 생각하는 것이 흔한 착오입니다):

| 작업 | 일반적 소요 | 시간을 지배하는 요소 |
|---|---|---|
| **Deploy CDC infrastructure** | **~15~20분** | MSK Serverless 클러스터가 준비 상태가 될 때까지의 대기 |
| **Start CDC** (커넥터 생성) | **~20~30분** | 각 MSK Connect 커넥터가 `CREATING → RUNNING`이 되는 시간 |
| **Delete CDC infrastructure** | **~15~25분** | VPC 연결 Lambda의 ENI 정리(아래 참고) |

순간적으로 끝나지 않는 것은 정상입니다. **배포**는 MSK Serverless 클러스터가 준비될 때까지
기다립니다(AWS 측 시간이라 조정할 여지가 없음). **Start CDC**는 MSK Connect 커넥터 2개(소스 =
Debezium, 싱크 = DSQL)를 한 번의 패스로 생성하고 둘 다 `RUNNING`이 되기를 기다리는데 수 분이
걸리므로, 인프라 배포와 별도로 계획하세요. MySQL 소스의 **철거**는 마지막에 남는 VPC 안의 오프셋
시더 Lambda를 지울 때 AWS가 그 Lambda가 쓰던 네트워크 인터페이스(ENI)를 정리해야 해서 최대 ~20분까지
걸립니다. **PostgreSQL** 철거에는 그런 Lambda가 없어 ENI 정리 지연도 없습니다.

> **팁:** 반복 테스트나 재시작 시에는 전체 삭제 후 재생성보다 기존 인프라를 유지한 채 재시작하는
> 편이 ~20분의 ENI 정리 지연을 피할 수 있어 유리합니다. **Stop CDC**는 MSK
> 클러스터·플러그인·VPC·IAM을 보존하고 커넥터 2개만 제거하므로, 이후 **Start CDC**는 인프라 대기를
> 건너뛰고 멈춘 지점에서 재개합니다 — MySQL 소스는 클러스터의 `connect-offsets` 토픽에 남아 있는
> 오프셋에서, PostgreSQL 소스는 논리 슬롯의 LSN 위치에서요. 다만 Stop CDC는 싱크를 드레인하지
> 않으므로, 그때까지 싱크가 적용하지 않은 변경은 CDC 토픽에서 적용됩니다: 그 재개에 빈틈이 없는 것은
> 토픽이 그 변경을 아직 보존하는 동안(MSK에서의 보존 기간)뿐입니다. PostgreSQL 소스에서 그 기간이
> 지난 뒤의 경로는 [§4.3](04-cdc-and-dsql-constraints.md)에 있습니다. 컷오버가 끝나 더 이상 CDC가
> 필요 없을 때 최종적으로 철거하세요.

이 작업들은 각각 **결과**(성공/실패와 소요 시간)를 활동 로그에 기록하므로, 예컨대 컷오버 전에 실행한
Stop이 실제로 완료되었는지를 나중에 확인할 수 있습니다.

---

## D. 스키마 & 타입 변환

**Q18. 도구는 무엇이 이전 가능한지 어떻게 판단하나요?**

Evaluation 단계가 **모든 객체**를 세 등급으로 분류해 알려 줍니다.

- **AUTO** — 사람 손 없이 자동으로 변환됩니다.
- **MANUAL** — 변환은 되지만, 결정이나 애플리케이션 쪽 변경이 필요합니다.
- **UNSUPPORTED** — 자동 변환이 불가능해 재설계가 필요합니다.

여기에 예상 작업량과 이름 충돌 여부까지 함께 보여 줍니다. 데이터를 적재하기 **전에** 모든
UNSUPPORTED 항목을 해결하고, 각 MANUAL 항목을 어떻게 처리할지 정해 두세요.
[2장](02-evaluation-and-schema-conversion.md)을 참조하세요.

**Q19. 소스 데이터 타입은 DSQL로 어떻게 매핑되나요?**

**MySQL 소스**의 경우, 주요 매핑은 다음과 같습니다.

| MySQL 타입 | Aurora DSQL 타입 | 비고 |
|---|---|---|
| `TINYINT(1)` | `boolean` | MySQL의 boolean 관례. |
| `…INT UNSIGNED` (unsigned 정수) | `smallint` / `integer` / `bigint` / `numeric(20,0)` | 더 넓은 타입으로 **무손실 확장**. |
| `BIT(n)` | 크기별 정수(`smallint`~`numeric(20,0)`) | DSQL에 `BIT` 타입 없음. |
| `DECIMAL(p,s)` | `numeric(p,s)` | 정밀도·스케일 유지(Aurora DSQL은 정밀도 1000까지 허용). |
| `DATETIME` | `timestamp` | 벽시계를 그대로 복사(시간대 이동 없음). 시계를 읽는 기본값은 소스의 시간대를 명시(`SOURCE_TIME_ZONE`). |
| `ENUM` | `text` + `CHECK` | DSQL에 `ENUM` 없음. |
| `BLOB` / `BINARY` | `bytea` | 원시 바이트 보존. |
| `JSON` | `json` | |

**모든 타입의 전체 매핑표**(각 타입의 Aurora DSQL 타입과 알아 둘 점)는
[2장 §2.3](02-evaluation-and-schema-conversion.md#23-타입-매핑-참조)에 있습니다. Full Load 로더와
CDC 싱크가 동일한 매핑을 따르므로, 어느 경로로 옮겨도 같은 행이 동일하게 적재됩니다.

**PostgreSQL 소스**의 경우, 변환과 데이터 경로는 **거의 동일한(near-identity) PG-16 → DSQL
패스스루**입니다: Aurora DSQL이 지원하는 타입은 **그대로** 넘어갑니다. 단, 길이 없는
`character varying`은 `text`로 생성됩니다(Aurora DSQL은 그런 `varchar`의 값을 65,535바이트까지,
`text`의 값을 1 MiB까지 받습니다). 대응이 없는 타입은 값을
보존하는 대체 타입이 있으면 경고와 함께 바뀌고 **MANUAL**로 평가됩니다(애플리케이션이 맞춤): 배열 →
`jsonb` 또는 자식 테이블; `money` → `numeric(23,4)`; `enum`, 기하(geometric), `xml`, `bit`,
`tsvector`, `range` 타입 → `text`. composite 타입이나 pgvector 같은 확장 타입은 대체
타입이 없어 재모델링 전까지 **UNSUPPORTED**입니다. domain은 **MANUAL**입니다: 먼저 Aurora DSQL에
만드세요. `STORED` 생성 컬럼은 **보존**되고, `VIRTUAL` 생성
컬럼은 일반 컬럼이 되어 애플리케이션에서 다시 계산해야 합니다.

**Q20. 외래 키, 트리거, 저장 프로시저는 어떻게 되나요?**

**외래 키는 지원됩니다** — Aurora DSQL이 강제합니다. 도구는 각 소스 FK를 **보존**하고, 적재 후
`ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY … NOT VALID`로 다시 만듭니다. 바로 추가되고, 이미 적재된
행은 Aurora DSQL이 백그라운드에서 검증합니다. Full Load 후에는 **Apply foreign keys** 동작으로
적용하고, **CDC** 마이그레이션에서는 싱크가 행을 순서 없이 스트리밍하는 동안 제약이 있으면 안 되므로
**cut over** 시점으로 미룹니다. PostgreSQL 18의 두 가지는 생성하지 않습니다: `NOT ENFORCED`로 선언된
키(`PG_FK_NOT_ENFORCED`)와 `FOREIGN KEY … PERIOD`(`PG_FK_PERIOD`: 애플리케이션에서 강제하세요).
PostgreSQL 키의 `MATCH FULL`과 `DEFERRABLE` / `INITIALLY DEFERRED`는 유지됩니다. 대신 FK를 **떼어
내고** 참조 무결성을 애플리케이션에서 강제할 수도 있습니다. 런타임 비용도 따져 보세요: 관련 테이블
DML은 **추가 읽기**를 발생시키고, 동시 충돌은 재시도 가능한 `40001`이며,
`CASCADE`/`SET NULL`/`SET DEFAULT` 동작은 트랜잭션당 3,000행 한도에 포함됩니다.

**트리거와 저장 프로시저/함수**는 Aurora DSQL이 지원하지만(트리거는 PL/pgSQL 트리거 함수로, 루틴은
SQL이나 PL/pgSQL로), 도구는 이를 마이그레이션하지 않습니다: Evaluation이 각각을 **MANUAL**로 표시하고
다시 만드는 방법을 알려 줍니다(PostgreSQL의 집계 함수나 윈도 함수, 그리고 SQL이나 PL/pgSQL이 아닌
언어로 작성한 루틴은 Aurora DSQL에 대응하는 형태가 없으므로 **UNSUPPORTED**입니다. `TRUNCATE` 때
실행되는 트리거는 Aurora DSQL에 `TRUNCATE`가 없으므로 테이블을 비우는 삭제에서만 동작하는 문장 단위
`DELETE` 트리거로 다시 만듭니다).
MySQL의 것은 PL/pgSQL로 다시 작성하고, PostgreSQL의 것은 대개 그 정의로 그대로 다시 만들 수 있습니다.
트리거는 데이터 적재가 끝난 뒤에(CDC 마이그레이션이라면 최종
드레인 후 cut over 시점에) 만드세요: 복사된 행에는 소스 트리거가 한 일이 이미 담겨 있으므로, 도구가
행을 쓰는 동안 트리거가 있으면 같은 일을 한 번 더 합니다. **예약 작업(scheduled job)**은 Aurora
DSQL에 대응하는 기능이 없습니다: Evaluation은 MySQL Event Scheduler의 이벤트를 각각 UNSUPPORTED로
표시하지만, `pg_cron` 같은 PostgreSQL 스케줄러가 실행하는 작업은 표시하지 않습니다. `pg_cron` 자체는
마이그레이션하는 데이터베이스에 설치되어 있을 때 설치된 확장(`PG_EXTENSION_UNSUPPORTED`)으로만
나열되므로, 그 작업 목록은 직접 확인하세요(`cron.job` 테이블). 둘 다 EventBridge / Lambda로 옮기세요.
[6장 §6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)을 참조하세요.

**Q21. 테이블에 기본 키가 없습니다. 이전할 수 있나요?**

그대로는 옮길 수 없습니다. Aurora DSQL은 기본 키 없는 테이블도 만들 수 있지만, 이 도구는 기본 키가
필요합니다 — Full Load는 PK 기준 keyset으로 읽고 CDC는 키로 변경을 적용합니다. 모든 컬럼이 NOT
NULL인 UNIQUE 인덱스가 있으면 Evaluation이 그 인덱스를 후보로 알려 줍니다. 그래서 기본 키가 없는
테이블은 **UNSUPPORTED로 표시되어** 적재되지 않습니다. 먼저 소스에(또는 재설계 과정에서) 기본 키를
추가한 뒤 진행하세요.

---

## E. 검증 & 정확성

**Q22. 마이그레이션이 정확한지 어떻게 아나요?**

Validation(4단계)이 소스와 타깃을 **점점 더 엄격한 3단계**로 비교해 증거로 확인해 줍니다.

| 검증 단계 | 무엇을 확인하나 | 잡아내는 것 |
|---|---|---|
| **행 수** | 테이블별 소스·타깃의 정확한 `COUNT(*)` 비교 | 행이 통째로 빠졌거나 남았는지 |
| **체크섬**(순서 무관) | 테이블의 모든 행을 양쪽 엔진에서 **동일한 방식**으로 해시해 비교 | 행 수는 같지만 **값이 다른** 경우 |
| **전체 기본 키 조정**(reconciliation) | 양쪽의 **모든 PK**를 정렬 병합해, 타깃에 **없는** PK와 타깃에만 **있는** PK를 정확히 지목 | 어떤 행이 누락/초과됐는지 **행 단위로** |

- 판정이 **MATCH**가 되는 것은 **모든 차이가 설명될 때뿐**입니다: 마이그레이션 중 소스가 계속 변해서
  생긴 **드리프트**(Q23), 일부러 걸러 낸 **초대형 값 격리**(Q24), 아직 **따라잡는 중인 CDC**.
  설명되지 않는 누락/초과가 하나라도 있으면 MATCH가 아닙니다.
- **행 수만 같은 것은 "일치"로 신뢰하지 않습니다.** 테이블은 체크섬과 PK 조정까지 통과해야 합니다.
  선택 옵션인 **Fast sweep**(행 수가 다른 테이블만 깊게 검사)을 켜면 건너뛴 테이블은 *행 수로만
  검증됨*으로 표시되며, 리포트에서 그 테이블들만 깊게 재검사할 수 있습니다.
- **일부 컬럼 타입은 설계상 체크섬에서 제외**됩니다. 엔진 간에 텍스트 형태가 안정적이지 않기
  때문입니다: 부동소수점(MySQL `FLOAT`/`DOUBLE`; PostgreSQL `real`/`double precision`)과 `json`.
  PostgreSQL 소스에서는 `jsonb`가 체크섬에 **포함**됩니다. 행 수, PK 조정, 그 외 모든 컬럼은 계속
  검증됩니다.

**불일치를 고쳤다면 그 테이블만 다시 검사하세요.** 리포트의 실패 테이블마다 **Re-check** 액션(그리고
*Re-check all N*)이 있어 해당 테이블만 다시 비교하고 결과를 리포트에 머지하므로, 수정 하나를
확인하려고 수 시간짜리 검증을 다시 돌릴 필요가 없고 전체 go/no-go 판정도 자동으로 갱신됩니다.

컷오버 전에 이 검증을 돌리면 "아마 맞겠지"가 아니라 **소스와 타깃이 실제로 같다는 증거**로 전환
여부를 결정할 수 있습니다. [5장 — Validation](05-validation.md) 참조.

**Q23. 마이그레이션 중 소스가 계속 바뀌면 검증이 틀리지 않나요?**

아니요, 그 차이를 **원인별로 구분해** 알려 주므로 괜찮습니다. Validation은 현재 소스 위치를 Full
Load 워터마크와 대조해 **drift(변경 누적)**를 보고합니다(MySQL은 **GTID**, GTID를 못 켠 경우 binlog
**file:position**으로, PostgreSQL은 현재 **WAL LSN**을 Full Load LSN과 대조). 그래서 행 수 차이가
**새로 생긴 소스 변경 때문인지**, 아니면 **실제 문제 때문인지**를 구분할 수 있습니다. PostgreSQL
소스에서는 도구가 LSN 기반 drift 수치를 다시 계산하지는 않으니, 대신 CDC 수렴을 지켜보세요. 컷오버
직전 최종 확인을 깨끗하게 하려면, 소스 쓰기를 멈추고 CDC가 남은 변경을 모두 반영할 때까지 기다린 뒤
검증하세요(Q27).

**Q24. DSQL이 저장할 수 없는 행(예: 1 MiB 초과 값)은 어떻게 되나요?**

**절대 조용히 버려지지 않습니다.** Full Load에서는 값당 ~1 MiB 한도를 넘는 값이 **행 단위로
격리(quarantine)**되고(기본 키와 사유를 **에러 로그(error log)**에 기록) 나머지 테이블은 정상
적재됩니다. CDC에서는 그런 행이 **DLQ**로 보내집니다. 파이프라인을 통과조차 못 하는 값(> ~8 MiB)은
**캡처 단계에서 제외**됩니다 — Data Migration 단계의 **Exclude tables & columns**에서 규칙을
추가하거나, 그 안의 *Oversized-LOB candidates* 섹션에서 **+ add rule**을 누르세요. 이 섹션은
Evaluation이 `OVERSIZED_LOB`로 표시하는 컬럼을 보여 주고(단, 제외할 수 없는 키 컬럼과 domain이
`NOT NULL`인 컬럼은 빠집니다.
[13장 §13.5](13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes) 참고),
**Check sizes**로 실제 크기를 잴 수 있습니다. 도구가 쓰는 행에서 제외한 컬럼은 NULL이며, CDC
시작 전에 이미 Aurora DSQL에 있던 행은 그 값을 유지하고 Validation이 그 행을 집계합니다.
[6장 §6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)을 참조하세요.

**Q25. "문제가 생기면 조용히 넘어가지 않고 알린다(loud over silent)"는 게 실제로 무슨 뜻인가요?**

값을 정확히 옮길 수 없을 때, 도구는 **그 사실을 숨긴 채 잘못된 값을 넣는 대신 눈에 띄게
실패**시킵니다. **MySQL 소스** 예:

- `{0,1}` 범위를 벗어난 `TINYINT(1)` 값은 억지로 `true`로 바꾸지 않고, **그 테이블 적재를 멈추고
  알립니다.**
- 표현할 수 없는 범위 밖 `TIME` 값은 잘라서 넣지 않고 **실패로 처리합니다.**

(**PostgreSQL** 소스의 Full Load는 순수 패스스루 — 양쪽 모두 psycopg 네이티브 — 라서 이런 값 변환이
거의 없습니다.) 어느 쪽이든 일부만 적재된 경우 성공한 척하지 않고 **`FAILED`로 명확히 보고합니다.**
이렇게 알려 주므로, 원인이 된 소스 값을 고치거나 해당 컬럼을 제외한 뒤 다시 실행하면 됩니다. 잘못된
데이터가 조용히 타깃에 들어가는 일은 없습니다.

---

## F. 컷오버, 롤백 & 운영

**Q26. 컷오버 시 다운타임이 있나요?**

선택한 경로에 따라 다릅니다.

- **Full Load만** 쓰면, 소스 쓰기를 멈춘 뒤 로드와 검증을 하는 동안이 다운타임입니다. 즉 **"쓰기
  정지 → 적재 → 검증"에 걸리는 시간만큼** 애플리케이션이 멈춥니다.
- **Full Load + CDC**를 쓰면 다운타임이 훨씬 짧아집니다. CDC가 소스가 **계속 서비스되는 동안**
  변경을 실시간으로 DSQL에 따라붙게 해 주므로, 맨 마지막에 **남은 변경분이 다 반영되기를 기다리고
  간단히 동작을 확인하는 시간**만 멈추면 됩니다.

자세한 컷오버 순서는 Q27을 참고하세요.

**Q27. 안전한 컷오버 순서는?**

CDC를 쓰는 경우, 다음 순서로 진행하세요.

1. **CDC가 소스를 충분히 따라잡을 때까지** 기다립니다.
2. **소스 쓰기를 멈춥니다**(애플리케이션을 읽기 전용/점검 모드로).
3. **남은 변경분이 모두 반영될 때까지**(복제 지연이 0이 될 때까지) 기다립니다 — 이제 MySQL과 DSQL의
   데이터가 같아집니다.
4. **Validation을 다시 실행**해, **깨끗한 MATCH일 때만** 컷오버를 진행합니다.
5. 애플리케이션을 **DSQL로 연결을 바꾸고**, 핵심 기능이 정상 동작하는지 확인합니다.
6. **CDC 인프라는 맨 마지막에 제거**합니다.

Full Load만 쓰는 경우를 포함한 전체 컷오버 절차는
[10장 §10.3](10-conclusion.md#103-cut-over-애플리케이션을-dsql로-전환)에 있습니다.

**Q28. 롤백할 수 있나요?**

미리 계획해 두면 가능합니다. DSQL로 완전히 넘어가도 된다고 확정하기 전까지는, 소스를 **읽기 전용
상태로 그대로 두고 절대 삭제하지 마세요.**

- 애플리케이션을 **아직 DSQL로 바꾸기 전**이라면 롤백이 아주 간단합니다. 소스가 손대지 않은 채로
  여전히 원본 데이터를 그대로 갖고 있으니, 그냥 소스를 계속 쓰면 됩니다.
- 애플리케이션이 **DSQL에 쓰기를 시작한 이후**라면 주의가 필요합니다. 그때 새로 생긴 데이터는
  **DSQL에만** 있고 소스에는 없습니다(이 도구는 소스 → DSQL 한 방향으로만 복제하며, **반대 방향은
  복제하지 않습니다**). 따라서 이 시점에 롤백하려면 그 데이터를 직접 소스로 맞춰 넣어야 합니다.

그러니 **"어느 시점까지를 롤백 가능 지점으로 볼지"를 컷오버 전에 미리 정해 두는 것**이 중요합니다.
애플리케이션을 전환하기 전에 Aurora DSQL 클러스터의 특정 시점 복구(point-in-time recovery)를
켜거나(기본값은 꺼져 있음) AWS Backup으로 클러스터를 백업해 두세요. 복원하면 새 엔드포인트를 가진 새
클러스터가 만들어집니다.

**Q29. 어떤 자격증명·권한이 필요하고, 데이터는 어떻게 보호되나요?**

소스는 **MySQL 또는 PostgreSQL**에 대한 일반 **읽기 전용 연결**(비밀번호, 또는 AWS Secrets Manager
사용자명/비밀번호 — **IAM은 아님**; IAM 토큰 인증은 타깃 DSQL 전용)을 사용하며, CDC에는 복제 권한이
더 필요하고, MySQL Full load + CDC 실행에는 소스가 `gtid_mode=ON`이 아니면 `RELOAD`도
필요합니다([§1.6](01-setup.md#16-cdc를-위한-소스-준비)). 타깃은 DSQL의 **IAM 토큰 인증**(DB 비밀번호
없음)을 사용하며, 모든 연결은 **TLS**로 암호화됩니다. 자격증명은 **세션 메모리에만** 존재하고
디스크·로그·리포트·작업 기록 어디에도 저장되지 않으며, 로그와 리포트에는 기본 키와 건수만 남고
**실제 행 값은 절대 기록하지 않습니다.** 선택적 AI 보조 기능(Amazon Bedrock, 기본은 꺼짐)은
**제안만** 하며 CDC 데이터 경로에는 **전혀** 관여하지 않습니다.

필요한 AWS 권한 자체는 실행 방식(로컬/Fargate)과 무관하게 같지만, **그 권한이 어디에 붙느냐**가
다릅니다. **로컬 실행**은 표준 자격증명 체인(`~/.aws`, 환경 변수, `AWS_PROFILE`, SSO)으로 **실행하는
사용자 본인의 IAM 신원**을 그대로 쓰므로 그 신원이 권한을 직접 가져야 합니다(CDC는 아래 표 마지막
행의 넓은 인프라 생성 권한까지). **Fargate**에서는 CloudFormation이 **최소 권한 Task Role**을
만들고, CDC 인프라 배포 같은 특권 작업은 상시 실행되는 태스크가 아니라 **전용 배포
역할(CdcDeployRole)을 그 작업이 진행되는 동안에만 맡아(assume)** 수행합니다. (다만 app-stack을
**최초 배포하는 사람**은 IAM 역할을 만들 권한이 한 번 필요합니다.)

작업별 구체적 IAM 액션입니다(**Fargate에서는 자동 생성된 Task Role에 붙으므로 직접 작성할 필요
없음**, **로컬 실행 시에는 사용자 본인 신원이 이 액션들을 직접 보유**해야 함):

| 대상 | IAM 액션 (최소) |
|---|---|
| **타깃 DSQL (항상)** | `dsql:DbConnect`, `dsql:DbConnectAdmin`(IAM 토큰 발급), `dsql:GetCluster` |
| **소스 (항상)** | IAM 액션 없음 — 읽기 전용 MySQL 또는 PostgreSQL 사용자/비밀번호(또는 아래 Secrets Manager 시크릿); CDC에는 복제 권한이 더 필요하고, MySQL Full load + CDC 실행에는 소스가 `gtid_mode=ON`이 아니면 `RELOAD`도 필요 |
| **소스 시크릿 (선택)** | `secretsmanager:GetSecretValue` — 소스 자격증명이 Secrets Manager 시크릿에 있을 때만 |
| **AI 어시스트 (선택)** | `bedrock:InvokeModel`, `bedrock:InvokeModelWithResponseStream` — Fargate 스택은 `BedrockModelArns`로 좁히지 않으면 모든 Anthropic 모델(EC2 스택은 선택 모델로 스코핑); AI 켤 때만 |
| **CDC — 파이프라인 배포/철거** | cdc-stack이 요구하는 넓은 인프라 생성 권한: `cloudformation:CreateStack`/`UpdateStack`/`DeleteStack`/`Describe*`/`GetTemplate`; 광범위한 `ec2:*`(VPC 서브넷·NAT·EIP·라우트 테이블·보안 그룹·VPC 엔드포인트·네트워크 인터페이스); `iam:CreateRole`/`AttachRolePolicy`/`PassRole`/…(커넥터 역할); `kafka:*` / `kafkaconnect:*`(MSK Serverless + MSK Connect); `logs:*`; 플러그인 버킷에 대한 `s3:*`. Full Load만 하는 경우 **전혀 필요 없음**. |

> **Full Load만**이면 위 표의 앞 3행만 필요합니다. **CDC**는 마지막 행(넓은 인프라 생성 권한)이
> 추가됩니다. Fargate에서는 이 권한이 격리된 `CdcDeployRole`(배포/철거 중에만 assume)에 있어 상시
> 태스크는 절대 보유하지 않지만, **로컬 실행 시에는 사용자 본인 신원이 CDC 행 전체를 보유**해야
> 하므로 CDC에는 Fargate를 권장합니다.

**CDC 소스 시크릿.** 소스를 사용자명과 비밀번호로 연결했다면 **Deploy CDC infrastructure**가
그 자격증명을 Secrets Manager 시크릿 `mysql-dsql-migrator/cdc/<CDC 스택 이름>/source`에
저장합니다. Debezium 커넥터는 자격증명을 Secrets Manager에서만 읽기 때문입니다.
**Delete CDC infrastructure**는 이 시크릿의 삭제를 예약합니다. 시크릿은 AWS 관리형 키
`aws/secretsmanager`로 암호화되며, `DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID`가 고객 관리형 KMS
키(키 ID, ARN 또는 별칭)를 지정하면 그 키로 암호화됩니다. 이 설정은 **Deploy CDC
infrastructure**가 시크릿을 새로 만들 때만 적용됩니다. 이미 있는 시크릿은 원래 키를 그대로 쓰며,
**Delete CDC infrastructure**가 삭제를 예약한 지 7일이 지나지 않은 시크릿도 다음 배포가 복원하므로
마찬가지입니다. 그러니 이 변수는 첫 **Deploy CDC infrastructure** 전에 설정하세요. 어느 스택도
그런 키에 대한 권한을 부여하지 않으므로, 키 정책이 앱이 실행되는 신원(로컬에서는 본인 신원,
EC2 호스트에서는 호스트 역할)에게는 Secrets Manager를 통한 사용(`kms:GenerateDataKey`,
`kms:Decrypt`)을, CDC 커넥터 역할(이름은 CDC 스택이 생성)에게는 복호화(`kms:Decrypt`)를 허용해야
합니다. 예를 들어 AWS 관리형 키 자체의 정책처럼, 이 계정의 보안 주체(`kms:CallerAccount`)에게
`secretsmanager.<region>.amazonaws.com`을 통한 경우(`kms:ViaService`)에만 둘 다 허용합니다.
로컬 실행에서는 앱을 시작하는 셸에서 이 변수를 export 하세요(앱은 `.env`에서 이 값을 읽지
않습니다). ECS Fargate 템플릿에는 이를 위한 파라미터가 없습니다. 단일 EC2 호스트에서는 SSM
세션에서 `/etc/dsql-migrator.env`를 열지 말고 줄을 추가하세요. 이 파일에는 앱의 쿠키 서명
시크릿도 들어 있어서, 편집기나 `cat`으로 열면 시크릿이 화면에 나오고, Session Manager가 세션
로그를 남긴다면 로그에도 남습니다.
`echo 'DSQL_MIGRATOR_CDC_SECRET_KMS_KEY_ID=<key>' | sudo tee -a /etc/dsql-migrator.env >/dev/null`을
실행한 다음 `sudo systemctl restart dsql-migrator`로 앱을 재시작하세요. 실제 배포 환경에서는
테스트하지 않았습니다.

**Q30. 여러 마이그레이션을 동시에 하거나 도구를 수평 확장할 수 있나요?**

AWS에 배포하는 형태는 **ECS Fargate 태스크 하나로 동작**하며, **태스크를 두 개 이상 늘려 실행하지
마세요.** 작업·세션 상태는 이미 도구가 관리하는 S3 버킷에 보관되므로, 배포·크래시 등으로 태스크가
교체되어도 작업 화면 상태와 Full Load 기록은 유지됩니다(그 순간 실행 중이던 작업은 중단되고, Retry
unfinished tables가 끝나지 않은 테이블마다 처음부터 다시 적재합니다). 태스크 하나라는 한도는 **단일
작성자 오케스트레이션** 때문입니다: CDC 배포의 조율과 각 세션의 실시간 상태가 그 태스크 하나 안에
있습니다. 즉 지금 형태에서는 한 번에 하나의 마이그레이션을 다루는 것을 전제로 합니다.
[6장 §6.3](06-limitations.md#63-배포-한계-aws-호스팅-형태) 참조.

**Q31. AWS 인프라를 전부 제거하고 완전히 처음부터 다시 시작하려면 어떻게 하나요?**

먼저 차이를 알아두세요. UI의 **Start over** 버튼은 도구의 *세션*(연결·플랜·진행 상황)만 초기화하며,
**AWS 리소스는 일부러 아무것도 삭제하지 않습니다** — 실수로 비싼 인프라가 내려가는 일을 막기
위해서입니다. 인프라를 실제로 제거해 비용까지 멈추려면 다음 순서로 스택을 내리세요(정확한 명령을
포함한 전체 절차는 [배포 가이드 §9 — Teardown](../../../deploy/DEPLOYMENT.ko.md#teardown)에
있습니다):

1. **CDC 인프라 먼저**(CDC를 배포한 적이 있을 때만 — MSK / MSK Connect / NAT로 비용의 핵심입니다).
   **앱이 떠 있는 동안** UI에서 하세요: **Start over(우측 상단) → "Delete all CDC infrastructure"**
   (앱이 `cdc-stack` 삭제를 구동, ~15–25분; 도구가 만든 소스 자격증명 시크릿도 함께 제거됩니다. 단,
   PostgreSQL에서 복제 슬롯을 drop하지 못하면 그 시크릿은 남겨 둡니다: 슬롯을 drop하는 데 필요한
   자격증명이기 때문입니다). 앱이 이미 없으면 수동 삭제:
   `aws cloudformation delete-stack --stack-name dsql-cdc-stack`(실제 cdc-stack 이름을 쓰세요 —
   기본값은 `dsql-cdc-stack`이고, 레거시 스택은 `mysql-dsql-cdc-stack`일 수 있습니다).
2. **app-stack** — `deploy/teardown.sh <스택이름>` 실행(ECS/ALB/IAM 스택 삭제; `DELETE_ECR=true`를
   주면 컨테이너 이미지 저장소까지 제거).
3. **build-stack** — 선택적 CodeBuild 빌드 경로를 썼을 때만.
4. **스택이 소유하지 않는 잔여 리소스 확인:** 도구는 계정/리전별 **플러그인 버킷**을 자동 생성하는데,
   이건 어떤 스택에도 속하지 않아 `delete-stack`으로 지워지지 않습니다:
   `mysql-dsql-migrator-plugins-<계정>-<리전>-an`, 또는 이전 버전이 만든 이름인
   `mysql-dsql-migrator-plugins-<계정>-<리전>`(그 버킷이 있는 배포는 계속 그것을 쓰고, me-south-1과
   me-central-1은 항상 이 이름을 씀). 완전히 깨끗이 하려면 직접 삭제하세요(`aws s3 rb`에
   `--force`; 되돌릴 수 없고, 그 계정·리전의 모든 도구 배포가 이 버킷을 쓰므로 그중 어느 것도
   쓰지 않을 때만). 두 이름의 삭제 명령은 배포 가이드의 Teardown에 있습니다. 삭제 전에 계정 ID를 넣은
   `aws s3api head-bucket --expected-bucket-owner`로 이 계정이 소유하는지 먼저 확인하세요: 이전 이름은
   계정 ID와 리전으로 정해지므로 그 이름의 버킷이 다른 계정 것일 수 있습니다(도구는 그런 버킷을 쓰지
   않습니다). 이 버킷은 배포가 업로드한 CDC 플러그인 파일의 모든 버전을 한 부씩
   보관하며(`cdc-plugins/<hash>/<file>`, 각각 최대 약 31 MiB), 아무것도 이를 정리하지 않습니다. ECS
   Fargate에서는 저장된 세션·작업 상태도 이 버킷에 있습니다. 직접 만든 **Route 53** 레코드도 함께
   제거하고, 마지막으로 `mysql-dsql-*` 또는 `dsql-cdc-*` CloudFormation 스택이 남아 있지 않은지
   확인하세요.

teardown이 끝나면 최초 설치와 똑같이 처음부터 재배포할 수 있습니다(배포 가이드 참고). 인프라는
그대로 두고 **마이그레이션만 다시 시작**하고 싶다면 **Start over**를 쓰세요 — 즉시, 비용 없이
됩니다. 남겨 둔 CDC 스택에서 CDC가 스트리밍한 적 있다면, 그 스택에서 새로 Full load + CDC를
실행하려면 먼저 **Delete CDC infrastructure** 후 다시 배포해야 합니다: 그때까지 Full Load 단계가 새
시작 지점을 거부합니다 ([3장 §3.5](03-full-load.md#35-워터마크--cdc로의-다리)). 타깃 테이블에 이전
실행의 행이 아직 있으면, 새 실행의 Start Full Load 대화 상자에서 **Drop & reload**를 선택하세요:
기본값 *Append*는 그 행을 그대로 둡니다.

---

## G. 다음으로

- **마이그레이션 계획:** [0장 — 시작하기 전에](00-before-you-begin.md).
- **설계 시 고려할 강제 제약:** [6장 — 제약](06-limitations.md).
- **정확성 증명:** [5장 — Validation](05-validation.md).
- **경로 선택과 컷오버:** [10장 — 결론](10-conclusion.md).
