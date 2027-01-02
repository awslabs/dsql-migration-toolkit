# 0. 시작하기 전에

[사용자 매뉴얼](README.md) › 0. 시작하기 전에

_언어: [English](../en/00-before-you-begin.md) | **한국어** | [日本語](../ja/00-before-you-begin.md)_

마이그레이션을 시작하기 전에 이 체크리스트를 확인하세요. 항목마다 준비할 것이나 결정할 것을 적고, 자세한
설명으로 가는 링크를 달았습니다.

**이 페이지의 내용**

- [소스, 타깃, 접근 권한](#소스-타깃-접근-권한)
- [스키마](#스키마)
- [마이그레이션 유형 선택하기](#마이그레이션-유형-선택하기)
- [CDC를 쓴다면](#cdc를-쓴다면)
- [도구 실행](#도구-실행)

## 소스, 타깃, 접근 권한

- [ ] **소스 버전이 지원 대상입니다.** RDS for MySQL과 Aurora MySQL은 5.7, 8.0, 8.4를, RDS for PostgreSQL과
      Aurora PostgreSQL은 13~18을 마이그레이션할 수 있습니다.
      → [§1.1](01-setup.md#11-사전-요구사항)

- [ ] **소스, 타깃, 도구가 모두 같은 AWS 리전에 있습니다.** 리전 간 마이그레이션은 지원하지 않습니다.
      → [§6.2](06-limitations.md#62-마이그레이션-프로세스-한계)

- [ ] **읽기 권한이 있는 소스 사용자가 있습니다.** 사용자 이름과 비밀번호로 로그인합니다. 직접 입력하거나 AWS
      Secrets Manager에서 읽어 오게 할 수 있습니다. 소스에는 IAM 인증을 쓸 수 없습니다.
      → [§1.5](01-setup.md#15-소스와-타깃-연결)

- [ ] **Aurora DSQL 클러스터와, 그 클러스터에 연결할 수 있는 AWS 자격증명이 있습니다.** 도구에는 클러스터
      엔드포인트를 입력합니다. Aurora DSQL에는 비밀번호가 없으며, 도구는 수명이 짧은 IAM 토큰을 씁니다.
      → [§1.1](01-setup.md#11-사전-요구사항)

- [ ] **연결 정보를 다시 입력할 수 있습니다.** 도구는 비밀번호를 세션 동안 메모리에만 둡니다. 재시작하면 다시
      입력해야 합니다. 단, 소스 비밀번호를 직접 입력하고 CDC를 배포하면 AWS Secrets Manager 시크릿에도
      저장합니다. CDC가 거기에서 비밀번호를 읽기 때문입니다.
      → [§1.5](01-setup.md#15-소스와-타깃-연결)

**도구가 소스에서 바꾸는 것.** CDC를 쓰지 않으면 아무것도 바꾸지 않습니다. CDC를 쓰면 엔진에 따라 다릅니다.

- **MySQL, Full load + CDC:** `gtid_mode`가 `ON`이 아니면 `FLUSH BINARY LOGS`를 한 번 실행합니다. 소스
  사용자에게 `RELOAD` 권한이 필요합니다.
- **PostgreSQL CDC:** 복제 슬롯과 publication을 만들고, CDC 인프라를 삭제할 때 함께 삭제합니다. CDC 키를 바꾼
  테이블에는 `REPLICA IDENTITY FULL`을 설정합니다. Full Load 뒤에 선택한 테이블은 publication에 추가합니다.

## 스키마

아래 항목을 스키마에서 직접 찾을 필요는 없습니다. **Evaluation**이 객체마다 **Automatic**, **Review needed**,
**Unsupported** 중 하나로 분류하고 할 일을 알려 줍니다. 데이터를 적재하기 전에 다음을
하세요([2장](02-evaluation-and-schema-conversion.md)).

- 모든 **Unsupported** 항목(예: 기본 키가 없는 테이블)을 해결합니다.
- 모든 **Review needed** 항목(예: 트리거, 공간 컬럼, 큰 LOB/JSON 컬럼)을 어떻게 할지 결정합니다.

다음도 확인하세요.

- [ ] **모든 테이블에 기본 키가 있습니다.** 컬럼이 하나여도, 여러 개여도 됩니다. 이것은 도구의 요구
      사항입니다. Aurora DSQL 자체는 기본 키 없는 테이블도 만들 수 있지만, Full Load가 그런 테이블을
      거부합니다. 적재하기 전에 키를 추가하세요.
      → [§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)

- [ ] **1 MiB보다 큰 값이 없습니다.** Aurora DSQL은 그런 값을 거부합니다. 압축했을 때 1 MiB보다 작아지는
      텍스트나 JSON만 예외입니다. 먼저 크기를 확인하고, 큰 값은 다른 곳에 저장하거나 그 컬럼을 제외하세요.
      → [§13.5](13-excluding-tables-and-columns.md#135-초대형-lob-후보와-check-sizes)

- [ ] **애플리케이션이 트랜잭션당 최대 3,000행을 쓰고, 충돌하면 재시도합니다.** Aurora DSQL은 이보다 큰
      트랜잭션을 거부합니다. 또 락을 잡지 않으므로, 충돌한 트랜잭션은 `40001`로 실패합니다. 애플리케이션이
      그 트랜잭션을 다시 실행해야 합니다.
      → [§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)

- [ ] **트리거, 함수, 프로시저를 어떻게 옮길지 정했습니다.** Aurora DSQL은 PL/pgSQL로 작성한 것을 지원하지만,
      도구가 마이그레이션하지는 않습니다. 트리거는 데이터 적재가 끝난 뒤에만(CDC 마이그레이션이라면 cut over
      시점에) 만드세요.
      → [§2.4](02-evaluation-and-schema-conversion.md#트리거와-루틴)

- [ ] **예약 이벤트와 공간 컬럼을 어떻게 할지 정했습니다.** Aurora DSQL에는 이벤트 스케줄러와 공간 타입이
      없습니다.
      → [§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)

- [ ] **외래 키를 언제 적용하는지 알고 있습니다.** 도구는 외래 키를 유지합니다. 데이터 적재가 끝난 뒤에 직접
      적용하고, CDC 마이그레이션이라면 cut over 시점에 적용합니다.
      → [§2.2](02-evaluation-and-schema-conversion.md#외래-키)

**PostgreSQL 소스**라면 다음도 확인하세요.

- [ ] **컬럼 타입.** 일부 PostgreSQL 타입은 Aurora DSQL에 저장할 수 없습니다. 대부분은 같은 데이터를 담는
      타입으로 변환되며, 그 결과를 검토하면 됩니다. 배열은 `jsonb`로, `money`는 `numeric`으로, `enum`은
      `text`로 바뀝니다. 복합(composite) 타입과 pgvector 같은 확장 타입은 대신할 타입이 없습니다. 도메인은
      테이블보다 먼저 Aurora DSQL에 직접 만드세요.
      → [§2.3](02-evaluation-and-schema-conversion.md#postgresql--aurora-dsql)

- [ ] **행 수준 보안(RLS).** Aurora DSQL에는 이 기능이 없으므로, 규칙을 애플리케이션으로 옮기세요. 소스
      사용자는 모든 행을 읽을 수 있어야 합니다. 테이블 소유자이거나, `BYPASSRLS`가 있거나, 슈퍼유저여야
      합니다. `FORCE ROW LEVEL SECURITY`가 설정된 테이블이라면 소유자인 것만으로는 부족합니다. 소스
      사용자가 모든 행을 읽을 수 없으면 Full Load와 Validation이 멈춥니다.
      → [2장](02-evaluation-and-schema-conversion.md)

## 마이그레이션 유형 선택하기

- [ ] **마이그레이션 유형을 정했습니다.** 적재와 검증이 끝날 때까지 애플리케이션이 쓰기를 멈출 수 있다면
      **Full load only**를 쓰세요. 더 단순하고 비용도 적게 듭니다. 쓰기를 잠깐만 멈출 수 있다면 CDC를 쓰세요.

다음 표에서 마이그레이션 유형을 비교합니다.

| 마이그레이션 유형 | 이럴 때 사용 | 쓰기를 멈추는 시간 | 추가 인프라 |
|---|---|---|---|
| **Full load only** | 점검 시간을 확보할 수 있을 때 | 적재와 검증 전체 | 없음 |
| **Full load + CDC** | 데이터베이스가 크거나, 애플리케이션을 잠깐만 멈출 수 있을 때 | 마지막 변경 반영, 최종 확인, 전환 | Amazon MSK, MSK Connect, 필요하면 NAT 게이트웨이 |
| **CDC only** | 타깃에 이미 데이터가 적재되어 있고, CDC를 시작하거나 재개해야 할 때 | Full load + CDC와 같음 | Full load + CDC와 같음 |

> [!WARNING]
> CDC 인프라는 삭제할 때까지 비용이 듭니다.

- [ ] **적재하기 전에 유형을 정했습니다.** CDC가 필요할 수도 있다면 처음부터 **Full load + CDC**를
      선택하세요.

Full load only로 실행한 뒤에도 CDC를 시작할 수 있지만, 다음과 같은 대가가 있습니다.

- **PostgreSQL:** 새 CDC 스택에서는 CDC가 선택한 모든 테이블을 처음부터 다시 복사합니다.
- **MySQL:** CDC는 Full Load가 기록한 지점에서 시작합니다. `gtid_mode`가 `ON`이 아니면 이 지점이 정확하지
  않습니다. CDC 스택이 이미 스트리밍한 적이 있다면 스택을 삭제하고 다시 배포해야 합니다.

순서는 [Full load only 실행 후에 CDC 시작하기](04-cdc-and-dsql-constraints.md#full-load-only-실행-후에-cdc-시작하기)를
보세요.

## CDC를 쓴다면

- [ ] **소스를 준비했습니다.** 다음 표의 설정을 갖출 때까지 사전 점검이 CDC를 차단합니다.
      → [§1.6](01-setup.md#16-cdc를-위한-소스-준비)

| 소스 | CDC에 필요한 것 |
|---|---|
| MySQL | `ROW` 형식과 full row image를 쓰는 바이너리 로깅, 복제 권한이 있는 사용자 |
| PostgreSQL | `wal_level=logical`(RDS와 Aurora에서는 `rds.logical_replication`을 `1`로 설정), 복제할 수 있는 사용자, 클러스터의 **writer** 엔드포인트, 모든 테이블의 사용 가능한 `REPLICA IDENTITY` |

RDS와 Aurora에서는 이 설정을 `SET GLOBAL`이나 설정 파일이 아니라 파라미터 그룹에서 바꿉니다.
PostgreSQL의 `REPLICA IDENTITY`는 `FULL`로 설정하면 어떤 테이블에서도 동작합니다(PostgreSQL 18에서 생성 컬럼이
있는 테이블은 예외).

- [ ] **MySQL이라면 바이너리 로그를 충분히 오래 보존합니다.** 보존 기간은 `mysql.rds_set_configuration`으로
      설정합니다. 보존 기간이 짧아도 사전 점검은 경고만 합니다. 하지만 CDC가 읽기 전에 로그가 삭제되면 변경을
      잃을 수 있습니다.
      → [§1.6](01-setup.md#16-cdc를-위한-소스-준비)

- [ ] **마이그레이션하는 동안 팀에서 스키마를 바꾸지 않습니다.** **CDC는 스키마가 아니라 데이터를
      복제합니다.** 그래도 소스 테이블이 바뀌었다면 Aurora DSQL에도 같은 변경을 직접 적용하세요.
  - 컬럼이 추가되거나 이름이 바뀌었다면 **Fix target schema…** 버튼을 쓰세요.
  - 컬럼이 이제 NULL을 허용한다면 `ALTER TABLE … ALTER COLUMN … DROP NOT NULL`을 실행하세요.
  - 타입이나 키가 바뀌었다면 CDC를 멈추고 테이블을 다시 만드세요.

  오류가 나지 않는 변경도 있으므로, 그 뒤에 Validation을 실행하세요.
  → [§4.2](04-cdc-and-dsql-constraints.md#42-cdc는-스키마가-아니라-데이터를-복제--중요)

## 도구 실행

- [ ] **AWS에서 실행한다면 어디에서 실행할지 정했습니다.** 보통은 ECS Fargate 태스크 하나로 실행하고,
      상태는 Amazon S3에 저장합니다. 다른 방법은 단일 EC2 호스트이며, 컨테이너를 쓸 수 없는 계정을 위한
      것입니다. 둘 다 Session Manager를 통해 내 컴퓨터에서 엽니다. ECS Fargate에서는 대신 로드 밸런서를 쓸 수
      있습니다. 로드 밸런서가 인터넷에 열려 있다면 Amazon Cognito 로그인을 앞에 두세요.
      → [§1.3](01-setup.md#13-aws에서-실행-ecs-fargate),
      [§1.4](01-setup.md#14-단일-ec2-호스트에서-실행-소스에서)

- [ ] **AI 어시스트를 쓸지 정했습니다.** 선택 사항이며 기본적으로 꺼져 있습니다. AWS 자격증명으로 Amazon
      Bedrock만 사용하며, 계정에서 모델이 활성화되어 있어야 합니다. AI는 검토할 제안만 내놓고, 마이그레이션
      데이터를 옮기는 과정에는 전혀 관여하지 않습니다.
      → [§2.5](02-evaluation-and-schema-conversion.md#25-ai-어시스트-선택)

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [사용자 매뉴얼](README.md) | [1. 설정](01-setup.md) |
