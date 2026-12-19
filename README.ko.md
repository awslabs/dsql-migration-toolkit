# Aurora DSQL Migration Toolkit

_언어: [English](README.md) | **한국어** | [日本語](README.ja.md)_

Amazon RDS / Aurora **MySQL** *또는* **PostgreSQL**을 **Amazon Aurora DSQL**로
마이그레이션하는 웹 기반 All-In-One 도구이며, 판단이 필요한 부분을 위한 **선택적 AI
보조**(Amazon Bedrock)를 내장했습니다.

Aurora DSQL은 PostgreSQL 16 호환 *분산* 데이터베이스입니다. **MySQL** 소스는 두 개의
변환이 겹치는 **이종(heterogeneous) 마이그레이션**입니다: MySQL → PostgreSQL 방언,
이어서 PostgreSQL → DSQL 제약(낙관적 동시성, 트랜잭션당 행/시간 한도,
비동기 인덱스, `C` collation 등). **PostgreSQL** 소스는 방언 변환 단계를 건너뛰고(양쪽
모두 PostgreSQL) DSQL 제약만 적용합니다.

목표는 완전 자동화된 무중단 마이그레이션이 아닙니다. **마이그레이션 가능성을 평가하고,
결정론적으로 변환 가능한 것(`sqlglot`)은 자동화하며, 사람의 작업이 필요한 지점을 명확히
드러내는 것**입니다. 소스 데이터베이스는 읽기 전용으로 접근하며, 감사 기록되는 몇 가지 CDC
구문만 예외입니다: PostgreSQL CDC 실행의 복제 슬롯과 publication, 그리고 MySQL Full load + CDC
실행의 `FLUSH BINARY LOGS`([§3.1](docs/manual/ko/03-full-load.md#31-큰-그림)).

> **여기서 시작하세요:** [**고객 FAQ**](docs/manual/ko/11-customer-faq.md)(무엇을 계획해야
> 하는지 — Full Load vs CDC, DSQL 제약, 검증, 컷오버, 비용)를 먼저 읽고,
> [**사용자 매뉴얼**](docs/manual/ko/README.md)의 단계별 안내를 따라가세요.

---

## 한눈에 보기

두 개의 데이터 경로가 Aurora DSQL로 수렴합니다: 도구가 주도하는 일회성 **Full Load**와,
관리형 MSK Connect에서 돌아가는 선택적 연속 **CDC** 스트림. 워터마크(MySQL은 binlog/GTID,
PostgreSQL은 LSN)가 둘을 무손실로 이어 줍니다.

핸드오프가 무손실로 유지되는 방식은 엔진마다 다릅니다. MySQL의 바이너리 로그는 소비자가 없어도
히스토리를 보관하므로 CDC를 나중에 붙여도 워터마크부터 재개할 수 있습니다. PostgreSQL은 **논리
복제 슬롯**에 대해서만 WAL을 보관하고, 슬롯은 과거 위치에 만들 수 없으므로 슬롯이 적재 *이전에*
존재해야 합니다. **Full load + CDC**를 선택하면 도구가 스냅샷 시점에 슬롯을 만듭니다. **Full
Load만** 실행한 뒤에는 그 선택지가 사라지고, 나중에 CDC를 시작하면 테이블을 다시 스냅샷합니다
(여전히 무손실이지만 소스를 한 번 더 읽습니다).

<p align="center">
  <b>Simple architecture</b><br>
  <img src="docs/images/architecture-aws-simple.png" alt="아키텍처 다이어그램" width="720">
</p>

---

<br>

## 할 수 있는 것 / 없는 것

**✅ 할 수 있는 것**

- **가이드형 웹 UI** — 전체 마이그레이션을 브라우저 앱 하나에서 진행하며 단계별 상태를 표시.
- **평가** — 소스 스키마(MySQL 또는 PostgreSQL)를 introspect해 모든 객체를 분류(`AUTO`/`MANUAL`/`UNSUPPORTED`)하고,
  작업량 추정과 이름 충돌 감지를 함께 제공.
- **스키마 변환** — 소스 스키마를 DSQL DDL로 변환(타입 매핑, 외래 키 보존(적재 후 재생성), 비동기 인덱스, PK 전략)하고,
  객체 트리에서 검토한 뒤 적용.
- **Full Load** — 일관성 스냅샷을 바운디드 메모리 배치로 스트리밍 적재. 재개 가능하며 대용량 테이블
  대응.
- **CDC(변경 데이터 캡처)** — 거의 무중단 전환을 위해 타깃을 최신 상태로 유지하는 선택적 연속 복제.
- **Validation** — 행 수·체크섬·기본 키 대조로 소스와 타깃의 일치를 검증하고 드리프트를 보고.
- **AI 보조** — 선택이며 기본 off. 매핑이 어려운 객체의 변환을 제안하고, 검토 후에만 적용.
- **원하는 형태로 배포** — 같은 도구를 세 가지로:
  **Local**  ·  **ECS Fargate**  ·  **단일 EC2 호스트**.

**❌ 하지 않는 것 / 범위 밖**

- **완전 자동·무중단이 아님** — 어려운 변환과 최종 **Cut over**는 사용자의 판단과 실행 몫.
- **소스의 데이터를 절대 바꾸지 않음** — 소스의 행과 스키마는 그대로 유지되어 롤백 앵커로 보존(CDC가 소스에 실행하는 감사 기록되는 몇 가지 구문은 [§3.1](docs/manual/ko/03-full-load.md#31-큰-그림)에 정리).
- **CDC로 DDL을 복제하지 않음** — 소스 스키마 변경은 Aurora DSQL에 직접 반영. CDC 단계가 대부분을 감지하고, 추가되거나 이름이 바뀐 컬럼에는 **Fix target schema…**를 제공.
- **단일 리전만 지원** — 소스와 타깃은 동일한 AWS 리전에 있어야 함.
- **트리거와 루틴은 마이그레이션하지 않음** — Aurora DSQL은 트리거와 PL/pgSQL 함수·프로시저를
  지원하지만, 직접 다시 만들어야 함(Evaluation이 각각을 나열하고 방법을 안내). 트리거는 데이터 적재
  후에(CDC 마이그레이션이라면 cut over 시점에).
- **DSQL의 제약을 그대로 상속** — 트랜잭션당 행 한도, 값당 ~1 MiB 한도, 이벤트 스케줄러 없음 등.

> 강제되는 한계의 전체 목록과 우회법은 사용자 매뉴얼
> [6장 — 한계](docs/manual/ko/06-limitations.md).

---

<br>

## 워크플로우

웹 UI는 **Connect**를 사전 단계로 한 5단계를 안내합니다:

`Connect → Evaluation → Schema Conversion → Data Migration → Validation → Cut over`

| 단계 | 하는 일 |
| --- | --- |
| Connect | 소스(RDS/Aurora MySQL 또는 PostgreSQL)와 타깃(Aurora DSQL) 연결 정보 입력. 자격증명은 세션별 메모리에만 있다가 세션 종료 시 폐기. |
| 1. Evaluation | 소스 **와** 타깃을 introspect해 호환성 리포트(`AUTO`/`MANUAL`/`UNSUPPORTED`) 생성. 작업량 추정·이름 충돌 감지·선택적인 항목별 AI DBA 안내 포함. |
| 2. Schema Conversion | 객체를 탐색하고 소스 vs 변환 DDL을 나란히 비교, 타깃에 적용(SKIP / REPLACE), 안전 재시도 포함. |
| 3. Data Migration | 마이그레이션 타입(**Full Load**만, 또는 **CDC** 추가)을 선택하고, 사전 점검·테이블 선택 후 스냅샷 실행(워터마크 → export → 로드, 테이블별 진행률 + 에러 로그). CDC 타입이면 스트리밍 인프라도 여기서 배포되므로 약 15~20분의 생성이 Full Load와 **동시에** 진행됩니다. |
| 4. Validation | 워터마크 시점 기준으로 타깃을 소스와 비교 — 행 수/체크섬 결과와 드리프트를 보고, 리포트 export. |
| 5. Cut over | Validation 통과 후 앱을 DSQL로 전환하는 운영 런북 — 도구가 대신 실행하지 않는 유일한 단계. 소스(MySQL 또는 PostgreSQL)는 롤백 앵커로 유지. |

각 단계는 상태(시작 안 함 / 진행 중 / 완료 / 실패)를 표시하며, 한 단계를 완료하면 다음 단계가
열리고 완료된 단계는 다시 실행할 수 있습니다. 선택적 AI 어시스턴트를 모든 단계에서 온디맨드로 쓸 수
있습니다. 기능 단위 상세는 [사용자 매뉴얼](docs/manual/ko/README.md)에 있습니다.

<details>
<summary><b>Console (UI)</b> — 펼치기</summary>

<img src="docs/images/demo-ui.png" alt="도구 UI — 5단계 가이드 마이그레이션 워크플로우" width="720">

</details>

---

<br>

## 빠른 시작

같은 도구·같은 UI이며 **어디서 실행하느냐**만 다릅니다. 평가·소규모는 **로컬**, 실제
마이그레이션은 **ECS Fargate**, 컨테이너/ECR나 AWS Lambda를 쓸 수 없는 계정은 **단일 EC2
호스트**(소스에서 실행)를 사용합니다.

| | **로컬** | **ECS Fargate** | **EC2 (소스 실행)** |
|---|---|---|---|
| 적합한 용도 | 평가, 소규모 마이그레이션 | 실제·대규모 마이그레이션 | 컨테이너/ECR·Lambda 사용 불가 |
| 셋업 | `uv sync` + 실행 (수 초) | CloudFormation app-stack 배포 | CloudFormation EC2 스택 배포 (`git` + `uv`, 이미지 없음) |
| 마이그레이션 엔진 실행 위치 | 내 머신 | 내 VPC 안의 단일 태스크 Fargate 서비스 | 내 VPC 안의 단일 EC2 호스트 |
| 소스·DSQL 도달 | 내 머신에서 (프라이빗 소스는 VPN/SSM) | AWS 내부에서 프라이빗하게 (소스 → Fargate → DSQL) | AWS 내부에서 프라이빗하게 (소스 → EC2 → DSQL) |
| UI 접속 | 브라우저 → `127.0.0.1:8080` | ALB URL (기본 `internal`) | SSM 포트포워드 (ALB·공인 IP 없음) |
| 데이터 경로 | 내 머신을 경유 | AWS 내부에 머무름; 브라우저는 UI만 로드 | AWS 내부에 머무름; 브라우저는 UI만 로드 |
| 프라이빗 소스 | 터널링 필요 | 네이티브 지원 (in-VPC) | 네이티브 지원 (in-VPC) |
| 컴퓨트·비용 | 내 노트북, 무료 | Fargate 태스크 (teardown까지 과금) | EC2 인스턴스 + EBS (teardown까지 과금) |

### 로컬 (가장 빠름)

내 머신이 마이그레이션 엔진이므로, 소스(MySQL 또는 PostgreSQL)와 DSQL **양쪽**에 도달할 수 있어야 합니다
(프라이빗 소스는 VPN/SSM 포워딩). AWS 자격증명은 실행하는 셸에서 사용 가능하면 됩니다
(`aws sso login`, `AWS_PROFILE=…`).

```bash
git clone https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
# .venv 가상환경 생성·채움 (uv 필요)
uv sync
uv run dsql-migration-toolkit ui
```

기본적으로 `http://127.0.0.1:8080`에 바인딩됩니다. v0.1.590 이전의 명령 이름인
`mysql-dsql-migrator`도 계속 동작합니다. 출력된 URL을 열고 **Connect** 단계부터
시작하세요. 선택 사항으로, 리포지토리 루트의 git-ignore된 `.env` 파일이 연결 정보를 미리 채워
줍니다(매뉴얼 [§1.2](docs/manual/ko/01-setup.md#12-로컬에서-실행)).

### ECS Fargate (실제 마이그레이션)

CloudFormation으로 app-stack을 배포하면(이미지 빌드 불필요 — 게시된 ECR Public 이미지 사용)
도구가 내 **VPC 안**의 단일 태스크 Fargate 서비스로 뜨고, 출력된 ALB URL로 UI에 접속합니다.
이때 **마이그레이션 트래픽은 전부 AWS 내부에서 발생**(소스 → Fargate → DSQL)하고 내 브라우저는
UI만 띄우므로, 대용량 마이그레이션과 프라이빗 소스에 적합합니다.

**전체 절차: [`deploy/DEPLOYMENT.ko.md`](deploy/DEPLOYMENT.ko.md)**(AWS Console·CLI,
파라미터, 커스텀 도메인·Cognito, teardown, 문제 해결).

### EC2 호스트 (소스에서 실행 — 컨테이너·Lambda 없음)

**컨테이너/ECR나 AWS Lambda를 쓸 수 없는 계정**용입니다. 같은 엔진이 VPC 안의 **단일 EC2
호스트에서 소스 그대로**(`git clone` + `uv sync` + **systemd** 서비스) 실행됩니다. Fargate의
**프런트도어 서비스를 하나도 세우지 않습니다 — ECS·ALB·ACM 인증서·Cognito 없음**(이미지 빌드도
없음): UI에는 **SSM 포트포워드**로 접속하고, 상태는 **보존형 EBS 볼륨**에 있습니다(S3 불필요).
CDC는 Kafka를 **인프로세스로** 시드하므로 **오프셋 시더 Lambda도 필요 없습니다.** VPC 내 프라이빗
데이터 경로(소스 → EC2 → DSQL)는 Fargate와 동일하며, 구성 요소가 훨씬 적습니다.

**전체 절차: [`deploy/DEPLOYMENT.ko.md` → 단일 EC2 호스트에서 실행](deploy/DEPLOYMENT.ko.md#단일-ec2-호스트에서-실행-소스에서-lambda-free).**

---

<br>

## 전체 아키텍처

이 도구는 운영자가 고객 환경 안에서 실행하는 **Python 앱**(NiceGUI UI + import 가능한 엔진)으로,
평가 → 변환 → 일관성 스냅샷 벌크 로드 → 검증을 수행합니다. 배포 시 단일 태스크
**Amazon ECS Fargate** 서비스로 **HTTPS ALB**(기본 `internal`, 선택적 Cognito) 뒤에서 돌고,
이미지는 **Amazon ECR**에서 가져옵니다. 컨테이너나 Lambda를 쓸 수 없는 계정에서는 대신 **단일
EC2 호스트에서 소스로**(systemd + SSM 포트포워드, ALB/ECR 없음) 실행할 수 있습니다 —
[빠른 시작](#빠른-시작) 참고.

[![전체 AWS 아키텍처 토폴로지](docs/images/architecture-aws.png)](docs/images/architecture-aws.png)

> 다이어그램을 클릭하면 원본 해상도로 열립니다.

- **AI 보조는 컨트롤 플레인만** — 켜면 Amazon Bedrock이 모든 단계의 AI DBA 패널을 구동해
  변환·쿼리 튜닝 조언, "What's next?" 브리핑, Full Load 실패·CDC 데드레터·Validation 불일치
  진단을 더해 주지만, Full Load / CDC 행 데이터는 보지도 건드리지도 않고 스키마/DDL/플랜
  메타데이터만 사용합니다. 기본 off, 서드파티 API 키 없음(범위 제한된 `bedrock:InvokeModel` /
  `bedrock:InvokeModelWithResponseStream`).
- **CDC는 별도 스택**(`cdc-stack`) — Amazon MSK + Debezium → 관리형 MSK Connect 위의
  **커스텀 Aurora DSQL 싱크 커넥터**([`connectors/dsql-sink/`](connectors/dsql-sink)). 표준 JDBC
  싱크로는 DSQL의 단기 IAM 토큰, OCC 충돌(`40001` — 충돌한 트랜잭션 전체를 지터 백오프로 다시
  실행), ≤3,000행 트랜잭션을 감당할 수 없어 직접 만들었습니다. 이 도구는 컨트롤 플레인만 맡고
  싱크 실행 자원은 직접 운영하지 않습니다.

> 더 보기: [CDC와 DSQL 제약](docs/manual/ko/04-cdc-and-dsql-constraints.md) ·
> [성능과 튜닝](docs/manual/ko/07-performance-and-tuning.md).

<details>
<summary><b>사용되는 AWS 서비스</b> (app-stack은 항상, cdc-stack은 선택)</summary>

마이그레이션 **소스**(RDS / Aurora MySQL 또는 PostgreSQL)는 고객 소유이며 두 스택 모두와 무관합니다.
Debezium은 MSK Connect *위에서* 실행되는 오픈소스 소프트웨어입니다.

**컨트롤 플레인 & 공유 (app-stack)**

| 서비스 | 역할 |
| --- | --- |
| Amazon ECS (Fargate) | 단일 태스크 컨트롤 플레인 앱(NiceGUI + 엔진)을 실행. |
| Amazon ECR | 앱 컨테이너 이미지를 저장(기본은 ECR Public 이미지). |
| Elastic Load Balancing (ALB) | 앱으로 전달하는 HTTPS 진입점(기본 `internal`). |
| Amazon Route 53 | 커스텀 도메인일 때만 — ALB로 향하는 alias 레코드를 직접 생성(스택이 만들지 않음). |
| Amazon Cognito | ALB의 OIDC 인증 게이트(공용 인터넷 노출 시 필수). |
| AWS Certificate Manager | ALB HTTPS 리스너용 TLS 인증서. |
| Amazon VPC | 프라이빗 서브넷, 보안 그룹, NAT / VPC 엔드포인트. |
| AWS IAM | 최소 권한 역할 및 DSQL IAM 토큰 인증. |
| AWS Secrets Manager | UI 세션 쿠키 서명 시크릿(자동 생성). 기존 소스 자격증명 시크릿 재사용은 선택. |
| Amazon Aurora DSQL | 마이그레이션 타깃(PostgreSQL 호환, IAM 인증, OCC). |
| Amazon S3 | 커넥터 플러그인 아티팩트, CodeBuild 소스. |
| Amazon CloudWatch (Logs) | 앱·커넥터 로그, CDC lag / 메트릭. |
| Amazon Bedrock | 선택적 AI 보조(컨트롤 플레인만). |
| AWS CloudFormation | 두 스택의 IaC. |

> **참고** — 일반 배포는 ECR Public 이미지를 그대로 사용하므로 빌드가 없습니다. **AWS CodeBuild**는 런타임
> 구성요소가 아니라, 로컬 Docker가 없는 제한된 네트워크에서 자체 이미지를 빌드해야 할 때만 한 번
> 쓰는 선택적 빌드 도구(`deploy/codebuild.yaml`)입니다.

> **중요** — **EC2(소스 실행) 배포**는 ECS / ECR / ALB / Cognito 대신 **Amazon EC2 + 보존형 EBS 볼륨 +
> AWS Systems Manager**(Session Manager)를 쓰고, **앱 상태를 S3 대신 그 EBS 볼륨에 둡니다.** 이
> 모드에서 CDC는 Kafka를 인프로세스로 시드하므로 아래의 **AWS Lambda** 오프셋 시더를 만들지
> 않습니다. (CDC는 커넥터 아티팩트를 위해 위의 S3 플러그인 버킷을 여전히 자동 프로비저닝합니다.)
> [빠른 시작](#빠른-시작) 참고.

**선택적 CDC 데이터 플레인 (cdc-stack)**

| 서비스 | 역할 |
| --- | --- |
| Amazon MSK (Serverless) | Kafka 백본: PK로 파티셔닝된 테이블당 토픽 + DLQ 토픽. |
| Amazon MSK Connect | Debezium 소스와 커스텀 DSQL 싱크 커넥터를 호스팅하는 관리형 Kafka Connect(JSON 컨버터, `schemas.enable=true` — 스키마 레지스트리 불필요). |
| AWS Lambda | in-VPC 오프셋 시더(CFN 커스텀 리소스) — 무손실 핸드오프를 위해 Debezium 워터마크(MySQL GTID / PostgreSQL LSN)를 자동 시드. |
| Amazon VPC | CDC는 제공한 VPC(보통 소스의 VPC)에서 실행되어 소스에 프라이빗하게 도달 — 필요 시 스택이 그 안에 전용 서브넷 + NAT를 생성. |

</details>

---

<br>

## 사전 요구사항

- 스키마·데이터를 읽을 수 있는 사용자를 가진 소스 **RDS / Aurora MySQL** 또는 **PostgreSQL**(CDC에는
  복제 권한이, MySQL Full load + CDC 실행에는 소스가 `gtid_mode=ON`이 아니면 `RELOAD`가 필요:
  [§1.6](docs/manual/ko/01-setup.md#16-cdc를-위한-소스-준비)).
  **지원 엔진/버전**(end-to-end 검증됨): **RDS for MySQL** / **Aurora MySQL** 5.7 / 8.0 / 8.4
  (5.7은 Extended Support이지만 소스로 완전 지원), 그리고 **RDS for PostgreSQL** / **Aurora
  PostgreSQL** 13–18 (CDC는 `pgoutput` 논리 복제 필요).
- 소스와 **동일 리전**의 타깃 **Aurora DSQL** 클러스터(IAM 토큰 인증, 비밀번호 없음).
- 표준 체인(환경 변수 / `~/.aws` / 프로필)으로 도달 가능하고 `dsql:DbConnect`(admin 사용자는
  `dsql:DbConnectAdmin`) 권한이 있는 **AWS 자격증명**. 선택적으로 `secretsmanager:GetSecretValue`,
  `bedrock:InvokeModel` / `bedrock:InvokeModelWithResponseStream`(AI 보조).
- **로컬 실행 시에만:** Python 3.10+(3.12 고정), [`uv`](https://docs.astral.sh/uv/).

> 전체 체크리스트: [사용자 매뉴얼 §1.1](docs/manual/ko/01-setup.md#11-사전-요구사항),
> 소스 DB·CDC 설정(binlog / 논리 복제 등): [§1.6](docs/manual/ko/01-setup.md#16-cdc를-위한-소스-준비).

---

<br>

## 프로젝트 구조

| 경로 | 내용 |
|---|---|
| `src/dsql_migrator/core/` | import 가능한 마이그레이션 엔진(UI 의존성 없음). |
| `src/dsql_migrator/ui/` | NiceGUI 웹 애플리케이션 — **주 인터페이스**. |
| `src/dsql_migrator/cli/` | 자동화용 명령줄 진입점. |
| `connectors/dsql-sink/` | 커스텀 Aurora DSQL Kafka Connect **싱크 커넥터**(Java; 선택적 CDC 플러그인). |
| `deploy/` | `Dockerfile`, CloudFormation 템플릿, 빌드/teardown 스크립트, 다이어그램. [`deploy/DEPLOYMENT.ko.md`](deploy/DEPLOYMENT.ko.md) 참고. |
| `docs/manual/` | 단계별 사용자 매뉴얼(영·한·일). |

---

<br>

## 문서 (Documentation)

| 문서 | 내용 |
|---|---|
| [**배포 가이드**](deploy/DEPLOYMENT.ko.md) | 로컬은 명령어 한 줄, ECS Fargate 배포(AWS Console 또는 CLI), 또는 단일 EC2 호스트에서 소스 실행(컨테이너/Lambda 없음) — 사전 요구사항, 파라미터, 커스텀 도메인 / Cognito / AI 어시스트, teardown, 트러블슈팅. |
| [**사용자 매뉴얼**](docs/manual/) | 5단계 마이그레이션 단계별 안내 — **성능 튜닝 & 측정 테스트 결과**, 테스트 / 검증, **고객 FAQ** 포함. |
| [**전체 아키텍처**](#전체-아키텍처) | 구성 요소와 동작 + AWS·CDC 파이프라인 다이어그램(`deploy/architecture-*.png`). |
| [**변경 이력**](CHANGELOG.ko.md) | 릴리스별 변경(유의적 버전). |

다국어: [English README](README.md) · [日本語 README](README.ja.md) — 배포 가이드·변경
이력·사용자 매뉴얼도 번역되어 있습니다.

---

<br>

## 배포

이 도구는 고객의 프라이빗 RDS/Aurora와 DSQL에 고객의 IAM 컨텍스트로 연결하므로 **고객 환경
안에서(단일 테넌트)** 실행됩니다 — 프로덕션에서는 `deploy/cloudformation.yaml`로 배포하는 단일
태스크 **ECS Fargate** 서비스(이미지 빌드 없음). 컨테이너/ECR나 AWS Lambda를 쓸 수 없는 계정은
대신 **단일 EC2 호스트에서 소스로**(`deploy/cloudformation-ec2.yaml`) 실행할 수 있습니다. 선택적
스트리밍 CDC는 별도 **cdc-stack**입니다.

**▶ 전체 단계별 절차: [`deploy/DEPLOYMENT.ko.md`](deploy/DEPLOYMENT.ko.md).**

> [!IMPORTANT]
> **단일 리전만 지원.** 이 도구는 Aurora DSQL을 제공하는 모든 리전에서 동작하지만, 소스(RDS /
> Aurora MySQL 또는 PostgreSQL)와 타깃(Aurora DSQL)은 **동일 리전에 있어야 하며**(리전은 DSQL 엔드포인트에서
> 도출), 프로비저닝되는 모든 인프라 — 특히 소스에 프라이빗하게 도달해야 하는 CDC VPC — 가 그
> 리전에 배포됩니다. 크로스 리전 소스/타깃은 지원되지 않습니다.

---

<br>

## 설정 (고급 — 보통은 건드릴 필요 없음)

모든 작업은 UI에서 이뤄지고 합리적 기본값이 적용됩니다 — **대부분의 운영자는 건드릴 일이
없습니다.** 자동화·튜닝용 주요 환경 변수는 아래에 있습니다.

<details>
<summary><b>환경 변수 레퍼런스</b> — 펼치기</summary>

환경 변수에서 읽으며(config 파일 없음, 자격증명 미영속화) Fargate에서는 ECS 태스크 정의에
설정합니다. 아래 Full Load / Validation 노브 중 5개(`FULL_LOAD_TABLE_PARALLELISM`,
`FULL_LOAD_BATCH_PARALLELISM`, `FULL_LOAD_BATCH_ROWS`, `FULL_LOAD_READER_SHARDS`,
`VALIDATE_MAX_WORKERS`)는 사이드바의 **Settings**(Full Load·Validation 탭)에서 **런타임에**
재튜닝할 수도 있습니다(재배포 불필요, 재시작 시 리셋).

| 변수 | 기본값 | 설명 |
| --- | --- | --- |
| `DSQL_MIGRATOR_APP_HOST` | `127.0.0.1` | UI가 바인딩할 호스트/인터페이스. |
| `DSQL_MIGRATOR_APP_PORT` | `8080` | UI가 수신할 포트. |
| `DSQL_MIGRATOR_AWS_REGION` | _(미설정)_ | boto3 클라이언트용 AWS 리전. |
| `DSQL_MIGRATOR_AWS_PROFILE` | _(미설정)_ | 선택적 글로벌 AWS named profile. 미설정 시 표준 체인으로 폴백. 프로필 이름(비밀 아님)만 저장. |
| `DSQL_MIGRATOR_JOB_STATE_PATH` | `job_state.sqlite` | Full Load 작업 스냅샷(상태, 테이블별 진행률, 워터마크) — 재시작 후 재개용. |
| `DSQL_MIGRATOR_ACTIVITY_LOG_PATH` | `migration_activity.log` | 구조화된 활동 로그(이벤트당 UTC 타임스탬프 JSON 한 줄); UI에서 다운로드, 크기 제한·회전(~20 MB × 백업 4개). |
| `DSQL_MIGRATOR_SESSION_STATE_PATH` | `session_state.sqlite` | 세션별 비밀 아닌 워크벤치 상태 — 재연결 브라우저가 이어서 작업. `DSQL_MIGRATOR_STORAGE_SECRET`과 함께 사용. 로컬 디스크 — Fargate 배포는 아래 durable S3 스토어를 대신 사용. |
| `DSQL_MIGRATOR_SESSION_STATE_BUCKET` | _(미설정)_ | 세션 스냅샷용 durable S3 스토어 — 인프로세스 재시작뿐 아니라 Fargate 태스크 교체(재배포)까지 재개가 유지됨. Fargate 배포가 관리형 플러그인 버킷으로 자동 설정(설정 불필요): 버킷의 이전 이름 `mysql-dsql-migrator-plugins-<account>-<region>`을 지정하며, 앱은 이를 관리형 버킷으로 읽음: 새 배포는 `mysql-dsql-migrator-plugins-<account>-<region>-an`, 이전 이름의 버킷이 있는 배포는 그 버킷(배포 가이드의 *관리형 버킷 소유권* 보안 노트 참고). 로컬은 미설정 시 위 SQLite 경로 사용. `DSQL_MIGRATOR_JOB_STATE_BUCKET`은 Full Load 작업 스냅샷에 같은 역할. 그 밖의 이름은 지정한 그대로 사용. 두 버킷에 보내는 모든 요청은 이 자격 증명의 AWS 계정을 버킷의 예상 소유자로 지정하므로, 다른 계정이 소유한 버킷은 절대 사용하지 않음: 앱이 쓸 수 있는 버킷이 없으면 상태를 저장하지도 복원하지도 않고, 앱이 모든 화면 위에 그 거부를 표시하며, 활동 로그에 기록. |
| `DSQL_MIGRATOR_FULL_LOAD_TABLE_PARALLELISM` | `4` (≤16) | 동시에 로드하는 테이블, 또는 큰 테이블의 부분 수(각각 worker 프로세스 하나). 큰 실행에서는 태스크의 vCPU 수(최대 16)로 설정. |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_PARALLELISM` | `8` (≤32) | 테이블 또는 부분당 in-flight `INSERT … ON CONFLICT` 배치의 최대 수(그 안에서 읽는 키 범위당 최대 2개, 이 값이 더 작지 않으면 최소 4개), 실행당 최대 128개: Aurora DSQL 테이블의 키 범위 하나는 동시 진행 배치 수와 관계없이 약 20,000 rows/s를 쓰므로(2026년 10월, Aurora DSQL의 2026년 11월 스토리지 업그레이드 이전에 측정한 값이며, AWS에 따르면 이 업그레이드는 쓰기 처리량을 높입니다), 배치를 늘려도 커밋 지연과 Aurora DSQL 컴퓨트 비용만 늘어남. |
| `DSQL_MIGRATOR_FULL_LOAD_BATCH_ROWS` | `2000` (≤3000) | 배치 쓰기당 행 수, DSQL의 트랜잭션당 3000행 한도로 하드캡. |
| `DSQL_MIGRATOR_FULL_LOAD_PREFETCH` | `1` (켜짐) | 읽기 선행 prefetch 큐(리더 스레드가 bounded 큐를 채우는 동안 쓰기 진행). 켜 두세요. A/B 벤치마크로 pre-prefetch 경로를 재현할 때만 `0`. |
| `DSQL_MIGRATOR_FULL_LOAD_READER_SHARDS` | `0` (자동, ≤32) | `FULL_LOAD_TABLE_PARALLELISM`이 1보다 클 때, 정수 선행 키 컬럼이 있는 큰 테이블을 몇 개의 기본 키 구간으로 나누어 읽고 쓰는지: `0` = 추정 5,000,000행부터 2,500,000행마다 하나, 최대 32; `1` = 꺼짐; `2`–`32` = 정확히 그 수. PostgreSQL: 구간들이 스냅샷 하나를 공유. MySQL: 리더 세션 하나가 스냅샷 하나에서 읽음; 별도 스냅샷 부분은 binlog 시작 지점이 있는 Full load + CDC에서 2 이상을 명시해야 함. 매뉴얼 §3.8 / §7.2 참고. |
| `DSQL_MIGRATOR_FULL_LOAD_SHARD_MIN_ROWS` | `1000000` | 테이블을 나누는 최소 추정 행 수(자동은 5,000,000행도 필요); 더 작은 테이블은 단일 리더. |
| `DSQL_MIGRATOR_VALIDATE_MAX_WORKERS` | `4` (≤32) | Validation에서 동시에 비교하는 테이블 수. `1` = 순차. |
| `DSQL_MIGRATOR_LOG_LEVEL` | `INFO` | 시작 로그 레벨. `DEBUG`는 실패 이벤트에 stacktrace(콜 스택만) 추가. 런타임에 **Settings → Activity log**(*Log level*)에서도 변경 가능. |
| `DSQL_MIGRATOR_ACTIVITY_LOG_STDOUT` | `false` | 활동 로그 이벤트를 stdout에도 미러링(ECS에서는 → CloudWatch, EC2 호스트에서는 → journald). 런타임에 **Settings → Activity log**(ECS에서는 *Mirror to CloudWatch Logs*, EC2 호스트에서는 *Mirror to the system journal*)에서 토글 가능. |
| `BEDROCK_MODEL_ID` | `global.anthropic.claude-sonnet-5` | AI 보조용 Bedrock 모델 / 추론 프로파일 id. 항상 `global.*` 프로파일 — 모든 상용 리전에서 호출 가능하며, `us.*`는 us-east-1/us-east-2/us-west-2에서만 해석됩니다. |
| `BEDROCK_REGION` | _(미설정)_ | Amazon Bedrock 호출용 리전. |

AI 보조는 기본 off이며 UI에서 켭니다. UI는 설정된 모델에 최소한의 호출을 보내고(Bedrock이 그 모델을
사용할 수 없다고 하거나 모델 약관 외의 이유로 거부하면 대체(fallback) 모델도 시도하며, 대체 모델이
응답하면 Connect가 경고와 함께 그 모델을 선택합니다) 조치 가능한 실패 이유를 보고하는 **Verify AI
access** 사전 점검도 제공합니다. 각 모델은 AWS 계정에서 한 번
활성화되어 있어야 합니다 — AWS Marketplace 권한이 있는 사람이 모델 약관(agreement)을 수락합니다(매뉴얼
[2장](docs/manual/ko/02-evaluation-and-schema-conversion.md)). 튜닝 노브의 배경은 매뉴얼
[성능과 튜닝](docs/manual/ko/07-performance-and-tuning.md).

> **참고** — CDC 스케일링은 여기서 설정하지 않고 추론됩니다. 커넥터 노브(테이블별 토픽 파티션 수, 싱크
> `tasks.max`, MSK Connect MCU)는 cdc-stack 배포 시점에 캡처 대상 테이블 수로부터 결정됩니다. 고급
> 환경 변수 재정의(`DSQL_MIGRATOR_CDC_TOPIC_PARTITIONS` / `_SINK_TASKS_MAX` / `_MCU_COUNT`)는 매뉴얼
> [§7.2 — CDC](docs/manual/ko/07-performance-and-tuning.md)에 문서화돼 있습니다.

</details>

---

<br>

## 버전 / 변경 이력

현재 버전: [`pyproject.toml`](pyproject.toml); 버전별 변경 내용:
[**CHANGELOG.ko.md**](CHANGELOG.ko.md).

---

<br>

## 라이선스

**Apache License 2.0**으로 배포됩니다 — [`LICENSE`](LICENSE)와 [`NOTICE`](NOTICE) 참고.
`connectors/plugins/` 아래에 미리 빌드된 서드파티 커넥터 아티팩트(Debezium 및 런타임 의존성)를
번들로 포함하며, 각 라이선스는 [`THIRD-PARTY-NOTICES.md`](THIRD-PARTY-NOTICES.md)에 정리되어
있습니다. 번들된 의존성 중 MySQL Connector/J는 GPL-2.0(Universal FOSS Exception 포함)이므로
재배포 전 확인이 필요합니다.
