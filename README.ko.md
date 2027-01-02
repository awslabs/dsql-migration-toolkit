# Aurora DSQL Migration Toolkit

_언어: [English](README.md) | **한국어** | [日本語](README.ja.md)_

Amazon RDS / Aurora **MySQL** 또는 **PostgreSQL**을 분산형 PostgreSQL 호환 데이터베이스인
**Amazon Aurora DSQL**로 마이그레이션하는 웹 도구입니다. 스키마를 평가하고, 기계적으로 변환되는
것은 자동으로 변환하고, 데이터를 적재하고, 선택하면 계속 동기화(CDC)하고, 결과를 검증합니다.
직접 해야 할 작업은 분명하게 알려 줍니다.

> **여기서 시작하세요:** 무엇을 계획해야 하는지는 [**고객 FAQ**](docs/manual/ko/11-customer-faq.md),
> 단계별 안내는 [**사용자 매뉴얼**](docs/manual/ko/README.md)에 있습니다.

## 동작 방식

`Connect → Evaluation → Schema Conversion → Data Migration → Validation → Cut over`

| 단계 | 하는 일 |
| --- | --- |
| Connect | 소스와 타깃의 연결 정보를 입력합니다. 자격증명은 메모리에만 둡니다. |
| 1. Evaluation | 소스의 모든 객체를 분류(`AUTO` / `MANUAL` / `UNSUPPORTED`)하고 작업량을 추정합니다. |
| 2. Schema Conversion | 소스와 변환된 DDL을 나란히 보여 주고, 승인한 것을 적용합니다. |
| 3. Data Migration | 일관된 스냅샷을 재개 가능한 **Full Load**로 적재하고, 선택하면 **CDC**(연속 복제)로 이어 갑니다. |
| 4. Validation | 행 수, 체크섬, 기본 키를 비교하고 차이를 보고합니다. |
| 5. Cut over | 애플리케이션 전환 런북입니다. 전환 자체는 직접 합니다. |

**실제로 측정한 속도이며 보장하는 값은 아닙니다.** 16 vCPU Fargate 태스크에서 Aurora `db.r8g.16xlarge`
소스의 데이터를 Full Load로 적재한 속도는, 1억 5,000만 행 PostgreSQL 테이블 하나에서 초당 약 205,000행, 2,000만 행 MySQL
테이블 16개를 병렬로 적재할 때 초당 약 193,000행이었습니다([측정 조건과 결과](docs/manual/ko/12-performance-test-results.md)).

<details>
<summary><b>스크린샷</b></summary>

<img src="docs/images/demo-ui.png" alt="도구 UI — 5단계 가이드 마이그레이션 워크플로우" width="720">

</details>

## 아키텍처

<p align="center">
  <img src="docs/images/architecture-aws-simple.png" alt="아키텍처 다이어그램" width="720">
</p>

- **앱은 고객의 AWS 계정(또는 내 머신)에서** Python 프로세스 하나로 실행됩니다.
- **CDC는 별도의 선택적 스택입니다.** Amazon MSK Connect에서 Debezium과 이 프로젝트의
  [Aurora DSQL 싱크 커넥터](connectors/dsql-sink)가 돌고, Full Load의 스냅샷이 끝난 지점부터
  이어받으므로 변경이 유실되지 않습니다.
- **AI 어시스트(Amazon Bedrock)는 기본으로 꺼져 있습니다.** 켜면 스키마, DDL, 쿼리 플랜, 오류를
  사용하며, 도구는 오류를 보내기 전에 행의 값을 지웁니다
  ([볼 수 있는 것](docs/manual/ko/09-query-validation.md#95-ai-dba--앱-전역-어시스턴트)).

> [전체 AWS 다이어그램](docs/images/architecture-aws.png) ·
> [사용되는 AWS 서비스](deploy/REFERENCE.ko.md#사용되는-aws-서비스)

## 사전 요구사항

- **[`uv`](https://docs.astral.sh/uv/)** (실행과 배포에 모두 필요)와 Python 3.10+.
- **AWS 자격증명:** 셸에 설정하며, `dsql:DbConnect` 권한(`admin` 사용자는 `dsql:DbConnectAdmin`)이
  있어야 합니다. 배포에는 [권한이 더](deploy/DEPLOYMENT.ko.md#1-사전-요구사항) 필요합니다.
- **소스:** RDS / Aurora MySQL 5.7, 8.0, 8.4 또는 RDS / Aurora PostgreSQL 13–18과 읽기 전용
  사용자. 도구를 실행하는 곳에서 네트워크로 닿을 수 있어야 합니다. CDC에는 복제 권한이 더 필요하고,
  MySQL Full load + CDC 실행에는 소스가 `gtid_mode=ON`이 아니면 `RELOAD`도
  필요합니다([§1.6](docs/manual/ko/01-setup.md#16-cdc를-위한-소스-준비)).
- **타깃:** 소스와 **같은 AWS 리전**에 이미 있는 Aurora DSQL 클러스터. 도구가 클러스터를 만들지는
  않으므로 먼저 [만들어 두세요](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html).

> 전체 체크리스트: [§1.1](docs/manual/ko/01-setup.md#11-사전-요구사항).

## 빠른 시작

| | **로컬** | **ECS Fargate** | **EC2 (소스 실행)** |
|---|---|---|---|
| 적합한 용도 | 평가, 소규모 마이그레이션 | 실제·대규모 마이그레이션 | 컨테이너/ECR 사용 불가 |
| 셋업 | `uv sync` + 실행 | 명령 하나, 이미지 빌드 없음 | 명령 하나, 이미지 없음 |
| 데이터 경로 | 내 머신을 경유 | AWS 내부에 머무름 | AWS 내부에 머무름 |
| 안내 | 아래 | [ECS Fargate 배포](deploy/DEPLOYMENT.ko.md#ecs-fargate에-배포) | [단일 EC2 호스트에서 실행](deploy/DEPLOYMENT.ko.md#단일-ec2-호스트에서-실행-소스에서) |

로컬에서는 이렇게 실행합니다.

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv sync
uv run dsql-migration-toolkit ui
```

`http://127.0.0.1:8080`을 열고 **Connect**부터 시작하세요(옵션은
[§1.2](docs/manual/ko/01-setup.md#12-로컬에서-실행)).

내 AWS 계정에 배포하려면(v0.1.623 이상) 실행할 곳을 고르세요. 두 명령 모두 VPC, 서브넷, 포트를 찾아
만들 것을 보여 준 다음 확인을 받습니다. `--dsql`이나 `--source`를 빼면 리전에 있는 것의 목록에서 고를 수
있습니다.

**ECS Fargate** (기본값, 실제 마이그레이션에 권장):

```bash
uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" --source "<RDS 식별자>"
uv run dsql-migration-toolkit open
```

`open`은 AWS Systems Manager Session Manager를 통해 앱을 `http://localhost:8080`에 엽니다. VPN, 도메인, 인증서,
인바운드 규칙이 필요 없습니다.
대신 [Session Manager 플러그인](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)이
필요합니다. 팀이 함께 쓴다면 [로드 밸런서](deploy/DEPLOYMENT.ko.md#먼저-앱을-어떻게-열지-정하기)로 열 수도
있습니다.

**단일 EC2 호스트** (컨테이너/ECR을 쓸 수 없을 때). 여는 방법은 같습니다.

```bash
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<클러스터 ARN>" --source "<RDS 식별자>"
```

소스의 보안 그룹이 앱의 접속을 허용해야 합니다. 명령이 이를 확인하고, 규칙이 없으면
[규칙을 추가하는 명령](deploy/DEPLOYMENT.ko.md#소스가-앱의-접속을-받게-하기)을 출력합니다.

## 먼저 알아둘 것

- **소스의 행과 컬럼은 바꾸지 않습니다.** CDC가 소스에 실행하는 구문은 감사 기록되는 다음 몇 가지뿐입니다
  ([§3.1](docs/manual/ko/03-full-load.md#31-큰-그림)).
  - PostgreSQL에서는 복제 슬롯과 publication을 만들고, 경우에 따라 그 publication을 수정합니다. 키를 바꾼
    테이블에는 `REPLICA IDENTITY FULL`도 설정하며, 이 설정은 마이그레이션이 끝난 뒤에도 남습니다.
  - MySQL에서는 Full load + CDC 실행이 `FLUSH BINARY LOGS`를 실행합니다.
- **PostgreSQL에서 CDC를 쓸 계획이면 처음부터 Full load + CDC를 선택하세요.** Full Load만 실행한
  뒤에 CDC를 시작하면 테이블을 다시 복사합니다.
- **트리거와 루틴은 마이그레이션하지 않습니다.** Evaluation이 각각을 나열하고 직접 다시 만드는 방법을
  안내합니다. 트리거는 데이터 적재 후에(CDC 마이그레이션이라면 cut over 시점에) 만드세요.
- **CDC는 DDL을 복제하지 않습니다.** 소스의 스키마 변경은 Aurora DSQL에 직접 반영합니다.
- **이 도구는 변경을 소스로 되돌려 복제하지 않습니다.** cut over 후에도 Aurora DSQL에
  쓴 데이터를 가지고 소스 쪽으로 돌아갈 수 있게 하려면 [**dsql-fallback-replicator**](https://github.com/awslabs/dsql-fallback-replicator)를
  검토하세요. Aurora DSQL의 변경을 원본 데이터베이스의 클론으로 복제하는 별도의 오픈소스 프로젝트입니다.
  cut over 며칠 전에 미리 준비하고, 이 도구의 CDC를 멈춘 다음 그쪽 복제를 시작하세요.
- **Aurora DSQL의 제약이 그대로 적용됩니다.** 트랜잭션당 최대 3,000행, 값당 약 1 MiB
  등입니다([6장](docs/manual/ko/06-limitations.md)).

## 문서

- [**사용자 매뉴얼**](docs/manual/ko/README.md): 단계별 안내, 성능 측정 결과, 한계, FAQ
- [**배포 가이드**](deploy/DEPLOYMENT.ko.md): 앱 열기, 업데이트, AI 어시스트, 삭제,
  [환경 변수](deploy/REFERENCE.ko.md#환경-변수)
- [**변경 이력**](CHANGELOG.ko.md)

## 질문과 버그 신고

[GitHub Issues](https://github.com/awslabs/dsql-migration-toolkit/issues)에 올려 주세요. 보안 문제는
이슈로 올리지 말고 [`SECURITY.md`](SECURITY.md)의 안내를 따라 주세요.

## 라이선스

**Apache License 2.0**입니다([`LICENSE`](LICENSE), [`NOTICE`](NOTICE)). `connectors/plugins/`에
포함된 커넥터 아티팩트는 서드파티 소프트웨어입니다([`THIRD-PARTY-NOTICES.md`](THIRD-PARTY-NOTICES.md)).
그중 MySQL Connector/J는 GPL-2.0(Universal FOSS Exception 포함)이므로 재배포 전에 확인하세요.
