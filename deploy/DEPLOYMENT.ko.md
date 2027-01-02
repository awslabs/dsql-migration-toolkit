# 배포 가이드 — MySQL / PostgreSQL → Aurora DSQL Migration Toolkit (app-stack)

_언어: [English](DEPLOYMENT.md) | **한국어** | [日本語](DEPLOYMENT.ja.md)_

이 도구는 **고객 자신의 AWS 계정 안에서(단일 테넌트)** 배포합니다 — 어디서나 같은 도구·같은
UI이며 **어디서 실행하느냐**만 다릅니다. 선택적 스트리밍 **CDC 파이프라인**(MSK + Debezium +
싱크)은 별도의 `cdc-stack`이며 여기서 다루지 않습니다.

## 어디서 실행할지 선택

하나를 고르세요 — 각 모드는 아래에 자체 섹션이 있습니다.

- **[로컬에서 실행](#로컬에서-실행)** — `uv run …`, **인프라 없음.** 내 머신이 엔진이므로 소스(MySQL 또는
  PostgreSQL)와 DSQL **양쪽**에 도달할 수 있어야 합니다. 평가·소규모 마이그레이션에 적합. **👉 먼저 이걸
  시도하세요.**
- **[ECS Fargate에 배포](#ecs-fargate에-배포)** — **실제·대규모 마이그레이션에 권장.** 내 VPC 안에서
  단일 태스크 **ECS Fargate** 서비스로 실행되고 이미지는 **ECR**에서 가져오므로, 데이터 경로가 내 노트북이
  아니라 AWS 안에 머뭅니다. 앱은 **AWS Systems Manager Session Manager**를 통해 `localhost`에서 엽니다.
  로드 밸런서, 인증서, VPN, 인바운드 규칙이 필요 없습니다. **HTTPS 로드 밸런서**는 선택 사항이며,
  비공개로 두거나 **Cognito** 로그인을 앞에 두고 공개할 수 있습니다.
- **[단일 EC2 호스트에서 실행](#단일-ec2-호스트에서-실행-소스에서)** — 앱을
  **소스에서**(`git` + `uv` + **systemd** 서비스) 실행하고 **SSM 포트포워드**로 접속합니다(ALB·인바운드
  규칙 없음). 상태는 보존형 EBS 볼륨에 둡니다. 계정이 **컨테이너/ECR**를 쓸 수 없을 때 씁니다.

파라미터, 직접 배포하는 방법, 환경 변수, 보안 노트는 [배포 참고 문서](REFERENCE.ko.md)에 있습니다.

---

<br>

## 예상 비용

**us-east-1** (2025) 기준 대략적인 **자릿수 수준** 추정치이며 — **견적이 아닙니다**. 실제 비용은
리전·사용량에 따라 달라지므로 [AWS Pricing Calculator](https://calculator.aws/)로 계정 기준으로
산정하세요. 성격이 매우 다른 두 부분:

**1. 컨트롤 플레인 앱** (배포 중 상시 실행) — 소액:

| 리소스 | 대략 비용 | 비고 |
|---|---|---|
| ECS Fargate 태스크 | ~$0.05–0.20/hr | 기본 1 vCPU/2 GB → 대형 Full Load 시 4 vCPU/8 GB; 선택한 CPU/메모리에 비례 |
| NAT 게이트웨이(앱의 서브넷이 쓰는 경우) | GB당 ~$0.045 | Full Load가 Aurora DSQL에 쓰는 데이터가 모두 거쳐 갑니다: TB당 약 $45 |
| Application Load Balancer | ~$0.0225/hr + LCU | 로드 밸런서를 선택했을 때만 |
| EC2 인스턴스 + EBS 볼륨 | 인스턴스 유형의 시간당 요금 + 볼륨 요금 | EC2 모드만. Fargate 태스크와 로드 밸런서 대신 듭니다. 볼륨은 삭제할 때까지 과금됩니다 |
| S3(잡/세션 상태·플러그인 버킷) + CloudWatch Logs | 센트 수준 | 미미 |
| Cognito (선택) | 관리자 소수는 프리티어 | OIDC 로그인 활성화 시에만 |

**대형 Full Load는 NAT 게이트웨이를 거치지 않으면 더 저렴합니다.** 방법은 두 가지입니다.

- **클러스터용 VPC 엔드포인트**([AWS PrivateLink](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/privatelink-managing-clusters.html)):
  TB당 약 $10에, 가용 영역마다 시간당 $0.01가 더해집니다. 프라이빗 DNS 이름을 켜고, 앱의 보안 그룹과
  (CDC를 쓴다면) 커넥터의 보안 그룹이 5432 포트로 접근할 수 있게 하세요. 새로 배포할 때는 `deploy`가
  엔드포인트를 스스로 찾습니다. 이미 배포한 앱이라면 `deploy --dsql "<클러스터 ARN>"`을 다시 실행하세요.
- **앱을 퍼블릭 서브넷에 배치**(`--subnets`): GB당 비용이 없고, 태스크의 퍼블릭 IP 주소에 시간당 약
  $0.005가 듭니다. 보안 그룹은 이때도 인터넷에서 오는 연결을 받지 않습니다.

Aurora **DSQL**(타깃)과 리전 간 **데이터 전송**은 **사용량 기반**(쓰기·스토리지·egress)이라 사전
산정 불가 — 계산기 참고.

**2. 선택적 CDC 파이프라인** (CDC 마이그레이션 실행 중에만) — **여기가 지배적**:

| 리소스 | 대략 비용 |
|---|---|
| **Amazon MSK Serverless** (1 클러스터) | ~$0.75/hr 기본 **+ 파티션-시간/스토리지** (토픽이 변경을 30일 동안 보존) |
| **MSK Connect** (소스 + 싱크) | ~6 MCU × $0.11 ≈ $0.66/hr |
| NAT 게이트웨이 (스택이 자체 생성할 때만) | ~$0.045/hr + GB당 데이터 처리 |

→ **CDC 실행 중에는 시간당 ≈ $1.5–$2.0, 시작하기 전과 멈춘 동안에는 시간당 ≈ $0.8–$1.1**: 커넥터는
CDC를 실행하는 동안에만 있습니다. CDC 파이프라인은 **배포한 순간부터 삭제할 때까지
과금**되므로 — **마이그레이션 완료 즉시 "CDC 인프라 삭제"를 실행**하세요. CDC 없는 Full Load는 이
중 **아무것도** 만들지 않습니다. (앱도 배포 시점에 같은 추정치를 문맥에 맞춰 보여주고, 정리 단계에서
잔여 과금을 경고합니다.)

---

<br>

## 로컬에서 실행

**ECS Fargate 배포를 결정하기 전에, 먼저 로컬에서 시도해보세요** — **명령어 한 줄이면 UI가 뜹니다.
끝입니다.**

```console
$ uv run dsql-migration-toolkit ui
NiceGUI ready to go on http://127.0.0.1:8080
```

이 URL을 브라우저에서 열면 바로 사용 — **인프라도, 빌드도, 만들 AWS 리소스도 없습니다.** 첫 확인·
평가·소규모 마이그레이션에 좋고, Fargate로 갈지 결정하기 전에 써보기 좋습니다.

<details>
<summary><b>스크린샷</b> — 도구 UI(5단계 가이드 워크플로우)</summary>

<div align="center">
  <a href="../docs/images/demo-ui.png"><img src="../docs/images/demo-ui.png" alt="도구 UI — 5단계 가이드 마이그레이션 워크플로우" width="900"></a>
</div>

</details>

UI가 내 머신에서 돌고(브라우저 → `127.0.0.1:8080`), **마이그레이션 자체도 거기서 실행**됩니다 — 내
워크스테이션이 소스를 읽고 DSQL에 쓰는 엔진이라, 모든 데이터가 내 머신과 네트워크를 통과합니다.
따라서 **내 데스크톱이 소스(MySQL 또는 PostgreSQL)와 타깃 Aurora DSQL _양쪽_ 모두에 도달**할 수 있어야 합니다 —
프라이빗 소스는 SSM 포트포워드 / VPN이 필요하고, 내 머신은 DSQL 리전으로의 아웃바운드 HTTPS +
AWS 자격증명이 있어야 합니다. 인프라 없음 — 평가 / 소규모 마이그레이션 / 개발에 적합. 호스팅
아키텍처는 아니며, 실제 마이그레이션은 **[ECS Fargate](#ecs-fargate에-배포)를** 쓰세요.

> [!TIP]
> **재시작에도 세션(과 편집)을 유지하세요.** 브라우저 세션 id(저장된 워크벤치가 보관되는 키)가
> 바뀌지 않도록 `DSQL_MIGRATOR_STORAGE_SECRET`을 고정 값으로 저장해 두세요. 리포지토리 루트에서 **한 번만**
> 실행하면, 그 뒤로는 `ui`가 `.env`에서 이 값을 읽습니다:
>
> ```bash
> echo "DSQL_MIGRATOR_STORAGE_SECRET=$(openssl rand -hex 32)" >> .env
> ```
>
> - **설정하지 않으면** — 재시작마다 세션 id가 바뀌어, 워크플로 진행과 **Schema Conversion 편집**
>   (커스터마이즈한 타깃 DDL, 예: `TINYINT(1)`→`smallint`)이 복원되지 않고, Full Load 재실행이 기본
>   변환으로 테이블을 재생성합니다.
> - **설정하면** — 세션이 중단한 지점부터 이어지고, 재실행이 적용된 스키마를 재사용합니다.
>
> 이 값은 비밀로 취급하세요. `.env`는 git에서 제외됩니다.

---

<br>

## ECS Fargate에 배포

> [!TIP]
> **프로덕션 — 실제·대규모 마이그레이션에 권장.** 데이터 경로 전체가 내 노트북이 아니라 AWS
> 안에 머뭅니다(소스 → Fargate → DSQL).

### 먼저: 앱을 어떻게 열지 정하기

| 앱을 여는 방법 | 배포 방법 | 이럴 때 고르세요 |
| --- | --- | --- |
| **Session Manager** (기본값) | 아래 명령 | 한 명이나 몇 명이 마이그레이션에 도구를 쓸 때. 내 컴퓨터의 `http://localhost:8080`에서 열립니다. VPN, 도메인, 인증서가 필요 없고, 누가 열 수 있는지는 IAM이 정합니다 |
| **비공개 로드 밸런서** | `--access load-balancer` | 팀이 VPC에 연결된 VPN이나 Direct Connect를 거쳐 URL로 열 때. [로그인을 추가](#비공개-로드-밸런서)하지 않으면 **로그인 절차가 없어**, 허용한 주소 범위 안에서는 누구나 앱을 열 수 있습니다 |
| **공개 로드 밸런서** | [`--public`](#cognito-로그인으로-공개하기) | 인터넷에서 열어야 하고 도메인이 있을 때. 앞에 항상 Cognito 로그인을 둡니다 |

Session Manager와 로드 밸런서는 나중에 `deploy --access`로 서로 바꿀 수 있습니다. 마이그레이션을 시작하기 전이나
끝난 뒤에 바꾸세요. 앱의 주소가 바뀌고, 브라우저는 그 주소에서 새 세션을 시작하기 때문입니다. 로드 밸런서를
비공개에서 공개로, 또는 그 반대로 바꿀 수는 없습니다. 이전 버전으로 배포한 스택에는 로드 밸런서가 있으며,
업데이트해도 그대로 유지됩니다.

명령 하나로 스택을 만듭니다. 이 저장소의 v0.1.623 이상 체크아웃에서 실행하세요.

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" --source "<RDS 식별자>"
uv run dsql-migration-toolkit open
```

`--dsql`이나 `--source`를 빼면 리전에 있는 것의 목록에서 고를 수 있습니다. 나머지는 이 두 값에서 찾아냅니다. 각 값과 그 출처, 만들 리소스를 먼저 보여 주고, 무엇이든 만들기
전에 확인을 받습니다. 배포는 몇 분 걸리며, 그다음 `open`이 앱을 브라우저에서 엽니다. 이미지는 **ECR
Public**에 게시된 것을 가져오므로 빌드할 필요가 없습니다. `--dry-run`을 붙이면 이 내용을 먼저 확인할 수 있고,
도구의 S3 버킷 말고는 아무것도 만들지 않습니다.

### 1. 사전 요구사항

- **이 저장소와 [`uv`](https://docs.astral.sh/uv/)** — 명령을 실행할 컴퓨터에 필요합니다. 이
  가이드의 `aws` 명령에는 최신 **AWS CLI v2**도 필요합니다.
- **[Session Manager 플러그인](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)**
  — 앱을 여는 컴퓨터마다 필요합니다. macOS에서는 `brew install --cask session-manager-plugin`을 실행하세요.
- **AWS 자격증명** — 관리자 역할이면 충분합니다. 권한을 좁힌 역할이라면 CloudFormation으로 스택의
  리소스(IAM 역할, ECS, 보안 그룹, Secrets Manager 시크릿, CloudWatch Logs)를 만들고, 도구의 S3 버킷을
  만들고, RDS, VPC, Aurora DSQL 리소스를 읽을 수 있어야 합니다. 앱을 열려면
  [다음 권한](#앱을-열-수-있는-사람)이 필요합니다. 로드 밸런서를 쓰려면 Elastic Load Balancing과 ACM 권한도
  필요합니다. self-signed 테스트 인증서에는 `openssl`과 인증서를 ACM으로 가져오는(import) 권한이, 공개 접근에는
  Cognito 권한이 더 필요합니다.
- **소스와 같은 리전의 Aurora DSQL 클러스터**
  ([만드는 방법](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html)).
- **이 계정이 소유한 VPC** — 소스에 닿을 수 있고, 인터넷으로 나갈 수 있는 서브넷이 있어야 합니다. 로드
  밸런서에는 두 가용 영역의 서브넷이 필요합니다. 따로 지정하지 않으면 소스의 VPC를 씁니다. 인터넷으로 나갈 수
  없으면
  [이미지를 내 ECR 저장소로 복사](#게시된-이미지를-내-ecr-저장소로-복사하기)하세요.
- **VPC 안에 있는 소스** — express configuration으로 만든 Aurora PostgreSQL 클러스터는 VPC에 속하지
  않습니다. 먼저 VPC로 옮기거나, 스냅샷을 VPC 안에 복원하세요.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. app-stack 배포

`--dsql`에는 클러스터의 ARN, 엔드포인트, 식별자 중 하나를, `--source`에는 RDS 또는 Aurora
인스턴스나 클러스터의 식별자 또는 엔드포인트를 넣습니다. 둘을 빼면 리전(`--region`, 없으면 `AWS_REGION`,
그것도 없으면 프로파일의 리전)의 클러스터와 데이터베이스를 보여 주고 번호로 고르게 합니다. 소스가 RDS에 없으면
위치를 직접 알려 주세요.

```bash
uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" \
  --vpc-id "<VPC ID>" --source-cidr 10.20.0.0/16 --source-port 3306
```

**자동으로 찾는 값**

| 값 | 어디서 찾나 | 직접 정하려면 |
| --- | --- | --- |
| 리전 | 클러스터의 ARN 또는 엔드포인트 | 클러스터 식별자만 줄 때 `--region`(없으면 `AWS_REGION`, 그것도 없으면 프로파일의 리전) |
| VPC, 소스의 보안 그룹과 포트 | 소스 데이터베이스 | `--source` 대신 `--vpc-id`, `--source-cidr`, `--source-port` |
| Connect에 미리 채울 소스의 엔진과 writer 호스트 | 소스 데이터베이스. Aurora의 reader나 인스턴스를 주면 그 클러스터의 writer를 씁니다 | `--set SourceDbEngine`, `--set SourceDbHost` |
| 서브넷 | VPC의 라우트 테이블. 외부로 나갈 수 있는 프라이빗 서브넷을 쓰고, 없으면 퍼블릭 서브넷을 쓰면서 태스크에 공인 IP를 붙입니다. 프라이빗 서브넷이 있지만 주소가 부족한 경우처럼 쓸 수 없으면 먼저 묻습니다 | `--subnets`, `--alb-subnets` |
| 앱을 여는 방법 | Session Manager. 인바운드 규칙이 없습니다 | `--access load-balancer`, `--public` |
| Aurora DSQL의 호스트 이름 | 클러스터의 공개 이름. VPC에 그 클러스터의 VPC 엔드포인트가 있으면 프라이빗 이름을 씁니다 | `--set DsqlEndpoint` |

**물어보는 것**

- **Aurora DSQL 클러스터와 소스 데이터베이스.** 지정하지 않았을 때만 묻습니다. 하나뿐이면 그것을 쓰고 알려
  줍니다.
- **HTTPS 인증서.** 로드 밸런서를 쓸 때만 묻습니다. `--certificate`로 ACM 인증서를 지정하거나
  `--self-signed`를 주면 묻지 않습니다. 둘 다 없으면 브라우저가 경고하는 self-signed **테스트** 인증서를
  제안하며, 전에 만든 것이 있으면 다시 씁니다.
- **어느 것을 쓸지.** 서로 다른 후보가 여럿이면 목록을 보여 주고 고르게 합니다. 말없이 고르지
  않습니다.
- **진행할지.** 변경 내용을 보여 준 뒤 마지막으로 확인합니다.

**자주 쓰는 옵션** (전체 목록은 `deploy --help`)

| 옵션 | 하는 일 |
| --- | --- |
| `--dry-run` | 값과 변경 내용만 보여 주고 아무것도 적용하지 않습니다. 도구의 S3 버킷과 그 안의 템플릿은 남을 수 있습니다. |
| `--access load-balancer` | Session Manager 대신 [비공개 로드 밸런서](#비공개-로드-밸런서)를 앱 앞에 둡니다. |
| `--allow-cidr 10.0.0.0/8` | 로드 밸런서를 쓸 때, 앱을 열 수 있는 주소 범위 하나를 정합니다. VPN이나 Direct Connect로 접속한다면 그 범위를 넣으세요. |
| `--ai` | [AI 어시스트](REFERENCE.ko.md#ai-어시스트-변환-활성화-optional)를 켭니다. |
| `--set ContainerCpu=4096 --set ContainerMemory=8192` | 그 밖의 [템플릿 파라미터](REFERENCE.ko.md#파라미터-레퍼런스)를 정합니다. 이 예는 실제 Full Load에 맞는 [태스크 크기](REFERENCE.ko.md#태스크-사이징--containercpu--containermemory)입니다. |
| `--tag team=data` | 스택과 그 리소스에 태그를 답니다. 태그가 여러 개면 반복해서 쓰세요. 앱이 나중에 만드는 CDC 스택에도 같은 태그가 달립니다. |
| `--stack-name` | 기본값은 `dsql-migration-toolkit`입니다. 소문자, 최대 28자. |
| `--profile` | 사용할 AWS 프로파일입니다. |

#### 소스가 앱의 접속을 받게 하기

**`deploy`는 소스의 보안 그룹을 바꾸지 않습니다.** 그룹의 인바운드 규칙을 읽고, 소스가 앱의 접속을 이미 받는지
알려 줍니다. 받지 않으면 빠진 규칙을 추가하는 명령을 확인을 받기 전에 한 번, 끝날 때 다시 한 번 출력합니다.
그 보안 그룹을 관리하는 사람이 스택이 만들어지는 동안 실행하면 됩니다.

`--source-cidr`로 지정한 소스이거나 직접 배포한다면, 앱의 서브넷마다 인바운드 규칙을 하나씩 직접 추가하세요.
포트는 `SourceDbPort`, 서브넷은 `ServiceSubnetIds`(EC2에서는 `HostSubnetId`)입니다.

```bash
# 각 서브넷의 주소 범위:
aws ec2 describe-subnets --region "<region>" --subnet-ids "<서브넷 ID>" "<서브넷 ID>" \
  --query 'Subnets[].CidrBlock' --output text
# 범위마다 한 번씩(MySQL은 3306, PostgreSQL은 5432, 또는 직접 정한 포트):
aws ec2 authorize-security-group-ingress --region "<region>" --group-id "<소스 보안 그룹 ID>" \
  --protocol tcp --port 3306 --cidr "<서브넷 범위>"
```

`InvalidPermission.Duplicate`라는 응답은 규칙이 이미 있다는 뜻입니다. 마이그레이션이 끝나면 규칙을
제거하세요. 서브넷 대신 앱의 보안 그룹을 지정한 규칙으로도 앱은 연결되지만, 그 규칙은 `destroy` 전에
삭제해야 합니다. 다른 그룹의 규칙이 참조하는 보안 그룹은 AWS가 삭제하지 않기 때문입니다. CDC를 쓰면
소스가 커넥터의 서브넷에서 오는 접속도 받아야 합니다. 커넥터는 앱의 보안 그룹을 쓰지 않습니다.

#### 앱 열기

```bash
uv run dsql-migration-toolkit open
```

`http://localhost:8080`을 앱으로 포워드하고 브라우저를 엽니다. 앱을 쓰는 동안 계속 실행해 두고, 멈추려면
Ctrl-C를 누르세요. 다른 로컬 포트를 쓰려면 `--port`로 지정하세요.

- **마이그레이션에는 이 연결이 필요 없습니다.** Full Load와 CDC는 AWS에서 실행됩니다. 연결을 닫거나 노트북이
  절전 모드로 들어가도 계속됩니다. 진행 상황을 보려면 `open`을 다시 실행하세요.
- **연결이 끊기면 스스로 다시 연결합니다.** 세션이 끝났거나, 네트워크가 바뀌었거나, 앱의 태스크가 교체된
  경우입니다.
- **세션이 유휴 상태가 되지 않게 합니다.** 앱이 응답하는지 15초마다 확인하기 때문입니다. 세션 하나가 지속되는
  시간을 제한하려면 Session Manager의
  [최대 세션 시간](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-preferences-max-timeout.html)을
  설정하세요.

로드 밸런서를 쓰면 `open`은 출력된 URL을 엽니다.

##### 앱을 열 수 있는 사람

Session Manager로 열 때는, 앱의 태스크에 대한 `ssm:StartSession`이 IAM 권한으로 허용된 사람이면 누구나 앱을 열
수 있습니다. 앱 자체에는 로그인이 없습니다. 앱을 여는 것만 허용하려면 다음 정책을 주세요. 리전, 계정, 그리고 스택
이름인 `dsql-migration-toolkit`을 내 값으로 바꾸세요.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "FindTheStack",
      "Effect": "Allow",
      "Action": ["cloudformation:DescribeStacks", "cloudformation:DescribeStackResources"],
      "Resource": "arn:aws:cloudformation:us-east-1:123456789012:stack/dsql-migration-toolkit/*"
    },
    {
      "Sid": "FindTheTask",
      "Effect": "Allow",
      "Action": ["ecs:ListTasks", "ecs:DescribeTasks"],
      "Resource": "*",
      "Condition": {
        "ArnEquals": {
          "ecs:cluster": "arn:aws:ecs:us-east-1:123456789012:cluster/dsql-migration-toolkit-cluster"
        }
      }
    },
    {
      "Sid": "ForwardAPort",
      "Effect": "Allow",
      "Action": "ssm:StartSession",
      "Resource": [
        "arn:aws:ecs:us-east-1:123456789012:task/dsql-migration-toolkit-cluster/*",
        "arn:aws:ssm:us-east-1::document/AWS-StartPortForwardingSession"
      ],
      "Condition": { "BoolIfExists": { "ssm:SessionDocumentAccessCheck": "true" } }
    },
    {
      "Sid": "OwnSessions",
      "Effect": "Allow",
      "Action": ["ssm:TerminateSession", "ssm:ResumeSession", "ssmmessages:OpenDataChannel"],
      "Resource": "arn:aws:ssm:*:*:session/*",
      "Condition": {
        "StringEquals": { "ssm:resourceTag/aws:ssmmessages:session-id": "${aws:userid}" }
      }
    }
  ]
}
```

- **`ForwardAPort`를 그대로 두세요.** 조건을 빼거나 다른 문서를 더하면 `ssm:StartSession`으로 앱 컨테이너의 root
  셸도 열 수 있고, 그 컨테이너에는 앱의 IAM 역할이 있습니다. `ecs:ExecuteCommand`도 마찬가지이므로 앱만 쓰는
  사람에게는 주지 마세요.
- **MFA를 요구하세요.** 이 정책이 들어 있는 역할이나 권한 세트에 설정합니다.
- **AWS CloudTrail에 기록이 남습니다.** 누가 언제 세션을 시작했는지 알 수 있습니다. 포워드한 포트로 오가는
  내용은 Session Manager가 기록하지 않습니다.

##### 비공개 로드 밸런서

```bash
uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" --source "<RDS 식별자>" \
  --access load-balancer --allow-cidr "<VPN 범위>"
```

출력된 URL은 VPC 안에서, 또는 VPC에 연결된 VPN이나 Direct Connect로 여세요. 내 주소가 허용된 범위 안에
있어야 합니다. 허용된 범위는 VPC 자체의 범위이거나 `--allow-cidr`에 넣은 범위입니다. 이 옵션은 VPC의 범위를
**대체**하므로, 접속할 사람을 모두 포함하는 범위 하나를 넣으세요. self-signed 인증서를 쓰면 브라우저가 먼저
경고하는데, 무시하고 계속 진행하세요.

**허용된 범위 안에서는 누구나 앱을 열 수 있습니다.** 로그인을 요구하려면
`--set EnableCognitoAuth=true --admin-email <주소>`를 추가하세요. 이때는 로드 밸런서가 Cognito를 호출하므로,
로드 밸런서의 서브넷에 NAT 게이트웨이로 가는 경로가 필요합니다.

##### 처음 보이는 화면

도구는 **Connect** 화면에서 시작하고, 다음은 미리 채워져 있습니다.

- **소스:** `--source`로 배포했다면 엔진, 호스트, 포트. 사용자 이름과 비밀번호를 준비하세요. PostgreSQL은
  데이터베이스 이름도 필요합니다.
- **타깃:** Aurora DSQL 클러스터의 엔드포인트와 리전. 비밀번호는 없습니다. 앱이 자신의 IAM 역할로
  로그인합니다.

그다음은 [**사용자 매뉴얼**](../docs/manual/ko/README.md)을
[소스와 타깃 연결](../docs/manual/ko/01-setup.md#15-소스와-타깃-연결)부터 따라가세요.

#### Cognito 로그인으로 공개하기

`--public`은 앱을 인터넷에 공개하며, 앞에 항상 Cognito 로그인을 둡니다. 같은 리전에 있는 보유
도메인의 ACM 인증서와 첫 사용자의 이메일 주소가 필요합니다.

```bash
uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" --source "<RDS 식별자>" \
  --public --certificate "<인증서 ARN>" --domain migrate.example.com \
  --admin-email you@example.com
```

- Cognito가 그 사용자에게 임시 비밀번호를 메일로 보냅니다. 사용자를 더 추가하려면
  [운영자 사용자 만들기](REFERENCE.ko.md#운영자-사용자-만들기-cognito--cognito를-켰을-때만)를 보세요.
- `--domain`은 인증서에 포함된 이름이어야 합니다. 배포한 뒤
  [그 이름이 ALB를 가리키게](REFERENCE.ko.md#dns를-alb로-지정--optional-커스텀-도메인만) 하세요. 지정하지 않으면
  주소가 ALB 자체 이름이 되어 브라우저가 인증서를 경고합니다.
- 로그인 페이지는 어디서나 열립니다. 범위를 좁히려면 `--allow-cidr`를 쓰세요.
- 로드 밸런서는 비공개와 공개를 서로 바꿀 수 없습니다. 새 `--stack-name`으로 스택을 하나 더 배포하세요.

#### 게시된 이미지를 내 ECR 저장소로 복사하기

태스크의 서브넷에 인터넷으로 나가는 경로가 없을 때 필요합니다. 게시된 이미지는 ECR Public에 있고, VPC
엔드포인트로는 ECR Public의 이미지를 가져올 수 없습니다.

다음 명령은 인터넷에 연결되고 Docker나 호환 도구가 있는 머신의 저장소 루트에서 실행하세요. 체크아웃이
배포하는 이미지를 그대로 복사합니다. `AWS_REGION`에는 소스의 리전을 지정하세요. 이미지는 태스크의 아키텍처인
`linux/amd64`용입니다.

```bash
export AWS_REGION=us-east-1
export VERSION="$(sed -n 's|^ *Default: public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:||p' deploy/cloudformation.yaml)"
export REGISTRY="$(aws sts get-caller-identity --query Account --output text).dkr.ecr.$AWS_REGION.amazonaws.com"
export IMAGE="$REGISTRY/dsql-migration-toolkit:$VERSION"

aws ecr create-repository --repository-name dsql-migration-toolkit \
  --image-tag-mutability IMMUTABLE --region "$AWS_REGION"
aws ecr get-login-password --region "$AWS_REGION" \
  | docker login --username AWS --password-stdin "$REGISTRY"

docker pull --platform linux/amd64 "public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:$VERSION"
docker tag "public.ecr.aws/z0q0i9j0/mysql-dsql-migrator:$VERSION" "$IMAGE"
docker push "$IMAGE"
```

배포하기 전에, VPC에 다음 엔드포인트가 있는지 확인하세요.

- **모든 배포:** ecr.api, ecr.dkr, S3(gateway), logs, secretsmanager, sts, ssmmessages(Session Manager로 앱을
  열 때 사용)와 Aurora DSQL 클러스터의
  [연결 엔드포인트](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/privatelink-managing-clusters.html#privatelink-connecting-clusters).
  소스 비밀번호가 Secrets Manager에 있으면 rds도 필요합니다.
- **AI 어시스트를 쓸 때:** Bedrock runtime.
- **CDC를 쓸 때:** CloudFormation, Amazon MSK 등 CDC가 추가로 호출하는 AWS API.

인터페이스 엔드포인트에는 프라이빗 DNS를 켜세요. 엔드포인트의 보안 그룹은 앱 서브넷의 주소 범위에서 오는
443 포트 연결을 허용해야 하고, Aurora DSQL 클러스터의 엔드포인트는 5432 포트를 허용해야 합니다.

그다음 복사한 이미지로 배포하세요. 인터넷으로 나가는 경로가 없는 서브넷은 명령이 스스로 고르지 않으므로
직접 지정합니다.

```bash
uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" --source "<RDS 식별자>" \
  --subnets "<서브넷 ID>,<서브넷 ID>" --set ContainerImageUri="$IMAGE"
```

- **이 저장소의 태그는 변경할 수 없으므로** 항상 같은 이미지를 가리킵니다. 태그 대신 digest로 지정하려면
  `docker push`가 출력하는 digest를 쓰세요.
- **업데이트는 복사한 이미지를 유지하고** 템플릿만 체크아웃의 버전으로 바꿉니다. 그러므로 그 버전의
  이미지도 복사한 다음(`create-repository`는 생략) 업데이트할 때 지정하세요:
  `deploy --set ContainerImageUri="$IMAGE"`.
- **이 경우에는 ECR pull-through 캐시가 더 간단하지 않습니다.** ECR을 AWS PrivateLink로 쓰면, 캐시를 통해
  이미지를 처음 가져올 때
  [인터넷으로 나가는 경로가 필요합니다](https://docs.aws.amazon.com/AmazonECR/latest/userguide/vpc-endpoints.html#ecr-vpc-endpoint-considerations).

#### 옵션을 파일에 두기

`--config` 없이 처음 배포하면 그때의 입력값을 `./deploy.toml`에 저장합니다(파일이 이미 있으면 그대로
둡니다). 비밀 값은 들어 있지 않고 git에서도 제외됩니다. 직접 작성할 때도 옵션 이름을 그대로 쓰고,
템플릿 파라미터는 `[set]`에, 태그는 `[tags]`에 넣습니다.

```toml
dsql = "arn:aws:dsql:us-east-1:123456789012:cluster/f0a1b2c3d4e5f6a7b8c9d0e1f2"
source = "my-aurora-cluster"
access = "session-manager"

[set]
ContainerCpu = 4096
ContainerMemory = 8192

[tags]
team = "data"
```

```bash
uv run dsql-migration-toolkit deploy --config deploy.toml
```

명령줄에 준 옵션이 파일보다 우선합니다. 같은 폴더에서 실행하는 `status`, `destroy`, 그다음 `deploy`는 스택의
이름, 리전, 프로파일을 `./deploy.toml`에서 스스로 읽고 그렇다고 알려 줍니다. `--stack-name`이나 `--region`을 주거나
`AWS_REGION`이 다른 리전이면 읽지 않으며, `destroy --yes`도 읽지 않습니다. 파일의 스택이 기본 스택이 아니면
`deploy --yes`는 멈춥니다. 나머지 값은 `--config`를 줄 때만 읽습니다.

#### 스크립트나 AI 에이전트로 실행하기

`--yes`가 대신 답하는 것은 마지막 진행 확인뿐입니다. 그 밖에 물어봐야 하는 상황이 되면 멈추고, 후보와
지정할 옵션을 알려 줍니다. 로드 밸런서를 쓴다면 `--certificate`나 `--self-signed`를 함께 주세요. 종료 코드는
성공(dry run 포함)이 0, 실패가 1, 잘못된 명령줄이 2입니다.

AI 코딩 에이전트에 긴 프롬프트는 필요 없습니다. 먼저 `deploy --dry-run`을 실행해 결과를 보여 주고,
동의한 뒤에만 배포하라고 하세요.

#### 배포한 뒤

```bash
uv run dsql-migration-toolkit open
uv run dsql-migration-toolkit status
uv run dsql-migration-toolkit deploy
uv run dsql-migration-toolkit destroy
```

`status`는 스택의 상태, 이미지, URL과 함께 앱이 실행 중인지, 마지막 태스크가 왜 실패했는지, 로그를 보는 명령을
보여 줍니다. `deploy`를 다시 실행하면 [업데이트](#새-이미지-버전으로-업데이트)하고, `destroy`는 스택을
[삭제](#teardown)합니다. `./deploy.toml`이 없으면 기본 스택 이름과 `AWS_REGION`의 리전(없으면 프로파일의 리전)을
씁니다. 그 스택이 없으면 그 리전에 있는 이 도구의 앱 스택을 알려 줍니다.

같은 템플릿을 Console이나 AWS CLI로 직접 배포하려면 [직접 배포하기](REFERENCE.ko.md#직접-배포하기-console-또는-aws-cli)를 보세요.

#### 배포가 실패하거나 중단했을 때

- **변경을 승인하기 전에 Ctrl-C를 누른 경우:** 아무것도 배포되지 않습니다. 명령이 준비해 둔 것도 도구의
  S3 버킷만 남기고 지웁니다.
- **승인한 뒤에 Ctrl-C를 누르거나 자격증명이 만료된 경우:** 진행 상황 표시만 멈추고, 배포는 AWS의
  CloudFormation에서 계속됩니다. 필요하면 다시 로그인하고, 출력된 `status` 명령을 실행하세요.
- **이미 진행 중인 배포를 멈추려는 경우:** CloudFormation이 끝날 때까지 `destroy`는 실행되지 않습니다.
  `status`가 출력하는 AWS 명령을 실행하세요. 첫 배포는 `aws cloudformation delete-stack`, 업데이트는
  `aws cloudformation cancel-update-stack`입니다. 단일 EC2 호스트의 첫 배포를 멈추면 상태 볼륨이 남을 수
  있습니다. 과금되므로 삭제하세요.
- **첫 배포가 실패한 경우:** 무엇이 실패했는지 출력합니다. 원인을 고치고 같은 명령을 다시 실행하면, 실패한 스택을
  삭제할지 묻고 이어서 배포합니다. `--yes`를 주면 묻지 않으니, 출력된 `destroy` 명령을 먼저 실행하세요. 단일 EC2
  호스트에서는 상태 볼륨이 남을 수 있으며, 명령이 알려 줍니다. 과금되므로 삭제하세요.
- **단일 EC2 호스트가 앱을 설치하지 못한 경우:** 실패한 단계와 로그를 보는 방법을 출력합니다. 스택은 만들어진
  상태이므로, 원인을 고치고 출력된 `destroy` 명령을 실행한 뒤 다시 `deploy`하세요.
- **업데이트가 실패한 경우:** CloudFormation이 스택을 이전 상태로 되돌립니다. 원인을 고치고 같은 명령을 다시
  실행하세요. 스택이 다른 상태이면 무엇을 실행할지 명령이 알려 줍니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 새 이미지 버전으로 업데이트

체크아웃을 최신으로 받고 `deploy`를 다시 실행하세요.

```bash
git pull
uv run dsql-migration-toolkit deploy
```

이미지와 템플릿이 체크아웃의 버전으로 바뀌므로, 앱의 권한과 ECS 서비스 설정의 변경도 함께 적용됩니다. 주지 않은 파라미터는 지금 값을 유지하므로 `--dsql`과
`--source`는 필요 없습니다. 변경 내용을 보여 주고 교체되거나 제거되는 것을 표시한 다음 확인을 받습니다.
`--yes`를 주면, 로그인 사용자나 로드 밸런서를 교체하거나 제거하는 업데이트에서는 적용하지 않고 멈춥니다.
단일 EC2 호스트는 업데이트 방식이 [다릅니다](#4-호스트-업데이트).

**실행 중인 작업을 먼저 끝내거나 정지하세요.** 업데이트로 앱이 재시작될 수 있습니다. ECS Fargate에서는 명령이
실행 중인 Full Load가 있는지 확인해 진행 상황을 알려 주고, `--yes`를 주면 Full Load를 끝내는 대신 멈춥니다.
`destroy`도 마찬가지입니다. v0.1.623 이하의 앱은 어느 작업이 자기 것인지 남기지 않으므로, 이때는 `--yes`를
주어도 경고만 하고 계속합니다.

설정을 바꿀 때는 `deploy --set ContainerCpu=4096 --set ContainerMemory=8192`처럼 바꿀 것만 주면 됩니다.
직접 지정한 이미지로 실행 중인 스택은 `--set ContainerImageUri=<이미지 URI>`로 다른 이미지(예:
[새 버전의 복사본](#게시된-이미지를-내-ecr-저장소로-복사하기))를 지정하기 전까지 그 이미지를 유지합니다.

이 가이드의 이전 버전으로 만든 앱 스택의 이름은 `mysql-dsql-migrator`(단일 EC2 호스트는
`mysql-dsql-migrator-ec2`)이며 그대로 유지됩니다: CloudFormation은 스택 이름을 바꿀 수 없습니다.
업데이트와 정리(teardown) 명령에는 내 스택의 이름을 쓰세요.

컨트롤 플레인이 태스크 하나이므로 잠깐 중단되는 것은 정상입니다. 데이터, Aurora DSQL 클러스터, CDC
인프라는 그대로이고, 같은 브라우저로 다시 열면 보던 단계로 돌아갑니다. 데이터베이스 자격증명만 Connect에서
다시 입력하세요. 이전 버전으로 되돌리기 전에는
[업데이트 후 유지되는 것과 롤백](REFERENCE.ko.md#직접-업데이트하기-유지되는-것-롤백)을 먼저 보세요.

**v0.1.617 이하 버전으로 배포한 CDC 인프라**는 업데이트하는 동안에도 계속 스트리밍하며, 업데이트한 뒤에도
정지하고 다시 시작하고 삭제할 수 있습니다. 다만 다음 경우에는 Start CDC가 CDC 인프라를 삭제하고 다시 배포하라고
안내합니다.

- **한 번도 시작하지 않은 경우.** PostgreSQL 소스이거나 단일 EC2 호스트에서 배포한 CDC 인프라가 해당합니다.
- **새 시작 지점이 기록된 지점보다 뒤인 경우.** MySQL 소스용으로 단일 EC2 호스트에서 배포한 CDC 인프라가
  해당합니다.
- **이번 Start에 필요한 설정이 그 인프라에 없는 경우.** 예를 들어 v0.1.604 이전에 배포한 CDC 인프라에는 **Require
  TLS** 설정이 없습니다.

MySQL 소스라면, 단일 EC2 호스트에서 배포한 것이 아닌 한 삭제에 15–25분이 걸립니다. AWS가 Lambda 함수의
네트워크 인터페이스를 먼저 제거하기 때문입니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### AI 어시스트 켜기 (선택)

```bash
uv run dsql-migration-toolkit deploy --ai
```

AI 어시스트는 내 AWS 자격증명으로 Amazon Bedrock에서만 동작합니다. AWS Marketplace 권한이 있는 사람이 모델
약관을 계정당 한 번 수락한 다음, 앱에서 AI를 켜고 **Verify AI access**를 실행하세요. 모델 목록과 약관 수락
방법은 [참고 문서](REFERENCE.ko.md#ai-어시스트-변환-활성화-optional)에 있습니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### Teardown

남아서 과금되는 것이 없도록 이 순서로 제거하세요.

1. **CDC 인프라**(배포했다면). 비용이 가장 큽니다. 앱이 떠 있는 동안 **Start over(사이드바 맨 아래) → Delete all
   CDC infrastructure**로 삭제하세요(2–5분). 앱이 이미
   없다면 [직접 제거하세요](REFERENCE.ko.md#앱-없이-cdc-인프라-제거하기).

   연결된 Aurora DSQL 클러스터에 쓰는 CDC 스택에만 적용되므로, 먼저 타깃 연결을 테스트하세요. 다른 클러스터의
   CDC에는 **Also delete** 상자가 따로 있습니다.

   **PostgreSQL 소스에서 Full load + CDC를 실행했다면** CDC 인프라를 배포하지 않았어도 앱이 떠 있는 동안
   **Start over**를 선택하세요. Full Load가 소스에 복제 슬롯을 만들었고, 이 슬롯은 소스에 WAL을 계속 쌓습니다.
   대화 상자에서 슬롯과 publication을 삭제할 수 있습니다.
2. **앱 스택:**

   ```bash
   uv run dsql-migration-toolkit destroy
   ```

   삭제할 것과 남길 것을 보여 주고 스택 이름을 입력하게 합니다. 이 도구의 CDC 인프라가 리전에 남아 있으면
   거부합니다.
3. **어떤 스택에도 속하지 않는 것:** 도구의 S3 버킷, 자체 서명 테스트 인증서, 직접 만든 Route 53 레코드.
   명령은 [참고 문서](REFERENCE.ko.md#모두-직접-제거하기)에 있습니다. Aurora DSQL 클러스터와 그 데이터, 소스 데이터베이스는 그대로
   남습니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 문제 해결

| 증상 | 가능 원인 / 조치 |
| --- | --- |
| 노트북에서 로드 밸런서의 URL이 타임아웃됨 | 로드 밸런서가 비공개입니다. 내 주소가 VPC에 닿을 수 있고 허용된 범위 안에 있어야 합니다. VPN을 쓴다면 `deploy --allow-cidr <VPN 범위>`를 다시 실행하세요. VPN이 없으면 `deploy --access session-manager`로 여는 방법을 Session Manager로 바꾸고 `open`을 실행하세요. |
| `open`이 access denied를 출력함 | 내 IAM 사용자나 역할에 [앱을 여는 권한](#앱을-열-수-있는-사람)이 필요합니다. |
| 인터넷으로 나갈 수 없는 VPC에서 Connect가 Aurora DSQL에 연결 못 함 | 앱에 클러스터의 VPC 엔드포인트가 필요합니다. 프라이빗 DNS를 켜야 하고, 엔드포인트의 보안 그룹이 5432 포트를 허용해야 합니다. 이때 클러스터의 호스트 이름은 `<클러스터 ID>.dsql-<suffix>.<region>.on.aws`로 달라집니다. `deploy`는 엔드포인트를 찾으면 이 이름을 채웁니다. 엔드포인트를 나중에 만들었다면 `deploy --config deploy.toml`을 실행하세요. |
| Connect에서 소스 DB에 연결 못 함 | 소스의 보안 그룹이 앱의 서브넷을 허용하지 않습니다. [규칙을 추가](#소스가-앱의-접속을-받게-하기)하세요. 그다음 `SourceDbPort`와 `SourceDbSecurityGroupId`(또는 `SourceDbCidr`)가 맞는 데이터베이스를 가리키는지 확인하세요. |
| 서비스가 `runningCount=1`에 도달 못 함 | 대개 태스크가 이미지를 가져오지 못한 것입니다. 태스크가 중지되면 `deploy`가 바로 원인을 출력하고, 나중에는 `status`가 보여 줍니다. 시작이 두 번 실패하면 ECS가 포기합니다. 첫 배포는 실패로 끝나고, 업데이트는 이전 버전으로 돌아갑니다. 더 빨리 멈추려면 [배포가 실패하거나 중단했을 때](#배포가-실패하거나-중단했을-때)를 보세요. 예전 스택을 직접 업데이트하면서 이미지만 바꾸면 ECS가 몇 시간 동안 계속 시도합니다. [템플릿도 함께 업데이트](REFERENCE.ko.md#직접-업데이트하기-유지되는-것-롤백)하세요. |
| 이미지 pull에서 멈춤 / egress 없음(프라이빗 서브넷, NAT 없음) | 기본 이미지는 ECR Public에 있고, VPC 엔드포인트로는 ECR Public의 이미지를 가져올 수 없습니다. NAT 게이트웨이를 추가하거나 `--subnets`로 퍼블릭 서브넷을 지정하세요. VPC 엔드포인트만 쓸 수 있다면 [이미지를 내 ECR 저장소로 복사](#게시된-이미지를-내-ecr-저장소로-복사하기)하고, 그 절에 나오는 엔드포인트가 있는지 확인하세요. |
| 타깃 그룹 unhealthy / 502 | 앱이 `0.0.0.0:AppPort`에서 수신 안 함, 또는 헬스 체크 경로 `/` 실패 — 컨테이너 로그 확인. |
| ALB에서 504 / 타임아웃 | 태스크 SG가 ALB SG 인바운드를 허용 안 함, 또는 태스크가 egress 없는 서브넷에 있음. |
| Cognito 리디렉션 루프 / 401 | `AppDomainName`이 인증서와 Cognito 콜백 `https://AppDomainName/oauth2/idpresponse`와 일치해야 함; 사용자 미생성/미확인. |
| DSQL 인증 에러 | `DsqlClusterArn` 범위, 리전(`DSQL_MIGRATOR_AWS_REGION`), task-role `dsql:DbConnect`. |
| AI 켰을 때 Bedrock 에러 | `BedrockModelArns` 범위, 계정에서 모델 활성화(약관 수락, [참고 문서](REFERENCE.ko.md#ai-어시스트-변환-활성화-optional)), Bedrock 엔드포인트 egress. |
| AI 응답이 *the configured model is not enabled for this AWS account yet* 로 거부됨 (처음에는 Verify AI access가 통과했을 수 있음) | 모델의 1회성 AWS Marketplace 약관이 수락되지 않았습니다. 백그라운드 구독을 시도하는 동안 첫 호출들은 통과했지만, 태스크 역할이 (의도적으로) 구독할 수 없어 구독이 실패했습니다. AWS Marketplace 권한이 있는 사람이 약관을 수락하고(Bedrock 콘솔, 또는 `list-foundation-model-agreement-offers` + `create-foundation-model-agreement`, [참고 문서](REFERENCE.ko.md#ai-어시스트-변환-활성화-optional)) 약 2분 기다린 뒤 Verify AI access를 다시 실행하세요. 태스크 역할은 바꿀 필요가 없습니다. |
| 실패 진단에 더 상세히 필요 | **Settings → Activity log**(사이드바 푸터의 톱니)에서 로그 레벨을 `DEBUG`로 설정해 활동 로그 실패 이벤트에 Python 스택트레이스 추가; "Mirror to CloudWatch Logs"를 토글해 내구성 사본. 재배포 불필요. |

---

<br>

## 단일 EC2 호스트에서 실행 (소스에서)

**컨테이너/ECR를 쓸 수 없는 계정**을 위한 방식입니다. 같은 컨트롤 플레인 앱이 VPC
안의 **EC2 호스트 하나에서 소스 그대로**, **systemd 서비스**로 실행됩니다 — 이미지 빌드도 ECR도
ALB도 없습니다. UI에는 **SSM 포트포워드**로 접속합니다(호스트에 인바운드 규칙이 없음).
상태(Full Load 작업 / 세션)는 **보존형 EBS 볼륨**에 있어 재부팅 후에도 유지되며 **S3 버킷이 필요
없습니다.**

템플릿: **`deploy/cloudformation-ec2.yaml`**.

<details>
<summary><b>아키텍처 다이어그램</b> — 단일 EC2 호스트</summary>

<div align="center">
  <a href="../docs/images/architecture-aws-ec2.png"><img src="../docs/images/architecture-aws-ec2.png" alt="단일 EC2 호스트 아키텍처 — 마이그레이션 도구가 VPC 내 EC2 호스트 1대에서 소스 그대로 실행되고 SSM 포트포워드로 접속(ALB 없음), Aurora DSQL로 Full Load를 수행하며, Debezium 소스 + 커스텀 DSQL 싱크 커넥터가 MSK Connect에서 S3의 플러그인을 로드" width="820"></a>
</div>

</details>

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 언제 쓰나

- ✅ 계정/정책이 **컨테이너 실행이나 ECR pull을 금지**할 때.
- ✅ 그래도 Fargate처럼 **VPC 안의 프라이빗 데이터 경로**(소스 → 호스트 → DSQL)를 원하고, 데이터를
  노트북으로 우회시키고 싶지 않을 때.
- ❌ 그 외에는 **[ECS Fargate](#ecs-fargate에-배포)가** 낫습니다 — 여는 방법이 같고
  패치할 호스트가 없습니다.

> [!WARNING]
> **단일 호스트 = 단일 장애점(SPOF).** ALB도, Auto Scaling도, 두 번째 태스크도 없습니다. 상태는
> 인스턴스 재부팅/교체에도 보존형 EBS 볼륨에서 살아남지만, 컨트롤 플레인 자체는 한 대입니다 —
> 직접 진행하는 마이그레이션에는 적합하지만, 장기 상시 HA 서비스용은 아닙니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 1. 사전 요구사항

- **이 저장소, [`uv`](https://docs.astral.sh/uv/), Session Manager 플러그인** — 내 컴퓨터에
  필요합니다. UI는 이 플러그인으로 엽니다
  ([설치 안내](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)).
- **AWS 자격증명** — 관리자 역할이면 충분합니다. 권한을 좁힌 역할이라면 CloudFormation으로 스택의
  리소스(IAM 역할, EC2 인스턴스, EBS 볼륨, 보안 그룹, Secrets Manager 시크릿)를 만들고, 도구의 S3
  버킷을 만들고, RDS, VPC, Aurora DSQL 리소스를 읽을 수 있어야 합니다. UI를 열려면
  `ssm:StartSession`(인스턴스와 `AWS-StartPortForwardingSession` 문서),
  `ssmmessages:OpenDataChannel`(자신의 세션), `ec2:DescribeInstances`,
  `cloudformation:DescribeStacks`, `cloudformation:DescribeStackResources`도 필요합니다.
- **소스와 같은 리전의 Aurora DSQL 클러스터** — 만드는 방법은
  [ECS Fargate의 사전 요구사항](#1-사전-요구사항)에 있습니다.
- **인터넷으로 나갈 수 있는 서브넷** — 소스와 같은 VPC에 있어야 합니다. 호스트는 **첫 부팅 때
  `uv`, CPython, Python 휠을 받고 저장소를 클론하는 일을 모두 공개 인터넷**(astral.sh · PyPI · GitHub)에서 하므로 VPC 엔드포인트만으로는 부족합니다. NAT 게이트웨이가
  있는 프라이빗 서브넷이 가장 좋습니다.
- **호스트가 앱 소스를 가져오는 방법.** 기본값(`SourceMode=git`)은 공개 저장소를 HTTPS로
  클론합니다 — 자격증명 불필요. 호스트 네트워크가 저장소에 닿지 못하면, 체크아웃 tarball을
  이 계정이 소유한 버킷에 올려 `SourceMode=s3`(`SourceS3Uri`)를 사용하세요: 호스트는 이 계정이
  소유한 버킷에서만 내려받으므로(`aws s3api get-object --expected-bucket-owner`), 다른 계정에
  있는 그 이름의 버킷은 거부됩니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 2. 배포

이 저장소의 v0.1.623 이상 체크아웃에서 실행하세요.

```bash
git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
cd dsql-migration-toolkit
uv run dsql-migration-toolkit deploy --target ec2 --dsql "<클러스터 ARN>" --source "<RDS 식별자>"
```

[ECS Fargate 배포](#2-app-stack-배포)와 똑같이 동작합니다. 리전, VPC, 보안 그룹, 포트를 찾고, 값과
변경 내용을 보여 준 다음, 무엇이든 만들기 전에 확인을 받습니다. 다른 점은 다음과 같습니다.

- 서브넷을 하나만 고릅니다. 외부로 나갈 수 있는 프라이빗 서브넷을 쓰고, 없으면 퍼블릭 서브넷을 씁니다. 퍼블릭
  서브넷에서는 호스트에 공인 IP를 붙입니다. 인터넷으로 나가는 유일한 길이며, AWS가 시간 단위로 과금합니다.
  보안 그룹에 인바운드 규칙이 없으므로 외부에서 호스트로 접속할 수는 없습니다. 다른 서브넷은 `--subnets`로
  지정하세요.
- 호스트는 체크아웃이 속한 릴리스를 설치합니다. 다른 것은 `--set SourceRepoRef=<브랜치나 태그>`로 지정하세요.
- 로드 밸런서가 없으므로 인증서, `--public`, `--allow-cidr`도 없습니다.
- 기본 스택 이름은 `dsql-migration-toolkit-ec2`입니다. 이 배포의 `deploy.toml`이 있는 폴더가 아니라면 `status`와
  `destroy`에 `--stack-name`으로 이 이름을 주세요.
  [배포가 실패하거나 중단했을 때](#배포가-실패하거나-중단했을-때)도 마찬가지입니다.
- 직접 만든 tarball을 실행하려면 `--set SourceMode=s3 --set SourceS3Uri=s3://<bucket>/<key>`를 쓰세요.

호스트가 앱을 설치할 때까지(보통 몇 분) 기다린 다음, [UI를 여는](#3-ui-접속-ssm-포트포워드) 명령을
출력하고 끝납니다. Ctrl-C를 누르면 기다리는 것만 멈춥니다. 호스트는 443으로 Python 3.12와 휠을 설치한 뒤
서비스를 시작합니다. 로그는 호스트의 `/var/log/dsql-migrator-userdata.log`에 있습니다(root만 읽을 수 있으니
`sudo`로 보세요).

**그다음** ECS Fargate와 마찬가지로
[소스가 호스트의 서브넷에서 오는 접속을 받게 하세요](#소스가-앱의-접속을-받게-하기).

`--set`에 쓰는 파라미터와 Console, AWS CLI로 배포하는 방법은 [참고 문서](REFERENCE.ko.md#파라미터와-직접-배포하기)에 있습니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 3. UI 접속 (SSM 포트포워드)

```bash
uv run dsql-migration-toolkit open --stack-name dsql-migration-toolkit-ec2
```

[ECS Fargate에서](#앱-열기)와 똑같이 동작합니다. 이 배포의 `deploy.toml`이 있는 폴더에서는 `--stack-name`을 빼도
됩니다. 이 저장소가 없는 컴퓨터에서처럼 AWS CLI로 포트를 포워드하려면 스택 출력의 `HostInstanceId`를 쓰세요. 스택
출력의 `SsmPortForwardCommand`는 바로 실행할 수 있는 같은 명령입니다:

```bash
INSTANCE_ID=$(aws cloudformation describe-stacks --stack-name dsql-migration-toolkit-ec2 \
  --region "$AWS_REGION" --query "Stacks[0].Outputs[?OutputKey=='HostInstanceId'].OutputValue" --output text)

aws ssm start-session --target "$INSTANCE_ID" \
  --document-name AWS-StartPortForwardingSession \
  --parameters '{"portNumber":["8080"],"localPortNumber":["8080"]}' \
  --region "$AWS_REGION"
```

`http://localhost:8080`을 열면 도구 UI가 뜹니다(같은 가이드 워크플로우). 페이지가 열리지 않으면
`status --stack-name dsql-migration-toolkit-ec2`로 앱이 준비됐는지 확인하세요. 로컬에서 실행 중인 도구 등이 내 컴퓨터의 8080 포트를
이미 쓰고 있으면 `localPortNumber`를 바꾸고 그 포트로 여세요. 서비스 상태는 SSM Run Command로
`systemctl is-active dsql-migrator.service`와 `journalctl -u dsql-migrator`를 실행해 확인합니다.

앱을 쓰는 동안 명령을 계속 실행해 두세요. 계정의 자동 패치로 호스트가 재시작되면 앱도 함께 시작됩니다. 그러면
`open`은 스스로 다시 연결하고, AWS CLI 명령은 직접 다시 실행해야 합니다. 도구는 **Connect** 화면에서 시작합니다.
[필요한 것을 준비](#처음-보이는-화면)한 다음, 매뉴얼을
[소스와 타깃 연결](../docs/manual/ko/01-setup.md#15-소스와-타깃-연결)부터 따라가세요.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 4. 호스트 업데이트

바꿀 것만 주고 `deploy`를 다시 실행하세요. 나머지는 지금 값을 유지합니다.

```bash
uv run dsql-migration-toolkit deploy --target ec2 --set InstanceType=t3.xlarge
```

- **앱을 새 버전으로 올리지는 않습니다.** 호스트는 처음 부팅할 때만 앱을 설치합니다. 새 버전이 필요하면 다른
  `--stack-name`으로 새 스택을 배포한 다음(이 호스트에 저장된 세션은 옮겨지지 않습니다) 이 스택을
  `destroy`로 삭제하세요.
- **새 템플릿의 권한은 적용됩니다.** CDC와 AI 기능의 권한 등입니다.
- **v0.1.617 이하 버전을 설치한 호스트에서 CDC를 쓴다면 업데이트하지 마세요.** 그 버전은 새 템플릿에서 CDC를
  시작할 수 없습니다. 대신 새 스택을 배포하세요.
- **호스트를 교체하게 되는 업데이트는 적용 전에 멈춥니다.** AWS가 새 Amazon Linux 이미지를 내놓은 뒤의
  업데이트가 그렇습니다. 새 호스트가 상태 볼륨을 연결할 수 없기 때문입니다.
- **일부 설정은 호스트에서도 바꿔야 합니다.** [업데이트가 바꾸는 것](REFERENCE.ko.md#업데이트가-호스트에서-바꾸는-것)을 보세요.
- **실행 중인 작업을 먼저 끝내거나 정지하세요.** 업데이트로 호스트가 재시작될 수 있습니다.

<hr style="border: none; height: 1px; background-color: #d0d7de; margin: 1.5em 0;">

### 5. Teardown

CDC 인프라를 배포했다면 **호스트가 실행 중일 때** 먼저 삭제하세요: **Start over(사이드바 맨 아래) → Delete all
CDC infrastructure**. 연결된 Aurora DSQL 클러스터에 쓰는 CDC 스택에만 적용되므로, 먼저 타깃 연결을 테스트하세요.
다른 클러스터의 CDC에는 **Also delete** 상자가 따로 있습니다.

**PostgreSQL 소스에서 Full load + CDC를 실행했다면** CDC 인프라를 배포하지 않았어도 호스트가 실행 중일 때
**Start over**를 선택하세요. Full Load가 소스에 복제 슬롯을 만들었고, 이 슬롯은 소스에 WAL을 계속 쌓습니다. 대화
상자에서 슬롯과 publication을 삭제할 수 있습니다.

그런 다음 스택을 삭제하세요:

```bash
uv run dsql-migration-toolkit destroy --stack-name dsql-migration-toolkit-ec2
```

삭제할 것과 남길 것을 보여 주고 스택 이름을 입력하게 합니다.

> [!WARNING]
> **상태 볼륨은 남으며, 삭제할 때까지 과금됩니다.** `destroy`가 볼륨 ID를 보여 줍니다. CDC를 배포했다면
> 도구의 S3 버킷도 남습니다. 명령은 [참고 문서](REFERENCE.ko.md#직접-정리하기)에 있습니다.

---

<br>

## 더 자세한 내용

| 내용 | 위치 |
| --- | --- |
| Console이나 AWS CLI로 배포하기 | [직접 배포하기 (Console 또는 AWS CLI)](REFERENCE.ko.md#직접-배포하기-console-또는-aws-cli) |
| 모든 파라미터 | [파라미터 레퍼런스](REFERENCE.ko.md#파라미터-레퍼런스) |
| 실제 Full Load를 위한 CPU와 메모리 | [태스크 사이징 — `ContainerCpu` / `ContainerMemory`](REFERENCE.ko.md#태스크-사이징--containercpu--containermemory) |
| 커스텀 도메인과 Cognito 사용자 | [DNS를 ALB로 지정 — Optional (커스텀 도메인만)](REFERENCE.ko.md#dns를-alb로-지정--optional-커스텀-도메인만) |
| 로그와 진단 | [검증](REFERENCE.ko.md#검증) |
| 직접 업데이트하기, 롤백 | [직접 업데이트하기, 유지되는 것, 롤백](REFERENCE.ko.md#직접-업데이트하기-유지되는-것-롤백) |
| AWS 서비스와 아키텍처 다이어그램 | [사용되는 AWS 서비스](REFERENCE.ko.md#사용되는-aws-서비스) |
| 환경 변수 | [환경 변수](REFERENCE.ko.md#환경-변수) |
| 보안 노트 | [보안 노트](REFERENCE.ko.md#보안-노트) |
| 자체 이미지 빌드 | [부록 — 자체 이미지 빌드 (ECS Fargate 전용)](REFERENCE.ko.md#부록--자체-이미지-빌드-ecs-fargate-전용) |
