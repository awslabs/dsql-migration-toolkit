# 1. 설정

[사용자 매뉴얼](README.md) › 1. 설정

_언어: [English](../en/01-setup.md) | **한국어** | [日本語](../ja/01-setup.md)_

이 장에서는 도구를 실행해 브라우저에서 열고, 소스 데이터베이스와 Aurora DSQL 클러스터에 연결합니다.

도구가 이미 브라우저에 열려 있다면 [§1.5](#15-소스와-타깃-연결)로 가세요. 먼저 시험해 보고 싶다면
로컬에서 실행하세요([§1.2](#12-로컬에서-실행)).

어디서 실행하든 도구와 화면은 같습니다. 실행할 수 있는 곳은 다음 세 가지입니다.

| 실행하는 곳 | 적합한 경우 | 여는 방법 | 상태를 보관하는 곳 |
|---|---|---|---|
| **[로컬](#12-로컬에서-실행)** | 평가와 비교적 작은 마이그레이션 | `http://127.0.0.1:8080` | 내 컴퓨터의 파일 |
| **[ECS Fargate](#13-aws에서-실행-ecs-fargate)** | 실제 마이그레이션. 보통 이 방법을 씁니다. | Session Manager를 통해 `http://localhost:8080`. 로드 밸런서도 쓸 수 있습니다. | Amazon S3. 태스크가 교체돼도 유지됩니다. |
| **[단일 EC2 호스트](#14-단일-ec2-호스트에서-실행-소스에서)** | 컨테이너나 Amazon ECR을 쓸 수 없는 계정 | Session Manager를 통해 `http://localhost:8080` | EBS 볼륨. 호스트가 교체돼도 유지됩니다. |

**이 페이지의 내용**

- [1.1 사전 요구사항](#11-사전-요구사항)
- [1.2 로컬에서 실행](#12-로컬에서-실행)
- [1.3 AWS에서 실행 (ECS Fargate)](#13-aws에서-실행-ecs-fargate)
- [1.4 단일 EC2 호스트에서 실행 (소스에서)](#14-단일-ec2-호스트에서-실행-소스에서)
- [1.5 소스와 타깃 연결](#15-소스와-타깃-연결)
- [1.6 CDC를 위한 소스 준비](#16-cdc를-위한-소스-준비)

## 1.1 사전 요구사항

### 소스 데이터베이스

도구가 네트워크로 접속할 수 있는 Amazon RDS 또는 Aurora 데이터베이스가 필요합니다. 다음 버전은
마이그레이션 전 과정을 테스트했습니다.

| 소스 | 버전 |
|---|---|
| RDS for MySQL | 5.7, 8.0, 8.4 |
| Aurora MySQL | 5.7(버전 2), 8.0(버전 3), 8.4 |
| RDS for PostgreSQL, Aurora PostgreSQL | 13~18 |

- MySQL 5.7은 표준 지원이 끝났으므로 RDS Extended Support 요금이 부과될 수 있습니다.
- 다른 PostgreSQL 메이저 버전도 도구가 거부하지는 않지만, 테스트하지 않았습니다.

CDC를 쓰지 않는다면 **소스 사용자에게는 읽기 권한만 있으면 됩니다.** PostgreSQL 테이블에 행 수준 보안(RLS)이
설정되어 있다면, 그 사용자가 모든 행을 읽을 수 있어야 합니다([0장](00-before-you-begin.md)).

CDC를 쓰면 도구가 소스에서 몇 가지 SQL 문도 실행합니다.

- **MySQL Full load + CDC, `gtid_mode`가 `ON`이 아닐 때:** `FLUSH BINARY LOGS`를 한 번 실행합니다. `RELOAD`
  권한이 필요합니다. 데이터를 쓰지 않고, 테이블도 잠그지 않습니다.
- **PostgreSQL CDC:** 논리 복제 슬롯을 만들고, 마이그레이션하는 테이블만 담은 publication을 만듭니다. CDC
  인프라를 삭제할 때 둘 다 삭제합니다.
- **PostgreSQL CDC의 일부 경우:** 키를 바꾼 테이블에는 `REPLICA IDENTITY FULL`을 설정합니다. Full Load
  뒤에 선택한 테이블은 publication에 추가합니다.

### 타깃 클러스터

Aurora DSQL 클러스터가 필요합니다. 도구가 대신 만들어 주지는 않습니다. 만드는 방법은
[Aurora DSQL 시작하기](https://docs.aws.amazon.com/aurora-dsql/latest/userguide/getting-started.html)를
참고하세요.

- **리전.** 소스, 클러스터, 도구가 모두 같은 AWS 리전에 있어야 합니다. 리전 간 마이그레이션은 지원하지
  않습니다.
- **접속 권한.** Aurora DSQL에는 비밀번호가 없습니다. 도구는 AWS 자격증명으로 유효 시간이 짧은 토큰을 만들어
  로그인합니다. 따라서 그 자격증명에 클러스터에 연결할 권한이 있어야 합니다.
- **버전.** 정식 출시(GA) 버전인 `MVR.2025.1`(PostgreSQL 16)을 사용하세요.

> [!WARNING]
> PostgreSQL 18 프리뷰(`MVR.2026.1`)로는 마이그레이션하지 마세요. 시험 실행에만 쓰세요. 이 프리뷰는
> 임시(ephemeral) 클러스터에서만 실행됩니다. 임시 클러스터에는 백업도 특정 시점 복구도 없고, 7일 이내에
> 클러스터와 데이터가 삭제됩니다.

### 도구를 로컬에서 실행할 때

- Python 3.10 이상과 [`uv`](https://docs.astral.sh/uv/).
- 내 컴퓨터에서 소스와 Aurora DSQL 양쪽에 접속할 수 있는 네트워크. 소스가 프라이빗 서브넷에 있다면
  VPN이나 SSM 포트포워드가 필요합니다.
- 환경 변수, `~/.aws`, 또는 이름을 지정한 프로파일에 있는 AWS 자격증명. 필요한 권한은 다음과 같습니다.

| 권한 | 필요한 작업 |
|---|---|
| `dsql:DbConnectAdmin` | 기본 사용자인 `admin`으로 Aurora DSQL에 연결 |
| `dsql:DbConnect` | 다른 데이터베이스 사용자로 Aurora DSQL에 연결 |
| `dsql:GetCluster` | 클러스터 이름 표시, CDC 인프라 배포 |
| `secretsmanager:GetSecretValue`, `rds:DescribeDBInstances`, `rds:DescribeDBClusters` | AWS Secrets Manager에서 소스의 사용자 이름과 비밀번호 읽기(선택 사항). RDS나 Aurora 엔드포인트에는 세 권한이 모두 필요합니다. `localhost`의 터널에는 첫 번째 권한만 필요합니다. |
| `bedrock:InvokeModel`과 `bedrock:InvokeModelWithResponseStream` | AI 어시스트(선택 사항). 두 권한이 모두 필요합니다. |
| [FAQ Q29](11-customer-faq.md#f-cut-over-롤백--운영)에 나열된 CDC 권한 | CDC 인프라 배포, 시작, 삭제. CDC를 쓰는 마이그레이션에만 필요합니다. |

### 도구를 AWS에서 실행할 때

배포 가이드의 사전 요구사항을 참고하세요.
[ECS Fargate](../../../deploy/DEPLOYMENT.ko.md#1-사전-요구사항)와
[단일 EC2 호스트](../../../deploy/DEPLOYMENT.ko.md#단일-ec2-호스트에서-실행-소스에서)의 요구사항이
따로 있습니다.

## 1.2 로컬에서 실행

모든 데이터가 내 컴퓨터와 그 네트워크를 거칩니다. 따라서 평가나 비교적 작은 마이그레이션에 쓰세요.

**도구를 로컬에서 실행하려면**

1. 저장소를 받고 의존성을 설치합니다.

   ```bash
   git clone --filter=blob:none https://github.com/awslabs/dsql-migration-toolkit.git
   cd dsql-migration-toolkit
   uv sync
   ```

2. 웹 UI를 시작합니다.

   ```bash
   uv run dsql-migration-toolkit ui
   ```

3. 브라우저에서 `http://127.0.0.1:8080`을 엽니다. **Connect** 화면이
   나타납니다([§1.5](#15-소스와-타깃-연결)).

도구는 `127.0.0.1`과 `localhost`로 열 때만 응답합니다. **Invalid host header**가 보이면 리버스 프록시를
거치는 등 다른 이름으로 연 것입니다. `DSQL_MIGRATOR_ALLOWED_HOSTS`에 그 이름을 설정하고 도구를 다시
시작하세요.

### 파일로 Connect 화면 채우기

연결 정보를 매번 입력하지 않으려면 저장소 루트의 `.env` 파일에 적어 두세요. 한 줄에 하나씩 `KEY=value`
형식으로 씁니다. 파일을 바꾸면 도구를 다시 시작하세요.

| 대상 | 키 |
|---|---|
| 소스 | `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_REQUIRE_TLS` (`true`) |
| Aurora DSQL | `TARGET_ENDPOINT`, `TARGET_REGION`, `TARGET_USERNAME` |

Git은 이 파일을 무시합니다. 비밀번호가 평문으로 저장되므로 로컬 작업에만 쓰세요. **Password** 필드는
비어 있습니다. 비워 두면 `DB_HOST`의 호스트에 `DB_PASSWORD`를 씁니다.

> [!TIP]
> 다시 시작한 뒤에도 같은 세션으로 돌아오려면 `DSQL_MIGRATOR_STORAGE_SECRET`도 한 번 설정하세요. 배포
> 가이드의 [로컬에서 실행](../../../deploy/DEPLOYMENT.ko.md#로컬에서-실행)을 참고하세요.

## 1.3 AWS에서 실행 (ECS Fargate)

명령 하나로 소스의 VPC에 도구를 배포합니다. 도구는 ECS Fargate 태스크 하나로 실행됩니다. 두 번째 명령은 내
컴퓨터에서 도구를 엽니다. 모든 옵션과 업데이트, 삭제 방법은 [배포 가이드](../../../deploy/DEPLOYMENT.ko.md)에
있습니다.

### 배포하기 전에

- **내 컴퓨터에
  [Session Manager 플러그인](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)을
  설치하세요.** 기본적으로 AWS Systems Manager Session Manager를 통해 앱을 열므로 VPN, 도메인, 인증서가 필요
  없습니다. 대신 로드 밸런서를 쓰려면
  [앱을 어떻게 열지 정하기](../../../deploy/DEPLOYMENT.ko.md#먼저-앱을-어떻게-열지-정하기)를 참고하세요.
- **내 계정이 소유한 VPC와 서브넷을 쓰세요.** 다른 계정이 AWS RAM으로 공유한 서브넷은 지원하지 않습니다.
  공유 서브넷에서는 CDC가 네트워크 인터페이스를 만들 때 `AccessDenied`로 실패합니다.

### 배포하기

**도구를 배포하려면**

1. 저장소를 clone한 디렉터리에서 다음 명령을 실행합니다. v0.1.623 이상이어야 합니다.

   ```bash
   uv run dsql-migration-toolkit deploy --dsql "<클러스터 ARN>" --source "<RDS 식별자>"
   ```

   명령이 리전, VPC, 서브넷, 보안 그룹, 포트를 찾아내고, 모든 값과 변경 내용을 보여 줍니다. `--dsql`이나
   `--source`를 빼면 리전에 있는 것의 목록에서 고를 수 있습니다.

2. 변경 내용을 확인하고 승인합니다. 승인하기 전에는 아무것도 배포되지 않습니다. 배포는 몇 분 걸립니다.

3. [소스가 앱의 접속을 받게 합니다](../../../deploy/DEPLOYMENT.ko.md#소스가-앱의-접속을-받게-하기).
   소스가 이미 받고 있는지 명령이 알려 주고, 아니면 빠진 규칙을 추가하는 명령을 출력합니다. 소스의 보안 그룹을
   바꾸지는 않습니다.

4. 앱을 열고 [§1.5](#15-소스와-타깃-연결)로 갑니다.

   ```bash
   uv run dsql-migration-toolkit open
   ```

   앱을 쓰는 동안 이 명령을 계속 실행해 두세요. Full Load와 CDC는 AWS에서 실행되므로 이 명령이 없어도
   계속됩니다. 앱으로 돌아오려면 다시 실행하세요.

앱을 업데이트하려면 clone한 저장소를 최신으로 갱신하고 `deploy`를 다시 실행하세요. `status`는 앱이 실행 중인지
보여 주고, `destroy`는 앱을 삭제합니다.

### 앱을 열 수 있는 사람 제한하기

> [!IMPORTANT]
> 앱에는 자체 로그인 기능이 없습니다. 기본 옵션으로 배포하면, 앱의 태스크에 대한 `ssm:StartSession`이 IAM
> 권한으로 허용된 사람은 누구나 앱을 열 수 있습니다. 앱만 쓰는 사람에게는
> [이 정책](../../../deploy/DEPLOYMENT.ko.md#앱을-열-수-있는-사람)을 주세요. 더 넓은 정책을 주면 앱 컨테이너의
> root 셸도 열 수 있습니다.

| 하려는 일 | 추가할 옵션 |
|---|---|
| VPN이나 Direct Connect를 거쳐 URL로 앱 열기 | `--access load-balancer --allow-cidr <범위>`. `--allow-cidr`를 빼면 VPC 자체의 범위가 허용됩니다. 그 범위 안에서는 누구나 앱을 열 수 있습니다. |
| Amazon Cognito 로그인을 앞에 두고 인터넷에서 열기 | `--public --certificate <ARN> --admin-email <주소>`. 내 도메인을 쓰려면 `--domain <이름>`도 추가합니다. 내 네트워크로 제한하려면 `--allow-cidr`를 추가합니다. |
| 비공개 로드 밸런서에 로그인을 요구 | `--access load-balancer --set EnableCognitoAuth=true --admin-email <주소>`. 로드 밸런서가 Cognito를 호출하므로, 로드 밸런서의 서브넷에 NAT 게이트웨이로 가는 경로가 필요합니다. |

### 실제 마이그레이션을 위한 설정

- **태스크를 프라이빗 서브넷에서 실행하세요.** NAT 게이트웨이가 있는 서브넷이어야 합니다. 명령이 그런
  서브넷을 찾으면 그것을 씁니다. 찾지 못하면 퍼블릭 서브넷을 쓰고 태스크에 공인 IP 주소를 붙입니다.
  소스가 크면 클러스터용 VPC 엔드포인트를 추가하세요. NAT 게이트웨이는 TB당 약 $45가 들기 때문입니다.
  [예상 비용](../../../deploy/DEPLOYMENT.ko.md#예상-비용)을 참고하세요.
- **활동 로그를 CloudWatch에 보관하세요.** `--set EnableActivityLogCloudWatch=true`를 추가합니다. **Settings →
  Activity log**의 스위치로도 켤 수 있지만, 앱이 다시 시작되면 배포할 때의 값으로 돌아갑니다.
- **부하에 맞게 태스크 크기를 정하세요.**
  [태스크 사이징](../../../deploy/REFERENCE.ko.md#태스크-사이징--containercpu--containermemory)을 참고하세요.

태스크가 교체돼도 작업한 내용은 유지됩니다. 다만 실행 중이던 Full Load는 중단됩니다. 이때는 **Retry
unfinished tables**를 선택하세요. 끝나지 않은 테이블을 각각 처음부터 다시
적재합니다([§6.3](06-limitations.md#63-배포-한계-aws-호스팅-형태)).

## 1.4 단일 EC2 호스트에서 실행 (소스에서)

소스의 VPC에 있는 EC2 호스트 한 대에 도구를 소스 코드로 설치해 실행합니다. 컨테이너를 쓸 수 없는 계정을 위한
방법입니다. ECS Fargate에서처럼 Session Manager를 통해 엽니다.

내 컴퓨터에는
[Session Manager 플러그인](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-install-plugin.html)이
필요합니다. 호스트의 서브넷에서는 인터넷으로 나갈 수 있어야 합니다.

**EC2 호스트에 도구를 배포하려면**

1. 저장소를 clone한 디렉터리에서 다음 명령을 실행합니다. v0.1.623 이상이어야 합니다.

   ```bash
   uv run dsql-migration-toolkit deploy --target ec2 --dsql "<클러스터 ARN>" --source "<RDS 식별자>"
   ```

2. 변경 내용을 확인하고 승인합니다. 호스트가 앱을 설치하는 몇 분 동안 명령이 기다립니다.

3. 소스가 아직 접속을 받지 않는다고 명령이 알려 주면,
   [소스가 호스트의 서브넷에서 오는 접속을 받게 합니다](../../../deploy/DEPLOYMENT.ko.md#소스가-앱의-접속을-받게-하기).

4. `uv run dsql-migration-toolkit open`을 실행하고 [§1.5](#15-소스와-타깃-연결)로 갑니다. 앱을 쓰는 동안 이 명령을
   계속 켜 둡니다.

호스트를 업데이트하거나 삭제하는 방법은
[배포 가이드](../../../deploy/DEPLOYMENT.ko.md#단일-ec2-호스트에서-실행-소스에서)에 있습니다.

## 1.5 소스와 타깃 연결

도구를 열면 **Connect** 화면이 나타납니다. 두 데이터베이스의 정보를 입력하고 각각 연결을 테스트합니다.

**연결하려면**

1. **Source engine**에서 **MySQL** 또는 **PostgreSQL**을 선택합니다. `--source`로 AWS에 배포한 도구에는 그 소스의
   엔진, 호스트, 포트가 미리 채워져 있습니다.
2. **Source (RDS / Aurora)** 아래의 필드를 채웁니다. [소스 필드](#소스-필드)를 참고하세요.
3. 선택 사항: **AWS profile (optional)** 아래에서 Aurora DSQL, Secrets Manager, Amazon Bedrock에 쓸 AWS
   자격증명을 고릅니다. 이 섹션은 도구가 AWS 프로파일을 찾았을 때만 나타납니다. 나중에 다른 프로파일을 고르면,
   화면에 테스트하지 않은 것으로 표시되는 연결을 다시 테스트합니다.
4. **Test source connection**을 선택합니다. 테스트가 실패하면 메시지가 무엇을 확인할지 알려줍니다. 드라이버의
   원문은 **Details**에 있습니다.
5. **Target (Aurora DSQL)** 아래의 필드를 채웁니다. [타깃 필드](#타깃-필드)를 참고하세요.
6. **Test target connection**을 선택합니다.
7. 두 테스트가 모두 성공하면 **Next: Evaluation**을
   선택합니다([2장](02-evaluation-and-schema-conversion.md)). 도구를 재시작한 뒤에는 이 버튼이 작업하던
   단계로 돌아갑니다.

Full load + CDC를 쓸 계획이라면 Full Load를 시작하기 전에 소스도
준비하세요([§1.6](#16-cdc를-위한-소스-준비)).

### 소스 필드

| 필드 | 입력할 내용 |
|---|---|
| **Host** | 데이터베이스의 엔드포인트. CDC를 쓰려면 writer의 엔드포인트를 입력합니다. |
| **Port** | 기본값은 MySQL이 `3306`, PostgreSQL이 `5432`입니다. |
| **Require TLS** | **켜면** TLS로만 연결합니다. **끄면**(기본값) 소스가 TLS를 지원할 때 TLS를 쓰고, 아니면 암호화 없이 연결합니다. 서버 인증서는 검증하지 않습니다. CDC에는 다음 Start CDC부터 적용됩니다. |
| **Database** | **MySQL:** 비워 두면 모든 데이터베이스를 평가합니다. 하나만 지정할 수도 있습니다. **PostgreSQL:** 마이그레이션할 데이터베이스 하나. 스키마 이름이 아닙니다. 비워 두면 그 사용자의 기본 데이터베이스를 씁니다. |
| **Authentication** | **Username & password** 또는 **AWS Secrets Manager**. 소스 시크릿을 지정해 배포한 도구에는 후자가 미리 선택되어 있습니다. 소스에는 IAM 인증을 지원하지 않습니다. |

**AWS Secrets Manager**를 선택했다면 `username`과 `password`가 들어 있는 시크릿의 ARN이나 이름을 입력하세요.
호스트와 포트는 시크릿에서 가져오지 않습니다. 호스트는 도구가 쓰는 AWS 계정에 있는 RDS나 Aurora의 DB 인스턴스 또는
클러스터의 엔드포인트이거나, 터널을 쓴다면 `localhost`여야 합니다. 도구는 시크릿의 비밀번호를 다른 곳으로 보내지
않습니다. 다른 AWS 계정에 있는 소스나 RDS Proxy를 거치는 소스처럼 그 밖의 소스에는 사용자 이름과 비밀번호를
직접 입력하세요. AWS에 배포한 도구는 스택의 `SourceSecretArn` 파라미터에 지정한 시크릿만 읽을 수 있습니다.
이 값은 배포할 때 `--set SourceSecretArn=<시크릿 ARN>`으로 지정합니다.

이 화면으로 돌아오면 **Password** 필드가 비어 있습니다. 도구는 비밀번호를 브라우저로 다시 보내지 않습니다.
호스트, 포트, 사용자 이름이 같으면 비워 두어도 앞서 입력한 비밀번호를 씁니다.

### 타깃 필드

| 필드 | 입력할 내용 |
|---|---|
| **Cluster endpoint** | Aurora DSQL 클러스터의 엔드포인트. AWS에 배포한 도구는 배포할 때 지정한 클러스터에만 연결할 수 있습니다. |
| **AWS region** | 엔드포인트를 보고 자동으로 채워집니다. |
| **Database** | 항상 `postgres`이며, 바꿀 수 없습니다. |
| **Username** | 기본값은 `admin`입니다. 비밀번호는 없습니다. |

도구는 연결하기 전에 클러스터의 인증서와 호스트 이름을 검증합니다. 네트워크의 프록시가 TLS 트래픽을
검사하면 연결 테스트가 인증서 오류로 실패합니다. 이때는 프록시의 CA 인증서가 든 파일을
[`SSL_CERT_FILE`](../../../deploy/REFERENCE.ko.md#환경-변수)로 지정하고 도구를 다시 시작하세요.

### 자격증명을 다루는 방식

입력한 자격증명은 현재 세션에서만 쓰이고, 메모리에만 보관됩니다. 도구는 이를 디스크, 로그, 리포트, 작업 상태에
절대 기록하지 않습니다. 도구를 다시 시작하면 다시 입력하세요.

## 1.6 CDC를 위한 소스 준비

CDC를 쓰는 마이그레이션에만 필요합니다. **Full Load를 시작하기 전에** 끝내세요. 도구는 CDC를 시작하기 전에 이
설정을 대부분 점검하고, 빠진 항목을 하나씩 알려 줍니다.

RDS와 Aurora에서 서버 변수는 사용자 지정 **파라미터 그룹**에서 바꿉니다. 기본 파라미터 그룹은 편집할 수 없기
때문입니다. binlog 보존 기간은 저장 프로시저로 설정합니다.

- [MySQL 소스](#mysql-소스)
- [PostgreSQL 소스](#postgresql-소스)

### MySQL 소스

**MySQL 소스를 준비하려면**

1. 바이너리 로깅을 켭니다.
   - **RDS for MySQL:** 자동 백업을 켜고, 백업 보존 기간을 0보다 크게 설정합니다.
   - **Aurora MySQL:** 2단계를 마치면 켜집니다.

2. 다음 파라미터를 설정합니다. Aurora MySQL에서는 DB *클러스터* 파라미터 그룹을 씁니다.

   | 파라미터 | 값 | 참고 |
   |---|---|---|
   | `binlog_format` | `ROW` | Aurora MySQL의 기본값은 `OFF`입니다. |
   | `binlog_row_image` | `FULL` | 기본값입니다. 누가 바꾸지 않았는지 확인하세요. |
   | `binlog_row_value_options` | 비워 둠 | MySQL 8.0 이상에 해당합니다. `PARTIAL_JSON`이면 JSON의 바뀐 부분만 기록되는데, CDC는 이런 부분 업데이트를 적용할 수 없습니다. |

3. 변경한 내용을 적용합니다.
   - **다른 파라미터 그룹을 연결했다면:** 소스를 재부팅합니다. Aurora MySQL에서는 writer를 재부팅합니다.
   - **Aurora MySQL에서 `binlog_format`을 바꿨다면:** writer를 재부팅합니다.
   - **`binlog_row_value_options`를 비웠다면:** 재부팅하거나, 애플리케이션 커넥션 풀의 연결을 모두 새로 맺습니다.
     이미 열려 있던 연결은 계속 JSON 부분 업데이트를 기록하고, CDC는 그 변경을 오류 없이 빠뜨립니다.

4. 바이너리 로그를 7일 동안 보존합니다.

   ```sql
   CALL mysql.rds_set_configuration('binlog retention hours', 168);
   ```

   [binlog 보존 기간 정하기](#binlog-보존-기간-정하기)를 참고하세요.

5. 마이그레이션 전용 사용자를 만듭니다. 관리자 계정은 쓰지 마세요.

   ```sql
   CREATE USER 'migrator'@'%' IDENTIFIED BY '<password>';
   GRANT SELECT, REPLICATION CLIENT, REPLICATION SLAVE, RELOAD, LOCK TABLES
     ON *.* TO 'migrator'@'%';
   ```

   MySQL 8.0.19 이상이고 애플리케이션이 XA 트랜잭션을 쓴다면 `XA_RECOVER_ADMIN`도 부여하세요.

6. 권장: GTID를 쓸지 지금 정합니다. [GTID 사용 여부 정하기](#gtid-사용-여부-정하기)를 참고하세요.

1단계와 2단계의 설정이 하나라도 잘못되었거나, 사용자에게 `SELECT`, `REPLICATION CLIENT`,
`REPLICATION SLAVE` 중 하나라도 없으면 CDC를 시작할 수 없습니다.

#### binlog 보존 기간 정하기

CDC는 Full Load가 기록한 위치에서 시작합니다. 이 위치를 **워터마크**라고 합니다. CDC를 시작할 때 그 위치의
바이너리 로그가 남아 있어야 합니다. 보존 기간을 설정하지 않으면 Aurora MySQL은 보통 하루 안에 로그를 지우고,
RDS for MySQL은 로그를 보존하지 않습니다.

- **충분한 기간을 고르세요.** Full Load, CDC 인프라 배포, CDC가 따라잡는 데 걸리는 시간을 모두 포함해야
  합니다. 인프라 배포는 보통 2–5분이지만 20분으로 잡으세요.
- **최댓값**은 RDS for MySQL이 168시간(7일), Aurora MySQL이 2160시간(90일)입니다.
- **도구는 경고만 합니다.** 보존 기간이 설정되지 않았거나 24시간보다 짧을 때 경고합니다. Full Load가 얼마나
  걸릴지는 도구가 알 수 없습니다.
- **소스의 스토리지를 지켜보세요.** cut over가 끝나면 보존 기간을 다시 줄이세요.

#### GTID 사용 여부 정하기

`gtid_mode`는 Full Load 전에 설정하고 cut over까지 바꾸지 마세요. 나중에 켜면, 켜기 전에 기록한 시작
지점에서는 CDC를 시작할 수 없습니다. 켜기 전에 마지막으로 실행한 CDC 인프라에서도
마찬가지입니다([§6.2](06-limitations.md#mysql-gtid_mode)).

- **`gtid_mode=ON`(권장):** 바이너리 로그 파일이 다른 복제본으로 페일오버해도 CDC가 이어집니다.
  `enforce_gtid_consistency=ON`도 함께 설정하세요.
- **그 밖의 값:** CDC는 동작합니다. 다만 Full load + CDC에서는 `FLUSH BINARY LOGS`를 한 번 실행하기 위해
  `RELOAD` 권한이 필요합니다([§3.5](03-full-load.md#35-워터마크--full-load와-cdc를-잇는-시작-지점)).
- **enhanced binlog를 쓰는 Aurora MySQL:** Full load + CDC에는 `gtid_mode=ON`이 필요합니다. 그렇게 할 수 없다면
  enhanced binlog를 끄세요. 어느 쪽이든 writer를 재부팅해야 합니다.

### PostgreSQL 소스

**PostgreSQL 소스를 준비하려면**

1. 사용자 지정 파라미터 그룹에서 `rds.logical_replication`을 `1`로 설정합니다. Aurora PostgreSQL에서는 DB
   *클러스터* 파라미터 그룹을 씁니다.

2. 소스를 재부팅합니다. Aurora PostgreSQL에서는 writer를 재부팅합니다. 그러면 `SHOW wal_level;`이 `logical`을
   반환합니다.

3. 마이그레이션 전용 사용자를 만듭니다. 관리자 계정은 쓰지 마세요. 다음 권한이 필요합니다.
   - 복제 슬롯을 만들 권한: `GRANT rds_replication TO migrator;`
   - 마이그레이션하는 모든 테이블에 대한 `SELECT`.
   - 데이터베이스에 대한 `CREATE`와 마이그레이션하는 테이블의 소유권. PostgreSQL에서 publication을 만들려면
     둘 다 필요합니다. 테이블을 소유한 역할의 멤버여도 됩니다.

   소스의 `scram_iterations`가 100,000보다 크면, 값을 낮춘 다음에 사용자의 암호를 설정합니다. 그러지 않으면
   CDC가 로그인하지 못합니다. PostgreSQL의 기본값은 4,096입니다.

4. 마이그레이션하는 모든 테이블에 쓸 수 있는 `REPLICA IDENTITY`가 있는지 확인합니다.
   [REPLICA IDENTITY 확인하기](#replica-identity-확인하기)를 참고하세요.

5. **Connect** 화면에서 writer의 엔드포인트를 씁니다. 스탠바이는 CDC에 쓸 수 없습니다.

이 중 하나라도 빠지면 CDC를 쓰는 마이그레이션을 진행할 수 없습니다. 소스에는 빈 복제 슬롯과 빈 WAL
sender도 하나씩 필요합니다. 빈 것이 없으면 도구가 경고하고, `max_replication_slots`나 `max_wal_senders`가
0이면 진행을 막습니다. 두 파라미터 모두 바꾸면 재부팅해야 합니다.

#### REPLICA IDENTITY 확인하기

PostgreSQL이 `UPDATE`나 `DELETE`를 복제하려면 `REPLICA IDENTITY`가 필요합니다. 일반적인 기본 키가 있는
테이블은 기본 설정으로 충분합니다. 파티션된 테이블은 모든 파티션에 필요합니다. 쓸 수 있는 설정은 다음과
같습니다.

| 설정 | 쓸 수 있는 경우 |
|---|---|
| `DEFAULT` | 테이블에 `DEFERRABLE`이 아닌 유효한 기본 키가 있을 때. |
| `USING INDEX` | 지정한 고유 인덱스가 유효할 때. |
| `FULL` | 모든 테이블. 단, PostgreSQL 18에서 생성 컬럼이 있는 테이블은 예외입니다. |

설정을 바꾸려면 `ALTER TABLE <table> REPLICA IDENTITY FULL;`을 실행하세요. 쓸 수 있는 설정이 없는 테이블이
있으면 Full Load는 소스에서 아무것도 바꾸기 전에 멈춥니다. 그대로 진행하면 그 테이블의 모든 `UPDATE`와
`DELETE`가 소스에서 실패하기 때문입니다.

#### 복제 슬롯 지켜보기

PostgreSQL에는 따로 설정할 보존 기간이 없습니다. Full load + CDC에서는 도구가 Full Load를 시작할 때 복제
슬롯을 만들고, 이 슬롯이 CDC에 필요한 WAL을 보존합니다. `max_slot_wal_keep_size`가 `-1`이 아니면 보존하는
WAL의 양이 제한되며, 도구가 이를 경고합니다.

> [!WARNING]
> 아무도 읽지 않는 슬롯은 WAL을 계속 쌓아 소스의 디스크를 가득 채울 수 있습니다. Full Load부터 cut
> over까지 소스의 남은 스토리지를 모니터링하세요.

CDC 인프라를 배포하지 않았어도 Full Load가 슬롯을 만듭니다. CDC를 계속하지 않는다면 슬롯을 삭제하세요.

- **처음부터 다시 시작할 때:** **Start over**를 선택하세요. 대화 상자에서 슬롯과 publication을 삭제할 수
  있습니다.
- **세션을 유지하고 Full load only로 진행할 때:** Data Migration 페이지에 표시되는 문을 소스에서
  실행하세요.

도구에 `wal_status='lost'`가 표시되면 PostgreSQL이 슬롯을 무효화한 것이며, Start CDC가 차단됩니다. Full load +
CDC에서는 다음과 같이 복구하세요.

1. 스택의 커넥터를 전에 시작한 적이 있다면 **Delete CDC infrastructure**를 선택한 뒤 다시 배포합니다.
2. **Drop & reload**로 Full Load를 다시 실행합니다.

다른 경우는 [§4.3](04-cdc-and-dsql-constraints.md#43-무손실-full-load--cdc-핸드오프)을 참고하세요.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [0. 시작하기 전에](00-before-you-begin.md) | [2. Evaluation과 Schema Conversion](02-evaluation-and-schema-conversion.md) |
