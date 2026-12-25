# 10. 결론

[사용자 매뉴얼](README.md) › 10. 결론

_언어: [English](../en/10-conclusion.md) | **한국어** | [日本語](../ja/10-conclusion.md)_

이 장에서는 마이그레이션 유형을 고르고, 전체 과정을 한눈에 봅니다. 애플리케이션을 Aurora DSQL로 전환하는 날에
따라 할 순서도 여기에 있습니다.

**이 페이지의 내용**

- [10.1 어떤 경로가 필요한가?](#101-어떤-경로가-필요한가)
- [10.2 권장하는 전체 흐름](#102-권장하는-전체-흐름)
- [10.3 Cut over: 애플리케이션을 DSQL로 전환](#103-cut-over-애플리케이션을-dsql로-전환)
- [10.4 도구가 따르는 원칙 (그래서 판정을 신뢰할 수 있음)](#104-도구가-따르는-원칙-그래서-판정을-신뢰할-수-있음)
- [10.5 다음 단계](#105-다음-단계)

## 10.1 어떤 경로가 필요한가?

적재와 검증이 끝날 때까지 애플리케이션이 쓰기를 멈출 수 있다면 **Full load only**를 쓰세요. 더 단순하고
비용도 적게 듭니다. 쓰기를 잠깐만 멈출 수 있을 때만 CDC를 쓰세요. 다음 표에서 마이그레이션 유형을 비교합니다.

| 마이그레이션 유형 | 이럴 때 사용 | 쓰기를 멈추는 시간 | 추가 인프라 |
|---|---|---|---|
| **Full load only** | 점검 시간을 확보할 수 있을 때 | 적재와 검증 전체 | 없음 |
| **Full load + CDC** | 데이터베이스가 크거나, 애플리케이션을 잠깐만 멈출 수 있을 때 | 마지막 변경 반영, 최종 확인, 전환 | Amazon MSK와 MSK Connect. 삭제할 때까지 비용이 듭니다. |
| **CDC only** | 타깃에 이미 데이터가 적재되어 있고, CDC를 시작하거나 재개해야 할 때 | Full load + CDC와 같음 | Full load + CDC와 같음 |

**적재하기 전에 정하세요.** CDC가 필요할 수도 있다면 처음부터 **Full load + CDC**를 선택하세요. Full load
only로 실행한 뒤에도 CDC를 시작할 수 있지만, 다음과 같은 대가가 있습니다.

- **PostgreSQL:** 새 CDC 스택에서는 CDC가 선택한 모든 테이블을 처음부터 다시 복사합니다.
- **MySQL:** CDC는 Full Load가 기록한 지점에서 시작합니다. `gtid_mode`가 `ON`이 아니면 이 지점이 정확하지
  않습니다. CDC 스택이 이미 스트리밍한 적이 있다면 스택을 삭제하고 다시 배포해야 합니다.

순서는 [Full load only 실행 후에 CDC 시작하기](04-cdc-and-dsql-constraints.md#full-load-only-실행-후에-cdc-시작하기)를
보세요.

## 10.2 권장하는 전체 흐름

1. **Connect.** 소스와 Aurora DSQL 클러스터를 입력합니다([§1.5](01-setup.md#15-소스와-타깃-연결)).
2. **Evaluation.** 무엇이든 적재하기 전에 리포트를
   읽습니다([§2.1](02-evaluation-and-schema-conversion.md#21-evaluation--호환성-평가)).
   - 모든 **Unsupported** 항목(예: 기본 키가 없는 테이블)을 해결합니다.
   - 모든 **Review needed** 항목(예: 트리거, 공간 컬럼, 큰 LOB/JSON 컬럼)을 어떻게 할지 결정합니다.
   - MySQL에서 CDC를 쓴다면 cascade가 있는 외래 키를 찾아보세요. CDC는 cascade가 바꾼 행을 알 수 없으므로,
     Aurora DSQL에 고아 행이 남을 수 있습니다.
3. **Schema Conversion.** 변환된 정의를 검토하고
   적용합니다([§2.2](02-evaluation-and-schema-conversion.md#22-schema-conversion--dsql-ddl-생성적용)).
4. **Data Migration.**
   1. 마이그레이션 유형을 고르고 사전 점검을 실행합니다.
   2. CDC를 쓴다면 이때 CDC 인프라를 배포합니다. 보통 5분쯤 걸리지만 20분까지 잡아 두세요. 그동안 Full Load를
      함께 실행할 수 있습니다.
   3. **Full Load**를 실행한 다음, 격리(quarantine)된 행의 목록을 읽습니다. Aurora DSQL이 거부한
      행입니다([3장](03-full-load.md)).
   4. CDC를 쓴다면 **Start CDC**를 선택하고, 타깃이 소스를 따라잡을 때까지
      기다립니다([4장](04-cdc-and-dsql-constraints.md)).
5. **Validation.** **Row count + checksum**으로 양쪽을 비교합니다. 판정이 일치로 나오거나, 적재가 이미 보고한
   행만 빠져 있을 때까지 차이를 하나씩 조사합니다([5장](05-validation.md)).
6. **Cut over.** 다음 절의 순서를 따릅니다.

## 10.3 Cut over: 애플리케이션을 DSQL로 전환

Cut over는 애플리케이션이 소스 사용을 멈추고 Aurora DSQL을 쓰기 시작하는 순간입니다. 도구는 **Cut over**
화면에서 순서를 보여 주지만, 애플리케이션은 직접 전환해야 합니다.

이 순서는 Validation 결과가 일치해야 나옵니다. 일치하지 않더라도, 차이가 모두 적재가 보고한 행이고 그 차이를
받아들이기로 했다면 나옵니다. CDC 마이그레이션이라면 [dead letter](05-validation.md#55-cdc-dead-letter와-cut-over),
[재키잉된 PostgreSQL 테이블](05-validation.md#56-재키잉된-postgresql-테이블과-cut-over),
[소스 스키마 변경](05-validation.md#57-소스-스키마-변경과-cut-over) 확인도 모두 통과해야 합니다.

이 절은 다음과 같이 구성되어 있습니다.

- [Cut over 당일 전에 준비할 것](#cut-over-당일-전에-준비할-것)
- [Full load only (짧은 점검 시간)](#full-load-only-짧은-점검-시간)
- [Full load + CDC (거의 무중단)](#full-load--cdc-거의-무중단)
- [애플리케이션을 전환하기 전에 Aurora DSQL 준비하기](#애플리케이션을-전환하기-전에-aurora-dsql-준비하기): 두
  순서에 공통으로 들어 있는 단계의 자세한 내용
- [롤백에 대비해 소스 보존하기](#롤백에-대비해-소스-보존하기)

### Cut over 당일 전에 준비할 것

- **어떤 상황이면 롤백할지**, 그리고 누가 결정할지 정합니다. [롤백에 대비해 소스 보존하기](#롤백에-대비해-소스-보존하기)를 보세요.
- Aurora DSQL 클러스터의 **특정 시점 복구를 켭니다.** 기본적으로 꺼져 있습니다.
- **새 데이터를 가지고 Aurora나 RDS로 돌아갈 수 있게 하려면** 며칠 전에 dsql-fallback-replicator를
  준비합니다. [Aurora DSQL에 쓴 데이터를 가지고 돌아가기](#aurora-dsql에-쓴-데이터를-가지고-돌아가기)를 보세요.
- 애플리케이션에 필요한 **트리거, 함수, 프로시저를 다시 작성**하고 테스트합니다.
- **애플리케이션을 Aurora DSQL에서 테스트합니다.** IAM 토큰 로그인과, 트랜잭션이 `40001`로 실패했을 때의
  재시도를 확인하세요.

### Full load only (짧은 점검 시간)

**Full Load 후에 cut over하려면**

1. **소스의 쓰기를 멈춥니다.** 애플리케이션을 점검 모드나 읽기 전용 모드로 둡니다.
2. **적재한 뒤에 소스가 바뀌었다면 다시 적재합니다.** **Re-run Full Load**를 선택하고 **Drop & reload**를
   고릅니다. 기본값인 *Append*는 빠진 행만 추가하고, update와 delete는 반영하지 않습니다. 다시 적재하면
   테이블의 외래 키와 트리거도 삭제되므로 4단계에서 둘 다 다시 만드세요. 대화 상자가 삭제될 트리거를
   `CREATE TRIGGER` 문과 함께 보여 줍니다.
3. **검증합니다.** **Row count + checksum**을 사용하고, 일치할 때만 계속합니다.
4. **Aurora DSQL을 준비합니다.** **Cut over** 화면에 나온 항목을 모두
   처리합니다([자세한 내용](#애플리케이션을-전환하기-전에-aurora-dsql-준비하기)).
5. **애플리케이션을 Aurora DSQL 엔드포인트에 연결합니다.** 가장 중요한 읽기와 쓰기를 테스트합니다.
6. **점검 모드를 끝냅니다.** 이제 애플리케이션이 Aurora DSQL에서 실행됩니다. 소스는 읽기 전용으로 둡니다.
7. **I've cut over to DSQL**을 선택합니다.

### Full load + CDC (거의 무중단)

**CDC를 쓰면서 cut over하려면**

1. **CDC가 따라잡을 때까지 기다립니다.** Data Migration 단계에서 지연(lag)이 0이거나 0에 가까워질 때까지
   기다립니다.
2. **소스의 쓰기를 멈춥니다.** 애플리케이션을 점검 모드나 읽기 전용 모드로 둡니다.
3. **최종 드레인을 기다립니다.** Stream lag에 `caught up`이 다시 나오고, 소스의 마지막 쓰기 후 최소 5분이 지날
   때까지 기다립니다. 고유 인덱스와 관련된 변경은 CDC가 그만큼 오래 붙잡고 있을 수 있고, 지연에 나타나기까지
   1~2분이 걸릴 수 있습니다.
4. **다시 검증합니다.** 일치할 때만 계속합니다. Dead letter가 있는 테이블은 도구가 자동으로 체크섬으로
   비교합니다.
5. **Aurora DSQL을 준비합니다.** **Cut over** 화면에 나온 항목을 모두
   처리합니다([자세한 내용](#애플리케이션을-전환하기-전에-aurora-dsql-준비하기)). *I have frozen source writes,
   both CDC connectors are RUNNING, and CDC has drained to zero lag* 확인란이 있으면 먼저 선택하세요. 도구가
   대신 확인해 주지 않으므로 실제로 그런지 직접 확인해야 합니다.
6. **애플리케이션을 Aurora DSQL 엔드포인트에 연결합니다.** 가장 중요한 읽기와 쓰기를 테스트합니다.
   dsql-fallback-replicator를 쓴다면 이 단계 전에 **Stop CDC**를 선택하고 클론을 만드세요.
7. **I've cut over to DSQL**을 선택합니다.
8. **CDC 인프라는 맨 마지막에 삭제합니다.** 문제가 없다고 확신할 때 하세요. 오른쪽 위의 **Start over**를
   선택한 다음 **Delete all CDC infrastructure**를 선택합니다. 복제가 끝나고 MSK, MSK Connect, NAT
   게이트웨이의 비용도 더 이상 들지 않습니다. 새 마이그레이션에서 CDC를 배포하려 할 때도 먼저 삭제해야 합니다.

### 애플리케이션을 전환하기 전에 Aurora DSQL 준비하기

**Cut over** 화면에는 내 마이그레이션에 해당하는 항목만 나옵니다. 마지막 적재나 최종 드레인이 끝난 뒤,
애플리케이션을 Aurora DSQL에 연결하기 전에 처리하세요.

#### 외래 키 적용하기

**Apply foreign keys**를 선택합니다. 몇 초면 끝나고, 다시 실행해도 됩니다. 이때부터 각 키는 자신을 위반하는 새 쓰기를
거부합니다. 그다음 Aurora DSQL이 이미 적재된 행을 백그라운드에서 검사합니다. 이 검사가 실패하면 키를 위반하는
행 수와 그 행을 나열하는 쿼리가 화면에 나옵니다. 행을 고친 다음 **Validate again**을
선택하세요([§2.2](02-evaluation-and-schema-conversion.md#외래-키)).

CDC 마이그레이션이라면 다음 사항도 알아 두세요.

- **Start CDC를 실행할 때마다 키를 다시 적용하세요.** CDC를 실행하는 동안에는 키가 없어야 하므로, 이전에
  적용한 키는 더 이상 유효하지 않습니다. **Remove foreign keys**를 실행한 뒤에도 마찬가지입니다.
- **I've cut over to DSQL은 키가 모두 적용될 때까지 기다립니다.** 키 없이 계속하려면 **Cut over without
  enforced foreign keys**를 선택하세요.
- **MySQL 소스의 일부 키는 적재된 행의 검사가 끝날 때까지도 기다립니다.** CDC가 이런 키에 고아 행을 남길 수
  있기 때문입니다. `ON DELETE`나 `ON UPDATE` 동작이 있는 키, 그리고 대소문자 무시 collation이나 PAD SPACE
  collation을 쓰는 텍스트 컬럼의 키가 여기에 해당합니다. 이 검사 없이 계속하려면 **Cut over without this
  check**를 선택하세요.

#### 시퀀스 옮기기

이 작업을 건너뛰면 애플리케이션의 첫 insert가 키 중복(`23505`)으로 실패할 수 있습니다.

- **Identity 키:** **Sync identity sequences**를 선택합니다. 각 시퀀스가 마이그레이션한 행의 값 뒤로
  옮겨집니다. 옮기지 못한 테이블의 이름이 빨간색 알림에 나오면 다시 실행하세요. CDC 마이그레이션에서는 마지막
  검증도 이 작업을 합니다.
- **어떤 컬럼도 소유하지 않는 PostgreSQL 시퀀스:** 직접 옮겨야 합니다. 화면에 하나씩 나오며, Evaluation이
  `PG_STANDALONE_SEQUENCE`로 보고한 시퀀스입니다.

  1. Aurora DSQL에 아직 만들지 않았다면 시퀀스를 만듭니다. SQL 문은 Evaluation에 나와 있습니다.
  2. 소스에서 첫 번째 SQL 문을 실행합니다.

     ```sql
     SELECT last_value, is_called FROM <sequence>;
     ```

  3. 첫 번째 SQL 문에서 얻은 두 값을 넣어, Aurora DSQL에서 두 번째 SQL 문을 실행합니다.

     ```sql
     SELECT setval('<sequence>', <last_value>, <is_called>);
     ```

#### 제외한 컬럼의 DEFAULT 복원하기

컬럼을 제외했다면, 그 컬럼이 NULL로 적재되도록 도구가 DEFAULT를 제거했을 수 있습니다. **Restore DEFAULTs**를
선택하고, 화면에 따로 나온 컬럼은 어떻게 할지 결정하세요. DEFAULT가 없으면 애플리케이션이 그 컬럼을 빼고 넣은 새
행에는 NULL이 저장됩니다([§13.9](13-excluding-tables-and-columns.md#제거된-default-복원)).

#### 트리거와 루틴 만들기

도구는 트리거, 함수, 프로시저를 마이그레이션하지 않습니다. Evaluation이 찾은 것이 화면에 하나씩 권고와 함께
나옵니다.

1. 함수와 프로시저는 그것을 호출하는 것보다 먼저 만듭니다.
2. 트리거는 데이터 적재가 끝난 뒤에만 만듭니다. CDC 마이그레이션이라면 cut over 시점에, 최종 드레인 후에
   만듭니다. CDC가 쓰는 동안 트리거가 있으면, 복사된 행에 이미 들어 있는 일을 한 번 더
   합니다([§4.4](04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)).
3. 비활성화된 상태로 만들어 둔 트리거와, 적재나 CDC를 위해 비활성화한 트리거를 활성화합니다.

   ```sql
   ALTER TABLE <table> ENABLE TRIGGER <trigger>;
   ```

4. **Check Aurora DSQL**을 선택합니다. 카탈로그를 읽기만 합니다. 어떤 트리거와 루틴이 있는지, 어떤 트리거가
   비활성화되어 있는지를 보여 줍니다. 비활성화된 트리거를 활성화하는 SQL 문도 함께 나옵니다.

이 검사는 이름을 비교합니다. 트리거에 다른 이름을 붙였다면 *not found under this name*으로 나오고, 새 이름은 그
아래에 나옵니다. 소스에서 비활성화되었거나 replica 전용인 PostgreSQL 트리거는 비활성화된 채로 두거나 만들지
않아도 됩니다.

#### 세션 시간대 설정하기

Aurora DSQL 세션은 다른 시간대를 설정하지 않는 한 UTC를 씁니다. 화면에 이 항목이 나오고 애플리케이션이 세션
시간대에 의존한다면, 새로 연결할 때마다 화면의 SQL 문을 실행하세요. 전환하기 전에 테스트하세요. 예를 들면 다음과
같습니다.

```sql
SET TIME ZONE 'Asia/Seoul';
```

Evaluation이 소스의 시간대를 알아내지 못했다면 애플리케이션 세션이 쓰는 시간대를 사용하세요. 이때는 변환된
기본값 중 현재 시각을 쓰는 것도 바꿔야 할 수 있습니다. 기본값이 `(now() AT TIME ZONE 'UTC')`라면 Aurora DSQL에서
내 시간대로 바꾸세요. 이미 적재된 행은 바뀌지 않습니다.

```sql
ALTER TABLE <table> ALTER COLUMN <column> SET DEFAULT (now() AT TIME ZONE 'Asia/Seoul');
```

### 롤백에 대비해 소스 보존하기

Aurora DSQL을 계속 쓰기로 확정할 때까지 소스를 **읽기 전용으로 두고 삭제하지 마세요.** 롤백 방법은
애플리케이션이 Aurora DSQL에 썼는지에 따라 다릅니다.

| 롤백하는 시점 | 할 일 |
|---|---|
| 애플리케이션이 Aurora DSQL에 쓰기 전 | 애플리케이션을 다시 소스에 연결합니다. 잃는 데이터가 없습니다. |
| Aurora DSQL에 쓴 뒤 | 새 행은 Aurora DSQL에만 있습니다. 이 도구는 소스에서 Aurora DSQL로만 복제하기 때문입니다. 그 행을 직접 옮기거나, cut over 전에 준비해 둔 복제 도구를 사용하세요. |

**Aurora DSQL 자체도 보호하세요.** 애플리케이션을 전환하기 전에 특정 시점 복구(point-in-time recovery)를
켜거나, AWS Backup으로 클러스터를 백업하세요. 특정 시점 복구는 기본적으로 꺼져 있으며, 켠 시점 이후로만 복원할 수
있습니다. 복원하면 새 엔드포인트를 가진 새 클러스터가 만들어집니다. Aurora DSQL에서 잘못된 변경은 이 방법으로
되돌릴 수 있지만, 소스로 돌아가는 것은 아닙니다.

#### Aurora DSQL에 쓴 데이터를 가지고 돌아가기

별도의 오픈 소스 프로젝트인
[dsql-fallback-replicator](https://github.com/awslabs/dsql-fallback-replicator)는 반대 방향으로 복제합니다. Cut
over 후에 Aurora DSQL에서 일어난 변경을, 원래 Aurora 또는 RDS 데이터베이스의 클론에 복사합니다. 롤백하면
애플리케이션이 이 클론으로 옮겨 가고, Aurora DSQL에 쓴 데이터도 그대로 유지됩니다. 원래 데이터베이스는 바뀌지
않습니다.

> [!IMPORTANT]
> dsql-fallback-replicator는 AWS 서비스가 아니며 AWS Support의 지원 대상도 아닙니다. 롤백 예행연습까지 포함해
> 자신의 환경에서 먼저 테스트하세요.

**이 마이그레이션과 함께 쓰려면**

1. **Cut over 며칠 전에** 설치하고, Aurora DSQL 변경 스트림을 만듭니다. 스트림이 활성화된 뒤에 커밋한 변경만
   캡처합니다.
2. Cut over 당일에 소스의 쓰기를 멈춥니다. CDC 마이그레이션이라면 최종 드레인도 기다립니다.
3. 앞 절의 설명대로 검증하고 Aurora DSQL을 준비합니다.
4. CDC 마이그레이션이라면 **Stop CDC**를 선택하고, 다시 시작하지 않습니다.
5. 복제 도구의 스크립트로 클론을 만듭니다.
6. 애플리케이션을 Aurora DSQL에 연결하고 복제 도구를 시작합니다. 둘 중 어느 것을 먼저 해도 됩니다.
7. 복제 도구의 상태가 `READY`가 될 때까지 기다립니다. 이때부터 롤백할 수 있습니다.

> [!WARNING]
> 복제 도구를 시작하기 전에 이 도구의 CDC를 멈추세요. 둘이 함께 실행되면 서로의 변경을 되돌리며, 이를 알려 주는
> 경고도 없습니다.

EC2 호스트, Amazon Kinesis 데이터 스트림, 클론이 필요하고, 비용은 모두 자신의 계정에 청구됩니다. 스키마 변경은
복제하지 않습니다. 지원하는 버전은 [FAQ Q28](11-customer-faq.md#f-cut-over-롤백--운영)을, 자세한 순서는 복제 도구의
[시작 가이드](https://github.com/awslabs/dsql-fallback-replicator/blob/main/docs/getting-started.md)를 보세요.

## 10.4 도구가 따르는 원칙 (그래서 판정을 신뢰할 수 있음)

- **소스는 읽기 전용.** 도구는 소스의 데이터를 절대 바꾸지 않습니다. CDC를 쓰면 소스에서 다음 작업을
  추가로 실행합니다([§1.1](01-setup.md#11-사전-요구사항)).
  - MySQL에서는 소스가 `gtid_mode=ON`이 아닐 때 Full load + CDC가 `FLUSH BINARY LOGS`를 한 번 실행합니다.
  - PostgreSQL에서는 CDC가 복제 슬롯과 publication을 만들고, CDC 인프라를 삭제할 때 함께 삭제합니다. 테이블을
    그 publication에 추가하거나, CDC 키가 바뀐 테이블에 `REPLICA IDENTITY FULL`을 설정할 수도 있습니다.
- **실패를 숨기지 않습니다.** Aurora DSQL이 담을 수 없는 값은 몰래 바꾸지 않고 보고합니다. 끝나지 않은 적재를
  성공으로 표시하지 않습니다.
- **다시 실행할 수 있습니다.** 적재 배치를 반복하거나 CDC를 재생해도 중복이 생기지 않습니다. **Retry
  unfinished tables**는 남은 것만 적재합니다. 처음부터 새로 복사하려면 **Drop & reload**를 쓰세요. *Append*는
  빠진 행만 추가합니다.
- **일치 판정에는 근거가 있습니다.** Validation은 비교한 행 수, 체크섬, 키가 모두 뒷받침할 때만 일치로
  보고합니다.
- **비밀번호는 메모리에만 있습니다.** 디스크, 로그, 리포트, 작업 상태에 절대 기록하지 않습니다. 유일한 예외는
  CDC입니다. 직접 입력한 소스 비밀번호는 AWS Secrets Manager에
  저장합니다([FAQ Q29](11-customer-faq.md#f-cut-over-롤백--운영)).
- **AI는 조언만 합니다.** AI의 제안은 직접 검토해야 하며, AI는 마이그레이션 데이터를 옮기는 과정에 전혀
  관여하지 않습니다.

## 10.5 다음 단계

- **자주 묻는 질문:** [11장 — 고객 FAQ](11-customer-faq.md)
- **마이그레이션 시작하기:** [1장 — 설정](01-setup.md)
- **AWS에 배포하기:** [배포 가이드](../../../deploy/DEPLOYMENT.ko.md)
- **아키텍처와 AWS 서비스:** [최상위 README](../../../README.ko.md)
- **CDC 변경을 Aurora DSQL에 쓰는 커넥터:** [`connectors/dsql-sink/`](../../../connectors/dsql-sink)

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [9. Query Converter와 AI DBA](09-query-validation.md) | [11. 고객 FAQ](11-customer-faq.md) |
