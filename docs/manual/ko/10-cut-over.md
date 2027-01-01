# 10. Cut over

[사용자 매뉴얼](README.md) › 10. Cut over

_언어: [English](../en/10-cut-over.md) | **한국어** | [日本語](../ja/10-cut-over.md)_

Cut over는 애플리케이션이 소스 사용을 멈추고 Aurora DSQL을 쓰기 시작하는 순간입니다. 도구는 **Cut over**
화면에서 순서를 보여 주지만, 애플리케이션은 직접 전환해야 합니다.

며칠 전에 [§10.1](#101-cut-over-당일-전에-준비할-것)을 보고 준비하세요. 당일에는 다음 중 하나를 따라 하세요.

- **Full load only**를 썼다면 [§10.2](#102-full-load-only-실행-후-cut-over)
- CDC가 실행 중이라면 [§10.3](#103-cdc를-쓰는-cut-over)

두 순서에 공통으로 들어 있는 Aurora DSQL 준비 단계는
[§10.4](#104-애플리케이션을-전환하기-전에-aurora-dsql-준비하기)에서 자세히 설명합니다.

**이 페이지의 내용**

- [10.1 Cut over 당일 전에 준비할 것](#101-cut-over-당일-전에-준비할-것)
- [10.2 Full load only 실행 후 cut over](#102-full-load-only-실행-후-cut-over)
- [10.3 CDC를 쓰는 cut over](#103-cdc를-쓰는-cut-over)
- [10.4 애플리케이션을 전환하기 전에 Aurora DSQL 준비하기](#104-애플리케이션을-전환하기-전에-aurora-dsql-준비하기)
- [10.5 롤백](#105-롤백)

## 10.1 Cut over 당일 전에 준비할 것

애플리케이션을 전환하는 날이 되기 전에 다음 준비를 마치세요.

- **어떤 상황이면 롤백할지**, 그리고 누가 결정할지 정합니다. [§10.5](#105-롤백)를 보세요.
- Aurora DSQL 클러스터의 **특정 시점 복구를 켭니다.** 기본적으로 꺼져 있습니다.
- **새 데이터를 가지고 Aurora나 RDS로 돌아갈 수 있게 하려면** 며칠 전에 dsql-fallback-replicator를
  준비합니다. [Aurora DSQL에 쓴 데이터를 가지고 돌아가기](#aurora-dsql에-쓴-데이터를-가지고-돌아가기)를 보세요.
- 애플리케이션에 필요한 **트리거, 함수, 프로시저를 다시 작성**하고 테스트합니다.
- **애플리케이션을 Aurora DSQL에서 테스트합니다.** IAM 토큰 로그인과, 트랜잭션이 `40001`로 실패했을 때의
  재시도를 확인하세요.

### Cut over 화면에 순서가 나오는 조건

**Cut over** 화면의 순서는 Validation 결과가 일치해야 나옵니다. 일치하지 않더라도, 누락된 행이 모두 적재가
보고한 행이고 그 차이를 받아들이기로 했다면 나옵니다. Validation 뒤에 테이블을 다시 적재하거나 다시 만들면, 그
테이블을 **Re-check**할 때까지 순서가 나오지 않습니다. CDC 마이그레이션이라면 다음 확인도 모두 통과해야 합니다.

- [Dead letter](05-validation.md#55-cdc-dead-letter와-cut-over)
- [재키잉된 PostgreSQL 테이블](05-validation.md#56-재키잉된-postgresql-테이블과-cut-over)
- [소스 스키마 변경](05-validation.md#57-소스-스키마-변경과-cut-over)

## 10.2 Full load only 실행 후 cut over

첫 단계부터 애플리케이션이 Aurora DSQL에서 실행될 때까지 쓰기가 멈춥니다.

**Full Load 후에 cut over하려면**

1. **소스의 쓰기를 멈춥니다.** 애플리케이션을 점검 모드나 읽기 전용 모드로 둡니다.
2. **적재한 뒤에 소스가 바뀌었다면 다시 적재합니다.** **Re-run Full Load**를 선택하고 **Drop & reload**를
   고릅니다. 기본값인 *Append*는 빠진 행만 추가하고, update와 delete는 반영하지 않습니다. 다시 적재하면
   테이블의 외래 키와 트리거도 삭제되므로 4단계에서 둘 다 다시 만드세요. 대화 상자가 삭제될 트리거를
   `CREATE TRIGGER` 문과 함께 보여 줍니다.
3. **검증합니다.** **Row count + checksum**을 사용하고, 일치할 때만 계속합니다.
4. **Aurora DSQL을 준비합니다.** **Cut over** 화면에 나온 항목을 모두
   처리합니다([§10.4](#104-애플리케이션을-전환하기-전에-aurora-dsql-준비하기)).
5. **dsql-fallback-replicator를 쓴다면** 지금 클론을 만듭니다([§10.5](#aurora-dsql에-쓴-데이터를-가지고-돌아가기)).
6. **애플리케이션을 Aurora DSQL 엔드포인트에 연결합니다.** 가장 중요한 읽기와 쓰기를 테스트합니다.
7. **점검 모드를 끝냅니다.** 이제 애플리케이션이 Aurora DSQL에서 실행됩니다. 소스는 읽기 전용으로 둡니다.
8. **I've cut over to DSQL**을 선택합니다.

## 10.3 CDC를 쓰는 cut over

애플리케이션이 소스에 계속 쓰는 동안 CDC가 Aurora DSQL을 최신 상태로 유지합니다. 쓰기는 2단계부터
애플리케이션이 Aurora DSQL에서 실행될 때까지만 멈춥니다.

**CDC를 쓰면서 cut over하려면**

1. **CDC가 따라잡을 때까지 기다립니다.** Data Migration 단계에서 **Stream lag**가 몇 초 이내가 될 때까지
   기다립니다. 새 쓰기가 없는 테이블에는 대신 `no change applied`가 표시됩니다. **Cut over** 화면 맨 위의 **CDC
   status** 상자에도 두 커넥터의 상태, 지연, 마지막으로 적용된 변경이 나옵니다.
2. **소스의 쓰기를 멈춥니다.** 애플리케이션을 점검 모드나 읽기 전용 모드로 둡니다.
3. **최종 드레인을 기다립니다.** 소스의 마지막 쓰기 후 최소 5분을 기다립니다. 고유 인덱스와 관련된 변경은 CDC가
   그만큼 오래 붙잡고 있을 수 있습니다. 그다음 Stream lag에는 `caught up`이나 `no change applied`가
   표시됩니다. CDC는 변경을 적용하는 동안에만 지연을 보고하기 때문입니다.
   1. Data Migration 단계에서 **Refresh source/target counts**를 선택합니다.
   2. 뒤처진 테이블이 없는지 확인합니다. 있으면 기다렸다가 다시 새로 고칩니다.
   3. **Pipeline health**에 두 커넥터가 모두 실행 중으로 나오고, 싱크가 멈췄다는 표시가 없는지 확인합니다. 멈췄거나
      멈춘 적이 있다고 나오면 [§4.6](04-cdc-and-dsql-constraints.md#파이프라인-헬스와-change-flow)을 보세요.
4. **Row count + checksum**으로 **다시 검증합니다.** 일치할 때만 계속합니다. 행 수가 같아도 반영되지 않은
   update는 드러나지 않습니다. 체크섬은 쓰기가 멈춘 동안 양쪽의 모든 행을 읽으므로, 매우 큰 테이블이 있으면 그
   시간을 점검 시간에 포함하세요.
5. **Aurora DSQL을 준비합니다.** *I have frozen source writes, both CDC connectors are running, and CDC has
   drained* 확인란이 있으면 먼저 선택하세요. 도구가 대신 확인해 주지 않으므로 실제로 그런지 직접
   확인해야 합니다. 그런 다음 **Cut over** 화면에 나온 항목을 모두
   처리합니다([§10.4](#104-애플리케이션을-전환하기-전에-aurora-dsql-준비하기)).
6. **dsql-fallback-replicator를 쓴다면** **Stop CDC**를 선택한 다음 클론을
   만듭니다([§10.5](#aurora-dsql에-쓴-데이터를-가지고-돌아가기)).
7. **애플리케이션을 Aurora DSQL 엔드포인트에 연결합니다.** 가장 중요한 읽기와 쓰기를 테스트합니다.
8. **점검 모드를 끝냅니다.** 이제 애플리케이션이 Aurora DSQL에서 실행됩니다. 소스는 읽기 전용으로 둡니다.
9. **I've cut over to DSQL**을 선택합니다.
10. **CDC 인프라는 맨 마지막에 삭제합니다.** 문제가 없다고 확신할 때 하세요. 사이드바 맨 아래의 **Start over**를
    선택한 다음 **Delete all CDC infrastructure**를 선택합니다. 복제가 끝나고 MSK, MSK Connect, NAT
    게이트웨이의 비용도 더 이상 들지 않습니다. 새 마이그레이션에서 CDC를 배포하려 할 때도 먼저 삭제해야 합니다.
    다른 Aurora DSQL 클러스터의 CDC 스택은 따로 표시되며, 선택하지 않으면 그대로 둡니다.

## 10.4 애플리케이션을 전환하기 전에 Aurora DSQL 준비하기

**Cut over** 화면에는 내 마이그레이션에 해당하는 항목만 나옵니다. 마지막 적재나 최종 드레인이 끝난 뒤,
애플리케이션을 Aurora DSQL에 연결하기 전에 처리하세요.

### 고유 인덱스 확인하기

**Cut over** 화면을 열면 도구가 Aurora DSQL에서 마이그레이션한 테이블의 고유 인덱스를 읽습니다. 모두 유효하면
한 줄만 나오고 할 일은 없습니다. 그렇지 않으면 *Before you repoint: unique indexes*에 인덱스 이름이 나옵니다.

| 표시 | 의미 | 할 일 |
|---|---|---|
| *Still building* | 빌드가 끝날 때까지 테이블에 중복 값이 들어갈 수 있습니다. | 인덱스가 유효해질 때까지 기다립니다. 화면이 1분마다 다시 확인합니다. |
| *Not valid* | 빌드가 실패했습니다. 대개 적재된 행에 중복 값이 있기 때문입니다. 새 중복 값은 거부하지만, 쿼리가 이 인덱스를 쓰지 않고 해당 컬럼의 `INSERT … ON CONFLICT`는 실패합니다. | 중복된 행을 없앱니다. 그런 다음 화면에 나온 문을 실행해 인덱스를 삭제하고 다시 만듭니다. |
| *Not on Aurora DSQL* | 테이블에 중복 값이 들어갈 수 있습니다. | 화면에 나온 문을 실행합니다. 일부러 삭제했거나 다른 이름으로 만들었다면 그대로 둡니다. |

그런 다음 **Check again**을 선택하세요. 이 항목은 경고일 뿐이며, **I've cut over to DSQL**을 막지 않습니다.

### 외래 키 적용하기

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

### 시퀀스 옮기기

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

### 제외한 컬럼의 DEFAULT 복원하기

컬럼을 제외했다면, 그 컬럼이 NULL로 적재되도록 도구가 DEFAULT를 제거했을 수 있습니다. **Restore DEFAULTs**를
선택하고, 화면에 따로 나온 컬럼은 어떻게 할지 결정하세요. DEFAULT가 없으면 애플리케이션이 그 컬럼을 빼고 넣은 새
행에는 NULL이 저장됩니다([§13.9](13-excluding-tables-and-columns.md#제거된-default-복원)).

### 트리거와 루틴 만들기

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

### 세션 시간대 설정하기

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

## 10.5 롤백

Aurora DSQL을 계속 쓰기로 확정할 때까지 소스를 **읽기 전용으로 두고 삭제하지 마세요.** 롤백 방법은
애플리케이션이 Aurora DSQL에 썼는지에 따라 다릅니다.

| 롤백하는 시점 | 할 일 |
|---|---|
| 애플리케이션이 Aurora DSQL에 쓰기 전 | 애플리케이션을 다시 소스에 연결합니다. 잃는 데이터가 없습니다. |
| Aurora DSQL에 쓴 뒤 | 새 행은 Aurora DSQL에만 있습니다. 이 도구는 소스에서 Aurora DSQL로만 복제하기 때문입니다. 그 행을 직접 옮기거나, cut over 전에 준비해 둔 복제 도구를 사용하세요. |

**Aurora DSQL 자체도 보호하세요.** 애플리케이션을 전환하기 전에 특정 시점 복구(point-in-time recovery)를
켜거나, AWS Backup으로 클러스터를 백업하세요. 특정 시점 복구는 기본적으로 꺼져 있으며, 켠 시점 이후로만 복원할 수
있습니다. 복원하면 새 엔드포인트를 가진 새 클러스터가 만들어집니다. Aurora DSQL에서 일어난 잘못된
변경은 이 방법으로 되돌릴 수 있지만, 소스로 돌아가는 것은 아닙니다.

### Aurora DSQL에 쓴 데이터를 가지고 돌아가기

별도의 오픈 소스 프로젝트인
[dsql-fallback-replicator](https://github.com/awslabs/dsql-fallback-replicator)는 반대 방향으로 복제합니다. Cut
over 후에 Aurora DSQL에서 일어난 변경을, 원래 Aurora 또는 RDS 데이터베이스의 클론에 복사합니다. 롤백하면
애플리케이션이 이 클론으로 옮겨 가고, Aurora DSQL에 쓴 데이터도 그대로 유지됩니다. 원래 데이터베이스는 바뀌지
않습니다.

> [!IMPORTANT]
> dsql-fallback-replicator는 AWS 서비스가 아니며 AWS Support의 지원 대상도 아닙니다. 롤백 예행연습까지 포함해
> 자신의 환경에서 먼저 테스트하세요.

**이 마이그레이션과 함께 쓰려면**

1. **Cut over 며칠 전에** 설치하고, Aurora DSQL 변경 스트림을 만듭니다. 스트림은 활성화된 뒤에 커밋된
   변경만 캡처합니다.
2. Cut over 당일에 소스의 쓰기를 멈춥니다. CDC 마이그레이션이라면 최종 드레인도 기다립니다.
3. 검증하고 Aurora DSQL을 준비합니다([§10.4](#104-애플리케이션을-전환하기-전에-aurora-dsql-준비하기)).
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

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [9. Query Converter와 AI DBA](09-query-validation.md) | [11. 고객 FAQ](11-customer-faq.md) |
