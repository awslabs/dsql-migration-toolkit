# 5. Validation 동작 방식

[사용자 매뉴얼](README.md) › 5. Validation 동작 방식

_언어: [English](../en/05-validation.md) | **한국어** | [日本語](../ja/05-validation.md)_

> **제외한 컬럼**은 값을 비교하지 않고 NULL인지 확인합니다. [13.9 Validation과 Cut over](13-excluding-tables-and-columns.md#139-validation과-cut-over)를 보세요.

Validation은 마이그레이션한 모든 테이블에 대해 Aurora DSQL과 소스를 비교하고, cut over해도 되는지 알려
줍니다. Full Load가 끝난 뒤에 실행하세요. CDC를 쓴다면 스트림이 소스를 따라잡은 뒤에 실행하고, cut over 직전에
마지막 확인으로 한 번 더 실행하세요.

**이 페이지의 내용**

- [Validation 실행하기](#validation-실행하기)
- [판정 읽기](#판정-읽기)
- [5.1 비교 대상](#51-비교-대상)
- [5.2 라이브 소스 드리프트](#52-라이브-소스-드리프트)
- [5.3 고아 행 검사](#53-고아-행-검사)
- [5.4 불일치 조사와 복구](#54-불일치-조사와-복구)
- [5.5 CDC dead letter와 cut over](#55-cdc-dead-letter와-cut-over)
- [5.6 재키잉된 PostgreSQL 테이블과 cut over](#56-재키잉된-postgresql-테이블과-cut-over)
- [5.7 소스 스키마 변경과 cut over](#57-소스-스키마-변경과-cut-over)

## Validation 실행하기

### 시작하기 전에

- **Data Migration** 단계를 마치세요.
- **Connect** 화면에서 소스와 타깃 연결을 테스트하세요. 앱을 재시작했다면 다시 테스트하세요.
- 마지막 확인이라면 먼저 소스에 대한 쓰기를 멈추세요. CDC를 쓴다면 그다음 스트림이 드레인될 때까지
  기다리세요. 소스의 마지막 쓰기 후 최소 5분을 기다리고, 뒤처진 테이블이 없는지와 싱크가 멈추지 않았는지
  확인합니다([§10.3](10-cut-over.md#103-cdc를-쓰는-cut-over)).

### 실행하고 결과 읽기

**Validation을 실행하려면**

1. **Validation** 단계를 엽니다.
2. **Objects to validate**에서 모든 테이블을 선택된 상태로 둡니다. 테이블을 빼려면 그 테이블을 누릅니다.
   테이블이 20개를 넘으면 먼저 **Show the N tables**를 펼칩니다.
3. **Comparison mode**에서 **Row count**(기본값) 또는 **Row count + checksum**을 선택합니다. Cut over
   전의 확인에는 **Row count + checksum**을 선택하세요. 값이 바뀐 것은 체크섬으로만 알 수 있습니다.
4. **Reconcile every record**(모든 레코드 대조)는 켜진 상태(기본값)로 둡니다. 필요하면 **Check for orphan
   records**([§5.3](#53-고아-행-검사))와 **Fast sweep**([§5.1](#51-비교-대상))을 켭니다. 이 두 옵션은
   기본적으로 꺼져 있습니다.
5. **Start validation**을 선택합니다. 비교는 백그라운드에서 실행되며, 어느 쪽 데이터베이스의 행도 바꾸지
   않습니다.
6. 페이지 맨 위의 판정을 먼저 읽고, 이어서 **Tables needing attention**을 읽습니다. 리포트는 비교가 끝나면
   바로 나옵니다. **Cut over**는 identity 시퀀스까지 갱신된 뒤에 열립니다.
7. 테이블을 고쳤다면 그 옆의 **Re-check**를 선택합니다. 도구가 그 테이블만 다시 비교하고 리포트를
   갱신합니다.
8. **Export report**에서 **JSON** 또는 **Text**를 선택해, 결과를 cut over 결정의 근거로 보관합니다.
   리포트에는 기본 키 값이 들어 있지만 다른 행 값은 들어 있지 않습니다.

**Cancel validation**을 선택하면 리포트를 만들지 않고 실행을 멈춥니다. 이미 실행 중인 SQL 문은 끝까지
실행되므로, [매우 큰 테이블](#매우-큰-테이블)에서는 멈추는 데 시간이 걸릴 수 있습니다.

> [!NOTE]
> 비교가 끝나면 도구가 Aurora DSQL의 identity 시퀀스를 마이그레이션한 행의 값 뒤로 옮깁니다. **Stop
> updating**을 선택하면 이 작업만 멈추고 리포트는 남습니다. *Identity sequence sync failed — do not cut
> over yet*라는 알림이나 갱신이 끝나지 않았다는 알림이 나오면 Validation을 다시 실행하세요. 그대로 두면
> 애플리케이션의 첫 insert에서 키 중복 오류가 날 수 있습니다. 다시 실행해도 실패하면, 알림에 나온
> 시퀀스마다 `ALTER TABLE … ALTER COLUMN … RESTART WITH`를 실행해 값을 옮기세요.

**명령줄에서 확인하기(선택).** 읽기 전용 스크립트가 두 개 있습니다. 다른 점이 있으면 0이 아닌 종료 코드를
반환합니다([`scripts/README.ko.md`](../../../scripts/README.ko.md)). 이 스크립트들은 값을 비교하지 않으므로,
cut over 여부는 Validation 단계의 결과로 결정하세요.

- `scripts/compare_rows.py`는 행 수를 비교합니다. `--watch N`을 주면 CDC가 따라잡는 동안 N초마다 다시
  확인합니다.
- `scripts/cdc_consistency_check.py`는 누락되거나 남는 기본 키를 모두 보여 줍니다. 기본 키가 단일 컬럼
  정수인 테이블에 쓸 수 있습니다.

## 판정 읽기

페이지 맨 위에 나오는 판정은 다음과 같습니다. 페이지 헤더와 사이드바에는 *Match*나 *3 tables differ*처럼 짧게
표시됩니다.

| 판정 | 의미 | 할 일 |
|---|---|---|
| **Ready for cut-over** | 실행한 검사에서 모든 테이블이 일치합니다. | 판정에 함께 나온 설명을 읽고 **Cut over**로 넘어갑니다. |
| **Row counts match - run Row count + checksum before you cut over** | 행 수만 비교했으므로, 값이 바뀐 것은 드러나지 않습니다. | **Row count + checksum**으로 다시 실행합니다. 판정에 **Fast sweep**이 나오면 그것도 끕니다. |
| **Matched in the last session** 또는 **Row counts matched in the last session** | 비교한 뒤에 앱이 재시작되었습니다. | 계속 진행해도 됩니다. 확실히 하려면 Validation을 다시 실행합니다. |
| **Row counts match, but records are unverified** | 단일 컬럼 정수 키를 가진 테이블이 없어서 레코드를 하나도 대조하지 못했습니다. | **Row count + checksum**으로 다시 실행합니다. 그때까지 Cut over는 열리지 않습니다. |
| **Tables match — cut over waits until the identity sequences are updated** | 비교는 끝났고 시퀀스를 갱신하는 중입니다. | 기다립니다. |
| **Tables match — update the identity sequences before you cut over** 또는 **… are not updated yet** | 시퀀스 갱신을 멈췄거나, 실패했거나, 실행하지 않았습니다. | Validation을 다시 실행하거나, **Cut over**에서 **Sync identity sequences**를 선택합니다. |
| **Tables match — cut over waits until the result covers every migrated table** | 나중에 선택한 테이블의 결과가 없습니다. | 그 테이블을 적재하고 Validation을 다시 실행하거나, **Objects to validate**에서 끕니다. |
| **Tables match — cut over waits …** 또는 **is held …** 뒤에 CDC 변경, REPLICA IDENTITY, 소스 스키마가 나옴 | 테이블은 일치하지만 CDC가 변경을 놓쳤을 수 있습니다. | **Re-check N table(s) with CHECKSUM**이 보이면 선택합니다. [§5.5](#55-cdc-dead-letter와-cut-over), [§5.6](#56-재키잉된-postgresql-테이블과-cut-over), [§5.7](#57-소스-스키마-변경과-cut-over) 중 해당하는 절을 보세요. |
| **Tables may have changed after they were validated — cut over waits** 또는 **A Full Load is running — cut over waits until it finishes** | 비교한 뒤에 테이블을 다시 적재했거나 Schema Conversion에서 **Replace**를 실행했습니다. | 적재가 실행 중이면 끝날 때까지 기다립니다. 적재가 덜 끝난 테이블이나 **Replace**로 다시 만들어진 테이블은 먼저 적재합니다(**Retry unfinished tables** 또는 **Reload specific tables**). 그런 다음 해당 테이블을 **Re-check**합니다. 마지막 Full Load의 기록이 없어졌다는 메시지라면 Full Load를 새로 실행한 뒤 Validation을 다시 실행합니다. |
| **The missing rows are explained — accept the gap or fix the source and reload** | 누락된 행이 모두 적재할 때 저장하지 못한 행입니다. 그 테이블의 나머지 행은 값이 같은지 확인되지 않았습니다. | [누락된 행](#누락된-행)을 보세요. |
| **Not ready for cut-over** | 통과하지 못한 테이블이 있거나 고아 행이 발견되었습니다. | [§5.4](#54-불일치-조사와-복구)를 보세요. |
| **Not ready for cut-over - N tables could not be compared** | 차이는 없었지만 비교가 끝까지 되지 않았습니다. | 각 테이블에 나온 원인을 고친 뒤 **Re-check**를 선택합니다. |

**Per-table results**에서 **Match**가 아닌 테이블에는 다음 결과 중 하나가 나옵니다.

| 결과 | 의미 | 할 일 |
|---|---|---|
| **Differs** | 행 수, 체크섬, 기본 키 중 하나가 다르거나, 제외한 컬럼에 값이 있습니다. | [§5.4](#54-불일치-조사와-복구)를 보세요. 제외한 컬럼이라면 [§13.9](13-excluding-tables-and-columns.md#139-validation과-cut-over)를 보세요. |
| **Missing rows explained** | 누락된 행이 모두 적재할 때 저장하지 못한 행입니다. | [누락된 행](#누락된-행)을 보세요. |
| **Orphan check could not run** | 데이터는 일치하지만 고아 행 검사가 실패했습니다. | [§5.3](#53-고아-행-검사)을 보세요. |
| **Could not be compared** | 테이블을 비교하지 못했습니다. 다른 테이블에는 영향이 없습니다. | 메시지에 나온 원인을 고치고 **Re-check**를 선택합니다. |

**Cut over** 단계는 모든 테이블이 통과하고, 고아 행이 발견되지 않고, 비교한 뒤에 바뀐 테이블이 없고,
5.5~5.7의 CDC 확인도 모두 통과해야 런북을 보여 줍니다. 예외가 두 가지 있으며, 둘 다 그 단계에서 사용자가 결정해야 합니다. 하나는 설명된 차이를
수락하는 것이고, 다른 하나는 [확인 없이 계속하기](#확인-없이-계속하기)로 CDC 확인을 건너뛰는 것입니다.

새 Full Load를 시작하면 마지막 결과가 지워지므로, 적재가 끝난 뒤 Validation을 다시 실행하세요. 재시도하거나
일부 테이블만 다시 적재하면 결과가 유지되고, 그 테이블만 **Re-check**하면 됩니다.

Full load + CDC에서는 Full Load가 끝나고 CDC를 시작하기 전에 선택을 해제한 테이블을 검증하지 않습니다. 마지막
리포트가 그 변경보다 오래되었다면 Validation을 다시 실행하세요.

## 5.1 비교 대상

Validation은 실행할 때 양쪽의 행을 셉니다. 추정치가 아니라 정확한 행 수입니다.

| 검사 | 찾아내는 것 | 찾아내지 못하는 것 | 비용 |
|---|---|---|---|
| **Row count** | 행 수의 차이. | 바뀐 값. 누락된 행과 남는 행의 수가 같아서 상쇄된 경우. | 가장 낮음 |
| **Checksum** | 비교하는 컬럼의 모든 차이. | 비교에서 빠지는 컬럼의 차이. | 모든 행을 읽음 |
| **Reconcile every record** | 타깃에 없거나 타깃에만 있는 기본 키. | 다른 컬럼의 바뀐 값. | 모든 키를 읽음 |

Validation은 행을 비교할 뿐 인덱스는 비교하지 않습니다. 따라서 결과가 일치하더라도 고유 인덱스가 모두 있다는
뜻은 아닙니다. 고유 인덱스는 **Cut over** 화면이
확인합니다([§10.4](10-cut-over.md#고유-인덱스-확인하기)).

### 체크섬에서 빠지는 컬럼

두 엔진에서 똑같은 텍스트로 표현할 수 없는 타입이 있습니다. 리포트는 이런 컬럼을 **Some columns were not
value-compared**에 보여 줍니다.

| 소스 | 빠지는 타입 |
|---|---|
| MySQL | `FLOAT`, `DOUBLE`, `JSON` |
| MySQL, 타깃 타입을 바꾼 경우 | `json`, `jsonb`, `interval`, 부동소수점 타입으로 바꾼 텍스트, `ENUM`, `SET` 컬럼. 부동소수점 타입으로 바꾼 숫자 컬럼. 정수 타입이나 `boolean`으로 바꾸지 않은 `FLOAT`, `DOUBLE` 컬럼. `jsonb`, `text`, `varchar`, `char`로 바꾸지 않은 `JSON` 컬럼 |
| PostgreSQL | `json` (`jsonb`와 부동소수점 타입은 비교합니다) |
| PostgreSQL, 타깃 타입을 바꾼 경우 | `json`으로 바꾼 컬럼. 부동소수점 타입으로 바꾼 `money` 컬럼. `numeric`, `boolean`, 부동소수점 타입으로 바꾼 `bit(n)` 컬럼(n이 2 이상). 숫자 타입으로 바꾼 `bit varying(n)` 컬럼 |

`uuid`를 `bytea`로 바꾼 경우처럼 공통된 텍스트 형태가 없는 다른 변경도 리포트에 나옵니다.

이런 컬럼의 값이 다르더라도 어떤 검사로도 찾아낼 수 없습니다. 값이 중요하다면 다른 방법으로 비교하세요.

### 타입을 바꾼 컬럼

체크섬은 새 타입이 저장하는 값을 비교합니다. 예를 들어 텍스트 `007`은 숫자 `7`과 일치합니다. 텍스트는
Aurora DSQL과 같은 방식으로 읽습니다. `date` 컬럼에 들어가는 `Jan 2, 2024`와 `01/02/2024`는 모두 2024년 1월
2일입니다.

다음은 차이로 표시됩니다.

- **새 타입에서 값이 줄어든 경우.** 예를 들어 숫자의 소수 자릿수가 줄거나, `date` 컬럼에서 시각이
  없어집니다.
- **`jsonb`로 바꾼 MySQL `JSON` 컬럼에 `-0.0`이나, `1e15`, `1e-20`처럼 MySQL이 지수로 출력하는 숫자가 있는
  경우.** `jsonb`는 이런 숫자를 다른 형태로 출력합니다. 저장된 값은 맞을 수 있습니다.

**MySQL이 일부 행의 텍스트를 돌려주지 않았다는 메시지가 리포트에 나오면** 그 테이블은 비교되지 않은
것입니다. 소스의 `max_allowed_packet`을 64 MB 정도로 늘린 뒤 **Re-check**를 선택하세요. MySQL 5.7의 기본값은
4 MB입니다.

### 대조하지 않는 테이블

**대조는 단일 컬럼 정수 PK에 적용됩니다**(정수 타입 위의 PostgreSQL 도메인도 포함). MySQL의
`TINYINT(1)` 키는 Aurora DSQL에서 boolean이 되지만 역시 대조합니다. 타입을 `text`, `varchar`, `char`로
바꾼 정수 키는 대조하지 않습니다. `uuid`로 바꾼 단일 컬럼 MySQL `BINARY(16)` 키도 대조합니다.

복합 키나 정수가 아닌 키를 가진 테이블은 **Missing**과 **Extra**에 *n/a*가 나옵니다. 이런 테이블도 행 수는
비교하며, 체크섬 모드를 선택했다면 체크섬도 비교합니다.

### 행 수만 비교하는 테이블

**Fast sweep**을 켜면 대규모 실행이 빨라집니다. 대신 행 수가 일치하는 테이블은 체크섬과 대조를
건너뛰며, 리포트에 그 사실이 나옵니다. 이 테이블들도 빠짐없이 검사하려면 **Deep-check N count-only table(s)**
버튼을 선택하세요.

CDC가 변경을 놓쳤을 수 있는 테이블은 어떤 모드를 선택하든 항상 CHECKSUM으로 비교합니다. 실행하기 전에
옵션에서 어떤 테이블인지 볼 수 있습니다.

### 매우 큰 테이블

Validation은 보통 테이블을 작은 페이지로 나누어 읽습니다. 다음 경우는 다릅니다.

- **MySQL 소스에서 긴 SQL 문 하나로 읽는 경우.** 키에 내림차순 부분이나 접두사 부분이
  있거나 페이지를 신뢰할 수 없으면 체크섬을 SQL 문 하나로 읽습니다. 이 SQL 문이 실행되는 동안에는 진행 상황이
  나오지 않습니다. 매우 큰 테이블에서는 15분 무진행 한도(15분 동안 진행이 없으면 중단)에 걸려
  실행이 중단될 수 있습니다.
- **타입을 바꾼 MySQL 텍스트 컬럼.** 이런 컬럼이 있는 테이블의 체크섬은 두 배 넘게 걸릴 수 있습니다. 대부분의
  텍스트가 `Jan 2, 2024` 같은 형태일 때가 그 예입니다.
- **PostgreSQL 소스에서 페이지를 신뢰할 수 없는 경우.** 결과는 **Could not be compared**이며, 일치로
  처리하지 않습니다.
- **Aurora DSQL에 기본 키가 없는 테이블.** 도구는 이런 테이블을 마이그레이션하지 않습니다. 그래도 검증하면,
  행이 매우 많을 때 행 수를 세는 시간이 Aurora DSQL의 5분 트랜잭션 한도를 넘어 **Could not be compared**가 될 수
  있습니다.

## 5.2 라이브 소스 드리프트

**Source changes since the comparison**은 Full Load의 시작 지점인 *워터마크* 이후 소스가 바뀌었는지 알려
줍니다. 리포트는 그 시각을 **As-of (consistency point)** 로 보여 줍니다.

| 결과 | 할 일 |
|---|---|
| **No source changes since the snapshot** | 없습니다. |
| **Source has advanced since the snapshot — expected with CDC** | Cut over 전에 소스 쓰기를 멈추고, CDC가 드레인된 뒤 Validation을 다시 실행합니다. |
| **Source has advanced since the snapshot — not replicated now** | CDC를 쓰는 마이그레이션인데 CDC가 실행되고 있지 않습니다. CDC를 시작하거나 고친 뒤 따라잡을 때까지 기다리고, Validation을 다시 실행합니다. |
| **Source has advanced since the snapshot** | 도구가 아직 CDC 상태를 읽지 못했습니다. Data Migration 단계를 열었다가 돌아옵니다. |
| **Source has advanced since the snapshot — not replicated** | 소스 쓰기를 멈추고 **Row count + checksum**으로 Validation을 다시 실행합니다. 차이가 나는 테이블이 있으면 **Drop & reload**로 Full Load를 다시 실행합니다. |
| **Could not tell whether the source changed** | 소스 쓰기를 멈추고 Validation을 다시 실행합니다. |
| **Compared against the live source (no snapshot)** | 비교할 시작 지점이 없었습니다. CDC only에서는 정상입니다. 소스 쓰기를 멈추고 Validation을 다시 실행합니다. |

- **MySQL 소스:** 도구가 소스의 현재 GTID를 시작 지점의 GTID와 비교합니다. GTID가 없으면 binlog 위치를
  비교합니다.
- **PostgreSQL 소스:** 결과는 항상 **Could not tell whether the source changed**입니다.

## 5.3 고아 행 검사

*고아 행*은 외래 키에 맞는 부모 행이 없는 자식 행입니다. 다음 경우에 **Check for orphan records**를 켜세요.

- **외래 키를 유지하는 경우.** 고아 행이 있으면, 추가한 외래 키를 Aurora DSQL이 검증할 때
  실패합니다([외래 키](02-evaluation-and-schema-conversion.md#외래-키)). 이 검사가 **조기 경고** 역할을
  하므로, 쓰기를 멈추기 전에 리허설에서 실행하세요.
- **외래 키를 제거한 경우.** 데이터가 여전히 외래 키 관계를 지키는지 알 수 있습니다.

이 검사는 외래 키에 맞는 부모가 없는 행을 셉니다. 외래 키에 NULL이 있는 행은 세지 않습니다. 단, `MATCH FULL`
키에서는 모든 컬럼이 NULL인 행만 세지 않습니다. 결과는 **Orphan records**에 나옵니다.

| 결과 | 영향 | 할 일 |
|---|---|---|
| 고아 행이 발견됨 | Cut over할 수 없습니다. **Cut-over readiness**의 **No orphan rows** 행이 실패로 나옵니다. | 소스에서 행을 고칩니다. [고아 행 고치기](#고아-행-고치기)를 보세요. |
| **N foreign key(s) not checked** | 판정에는 영향이 없습니다. 부모 테이블이 Aurora DSQL에 없습니다. | 부모 테이블을 마이그레이션합니다. Aurora DSQL에 외래 키가 필요 없다면 Schema Conversion에서 **Preserve foreign keys**를 끕니다. 이 설정은 모든 외래 키에 적용됩니다. |
| **The orphan check could not run** | 테이블이 일치로 처리되지 않습니다. 행 수와 체크섬은 그대로 볼 수 있습니다. | **Orphan records**에 나온 원인을 고치고 **Re-check**를 선택합니다. 또는 **Check for orphan records**를 끄고 다시 실행합니다. |

예를 들어 외래 키 컬럼의 타입이 부모 키와 더 이상 맞지 않으면 검사가 실패할 수 있습니다. 데이터가 일치했다면
그 테이블의 결과는 **Orphan check could not run**이 되고, **Cut-over readiness**의 **Orphan check ran** 행이
실패로 나옵니다. 이때는 다시 적재해도 소용이 없습니다. **How to recover**에도 채워 넣을 것이 없다고 나옵니다.

### 고아 행 고치기

다시 적재하면 같은 고아 행이 그대로 복사됩니다. 따라서 소스에서 고쳐야 합니다.

**고아 행을 고치려면**

1. CDC가 실행 중이면 따라잡을 때까지 기다린 뒤 **Re-run validation**을 선택합니다. 자식 행이 부모 행보다
   먼저 도착할 수 있기 때문입니다. 고아 행이 그대로 남아 있을 때만 다음 단계로 넘어갑니다.
2. 소스에서 자식 행을 바로잡거나 부모 행을 추가합니다.
3. 그 변경을 Aurora DSQL에 반영합니다. CDC를 쓴다면 CDC가 반영합니다. Full load only라면 Full Load 단계에서
   **Reload specific tables**를 선택하고 바꾼 테이블을 고릅니다. 행을 바꾸거나 삭제했다면 **Drop & reload**를
   선택합니다.
4. **Re-run validation**을 선택합니다. 일치한 테이블에는 **Re-check**가 없습니다.

다른 테이블에도 차이가 있으면 그 테이블을 먼저 복구하세요([§5.4](#54-불일치-조사와-복구)). 부모 행이 Aurora
DSQL에 없을 때도 고아 행이 생깁니다. 적재할 때 부모 행을 저장하지 못했다면 자식 행은 바꾸지 말고, 부모 테이블의
차이를 해소하세요([누락된 행](#누락된-행)).

MySQL 소스에서 CDC를 쓰면 Aurora DSQL에만 고아 행이 있을 수 있습니다. CDC는 `ON DELETE`나 `ON UPDATE` 동작이
바꾼 행을 전달하지 않기 때문입니다. 이때는 [자식 테이블을 다시 적재](#테이블-하나-다시-적재하기)하세요.

Aurora DSQL에 외래 키가 필요 없다면 Schema Conversion에서 **Preserve foreign keys**를 끄세요. 이 설정은 모든 외래
키에 적용됩니다. 그런 다음 **Check for orphan records**를 끄고 Validation을 다시 실행하세요. 이 검사는 **Preserve
foreign keys**를 꺼도 소스의 외래 키를 확인합니다.

## 5.4 불일치 조사와 복구

**Tables needing attention**은 테이블마다 이유를 보여 줍니다. 대조한 테이블이라면 기본 키 예시도 보여 줍니다.

**판단 기준:** 예상할 수 있는 차이는 세 가지입니다. CDC가 아직 따라잡지 못했거나, Full load only로 실행한 뒤
소스가 바뀌었거나, 적재할 때 저장하지 못한 행이 있는 경우입니다. 그 밖의 차이는 문제이므로 cut over 전에
복구해야 합니다.

### 누락된 행

타깃의 행이 더 적다면 원인은 다음 중 하나입니다.

- **적재한 뒤에 소스가 바뀌었습니다.** [§5.2](#52-라이브-소스-드리프트)를 확인하세요. CDC를 쓴다면 스트림이
  따라잡을 때까지 기다린 뒤 **Re-check**를 선택하세요.
- **적재할 때 저장하지 못한 행이 있습니다.** 예를 들어 값이 Aurora DSQL의 1 MiB 한도를 넘은 경우입니다.
  테이블에 *Fully explained: N rows were permanently dropped during the migration*이라고 나옵니다. 행이
  실제로 없으므로 결과는 일치가 아니라 **Missing rows explained**입니다.
- **그 밖의 원인입니다.** 테이블에 *Partly explained*라고 나오거나 설명이 없습니다. [복구
  방법](#복구-방법)에 따라 복구하세요.

**모두 설명된 차이를 해소하려면** 다음 중 하나를 하세요.

- 소스의 값을 한도보다 작게 줄인 뒤 테이블을 다시 적재합니다. 다시 적재하기만 해서는 해결되지 않습니다.
- **Cut over** 단계에서 **Accept the N-row gap and continue to cut-over**를 선택합니다. 그 행들은 Aurora
  DSQL에 없는 상태로 남습니다. Validation을 새로 실행하거나, **Re-check**한 결과 차이가 달라지면 다시 묻습니다.
  누락된 행의 자식 행이 부모 없이 남으면 이 단계에서 알려 줍니다. 이때 적재된 행에 대한 Aurora DSQL의 외래 키
  검증은 실패합니다.

행이 누락된 테이블은 체크섬이 항상 다릅니다. 따라서 체크섬으로는 그 테이블의 나머지 행의 값이 같은지 확인할 수
없습니다.

앱을 재시작하면 도구가 저장하지 못한 행의 수를 알 수 없어, 차이를 설명되지 않은 것으로 보고합니다. 이때는
차이를 **Full Load error log**와 비교하세요.

### 남는 행

CDC가 실행되는 동안 **타깃의 행이 더 많다면** 대개 소스의 `DELETE`가 아직 적용되지 않은 것입니다. 스트림이
따라잡을 때까지 기다린 뒤 **Re-check**를 선택하세요.

그래도 행이 남아 있으면 삭제가 유실된 것입니다. Full Load가 끝난 뒤, CDC가 새 스냅샷으로 시작하기 전에 행이
삭제되었을 수도 있습니다. 이때 **How to recover**에 *The target holds rows the source does not — a delete never
landed*가 나옵니다. CDC가 실행 중이면 제목이 *If the extra rows stay, a delete never landed*입니다. Append로는
행을 없앨 수 없으므로 [그 테이블을 다시 적재](#테이블-하나-다시-적재하기)하세요.

### 행 수는 같고 체크섬이 다를 때

일부 행의 값이 다릅니다. **Drop & reload**로 [테이블을 다시 적재](#테이블-하나-다시-적재하기)하세요. Append로는
바뀐 행을 고칠 수 없습니다.

Aurora DSQL에 트리거가 있는 테이블의 CHECKSUM 차이는 트리거 때문일 수 있습니다. 트리거가 복사된 행을 바꿨을
수 있기 때문입니다. 그 테이블의 행 수가 일치하면 Validation이 Aurora DSQL에 있는 그 테이블의 트리거를 알려
줍니다.

**트리거가 바꾼 테이블을 복구하려면**

1. **Drop & reload**로 [테이블을 다시 적재](#테이블-하나-다시-적재하기)합니다. 이때 트리거도 삭제됩니다.
2. Validation을 다시 실행합니다.
3. 적재가 끝난 뒤에 트리거를 다시 만듭니다. CDC를 쓴다면 최종 드레인 후 cut over 시점에 만듭니다.

앱을 재시작한 뒤 복원된 리포트는 그 테이블을 **Re-check**해야 트리거를 알려 줍니다.

### 테이블 하나 다시 적재하기

이 방법은 원래의 CDC 시작 지점을 유지하므로, 적재한 뒤 CDC를 이어서 실행할 수 있습니다.

> [!WARNING]
> **Drop & reload**는 Aurora DSQL에 있는 그 테이블의 행을 트리거, 외래 키와 함께 삭제하고 테이블을 다시
> 복사합니다.

**테이블 하나를 다시 적재하려면**

1. CDC가 실행 중이면 따라잡을 때까지 기다린 뒤 **Stop CDC**를 선택합니다.
2. **CDC only**라면 마이그레이션 유형을 **Full load + CDC**로 바꿉니다. CDC only에는 Full Load 단계가
   없습니다.
3. Full Load 단계에 **Retry unfinished tables**가 보이면 먼저 선택합니다. **Reload specific tables**는
   끝나지 않은 테이블이 없을 때 나타납니다.
4. **Reload specific tables**를 선택하고, 테이블을 고른 뒤 **Drop & reload**를 선택합니다. **Full load
   only**라면 Validation 단계의 **Reload these tables…** 버튼을 써도 됩니다. 차이가 있는 테이블이 선택된
   상태로 같은 대화 상자가 열립니다.
5. CDC를 쓴다면 **Start CDC**를 선택하고 따라잡을 때까지 기다립니다.
6. Validation 단계에서 **Re-check**를 선택합니다.

CDC only이고 이 세션에 Full Load 기록이 없으면 다시 적재할 테이블이 없습니다. 이때는 [복구
방법](#복구-방법)의 CDC 절차를 따르세요.

### 복구 방법

설명되지 않은 불일치가 있으면 결과에 **How to recover** 카드가 나옵니다. 카드는 마이그레이션 유형에 맞는
단계를 보여 줍니다. 다음 두 가지는 다시 적재하기만 해서는 해결되지 않으므로, 카드에 별도의 방법이 나옵니다.

- **비교하지 못한 테이블:** 원인을 고치고 **Re-check**를 선택합니다.
- **고아 행:** [고아 행 고치기](#고아-행-고치기)를 보세요.

**Full load only**

- **행이 누락된 경우:** 카드 제목은 *Re-run Full Load to backfill the gap*입니다. Full Load를 다시 실행한 뒤
  **Re-run validation**을 선택합니다.
- **값이 다른 경우:** 카드 제목은 *Reload with Drop & reload — a backfill cannot repair a changed row*입니다.
  그 테이블과 행이 누락된 테이블을 함께 [다시 적재](#테이블-하나-다시-적재하기)합니다.

**Full load + CDC 또는 CDC only**

카드는 선택한 모든 테이블을 새 시작 지점에서 다시 적재하도록 안내합니다. 그 전에 다음을 확인하세요.

- **지연 때문인지 확인합니다.** CDC가 아직 적용하지 않은 변경 때문에 차이가 날 수 있습니다. CDC가 따라잡을
  때까지 기다린 뒤 **Re-check**를 선택하세요. CDC가 실행되지 않는 동안 소스가 바뀌었다면 먼저 CDC를 시작하세요.
- **테이블 수를 확인합니다.** 몇 개만 다르다면 [그 테이블만 다시 적재](#테이블-하나-다시-적재하기)하세요.

그래도 많은 테이블에 차이가 남아 있으면 카드의 단계를 따르세요.

1. CDC가 실행 중이면 **Stop CDC**를 선택합니다.
2. **Delete CDC infrastructure**를 선택하고, 인프라를 다시 배포합니다.
3. CDC only라면 마이그레이션 유형을 **Full load + CDC**로 바꿉니다.
4. **Re-run Full Load**(실패한 테이블이 있었다면 **Re-run all tables**)를 선택하고 **Drop & reload**로
   실행합니다. Append를 쓰면 새 시작 지점보다 오래된 행이 남습니다.
5. **Start CDC**를 선택합니다. CDC는 새 Full Load의 시작 지점에서 시작합니다.
6. **Re-run validation**을 선택합니다.

CDC 스택이 한 번도 스트리밍한 적이 없으면 카드에서 1단계와 2단계가 빠집니다. CloudFormation이 Start를 롤백한
스택도 스트리밍한 것으로 봅니다. 앱을 재시작한 뒤에는 Data Migration 단계가 CDC 상태를 읽을 때까지 카드에 모든
단계가 나옵니다.

> [!IMPORTANT]
> 스트리밍한 적이 있는 스택이라면 2단계를 건너뛰지 마세요. 새 시작 지점으로 Full Load를 한 뒤 그 스택을
> 재개하면 **빈틈 없이 이어지지 않습니다**. 그래서 도구가 그런 적재를
> 거부합니다([§3.5](03-full-load.md#새-시작-지점에는-새-cdc-토픽이-필요합니다)).

## 5.5 CDC dead letter와 cut over

*Dead letter*는 Aurora DSQL이 거부해서 CDC가 따로 빼 둔 변경입니다. CDC는 이 변경을 **재시도하지 않습니다**.
나중에 update가 행 전체를 다시 쓸 때까지, 그 행은 누락되거나 오래된 값으로 남습니다. `DELETE`가 유실되면
타깃에 행이 더 남습니다. `UPDATE`가 누락된 것은 행 수로 알 수 없습니다.

이 절은 **Full load + CDC**와 **CDC only**에 해당합니다. **Full load only**라도 같은 세션에서 앞서 CDC를
실행했다면 해당합니다.

### Cut over가 열리는 조건

다음 두 가지가 모두 충족되면 Cut over가 열립니다.

- **Dead letter가 있는 모든 테이블이 CHECKSUM으로 일치했습니다.** 그 비교는 테이블의 마지막 dead letter보다
  1분 넘게 뒤에 시작한 것이어야 합니다.
- **도구가 CDC dead letter 로그를 끝까지 읽었습니다.** 최신 Validation 이후에 CloudWatch Logs에서 읽은
  것이어야 합니다. 또 로그가 Full Load 워터마크(CDC only라면 CDC 시작 시점)부터 남아 있어야 합니다.

보통은 어느 쪽도 직접 할 일이 없습니다. Validation은 dead letter가 있는 테이블을 자동으로 CHECKSUM으로
비교합니다. 로그는 Validation 단계나 Cut over 단계가 열려 있는 동안 도구가 최대 1분에 한 번 읽습니다.

Validation 이후에 dead letter가 새로 생기면 판정은 *Tables match — cut over waits for a CHECKSUM re-check
of N table(s)* 가 됩니다. **Re-check N table(s) with CHECKSUM**을 선택하세요.

고유 인덱스 때문에 대기 중인 변경은 아직 dead letter가
아닙니다([§4.4](04-cdc-and-dsql-constraints.md#44-싱크가-데이터-경로에서-dsql-제약을-처리하는-방식)).
마지막 Validation 전에 소스의 마지막 쓰기 후 최소 5분을 기다리는 이유입니다.

테이블별 dead letter 건수는 앱을 재시작해도 유지됩니다. Data Migration 단계의 레코드 목록은 유지되지 않습니다.

### Cut over가 로그를 확인하지 못할 때

Cut over는 런북 대신 다음 알림 중 하나를 보여 줍니다.

| 알림 | 원인 | 할 일 |
|---|---|---|
| **Can't read the CDC dead-letter queue** | 대개 앱의 AWS 자격증명에 `logs:FilterLogEvents` 권한이 없습니다. 배포된 태스크 역할은 이름이 `dsql-cdc-*` 또는 `mysql-dsql-cdc-*`인 스택만 포함합니다. | 태스크 역할이나 로컬 AWS 프로파일에 권한을 추가하고 **Check again**을 선택합니다. |
| 같은 알림에 *The log group … does not exist*가 나옴 | CDC 인프라와 함께 로그가 삭제되었습니다. | 모든 테이블을 **Row count + checksum**으로 검증한 뒤 **Continue without this check**를 선택합니다. |
| **The CDC dead-letter queue was only partly read** | 로그가 커서 한 번에 다 읽지 못했습니다. | 끝까지 읽을 때까지 **Check again**을 선택합니다. 끝까지 읽지 못하면 **Continue without this check**를 사용합니다. |
| **Part of the CDC dead-letter history can't be confirmed** | 이미 실행 중인 CDC에 attach했거나, 이전 버전이 저장한 세션입니다. | **Fast sweep**을 끄고 모든 테이블을 **Row count + checksum**으로 검증합니다. 그러면 알림이 저절로 사라집니다. |

### 확인 없이 계속하기

**Continue without this check**를 선택하면 확인하지 못한 것이 있어도 Cut over가 열립니다. 이 결정은 활동
로그에 기록됩니다. 5.6과 5.7의 확인에도 같은 버튼을 씁니다.

- 리포트에 없는 테이블, 수락한 차이에 포함된 테이블, 도구가 확인할 수 없는 dead letter 로그에 쓸 수 있습니다.
- 고치거나 다시 확인할 테이블이 남아 있지 않을 때만 나타납니다. 불일치를 무시하게 해 주지는 않습니다.
- 새 dead letter가 생기거나, REPLICA IDENTITY가 다시 FULL 아래로 내려가거나, 스키마가 다시 바뀌면 Cut over가
  다시 닫힙니다. Validation을 새로 실행해도 닫힙니다.
- Dead letter 로그를 읽을 수 없는 동안에는 도구가 새 dead letter를 알 수 없습니다. 애플리케이션을 전환하기
  전에 다른 방법으로 스트림을 확인하세요.

Dead letter가 있는 테이블이 다시 확인할 때마다 오류로 실패하면, **Objects to validate**에서 그 테이블을 끄고
Validation을 다시 실행하세요. 그러면 버튼이 나타납니다. 고아 행 검사만 실패했다면 버튼을 쓰지 말고 그 검사를
고치세요([§5.3](#53-고아-행-검사)).

Dead letter가 있는 테이블에 [체크섬에서 빠지는 컬럼](#체크섬에서-빠지는-컬럼)이 있으면 Cut over가 경고를 보여
줍니다. 이 경고는 진행을 막지 않습니다.

### Dead letter가 있는 테이블이 다를 때 복구하기

**Full load + CDC 또는 Full load only:** 소스 스키마가 바뀌었다면 1단계(Evaluation)를 먼저 다시 실행하세요.
그런 다음 [테이블을 다시 적재](#테이블-하나-다시-적재하기)하세요.

**CDC only:**

- **거부된 행:** Aurora DSQL에서 행을 직접 바로잡은 뒤 **Re-check**를 선택하세요. Dead letter 큐 카드에 각
  레코드의 기본 키와 Kafka 오프셋이 나오지만, 키 값은 정수나 UUID일 때만 나옵니다. 카드가 키 값을 숨기는
  테이블에는 **Start over**를 사용하세요.
- **소스의 `TRUNCATE`:** 이 dead letter는 어떤 행도 가리키지 않습니다. **Stop CDC**를 선택하고, 소스에 더 이상
  없는 행을 트랜잭션당 최대 3,000행씩 삭제한 뒤 **Start CDC**를 선택하세요. 그런 다음 **Re-check**를
  선택하세요([§4.2](04-cdc-and-dsql-constraints.md#42-cdc는-스키마가-아니라-데이터를-복제--중요)).

## 5.6 재키잉된 PostgreSQL 테이블과 cut over

이 절은 CDC를 쓰는 PostgreSQL 소스의 **재키잉된** 테이블에만 해당합니다. 재키잉된 테이블은 Aurora DSQL의 복합
키에 소스 기본 키에 없는 컬럼이 들어 있는 테이블입니다.

이런 테이블과 그 파티션은 모두 소스에서 `REPLICA IDENTITY`가 **FULL**이어야 합니다. FULL이 아니면 `DELETE`를
해도 오류나 dead letter 없이 Aurora DSQL에 행이 남을 수 있습니다. `ALTER TABLE … REPLICA IDENTITY DEFAULT`나
`USING INDEX`를 실행하거나 파티션을 추가하면 이런 일이 생길 수 있습니다.

CDC가 실행되는 동안 도구는 이 설정을 계속 다시 확인하고, FULL 아래로 내려갈 때마다 기록합니다. 이 기록은 앱을
재시작해도 유지되며 **Start over**로만 지워집니다. Validation은 기록된 테이블을 자동으로 CHECKSUM으로
비교합니다.

| 상태 | 할 일 |
|---|---|
| 테이블이 FULL 미만입니다. Cut over가 보류되며, 어떤 CHECKSUM으로도 풀리지 않습니다. | 테이블과 파티션을 FULL로 설정합니다([§4.6](04-cdc-and-dsql-constraints.md#재키잉된-postgresql-테이블-replica-identity-재확인)). |
| 다시 FULL입니다. Cut over는 CHECKSUM 일치를 기다립니다. | 1분 넘게 기다린 뒤 **Re-check N table(s) with CHECKSUM**을 선택합니다. |
| 테이블이 리포트에 없습니다. | 테이블을 포함해 Validation을 다시 실행하거나, [확인 없이 계속합니다](#확인-없이-계속하기). |
| 테이블이 수락한 차이에 포함되어 있습니다. | 소스 행을 바로잡고 **Drop & reload**로 다시 적재하거나, [확인 없이 계속합니다](#확인-없이-계속하기). |

Cut over는 열리기 전에 이 설정을 한 번 더 읽습니다. 소스를 읽을 수 없고 FULL 미만으로 기록된 테이블도 없으면,
경고를 보여 주면서 열립니다. 이때는 **Connect** 단계에서 소스를 다시 연결하세요. 읽기가 실패한 것이라면
**Check again**을 선택하세요. 둘 다 할 수 없으면 소스에서 FULL인지 직접 확인하세요.

**설정을 고친 뒤에도 테이블이 다르면:** Full load + CDC에서는 [테이블을 다시
적재](#테이블-하나-다시-적재하기)하세요. CDC only에서는 Aurora DSQL에서 남는 행을 직접 삭제한 뒤 **Re-check**를
선택하세요.

## 5.7 소스 스키마 변경과 cut over

이 절은 두 소스 엔진 모두 **Full load + CDC**와 **CDC only**에 해당합니다. **Full load only**라도 같은 세션에서
앞서 CDC를 실행했다면 해당합니다.

소스 DDL 중에는 dead letter를 남기지 않으면서 CDC가 쓰는 값을 바꾸는 것이 있습니다. NULL을 허용하는 컬럼의
삭제, 타입 확장, 테이블 이름 변경이 그 예입니다([§4.2](04-cdc-and-dsql-constraints.md#dead-letter를-남기지-않는-변경-소스-스키마-재확인)).
CDC가 실행되는 동안 도구는 소스 테이블을 1단계(Evaluation) 인벤토리와 비교하고 차이를 모두
기록합니다([§4.6](04-cdc-and-dsql-constraints.md#소스-스키마-재확인)). 이 기록은 앱을 재시작해도 유지되며
**Start over**로만 지워집니다.

### 보류된 Cut over 풀기

정의가 다른 동안 판정은 *Tables match — cut over is held: the source schema changed on N table(s)* 입니다. 어떤
CHECKSUM으로도 풀리지 않습니다. 비교가 예전 정의를 기준으로 하므로 실제로는 다른데 일치로 나올 수 있기
때문입니다. 예를 들어 `TINYINT(1)`을 `INT`로 넓혀도 여전히 참 또는 거짓으로만 비교합니다.

컬럼을 추가하거나 삭제했을 때, 또는 테이블이 없을 때는 이 판정 대신 그 테이블의 결과가 **Could not be
compared**로 나올 수도 있습니다.

**Cut over를 풀려면**

1. 다음 중 한 방법으로 소스와 1단계(Evaluation) 인벤토리를 다시 일치시킵니다.
   - 소스의 변경을 되돌립니다.
   - 1단계(Evaluation)를 다시 실행합니다. 컬럼을 추가했거나 이름을 바꿨다면, 먼저 **Fix target schema…**
     버튼으로 Aurora DSQL에서도 바꿉니다.
2. **Check again**을 선택하거나, 도구가 소스를 다시 읽을 때까지 기다립니다.
3. 1분 넘게 기다린 뒤 Validation 단계에서 **Re-check N table(s) with CHECKSUM**을 선택합니다.

1단계(Evaluation)를 다시 실행해 캡처 중인 테이블의 정의가 바뀐 경우에도 3단계가 필요합니다. 그 전에 CDC가 쓴 값이 다를 수
있기 때문입니다. Cut over는 열리기 전에 소스 정의를 한 번 더 읽습니다.

### 확인할 수 없는 테이블과 소스

- **리포트에 없는 테이블**, 소스에서 삭제하거나 이름을 바꾼 테이블, 수락한 차이에 포함된 테이블: [확인 없이
  계속하기](#확인-없이-계속하기)를 사용하세요.
- **소스를 읽을 수 없거나** 1단계(Evaluation) 인벤토리가 없고, 기록된 변경도 없는 경우: Cut over가 경고를 보여 주면서
  열립니다. **Connect** 단계에서 소스를 다시 연결하세요. 읽기가 실패한 것이라면 **Check again**을 선택하세요.
  둘 다 할 수 없으면, CDC가 실행되는 동안 마이그레이션한 테이블에 DDL이 실행되지 않았는지 직접 확인하세요.

**CHECKSUM에서 테이블이 다르면:** Full load + CDC에서는 [테이블을 다시 적재](#테이블-하나-다시-적재하기)하세요.
CDC only에서는 Aurora DSQL에서 행을 직접 바로잡은 뒤 **Re-check**를 선택하세요.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [4. CDC 동작 방식과 DSQL 제약 처리](04-cdc-and-dsql-constraints.md) | [6. 한계](06-limitations.md) |
