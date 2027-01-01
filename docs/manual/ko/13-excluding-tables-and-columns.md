# 13. 테이블과 컬럼 제외

[사용자 매뉴얼](README.md) › 13. 테이블과 컬럼 제외

_언어: [English](../en/13-excluding-tables-and-columns.md) | **한국어** | [日本語](../ja/13-excluding-tables-and-columns.md)_

마이그레이션에서 일부 테이블과 컬럼을 뺄 수 있습니다. 개인 데이터, 더 이상 필요 없는 테이블, 값이
너무 커서 Aurora DSQL에 들어가지 않는 컬럼이 대표적입니다.

**Data Migration** 단계의 **Exclude tables & columns** 팝업에서 짧은 텍스트 규칙으로 제외 대상을
지정합니다. 규칙은 모든 마이그레이션 유형에서 똑같이 동작합니다. 첫 Full Load 전에 규칙을 정해 두세요.
나중에 바꾸면 테이블을 삭제하고 다시 적재해야 합니다.

**이 페이지의 내용**

- [13.1 제외가 하는 일](#131-제외가-하는-일)
- [13.2 Exclude tables & columns 팝업](#132-exclude-tables--columns-팝업)
- [13.3 규칙 언어 참조](#133-규칙-언어-참조)
- [13.4 제외할 수 없는 것과 경고](#134-제외할-수-없는-것과-경고)
- [13.5 초대형 LOB 후보와 Check sizes](#135-초대형-lob-후보와-check-sizes)
- [13.6 Aurora DSQL에서 일어나는 일](#136-aurora-dsql에서-일어나는-일)
- [13.7 나중에 제외 설정 바꾸기](#137-나중에-제외-설정-바꾸기)
- [13.8 CDC 캡처 목록](#138-cdc-캡처-목록)
- [13.9 Validation과 Cut over](#139-validation과-cut-over)
- [13.10 한계](#1310-한계)

## 13.1 제외가 하는 일

제외한 **테이블**은 마이그레이션되지 않습니다. 제외한 **컬럼**은 Aurora DSQL에 그대로 있지만, 도구가
쓰는 모든 행에서 그 값은 **NULL**입니다.

| | 테이블 제외 | 컬럼 제외 |
|---|---|---|
| 규칙 | `exclude table shop.audit_log` | `exclude shop.users.ssn` |
| Full Load와 CDC | 테이블 목록에서 선택이 해제됩니다. 직접 체크를 해제한 것과 같습니다. 적재되지 않고 CDC도 캡처하지 않습니다. | 테이블은 그대로 마이그레이션됩니다. 도구는 이 컬럼의 소스 값을 Aurora DSQL에 절대 쓰지 않습니다. |
| Aurora DSQL에서 | 테이블을 그대로 두며 **절대 삭제하지 않습니다**. 이미 있던 테이블이라면 행도 그대로 남습니다. | 컬럼은 테이블에 남습니다. 첫 행을 쓰기 전에 DEFAULT가 없고 NULL을 허용하는 컬럼으로 바뀝니다([§13.6](#136-aurora-dsql에서-일어나는-일)). |
| Validation | 비교하지 않습니다. | 행은 평소처럼 비교합니다. 제외한 컬럼은 값을 비교하지 않는 대신, 그 컬럼이 NULL임을 Validation이 증명합니다([§13.9](#139-validation과-cut-over)). |

제외하기 전에 다음을 알아 두세요.

- **컬럼에는 DEFAULT 값이 아니라 NULL이 들어갑니다.**
- **NOT NULL 컬럼도 제외할 수 있습니다.** DEFAULT가 없어도 됩니다. 도구가 먼저 NOT NULL을 제거합니다.
  Aurora DSQL은 기존 컬럼에 NOT NULL을 다시 추가할 수 없으므로, 마이그레이션이 끝나도 그 컬럼은
  NULL을 허용하는 상태로 남습니다.
- **Save만으로는 Aurora DSQL에서 아무것도 바뀌지 않습니다.** 변경은 나중에 Full Load, Start CDC, Change
  & reload를 실행할 때 일어납니다. 세 작업 모두 변경 내용을 먼저 보여 줍니다.
- **제외할 수 없는 컬럼이 있습니다.** 키 컬럼이 그 예입니다([§13.4](#134-제외할-수-없는-것과-경고)).
- **Full Load를 실행하거나 CDC 스택을 배포하면 규칙이 잠깁니다.** CDC 스택은 도구가 배포하는 CDC
  인프라입니다. 잠긴 규칙을 바꾸는 방법은 [§13.7](#137-나중에-제외-설정-바꾸기)에 있습니다.

이 장에서는 다음 용어도 사용합니다.

| 용어 | 의미 |
|---|---|
| 격리(quarantine)된 행 | Full Load가 쓰지 못한 행입니다. Aurora DSQL에 넣지 않고 사유와 함께 목록에 표시합니다. |
| Dead letter | CDC가 적용하지 못한 변경입니다. 따로 보관하고 CDC 단계의 목록에 표시합니다. |
| 워터마크 | Full Load가 기록해 둔 소스 변경 스트림의 위치입니다. CDC는 여기서 시작합니다([§3.5](03-full-load.md#35-워터마크--full-load와-cdc를-잇는-시작-지점)). |
| (23502) 같은 숫자 | Aurora DSQL이 반환하는 오류 코드(SQLSTATE)입니다. |

## 13.2 Exclude tables & columns 팝업

### 규칙 작성과 저장

**테이블이나 컬럼을 제외하려면**

1. **Data Migration** 단계의 **Tables to migrate** 아래에서 **Exclude tables & columns...** 버튼을
   선택합니다.
2. 한 줄에 규칙 하나씩 입력합니다. 예: `exclude shop.users.ssn`. **?** 아이콘을 누르면 예시가 나옵니다.
   규칙 문법은 [§13.3](#133-규칙-언어-참조)에서 설명합니다.
3. 편집기 아래의 미리보기를 확인합니다. 입력을 멈추면 잠시 뒤 갱신됩니다.
4. 미리보기가 오류로 표시한 줄을 고칩니다. 클릭 한 번으로 고칠 수 있는 오류에는 수정 버튼이 함께
   나옵니다.
5. 모든 항목을 표 하나로 보려면 **Review all N items**를 선택합니다. **All**, **Excluded**,
   **Blocked**, **Warning**으로 걸러 볼 수 있습니다.
6. **Save**를 선택합니다. 규칙과 테이블 선택이 세션에 저장됩니다.

편집한 내용을 버리려면 **Cancel**을 선택합니다. Esc를 누르거나 팝업 바깥을 클릭해도 팝업은 닫히지
않습니다.

미리보기에는 다음이 표시됩니다.

| 미리보기 항목 | 알려 주는 것 |
|---|---|
| 줄별 결과 | 각 줄의 규칙이 무엇과 일치하는지 보여 줍니다. 아래 예를 참고하세요. |
| **Result** | 규칙이 선택을 해제하는 테이블, "migrated as NULL"로 표시되는 컬럼, 거부된 컬럼과 그 사유입니다. |
| **Oversized-LOB candidates** | Aurora DSQL의 값 크기 한도를 넘을 수 있는 컬럼입니다([§13.5](#135-초대형-lob-후보와-check-sizes)). |
| **Changes to Aurora DSQL** | 실제로 실행될 `ALTER` 문입니다([§13.6](#136-aurora-dsql에서-일어나는-일)). |
| **CDC capture list** | CDC가 포함된 마이그레이션 유형에서 CDC가 받는 목록입니다([§13.8](#138-cdc-캡처-목록)). |

다음은 3번째 줄에 있는 규칙의 결과입니다.

```
L3  matches 4 columns - 1 kept by include on L5 - 2 blocked (primary key, computed)
```

규칙은 컬럼 네 개와 일치하지만 실제로 제외되는 컬럼은 하나뿐입니다. 하나는 5번째 줄의 `include` 규칙이
유지하고, 둘은 도구가 거부합니다([§13.4](#134-제외할-수-없는-것과-경고)).

### Save가 비활성화되는 이유

다음 문제를 모두 해결할 때까지 **Save**는 비활성 상태입니다.

| 문제 | 해결 방법 |
|---|---|
| 구문 오류가 있음 | 그 줄을 고치거나 제안된 수정을 사용합니다. |
| 이름과 일치하는 것이 없음 | 제안된 이름을 사용하거나 그 줄을 지웁니다. |
| 소스 컬럼이 Aurora DSQL 테이블에 없고 제외되지도 않음 | Schema Conversion에서 컬럼을 다시 추가하거나, `exclude` 줄을 넣어 주는 수정을 사용합니다. [42703 절](#aurora-dsql-테이블에-없는-소스-컬럼-42703)을 참고하세요. |
| 테이블 집합이 잠겨 있는데 규칙이 마이그레이션할 테이블을 바꿈 | [§13.7](#137-나중에-제외-설정-바꾸기)을 참고하세요. |
| 컬럼 규칙이 이름에 `:`가 있는 테이블과 일치함 | 테이블 전체를 제외하거나 컬럼을 그대로 둡니다. |
| CDC 캡처 목록이 4,096바이트를 넘음 | 제외하는 컬럼을 줄입니다([§13.8](#138-cdc-캡처-목록)). |
| 규칙을 적용하면 선택된 테이블이 하나도 남지 않음 | 테이블을 하나 이상 남깁니다. |

팝업을 연 뒤에 제외 설정이 바뀌어도 Save가 거부됩니다. 다른 브라우저 탭에서 설정을 바꾸었거나 실행이
시작된 경우입니다. 입력한 텍스트는 그대로 남아 있습니다. 텍스트를 복사하고 팝업을 닫은 뒤 다시 여세요.

### 상태 줄 읽기

버튼 옆의 상태 줄은 지금 무엇이 제외되어 있는지 보여 줍니다. 예: `Nothing excluded`,
`Rules exclude 2 tables, 5 columns`. 직접 체크를 해제한 테이블은 세지 않습니다.

다음 상태 줄이 나오면 확인이 필요합니다.

| 상태 줄 | 의미 | 할 일 |
|---|---|---|
| `... excluded - locked` | 규칙을 더 이상 직접 편집할 수 없습니다. | [§13.7](#137-나중에-제외-설정-바꾸기)을 참고하세요. |
| `Your rules now ... - review` | 소스 스키마가 바뀌어 규칙이 다른 항목과 일치하게 되었습니다. 예를 들어 새 컬럼이 와일드카드와 일치합니다. | 팝업을 열고 **Save**를 선택해 새 결과를 받아들입니다. 이 결과는 **절대 저절로 적용되지 않습니다**. |
| `N saved exclusions no longer apply. Starting is blocked until you review them.` | 저장된 항목이 거부되었거나, 소스에 더 이상 없는 것을 가리킵니다. | **Review**를 선택합니다([§13.4](#더-이상-적용되지-않는-저장된-제외-항목)). |

선택한 테이블에 Aurora DSQL의 값 크기 한도를 넘을 수 있는 컬럼이 있으면 두 번째 줄이 나타납니다
([§13.5](#135-초대형-lob-후보와-check-sizes)). 크기 점검(**Check sizes** 또는 사전 점검)에서 실제로 한도를
넘는 값이 나오면 이 줄은 경고로 바뀝니다.

### 팝업이 읽기 전용일 때

제외 설정이 잠기면 팝업은 잠긴 원인, 해결 방법, 저장된 규칙을 보여 줍니다. CDC 스택이 배포되어 있으면
캡처 목록도 보여 줍니다. 상황에 따라 다음 두 버튼이 나옵니다.

- **Change & reload**는 규칙을 바꾸고 영향을 받는 테이블을 다시 적재합니다([§13.7](#change--reload)).
- **Change migration type**은 마이그레이션 유형 선택기로 화면을 옮깁니다. 유형을 대신 바꾸지는
  않습니다.

## 13.3 규칙 언어 참조

### 규칙 형태

| 줄 | 의미 |
|---|---|
| `exclude table schema.table` | 테이블을 마이그레이션에서 뺍니다. |
| `exclude schema.table.column` | 컬럼을 NULL로 마이그레이션합니다. |
| `exclude type:name[,name...]` | 이 **소스** 데이터 타입의 컬럼을 모두 제외합니다. |
| `include ...` | 일치하는 항목을 유지합니다. 위의 세 형태를 모두 쓸 수 있으며, 같은 항목과 일치하는 `exclude`를 취소합니다. |
| `# ...` | 주석입니다. 단독 줄이나 규칙 뒤에 쓸 수 있습니다. 빈 줄은 무시합니다. |

MySQL 소스에서 `schema`는 데이터베이스 이름입니다.

다음은 MySQL 소스의 예입니다.

```
# 개인 데이터: 이 값들은 절대 복사하지 않음
exclude *.*.ssn
exclude shop.*.password_hash
exclude shop.customers.date_of_birth

# Aurora DSQL의 값당 한도를 넘을 수 있는 대형 객체
exclude type:longtext,longblob
include shop.pages.body        # 페이지 본문은 작으므로 유지

# 이 마이그레이션에 필요 없는 테이블
exclude table shop.audit_*
exclude table shop."tmp import"
```

다음은 PostgreSQL 소스의 예입니다.

```
exclude public.users.national_id
exclude type:bytea,jsonb
include public.settings.preferences
```

아무것과도 일치하지 않는 줄은 오류입니다. 내 스키마에 맞지 않는 줄은 지우세요.

### 구문 규칙

| 항목 | 규칙 |
|---|---|
| 대소문자 | 이름은 대소문자를 구분합니다. `shop.Users`는 `shop.users`와 일치하지 않습니다. 키워드 `exclude`, `include`, `table`, `type:`는 구분하지 않습니다. |
| 이름의 구성 | 컬럼 규칙은 세 부분으로 이루어집니다. 테이블 규칙에는 `table`이라는 단어가 필요합니다. |
| 목록 | 한 줄에 규칙 하나를 씁니다. 쉼표 목록은 `type:` 뒤에만 쓸 수 있고 공백을 넣지 않습니다. 예: `type:longtext,longblob`. |
| 와일드카드 | `*`는 **이름의 한 부분 안에서** 모든 문자열과 일치합니다. 빈 문자열과도 일치합니다. `.`을 넘어서 일치하지는 않습니다. |
| 그 밖의 문자 | `_`, `%`, `?`는 일반 문자입니다. 따옴표로 감싼 `"*"`는 별표 문자 자체입니다. 타입 이름에는 와일드카드를 쓸 수 없습니다. |
| 따옴표 | 이름의 한 부분에 공백, `.`, `,`, `*`, `#`, `"`가 있으면 그 부분을 큰따옴표로 감쌉니다. 따옴표 안의 `"`는 `""`로 씁니다. |

다음은 올바른 와일드카드 규칙입니다.

- `exclude table shop.audit_*`는 `shop`에서 이름이 `audit_`로 시작하는 모든 테이블과 일치합니다.
- `exclude shop.*.password_hash`는 모든 `shop` 테이블의 `password_hash` 컬럼과 일치합니다.
- `exclude *.*.ssn`은 모든 `ssn` 컬럼과 일치합니다.

다음 이름에는 따옴표가 필요합니다.

```
exclude "my schema"."order.items".notes
exclude shop.reviews."say ""hi"""
```

줄바꿈이 들어간 이름은 규칙으로 쓸 수 없습니다. 그 테이블을 제외하거나 Schema Conversion에서 타깃 DDL을
바꾸세요.

### 규칙이 함께 적용되는 방식

- **줄 순서와 상관없이 include가 우선합니다.** `include`와 `exclude`가 같은 항목과 일치하면 그 항목은
  유지됩니다. AWS DMS의 selection rule과는 다르게 동작합니다. 예를 들어 다음 두 줄은 `shop.pages.body`를
  뺀 모든 `longtext` 컬럼을 제외합니다.

  ```
  exclude type:longtext
  include shop.pages.body
  ```

- **테이블과 컬럼은 따로 처리합니다.** `include table`은 테이블 규칙만 취소합니다. 컬럼이나 `type:`에 대한
  include는 컬럼 규칙만 취소합니다.
- **컬럼 규칙은 선택된 테이블에만 적용됩니다.** 선택하지 않은 테이블과만 일치하는 줄에는
  `only unselected tables`가 표시됩니다.
- **테이블 규칙을 지우면 그 테이블이 다시 선택됩니다.** 직접 체크를 해제한 테이블은 해제된 상태로
  남습니다.
- **테이블 규칙이 체크보다 우선합니다.** 규칙 때문에 선택이 해제된 테이블을 다시 체크해도, 다음 Save 때
  다시 해제됩니다. 그 테이블을 유지하려면 규칙을 바꾸세요.

### 타입 이름

`type:` 규칙은 길이와 정밀도를 뺀 **소스** 컬럼 타입과 비교합니다.

| 소스 | 사용할 이름 | 예 |
|---|---|---|
| MySQL | 첫 `(`나 공백 앞까지의 기본 타입을 소문자로 씁니다. | `int unsigned` → `int`; `decimal(10,2) unsigned` → `decimal`; `varchar(255)` → `varchar` |
| PostgreSQL | PostgreSQL이 출력하는 전체 타입 이름에서 길이를 뺍니다. 공백이 있는 이름은 따옴표로 감싸고, `[]`는 그대로 둡니다. | `numeric(10,2)` → `numeric`; `character varying(40)` → `"character varying"`; `integer[]` |

길이를 붙여 써도 됩니다. `type:varchar(255)`는 `type:varchar`와 같습니다. 대소문자를 다르게 써도 됩니다.
`type:TEXT`는 `text`를 찾습니다. 별칭은 일치하지 않습니다. 예를 들어 PostgreSQL에서 `type:varchar`는
`character varying`과 일치하지 않지만, 오류 메시지가 올바른 이름을 제안합니다.

## 13.4 제외할 수 없는 것과 경고

### 거부되는 컬럼

미리보기는 거부된 컬럼을 `(not excluded)`로 표시합니다. 나머지 규칙은 그대로 저장할 수 있고, 거부된
컬럼은 평소처럼 마이그레이션됩니다.

| 컬럼 | 표시 | 거부하는 이유 |
|---|---|---|
| 소스의 기본 키 컬럼 | primary key | 도구가 행을 읽고, 중복을 제거하고, 복제하는 데 필요합니다. |
| Schema Conversion에서 고른 타깃 기본 키 컬럼. 복합 키의 선두 컬럼이 그 예입니다. | target key | Full Load는 모든 행에서 이 컬럼을 읽습니다. CDC도 이 키로 각 행을 쓰고 삭제하므로 이 컬럼이 필요합니다. |
| 선택한 테이블에서 유지하는 외래 키가 참조하는 컬럼 | referenced by a foreign key | 모든 자식 행이 고아 행이 되어 외래 키를 추가할 수 없습니다. |
| 유지하는 `GENERATED ... STORED` 컬럼 또는 기본 키에 속하지 않은 identity 컬럼 | computed | Aurora DSQL이 값을 계산하며, 도구는 이 컬럼에 쓰지 않습니다. |
| 컬럼의 도메인이나 그 도메인이 기반으로 하는 도메인이 `NOT NULL`인 PostgreSQL 컬럼 | NOT NULL domain | 도메인이 NULL을 거부하므로 모든 행이 실패합니다(23502). 제외하려면 먼저 Schema Conversion의 타깃 DDL에서 컬럼 타입을 도메인의 기반 타입으로 바꾸세요. |

### 경고

경고가 있는 규칙도 저장할 수 있습니다. Start 대화 상자는 아래 표의 처음 두 경고만 다시 보여 줍니다.
Change & reload는 다시 적재할 테이블의 경고를 모두 보여 줍니다.

| 제외한 컬럼이 | 일어나는 일 |
|---|---|
| Aurora DSQL에서 NOT NULL이면 | NOT NULL이 제거되고 cut over 뒤에도 NULL을 허용하는 상태로 남습니다. 나중에 그 테이블을 Drop & reload해야만 복원됩니다. |
| DEFAULT가 있으면 | 마이그레이션하는 동안 DEFAULT가 제거됩니다. Cut over 단계에서 복원하며, 복원한 DEFAULT는 새 행에만 적용됩니다([§13.9](#제거된-default-복원)). |
| 유지하는 외래 키의 자식 컬럼이면 | NULL은 외래 키 검사를 통과하므로 부모 행과의 관계는 마이그레이션되지 않습니다. `MATCH FULL` 키는 실패할 수 있습니다(아래 참고). |
| UNIQUE 제약이나 인덱스에 속하면 | 마이그레이션된 행이 모두 NULL이므로 유일성이 강제되지 않습니다. `NULLS NOT DISTINCT` 인덱스는 실패할 수 있습니다(아래 참고). |
| 유지하는 생성 컬럼에서 쓰이면 | 생성 컬럼이 NULL로 계산되어 소스와 값이 달라집니다. 생성 컬럼이 NOT NULL인데 계산 결과가 NULL이면 모든 행이 거부됩니다(23502). |
| 뷰에 언급되면(텍스트 비교) | 뷰가 NULL을 읽습니다. |

다음 두 경우에는 행이나 제약이 실패합니다.

- **둘 이상의 컬럼으로 된 `MATCH FULL` 외래 키는 일부만 NULL인 키를 거부합니다.** 마이그레이션된 행에서
  키 검증이 실패하고, Cut over 단계는 **I've cut over to DSQL** 버튼을 막습니다. 이후에 이 컬럼만 NULL로
  두는 쓰기도 거부됩니다(23503). 다음 중 하나를 하세요.
  - 키의 모든 컬럼을 제외합니다.
  - 이 컬럼을 제외하지 않습니다.
  - 타깃 스크립트에서 `MATCH FULL`이나 키 자체를 제거합니다.
- **`NULLS NOT DISTINCT` 인덱스(PostgreSQL 15 이상)는 NULL을 서로 같은 값으로 봅니다.** 인덱스의 나머지
  컬럼 값이 같은 행은 첫 행만 들어가고 그다음부터 거부됩니다(23505). 이 컬럼을 제외하지 않거나, 타깃
  스크립트의 인덱스에서 `NULLS NOT DISTINCT`를 제거하세요.

NULL을 거부하는 `CHECK` 제약은 도구가 감지하지 **않습니다**. 그런 테이블은 적재할 때 실패합니다(23514).

### 테이블 제외의 영향

- **외래 키.** 선택한 자식 테이블에 제외한 테이블을 가리키는 외래 키가 있을 수 있습니다. 결과는 도구가
  외래 키를 적용하는 시점에 Aurora DSQL에 무엇이 있는지에 따라 달라집니다.
  - 참조하는 행이 모두 있으면 키를 적용합니다.
  - 참조하는 행이 하나라도 없으면 키를 건너뜁니다.
  - 제외한 테이블이 Aurora DSQL에 없으면 키를 적용하지 않습니다.
- **뷰.** 제외한 테이블이 Aurora DSQL에서 비어 있으면, 그 테이블을 읽는 뷰는 행을 반환하지 않습니다.
- **컬럼 규칙.** 제외한 테이블에 대한 컬럼 규칙은 효과가 없습니다.

### Aurora DSQL 테이블에 없는 소스 컬럼 (42703)

Schema Conversion에서 타깃 DDL의 컬럼을 지우고 그 컬럼을 제외하지 않으면 이 문제가 생깁니다.

이때 도구는 "shop.t.c is not in your Aurora DSQL table; ..." 메시지를 보여 주고 **Start Full Load**,
**Deploy CDC infrastructure**, **Start CDC**를 막습니다. 이렇게 막지 않으면 그 테이블의 적재 배치가 모두
실패하고, CDC 변경도 모두 dead letter가 됩니다.

다음 중 하나를 하세요.

- Schema Conversion에서 타깃 DDL에 컬럼을 다시 추가합니다.
- 컬럼을 제외합니다. 팝업이 규칙을 제안하지만, 저절로 추가하지는 않습니다.

### 더 이상 적용되지 않는 저장된 제외 항목

저장된 제외 항목은 도구가 그 컬럼을 거부하게 되었거나 소스에서 그 컬럼이 없어지면 더 이상 적용되지
않습니다. 그 결과는 데이터가 이미 이동했는지에 따라 다릅니다.

- **데이터가 이동하기 전**에는 **Start Full Load**, **Deploy CDC infrastructure**, **Attach**를 막습니다.
  메시지는 "N saved column exclusions no longer apply: ..."입니다. 팝업에서 그 항목을 지우세요.
- **데이터가 이동한 뒤**에는 아무것도 막지 않습니다. 대신 각 항목이 어떻게 처리되는지 알려 줍니다.

| 항목 | 표시 |
|---|---|
| 키 컬럼 | "is still migrated" |
| 계산 컬럼 | "already omitted" |
| 외래 키가 참조하는 컬럼 또는 도메인이 `NOT NULL`인 컬럼 | "stays excluded, but: ..." |

### 사전 점검

사전 점검은 제외 설정을 반영합니다.

- `TARGET_COLUMNS_LOADABLE`은 DEFAULT가 없는 NOT NULL 컬럼도 제외했다면 통과시킵니다.
- PostgreSQL에서 `COLUMN_REPLICABLE`은 제외한 컬럼을 건너뜁니다. 단, [CDC를 멈추는](06-limitations.md#money-값)
  `money` 컬럼은 제외해도 점검합니다. 이 컬럼은 제외해도 해결되지 않습니다.
- 점검을 실행한 뒤 제외 설정을 바꾸면, 결과가 이전 설정 기준이라는 안내가 나옵니다. 시작을 막지는
  않습니다. 하지만 점검 뒤에 추가한 테이블은 시작을 막으므로 점검을 다시 실행하세요.

## 13.5 초대형 LOB 후보와 Check sizes

Aurora DSQL은 값 하나의 크기를 대부분의 타입에서 1 MiB로 제한합니다
([§4.5](04-cdc-and-dsql-constraints.md#45-1-mib-값당-한도-그리고-dlq)). 이보다 큰 값이 있는 컬럼을
제외하면 행은 그대로 마이그레이션되고 그 컬럼만 NULL이 됩니다.

제외하지 않으면 Full Load가 한도를 넘는 값이 있는 행을 격리합니다. 격리된 행이 약 1,000개가 되면 그
테이블은 실패합니다. CDC도 그런 행을 적용할 수 없습니다.

### 한도를 넘는 컬럼을 찾아 제외하기

**한도를 넘는 값이 있는 컬럼을 제외하려면**

1. 팝업에서 **Oversized-LOB candidates (N)** 섹션을 펼칩니다. 한도를 넘는 값을 담을 수 있는 타입의 컬럼이
   나열됩니다.
2. **Check sizes**를 선택해 현재 페이지의 컬럼(최대 25개)을 측정합니다.
3. 제외할 컬럼에서 **+ add rule**을 선택합니다. 한도를 넘는 것으로 확인된 컬럼을 모두 추가하려면 **+ add
   rules for the N over the limit**을 선택합니다.
4. **Save**를 선택합니다.

`include` 줄이 유지하는 컬럼에는 **Go to L5**처럼 그 줄로 이동하는 버튼이 대신 나옵니다. 제외할 수 없는
컬럼에는 그 사유가 나옵니다.

> [!NOTE]
> Check sizes는 소스를 읽습니다. 컬럼마다 쿼리를 하나씩 실행합니다. 각 쿼리는 한도를 넘는 첫 값에서 멈추며
> 최대 15초 동안 실행됩니다. 시작하기 전에 팝업이 최악의 경우를 보여 줍니다. **Cancel**을 선택하면 현재
> 컬럼까지만 측정하고 멈춥니다.

### 결과 읽기

목록은 컬럼 타입을 기준으로 만들어지므로, 목록에 있는 컬럼에 실제로는 작은 값만 있을 수도 있습니다. 예를
들어 `longtext` 컬럼에 몇 KB를 넘는 값이 하나도 없을 수 있습니다.

팝업은 요청하기 전에는 아무것도 측정하지 않습니다. 사전 점검에서 이미 나온 결과가 있으면 그 결과를 보여
줍니다.

| 결과 | 의미 |
|---|---|
| **Over the limit found** | 한도를 넘는 값이 하나 이상 있습니다. 텍스트와 JSON 타입은 그래도 들어갈 수 있습니다(아래 참고). |
| **No value over the limit** | 모든 값을 확인했고 한도를 넘는 값이 없습니다. |
| **Not determined** | 읽기가 실패했거나, 15초를 넘겼거나, 취소되었습니다. 통과가 아닙니다. |

결과를 읽을 때 다음을 고려하세요.

- **압축.** Aurora DSQL은 텍스트와 JSON 타입에는 압축한 크기를 기준으로 한도를 적용합니다. Check sizes는
  압축하지 않은 바이트 수를 측정합니다. `bytea`는 압축하지 않은 크기가 기준입니다.
- **타깃 타입.** 각 컬럼은 적용된 타깃 타입의 한도로 판정합니다. Schema Conversion에서 `varchar`로 바꾼
  컬럼은 `varchar`의 한도로 판정합니다.
- **MySQL 문자 집합.** `utf8mb4`가 아닌 텍스트 컬럼은 자신의 문자 집합으로 측정합니다. Aurora DSQL은
  UTF-8로 저장하므로 실제 크기가 더 클 수 있습니다.
- **PostgreSQL 상속.** 부모 테이블(`INHERITS`)은 자신의 행만 측정합니다. 자식 테이블에 있는 값은 그 자식
  테이블의 결과에만 반영됩니다([§6.1](06-limitations.md#61-aurora-dsql-기능-한계-스키마가-이에-맞아야-함)).

### 목록에 나오는 컬럼

- **MySQL:** `mediumtext`, `longtext`, `mediumblob`, `longblob`, `json`.
- **PostgreSQL:** `text`, `bytea`, `json`, `jsonb`, 길이가 없는 `character varying`이나 `bpchar`, 그리고
  이 타입들을 기반으로 한 도메인. CHECK가 정해진 리터럴 값으로 제한하는 컬럼은 나열하지 않습니다.

Evaluation이 `OVERSIZED_LOB`로 표시하는 컬럼과 같습니다. 다만 제외할 수 없는 다음 두 종류는 빠집니다.

- 기본 키 컬럼.
- 도메인이 `NOT NULL`인 컬럼. Schema Conversion의 타깃 DDL에서 다른 타입을 지정했다면 목록에 나옵니다.
  사전 점검은 이런 컬럼의 값도 측정합니다.

다음 타입도 한도를 넘을 수 있지만 이 섹션에는 표시되지 않습니다. 규칙으로 제외할 수는 있습니다.

- MySQL 공간(spatial) 컬럼
- PostgreSQL 배열, `xml`, `tsvector`, 기하 타입
- 멀티바이트 텍스트를 담는 큰 `varchar(n)`이나 `char(n)` 컬럼

Check sizes는 행 전체가 2 MiB를 넘는지도 점검하지 않습니다.

## 13.6 Aurora DSQL에서 일어나는 일

### 첫 행을 쓰기 전의 변경

도구는 테이블의 첫 행을 쓰기 전에, 제외한 컬럼을 DEFAULT가 없고 NULL을 허용하는 컬럼으로 바꿉니다.

```sql
-- shop.users.ssn: NOT NULL, DEFAULT 없음
ALTER TABLE "shop"."users" ALTER COLUMN "ssn" DROP NOT NULL
-- shop.users.status: NOT NULL DEFAULT 'active'
ALTER TABLE "shop"."users" ALTER COLUMN "status" DROP NOT NULL
ALTER TABLE "shop"."users" ALTER COLUMN "status" DROP DEFAULT
```

도구는 DEFAULT를 제거하기 전에 먼저 기록해 둡니다. 그래서 Cut over 단계에서 복원할 수 있습니다. 이 기록은
세션이 아니라 Aurora DSQL 타깃에 속합니다. 같은 클러스터와 데이터베이스를 쓰는 새 세션에서도 기록이
보입니다.

기록을 읽을 수 없으면 도구는 아무것도 바꾸지 않습니다.

- Start Full Load 대화 상자는 Start를 비활성화하고 **Retry**를 보여 줍니다.
- Start CDC는 차단됩니다.

### Start Full Load 대화 상자가 보여 주는 것

제외 설정이 있으면 대화 상자는 실행을 확인하기 전에 다음을 보여 줍니다.

- "N columns in M tables will load as NULL". 목록은 **show columns** 아래에 있습니다.
- "Aurora DSQL changes before loading: ...". 실제로 실행될 SQL 문은 **show statements** 아래에 있습니다.
- 삭제하고 다시 적재해야 하는 테이블과 각각의 이유.
- 규칙 때문에 빠지는 테이블의 수.

마이그레이션 유형에 Full Load 단계가 있으면, 페이지 헤더의 **Start migration**과 **Re-run migration**
버튼도 같은 대화 상자를 엽니다. 적재되지 않은 테이블이 있는 동안에는 그 버튼 대신 **Retry unfinished tables
(N)** 이 나옵니다.

CDC only에는 Full Load 단계가 없습니다. 그래서 제외 설정이 있으면 헤더 버튼은 실행을 거부합니다. 실행하려면
마이그레이션 유형을 Full load + CDC로 바꾸세요.

### 이미 행이 있는 테이블

**Append**는 Aurora DSQL에 이미 있는 행을 그대로 두므로, 그 행의 값을 NULL로 바꿀 수 없습니다. 그래서 대화
상자는 다음 테이블에 **Drop & reload를 강제합니다**.

- 다른 제외 설정으로 적재했거나, 제외 설정이 기록되지 않은 행이 있는 테이블.
- 전에 제외한 컬럼을 다시 포함하는데, 기존 행의 그 컬럼이 NULL인 테이블.
- 도구가 다시 만들었지만 적재를 끝내지 못한 테이블.

> [!WARNING]
> Drop & reload는 Aurora DSQL에 있는 그 테이블의 행을 영구히 삭제하고 소스에서 다시 적재합니다. 그 테이블의
> 트리거와, 테이블과 함께 삭제되는 뷰의 트리거도 없어집니다. 트리거는 다시 만들어지지 않습니다.

강제된 테이블은 빨간 상자에 나오며 Append를 고를 수 없습니다. 확인 버튼에는 **Drop N tables, recreate and
load**라고 표시됩니다. 같은 제외 설정으로 재시도할 때는 강제하지 않습니다.

대화 상자가 Aurora DSQL을 읽지 못하면 경고만 하고 아무것도 강제하지 않습니다. 그 경우 Drop & reload가
필요한 테이블은 "needs Drop & reload: ..."로 실패합니다. 한 테이블에 NULL과 값이 섞이는 일은 없습니다.

CDC가 스트리밍하는 동안에는 Full Load가 전혀 실행되지 않습니다
([§3.5](03-full-load.md#35-워터마크--full-load와-cdc를-잇는-시작-지점)).

### Start CDC가 바꾸는 것

Start CDC는 **커넥터를 만들거나 바꾸기 전에** 같은 변경을 적용합니다. 같은 제외 설정으로 Full Load를 마친
뒤라면 바꿀 것이 남아 있지 않습니다. CDC only의 Start 대화 상자는 변경 내용을 "Aurora DSQL changes when CDC
starts: ..." 아래에 보여 줍니다.

- **변경이 실패하면 Start CDC가 멈춥니다.** "Start CDC blocked: ..."가 표시되고 커넥터는 건드리지 않습니다.
  원인을 해결하고 다시 시작하세요.
- **Start CDC는 복원한 DEFAULT를 다시 제거합니다.** DEFAULT는 마지막 Start CDC 뒤에만 복원하세요.
- **CDC를 시작하기 전에 Aurora DSQL에 있던 행은 제외한 컬럼의 값을 유지합니다.** CDC가 그 컬럼에 쓰지
  않기 때문입니다. CDC only의 Start 대화 상자가 그런 테이블을 알려 주고, Validation도 보고합니다
  ([§13.9](#139-validation과-cut-over)).

## 13.7 나중에 제외 설정 바꾸기

### 집합이 잠기는 이유

제외 설정은 다음 두 경우에 잠깁니다.

- **데이터가 이동했을 때.** 이때 규칙을 직접 바꾸면 어떤 행은 NULL이고 어떤 행은 값이 있는 상태가 됩니다.
- **CDC 스택이 배포되어 있을 때.** 스택은 배포할 때의 제외 설정을 계속 유지합니다. **Stop CDC로는 잠금이
  풀리지 않습니다.** 스택을 삭제해야 합니다.

잠긴 제외 설정을 바꾸려면 다음 두 표에서 현재 상황을 찾으세요.

**CDC 스택이 없을 때**

| 상황 | 제외 설정을 바꾸는 방법 |
|---|---|
| Full Load를 실행한 적이 없음 | 규칙을 편집하고 저장합니다. 잠긴 것이 없습니다. |
| Full Load를 실행함(Full load only 또는 Full load + CDC) | [Change & reload](#change--reload)를 사용합니다. 마이그레이션할 테이블만 바꾸려면 아래의 테이블 집합에 관한 두 절을 참고하세요. |
| Full Load를 실행한 뒤 CDC only로 바꿈 | 유형을 Full load + CDC로 바꾸고 거기서 Change & reload를 사용합니다. 그런 다음 CDC를 계속합니다. |
| Full Load를 실행했지만 작업 기록이 없어짐 | **Start over**를 사용합니다. |

**CDC 스택이 있을 때**

| 상황 | 제외 설정을 바꾸는 방법 |
|---|---|
| 스택을 만드는 중 | 다 만들어질 때까지 기다립니다. 그런 다음 아래에서 해당하는 행을 따릅니다. |
| 스택을 삭제하는 중 | 다 삭제될 때까지 기다립니다. 2–5분이 걸립니다. |
| Full Load를 실행함 | [아래 절차](#cdc-스택이-있을-때-제외-설정-바꾸기)를 따릅니다. |
| Full Load를 실행한 적이 없음, Full load + CDC | 스택을 삭제하고, 규칙을 바꾸고, 다시 배포한 뒤 Start Full Load를 실행합니다. CDC가 이미 스트리밍했다면 Start Full Load 대화 상자에서 테이블을 삭제하고 다시 만드는 쪽을 고릅니다. |
| Full Load를 실행한 적이 없음, CDC only | 먼저 [스택 삭제의 대가](#cdc-only-스택을-삭제하는-대가)를 읽으세요. 그런 다음 스택을 삭제하고, 규칙을 바꾸고, 다시 배포한 뒤 Start CDC를 실행합니다. CDC가 스트리밍한 뒤에는 컬럼 규칙만 바꿀 수 있습니다. |
| Full Load를 실행했지만 작업 기록이 없어짐 | 스택을 삭제한 뒤 **Start over**를 사용합니다. |

CDC가 스트리밍 중이면 스택을 삭제하기 전에 **Stop CDC**를 선택하세요. Full load only에는 CDC 단계가
없으므로, 스택을 삭제하려면 Full load + CDC로 바꾸세요.

### CDC 스택이 있을 때 제외 설정 바꾸기

**Full Load를 실행했고 CDC 스택이 있을 때 제외 설정을 바꾸려면**

1. CDC가 스트리밍 중이면 CDC 단계에서 **Stop CDC**를 선택합니다.
2. **Delete CDC infrastructure**를 선택하고 삭제가 끝날 때까지 기다립니다.
3. CDC only라면 마이그레이션 유형을 Full load + CDC로 바꿉니다.
4. [Change & reload](#change--reload)로 규칙을 바꿉니다.
5. CDC 인프라를 다시 배포합니다.
6. 다음 절에 따라 CDC를 시작합니다.

더 간단한 방법도 하나 있습니다. Full load + CDC에서 CDC를 한 번도 시작하지 않았다면, 스택을 삭제하지 않고
테이블 목록에서 테이블을 체크하거나 해제할 수 있습니다.

### 삭제 후 다시 CDC 시작

#### MySQL 소스

**Automatic**으로 Start CDC를 실행하면 Full Load 워터마크에서 다시 시작합니다. Change & reload는 그
워터마크를 유지합니다. 다음 두 조건이 필요합니다.

- **그 적재 이후의 바이너리 로그가 소스에 남아 있어야 합니다.** 이미 purge되었으면 Start CDC가 경고합니다.
- **캡처하는 모든 테이블의 정의가 그 적재 이후 바뀌지 않았어야 합니다.** 바뀐 테이블이 있으면 Start CDC가
  거부합니다. 다음 중 하나를 하세요([6장](06-limitations.md#cdc-중-소스-스키마-변경)).
  - 모든 테이블에 대해 **Drop & reload**로 Re-run Full Load를 실행합니다.
  - **Manual**을 선택하고 현재 위치를 가져옵니다.

#### PostgreSQL 소스

스택을 삭제하면 복제 슬롯과 publication도 삭제됩니다. 그래서 Full Load를 실행했더라도 Start CDC는 더 이상
그 적재의 슬롯에서 이어 갈 수 없습니다. Start CDC 대화 상자에서 **"Re-snapshot every table instead"** 옵션을
선택하세요.

대화 상자에 이 옵션이 없으면 그 이유가 표시됩니다.

| 거부 이유 | 할 일 |
|---|---|
| 캡처하는 테이블에 상속 자식 테이블이 있음([§4.3](04-cdc-and-dsql-constraints.md)) | **Drop & reload**로 Re-run Full Load를 실행한 뒤 Start CDC를 실행합니다. CDC only라면 먼저 유형을 Full load + CDC로 바꿉니다. |
| 같은 이름의 기존 슬롯을 CDC가 쓸 수 없음 | 그 슬롯을 삭제하거나 CDC 스택 이름을 다르게 지정합니다. 그런 다음 **Drop & reload**로 Re-run Full Load를 실행하고, 이어서 Start CDC를 실행합니다. CDC only라면 Start CDC만 다시 실행합니다. |

슬롯이나 publication을 삭제하지 못해도 스택 삭제는 끝까지 진행됩니다. 이때 소스에서 실행할 SQL 문이 로그에
나옵니다. 그 SQL 문을 꼭 실행하세요. 남은 슬롯은 소스에 WAL을 계속 쌓아 둡니다.

슬롯을 삭제하지 못했으면 도구가 만든 소스 자격증명 시크릿도 남겨 둡니다. 슬롯을 삭제할 때 그 자격증명이
필요하기 때문입니다. 슬롯을 삭제한 뒤 시크릿을 직접 삭제하세요.

### CDC only 스택을 삭제하는 대가

스택을 삭제하면 스트림 위치도 함께 삭제됩니다.

- **MySQL.** 다음에 **Automatic**으로 Start CDC를 실행하면 소스의 현재 위치에서 시작합니다. Aurora DSQL에
  마지막으로 적용된 변경과 그 위치 사이의 변경은 복제되지 **않습니다**. 이 변경을 복사하려면 아래 절차를
  따르세요.
- **PostgreSQL.** 다음 Start CDC가 캡처하는 테이블의 스냅샷을 다시 뜹니다. 그 사이 소스에서 삭제된 행은 Aurora
  DSQL에 남습니다.

이미 Aurora DSQL에 있는 행은 새로 제외한 컬럼의 값을 유지합니다.

**놓친 MySQL 변경을 복사하려면**

1. 스택을 삭제하고 마이그레이션 유형을 Full load + CDC로 바꿉니다.
2. Full Load를 실행합니다. 행이 있는 테이블은 삭제하고 다시 만드는 쪽을 고릅니다.
3. 새 스택을 배포하고 Start CDC를 실행합니다.

이 스택에서 첫 Start CDC를 실행하기 전에 Full Load를 마치세요. 스택이 한 번 스트리밍하면, 새 시작 지점을
쓰기 위해 스택을 다시 삭제하고 배포해야 합니다.

### Change & reload

Change & reload는 규칙을 저장한 뒤, 제외 컬럼이 바뀌는 테이블만 삭제하고 다시 적재합니다.

> [!WARNING]
> Aurora DSQL에 있는 그 테이블들의 행은 영구히 삭제되고 소스에서 다시 적재됩니다. 그 테이블들의 트리거와,
> 테이블과 함께 삭제되는 뷰의 트리거도 없어집니다. 트리거는 다시 만들어지지 않습니다.

**제외 설정을 바꾸고 다시 적재하려면**

1. **Exclude tables & columns...** 버튼으로 팝업을 열고 **Change & reload**를 선택합니다.
2. 규칙을 편집합니다. 컬럼 규칙은 언제나 바꿀 수 있습니다. 테이블 규칙은 아래의 테이블 집합에 관한 절을
   참고하세요.
3. 삭제할 테이블 목록을 확인합니다. 테이블마다 다음이 표시됩니다.
   - 컬럼 변경. `+ c (NULL)`은 새로 제외하는 컬럼이고, `- c`는 더 이상 제외하지 않는 컬럼입니다.
   - 다시 읽을 행의 추정치: "~N rows re-read (estimate)".
   - 경고와 `ALTER` 문.
4. **Drop & reload** *table* 또는 **Drop & reload N tables**를 선택합니다. 대화 상자가 더 나오지 않고 바로
   다시 적재합니다.

제외 컬럼이 바뀌는 테이블이 없으면 아무것도 삭제하지 않습니다. 이때 버튼에는 **Save**라고 표시됩니다.

Change & reload는 Full Load 기록이 있고 CDC 스택이 없을 때 사용할 수 있습니다. 다음 경우에는 비활성화되며
팝업에 이유가 표시됩니다.

- Full Load가 실행 중이거나, 외래 키를 적용하는 중이거나, Cut over가 DEFAULT를 복원하는 중입니다. 끝날
  때까지 기다리세요.
- 앱이 다시 시작되었습니다. Connect 단계에서 연결을 다시 검증하세요.

### Full Load 후 테이블 집합 바꾸기 (Full load only)

테이블 목록에서 테이블을 체크하거나 해제하세요. Change & reload에서 테이블 규칙을 써도 됩니다. 실행 중인
다른 작업이 없고 CDC 스택도 없을 때 할 수 있습니다.

| 동작 | 일어나는 일 |
|---|---|
| **테이블 체크 해제** | Aurora DSQL에 그대로 남습니다. 이 마이그레이션은 더 이상 그 테이블을 적재하거나 검증하지 않습니다. 테이블 규칙으로 해제하면 그 테이블의 제외 컬럼 설정도 지워집니다. |
| **아직 적재하지 않은 테이블 체크** | Full Load 단계에 적재되지 않은 테이블 수가 표시됩니다. **Retry unfinished tables**를 선택해 그 테이블을 적재하세요. 이미 적재한 테이블은 그대로 유지됩니다. 도구가 요청하면 사전 점검을 다시 실행하세요. |
| **이미 적재한 테이블 체크** | 그대로 유지됩니다. 다시 적재하려면 **Reload specific tables**를 사용하세요. 규칙이 선택을 해제했던 테이블이라면, Change & reload를 실행하기 전까지 컬럼 규칙이 적용되지 않습니다. |

테이블을 추가한 뒤에는 다음을 하세요.

- **외래 키.** 테이블을 적재한 뒤 카드가 요청하면 외래 키를 다시 적용하세요. 이미 있는 키는 그대로 유지됩니다. 외래 키를 끝까지
  적용한 뒤 테이블의 체크만 해제했다면 다시 적용하지 않아도 됩니다.
- **Validation.** 테이블을 적재한 뒤 Validation을 다시 실행하세요. Cut over는 그때까지 기다립니다. **Objects
  to validate**에서 그 테이블의 칩을 끄면 기다리지 않습니다.

#### 나중에 CDC 유형으로 바꾸기

테이블의 체크를 해제하기만 했고 이 마이그레이션에서 CDC를 시작한 적이 없으면 유형을 바로 바꿀 수 있습니다.

테이블을 추가했거나, CDC를 시작한 뒤에 테이블 집합을 바꾸었다면 유형이 잠깁니다. 잠금을 풀려면 그 변경을
되돌리거나 다음 절차를 따르세요.

**테이블 집합을 바꾼 뒤 CDC 유형으로 바꾸려면**

1. **Drop & reload**로 **Re-run Full Load**를 실행합니다. 그러면 CDC가 새 워터마크에서 시작합니다. *Append*는
   쓰지 마세요. 이전 적재 이후 소스에서 일어난 update와 delete가 빠집니다.
2. 마이그레이션 유형을 바꿉니다.
3. 스트리밍한 적이 있는 CDC 스택이 남아 있으면 CDC 단계에서 **Delete CDC infrastructure**를 선택한 뒤 다시
   배포합니다. 그런 스택은 멈춘 위치에서만 이어 가며, 더 새로운 시작 지점에서 시작하지 못합니다.
4. Start CDC를 실행합니다.

### Full Load 후 테이블 집합 바꾸기 (Full load + CDC)

**CDC를 처음 시작하기 전까지** 마이그레이션할 테이블을 바꿀 수 있습니다.

- 테이블 목록에서 테이블을 체크하거나 해제합니다.
- CDC 스택이 없으면 Change & reload에서 테이블 규칙을 써도 됩니다.
- CDC only라면 먼저 마이그레이션 유형을 Full load + CDC로 바꿉니다.

CDC를 한 번 시작하면, 그 뒤에 멈추었더라도 테이블 집합은 고정됩니다. 바꾸려면 **Start over**를 사용하세요.

| 동작 | 일어나는 일 |
|---|---|
| **테이블 체크 해제** | Aurora DSQL에 그대로 남습니다. 이 마이그레이션은 더 이상 그 테이블을 적재하거나 캡처하거나 검증하지 않습니다. |
| **적재에 실패한 테이블 체크 해제** | 그 테이블 때문에 Full Load 단계가 막히지 않습니다. |
| **Full Load가 나누어 읽은 MySQL 테이블 체크 해제**(병렬 리더 사용) | CDC를 시작하기 전에 리더 하나로 다시 적재해야 해제할 수 있습니다. [§3.8](03-full-load.md#38-병렬-적재)을 참고하세요. |
| **적재하지 않은 테이블 체크** | 먼저 그 테이블을 적재하면 CDC가 이어서 캡처합니다. 아래 절차를 참고하세요. |
| **exclude table 규칙이 선택을 해제한 테이블 체크** | 거부되며 그 테이블에 잠금 아이콘이 표시됩니다. 대신 Change & reload에서 규칙을 지우세요. |
| **CDC 인프라를 배포한 뒤 테이블을 체크하거나 적재** | 그 테이블의 Kafka 토픽은 인프라의 기본 파티션 수를 사용합니다. |

테이블 목록이 잠기는 다른 이유도 있습니다.

| 이유 | 할 일 |
|---|---|
| 도구가 아직 CDC 상태를 읽고 있거나 다른 작업이 실행 중임 | 끝날 때까지 기다립니다. |
| CDC 상태를 읽을 수 없음 | CDC 단계에 표시된 AWS 접근 문제를 고치고 **Re-check CDC state**를 선택합니다. |
| CDC 인프라를 만들지 못함 | 먼저 CDC 단계에서 그 인프라를 삭제합니다. |

#### CDC를 시작하기 전에 테이블 추가하기

**Full Load가 적재하지 않은 테이블을 추가하려면**

1. 테이블 목록에서 테이블을 체크합니다.
2. 도구가 요청하면 사전 점검을 다시 실행합니다.
3. Full Load 단계에서 **Retry unfinished tables**를 선택합니다. 도구는 CDC가 그 테이블을 빈틈없이 캡처할 수
   있는지 확인한 뒤 적재합니다. 이미 적재한 테이블은 그대로 유지됩니다.
4. 테이블이 적재되지 않았으면 그 행에 표시된 이유를 읽고 고칩니다.
5. 모든 테이블이 적재되면 Start CDC를 실행합니다. 그때까지 Start CDC, Validation, Cut over는 기다립니다.

> [!WARNING]
> 그 테이블은 Aurora DSQL에서 비어 있어야 합니다. 행이 있으면 테이블을 삭제하고 다시 적재합니다.

**MySQL 소스**에서는 테이블이 다음 조건을 충족해야 합니다.

- Full Load 이후의 바이너리 로그가 남아 있어야 합니다.
- 테이블 정의가 Full Load 이후 바뀌지 않았어야 합니다.
- Full Load가 그 정의를 기록해 두었어야 합니다. 이전 버전의 도구로 적재했거나, 적재한 뒤에 그 테이블을
  변환했다면 기록이 없습니다.

정의가 바뀌었거나 기록이 없으면 **Drop & reload**로 **Re-run all tables**를 실행하거나, 테이블의 체크를
해제하세요.

**PostgreSQL 소스**에서는 테이블이 다음 조건을 충족해야 합니다.

- 소스 사용자가 그 테이블과 publication의 소유자여야 합니다.
- 테이블과 모든 파티션에 사용할 수 있는 `REPLICA IDENTITY`가 있어야 합니다.
  - `DEFAULT`: `DEFERRABLE`이 아닌 유효한 기본 키가 있어야 합니다.
  - `USING INDEX`: 유효한 고유 인덱스가 있어야 합니다.
  - `FULL`.
- 재키잉된 테이블, 즉 Schema Conversion에서 기본 키를 바꾼 테이블은 `FULL`이어야 합니다. PostgreSQL 18에서는
  생성 컬럼이 있는 재키잉된 테이블이 거부됩니다. Schema Conversion에서 **Keep source PK**로 되돌리세요
  ([6장](06-limitations.md#postgresql-관련-사항)).

도구는 이 테이블을 CDC의 publication에 추가합니다. 상속 자식 테이블은 추가하지 않습니다. 그런 다음 이미 열려
있는 트랜잭션이 끝나기를 기다렸다가 테이블을 복사합니다.

PostgreSQL에서 **Delete CDC infrastructure**를 실행했다면 publication이 없습니다. 이때는 **Drop & reload**로
**Re-run all tables**를 실행하세요.

**적재한 뒤**에는 다음을 확인하세요.

- **격리된 행이 없어야 CDC가 그 테이블을 캡처합니다.** 소스 값을 고치거나 컬럼을 제외한 뒤 다시 적재하세요.
  Change & reload는 이런 테이블을 삭제하지 않습니다. 컬럼 규칙만 저장하고, 다음 적재 때 적용합니다.
- **복사본에 이미 들어 있는 변경을 CDC가 다시 적용할 수 있습니다.** 그래도 결국 테이블은 소스와 같아집니다.
  고유 인덱스에서 잠깐 충돌하는 변경은 dead letter가 될 수 있습니다. 그러면 Cut over는 CHECKSUM 검증을
  기다립니다.

**전체 테이블을 다시 적재하려면** 대신 **Drop & reload**로 **Re-run Full Load**를 실행하세요. CDC는 새
워터마크에서 시작합니다. *Append*는 이전에 적재한 행을 그대로 두므로 쓰지 마세요. PostgreSQL에서는 이 실행이
추가하는 모든 테이블에 위의 `REPLICA IDENTITY` 조건이 적용됩니다.

#### CDC가 캡처할 수 없는 테이블

다음 테이블은 적재할 수 있지만, 선택되어 있는 동안에는 CDC가 시작을 거부합니다. Full Load 단계가 적재하기
전에 경고합니다.

이런 테이블은 여기서 체크를 해제할 수 있습니다. 다만 Full Load가 나누어 읽은 테이블은 해제할 수 없습니다.
체크를 해제한 테이블은 적재된 상태 그대로 Aurora DSQL에 남습니다. 그 테이블에 대한 쓰기가 멈춘 뒤 Full load
only 마이그레이션으로 다시 복사하세요.

| 테이블 | CDC의 동작 | 할 일 |
|---|---|---|
| **CDC 파이프라인 하나가 캡처할 수 있는 수보다 많은 테이블**(약 80–160개, [6장](06-limitations.md#62-마이그레이션-프로세스-한계) 참고) | Deploy CDC infrastructure와 Start CDC가 캡처를 거부합니다. | 나머지가 한도 안에 들 때까지 테이블의 체크를 해제합니다. |
| **CDC가 스트리밍할 수 없는 이름의 테이블**. 공백이나 `$`가 있는 이름이 그 예입니다([6장](06-limitations.md#62-마이그레이션-프로세스-한계) 참고). | Deploy CDC infrastructure와 Start CDC가 그 테이블을 거부합니다. | 체크를 해제합니다. 이름에 `.`이 있으면 표 아래의 설명을 참고하세요. |
| **0.1.592 이전 버전이 배포한 CDC 인프라에서, `inet`, `cidr`, `macaddr`, `macaddr8` 컬럼이 있는 PostgreSQL 테이블**([6장](06-limitations.md#postgresql-관련-사항) 참고) | Start CDC와 Retry CDC가 캡처를 거부합니다(*This CDC infrastructure cannot stream network-address columns*). | **Delete CDC infrastructure**를 실행하고 다시 배포합니다. 적재한 뒤라면 [대가가 있습니다](#삭제-후-다시-cdc-시작). 또는 테이블의 체크를 해제하거나 그 컬럼을 제외합니다. |

이름에 `.`이 있으면 다음과 같이 하세요.

- **테이블 이름에 있을 때.** 버전 0.1.589 이상이 배포한 CDC 인프라에서는 테이블 이름의 `.`이 문제가 되지
  않습니다. 더 오래된 인프라라면 삭제하고 다시 배포하세요.
- **두 이름이 `.`과 `_`만 다를 때.** `v2.users`와 `v2_users`가 그 예입니다. 둘 중 한 테이블의 체크를
  해제하세요.
- **데이터베이스나 스키마 이름에 있을 때.** 데이터베이스나 스키마 이름의 `.`은 적재를 포함한 모든 단계에서
  지원하지 않습니다.

### 격리 또는 dead letter에서

어떤 컬럼을 제외해야 하는지는 데이터가 이동한 뒤에야 알게 되는 경우가 많습니다. 두 버튼이 규칙을 미리 채운
상태로 팝업을 엽니다.

**격리된 행의 원인이 된 컬럼을 제외하려면**

1. Full Load 단계의 해당 테이블에서 **Exclude column & reload**를 선택합니다. 격리 사유에 나온 컬럼마다
   `exclude` 줄이 하나씩 들어간 상태로 Change & reload가 열립니다. 이 줄들은 아직 저장되지 않았습니다.
2. 추가된 줄이 없으면 데이터베이스가 컬럼 이름을 알려 주지 않은 것입니다. **Oversized-LOB candidates**
   섹션에서 **+ add rule**로 컬럼을 고르세요.
3. 팝업이 **Go to L5**처럼 `include` 줄을 가리키면 그 줄을 고치거나 지웁니다.
4. 다시 적재하도록 확인합니다. CDC가 아직 캡처하지 않는 테이블이라면 **Save**를 선택한 뒤 **Retry unfinished
   tables**로 적재합니다.

CDC 스택이 아직 제외 설정을 잠그고 있으면 팝업은 읽기 전용으로 열립니다. 이때 규칙은
[대기 중인 줄](#대기-중인-줄)로 보관됩니다.

기본 키처럼 제외할 수 없는 컬럼이라면 Schema Conversion에서 그 값을 담을 수 있는 타입을 지정하세요. 그런 다음
테이블을 다시 적재합니다.

**Dead letter의 원인이 된 컬럼을 제외하려면**

1. CDC 단계의 dead letter 목록에서 **Exclude column…** 버튼을 선택합니다. 도구가 규칙을
   [대기 중인 줄](#대기-중인-줄)로 기록하고 팝업을 엽니다.
2. [CDC 스택이 있을 때 제외 설정 바꾸기](#cdc-스택이-있을-때-제외-설정-바꾸기)를 따릅니다. Full Load를 실행한
   적이 없으면 [집합이 잠기는 이유](#집합이-잠기는-이유)의 "Full Load를 실행한 적이 없음" 행을 따릅니다.

#### 대기 중인 줄

**대기 중인 줄**(pending line)은 규칙을 다시 편집할 수 있을 때까지 기다리는 규칙입니다. 그 자체로는 아무것도
제외하지 않습니다. 읽기 전용 팝업에는 다음과 같이 표시됩니다.

```
Pending: "exclude ..." (from ...) will be added when the rules can be edited again.
```

규칙을 다시 편집할 수 있게 되면 이 줄이 편집기에 나타납니다. 저장하면 효과가 생깁니다.

## 13.8 CDC 캡처 목록

캡처 목록은 CDC가 소스를 읽을 때 빼는 컬럼의 목록입니다. 그래서 제외한 컬럼은 변경 스트림에 아예 들어가지
않습니다. 목록에는 CDC가 캡처하는 테이블의 컬럼만 들어갑니다. Aurora DSQL이 계산하는 생성 컬럼도 포함됩니다.

도구는 이 목록을 `ColumnExcludeList` 파라미터로 CDC 스택에 전달합니다.

목록은 다음 위치에서 볼 수 있습니다.

- **팝업**: **CDC capture list (B of 4,096 bytes)**.
- **Deploy CDC infrastructure 대화 상자**: "Excluded: N tables, M columns. They are fixed once deployed:
  changing them later needs Delete CDC infrastructure."
- **CDC 단계**: **What CDC receives**. 배포된 목록과 세션의 목록이 다르면 둘 다 보여 줍니다.

이름에 `.`이 있으면 두 컬럼의 전체 이름이 같아질 수 있습니다. 예를 들어 `a.b.c`는 테이블 `a.b`의 컬럼
`c`일 수도 있고, 테이블 `a`의 컬럼 `b.c`일 수도 있습니다. CDC는 둘을 구분하지 못하므로 하나를 제외하면 다른
하나도 빠집니다. Deploy CDC infrastructure와 Start CDC가 이를 경고합니다. 한 컬럼의 이름을 바꾸거나 둘 다
제외하세요.

### 4,096바이트 한도

CloudFormation은 파라미터 값 하나를 4,096바이트로 제한합니다.

| 원인 | 영향 | 할 일 |
|---|---|---|
| 제외한 컬럼이 너무 많음 | **Save**, Deploy CDC infrastructure, Start CDC가 막힙니다. Full load + CDC에서는 Start Full Load도 막힙니다. | CDC가 캡처하는 테이블에서 제외하는 컬럼을 줄입니다. |
| 생성 컬럼만으로 한도를 넘음 | Deploy CDC infrastructure와 Start CDC가 거부합니다. Save와 Start Full Load는 그대로 동작합니다. | 캡처하는 테이블을 줄이거나 Full load only를 사용합니다. |

### 소스가 추가하거나 이름을 바꾼 컬럼

목록에는 규칙을 저장한 시점의 컬럼 이름이 들어 있습니다. 그래서 다음 경우에는 CDC가 그 컬럼을 캡처합니다.

- 소스가 규칙과 일치하는 컬럼을 추가했습니다.
- 소스가 제외한 컬럼의 이름을 바꾸었습니다.

그러면 그 컬럼이 들어 있는 insert와 update가 모두 dead letter가 됩니다(42703). **Fix target schema…** 버튼은
그 컬럼을 추가하지 않습니다. 추가하면 규칙으로 막은 데이터가 복사되기 때문입니다.

**컬럼을 계속 빼 두려면**

1. **Stop CDC**를 선택한 뒤 **Delete CDC infrastructure**를 선택합니다.
2. 규칙이 그 컬럼을 볼 수 있도록 Evaluation 단계를 다시 실행합니다.
3. 이름이 바뀐 컬럼이라면 새 이름과 일치하도록 규칙을 바꿉니다. 와일드카드는 다른 테이블과 여전히 일치하면
   오류를 내지 않으므로 직접 확인하세요.
4. Full load + CDC에서 이름이 바뀐 컬럼이라면 Aurora DSQL에서 이전 컬럼을 삭제합니다
   (`ALTER TABLE … DROP COLUMN …`). 대화 상자가 그 SQL 문을 보여 줍니다. 이전 컬럼에는 NULL이나 규칙으로 막은
   값만 있습니다.
5. 규칙을 저장합니다. Full load + CDC라면 [Change & reload](#change--reload)를 사용합니다. 그러면 Aurora
   DSQL에 그 컬럼이 NULL로 만들어집니다.
6. 다시 배포하고 Start CDC를 실행합니다([삭제 후 다시 CDC 시작](#삭제-후-다시-cdc-시작)).

새 컬럼을 복제하고 싶다면 같은 단계를 따르되, 규칙이 그 컬럼과 일치하지 않도록 바꾸세요.

### 컬럼을 제외하는 스택에 attach하기

새 세션은 컬럼을 제외하는 CDC 스택에 attach할 수 있습니다. 그러면 도구가 그 컬럼들을 규칙에 추가하고
`# adopted from <stack>`으로 표시합니다. 목록을 정확히 읽을 수 있을 때만 이렇게 합니다.

스트리밍한 적이 있는 스택과 세션의 제외 설정이 다르면 Start CDC와 Retry CDC가 실행을 거부합니다. Full load +
CDC에서는 Start Full Load도 거부합니다. 메시지에 양쪽 설정이 모두 나옵니다.

## 13.9 Validation과 Cut over

### Validation이 제외 컬럼이 NULL임을 증명합니다

Validation은 Aurora DSQL에서 테이블의 행을 세면서, 제외한 컬럼에 값이 있는 행도 함께 셉니다. 테이블별
**Excluded** 열에 `NULL` 또는 `N non-NULL`이 표시됩니다. 이 점검이 실패하면 결과는 *Not determined*가 되고,
테이블의 판정은 바뀌지 않습니다.

제외한 컬럼에 값이 있을 때의 의미는 마이그레이션에 따라 다릅니다.

| 마이그레이션 | 결과 | 할 일 |
|---|---|---|
| Full Load를 실행함 | 테이블이 **일치하지 않음**으로 판정되고 cut over가 차단됩니다: "Excluded columns hold values: reload those tables with Drop & reload". | 테이블을 **Drop & reload**로 다시 적재합니다. 아래 첫 번째 절차를 참고하세요. |
| 이미 행이 있던 타깃에 CDC only를 실행함 | 경고만 나옵니다: "Excluded columns hold values from before CDC started". | 값을 남겨도 되면 할 일이 없습니다. 그렇지 않으면 아래 두 번째 절차를 참고하세요. |

**Full Load 뒤에 남은 값을 지우려면**

1. Full Load의 작업 기록이 없어졌으면 이 절차 대신 **Start over**를 사용합니다.
2. CDC가 스트리밍 중이면 **Stop CDC**를 선택합니다.
3. CDC only라면 마이그레이션 유형을 Full load + CDC로 바꿉니다.
4. 테이블을 **Drop & reload**로 다시 적재합니다. *Append*를 쓰면 값이 그대로 남습니다.

**CDC를 시작하기 전부터 있던 값을 지우려면**

1. CDC 인프라를 삭제하고 다시 배포합니다.
2. 마이그레이션 유형을 Full load + CDC로 바꿉니다.
3. 그 테이블을 **Drop & reload**로 지정해 Full Load를 실행한 뒤 Start CDC를 실행합니다.

### 제거된 DEFAULT 복원

Cut over 단계는 **Excluded-column DEFAULTs restored: n of m**과 실제로 실행될 SQL 문을 보여 줍니다. 예:

```sql
ALTER TABLE "shop"."users" ALTER COLUMN "status" SET DEFAULT ('active'::text)
```

**DEFAULT를 복원하려면**

1. CDC 마이그레이션이라면 소스 쓰기를 멈추고 CDC가 남은 변경을 모두 적용할 때까지 기다립니다.
2. "I have frozen source writes, both CDC connectors are running, and CDC has drained"를
   체크합니다. 도구가 대신 확인해 주지 않으므로 실제로 그럴 때만 체크하세요.
3. **Restore DEFAULTs**를 선택합니다.
4. **Needs your decision** 아래에 남은 컬럼마다 이유를 읽습니다. **Restore**를 선택하거나, 버튼이 없으면
   표시된 SQL 문을 직접 실행합니다.

> [!WARNING]
> 마지막 Start CDC를 실행하고 CDC가 남은 변경을 모두 적용한 뒤에만 복원하세요. 커넥터가 아직 행을 복사하거나
> 재생하는 중이면 그 행에 NULL 대신 DEFAULT 값이 들어갑니다.

다음을 고려하세요.

- **복원한 DEFAULT는 새 행에만 적용됩니다.** 마이그레이션된 행은 NULL로 남습니다.
- **NOT NULL은 복원되지 않습니다.** NULL을 허용하는 상태로 남는 컬럼이 이 단계에 나열됩니다.
- **직접 결정해야 하는 DEFAULT도 있습니다.** 다음이 그 예입니다.
  - 컬럼을 더 이상 제외하지 않습니다.
  - 테이블이 더 이상 선택되어 있지 않습니다.
  - Schema Conversion에서 테이블의 DDL이 바뀌었습니다.
- **그 사이 누군가 바꾼 DEFAULT는 그대로 둡니다.**
- **복원하지 않고도 cut over할 수 있습니다.** "I've cut over to DSQL" 위의 경고가 이를 알려 줍니다.
- **Full Load, Start CDC, 스택 변경이 진행 중이면 복원이 실행되지 않습니다.**
- **Start CDC를 실행할 때마다 확인란이 해제됩니다.** 복원하기 전에 다시 체크하세요.

제거된 DEFAULT의 기록을 읽을 수 없으면 **Check again**을 선택하세요.

## 13.10 한계

- **규칙에 쓸 수 없는 이름이 있습니다.** 이름에 `:`가 있는 테이블의 컬럼은 제외할 수 없고, 줄바꿈이 들어간
  이름은 규칙으로 쓸 수 없습니다. 대신 테이블 전체를 제외하세요.
- **CDC가 스트리밍 중인 테이블을 변경하면 CDC가 잠시 느려집니다.** DEFAULT를 복원한 뒤, CDC는 그 테이블의
  다음 배치를 한 행씩 씁니다. 행이 없어지거나 dead letter가 되지는 않습니다.
- **컬럼 제외는 MySQL 소스(Aurora MySQL 8.0.42)에서만 라이브로 테스트했습니다.** 다음 경우에는 먼저 테이블
  하나로 시험하고, Validation이 제외한 컬럼을 NULL로 보고하는지 확인하세요.
  - 소스가 PostgreSQL입니다.
  - 이름에 `.`이나 쉼표가 있거나, 이름의 앞이나 뒤에 공백이 있습니다.

---

| ← 이전 | 다음 → |
| :--- | ---: |
| [부록: 성능 테스트 결과](12-performance-test-results.md) | [사용자 매뉴얼](README.md) |
