# Aurora DSQL Migration Toolkit — 사용자 매뉴얼 (한국어)

_언어: [English](../en/README.md) | **한국어** | [日本語](../ja/README.md)_

Aurora DSQL Migration Toolkit은 Amazon RDS 또는 Aurora의 **MySQL이나 PostgreSQL** 데이터베이스를 **Amazon
Aurora DSQL**로 마이그레이션하는 웹 도구입니다. 스키마를 점검해 변환하고, 데이터를 복사하고, 양쪽을 비교하고, cut
over까지 안내합니다. 이 매뉴얼은 마이그레이션을 실행하는 데이터베이스 엔지니어를 위한 것입니다. Aurora DSQL을
몰라도 읽을 수 있습니다.

**[시작하기 전에](00-before-you-begin.md)부터 읽으세요.** 미리 알아 둘 것과 결정할 것을 모은 체크리스트입니다.
아직 도구를 실행하지 않았다면, 로컬에서 실행하는 방법은 [설정](01-setup.md)에, AWS에서 실행하는 방법은
[배포 가이드](../../../deploy/DEPLOYMENT.ko.md)에 있습니다. 아키텍처는
[최상위 README](../../../README.ko.md)를 보세요.

**이 페이지의 내용**

- [마이그레이션 흐름](#마이그레이션-흐름)
- [매뉴얼 목차](#매뉴얼-목차)
- [Aurora DSQL과 MySQL·PostgreSQL의 차이](#aurora-dsql과-mysqlpostgresql의-차이)
- [도구가 소스에서 바꾸는 것](#도구가-소스에서-바꾸는-것)
- [표기 규칙](#표기-규칙)

## 마이그레이션 흐름

먼저 **Connect** 화면에서 소스와 타깃을 입력합니다. 그런 다음 다섯 단계를 차례로 진행합니다.

1. **Evaluation**: 그대로 옮길 수 있는 것, 결정이 필요한 것, 마이그레이션을 막는 것을 확인합니다.
2. **Schema Conversion**: 변환된 테이블 정의를 검토하고 Aurora DSQL에 적용합니다.
3. **Data Migration**: **Full Load**로 행을 복사합니다. 필요하면 **CDC**(change data capture, 변경 데이터
   캡처)도 함께 씁니다. 애플리케이션이 소스에 계속 쓰는 동안 CDC가 그 변경을 Aurora DSQL에 반영합니다.
4. **Validation**: 소스와 Aurora DSQL을 비교합니다.
5. **Cut over**: 애플리케이션을 Aurora DSQL로 전환합니다. 도구가 순서를 보여 주고, 전환은 직접 합니다.

## 매뉴얼 목차

하려는 일에 맞춰 장을 고르세요.

**마이그레이션 계획과 실행**

| 장 | 내용 |
|---|---|
| [0. 시작하기 전에](00-before-you-begin.md) | 가장 먼저 읽을 체크리스트와 마이그레이션 유형을 고르는 방법 |
| [1. 설정](01-setup.md) | 도구를 실행하고, 소스와 타깃에 연결하고, CDC를 위해 소스를 준비하기 |
| [2. Evaluation과 Schema Conversion](02-evaluation-and-schema-conversion.md) | 리포트를 읽고, 스키마를 변환하고, 데이터 타입과 항목을 찾아보기 |
| [3. Full Load](03-full-load.md) | 행을 복사하고, 다시 적재하고, 적재되지 않은 행을 해결하기 |
| [4. CDC와 DSQL 제약](04-cdc-and-dsql-constraints.md) | CDC를 시작하고, 지켜보고, 멈추기. dead letter와 소스 스키마 변경에 대처하기 |
| [5. Validation](05-validation.md) | 양쪽을 비교하고, 판정을 읽고, 불일치를 복구하기 |
| [10. Cut over](10-cut-over.md) | 준비하고, 애플리케이션을 전환하고, 롤백하기 |

**필요할 때 찾아보기**

| 장 | 내용 |
|---|---|
| [6. 한계](06-limitations.md) | Aurora DSQL, 마이그레이션, 배포의 한계와 각각의 대처 방법 |
| [7. 성능과 튜닝](07-performance-and-tuning.md) | 적재, Validation, CDC를 더 빠르게 하고 소스의 부하를 제한하기 |
| [8. 테스트 및 검증](08-testing-and-verification.md) | 데이터에 생길 수 있는 문제와 그것을 확인하는 곳 |
| [9. Query Converter와 AI DBA](09-query-validation.md) | 선택 사항. 소스의 쿼리 하나를 Aurora DSQL로 변환하고, 테스트하고, AI로 튜닝하기 |
| [11. 고객 FAQ](11-customer-faq.md) | 자주 묻는 질문과 짧은 답 |
| [12. 부록: 성능 테스트 결과](12-performance-test-results.md) | 측정한 Full Load와 CDC 처리량 |
| [13. 테이블과 컬럼 제외](13-excluding-tables-and-columns.md) | 테이블이나 컬럼을 마이그레이션에서 빼기 |

## Aurora DSQL과 MySQL·PostgreSQL의 차이

Aurora DSQL은 PostgreSQL과 호환되는 분산 데이터베이스입니다. Aurora MySQL이나 Aurora PostgreSQL 자리에 그대로
바꿔 끼울 수는 없습니다. MySQL 소스는 데이터 타입과 SQL을 변환해야 합니다. PostgreSQL 소스는 바꿀 것이 더 적지만,
같은 한계가 적용됩니다. 주요 차이는 다음 표와 같습니다.

| 항목 | Aurora DSQL에서는 |
|---|---|
| 로그인 | 수명이 짧은 AWS Identity and Access Management(IAM) 토큰을 씁니다. 비밀번호가 없습니다. |
| 동시 쓰기 | 낙관적 동시성 제어를 씁니다. 충돌한 트랜잭션은 `40001`로 실패하고, 애플리케이션이 재시도합니다. |
| 크기 한도 | 트랜잭션당 3,000행, 값당 1 MiB입니다. |
| 외래 키 | 지원합니다. 도구가 마이그레이션합니다. |
| 트리거, 함수, 프로시저 | 지원합니다. 도구가 마이그레이션하지 않으므로 다시 만들어야 합니다. |
| PL/pgSQL | `EXCEPTION` 블록과 명시적 커서가 없습니다. |
| 예약 이벤트 | 지원하지 않습니다. |

전체 목록은 [6장](06-limitations.md)에 있습니다.

## 도구가 소스에서 바꾸는 것

도구는 소스의 데이터를 절대 바꾸지 않습니다. **Full load only** 마이그레이션은 읽기만 합니다. CDC를 쓰면
소스에서 몇 가지 SQL 문을 실행해야 합니다. MySQL에서는 `FLUSH BINARY LOGS`를 한 번 실행할 수 있으며, `RELOAD`
권한이 필요합니다. PostgreSQL에서는 복제 슬롯과 publication을 만들고, 경우에 따라 `REPLICA IDENTITY`를
바꿉니다.

자세한 내용은 [§1.1](01-setup.md#11-사전-요구사항)을 보세요.

## 표기 규칙

- **Start Full Load**처럼 **굵은 글씨**는 화면에 있는 버튼이나 항목의 이름입니다.
- *기울임꼴*은 화면에 나오는 메시지나 긴 문구입니다.
- `코드`는 직접 입력하는 것이거나, 데이터베이스나 AWS에 있는 이름입니다.
- §10.3 같은 표기는 절 번호입니다. 앞의 숫자가 장입니다.
- "소스"는 MySQL 또는 PostgreSQL 데이터베이스이고, "타깃"은 Aurora DSQL 클러스터입니다.
