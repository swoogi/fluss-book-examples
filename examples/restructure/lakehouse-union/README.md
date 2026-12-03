# Lakehouse 통합 조회 (#143)

이 내부 예제는 주문 두 건의 최초 상태를 Paimon에 계층화해 고정한 뒤, Fluss Primary Key
Table에 새 상태를 기록한다. 계층화 작업이 멈춘 동안 고정 레이크 행과 Flink SQL의 최신
통합 조회를 전체 필드로 비교하고, 계층화를 다시 시작한 뒤 레이크가 따라오는지 확인한다.
기준 입력은 `book-orders-v1`이다. 2026-10-01에 Fluss 1.0.0·Flink 2.3.0·Paimon 2.0.0으로
전체 회귀를 실행했으며 저자 검토는 대기 중이다.

**학습 목표**

- 고정된 Paimon snapshot에 남은 과거 현재 행과 Fluss에 새로 반영된 최신 현재 행을 구별한다.
- snapshot ID가 유지되는 구간에서 lake rows와 기본 Fluss 카탈로그의 Union Read 결과를 비교한다.
- 계층화를 다시 시작한 뒤 Paimon 행이 최신 SQL 결과를 따라오는지 확인한다.

**실습 준비**

- SQL, Flink Table SQL, Docker Compose와 Fluss PK Table의 기본을 알아야 한다.
- Apache Fluss 1.0.0, Flink 2.3.0, Java 17, Paimon 2.0.0, Docker Compose v2가 필요하다.
- `docker compose build jobmanager`가 Maven Central에서 고정 checksum을 가진 JAR을 내려받으므로 인터넷 연결이 필요하다.
- 이 시험은 한 Docker 호스트의 공유 named volume을 사용한다. 여러 호스트나 S3 호환 저장소의 접근을 확인하지 않는다.
- #132 fixture의 e1/e2/e3/e4 행을 사용한다. 새 생성기나 별도 보조 처리 코드는 없다.

호스트에는 Docker Compose·Bash·Python 3·curl·rg가 필요하다.
Python은 표준 라이브러리로 상태·스냅샷·SQL 출력만 관찰하며 별도 Python SDK는 설치하지 않는다.
Java 관찰기는 이미지 빌드 단계에서 컴파일하므로 호스트 JDK는 필요하지 않다.

## 구성과 의존성

Fluss CoordinatorServer·Flink JobManager·TaskManager가 Paimon warehouse `/warehouse/paimon`과 Fluss
offset 경로 `/remote-data`를 같은 named volume 경로로 읽는다. TabletServer는
Fluss 데이터·로그 경로 `/remote-data`에 접근하며 warehouse를 mount하지 않는다. Fluss 1.0.0은 lake offset
metadata 경로를 정할 때 `remote.data.dir` 단수 옵션을 사용하므로 Compose는 단수·복수
설정을 모두 `file:///remote-data`로 맞춘다. 이 구성은 단일 호스트 파일 경로에 의존하며
운영 권한·HA 설정이 아니다.

| 위치 | 의존성 |
|---|---|
| Flink `lib` | `fluss-flink-2.3-1.0.0.jar`, `fluss-lake-paimon-1.0.0.jar`, `paimon-bundle-2.0.0.jar`, `hadoop-apache-3.3.5-2.jar` |
| Flink `opt` | `fluss-flink-tiering-1.0.0.jar` |
| Fluss image | `apache/fluss:1.0.0`의 Paimon lake plugin과 bundle |
| 읽기 전용 lake 관찰기 | Java 17로 컴파일한 Paimon public API reader. 테이블 생성·입력·갱신은 수행하지 않음 |

각 다운로드 URL과 SHA256은 `artifacts.json`, image tag·digest는 `Dockerfile.flink`와
Compose에 고정했다. Paimon 2.0의 Flink 2.3 엔진 JAR은 이 classpath에 없다. 따라서
`orders_latest$lake` SQL은 성공 경로로 쓰지 않는다. Java 관찰기는 Paimon 테이블의 실제
행만 읽고, 입력과 최신 통합 조회는 Flink SQL이 담당한다. 성공한 `$lake` SQL을 가정하지 않는다.

## 고정 입력과 기대 행

`orders_latest`는 [주문 계약](../order-contract/)의 현재 행 7개 필드를 쓰는 Fluss PK
Table이다. 주문 ID가 PK다. 첫 SQL 입력은 e1/e2 상태를 넣고, 두 번째 SQL 입력은 같은 키에
e3/e4 상태를 upsert한다. event history table이나 이력 처리를 시험하는 단계는 아니다.

| 단계 | Paimon에 기대하는 전체 현재 행 |
|---|---|
| e1/e2 계층화 뒤 | `ord-00000001 · cus-000001 · created · 15000.00 · e1 · v1 · 2026-10-01T00:00:01Z`<br>`ord-00000002 · cus-000002 · created · 18000.00 · e2 · v1 · 2026-10-01T00:00:02Z` |
| tiering 취소 중 e3/e4 뒤 | 위의 e1/e2 행 그대로 유지 |
| tiering 재시작 뒤 | `ord-00000001 · cus-000001 · paid · 15000.00 · e3 · v2 · 2026-10-01T00:00:03Z`<br>`ord-00000002 · cus-000002 · cancelled · 18000.00 · e4 · v2 · 2026-10-01T00:00:04Z` |

`expected/frozen.rows`와 `expected/latest.rows`는 위 전체 행의 고정 비교값이다. 합계와 행
수만으로 상태·version·event ID를 대신하지 않는다. SQL의 기본 테이블 조회 결과와
Java Paimon 관찰 결과가 역할별 비교 자료다.

## 단계별 실행

처음부터 실행할 때 저장소 루트에서 시작한다. 각 SQL 파일은 상태를 변경할 수 있다. `observe-*`
명령은 주문 행과 계층화 작업을 그대로 유지한다. `observe-union.sh`는 읽기용 Flink 배치 작업을 제출한다. `start-tiering.sh`와 `cancel-tiering.sh`는 Flink 작업 상태를 바꾼다.

```bash
cd examples/restructure/lakehouse-union
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
docker compose build jobmanager
./start.sh
./wait-for-flink.py --timeout 90
./run-sql.sh 01-setup.sql
./run-sql.sh 02-write-initial.sql
./start-tiering.sh
```

`start-tiering.sh`의 출력에서 Flink job ID를 복사한다. RUNNING 상태와 Paimon 실제 행이
나타나는 것을 제한 시간 안에 기다린다. snapshot metadata에는 Paimon snapshot ID와
`fluss-offsets` URI가 포함되고, 같은 경로에서 offset 파일의 실제 내용도 출력된다.

```bash
./wait-for-job-state.py JOB_ID RUNNING --timeout 180
./wait-for-rows.sh expected/frozen.rows 180
./observe-union.sh
./observe-metadata.sh
./cancel-tiering.sh JOB_ID
./observe-metadata.sh
./observe-lake.sh
```

`cancel-tiering.sh`는 요청을 보낸 뒤 최대 60초 동안 해당 작업이 CANCELED가 되는지
확인한다. 취소 뒤 metadata와 레이크 행을 다시 읽어 snapshot ID와 e1/e2 전체 행이
고정됐는지 기록한다. 이후 SQL로 e3/e4를 넣는다.

```bash
./run-sql.sh 04-write-updates.sql
./observe-union.sh
./observe-lake.sh
./observe-metadata.sh
```

이 구간에서는 SQL Union Read가 e3/e4를 반환하고, Java lake 관찰은 e1/e2를 반환해야 한다.
metadata의 snapshot ID도 취소 직후와 같아야 한다. tiering을 다시 시작하고, 같은 최신
행이 Paimon에 나타나도록 조건 대기한다.

```bash
./start-tiering.sh
./wait-for-job-state.py JOB_ID RUNNING --timeout 180
./wait-for-rows.sh expected/latest.rows 180
./observe-union.sh
./observe-metadata.sh
```

재시작한 작업의 새 JOB_ID를 사용한다. 단계별 최대 대기 기준은 Flink 준비 90초, 작업 상태
180초, 마지막 조회를 포함한 Paimon 행 확인 180초, SQL Client 명령 120초, Java 관찰 60초다. 이는 관찰 명령의
시간 제한이며 계층화 지연 또는 운영 SLA를 뜻하지 않는다. tiering 중지/재시작을 수동으로
수행하는 순서와 실행 중에 독자가 기다리는 시간은 구분한다.

전체 회귀는 별도 진입점에서 동일한 SQL·관찰 명령을 재사용한다. 앞의 수동 실습이
끝난 뒤 결과와 로그를 저장하고 `cleanup.sh`로 정리한 빈 환경에서 실행한다.
회귀에는 비어 있는 결과 폴더가 필요하다. 이전 기록이 있으면 파일을 쓰기 전에 종료한다. 기존 장 전용 컨테이너가 있어도 회귀는 실패한다. 회귀는 전용 volume을 생성하며
완료 뒤 컨테이너 로그를 호스트에 저장하며 환경은 남긴다. 결과를 확인한 뒤
아래 `cleanup.sh`를 실행한다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
./run-smoke.sh "$smoke_dir"
```

전체 회귀는 초기 snapshot 이후 CANCELED, 중지 중 snapshot 불변, 최신 SQL 행, 재시작 후
최신 lake 행과 snapshot 전진을 확인했다. 실행 결과는 명령에 지정한 경로에 저장된다.

## 제어·관찰 구분과 오류 해석

| 명령 | 역할 |
|---|---|
| `run-sql.sh 01-setup.sql`, `02-write-initial.sql`, `04-write-updates.sql` | 테이블 생성·입력·PK 갱신 |
| `start-tiering.sh`, `cancel-tiering.sh` | tiering 작업 제출·취소 |
| `wait-for-*`, `observe-union.sh`, `observe-lake.sh`, `observe-metadata.sh` | 상태·SQL 결과·Paimon 행·snapshot·offset 메타데이터 조회 |
| `run-smoke.sh` | 위 핵심 명령을 호출하는 전체 회귀 제어 경로 |
| `save-logs.sh`, `cleanup.sh` | 호스트 로그 보존·실습 자원 정리 |

- Lake rows가 없으면 Flink SQL Client가 아니라 tiering job 상태, warehouse 경로 공유와 snapshot을 먼저 관찰한다.
- `FileNotFoundException`으로 offset 파일을 읽지 못하면 snapshot의 `fluss-offsets` URI와 `/remote-data`를 읽는 컨테이너 mount를 대조한다.
- `$lake` 쿼리의 `FlinkFileIOLoader` 오류는 이 Flink 2.3 classpath에 Paimon 2.0 engine JAR이 없다는 뜻이다. 다른 Flink 버전용 Paimon 엔진 JAR을 추가해 대체하지 않는다.
- Paimon schema, snapshot JSON, offset sidecar는 이 관찰 환경의 내부 증거다. 단독으로 Fluss의 전 데이터 보존, offset 관계의 전역 순서, exactly-once 또는 삭제 후 과거 가용성을 보장하지 않는다.

## 로그 저장과 정리

필요한 SQL 결과·snapshot·offset 내용과 컨테이너 로그를 호스트에 보존한 뒤 전용 환경을
정리한다. JOB_ID는 재개한 계층화 작업의 ID를 사용한다.
`cleanup.sh`는 장 전용 컨테이너·network·named volume을 삭제한다. 재실습은 빈
환경에서 처음부터 시작한다.

```bash
./cancel-tiering.sh JOB_ID
./save-logs.sh "$run_dir/containers.log"
./cleanup.sh
```

## 상태와 미검증 항목

- 전체 회귀에서 신규 SQL의 TIMESTAMP_LTZ 출력 형식, Fluss PK upsert, Paimon Java reader,
  snapshot offset 관찰, Compose 이미지와 제한 시간 조건을 실행했다.
- 최초 이미지 빌드는 Flink 실행 이미지에 `javac`가 없어 실패(exit 127)했다. digest를 고정한
  Temurin 17 빌드 단계를 추가해 이미지를 빌드한 뒤 전체 회귀를 완료했다. 최초 실패는 제품
  동작 회귀가 아니라 빌드 도구 누락이었다.
- 저자 검토는 대기 중이다. local shared-filesystem 단일 Docker 호스트 이외의 경로, S3,
  TTL/retention 후 레이크 단독 과거 읽기, 장애복구, exactly-once, 운영 권한·성능은 검증 범위 밖이다.
- `table.datalake.freshness=30s`는 #133 최소 실험의 lab-only 설정을 이어받은 값이다. 기본값은 3분이며 이 설정으로 반영 SLA를 주장하지 않는다.
