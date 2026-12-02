# Partition·Bucket·Tablet과 열 선택 관찰

이 예제는 날짜가 다른 두 Partition에 같은 주문 키를 넣고, 실제 행이 어느 Bucket에
저장되는지 읽는다. 두 TabletServer의 leader 로그와 로컬 디렉터리를 함께 확인한 뒤,
세 열만 읽는 SQL의 실행 계획과 결과를 전체 행 읽기와 비교한다. 입력은 한 번의
`INSERT VALUES`로 끝나며 조회는 유한한 batch 읽기다.

**학습 목표**

- `event_day` Partition과 `order_id` Bucket key의 역할을 구분한다.
- 서버가 돌려준 Bucket별 행과 offset을 연결하고, offset의 범위가
  Partition·Bucket 조합임을 확인한다.
- Bucket 배치와 TabletServer의 leader 할당을 서로 다른 관찰값으로 설명한다.
- Partition 조건과 세 열 선택이 실행 계획 및 결과에 어떻게 표시되는지 비교한다.

**실습 준비**

SQL의 `CREATE TABLE`·`INSERT`·`SELECT`와 Docker Compose 사용법이 필요하다.
실습 위치는 `examples/restructure/storage-layout/`다. Fluss 1.0.0·Flink 2.3.0·
Java 17을 사용한다. 호스트에는 Docker Compose, Bash, `curl`, `rg`가 필요하다.
Java 컴파일과 실행은 Docker 안에서 수행한다.

ZooKeeper 1개, CoordinatorServer 1개, TabletServer 2개, Flink JobManager·
TaskManager 각 1개가 계속 실행된다. SQL Client와 관찰기는 조회할 때만 실행한다.
TaskManager 프로세스 메모리는 2048MiB다. 다른 실습과 함께 실행하기 전에 Docker의
메모리·CPU 여유를 확인한다. 빌드·검증은 순차로 수행한다.
검증 호스트의 Docker는 4 CPU·약 7.7GiB였으며 최소 자원 기준은 아니다. 공개 포트는
`127.0.0.1:18091`의 Flink UI 하나이며 `FLINK_UI_PORT`로 바꿀 수 있다.

공유 Docker volume을 모든 Fluss 서버와 Flink 프로세스의 `/remote-data`에 연결한다.
이는 같은 호스트에서 경로 접근을 맞추는 구성이다. 여러 호스트로 확장하려면 각
프로세스가 접근할 수 있는 저장소로 바꿔야 한다. 객체의 생성·삭제나 접근 장애를
관찰하는 실습이 아니므로 RustFS는 사용하지 않는다. `remote.data.dirs`와
`remote.data.dir`를 같은 경로로 지정하며, 두 키가 있으면 복수형 설정이 우선한다.
TabletServer별 로컬 데이터 volume은 서로 독립적이다.

현재 이 예제는 #140의 C1 잠정 실험이다. #139 대표 원고에 대한 저자 검토 전에는
장 경계와 수록 여부를 확정하지 않는다. 실행 상태는 `metadata.yml`을 따른다.

네트워크 버퍼 부족을 피하기 위해 TaskManager의
`taskmanager.memory.network.fraction`을 기본 0.1에서 0.2로 바꿨다.
이는 **실습 전용 설정**으로 전체 프로세스 메모리를 늘리지 않고 네트워크 메모리 비중을
늘린다. 다른 메모리 영역의 여유는 줄어들므로 운영에서는 작업의 shuffle·동시성을
측정해 조정한다. 이 값을 처리량 권장값으로 해석하지 않는다.

Java 관찰기만 `--add-opens=java.base/java.nio=ALL-UNNAMED`를 사용한다.
Java 17에서 Connector의 Arrow reader가 `java.nio` 버퍼에 접근하도록 허용한다.
이 옵션은 Fluss 서버나 테이블 설정이 아니다.

## 1. 빈 환경에서 시작한다

다른 실습을 종료하고 저장할 결과를 보존한 뒤 이 디렉터리에서 실행한다.
빌드는 Flink 이미지, 관찰기 순서로 진행한다. 관찰기의 첫 build stage가
`first-storage/Dockerfile.flink`으로 만든 동일한 이미지에서 Connector JAR를 복사한다.

```bash
docker compose build jobmanager
docker compose build bucket-inspector
./start-cluster.sh
```

`start-cluster.sh`는 서버를 기동한다. 최대 180초 동안 Coordinator leader 등록,
명시적 TabletServer ID 0·1의 등록, Flink TaskManager 1개를 확인한다. 성공하면
`cluster=ready tablet_server_ids=0,1 flink_taskmanagers=1`을 출력한다.
이 조건은 테이블의 행 검증과 구분한다.

## 2. 두 날짜 Partition과 네 Bucket을 만든다

`sql/01-create.sql`의 테이블은 아래 설정으로 날짜별 저장 영역과 키 분배를 정의한다.

```sql
) PARTITIONED BY (event_day) WITH (
    'bucket.num' = '4',
    'bucket.key' = 'order_id',
    'table.replication.factor' = '1',
    'table.log.format' = 'ARROW'
);
```

각 Partition에 Bucket 4개를 둔다. Bucket key는 주문 ID며 Partition key인 날짜와
별도로 선택했다. `bucket.num=4`는 분배를 화면에서 비교하기 위한 **실습 전용 설정**이다.
값을 생략하면 클러스터의 `default.bucket.number`를 상속하며 제품 기본값은 1이다.
Bucket을 늘리면 각각의 저장·관리 단위도 늘어난다. 운영에서는 부하·병렬 처리·
관리 비용을 측정하여 결정한다. 여기서 4를 성능 권장값으로 해석하지 않는다.

RF 1은 테이블의 로그 복제 수이며 생략하면 `default.replication.factor`를 상속한다.
제품 기본값도 1이다. 이 실습은 복제 수를 1로 명시하여 한 Bucket의 한 leader
저장 위치를 관찰한다. 서버 두 개를 기동했다는 사실만으로 로그가 두 복제본을
갖는 것은 아니다. 이 조건에서 서버 장애에 대한 복제본 전환을 기대하지 않는다.

PK Table의 KV는 별도 저장 경로다. `table.kv.standby-replica.enabled`를 켜면
standby replica가 최근 KV snapshot을 유지하여 leader 승격을 준비한다. 이 옵션을
지정하지 않으면 standby는 비활성이다. 따라서 모든 테이블의 KV가 leader에만
있다는 설명을 일반화하지 않는다. 여기서는 Log Table과 RF 1의 배치를 읽으며
PK standby의 기동·승격이나 장애 복구를 시험하지 않는다.

```bash
./run-sql.sh sql/01-create.sql
./run-sql.sh sql/observe-metadata.sql
./observe-layout.sh metadata
```

SQL의 `SHOW PARTITIONS`에서 `2026-08-05`·`2026-08-06` 두 값을 먼저 확인한다.
Java 관찰기의 `TABLE`·`PARTITION` 줄에서 실제 테이블·Partition ID, Bucket 수,
공유 저장 경로를 확인한다. ID는 실행마다 달라질 수 있다.

## 3. 키별 실제 저장 위치를 읽는다

`sql/02-load-fixed-keys.sql`은 8개 주문 ID를 두 날짜에 한 번씩, 총 16행 입력한다.
이 고정 데이터는 날짜·키별 배치를 비교하는 fixture다. 책의 주문 파이프라인에서
사용하는 업무 순번·시간 계약을 이 테이블에 옮긴 것은 아니다. 같은 주문의
첫날 `order_created`, 다음 날 `payment_completed`는 이 배치 관찰에만 사용한다.

```bash
./run-sql.sh sql/02-load-fixed-keys.sql
./observe-layout.sh rows
./run-sql.sh sql/observe-full-rows.sql
```

입력 SQL은 `table.dml-sync=true`를 사용하여 INSERT 완료를 기다린다.
관찰기는 데이터를 추가하지 않는다. `OFFSET` 줄은 조회 시작 시점의 각 Bucket의
최신 offset을 표시하고, `ROW` 줄은 실제 행·Bucket·레코드 offset을 함께 표시한다.
출력 형식은 다음과 같다. `<실측값>`은 실행 후 확인할 값이며 측정 결과가 아니다.

```text
OFFSET|day=2026-08-05|bucket=<실측값>|latest_offset=<실측값>
ROW|day=2026-08-05|bucket=<실측값>|offset=<실측값>|event_id=...
layout=observed rows=16 partitions=2 key_bucket=actual offset_scope=partition_bucket
```

행을 읽을 때는 `ScanRecords.buckets()`가 반환한 `TableBucket`과
`records(TableBucket)`의 행을 연결한다. 키를 hash 함수로 다시 계산한 예상값은
사용하지 않는다. 같은 주문 ID가 두 날짜에서 같은 Bucket ID로 돌아오는지
비교하지만, 두 Partition의 Bucket과 offset은 독립적인 저장 단위다.
최신 offset은 다음 기록의 위치다. 빈 환경에 1행을 쓴 Bucket은 레코드 offset이
0이며 최신 offset이 1인 식으로 읽는다. 서로 다른 Bucket 사이의 전체 순서는
이 값만으로 정할 수 없다.

관찰기는 Bucket마다 처음부터 시작해 조회 시작 시점의 끝까지 읽는다. poll 대기
예산은 전체 30초이며 Admin 조회별 상한은 10초, 관찰기 프로세스 상한은 90초다.
각 날짜의 8개 키가 중복 없이 나오는지, 같은 키의 Bucket이 두 날짜에서 같은지,
총 16행인지, 스캔 중 끝 offset이 바뀌지 않았는지 판정한다. 입력 후 추가 쓰기를
하지 않는다. SQL 전체 행 읽기에서도 16행과 8개 열을 확인하고 금액·고객·주소를
입력 파일과 비교한다. 기본 SQL Client 상한은 파일별 120초다.

`src/BucketLayoutInspector.java`는 관찰용 보조 코드다. `LogScanner`·`ScanRecords`·
`TableBucket` API를 쓰지만 반환 행인 `ScanRecord`는 고정 태그에서 `@Internal`이다.
교육용 SDK 사용 과정이나 공개 API의 장기 호환성 보장으로 설명하지 않는다.
다른 버전으로 바꿀 때 소스와 빌드를 다시 확인해야 한다.

## 4. TabletServer의 실제 할당을 관찰한다

```bash
./observe-assignment.sh
```

이 명령은 최대 30초 안에 Coordinator 로그에서 현재 테이블 ID를 얻어, 두 TabletServer의 해당
테이블 leader 로그와 `log-*` 로컬 디렉터리를 읽는다. 로그의 Partition ID를
앞 단계 `PARTITION` 출력과 연결하고, Bucket ID를 `ROW` 출력과 대조한다.
키→Bucket 관찰과 Bucket→서버 할당 관찰을 이 순서로 연결한다. 특정 Bucket을
항상 같은 서버가 맡거나 두 서버에 정확히 절반씩 배치된다는 조건을 두지 않는다.
이 단계에는 서버 중단이나 장애 주입이 없다.

## 5. 세 열 선택의 계획과 결과를 비교한다

`sql/observe-projection.sql`은 전체 8개 열 중 날짜·주문 ID·금액을 고른다.

```sql
EXPLAIN SELECT event_day, order_id, total_amount
FROM order_events_by_day
WHERE event_day = '2026-08-05';
```

```bash
./run-sql.sh sql/observe-projection.sql
```

EXPLAIN에서 source의 읽기 필드·Partition 조건을 확인한 뒤 실제 SELECT의 결과가
선택한 날짜의 8행인지 비교한다. 실제 SELECT에는 `ORDER BY order_id`를 붙여
입력 fixture와 대조하기 쉽게 했다. 조회는 `execution.runtime-mode=batch`이므로
계속 실행하는 출력 sink나 중지할 스트리밍 job이 필요하지 않다. 이 작은 데이터의
계획과 결과만으로 네트워크 절감률·메모리·처리량을 수치로 확정하지 않는다.

## 결과 저장과 종료

관찰을 저장하려면 호스트의 `test-results` 경로를 사용한다. 아래 경로는 예시다.
Docker의 실습 volume에 결과 파일을 저장하지 않는다.

```bash
mkdir -p ../../../test-results/restructure/c1-author
./observe-layout.sh rows \
  | tee ../../../test-results/restructure/c1-author/layout.log
./observe-assignment.sh \
  | tee ../../../test-results/restructure/c1-author/assignment.log
docker compose logs --no-color \
  > ../../../test-results/restructure/c1-author/compose.log
./cleanup.sh
```

`cleanup.sh`는 이 Compose 프로젝트의 컨테이너·네트워크·실습 데이터 volume을
삭제한다. 호스트의 보고서와 로그는 보존한다. 필요한 데이터·컨테이너 로그를
저장한 다음 실행하며, 재실습은 빈 환경의 시작 단계부터 수행한다.

저자 회귀는 같은 핵심 명령을 묶은 아래 경로를 사용한다. 이 명령은 빌드·서버
기동·테이블 생성·데이터 입력까지 수행한다. 조회 전용 명령과 구분하며 실행 전
이 실습의 volume이 빈 상태인지 확인한다. 완료 후 결과를 확인하고 cleanup한다.

```bash
./run-smoke.sh "$PWD/../../../test-results/restructure/c1-author-smoke"
./cleanup.sh
```

## 실패를 해석한다

- 생성 SQL의 `TableAlreadyExistException`: 이전 테이블이 남아 있다. 필요한
  결과를 저장하고 cleanup한 뒤 처음부터 실행한다.
- 중복 키·16행 불일치·끝 offset 증가: 고정 INSERT를 반복했거나 관찰 중 새
  입력이 발생했다. 관찰기를 반복하여 데이터를 고치지 않고 빈 환경에서 재실습한다.
- 등록 또는 스캔 제한 시간 초과: `docker compose ps`와 저장한 서버 로그에서
  기동 상태·TabletServer 등록·메모리 부족·경로 오류를 확인한다.
- 서버 할당 스크립트의 ID 추출 또는 로그 필터 실패: 저장한 Coordinator·TabletServer
  로그와 실제 테이블 ID를 확인한다. 로그 형식 변경은 행 읽기 실패와 구분한다.
- `18091` 포트 사용 중: 시작 전에 `FLINK_UI_PORT`를 빈 포트로 설정한다.
- 같은 키의 Bucket 관찰만으로 서버 위치를 고정하지 않는다. 서버 위치는 별도의
  leader 로그에 나타나는 실행 시점의 할당으로 판단한다.

로그 문구와 `log-*` 디렉터리 형식은 이 버전의 내부 관찰 경로이며 공개 API
계약이 아니다. 버전이나 배포 구성을 바꾸면 다시 확인한다.

## 출처와 실행 상태

확인일은 2026-10-01이며 아래는 Fluss `v1.0.0` 고정 태그 소스다.

- [ConfigOptions](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/config/ConfigOptions.java):
  Bucket·복제 수의 클러스터 기본값, 원격 경로 옵션과 PK standby 옵션의 기본 동작.
- [PartitionInfo](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/metadata/PartitionInfo.java):
  실제 Partition ID와 Bucket 수.
- [LogScanner](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/table/scanner/log/LogScanner.java),
  [ScanRecords](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/table/scanner/log/ScanRecords.java),
  [TableBucket](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/metadata/TableBucket.java):
  Partition별 Bucket 구독, 실제 Bucket별 스캔 결과와 offset 연계.
- [ScanRecord](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/table/scanner/ScanRecord.java):
  행·레코드 offset 및 내부 API 경계.

빈 환경 회귀에서 실제 16행·Bucket·offset·서버 할당, 전체 행 조회와 8행 선택
조회·EXPLAIN을 확인했다. 검증 상태는 `metadata.yml`에 기록했다.
저자의 직접 재현·수록 경계와 최종 표현 검토는 남아 있다.
