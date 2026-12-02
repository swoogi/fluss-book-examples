# 현재 행·변경 로그·PK 스냅샷의 생성과 보존

이 실습은 한 주문의 원본 입력, PK 현재 행, PK 변경 로그와 완료 스냅샷을 나란히
읽는다. created 상태의 스냅샷을 먼저 기록하고 paid 갱신과 명시적 DELETE 뒤에
각각 새 스냅샷을 확인한다. 서로 다른 완료 스냅샷 세 개를 관찰한 다음, 보존 수
2를 넘긴 첫 스냅샷의 메타데이터와 전용 파일이 정리되는지 확인한다.

**학습 목표**

- 원본 Log, PK 현재 행과 PK `$changelog`가 담는 정보를 구분한다.
- 현재 행 변경과 스냅샷 완료를 별도 상태로 관찰한다.
- 스냅샷의 다음 읽기 changelog offset을 해당 PK 로그 범위와 대조한다.
- 완료 스냅샷 보존, reader lease 보호, 비동기 파일 정리의 경계를 설명한다.

**실습 준비**

- 선수 지식: Log Table·PK Table, SQL INSERT·UPDATE·DELETE, Docker Compose
- 예제 경로: `examples/restructure/storage-lifecycle`. 이전 장의 데이터에 의존하지 않는다.
- 환경: Fluss 1.0.0, Flink 2.3.0, Java 17. Java 컴파일·실행은 Docker 안에서 한다.
- 호스트 도구: Docker Compose v2, Bash, `curl`, `rg`, 기본 `awk`·`sed`·`tee`
- 자원: ZooKeeper·CoordinatorServer·TabletServer·Flink JobManager·TaskManager 각
  1개를 실행한다. TaskManager 프로세스 메모리는 2048MiB이며 slot은 2개다.
  관찰기와 SQL Client는 명령을 실행할 때만 시작한다. 다른 실습을 종료하고
  Docker의 메모리·CPU·디스크 여유를 확인한다. 전체 호스트 자원 요구량은 아직 측정하지 않았다.
- 공개 포트: Flink UI의 `127.0.0.1:18092`. `FLINK_UI_PORT`로 변경할 수 있다.
- 예상 결과: 원본 Log는 e1·e3 두 행을 보존하고 PK 행은 created→paid→삭제로 바뀐다.
  FULL changelog는 insert·update_before·update_after·delete 네 행이다.
  세 단계에서 서로 다른 완료 스냅샷 ID와 증가한 changelog offset을 확인한다.

현재 이 예제는 #141의 C2 잠정 실험이며 #139 저자 검토 전 수록 구성을 확정하지 않는다.
실행 여부는 `metadata.yml`에서 관리한다. 저자 직접 재현과 최종 기술·원고 검토는 남아 있다.

## 서로 다른 저장 정보

| 대상 | 확인할 질문 | 이 실습에서 읽는 값 |
|---|---|---|
| `order_inputs` Log | 어떤 입력이 기록됐는가? | e1(created)·e3(paid) 원본 행 |
| `orders_current` PK | 지금 주문의 값은 무엇인가? | 키 `ord-00000001`의 전체 현재 행 또는 부재 |
| `orders_current$changelog` | PK 행에 어떤 변경이 기록됐는가? | 변경 종류·실제 offset·변경 행 |
| PK 완료 스냅샷 | 저장된 KV 상태 뒤에 어느 로그 위치부터 읽는가? | 완료 ID·다음 읽기 changelog offset·파일 참조 |
| Flink checkpoint | Flink 작업 진행을 어디서 이어 가는가? | B2에서 다루는 작업 상태와 Source 위치 |

원본과 PK는 서로 다른 테이블이다. 첫 입력과 paid 변경은 원본에 기록한 뒤 PK에
반영하는 두 SQL 문으로 실행한다. 이 비교 실습은 두 쓰기의 완료를 순서대로
확인하며, 두 테이블을 한 원자적 트랜잭션이나 자동 파이프라인으로 연결하지 않는다.
핵심 처리와 입력은 SQL에 있으며 Java는 읽기·판정만 맡는다.

PK의 FULL changelog에서 update_before와 update_after는 같은 갱신의 두 이미지다.
명시적 DELETE는 마지막 paid 행의 삭제 이미지를 남긴다. 그 행의 `last_event_id`는
e3다. 이 실습은 삭제 요청을 별도 원본 이벤트로 만들지 않으며, 원본 Log의 e1·e3는
그대로 남는다. 따라서 PK changelog를 원본 입력 Log라고 부르지 않는다.

## 1. 빈 환경에서 시작한다

이 디렉터리에서 빌드와 시작을 순서대로 수행한다. 증적 경로는 이전 실행 결과와
겹치지 않는 새 이름을 사용한다. 아래 이름은 예시이며, 동일 경로의 스냅샷 기준은
덮어쓰지 않는다.

```bash
docker compose build jobmanager
docker compose build snapshot-inspector
./start-cluster.sh
evidence="$PWD/../../../test-results/restructure/c2-author-01"
mkdir -p "$evidence"
export SNAPSHOT_STATE_DIR="$evidence/snapshot-state"
```

준비 검사는 최대 180초 동안 Coordinator leader, 명시적 TabletServer ID 0,
Flink TaskManager 한 개와 slot 두 개를 확인한다. 자체 Flink 이미지는
`first-storage/Dockerfile.flink`을 사용하고 관찰기는 그 이미지의 고정 Connector
JAR를 복사한다. 호스트에 Java를 설치할 필요가 없다.

원격 데이터는 `remote.data.dirs`와 `remote.data.dir`를 모두
`file:///remote-data`로 지정한다. 공식 설정 설명의 복수형 우선 규칙과 달리,
이 고정 태그의 PK snapshot 경로 생성은 `FlussPaths.remoteKvDir`에서 단수형을
직접 읽는다. Admin 메타데이터 조회는 저장된 파일 URI를 연다. 따라서 스냅샷이
완료돼도 공유되지 않은 이미지 기본 경로에 저장되면 조회에서 파일을 찾지 못한다.
두 값을 같은 공유 경로로 맞춘 구성으로 실행한다. Fluss 서버와 Flink 프로세스에는 같은 volume을
연결하고 관찰기에는 읽기 전용으로 연결한다.
TabletServer의 로컬 작업 데이터는 별도 volume이다. 이 경로는 한 Docker 호스트의
공유 파일시스템이며 다중 호스트나 디스크 손실에 대한 복구를 검증하지 않는다.
원격 객체의 접근 장애를 관찰하는 실습이 아니므로 RustFS는 추가하지 않는다.

## 2. 테이블과 created 행을 만든다

`sql/01-create.sql`은 입력 Log와 현재 PK를 만든다. 두 테이블 모두 Bucket 1개,
RF 1을 사용하며 PK의 `table.changelog.image`는 `FULL`이다. 빠른 로그 TTL이나
KV row TTL을 지정하지 않는다. `sql/02-created.sql`은 다음 두 SQL을 실행한다.

```sql
INSERT INTO order_inputs VALUES
    ('e1', 'ord-00000001', 'cus-000001', 'created', 15000.00);
INSERT INTO orders_current VALUES
    ('ord-00000001', 'cus-000001', 'created', 15000.00, 'e1');
```

```bash
./run-sql.sh sql/01-create.sql
./run-sql.sh sql/02-created.sql
./observe-state.sh created | tee "$evidence/created-state.log"
```

관찰은 원본 Log의 한 행, PK의 created/e1 행, PK changelog의 insert를 표시한다.
SQL 조회 다음에는 관찰기의 point lookup으로 현재 전체 행을 대조하고 원본·PK 로그의
실제 earliest/latest offset을 확인한다. SQL과 Java가 원본 데이터를 추가하거나
스냅샷 생성을 요청하지 않는다. SQL은 batch 조회이므로 끝에 도달하면 완료된다.

## 3. created 상태의 완료 스냅샷을 기록한다

```bash
./snapshot-step.sh record | tee "$evidence/created-snapshot.log"
```

`record`는 PK의 조회 시점 최신 changelog offset을 먼저 읽고, 그 범위를 반영한
완료 스냅샷을 기다린다. 메타데이터에 나타난 완료 ID·다음 읽기 offset·파일 참조를
표시한 뒤 해당 스냅샷의 로컬 공유 경로 파일을 읽는다. 성공하면 호스트의
`SNAPSHOT_STATE_DIR`에 첫 완료 ID와 offset, 실제 파일 목록을 기록한다.
호스트 기록은 비교 기준이며 제품 데이터나 reader lease를 변경하지 않는다.

`snapshot_id`는 실제 완료 ID, `log_offset`은 그 스냅샷 뒤에 읽을 changelog 위치다.
테이블의 Log offset, 원본 입력 이벤트 ID, Flink checkpoint ID와 구분한다.
메타데이터가 참조하는 파일 수와 shell이 나열하는 전용 파일 수는 서로 다른 범위다.
파일 참조에는 공유 SST와 스냅샷 전용 파일이 함께 포함될 수 있다.

### 실습 전용 스냅샷 간격

`docker-compose.yml`의 TabletServer 설정은 다음과 같다.

```yaml
kv.snapshot.interval: 5s
```

`kv.snapshot.interval`의 제품 기본값은 10분이다. 5초는 작은 상태의 다음 스냅샷을
관찰하기 위한 실습 전용 값이며 완료 시간 보장이나 운영 권장값이 아니다. 간격을
줄이면 스냅샷 메타데이터와 파일 생성, 저장소 I/O 빈도가 증가할 수 있다. 운영에서는
상태량·저장소 I/O·복구 요구를 측정하여 조정한다. 새 쓰기가 없으면 offset이
전진한 새 스냅샷도 생성되지 않을 수 있다.

Coordinator의 별도 설정 `kv.snapshot.num-retained=2`는 완료 스냅샷 보존 수를 명시한 것이며 제품 기본값도
2다. 행 수나 로그 세그먼트 수를 뜻하지 않는다. reader lease가 보호하는 스냅샷은
이 일반 보존 범위를 넘겨 남을 수 있다.

## 4. paid 갱신과 다음 스냅샷을 비교한다

`sql/03-paid.sql`은 원본 Log에 e3를 기록한 뒤 PK 행을 paid/e3로 바꾼다.

```sql
INSERT INTO order_inputs VALUES
    ('e3', 'ord-00000001', 'cus-000001', 'paid', 15000.00);
UPDATE orders_current SET order_status = 'paid', last_event_id = 'e3'
WHERE order_id = 'ord-00000001';
```

```bash
./run-sql.sh sql/03-paid.sql
./observe-state.sh paid | tee "$evidence/paid-state.log"
./snapshot-step.sh next | tee "$evidence/paid-snapshot.log"
```

원본은 e1·e3 두 행이고 현재 PK는 paid/e3 한 행이다. FULL changelog에는 created/e1의
insert 뒤에 created/e1의 update_before와 paid/e3의 update_after가 남아야 한다.
변경 종류와 `_log_offset`을 실제 행에 연결하여 읽는다. Bucket 1개를 사용하지만
원본 Log와 PK changelog의 offset은 서로 다른 로그의 위치다.

`next`는 앞서 기록한 ID보다 큰 완료 ID를 찾고, 이번 PK 최신 offset까지 반영했는지
확인한다. 이전 snapshot offset보다 증가한 값인지도 비교한다. `SNAPSHOT_COMPARE`
줄에서 전후 ID와 offset을 읽은 뒤 다음 상태 변경으로 진행한다. 번호는 실행에서
돌려받은 값이며 인접한 정수가 될 것이라고 가정하지 않는다.

## 5. 명시적으로 삭제한 행과 세 번째 스냅샷을 읽는다

삭제는 `sql/04-delete.sql`의 SQL DELETE로 수행한다. 원본 Log를 삭제하거나 새 원본
이벤트를 넣는 단계가 아니다.

```sql
DELETE FROM orders_current WHERE order_id = 'ord-00000001';
```

```bash
./run-sql.sh sql/04-delete.sql
./observe-state.sh deleted | tee "$evidence/deleted-state.log"
./snapshot-step.sh next | tee "$evidence/deleted-snapshot.log"
```

PK point query는 빈 결과여야 하며 원본 e1·e3는 남아 있다. PK changelog의 네 번째
이미지는 paid 행의 delete이며 `last_event_id=e3`다. 원본이 두 행, PK changelog가
네 행인 이유를 두 정보의 책임으로 구분한다. 관찰기는 원본 로그 offset 범위와
PK changelog offset 범위, 현재 행 부재를 함께 판정한다.

세 번째 완료 스냅샷에서도 새로운 ID와 증가한 다음 읽기 offset을 확인한다.
`record`·`next`·`next`는 서로 다른 완료 ID 세 개를 관찰한 기준을 호스트에 남긴다.
세 개를 만드는 과정에는 각 단계의 실제 PK 쓰기가 있으며, 관찰 명령 자체가
스냅샷을 만들지는 않는다.

## 6. 첫 완료 스냅샷의 보존 종료를 관찰한다

```bash
./snapshot-step.sh expired | tee "$evidence/retention.log"
```

이 명령은 완료 ID를 세 개 이상 관찰한 기록이 있어야 실행한다. 처음 기록한 ID의
메타데이터를 다시 조회하고 전용 디렉터리의 실제 파일을 확인한다. 성공 조건은
`KvSnapshotNotExistException`으로 메타데이터 부재를 확인하고, 동일 스냅샷의
전용 파일 수가 0인 상태를 함께 관찰하는 것이다.

완료 스냅샷 하나의 전용 경로는 이 구성에서 다음과 같다. `<table_id>`와
`<snapshot_id>`는 실제 반환값을 사용한다.

```text
/remote-data/kv/commerce/orders_current-<table_id>/0/snap-<snapshot_id>/
```

첫 기준 파일에는 이 전용 경로의 실제 파일 목록이 남는다. 마지막 관찰은 그 경로의
파일 수 0과 테이블 아래에 아직 남아 있는 전체 파일을 함께 표시한다. 공유 SST는
다른 보존 스냅샷이 참조할 수 있으므로 첫 스냅샷이 참조했던 모든 파일의 삭제를
성공 조건으로 삼지 않는다. 참조 메타데이터 정리, 전용 파일 정리와 공유 SST 수명은
같은 판정이 아니다.

### Reader lease와 비동기 정리

`active_snapshot_ids`는 서버가 보고한 보존 스냅샷과 lease로 보호 중인 스냅샷의
합집합이다. 목록 크기 2 초과만으로 retention 오류라고 판정하지 않는다. 일반 보존
범위에서 제외된 스냅샷도 reader가 보호하면 메타데이터와 파일이 남을 수 있다.

이 Java 관찰기는 `getLatestKvSnapshots`, `getKvSnapshotMetadata`, `listKvSnapshots`
조회만 사용하고 lease를 생성·갱신·삭제하지 않는다. 현재 행의 직접 point lookup도
원격 스냅샷을 읽는 요청이 아니다. Flink SQL의 snapshot reader가 lease를 획득하는
경로라면 조회 완료와 reader 종료가 중요하다. 고정 태그의 Flink source는 checkpoint를
남기지 않은 batch reader 종료 시 snapshot lease를 drop하는 경로가 있다. 비정상
종료나 다른 reader가 남아 있는 경우까지 lease 부재를 가정하지 않는다.

커넥터의 기본 lease duration은 1일이며 서버의 lease 만료 검사 간격은 기본 10분이다.
이 예제는 두 기본값을 단축하거나 강제로 lease를 삭제하지 않는다. 이미 보호 중인
스냅샷이 있다면 90초 관찰 창에서 정리되지 않을 수 있다. 서버 구현은 lease 보호
조건을 확인하고 오래된 metadata/private 파일과 공유 SST를 구분하여 비동기 정리를
수행한다. 이 실습의 제한 시간은 제품의 삭제 deadline이 아니다.

## 대기 상한과 실패 해석

| 명령·동작 | 관찰 상한 | 성공 조건 |
|---|---:|---|
| `start-cluster.sh` | 180초 | Coordinator·TabletServer 등록과 Flink TaskManager·slot |
| SQL 파일 실행 | 파일별 120초 | SQL 완료와 오류 없는 결과 |
| 새 완료 스냅샷 poll | 60초 | 이전보다 큰 ID, 현재 쓰기 범위를 반영한 offset |
| Java Admin 조회 | 요청별 10초 | 해당 메타데이터·offset 응답 |
| 관찰기 프로세스 | 90초 | 조회와 연결 종료 |
| 스냅샷 전용 파일 목록 | 30초 | 지정 ID 아래의 실제 파일 목록 |
| 보존 종료 poll | 90초 | 첫 ID 메타데이터 부재와 전용 파일 수 0 |

`snapshot-step.sh` 전체 프로세스에는 느린 Docker 호출을 포함하여 120초 상한이
있다. 제품 상태는 조건을 확인하며 기다리고 실패 경로를 화면과 저장 로그에 남긴다.

- 새 스냅샷을 못 찾으면 앞 SQL이 완료됐는지, PK 최신 offset이 증가했는지 확인한다.
  `next`만 반복하여 새 데이터를 만드는 동작은 없다.
- 첫 ID가 남으면 `active_snapshot_ids`와 서버 로그에서 reader 보호·정리 상태를
  확인한다. 보호 중인 스냅샷을 observe 명령이 강제로 지우지 않는다. 제한 시간 안에
  정리를 관찰하지 못한 결과를 저장하고 원인 조사 후 빈 환경에서 재실습한다.
- PK 상태나 offset 개수가 다르면 같은 입력을 반복했거나 이전 데이터가 남았는지
  확인한다. 필요한 결과를 저장한 뒤 cleanup하고 처음부터 실행한다.
- 이전 `SNAPSHOT_STATE_DIR` 기준이 있으면 record가 중단된다. 과거 기록을 보존하고
  새 실행 이름의 경로를 사용한다.
- 공유 파일은 snapshot ID와 일대일로 삭제되지 않을 수 있다. 전체 파일 수만으로
  완료 스냅샷 보존 개수를 계산하지 않는다.

## KV TTL과 Flink checkpoint의 경계

`table.log.ttl`은 원본 Log 또는 PK changelog 이력의 보존을 정하며 기본값은 7일이다.
PK 현재 행의 TTL은 별도의 `table.kv.ttl`이고 설정하지 않으면 비활성이다. KV TTL은
best-effort 정리이며 compaction 전까지 만료 행이 조회에 남을 수 있다. TTL 정리는
changelog에 DELETE를 만들지 않는다. 이 실습에서 관찰하는 delete는 명시적 SQL
DELETE의 결과이며 TTL 삭제 시각을 시험하거나 보장하지 않는다.

PK 스냅샷은 Fluss 저장 상태와 해당 changelog의 다음 읽기 위치를 연결한다. Flink
checkpoint는 B2에서 다룬 SQL 작업 상태와 Source 진행 위치를 연결한다. 스냅샷
보존 수를 바꾸는 것이 Flink 작업의 복구 지점이나 원본 Log 보존 기간을 정하는
동작은 아니다. 여기서는 Flink checkpoint 복구·서버 중단·로컬 KV 제거를 반복하지 않는다.

## 결과 보관과 종료

앞 단계에서 화면 결과를 호스트의 `test-results` 경로에 저장했다. 파일 목록과
서버 로그가 더 필요하면 cleanup 전에 저장한다.

```bash
./inspect.sh current | tee "$evidence/latest-snapshot.log"
docker compose logs --no-color > "$evidence/compose.log"
./cleanup.sh
```

`cleanup.sh`는 이 Compose 프로젝트의 컨테이너·네트워크·실습 데이터 volume을
삭제한다. 호스트의 기준 기록·로그·보고서는 보존한다. 재실습은 빈 환경과 새 증적
디렉터리에서 시작한다. `SNAPSHOT_STATE_DIR`를 지정하지 않은 직접 관찰은 `.runtime`
에 기준을 남기므로 같은 기준을 재실습에서 덮어쓰지 않는다.

**선택: 저자 회귀 실행**

첫 실습에서는 위 단계별 경로로 상태를 읽는다. 자동 회귀가 필요하면 결과를
보존하고 cleanup한 뒤 아래 명령을 빈 환경에서 실행한다. `run-smoke.sh`는
빌드·기동·DDL·입력·갱신·DELETE와 같은 관찰 경로를 순서대로 수행한다. 조회 전용
명령이 아니다. 종료 전에 결과를 확인하고 cleanup한다.

```bash
./run-smoke.sh "$PWD/../../../test-results/restructure/c2-author-smoke-01"
./cleanup.sh
```

## 공식 소스와 검증 상태

확인일은 2026-10-01이며 Fluss `v1.0.0` 고정 태그를 사용했다.

- [Virtual Tables](https://github.com/apache/fluss/blob/v1.0.0/website/docs/table-design/virtual-tables.md):
  PK changelog의 metadata 열·변경 종류와 유한 batch 범위.
- [Admin](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/admin/Admin.java),
  [KvSnapshotMetadata](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/metadata/KvSnapshotMetadata.java),
  [ActiveKvSnapshots](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/metadata/ActiveKvSnapshots.java):
  완료 snapshot metadata·파일 참조·offset 및 보존/lease 합집합 API. 모두 `PublicEvolving`이다.
- [CompletedSnapshotStore](https://github.com/apache/fluss/blob/v1.0.0/fluss-server/src/main/java/org/apache/fluss/server/kv/snapshot/CompletedSnapshotStore.java),
  [KvSnapshotHandle](https://github.com/apache/fluss/blob/v1.0.0/fluss-server/src/main/java/org/apache/fluss/server/kv/snapshot/KvSnapshotHandle.java):
  lease 보호와 전용 파일·공유 SST의 정리 구분. 이 내부 서버 코드는 조사 근거이며
  관찰기의 컴파일 의존성으로 사용하지 않는다.
- [FlinkSourceEnumerator](https://github.com/apache/fluss/blob/v1.0.0/fluss-flink/fluss-flink-common/src/main/java/org/apache/fluss/flink/source/enumerator/FlinkSourceEnumerator.java):
  checkpoint 없는 batch reader 종료 시 lease drop 경로.
- [ConfigOptions](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/config/ConfigOptions.java),
  [FlinkConnectorOptions](https://github.com/apache/fluss/blob/v1.0.0/fluss-flink/fluss-flink-common/src/main/java/org/apache/fluss/flink/FlinkConnectorOptions.java):
  snapshot·retention·lease의 설정 이름과 기본값.
- [Data Retention and TTL](https://github.com/apache/fluss/blob/v1.0.0/website/docs/table-design/data-distribution/ttl.md):
  로그·현재 KV 행 보존, best-effort KV TTL과 changelog DELETE의 차이.
- [FlussPaths](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/utils/FlussPaths.java):
  로컬 공유 경로에서 읽는 snapshot 전용 디렉터리 구조.

Java 보조 코드는 Admin metadata와 공개 point lookup API를 사용한다. `ScanRecord`와
내부 서버 클래스에 의존하지 않는다. 빈 환경의 보존 개수 2·3에서 빌드·SQL 전체 행·
완료 offset 1/3/4·최초 metadata와 전용 파일 정리/보존을 확인했다.
개별 lease drop RPC·TTL 만료·장애 복원은
시험하지 않았으며 저자의 직접 재현과 원고 검토는 남아 있다.

## 보존 개수 비교

기본 실습은 Coordinator의 보존 수 2로 최초 snapshot 정리를 읽는다. 보존 정책
차이를 확인하려면 결과를 저장하고 cleanup한 뒤 빈 환경에서 보존 수 3의 같은
입력을 실행한다. 이 경로는 구현 회귀이며 독자 필수 실습을 두 번 수행할 의무는 없다.

```bash
SNAPSHOTS_RETAINED=3 ./run-smoke.sh \
  "$PWD/../../../test-results/restructure/c2-author-retained3"
./cleanup.sh
```

Compose의 Coordinator 서비스가 이 값을 소비한다. TabletServer의 snapshot 생성
주기와 구분한다. 3개 보존 조건에서는 `snapshot-step.sh retained`가 최초 metadata·
전용 파일이 남았는지 읽으며 강제 생성·삭제를 하지 않는다. 이 비교의 3은 저장 수의
차이를 보여 주는 실습 조건이며 운영 권장값이 아니다.

실제 비교에서 보존 2는 최초 ID 0 metadata가 조회 불가이며 활성 목록에서 빠졌고 전용 파일이 4→0,
활성 ID가 1·2였다. 보존 3은 최초 metadata가 retained이고 전용 파일 4개,
활성 ID 0·1·2를 유지했다. 두 조건의 원본 2행·PK 현재 행 없음·FULL changelog
4행은 동일했다. Coordinator 소비 위치는
[CoordinatorEventProcessor](https://github.com/apache/fluss/blob/v1.0.0/fluss-server/src/main/java/org/apache/fluss/server/coordinator/CoordinatorEventProcessor.java)와
[CompletedSnapshotStoreManager](https://github.com/apache/fluss/blob/v1.0.0/fluss-server/src/main/java/org/apache/fluss/server/coordinator/CompletedSnapshotStoreManager.java)에서 확인했다.

metadata 조회의 `KvSnapshotNotExistException`은 경로·I/O 오류도 포함할 수 있다.
관찰기는 이를 `metadata_unavailable`로 표시한다. `expired` 단계는 이 상태와
`target_snapshot_active=false`, 전용 파일 수 0을 함께 확인해야 정리 완료로 판정한다.
조회 오류 하나만으로 보존 정책에 따른 삭제를 확정하지 않는다.
