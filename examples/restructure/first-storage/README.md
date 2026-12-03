# 첫 저장: 주문 이력과 현재 상태

같은 주문의 생성·결제·취소 입력이 Log Table과 Primary Key Table에 무엇을 남기는지
비교한다. 주문 계약 `book-orders-v1`의 e1~e4에서 ID·상태만 발췌한다.
핵심 입력·조회·삭제는 Flink SQL이다. `check.py`는 관찰 출력과 고정 계약의 값을 대조한다.

## 준비

- Fluss 1.0.0·Flink 2.3.0·Java 17. Docker Compose v2·호스트 Python 3.
- 경로: `examples/restructure/first-storage`.
- 시험 환경: Linux ARM64 Docker, 4 CPU·약 7.7GiB. 최소 자원·운영 권장 수치가 아니다.
  처음 빌드할 때 이미지와 커넥터를 내려받을 네트워크·디스크 공간이 필요하다.
- Flink UI: `http://127.0.0.1:18085`. 다른 실습과 동시에 실행하지 않는다.
  포트를 바꾸면 모든 명령에 `FLINK_UI_PORT`와 check.py의 `--rest-url`을 함께 맞춘다.
- CoordinatorServer·TabletServer·ZooKeeper는 내부 통신만 사용한다.
  공유 named volume은 단일 Docker 호스트의 로컬 파일시스템이다. 객체 스토리지는 사용하지 않는다.
  Fluss의 스냅샷 경로를 Flink도 읽을 수 있게 `/remote-data`를 공유한다.

## 단계별 실행과 결과

저장소 루트에서 시작한다. 이전 실습 데이터가 있다면 필요한 로그를 저장하고 `cleanup.sh`로
정리한 뒤 시작한다. 각 변경 후 전체 행을 확인하고 다음 입력으로 진행한다.

```bash
cd examples/restructure/first-storage
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
docker compose build jobmanager
docker compose up -d --no-build
python3 check.py ready --evidence "$run_dir"
./run-sql.sh sql/01-create.sql
python3 check.py observe --stage empty --evidence "$run_dir"
./run-sql.sh sql/02-insert-created.sql
python3 check.py observe --stage created --evidence "$run_dir"
./run-sql.sh sql/03-insert-paid.sql
python3 check.py observe --stage paid --evidence "$run_dir"
./run-sql.sh sql/04-insert-cancelled.sql
python3 check.py observe --stage cancelled --evidence "$run_dir"
./run-sql.sh sql/05-delete-current.sql
python3 check.py observe --stage deleted --evidence "$run_dir"
```

`ready`는 TaskManager·slot 등록을 최대 90초 기다린다. Fluss 연결·테이블 경로는
`01-create.sql` 실행으로 확인한다. `observe`는 `sql/observe.sql`의 배치 조회만 수행하고
입력·삭제를 실행하지 않는다. SQL·실제 행·판정이 화면에 이어서 표시된다.
검사기는 예상하지 않은 이벤트 ID나 주문 키가 있는 행까지 포함해 전체 결과를 대조한다.
빈 환경에서는 이력·현재 상태·특정 키 조회가 각각 `Empty set`을 반환하고 `point_count`는 0이어야 한다.
조회 결과가 누락되면 검사가 실패한다. 판정 없이 직접 조회하려면 `./run-sql.sh sql/observe.sql`을 사용한다.

| 관찰 지점 | Log 행 | PK 현재 행 | ord-00000002 현재 값 |
|---|---:|---|---|
| empty | 0 | 없음 | 없음 |
| created | 2 | ord1 created/e1, ord2 created/e2 | created/e2 |
| paid | 3 | ord1 paid/e3, ord2 created/e2 | created/e2 |
| cancelled | 4 | ord1 paid/e3, ord2 cancelled/e4 | cancelled/e4 |
| deleted | 4 | ord1 paid/e3 | 없음, point_count=0 |

표의 ord1·ord2는 실제 ID `ord-00000001`·`ord-00000002`의 약칭이다. Log의 전체 기대 행은
`e1/ord1/created`, `e2/ord2/created`, `e3/ord1/paid`, `e4/ord2/cancelled`다.
`check.py`는 행 수만이 아니라 ID·상태·last_event_id 전체와 키 조회 건수를 비교한다.

두 테이블에 각각 `INSERT INTO`를 제출한다. 이 두 쓰기는 하나의 트랜잭션이 아니며,
Log에서 PK를 자동으로 만드는 파이프라인도 아니다. 파일 도중 실패하면 두 테이블을
관찰하고 실패 로그를 저장한 뒤 빈 환경부터 재실습한다. 입력 파일을 재실행하면
Log에는 동일 이벤트가 다시 추가될 수 있다. 다음 단위에서 Log→PK SQL 처리를 연결한다.

취소 상태도 현재 행이다. `DELETE FROM`은 이 행을 제거하지만 다른 테이블의 이력은
지우지 않는다. 기본 merge engine의 PK에 배치 DELETE를 실행하며 동시 writer는 없다.
여러 행 DELETE/UPDATE가 원자적 트랜잭션이라고 설명하지 않는다.

## 실패 진단과 대기

SQL 파일 하나의 실행 상한은 120초다. DML은 `table.dml-sync=true`로 완료 후 반환하고,
관찰은 batch 모드의 유한 조회다. 입력을 기다리는 스트리밍 SELECT와 구분한다.

- 준비 실패: `docker compose ps`와 `docker compose logs jobmanager taskmanager`로
  프로세스·TaskManager 등록·slot 상태를 확인한다.
- Fluss 연결/DDL 실패: `docker compose logs coordinator-server tablet-server zookeeper`에서
  서버 등록·주소·경로 권한을 확인한다.
- `DatabaseAlreadyExistException`: 이전 데이터가 남아 있다. 관찰·로그 저장 후 정리한다.
- 판정 실패: 실제 행을 기대값과 비교한다. 입력 누락·중복 실행·두 쓰기 중 한쪽 실패를 확인한다.
- Log에 다음 DELETE를 실행하면 오류로 거절돼야 한다. 이후 `observe --stage deleted`로
  이력 4행과 현재 상태가 유지됐는지 확인한다. 이 파일은 실패 관찰용 변경 요청이다.

```bash
./run-sql.sh sql/negative-delete-log.sql
python3 check.py observe --stage deleted --evidence "$run_dir/after-rejected-delete"
```

## 실습 전용 설정

`sql/*.sql`의 bucket=1과 parallelism=1은 분산 순서·병렬 출력 대신 저장 의미에 집중하는
값이다. bucket의 클러스터 기본값도 1이며 명시해 실습 조건을 고정한다. Flink 기본
병렬도 1을 유지한다. 운영에서는 키 분포·부하·복구 조건으로 결정한다.

`docker-compose.yml`의 TaskManager slot=2(이미지 기본 1), process memory=2048m
(기본 1728m), framework off-heap=256m(기본 128m)는 로컬 SQL 실행 여유를 위한 값이다.
메모리 요구가 늘어나므로 운영의 성능 권장값으로 사용하지 않는다. 동시 writer를
추가하면 현재 실습의 입력 순서·DELETE 판정 조건부터 다시 정의해야 한다.

## 종료와 선택 회귀

종료 전에 필요한 화면 출력과 컨테이너 로그를 저장한다.

```bash
docker compose logs --no-color > "$run_dir/containers.log"
./cleanup.sh
```

`cleanup.sh`는 이 Compose project의 컨테이너·네트워크·named volume을 삭제하고
호스트 보고서·로그는 보존한다. 재실습은 빈 환경의 첫 단계부터 진행한다.
검증 상태는 `metadata.yml`에 기록했다.

`run-smoke.sh`는 기동·DDL·입력·조회·삭제·실패 요청까지 수행하는 내부 회귀다.
독자 경로와 같은 SQL을 사용하며 빈 환경에서 시작해야 한다. 수동 실습을 정리한 뒤 같은 예제 폴더에서 실행한다. 회귀가 끝나면 환경을 정리한다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
printf '%s\n' "$smoke_dir"
./run-smoke.sh "$smoke_dir"
./cleanup.sh
```
