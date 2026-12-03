# 주문 이벤트에서 현재 상태 만들기

Log에 입력한 주문 이벤트를 Flink SQL이 `orders_latest`로 투영한다. 정상 e1~e4와
격리한 e3→e1 반례를 비교해 마지막 반영 상태와 업무상 최신 상태를 구분한다.
`book-orders-v1`의 7열 입력과 현재 행 계약을 사용하며 핵심 처리는 SQL이다.

## 준비

- Fluss 1.0.0·Flink 2.3.0·Java 17. Docker Compose v2·호스트 Python 3.
- 경로: `examples/restructure/order-pipeline`. 2장의 실행 상태·데이터를 이어 쓰지 않는다.
- 시험 환경: Linux ARM64 Docker, 4 CPU·약 7.7GiB. 최소 자원·운영 권장값이 아니다.
- 공개 포트: `127.0.0.1:18086`(Flink UI). 다른 실습과 동시에 실행하지 않는다.
- 빌드 정의는 `../first-storage/Dockerfile.flink`을 재사용한다. 동일 Flink·커넥터 이미지에
  장별 SQL만 읽기 전용으로 연결한다. 최초 다운로드에 네트워크·디스크 공간이 필요하다.
- Fluss·Flink가 공유 `/remote-data`를 읽는 단일 호스트 구성이다. 객체 스토리지는 사용하지 않는다.

## 변경과 관찰

저장소 루트에서 빈 환경으로 시작한다. 각 관찰이 전체 행을 확인한 뒤 다음 변경으로 진행한다.

```bash
cd examples/restructure/order-pipeline
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
docker compose build jobmanager
docker compose up -d --no-build
python3 check.py ready --evidence "$run_dir"
./run-sql.sh sql/01-create.sql
./run-sql.sh sql/02-seed.sql
python3 check.py observe --stage seeded --evidence "$run_dir"
./run-sql.sh sql/03-start-normal.sql
python3 check.py running --case normal --evidence "$run_dir"
python3 check.py observe --stage created --evidence "$run_dir"
./run-sql.sh sql/04-append-paid.sql
python3 check.py observe --stage paid --evidence "$run_dir"
./run-sql.sh sql/05-append-cancelled.sql
python3 check.py observe --stage cancelled --evidence "$run_dir"
```

`seeded`에서는 Log 2행·PK 0행이다. 입력 작업은 끝났지만 처리 작업은 아직 없다.
`03-start-normal.sql`은 streaming·earliest로 이전 입력과 후속 변경을 계속 읽는다.
비동기 제출 성공과 모든 task RUNNING, 실제 결과 반영은 서로 다른 확인이다.

| 관찰 | Log 행 | PK 행 | ord-00000001 | ord-00000002 |
|---|---:|---:|---|---|
| seeded | 2 | 0 | 없음 | 없음 |
| created | 2 | 2 | created/v1/e1 | created/v1/e2 |
| paid | 3 | 2 | paid/v2/e3 | created/v1/e2 |
| cancelled | 4 | 2 | paid/v2/e3 | cancelled/v2/e4 |

관찰은 ID·고객·상태·금액·version·시각을 포함해 두 조회의 모든 행을 비교한다.
예상 밖 ID의 추가 행도 검사하며, seeded 단계의 PK 조회는 `Empty set`을 반환해야 한다.
조회 결과가 누락되면 실패한다. 마지막 시각은 반영한
이벤트의 발생 시각이며 MAX(event_time)이나 처리 시각이 아니다. 전체 이력의 금액은
66000.00, 현재 상태는 33000.00이다. 반복된 약정 금액 합계이며 매출로 해석하지 않는다.

같은 키의 다음 입력은 이전 반영을 확인한 후 제출한다. 초기 e1·e2는 서로 다른 주문이며
한 VALUES 작업에 제출한다. VALUES 열거 순서를 실제 저장 순서로 가정하지 않고
관찰 SQL의 `_log_offset`으로 기록 위치를 확인한다.

## 순서 역전 반례

정상 처리 작업을 CANCELED까지 기다린 뒤 격리 database `ordering_case`의 작업을 시작한다.
실습 중 지속 pipeline 하나만 유지한다. 정상 데이터는 삭제하지 않는다.

```bash
python3 check.py cancel --case normal --evidence "$run_dir"
./run-sql.sh sql/06-start-reverse.sql
python3 check.py running --case reverse --evidence "$run_dir"
./run-sql.sh sql/07-reverse-paid.sql
python3 check.py observe --stage reverse-paid --evidence "$run_dir"
./run-sql.sh sql/08-reverse-created.sql
python3 check.py observe --stage reverse-created --evidence "$run_dir"
```

먼저 e3가 paid/v2/e3로 반영된 것을 확인한다. 그 후 e1을 쓰면 이력은 두 행이고
현재 행은 created/v1/e1이다. 업무상 최신은 여전히 paid/v2/e3다. 실제 Log 위치가
`offset(e3) < offset(e1)`인지 함께 검사한다. offset 숫자는 실행마다 기록하며 고정하지 않는다.

기본 merge engine의 전체 행 쓰기를 사용한다. version 열 선언과 event time은 자동
정렬·중복 제거가 아니다. bucket=1·병렬도=1도 다중 producer의 업무 순서를 보장하지 않는다.
versioned merge engine 등 다른 최신 선택 규칙은 별도의 설계 선택이며 이번에 설정하지 않는다.

## 도구 역할과 실패 진단

- `ready`: REST의 TaskManager·총 slot 2개 이상 등록을 최대 90초 기다린다. 실제 Fluss 연결은 DDL에서 확인한다.
- `running`: 최대 60초 동안 모든 task RUNNING과 실제 vertex 병렬도 1을 확인한다.
- `observe`: batch SQL 조회만 수행한다. 지속 파이프라인을 시작하거나 입력·취소를 실행하지 않는다. 배치 조회 작업만 제출한다.
  전체 행이 기대값과 일치할 때까지 최대 120초 확인하며 조회 한 번의 상한은 45초다.
- `cancel`: 작업 취소를 요청하고 CANCELED까지 최대 60초 기다리는 제어 명령이다.
- `run-sql.sh`: SQL 입력·출력·실제 오류를 표시한다. 변경 SQL의 내부 실행 상한은 120초이며 컨테이너 시작·종료 여유 10초를 더 둔다.
  관찰은 이 여유도 전체 남은 시간에 포함하고 시간 초과의 부분 출력을 저장한다.

타임아웃이면 마지막 전체 행과 Log 위치, Flink UI의 job/task 상태를 확인한다.
`docker compose logs jobmanager taskmanager`에서 slot·Source/Sink 오류를,
`docker compose logs coordinator-server tablet-server zookeeper`에서 서버 등록·경로 권한을
확인한다. task RUNNING만으로 반영 성공을 판정하지 않는다. 관찰 오류를 반복 입력으로
해결하려 하지 않는다. 입력 파일 재실행은 Log에 같은 이벤트를 다시 추가할 수 있다.

실습 전용 bucket=1(클러스터 기본 1), Flink 병렬도 1은 관찰 조건을 고정한다.
TaskManager slot=2(이미지 기본 1)는 지속 처리와 유한 입력·조회가 함께 실행될 여유다.
process memory=2048m(기본 1728m), framework off-heap=256m(기본 128m)는 로컬 실행 여유이며
메모리 요구가 늘어난다. 운영 병렬도·용량 권장값으로 사용하지 않는다.

## 종료

필요한 화면 결과와 로그를 먼저 저장한 뒤 장 전용 자원을 정리한다.

```bash
docker compose logs --no-color > "$run_dir/containers.log"
./cleanup.sh
```

cleanup은 컨테이너·네트워크·named volume을 삭제하고 호스트 증적·로그는 보존한다.
재실습은 빈 환경의 시작 단계부터 진행한다. 검증 상태는 `metadata.yml`에 기록했다.

## 선택: 내부 전체 회귀

독자 경로의 정리를 마친 빈 환경에서만 실행한다. `run-smoke.sh`는 기동·DDL·
모든 입력·관찰·두 작업 제출/취소를 수행하며 같은 핵심 SQL을 재사용한다.
직접 단계별 실습을 마친 환경에 이어서 실행하지 않는다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
printf '%s\n' "$smoke_dir"
./run-smoke.sh "$smoke_dir"
./cleanup.sh
```

회귀 종료 후 같은 project의 컨테이너·네트워크·volume을 정리한다. 호스트 증적은 보존한다.
