# B2: 완료 checkpoint에서 주문 작업 복원하기

`book-orders-v1`의 e1·e2를 읽은 SQL 작업에 완료 checkpoint를 만든다. e3·e4를
반영한 뒤 TaskManager를 강제 종료하고 같은 작업이 저장한 checkpoint에서 복원되는지
확인한다. 원본 이력, 현재 행, 주문별 집계 상태, 실제 복원 ID와 Source 연산자 출력을
함께 비교한다. 현재 행은 장애 전에 이미 PK Table에 쓰여 있으므로 복원 직후 그 행이
보인다는 사실만으로 재처리 완료를 판단하지 않는다.

초안이며 실행 상태는 `metadata.yml`에서 관리한다. 최종 저자 검토는 별도다.

## 준비

- Docker·Compose, 호스트 Python 3와 SQL·Checkpoint 기본 지식이 필요하다.
- 예제 위치: `examples/restructure/checkpoint-recovery/`.
- Fluss 1.0.0, Flink 2.3.0, Java 17 이미지. Flink 이미지는 `../first-storage`에서 빌드한다.
- Flink UI/REST: `http://127.0.0.1:18088`. 포트를 바꾸면 `FLINK_UI_PORT`와
  `check.py --rest-url`을 함께 맞춘다.
- 시험 조건은 ARM64 Docker 4 CPU·약 7.7GiB다. 최소 자원 요구 사항을 측정한 수치는
  아니다. TaskManager 프로세스 메모리는 2048m, slot은 4개다. 병렬도는 1로 제한하고 관찰 SQL의
  임시 batch 작업도 같은 TaskManager에서 실행한다. 운영 용량 권장값은 아니다.
- Fluss와 Flink의 단일 호스트 공유 volume 두 개와 Tablet의 로컬 데이터 volume을 사용한다. `remote-data`는 Fluss 원격 파일 경로이고,
  `checkpoints`는 Flink checkpoint 경로다. JobManager·TaskManager·SQL Client에
  같은 `/opt/flink/checkpoints` 경로를 마운트한다. 객체 저장소·HA·volume 손실 시험은 아니다.

빈 실습 volume에서 시작한다. `cleanup.sh`는 재실습을 위한 빈 환경을 만든다.
기존 증적과 필요한 컨테이너 로그를 먼저 저장한다.

## 단계별 실행과 관찰

다음 명령은 예제 디렉터리에서 실행한다. `evidence`에는 호스트의 절대 경로를 지정한다.
아래 경로는 예시이며 cleanup 이후에도 남는다.

```bash
mkdir -p results
evidence=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$evidence"
docker compose build jobmanager
docker compose up -d --no-build
python3 check.py ready --evidence "$evidence"
./run-sql.sh sql/01-create.sql
./run-sql.sh sql/02-seed.sql
python3 check.py observe --stage seeded --evidence "$evidence"
```

`ready`는 최대 90초 동안 TaskManager 1개와 slot 4개 이상이 등록되었는지 확인한다.
`seeded`는 이력 e1·e2의 7열 payload와 실측 offset을 읽고, 현재·집계 테이블이 비었는지
확인한다. 서로 다른 주문의 배치 입력은 e2가 e1보다 먼저 저장될 수도 있다.
전역 이벤트 ID 순서를 요구하지 않고 같은 주문의 e1→e3, e2→e4 위치 관계를 비교한다.
각 관찰은 최대 120초 안에 이력·현재·집계 조회의 전체 행이 기대값과 같아야 한다.
seeded 단계의 현재·집계 조회는 각각 `Empty set`을 반환한다. 세 조회 중 결과 하나가
누락되거나 예상 밖 ID의 행이 추가되어 있으면 실패한다.

```bash
./run-sql.sh sql/03-start.sql
python3 check.py running --evidence "$evidence"
python3 check.py observe --stage initial --evidence "$evidence"
python3 check.py sources --evidence "$evidence"
```

`running`은 최대 90초 동안 모든 vertex가 RUNNING이 되고 실제 병렬도가 1인지 읽는다.
작업 이름은 `book-order-recovery`다. 하나의 `EXECUTE STATEMENT SET` 안에서
현재 상태 투영과 `COUNT(*)`·`SUM(order_version)`·`MAX(_log_offset)` 집계를 실행한다.
Source를 공유하는지는 실제 REST plan의 Source vertex 수와 이름으로 확인한다.
`initial`에서 현재 두 행은 created/v1/e1·e2이고 주문별 count=1/sum=1이다.
`last_offset`은 각 주문의 실제 원본 offset 최대값과 같아야 한다.

다음 명령은 수동 checkpoint를 **생성**한다. 같은 evidence 경로에 Job ID·Checkpoint ID와
`session.json`을 기록한다. 이후 장애·복원 단계는 이 파일을 사용한다.

```bash
python3 check.py checkpoint --evidence "$evidence"
```

이 명령은 먼저 initial 전체 행과 Source 출력 건수 2를 확인한다. REST
`POST /jobs/{job_id}/checkpoints`의 trigger를 최대 90초, 완료된 checkpoint 상세를
최대 120초 기다린다. 응답의 실제 ID, 상세 내용과 checkpoint 목록을 저장한다.
Source metric은 최대 60초 동안 등록·갱신을 기다린다. ID를 고정 숫자로 가정하거나
직렬화된 source 상태에서 offset을 해독하지 않는다.

```bash
./run-sql.sh sql/04-append.sql
python3 check.py observe --stage final --evidence "$evidence"
python3 check.py sources --evidence "$evidence"
```

e3·e4를 입력한 뒤 원본 이력은 4행이며 현재 행은 paid/v2/e3, cancelled/v2/e4다.
각 주문은 count=2/sum=3이다. `final`은 모든 payload, 현재 7열, 집계 4열과 실제 offset
관계를 읽는다. 취소는 행 삭제가 아니다.

```bash
python3 check.py fail-taskmanager --evidence "$evidence"
```

이 명령은 final 전체 행과 Source 출력 건수 4를 확인하고 마지막 완료 checkpoint가
저장한 ID와 같은지 검사한다. checkpoint가 진행 중이거나 Flink 작업 시작 후 1시간이
지났으면 장애를 넣기 전에 실패한다. 이후 TaskManager에 SIGKILL을 보내고 서비스의
정지 상태를 유지한다. 모든 SQL vertex가 RUNNING을 벗어나는 조건과 TaskManager가
0개가 되는 조건을 각각 최대 90초 기다려 저장한다. 이 단계가 끝나면 관찰 결과를 읽고
다음 명령을 실행한다.

```bash
python3 check.py restore-taskmanager --evidence "$evidence"
python3 check.py observe --stage final --evidence "$evidence"
```

복원 명령은 같은 TaskManager 서비스를 시작한다. 같은 Job ID의 restored checkpoint ID가
저장한 ID와 같아지는 조건을 최대 120초, 모든 vertex가 RUNNING인 조건을 최대 90초
기다린다. final 전체 행이 장애 전과 같은지 확인하고, 최대 60초 동안 Source 연산자
출력 건수 2와 새로운 task attempt 또는 TaskManager ID를 함께 확인한다. 이어서 두 Sink
작업의 새 실행 시도에서 각각 입력 2건을 확인하고 최종 SQL 행을 다시 조회한다. 이 건수는
완료 checkpoint 뒤의 e3·e4 두 원본 행에 대응한다. 갱신 전 counter, 미등록 metric,
같은 attempt만 관찰되면 성공으로 처리하지 않는다.

## 시간 경계를 묶는 실행과 회귀

단계별 명령으로 중간 결과를 충분히 읽을 수 있다. checkpoint 뒤 대기 시간을 직접
관리하기 어렵다면 initial 관찰까지 진행한 뒤 아래 명령을 사용한다. 수동 checkpoint,
e3·e4 입력, 장애 주입, 복원을 최대 480초의 제어 경로로 묶으며, 입력 SQL과 중간 전체
행 출력은 화면·로그에 남긴다. 데이터를 만들고 프로세스를 제어하는 명령이다.

```bash
python3 check.py run-recovery --evidence "$evidence"
```

## 설정과 증적의 해석

SQL의 `execution.checkpointing.interval='1 h'`는 **실습 전용 설정**이다. 자동 checkpoint가
수동 경계 이후 e3·e4까지 포함하는 일을 줄이기 위해 주기를 길게 둔다. checkpoint를
활성화한 뒤 수동 요청은 따로 수행한다. 기본 interval은 미설정이며 주기 체크포인트는
비활성화된 상태다. 긴 주기를 사용하면 장애 때 다시 읽는 데이터와 복구 비용이 늘 수 있다. 운영에서는 허용 복구 시간·재처리량·checkpoint 비용으로 주기를
정한다. 긴 주기를 운영 권장값으로 사용하지 않는다.

Compose의 `execution.checkpointing.dir`은 Flink가 checkpoint 파일을 쓰고 복원하는 공유
경로다. `checkpoint-init`이 volume 소유자를 Flink 이미지의 uid/gid 9999로 준비한다.
재시작은 fixed-delay, 최대 시도 10회·지연 2초로 구성한다. 이 값도 프로세스 장애를
관찰하는 예제 조건이며 운영 장애 정책의 검증 결과가 아니다.

`check.py sources`는 REST plan, 실제 Source vertex 상세·subtask 상세와 metric 목록을
저장한다. `numRecordsOut`는 task/chain scope로 기록하고,
`Source__… .numRecordsOut` 형태의 **실제 qualified Source 연산자 ID**는 별도로 기록한다.
하나의 Source가 두 분기로 이어지면 task counter는 출력 edge를 합산할 수 있다. 따라서
2→4→복원2의 조건은 고유한 qualified Source counter에만 적용한다. task counter에 같은
숫자를 요구하지 않는다. 실제 Source가 한 개여야 이 예제의 해석과 같으며,
여러 Source가 나타나면 실행 계획과 각각의 counter·attempt를 다시 검토한다.

주요 증적은 `session.json`, `checkpoint-details.json`, `before-failure-checkpoints.json`,
`during-failure-job.json`, `after-restore-checkpoints.json`, `source-attempt-comparison.json`,
`*-sources.json`, `*-available-metrics.json`, `observe-*.json`이다. 회귀는 `summary.json`과
`containers.log`도 저장한다. Source와 Sink 입력 지표·집계 상태·현재 행이 이 조건에서 일치해도 모든
외부 출력의 중복·누락 부재나 역사 Lookup 값의 재현을 입증한 것은 아니다.

## 오류와 마무리

- SQL 작업을 다시 제출해 같은 이름의 작업이 여러 개면 실패한다. 중복 작업을 취소하고
  빈 환경부터 다시 시작한다. `check.py cancel`은 하나의 실습 작업만 취소한다.
- volume 권한이나 공유 경로가 다르면 checkpoint 상세의 failure cause와 컨테이너 로그를
  읽는다. 한 컨테이너의 로컬 파일만으로 공유 checkpoint를 대신하지 않는다.
- 자동 checkpoint ID가 바뀌거나 1시간 경계가 지나면 저장한 이전 ID의 재처리 실험이
  달라진다. `cleanup.sh` 후 첫 단계부터 다시 실행한다.
- REST counter가 등록되지 않거나 기대 관계가 제한시간 안에 나타나지 않으면
  `failure.json`, 실제 metric ID·task attempt를 읽는다. PK 최종 행만 보고 성공으로 바꾸지 않는다.

```bash
python3 check.py cancel --evidence "$evidence"
docker compose logs --no-color > "$evidence/containers.log"
./cleanup.sh
```

작업 취소는 최대 45초 동안 CANCELED를 확인한다. cleanup은 전용 컨테이너·네트워크와
`tablet-data`, `remote-data`, `checkpoints` volume을 삭제한다. 호스트 증적은 보존한다.
`ready`·`running`·`observe`·`sources`는 데이터나 장애 상태를 바꾸지 않는다.

## 선택 회귀

위 실습을 cleanup으로 정리한 뒤 별도 빈 환경에서 수행한다.

전체 회귀는 빈 volume에서 환경을 빌드·기동하고 DDL·초기 입력·작업 제출·수동
checkpoint·추가 입력·장애·복원·작업 취소를 실행한다. 같은 핵심 함수를 재사용한다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
printf '%s\n' "$smoke_dir"
./run-smoke.sh "$smoke_dir"
```


결과와 로그를 저장한 뒤 `./cleanup.sh`로 회귀 환경도 정리한다.

검증 상태는 `metadata.yml`에 기록했다.
