# TabletServer 프로세스 재시작

이 예제는 Fluss 1.0.0의 단일 TabletServer를 중단한 동안 요청이 어떻게 끝나는지와,
프로세스를 같은 named volume으로 다시 시작한 뒤 고정된 PK 행을 읽을 수 있는지 관찰한다.
replication factor 1 조건에서 다른 replica의 가용성을 시험하지 않으며 볼륨·호스트 손실
복구나 Flink checkpoint 복원을 검증하지 않는다.

## 준비와 기준선

- Docker Compose v2·Bash·Python 3·curl·rg가 필요하다. Python 추가 패키지는 없다.
  이번 Docker 할당은 4 CPU·약 7.7 GiB이며 최소 사양이나 성능 보장이 아니다.
- Flink UI는 `http://127.0.0.1:18086`이다. 다른 예제와 동시에 실행하지 않는다.
- 동일 Docker 호스트의 named volumes를 사용한다. 객체 저장소와 Paimon table/tiering은
  비활성화한다. Fluss metadata/snapshot 공유 경로와 TabletServer의 local data volume은
  별도다.
- Flink 2.3.0, Java 17, Fluss 1.0.0과 첫 저장 실습의 connector image를 재사용한다. 이 예제는
  Java source build를 요구하지 않는다.
- connector image가 호스트에 없다면 `../first-storage`에서 `docker compose build jobmanager`를
  실행해 같은 image tag를 준비한다. `start.sh`는 호스트에 없는 공개 이미지
  `apache/fluss:1.0.0`과 `zookeeper:3.9.2`를 내려받는다. 처음 기동하려면 네트워크 연결이 필요하다.

저장소 루트에서 실행한다. `start.sh`는 Flink REST의 `/overview`에 TaskManager가
한 대 이상 등록될 때까지 최대 90초 기다린다. 기한을 넘기면 서버 로그를 확인한다.

```bash
cd examples/restructure/storage-restart
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
(cd ../first-storage && docker compose build jobmanager)
./start.sh &&
  ./run-sql.sh 01-setup.sql &&
  ./run-sql.sh 02-write-initial.sql &&
  ./observe-before.sh
```

`01-setup.sql`은 D2의 7-field schema에서 Lakehouse 옵션을 제거해 테이블을 만든다.
`02-write-initial.sql`이 같은 고정 fixture의 e1/e2를 기록한다. 기준선은
다음 두 행 모두를 포함해야 한다.

```text
ord-00000001|cus-000001|created|15000.00|e1|1|2026-10-01T00:00:01Z
ord-00000002|cus-000002|created|18000.00|e2|1|2026-10-01T00:00:02Z
```

timestamp 문자열 출력은 SQL client 표시 형식에 따라 달라질 수 있다. 키·상태·금액·event ID·
version·시간 전체를 기록하고 실제 기대값과 대조한다. DDL·초기 쓰기와 각 유한 batch 조회는
각각 90초 제한 안에서 끝나야 한다. 이는 서버 준비·실습 결과 확인의 상한이지 제품 SLA가 아니다.

## TabletServer 중단과 복구

중단과 재시작은 서로 다른 명령이다. 실패한 조회를 실행하기 전 필요한 현재 컨테이너 로그를
저장한다.

```bash
docker compose logs --no-color tablet-server coordinator-server > "$run_dir/tablet-server-before-stop.log"
./stop-tablet-server.sh
docker compose ps
./observe-down.sh
docker compose logs --no-color tablet-server coordinator-server > "$run_dir/tablet-server-during-stop.log"
./start-tablet-server.sh
```

중단 중 SQL 요청은 최대 35초 뒤 종료된다. 비0 종료만으로 실패 경로를 확인했다고
판정하지 않는다. 출력·server/client log에서 TabletServer가 내려간 상태와 실제 connect/
leader 또는 metadata의 alive TabletServer 부재 진단이 연결돼야 한다. 문법 오류, connector 오류, 무관한 타임아웃은 유효한
관찰이 아니다. 이 조회는 예상 실패이므로 스크립트가 원래 비영 종료를 그대로 반환한다.
예상치 못하게 query/job이 남아 있으면 실행 화면의 job을 식별해 취소하고 취소 결과를 증거에
포함한다.

TabletServer가 다시 등록되고 Fluss 요청이 가능해진 뒤, 같은 SQL을 다시 조회한다.

```bash
docker compose ps
./observe-before.sh
```

복구 판정은 process 상태만으로 끝내지 않는다. 두 키의 전체 7개 필드가 기준선과 일치하고
조회가 성공해야 한다. 재시작 명령은 기존 `tablet-data` volume을 그대로 붙인다. volume을
직접 삭제하거나 서버만 다른 빈 volume으로 교체하지 않는다.

실패 시 복구 경로는 `./start-tablet-server.sh`를 실행하고 server log에서 startup 실패를
확인한 뒤 동일한 `./observe-before.sh`를 다시 수행하는 것이다. 이 명령은 최대 90초인 한 번의
조회이며, 최대 180초의 자동 재시도는 전체 회귀 `run-smoke.sh`가 수행한다. 복구 여부가 불분명한 동안
데이터 volume을 정리하지 않는다.

## 정리

필요한 SQL 출력과 로그를 이번 실행의 결과 폴더에 저장한 뒤 환경을 정리한다.

```bash
docker compose logs --no-color > "$run_dir/storage-restart.log"
./cleanup.sh
```

`cleanup.sh`는 이 Compose project의 컨테이너·네트워크·volume을 삭제한다. 별도 reset 스크립트는
없다. 다시 실행할 때는 빈 환경에서 첫 단계부터 시작한다.

## 전체 회귀

`run-smoke.sh`는 예제 전용 Compose project와 named volume이 비어 있는지 확인한 뒤 Flink REST의
TaskManager 등록을 기다리고, DDL·e1/e2 입력·전체 행 확인·TabletServer 중단 요청·복구 조회를
순서대로 수행한다. baseline 입력/조회는 90초, 중단 중 조회는 35초, 복구 뒤 전체 행 조회는
최대 180초로 제한한다. TabletServer 중단 중에는 실제 연결·leader 오류 또는 `Alive tablet server is empty` 진단이 있어야
통과한다. query가 만든 Flink job이 남으면 runner가 REST `PATCH`로 취소하고 최종 상태를
기록한다. 이 runner는 실습 상태를 변경하므로 개별 `observe-*` 명령과 구분한다.

회귀를 먼저 실행할 때도 위의 커넥터 이미지를 준비한다. 공개 이미지가 로컬에
없으면 `docker compose pull coordinator-server zookeeper`로 미리 받는다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
./run-smoke.sh --evidence "$smoke_dir"
```

회귀 결과, job state, container inspect/logs, volume identity와 Docker 자원 요약은 지정한
호스트 증거 디렉터리에 저장된다. 실패 시 자동으로 정리하지 않는다. 필요한 출력을 먼저
확인한 다음 `cleanup.sh`를 별도로 실행한다.

## 주장과 검증 상태

동일한 볼륨에 대한 프로세스 재시작 후의 관찰은 process restart 조건만 설명한다. replication
factor 1의 짧은 정지는 다른 server/host에 복제본이 없음을 전제로 하므로 HA·장애 허용 시간·
복제 내구성·호스트 손실 복구로 확대하지 않는다. Flink job을 재시작하지 않아 checkpoint
복원과도 구별한다.

검증 상태와 범위는 `metadata.yml`에 기록했다.
