# E1 입력·처리·저장 관측

D2의 주문 PK 테이블과 Paimon 계층화 흐름에 작은 관측 화면을 붙인다. e1/e2를
계층화한 뒤 해당 Flink tiering 작업을 취소한다. 이 상태에서 e3/e4를 입력하면
Paimon의 이전 snapshot과 Fluss catalog의 최신 Union Read가 다르다. 계층화를
다시 시작한 뒤 두 결과가 일치하는 시점을 job 상태, metric sample, snapshot과
offset으로 대조한다. D1의 객체 저장소 중단 실습은 이 예제에 포함되지 않는다.

**학습 목표**

- 테이블 입력률, tiering 읽기량, lake에 반영되지 않은 로그 레코드 수를 구별한다.
- exporter 접속 여부와 Flink job 실행 상태를 구별한다.
- 작업 취소 전후의 전체 행과 snapshot/offset을 같은 관측 시간창으로 비교한다.
- 없는 metric sample을 0으로 해석하지 않고 데이터 결과로 판정을 보완한다.

**실습 준비**

- 예제 위치: `examples/restructure/observability/`.
- SQL 주문 테이블 및 D2의 계층화/Union Read 절차를 먼저 이해한다.
- Docker/Compose·Bash·호스트 Python 3·curl·rg가 필요하다. 보조 프로그램의 추가 Python
  패키지는 없다. Lake 행 읽기는 D2 이미지에 들어 있는 Java 보조 도구를 재사용한다.
- Fluss 1.0.0, Flink 2.3.0/Java 17, Paimon 2.0.0을 사용한다.
  Prometheus 3.13.1, Grafana 13.1.0은 이 예제에서 고정한 이미지다.
- D2와 같은 단일 호스트 공유 파일 경로를 사용한다. 객체 저장소, 다중 호스트,
  인증/ACL/TLS, 복제 내구성과 운영 처리량은 이 경로의 판정 범위에 포함되지 않는다.
- 이번 실행의 Docker 할당은 4 CPU·약 7.7 GiB였다. 최소 요구량으로 일반화하지 않는다. TaskManager process memory는 2048 MiB다.
  실제 호스트 메모리·CPU·디스크 여유에 따라 준비와 조회 시간이 달라진다.
- 이미지 다운로드와 최초 D2 이미지 빌드에 네트워크와 디스크 공간이 필요하다.

## 구성과 주소

아래 명령은 예제 디렉터리에서 실행한다. E1은 `fluss-book-observability`라는
별도 Compose project를 사용한다. D2의 Compose, SQL, tiering 제어기, 기대 행,
Lake 행 읽기와 metadata 관찰기를 한 원본으로 유지한다. E1 디렉터리를 단독으로
복사하면 실행할 수 없다. 저장소의 `lakehouse-union/`과 `common/`이 함께 필요하다.

`compose.sh`와 단계별 wrapper는 `environment.sh`에서 실제 Docker 실행 파일의
경로를 먼저 보존하고, 제한된 `bin/docker` 전달기를 PATH의 앞에 둔다. 전달기는
D2의 정확한 `docker compose -f <D2>/docker-compose.yml` 호출에만 E1 overlay와
project 이름을 넣는다. 그 외 Docker 호출은 원래 실행 파일로 그대로 전달한다.
이 설정은 wrapper 자식 프로세스에만 적용된다. D2 원본 파일을 수정하지 않는다.
직접 `docker compose -f docker-compose.yml`로 overlay만 실행하지 않는다.

| 소비자 | 설정·컨테이너 주소 | 호스트 기본 주소 | 역할 |
|---|---|---|---|
| Fluss 서버 | `FLUSS_PROPERTIES` → `/opt/fluss/conf/server.yaml` | RPC 미게시 | 서버·스토리지 설정, Prometheus reporter |
| SQL/tiering | `coordinator-server:9123`, `tablet-server:9123` | RPC 미게시 | 같은 Compose network에서 Fluss 접속 |
| Flink JM/TM | `FLINK_PROPERTIES` → `/opt/flink/conf/config.yaml` | REST `127.0.0.1:18085` | JobManager/TaskManager, reporter plugin 소비 |
| Prometheus | `prometheus/prometheus.yml` | `127.0.0.1:19090` | 네 exporter의 HTTP pull |
| Grafana | `grafana/provisioning/`, `grafana/dashboards/e1.json` | `127.0.0.1:13001` | 입력·처리·저장 신호의 한 시간창 |
| raw collector | `coordinator-server:9249` | `127.0.0.1:19249` | Coordinator `/metrics` |
| raw collector | `tablet-server:9249` | `127.0.0.1:19250` | TabletServer `/metrics` |
| raw collector | `jobmanager:9250` | `127.0.0.1:19251` | Flink JM `/metrics` |
| raw collector | `taskmanager:9250` | `127.0.0.1:19252` | Flink TM `/metrics` |
| Fluss/Flink probe | `/warehouse`, `/remote-data` 공유 volume | 호스트 경로와 별도 | snapshot 및 offset sidecar 읽기 |

기본 공개 포트는 모두 loopback에 바인딩한다. `FLINK_UI_PORT`,
`PROMETHEUS_PORT`, `GRAFANA_PORT`, `COORDINATOR_METRICS_PORT`,
`TABLET_METRICS_PORT`, `JOBMANAGER_METRICS_PORT`, `TASKMANAGER_METRICS_PORT`로
충돌을 조정할 수 있다. 별도 프록시 주소를 사용하면 `FLINK_REST_URL` 또는
`PROMETHEUS_URL`도 조정한다. 서비스 이름은 Compose network 안의 주소이며
여러 호스트의 운영 DNS나 advertised listener 설정을 대신하지 않는다.

Grafana 로그인은 실습 전용 `admin / local-e1-only`다. 실제 운영에서는 접속 경계,
자격 증명, TLS 종단, 인증된 principal과 ACL 권한, 데이터 보존 및 백업 책임을
별도로 설계한다. 이 예제의 RF=1과 공유 volume으로 운영 가용성을 판단하지 않는다.

## 설정 위치와 실습 전용 간격

E1 overlay의 `FLUSS_PROPERTIES`와 `FLINK_PROPERTIES`는 D2의 여러 줄 문자열을
대체한다. 따라서 reporter를 더하면서 D2의 저장소·메모리 설정도 보존했다.
D2 원본 설정이 바뀌면 overlay의 해당 문자열도 대조해야 한다. SQL, Java probe,
Dockerfile은 E1에 복사하지 않고 D2 파일을 사용한다.

Fluss Coordinator와 TabletServer의 reporter는 `metrics.reporters: prometheus`,
`metrics.reporter.prometheus.port: 9249`로 켠다. Flink JM/TM은
`metrics.reporters: prom`, `metrics.reporter.prom.factory.class`,
`metrics.reporter.prom.port: 9250`으로 켠다. 두 프로세스는 다른 컨테이너라 같은
9250을 사용한다. D2 Flink distribution의
`plugins/metrics-prometheus/flink-metrics-prometheus-2.3.0.jar`가 필요하다.
Reporter 포트는 Fluss RPC listener 또는 Flink REST 포트와 별개다.

Prometheus `scrape_interval: 2s`는 **실습 전용 설정**이다. 기본값 1분보다 짧게
설정해 짧은 SQL 입력과 tiering 취소 전후에 sample을 얻을 기회를 늘린다.
더 많은 HTTP 요청과 시계열 저장 비용이 발생하며 2초보다 짧은 작업은 여전히
scrape에서 빠질 수 있다. 운영 간격은 목표 관측 해상도, target 수, 부하 및 보존
기간에 맞춰 결정한다. 원시 collector도 각 capture가 끝난 뒤 2초 간격으로
다시 읽으므로 엄밀한 2초 샘플러가 아니다. HTTP 요청 실패 시 각 요청 상한은
5초이며 sample에는 요청 시작·종료 UTC를 각각 기록한다.

D2의 `table.datalake.freshness: 30s`는 같은 기능 실습의 전용 설정이다. 의미와
기본값·운영 조정 기준은 D2 README를 따른다. 대기 상한은 freshness/SLA가 아니다.

## 직접 상태 변경과 관찰

먼저 빈 E1 환경에서 이미지와 서비스를 준비한다. 기존 결과가 있다면 아래 정리
절차를 먼저 수행하고 다시 시작한다. 각 관측 증적 디렉터리는 새 절대 경로를 쓴다.
`observe-metrics.sh`는 GET 요청과 호스트 증적 저장만 수행한다. SQL 행 조회는
D2의 읽기 SQL을 실행하므로 임시 batch SELECT job이 생길 수 있지만 데이터를
입력하거나 tiering job을 변경하지 않는다.

```bash
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
./compose.sh build jobmanager
./compose.sh pull prometheus grafana
./start.sh
./wait-for-flink.sh --timeout 90
./run-sql.sh 01-setup.sql
./run-sql.sh 02-write-initial.sql
./start-tiering.sh
```

`start-tiering.sh` 출력의 32자리 job ID를 저장한다.

```bash
printf '출력된 최초 작업 ID: '
read -r first_job_id
./wait-for-job-state.sh "$first_job_id" RUNNING --timeout 180
./wait-for-rows.sh expected/frozen.rows 180
./observe-lake.sh
./observe-union.sh
./observe-metadata.sh
./observe-metrics.sh --output "$run_dir/initial" --label initial
```

Paimon과 Fluss catalog 모두 `expected/frozen.rows`의 e1/e2 전체 7열 행인지 읽는다.
metadata 출력에서 snapshot ID, `fluss-offsets` URI, offset sidecar 내용을 확인한다.

다음 제어기는 tiering 작업만 취소하고 REST의 CANCELED를 최대 60초 기다린다.
기존 작업이 멈춘 뒤 두 주문의 현재 값을 SQL로 갱신한다.

```bash
./cancel-tiering.sh "$first_job_id"
./observe-metrics.sh --output "$run_dir/frozen" --label frozen
./run-sql.sh 04-write-updates.sql
./wait-for-job-state.sh "$first_job_id" CANCELED --timeout 60
./observe-lake.sh
./observe-union.sh
./observe-metadata.sh
./observe-metrics.sh --output "$run_dir/lagging" --label lagging
```

이때 Paimon은 e1/e2이고 snapshot/offset은 취소 뒤 값에서 전진하지 않는다.
Fluss catalog Union Read는 `expected/latest.rows`의 e3/e4가 돼야 한다.
실습의 고정 데이터에서 D2가 관찰한 snapshot 1/offset 2와 최신 행을 대조하되,
숫자 자체를 일반 제품 보장으로 해석하지 않는다. 다른 tiering job이 같은 테이블을
처리하면 이 정지 조건이 깨지므로 실행 중인 job ID도 함께 확인한다.

```bash
./start-tiering.sh
printf '출력된 새 작업 ID: '
read -r second_job_id
./wait-for-job-state.sh "$second_job_id" RUNNING --timeout 180
./wait-for-rows.sh expected/latest.rows 180
./observe-lake.sh
./observe-union.sh
./observe-metadata.sh
./observe-metrics.sh --output "$run_dir/catchup" --label caught-up
```

재개 뒤 Paimon과 Union Read 전체 행이 e3/e4로 일치하고 snapshot 및 offset이
전진하는지 읽는다. D2 고정 데이터의 다음 snapshot/offset은 2/6이었다.
이 예제는 snapshot 전진과 전체 행 일치를 판정하며 그 숫자를 강제로 만들지 않는다.

## 시계열과 작은 화면

[Grafana E1 화면](http://127.0.0.1:13001/d/fluss-book-e1)에서 초기 반영부터 재개
후 확인까지 같은 UTC 시간 범위를 지정한다. 처음과 마지막 관측 결과의
`started_utc`·`ended_utc`를 범위의 기준으로 사용한다. ‘lake에 아직 반영되지
않은 로그 레코드’ 패널의 `orders_latest / bucket 0` 선에서 적체 증가와 해소를
읽고 같은 구간의 작업 상태, Paimon 스냅샷, 전체 행을 대조한다.
`queries.json`에서 각 질의의 필터, 단위와 해석 범위를 확인한다.
원시 시계열에서 실제 label과 값을 확인한다.

| 신호 | 해석 | 이 신호로 판정할 수 없는 것 |
|---|---|---|
| `messagesInPerSecond` | Fluss 테이블 기록률, records/s | 처리 완료, end-to-end latency |
| tiering `readBytes` | 해당 job 시작 뒤 누적 읽기량, bytes | 레코드 수·lake commit 완료 |
| tiering `readBytesPerSecond` | 60초 window의 읽기량, bytes/s | 실제 freshness 또는 현재 순시값 |
| bucket `pendingRecords` | local log와 tiered lake log 사이 레코드 차이 | 최신 PK 행 수, 정확한 누락 주문 수 |
| bucket `timestampLag` | local log와 tiered lake log timestamp 차이, ms | 주문 event time 기준 SLA |
| coordinator `tierLag` | 마지막 성공 tiering 이후 시간, ms | 입력이 없어도 증가할 수 있어 backlog와 같지 않음 |
| `up` | exporter scrape 성공 여부 | tiering RUNNING/CANCELED 또는 행 정합성 |

Fluss/Flink exporter는 counter를 Prometheus GAUGE로 내보낼 수 있다. 위 두 Meter는
이미 rate이므로 `rate(messagesInPerSecond[...])`나 `rate(readBytesPerSecond[...])`로
다시 계산하지 않는다. 누적 `readBytes`는 새 job에서 다시 시작하므로 취소 전후 job
ID를 합쳐 하나의 증가 counter로 해석하지 않는다. 응답의 전체 labels와 raw
`HELP`/`TYPE`를 증적에 보존한다.

Reporter `up` panel은 접속 확인용이다. 처리 상태는 REST `jobs/overview`와 job ID로
읽고 `markers.json`의 상태 변경 UTC와 대조한다. 짧은 SQL job의 task metric이
없거나 종료 뒤 tiering reader metric이 사라지면 `missing-sample`로 남긴다.
빈 series와 관측된 0은 다르다. API 실패는 `request-error`로 구별한다.

## 전체 회귀와 증적

전체 경로를 반복할 때만 `run-smoke.sh`를 사용한다. 이 명령은 서비스를 시작하고
테이블·데이터·tiering job을 변경한다. 단계별 관찰기와 달리 빈 E1 project의
컨테이너 및 volume을 확인하며, 기존 자원이 있으면 실패한다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
./run-smoke.sh --evidence "$smoke_dir"
```

9장 이미지가 준비돼 있으면 위 명령에 `--skip-build`를 추가할 수 있다. 회귀는 초기 행,
취소, 최신 입력/고정 lake, 재개/일치 순서로 진행한다. 4개의 reporter target 모두
정상인지 최대 90초 기다린다. 계층화 작업 RUNNING 최대 180초, 취소 최대 60초,
Paimon 예상 행 최대 180초, SQL Client 최대 120초를 사용한다. 취소된 상태에서
새 입력을 관찰한 뒤 최대 12초 안에 서로 다른 두 scrape 시각을 확인하고 재개한다.
이는 상태 전환을 놓칠 확률을 낮추는 관측 조건이다.

`markers.json`, `phase-*.json`, `metrics-*/`, `samples/*/observation.json`,
`metric-ranges.json`과 원시 `.prom` 파일에 시간창, REST job 상태, query 응답 전체
labels·samples, 누락 여부를 저장한다. snapshot JSON에는 실제 offset sidecar가
들어 있다. 회귀 성공은 전체 행 비교와 snapshot 전진·reporter 접속 판정을 뜻한다.
`summary.json`의 query availability와 실제 숫자를 검토해야 관측 주장 범위를
정할 수 있다. 후보 metric의 존재·정지/회복 방향을 성공 출력만으로 확정하지 않는다.

회귀 끝에는 화면과 raw metric을 읽을 수 있도록 서버를 남긴다. 실패한 경우에도
증적과 컨테이너 로그를 보존하며 스스로 취소 상태를 복구하거나 자원을 삭제하지 않는다.
`metadata.yml`의 실행 상태는 실제 기록을 검토한 뒤 갱신한다.

## 종료와 문제 해결

수동 실습을 마치면 삭제 전에 필요한 metadata, 전체 행, raw samples와 컨테이너 로그를 호스트에 저장한다.
그다음 E1 전용 컨테이너·network·volume을 삭제한다. 호스트 증적은 보존한다.

```bash
./save-logs.sh "$run_dir/containers.log"
./cleanup.sh
./compose.sh ps -a
./volume-list.sh
```

`cleanup.sh`는 전달기를 통해 E1 project에만 `down --volumes --remove-orphans`를
실행한다. D2 project와 호스트 증적은 다른 경로다. 재실습은 빈 환경 준비부터 시작한다.

- target DOWN이면 Prometheus target의 `lastError`와 raw endpoint 오류를 먼저 읽는다.
  reporter plugin·포트·컨테이너 주소와 process 로그를 대조한다. Flink REST가 정상이어도
  reporter가 없으면 metric 수집은 실패할 수 있다.
- scalar environment override 때문에 D2 설정이 빠지면 공유 경로 또는 tiering이 실패한다.
  `./compose.sh config`로 실제 병합 설정을 확인한다.
- Union Read가 최신이고 lake가 이전이면 해당 tiering job 상태를 확인한다. 이 회귀에서는
  취소 상태의 예상 결과이며 자동으로 job을 재개하지 않는다.
- metadata observation 중 snapshot이 바뀌면 관찰기는 불안정한 조합을 내보내지 않고
  실패한다. 입력과 tiering 상태를 확인한 뒤 같은 읽기를 새 증적 경로에서 반복한다.
- SQL Client의 기한·행 waiter 기한이 끝나면 직전 log와 REST 상태를 저장한다.
  정합성 실패를 0 또는 빈 행으로 대체하지 않는다.
- 시계열 이름 또는 label이 다르면 raw `.prom`과 API 결과에서 실제 값을 먼저 확인하고
  `queries.json` 및 dashboard를 함께 고친다. 0.9 dashboard를 그대로 가져오지 않는다.

## 공식 근거와 실행 경계

단계별 전체 행·snapshot·offset·시계열을 비교했다. Grafana 화면 검증일과
검증 범위는 `metadata.yml`에서 확인할 수 있다.

- [Fluss 1.0 metric reference source](https://github.com/apache/fluss/blob/v1.0.0/website/docs/maintenance/observability/monitor-metrics.md): scope/name, 단위, tiering 신호의 의미.
- [Fluss 1.0 metric reporters](https://fluss.apache.org/docs/1.0/maintenance/observability/metric-reporters/): reporter 설정 위치, pull port, metric type mapping.
- [Flink 2.3 metric reporters](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/metric_reporters/): plugin factory와 Prometheus metric mapping.
- [Flink 2.3 plugins assembly](https://github.com/apache/flink/blob/release-2.3.0/flink-dist/src/main/assemblies/plugins.xml): reporter JAR 배포 위치.
- [Prometheus configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/): scrape interval 기본값 및 timeout 설정.
- [D2 README](../lakehouse-union/README.md): 같은 SQL·tiering·전체 행·공유 경로 실습.
