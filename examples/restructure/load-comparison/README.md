# E3 한 변수 부하 비교

고정 크기 행을 하나의 Fluss Log Table에 append하면서 애플리케이션이 기다리지 않고
유지할 수 있는 future 수를 1과 64로 바꾼다. 조건마다 새 테이블을 사용하고 3회씩
교차 실행한다. client append 호출부터 future 완료까지의 지연과 마지막 flush를
포함한 쓰기 처리량을 비교한다. SQL 주문 파이프라인의 종단 지연을 측정하는 예제가 아니다.

**학습 목표**

- 애플리케이션 future 수, writer RPC 수, 테이블 Bucket·복제 계수를 구별한다.
- 고정 조건·반복 순서·원시 표본·전체 데이터 검증을 연결해 비교의 유효성을 판단한다.
- 중앙값과 반복 범위를 함께 읽고 CPU·메모리 관찰 시간창의 한계를 설명한다.

**실습 준비**

- 예제 경로는 `examples/restructure/load-comparison/`이다.
- Fluss Log Table, append와 Bucket offset, Docker Compose를 알고 있어야 한다.
- Docker Compose·호스트 Bash·Python 3를 쓴다. Python은 orchestration과 저장 결과
  비교만 맡으며 SDK 처리기를 대체하지 않는다. 이미지 안의 Java 17 helper는
  append future의 시작·완료 시각과 실제 payload를 확인하는 측정용이다.
- Fluss는 1.0.0이고 Java 17이다. 첫 저장 예제에서 만든 Fluss 1.0.0 connector JAR를
  Java API classpath로 재사용한다. Flink 서버·SQL job은 이 측정 경로에 없다.
- 먼저 다른 실습 환경을 정리하고 한 환경만 실행한다. 같은 Docker CPU·메모리 할당과
  디스크 여유를 6회 동안 유지한다. 준비·이미지 다운로드에는 네트워크가 필요하다.
  Docker 할당량의 최소 합격선을 이 비교에서 정하지 않는다.
- 공개 포트는 loopback의 Coordinator metrics `19259`, TabletServer metrics `19260`뿐이다.
  각각 `COORDINATOR_METRICS_PORT`, `TABLET_METRICS_PORT`로 충돌을 조정할 수 있다.
  Fluss RPC는 Compose network 내부 서비스 주소를 사용한다.
- readiness 상한은 90초, 한 run의 호스트 제어 상한은 120초다. Java 측정 쓰기 구간은
  90초, 검증 scan은 30초를 사용한다. 이 값들은 실행 제한이며 성능 기준이 아니다.

## 조건과 측정 위치

| 항목 | 두 조건에 동일하게 적용하는 값 |
|---|---|
| 측정 변수 | `max_app_in_flight` 1 또는 64 |
| seed | `20261001` |
| 측정 행 / warm-up | 2,000 / 200 |
| payload | 같은 seed로 생성한 128 ASCII bytes |
| row schema | `sequence_no BIGINT`, `event_id STRING`, `payload STRING` |
| 테이블 | run마다 새 Log Table, Bucket 1, RF 1 |
| writer 배치 대기 | `client.writer.batch-timeout=5ms` |
| writer RPC 상한 | `client.writer.max-inflight-requests-per-bucket=5` |
| writer ack | `client.writer.acks=all` |
| 서버·저장소 | 같은 Coordinator/TabletServer, 같은 로컬 named volumes |
| 반복 순서 | `a01(1), b01(64), b02(64), a02(1), a03(1), b03(64)` |

이 실험은 외부에서 초당 입력을 고정하지 않는다. 앞서 보낸 future가 완료되면 다음
append를 보낼 수 있는 closed-loop 입력이다. 따라서 입력률은 관측된 처리량으로 기록한다.
`max_app_in_flight`는 Java 측정기 내부 future queue의 상한이다. 제품의 writer RPC
상한과 같은 설정으로 설명하지 않는다. JSON의 `max_in_flight`도 같은 애플리케이션 상한을 담는다.

행을 준비한 뒤 시간 측정을 시작한다. 별도 writer로 200행 warm-up을 완료하고,
미리 만든 2,000행 각각의 append 시작·future 완료 시간차를 저장한다. row 생성,
테이블 생성과 warm-up은 측정 처리량 분모에서 빠지며, 측정 writer 생성·append·마지막
flush와 모든 future 대기는 들어간다. sample별 latency는 append 직전부터 완료
callback까지다. 전체 쓰기 시간에는 queue 상한 때문에 생산자가 기다린 시간도 들어간다.

`src/LoadComparisonApp.java`는 기존 CH28의 append queue 측정 방법을 사용하며,
`PerformanceBenchmarkApp.payload()`와 `percentile()`를 같은 classpath에서 재사용한다.
Dockerfile은 기존 Java 원본을 그대로 COPY하고 새 adapter와 함께 컴파일한다.
Fluss 1.0 실행 환경과 이번 실험의 고정 조건을 사용한다.

### 실습 전용 batch timeout

Fluss의 `client.writer.batch-timeout` 기본값은 100ms다. 이 값은 덜 채워진 batch에
다음 행이 더 모일 수 있도록 기다리는 상한이다. future 상한이 1이면 한 행의 완료를
기다린 뒤 다음 행을 보내므로 2,000행에 대한 대기 누적이 길어질 수 있다.

이 예제는 **실습 전용 설정**으로 두 조건 모두 5ms를 적용한다. 실행 확인 시간을
줄이는 효과가 있지만 작은 batch와 요청·CPU 부담을 만들 수 있으며 기본 설정에서의
처리량을 나타내지 않는다. 운영 값은 실제 행 크기·입력 패턴·허용 지연·요청 비용으로
결정한다. 한 조건에만 적용하거나 운영 권장값으로 소개하지 않는다. RPC 상한 5와
acks `all`도 두 조건에 동일하게 명시한다. RF 1 실험이므로 이 ack 설정으로 복제
내구성을 입증하지 않는다.

## 전체 비교를 준비하고 실행한다

내려받은 예제의 루트에서 시작한다. 먼저 커넥터가 든 첫 저장 이미지와 측정 이미지를
빌드한다. 같은 터미널에서 비교마다 홈 아래에 새 결과 폴더를 만들고 출력된 경로를 기록한다.

```bash
cd examples/restructure/load-comparison
docker compose -f ../first-storage/docker-compose.yml build jobmanager
./compose.sh build benchmark-client
evidence=$(mktemp -d "$HOME/fluss-load.XXXXXXXX")
echo "$evidence"
./run-comparison.sh --skip-build --evidence "$evidence"
```

`run-comparison.sh`는 빈 전용 Compose 환경을 확인하고 서버·테이블·데이터를 만든다.
한 번의 결과 이름에 6개 반복을 묶으며, 기존 evidence나 전용 container/volume이 있으면
실패한다. 비교 데이터와 host 보고서에 같은 run ID가 들어간다. 마지막에 서버를
남겨 결과를 확인할 수 있게 한다. `run-smoke.sh`도 같은 전체 구현을 호출한다.

이 묶음은 반복 순서·고정 환경을 보존하고 시간창을 함께 수집하기 위한 제어 경로다.
핵심 측정은 `run-one.sh`가 사용하는 Java append loop이며 원고의 발췌와 같은 코드다.
상태를 조회하는 명령에서 새 부하를 시작하거나 서버를 재시작하지 않는다.

관찰 단계에서는 기존 실행의 전체 데이터와 환경만 읽는다. 같은 테이블에 입력을
다시 하지 않는다. 아래 검증은 warm-up까지 포함한 2,200개의 offset·sequence·event ID와
payload 전체 내용을 대조한다. Table 생성·append·flush를 수행하지 않는다.

```bash
./verify-run.sh a01 1 "$evidence/observe-a01"
./observe-environment.sh --output "$evidence/environment-observation.json"
./compare-results.sh "$evidence"
```

`verify-run.sh`는 Java scanner를 실행할 임시 client container만 만든다. 결과가
새 절대 경로에 저장되며 기존 측정 결과를 덮어쓰지 않는다. `compare-results.sh`는
저장된 파일만 읽고 비교 JSON/Markdown을 다시 작성한다. 재측정 명령이 아니다.

## 원시 결과와 유효성 판정

`results/result-<run_id>.json`에서 다음을 확인한다.

- `latency_samples=2000`, `write_errors=0`, `verified=true`.
- `verified_rows`, `verified_offsets`, `verified_event_ids`, `verified_payloads` 모두 2,200.
- `latest_offset=2200`이고 검증 전후 같은 값. 전체 sequence는 0부터 2,199까지.
- `bucket_count=1`, `replication_factor=1` 및 두 조건의 모든 고정 필드 일치.
- `write_started_epoch_ms`·`write_finished_epoch_ms`가 원시 latency 및 resource 관측과 연결됨.

원시 지연은 `results/latencies-<run_id>.csv`의 sample index, sequence, nanoseconds에
남는다. 비교기는 모든 CSV 행과 표본 수를 다시 읽고 nearest-rank p50/p95/p99/p100을
계산해 JSON과 대조한다. latency bin count도 실제 표본에서 계산한다. bin 경계는
분포를 표시하는 구간이며 합격선이 아니다. throughput은 2,000 / 실제 쓰기 시간이다.

전체 payload 검증은 길이만 비교하지 않는다. 같은 seed로 만든 문자열과 모든 행의
문자열이 같고, event ID와 sequence·offset까지 일치해야 통과한다. 따로 저장한
`payload_sha256`은 입력 조건 추적용이며 행 내용 검증을 대신하지 않는다.

재검사가 실패하면 이전 `comparison.md`와 `comparison.json`을 지우고 제외 사유를
`comparison-failure.json`에 남긴다. 다시 통과하면 실패 기록을 지우고 비교표를 갱신한다.
원시 측정 자료는 보존한다.

`comparison.md`에는 각 반복의 p50/p95/p99와 records/s가 있고, 조건별 중앙값·최솟값·
최댓값·변동계수가 이어진다. p99의 중앙값은 세 반복 p99의 중앙값이다. 모든 반복의
원시 latency를 합친 p99로 바꾸지 않는다. 결과 하나의 값만으로 조건 효과를 판정하지 않는다.

오류·누락 표본·전체 행 불일치가 있으면 해당 결과는 유효한 비교에 들어가지 않는다.
환경이 바뀌거나 서버가 OOM·재시작 상태에 들어가면 전체 비교를 중단한다. 실패 증적을
보존하고 정리한 뒤 새 환경에서 다시 시작한다. 실패 run만 조용히 추가해 성공한
3회에 맞추지 않는다.

## CPU·메모리·저장소의 시간창

`environment.json`, `environment-before/after-<run_id>.json`에는 실제 Docker CPU·메모리
할당, host OS/architecture, 이미지 digest, server container ID·시작 시각·restart count,
볼륨·자원 제한 및 실제 저장 공간 관찰값을 담는다. 확인하지 못한 storage 명령은
`missing`과 오류로 기록한다. CPU·메모리·이미지·configuration 또는 서버 시작 상태가
바뀌면 비교하지 않는다.

`resources-<run_id>.jsonl`은 Coordinator/TabletServer의 `docker stats` 원시 값을
요청 시작·종료 UTC와 함께 저장한다. CPU%, memory, network/block I/O는 Docker가
보고한 값이다. 전체 client run에는 metadata 준비, warm-up, 측정 append와 scan이
포함된다. 원시 표본을 쓰기 시작·종료 시각과 대조하되 짧은 조건은 쓰기 시간창의
sample을 얻지 못할 수도 있다. 그 경우 `intervals_overlapping_write=0`으로
누락을 표시하며 CPU 사용량 0이라는 결론을 내리지 않는다.

비교 요약의 peak CPU·memory는 전체 client run의 관찰값이다. append만의 자원
원가로 계산하지 않는다. network/block I/O는 container 누적값이며 두 조건의 쓰기
구간만 떼어낸 값이 아니다. 이전 run의 새 테이블이 같은 서버에 남으므로 물리적
저장량이 늘어날 수 있다. 입력 격리는 테이블 수준이며 독립 호스트 수준이 아니다.

## 결과 해석과 정리

하나의 future만 허용하면 생산자가 자주 기다리고, 64개를 허용하면 여러 행이
writer batch에 모일 기회가 생긴다. 실제 처리량·latency 변화는 실행 결과에서 읽는다.
이 관찰에는 한 호스트의 스케줄링·JVM·배치 대기가 섞여 있다. 결과를 Flink SQL,
Lookup Join, Lakehouse freshness, 여러 client, 복제 또는 원격 저장소의 운영
성능으로 확대하지 않는다.

측정 결과·원시 표본·configuration·container 로그를 저장한 뒤 전용 자원을 삭제한다.
호스트에 저장한 파일은 정리 후에도 남는다. 같은 예제 폴더에서 다시 측정하려면 아래
정리가 끝난 뒤 첫 실행 블록의 `evidence=$(mktemp …)` 줄부터 반복한다.

```bash
./save-logs.sh "$evidence/containers-before-cleanup.log"
./cleanup.sh
./compose.sh ps -a
```

writer future가 예외로 끝나면 해당 `failure-<run_id>.json`과 client log를 읽는다.
기한 초과일 때 제어기는 그 run의 측정 client container만 제거하며 서버를
재시작하거나 데이터 입력을 보완하지 않는다. JSON이 없다는 사실도 완료되지 않은
run으로 판정한다. evidence 파일의 수와 성공 문자열만으로 검증을 대신하지 않는다.

## 공식 근거와 상태

확인일 2026-10-01. 실행·해석의 검토 상태는 `metadata.yml`에서 관리한다.

- [Fluss 1.0 Java Client](https://fluss.apache.org/docs/1.0/clients/java/): 연결, append writer, LogScanner.
- [Fluss v1.0.0 ConfigOptions](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/config/ConfigOptions.java): batch timeout, writer RPC 상한·ack, replication factor의 타입과 의미.
- [Fluss v1.0.0 AppendWriter](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/table/writer/AppendWriter.java): append future API.
- [Fluss v1.0.0 Admin](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/admin/Admin.java): table metadata·latest offset 읽기.
- [공통 부하 측정 코드](../../ch28-performance-benchmark/src/main/java/kr/areum/flussbook/ch28/PerformanceBenchmarkApp.java): 입력 payload와 percentile 계산을 재사용한다.

## 실행 기록

총 6회 측정에서 전체 행·원시 percentile·고정 환경을 대조했다.
검증 상태와 범위는 `metadata.yml`에 기록했다.
