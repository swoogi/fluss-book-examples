# 고객 Lookup 캐시 최신성 비교

Fluss 1.0.0의 Primary Key Table을 고객 기준 정보로 사용해 Flink 2.3 Lookup Join의
`NONE`과 `PARTIAL` 캐시가 고객 갱신 뒤 새 주문 결과에 미치는 차이를 관찰한다. 각 경로는
별도 database에서 실행하며 한 번에 지속 job 하나만 유지한다.

이 예제는 주문 계약 `book-orders-v1`의 e1과 e3 및 고객 기준 행을 사용한다. e1은
Orion Trading의 bronze 고객 정보를 결과에 저장한다. `customers`의 현재 행을 gold로
갱신하고 직접 확인한 뒤 e3를 처리한다. NONE 경로의 e3는 gold, PARTIAL 경로의 e3는
5분 write TTL 안에서 캐시된 bronze를 기대한다. e1 결과는 두 경로 모두 bronze로 남는다.
Lookup Join은 고객 테이블 갱신으로 이전 결과를 다시 계산하지 않는다.

**학습 목표**

- 처리 시각 Lookup과 이벤트 시각의 과거 고객 정보 조회를 구분한다.
- `NONE`과 `PARTIAL`이 고객 갱신을 새 입력에 반영하는 시점을 비교한다.
- 캐시 miss/hit과 캐시 엔트리 수를 Flink REST metrics에서 관찰한다.

**실습 준비**

- SQL, 3장의 주문 Log와 현재 상태 파이프라인을 알고 있어야 한다.
- 예제 경로는 `examples/restructure/lookup-freshness/`다.
- Docker Compose·Python 3를 사용한다. 공개 포트는 loopback 18087이며 TaskManager는
  2 slot·process memory 2048m으로 설정한다. 실행 조건은 4 CPU·약 7.7GiB ARM64 Docker다.
  전체 환경의 최소 자원이나 운영 권장값을 측정한 수치는 아니다.
- Flink 컨테이너 이미지는 `../first-storage/Dockerfile.flink` 빌드 컨텍스트를 사용한다.
- 시간 민감 구간(e1 적재에서 e3 최종 확인까지)은 자동 제어하고 케이스별 최대 180초다.

## 단계별 실행

예제 디렉터리에서 빈 환경을 기동한다. Docker에는 이번 실습의 환경 하나만 띄운다.

```bash
mkdir -p results
run_dir=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$run_dir"
docker compose build jobmanager
docker compose up -d --no-build
python3 check.py ready --evidence "$run_dir"
./run-sql.sh sql/01-create-none.sql
./run-sql.sh sql/02-seed-none.sql
./run-sql.sh sql/03-start-none.sql
python3 check.py compare --case none --evidence "$run_dir"
python3 check.py observe --case none --stage final --evidence "$run_dir"
python3 check.py cancel --case none --evidence "$run_dir"
./run-sql.sh sql/01-create-cache.sql
./run-sql.sh sql/02-seed-cache.sql
./run-sql.sh sql/03-start-cache.sql
python3 check.py compare --case cache --evidence "$run_dir"
python3 check.py observe --case cache --stage final --evidence "$run_dir"
```

`compare`는 작업 실행·초기 상태를 확인한 뒤 e1 입력 → bronze 결과 확인 → 고객 gold
갱신 → 고객 현재 행과 기존 e1 확인 → e3 입력 → 최종 결과 확인을 수행한다. 각 SQL과
중간 결과를 화면에 표시하며 시간에 민감한 구간은 180초로 제한한다. 비교 도중 수동으로
입력을 추가하지 않는다. 같은 비교를 다시 실행하려면 빈 환경에서 시작한다.

`observe`는 조회만 수행한다. `--stage`는 기대 상태를 고르는 옵션이며 데이터를 만들거나
갱신하지 않는다. `running`은 지속 작업과 실제 병렬도를 확인하고, `cancel`은 CANCELED
확인까지 기다린다. 각 단계의 기록은 `$run_dir`에 저장된다.

## 결과 판정

`primed` 단계는 e1의 전체 출력 행이 bronze인지 확인한다. PARTIAL은 이 시점의 cache miss와
`numCachedRecords`를 저장한다. gold 갱신 뒤 `updated`는 고객 현재 행이 gold이고
기존 e1 결과는 여전히 bronze인지 확인한다. `final`은 e1과 e3 전체 행을 검사한다. PARTIAL
경로는 e3의 bronze 결과와 `hitCount` 증가도 확인한다.

Metrics는 각 vertex/subtask의 Flink REST metric 목록에서 `hitCount`, `missCount`,
`numCachedRecords` 식별자를 찾은 뒤 값을 읽는다. `numCachedRecords`는 cache key 엔트리
수다. `lookup.cache` 기본값은 NONE이며 만료·크기 옵션은 기본 미설정이다. PARTIAL은
적어도 하나의 퇴거 조건이 필요하다. 실습은 `lookup.partial-cache.max-rows='100'`과
`lookup.partial-cache.expire-after-write='5min'`을 사용한다. expire-after-access는
설정하지 않아 hit으로 write 만료 기한을 연장하지 않는다. 두 숫자는 실습용 값이다.
오래된 값 허용 시간·조회 부하·키/행 크기·병렬 인스턴스 수를 측정해 운영값을 정한다.

두 시점의 지표를 저장한 파일에서 `hit_delta`와 각 지표 ID를 확인한다.

```bash
python3 -m json.tool "$run_dir/cache-metric-comparison.json"
```

지표를 확인했으면 캐시 작업을 취소한다.

```bash
python3 check.py cancel --case cache --evidence "$run_dir"
```

별도 probe를 이용한 만료 후 재조회는 이 최소 비교에서 실행하지 않는다. 만료 뒤 새 조회가
gold를 반환하는지와 cache miss/만료 관측은 미검증이다. 기존 e1 결과를 재입력하거나
수정해 만료를 판정하지 않는다.

## 정리와 진단

필요한 컨테이너 로그와 evidence를 저장한 뒤 전용 volume을 삭제한다.

```bash
docker compose logs --no-color > "$run_dir/containers.log"
./cleanup.sh
```

실패 시 evidence의 `failure.json`, 단계별 `.log`, `jobs-at-failure.json`을 확인한다.
SQL timeout은 부분 출력을 로그에 보존한다. 재실행은 `cleanup.sh`로 빈 환경을
만든 뒤 시작한다. 관찰은 제한 시간 뒤 마지막 관측 행과 기대 행을 오류에 표시한다.

## 선택 회귀

위 환경을 `cleanup.sh`로 정리한 뒤 별도 빈 환경에서 실행한다. `smoke`는 DDL·seed·
작업 시작·비교·취소까지 수행하며 조회 전용 명령이 아니다. 동일 compare 코드를 재사용한다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
printf '%s\n' "$smoke_dir"
./run-smoke.sh "$smoke_dir"
./cleanup.sh
```

검증 상태는 `metadata.yml`에 기록했다.
