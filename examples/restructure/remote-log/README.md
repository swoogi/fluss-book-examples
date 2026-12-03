# D1 원격 로그와 과거 읽기

Log Table의 과거 범위가 로컬 로그 사본에서 정리된 뒤에도 같은 데이터를 읽는지,
객체 저장소 접근이 끊기면 어떤 오류가 발생하는지 확인하는 실행 초안이다.
단일 Log Table·Bucket·TabletServer·복제 계수 1을 사용한다. Flink SQL이 고정 입력과
읽기를 처리하며, Java 관찰기는 테이블 ID와 offset RPC만 조회한다. Python 도구는
준비 상태와 SQL 결과를 판정하고 증적을 저장한다.

**검증 상태: `author-review` / `tested`, 저자 검토 대기.** 2026-10-01 에이전트가
빈 환경에서 이미지·Java 관찰기 빌드, 기동, 유한 SQL 입력, tiering, 정상·중단·복구
읽기와 cleanup을 순서대로 실행했다. 전체 회귀 종료 코드는 0이다. 자동 실행은
각 단계의 `result.json`·`reader-generation.json`과 로그를 호스트에 저장한다.

## 준비

저장소 루트에서 `cd examples/restructure/remote-log`로 이동한다. Docker Compose,
Bash, Python 3, `rg`가 필요하다. 호스트에 Java나 Maven을 설치할 필요는 없다.
Docker가 이미지와 Maven Central JAR를 다운로드할 수 있어야 한다.
Flink TaskManager의 프로세스 메모리는 2048m이다. 여기에 JobManager, Fluss 두
서버, ZooKeeper와 RustFS 자원이 더 필요하다. 전체 최소 CPU·메모리·디스크 요구량은
아직 측정하지 않았다. 실제 실행 환경은 aarch64 Docker Linux, CPU 4개, 메모리
8,309,272,576바이트(약 7.74 GiB)였다. 이 조건을 최소 요구량으로 해석하지 않는다.
200개 payload의 원문은 약 800 KiB이며 SQL 로그는 그보다 크다.

| 위치 | 공개 포트 기본값 | 용도 |
|---|---:|---|
| Flink | 18094 | Web UI와 등록 상태 조회 |
| RustFS | 19010 | S3 API |
| RustFS | 19011 | 콘솔 |

모든 호스트 공개 포트는 `127.0.0.1`에 바인딩한다. 충돌하면 `FLINK_UI_PORT`,
`RUSTFS_API_PORT`, `RUSTFS_CONSOLE_PORT`를 변경한다. 실습 전용 자격 증명은
`rustfsadmin/rustfsadmin`이다. RustFS는 `1.0.0-beta.12`, 객체 관찰 도구는 공식
Fluss Quick Start의 `rustfs/rc:v0.1.36`을 사용한다. 예제 채택은 저자 검토 대상이다.

## 설정과 입력 계약

Fluss 서버의 `FLUSS_PROPERTIES`는 `docker-compose.yml`에 있다. 원격 경로는
`s3://fluss/remote-data`이며, 서버 이미지 설정 경로를 맞추기 위해 `remote.data.dir`와
`remote.data.dirs`를 같은 값으로 둔다. S3 endpoint·region·path style과
AssumeRole ARN·STS endpoint는 공식 RustFS Quick Start와 같은 경로를 사용한다.
SQL reader는 Fluss 서버가 제공하는 파일 접근 설정·delegation token을 사용한다.
SQL 프로세스에서 원격 파일을 읽을 수 있도록 JobManager·TaskManager·SQL client
이미지의 `/opt/flink/lib`에 `fluss-fs-s3-1.0.0.jar`를 배치한다.

`Dockerfile.flink`은 첫 저장 실습과 같은 Flink 이미지·connector 해시를 사용한다.
S3 JAR는 Maven Central 게시 SHA1 `cba3c6eaea80cb74f4d3d5456c85ffdb28e795e8`와
다운로드 파일을 대조했고, 계산한 SHA256 `5226480ec1905e7b90f5684fa7736580ed0be0de082697f82fb467bbe99a8a00`으로
Docker ADD를 고정했다. 이는 파일 다운로드 확인이며 제품 실행 검증은 아니다.

| 실습 전용 설정 | 기본값 | 실습값·위치 | 효과와 비용 |
|---|---|---|---|
| `log.segment.file-size` | 1024m | 16kb·TabletServer | 작은 입력으로 segment roll. 파일·요청 증가 가능 |
| `remote.log.task-interval-duration` | 1min | 2s·TabletServer | 관리 작업을 자주 수행. 복사·정리 완료 시간 보장 없음 |
| `table.log.tiered.local-segments` | 2 | 1·CREATE TABLE | 복사한 과거 로컬 사본 정리. 원격 의존성 증가 |

운영 환경에서는 처리량, 객체 요청 비용과 복구 요구를 함께 측정해 값을 정한다.
위 값은 운영 권장값이 아니다. 로그 TTL은 기본값을 유지하며 자동 원격 삭제 시험은
추가하지 않는다. `RUSTFS_UNSAFE_BYPASS_DISK_CHECK`도 작은 로컬 실습 환경의
기동을 위한 기존 후보 설정이다. 저장 장치 적합성 판정을 대신하지 않는다.

`sql/02-input.sql`의 유한 VALUES 입력은 seq 0..199를 만든다. 각 payload는
`SHA2(CONCAT(CAST(seq AS STRING), ':', block), 256)`을 block 0..63 순서로
연결한 4096개 ASCII 문자다. 서로 다른 해시 블록을 사용해 같은 문자를 반복했을 때
압축되는 조건을 피한다. 20행씩 10개의 동기 INSERT를 순서대로 완료해 writer의
완료 경계를 만든다. 작은 파일과 SQL 작업 수가 늘어나는 실습 조건이다.
실제 segment 경계는 관찰값으로 확인한다. seq와 실제 log offset을 같은 값으로
가정하지 않는다. 원문 입력은 SQL 파일에 있으며 런타임 fixture 생성기는 없다.

## 단계별 실행

이 예제 폴더에서 시작한다. 실행마다 `results` 아래에 새 폴더를 만든다.
`set -o pipefail`은 `tee`로 로그를 저장할 때 앞 명령이 실패하면 파이프라인도
실패로 처리한다. 한 줄씩 실행하고 실패한 단계의 로그를 확인한 뒤 진행한다. 준비 상태 관찰 한도는 150초이며
`start-cluster.sh` 전체의 한도는 180초다. SQL client는 정상 조회 120초, 장애 조회
35초, tiering 관찰은 120초, 새 reader 등록은 80초다. 이미지 build 시간은 별도다.
각 한도는 실습 도구가 대기를 끝내는 기준이며 제품 완료 시간 보장이 아니다.

```bash
set -o pipefail
mkdir -p results
evidence=$(mktemp -d "$PWD/results/run.XXXXXXXX")
printf '%s\n' "$evidence"
docker compose build jobmanager
./start-cluster.sh
./run-sql.sh sql/01-create.sql 2>&1 | tee "$evidence/ddl.log"
./observe-metadata.sh 2>&1 | tee "$evidence/metadata-empty.log"
./run-sql.sh sql/02-input.sql 2>&1 | tee "$evidence/input.log"
./storage-state.sh 2>&1 | tee "$evidence/storage-after-input.log"
./wait-tiering.sh 2>&1 | tee "$evidence/tiered.log"
```

DDL 뒤 latest offset은 0, 입력 뒤 earliest는 0이고 latest는 종료 경계인 200을
기대한다. 입력을 다시 실행하면 같은 테이블에 200행을 추가한다. 재실습은 cleanup
후 빈 환경부터 시작한다. `wait-tiering.sh`는 입력을 추가하거나 로컬 파일을 지우지
않는다. 같은 테이블 ID·Bucket 0의 원격 `.log` 객체가 두 개 이상 있고, 시작 offset
0의 원격 파일이 있으며, 로컬 로그 디렉터리는 존재하지만 시작 offset 0 파일이 없는
조건을 함께 기다린다. 전체 객체·파일 경로를 증적에 출력한다. 디렉터리와 UUID·offset
파일명은 고정 태그의 내부 관찰 경로이며 공개 API 계약으로 사용하지 않는다.

다음은 정상 환경의 새 reader 조회다.

```bash
./fresh-reader.sh "$evidence/healthy"
./verify-read.sh "$evidence/healthy"
```

`fresh-reader.sh`는 TaskManager 컨테이너만 재생성하는 명시적 제어 명령이다.
TaskManager에는 임시 파일 volume이 없다. 도구는 새 컨테이너의 IP로 등록을 확인하고
`/tmp/fluss`에 파일이 없는 상태를 `reader-generation.json`에 기록한다.
Fluss 저장 상태와 RustFS 데이터는 이 단계에서 유지한다. 같은 reader 세대로
probe를 반복할 수 없다. 다시 읽으려면 새 증적 경로로 fresh reader를 준비한다.
이미 기록이 있는 경로를 지정하면 TaskManager를 재생성하기 전에 중단한다.

검증 도구는 `sql/observe.sql`의 batch `$changelog` 쿼리를 실행한다. earliest부터
시작해 실행 시점의 latest offset을 종료 경계로 삼는다. 실제 offset 0..199가 한 번씩
출력되고 seq 집합 0..199와 모든 payload 문자가 일치해야 통과한다.
화면에는 처음·마지막 두 행의 offset·seq·payload 크기와 해시를 보여 준다.
4096문자 payload 전체는 `sql-read.log`, 행별 판정은 `result.json`에 저장한다.
정상 읽기 성공만으로 원격 경로를 결론내리지 않고 파일 상태와 다음 접근 장애를
함께 대조한다. reader의 원격 다운로드 진단도 `reader-query.log`에 보관한다.

객체 저장소 중지·장애 조회·복구는 각각 별도 명령이다.

```bash
./stop-storage.sh
./fresh-reader.sh "$evidence/unavailable"
./expect-remote-unavailable.sh "$evidence/unavailable"
./restore-storage.sh
./fresh-reader.sh "$evidence/recovered"
./verify-read.sh "$evidence/recovered" "$evidence/healthy"
./storage-state.sh 2>&1 | tee "$evidence/storage-after-recovery.log"
```

장애 probe는 RustFS가 중지됐는지 확인한 뒤 같은 과거 범위를 조회한다. SQL은
35초까지 기다린다. reader의 원격 다운로드 실패, RustFS/S3 endpoint와 실제
HTTP·연결·S3 오류가 조회 시작 이후 로그에 함께 있어야 예상 장애로 판정한다.
다운로더가 재시도해 SQL 자체는 관찰 한도에 도달할 수 있다. 한도 초과 자체나 행 수
불일치, SQL 구문 오류·의존성 오류는 성공 조건이 아니다. 장애 probe는 저장소를
자동 복구하지 않는다. 복구 명령은 최대 60초 동안 RustFS health check를 기다린다.
복구 조회의 두 번째 인수는 정상 조회 디렉터리다. 도구는 그 안의
`result.json`을 열어 200개 offset 각각에서 seq와 payload 해시를 대조한다.
두 이벤트의 위치가 바뀌면 그 offset을 출력하고 실패한다. 정상 읽기 기록이
없으면 복구 결과를 확정할 수 없다.

이번 정상 조회 증적에서 원격 로그 객체는 시작 offset 0, 20, 40, 60, 80, 100,
120, 140, 160의 아홉 개였고 로컬에는 시작 offset 180의 활성 세그먼트 한 개가
남았다. reader는 원격 로그 아홉 개를 다운로드했고 전체 200행의 실제 offset과
4096문자 payload가 일치했다. 따라서 원격 0..179와 로컬 180..199를 함께 읽은
결과이며 전체 범위를 원격에서만 읽었다고 해석하지 않는다.

중단 조회는 종료 코드 1로 실패했다. TaskManager 로그의 실제 원인은
`UnknownHostException`과 `Unable to execute HTTP request: rustfs`였다. 이 Compose
환경에서 중지한 서비스 이름을 해석할 수 없는 조건이 원격 S3 파일 접근을 실패시켰다.
복구 조회도 같은 200행의 전체 payload·offset에 일치했고 원격 파일 아홉 개를
다시 다운로드했다. 복구 전후의 원격 객체·로컬 활성 파일 경계가 동일했다.

## 전체 회귀와 종료

전체 회귀는 빈 실습 환경에서 시작한다. `run-smoke.sh`는 build·DDL·입력·reader
재생성·RustFS 중지·복구·cleanup까지 상태를 바꾸며 위 단계 명령을 재사용한다.
실패한 경우에도 컨테이너 로그를 저장한 뒤 장 전용 컨테이너·네트워크·데이터 volume을
삭제한다. 호스트 증적은 남긴다. 단계별 실습에서는 로그를 저장하고 마지막에
`cleanup.sh`를 직접 실행한다.

```bash
./cleanup.sh "$evidence"
```

정리가 끝나면 같은 예제 폴더에서 회귀용 결과 경로를 새로 만든다.

```bash
mkdir -p results
smoke_dir=$(mktemp -d "$PWD/results/smoke.XXXXXXXX")
./run-smoke.sh "$smoke_dir"
```

실제 출력·등록 조건·segment 경계·오류·복구와 종료 로그는 지정한 경로에 저장된다.
`summary.txt`의
`smoke=completed author_review=pending`과 `cleanup.log`의 `cleanup=complete`를
확인한다. 호스트 결과 파일은 정리 후에도 남는다.

## 오류 판정과 범위

- 기동 실패: 포트 충돌, 이미지/JAR 다운로드, RustFS 데이터 권한과 health check를 확인한다.
- tiering 미충족: 고정 입력 offset이 200인지, 실제 닫힌 segment와 S3 경로가 생성됐는지 확인한다.
  로컬 로그를 직접 삭제해 조건을 만들지 않는다.
- 읽기 실패: `sql-read.log`의 SQL 진단과 `reader-query.log`의 다운로드 진단을 함께 확인한다.
  payload가 잘려 출력되면 4096문자 전체 비교에서 실패한다.
- 장애 오판정 방지: 실제 원격 다운로드/endpoint/접근 오류가 없으면 timeout을 장애 확인으로 인정하지 않는다.

이번 시험은 객체 저장소 서비스 접근 중단과 재접근을 다룬다. HA, 복제·노드 손실,
데이터 손상 복구, RustFS 전체 S3 API 호환성·운영 내구성은 판단 범위에 포함하지 않는다.

## 공식 근거

확인일 2026-10-01. 고정 Fluss 태그를 기준으로 조사했고 실행과 구분한다.

- [Flink Reads v1.0.0](https://github.com/apache/fluss/blob/v1.0.0/website/docs/engine-flink/reads.md): Log `$changelog` bounded batch·earliest/latest 경계.
- [Flink SQL 준비 v1.0.0](https://github.com/apache/fluss/blob/v1.0.0/website/docs/engine-flink/getting-started.md): reader의 filesystem JAR 배치.
- [S3 filesystem v1.0.0](https://github.com/apache/fluss/blob/v1.0.0/website/docs/maintenance/tiered-storage/filesystems/s3.md), [Flink Quick Start](https://github.com/apache/fluss/blob/v1.0.0/website/docs/quickstart/flink.md): RustFS endpoint·AssumeRole/STS.
- [ConfigOptions v1.0.0](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/config/ConfigOptions.java): 실습 설정 기본값·scanner 임시 경로.
- [FlussPaths v1.0.0](https://github.com/apache/fluss/blob/v1.0.0/fluss-common/src/main/java/org/apache/fluss/utils/FlussPaths.java), [RemoteLogDownloader](https://github.com/apache/fluss/blob/v1.0.0/fluss-client/src/main/java/org/apache/fluss/client/table/scanner/log/RemoteLogDownloader.java): 내부 파일 경로·reader 다운로드 및 오류 진단.
