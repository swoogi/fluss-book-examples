# 《Apache Fluss 실전 가이드》 실습 예제

**Flink SQL로 만드는 주문 파이프라인** · 송정욱 지음

[Leanpub에서 영문판 보기](https://leanpub.com/flussguide) · [English lab guide](README.en.md)

두 주문의 상태를 바꿔 가며 Fluss에 쌓이는 이력과 주문별 현재 행을 비교한다.
같은 주문으로 고객 정보 조회, 체크포인트 복구, Paimon 통합 조회와 지연 관측까지 실습한다.

## 처음 실행할 때

1. 전자책의 **실습 자료 ZIP 내려받기**를 눌러 책과 같은 판본을 받는다.
   압축은 전체 폴더 구조를 유지해 푼다. macOS에서는 Colima와 공유되는 홈 디렉터리,
   Windows에서는 WSL 2 Ubuntu의 홈 디렉터리를 사용한다.
2. macOS 터미널 또는 WSL의 Bash에서 압축을 푼 폴더로 이동한다.
   `examples/`와 이 README가 함께 보이는 위치에서 아래 명령을 실행한다.

```bash
docker info
docker compose version
python3 --version
(cd examples/restructure/first-storage && docker compose config --quiet)
```

마지막 명령이 오류 없이 끝나면 [2장 실습 안내](examples/restructure/first-storage/README.md)의
‘단계별 실행과 결과’를 따라간다. 구성 점검 후에도 현재 위치는 압축을 푼 루트다. 첫 실습에서는 주문이 결제 상태로 바뀐 뒤에도 이력에서
이전 생성 이벤트를 읽을 수 있는지 확인한다.

예제는 Fluss 1.0.0, Flink 2.3.0, Java 17을 기준으로 한다. Flink SQL 클라이언트와
Java 도구는 컨테이너에서 실행한다. 장별 추가 도구, 필요한 자원과 포트는 각 README의
준비 절에 있다.

## 장별 실습

1장은 주문을 어디에 저장할지 설명한다. 실행 예제는 2장부터 시작한다.
각 장은 독립된 환경에서 시작하며, 여러 장이 [주문 입력과 기대 결과](examples/restructure/order-contract/README.md)를 공유한다.

| 장 | 실습 |
|---:|---|
| 2 | [첫 저장과 조회](examples/restructure/first-storage/README.md) |
| 3 | [주문 이력에서 현재 상태 만들기](examples/restructure/order-pipeline/README.md) |
| 4 | [Lookup Join과 캐시 최신성 비교](examples/restructure/lookup-freshness/README.md) |
| 5 | [체크포인트에서 상태와 입력 복원](examples/restructure/checkpoint-recovery/README.md) |
| 6 | [파티션과 버킷의 저장 위치 확인](examples/restructure/storage-layout/README.md) |
| 7 | [현재 행·변경 로그·스냅샷의 보존 비교](examples/restructure/storage-lifecycle/README.md) |
| 8 | [RustFS 원격 로그 읽기와 장애 복구](examples/restructure/remote-log/README.md) |
| 9 | [Paimon 반영과 통합 조회 비교](examples/restructure/lakehouse-union/README.md) |
| 10 | [Prometheus와 Grafana에서 적체와 해소 관찰](examples/restructure/observability/README.md) |
| 11 | [TabletServer 재시작 전후 결과 비교](examples/restructure/storage-restart/README.md) |
| 12 | [반복 부하에서 한 가지 조건 비교](examples/restructure/load-comparison/README.md) |

압축을 푼 루트에서 `python3 -m unittest discover -s tools/quality/tests`를 실행하면 SQL 결과에 예상 밖 행이 섞이거나, 복구된 이벤트의 위치가 바뀌거나, 응답 기한을 넘겼을 때 판정기가 실패하는지 확인할 수 있다. 실제 서버를 사용하는 실습은 각 장의 명령을 따른다.

## 실습을 마칠 때

실습마다 새 결과 폴더를 만들고, 결과와 컨테이너 로그를 보관한 뒤 해당 장의 정리 명령을 실행한다.
8장은 수동 실습 폴더를 `./cleanup.sh "$evidence"`에 전달한다. 이어서 전체 회귀를 실행할 때에는 별도 폴더를 사용한다.
이 명령은 그 장의 컨테이너·네트워크·데이터 볼륨을 삭제한다. 호스트에 저장한 로그와
측정 결과는 다시 확인할 수 있다.
