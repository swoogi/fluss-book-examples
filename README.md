# 《Apache Fluss 실전 가이드》 실습 예제

주문 이벤트를 Fluss에 저장하고 Flink SQL로 현재 주문 상태를 만든다. 이어서 고객
정보 조회, 체크포인트 복구, 저장·보존, Paimon 통합 조회와 운영 관찰을 실습한다.

## 시작하기

저장소 전체를 체크아웃하고 [2장 첫 저장과 조회](examples/restructure/first-storage/)의
README부터 따라간다. 예제마다 별도의 Compose 프로젝트와 데이터를 사용한다. 공통
스크립트와 빌드 파일을 공유하므로 개별 디렉터리를 옮기지 말고 원래 위치에서 실행한다.

기본 환경은 Fluss 1.0.0, Flink 2.3.0, 컨테이너의 Java 17이다. 호스트에는 Docker와
Compose v2, Bash, Python 3를 준비한다. 장별 추가 도구와 포트는 해당 README에
있다. 첫 빌드에는 이미지와 의존성을 내려받을 네트워크와 디스크 공간이 필요하다.

| 장 | 실습 |
|---:|---|
| 2 | [첫 저장과 조회](examples/restructure/first-storage/) |
| 3 | [주문 이력에서 현재 상태 만들기](examples/restructure/order-pipeline/) |
| 4 | [Lookup Join과 캐시 최신성 비교](examples/restructure/lookup-freshness/) |
| 5 | [체크포인트에서 상태와 입력 복원](examples/restructure/checkpoint-recovery/) |
| 6 | [파티션과 버킷의 저장 위치 확인](examples/restructure/storage-layout/) |
| 7 | [현재 행·변경 로그·스냅샷의 보존 비교](examples/restructure/storage-lifecycle/) |
| 8 | [RustFS 원격 로그 읽기와 장애 복구](examples/restructure/remote-log/) |
| 9 | [Paimon 반영과 통합 조회 비교](examples/restructure/lakehouse-union/) |
| 10 | [Prometheus와 Grafana에서 적체와 해소 관찰](examples/restructure/observability/) |
| 11 | [TabletServer 재시작 전후 결과 비교](examples/restructure/storage-restart/) |
| 12 | [반복 부하에서 한 가지 조건 비교](examples/restructure/load-comparison/) |

1장은 Fluss를 도입하는 이유와 각 구성요소의 역할을 설명한다.
[주문 입력과 기대 결과](examples/restructure/order-contract/)는 여러 실습에서 공유한다.

실습을 마치면 필요한 컨테이너 로그와 결과를 먼저 저장한 뒤 해당 예제의
`./cleanup.sh`를 실행한다. 이 명령은 해당 실습의 컨테이너·네트워크·데이터 볼륨을
삭제한다. 장별 `metadata.yml`에 기존 검증 상태와 실행 환경을 기록했다.

이 저장소는 저자 검토용이다. 예제 라이선스와 책 판본에 대응하는 태그는 확정 후 안내한다.
