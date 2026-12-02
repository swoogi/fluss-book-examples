# 주문 입력·결과 계약 자료

[고정 입력과 기대값](fixtures.json)은 `book-orders-v1` 계약을 따른다.
실습은 이 값과 실행 결과를 비교한다.

- `events`·`customers`: 정상 주문 이벤트 4개와 고객 기준 행 2개.
- `normal.milestones`: 입력 단계마다 이력 건수와 현재 행 전체를 대조할 기대값.
- `counterexamples`: 순서 역전·동일 ID 재입력·ID를 바꾼 재발행·ID 충돌의 격리 계약.
- `lookup`: 고객 갱신 전후, 캐시와 일반 조인의 서로 다른 판정 목표.
- `recovery`: 복원할 집계 상태·원본 이력과 실측 checkpoint/offset의 관계.
- `lake`: 같은 주문의 레이크 고정·최신 변경·재반영 비교 목표.

금액은 소수점 두 자리 문자열, 시각은 UTC 밀리초로 저장한다. SQL에서는 각각
`DECIMAL(12, 2)`·`TIMESTAMP_LTZ(3)`으로 변환한다. 배열의 열 순서는 해당 `*_fields`를
따른다. 배송 순서 배열은 외부 파일의 제어 순서이며 Fluss 테이블의 전역 offset이 아니다.
같은 이벤트의 재전송은 같은 ID와 payload를 보존한다. 부정 입력은 정상 이벤트에 섞지 않는다.
