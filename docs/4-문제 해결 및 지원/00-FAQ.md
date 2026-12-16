# FAQ

### Q. 잘못된 key를 넘기면 어떻게 되나요?

`IllegalArgumentException`이 발생합니다. key는 다음 조건을 모두 만족해야 합니다.

- 최대 4,000 bytes
- 빈 문자열 불가
- 공백, `\n`, `\r`, null byte(`\0`) 포함 불가
- 구분자(기본 `:`)를 포함하면 앞부분을 prefix로 해석
- prefix는 `-`로 시작할 수 없고 허용 문자가 제한됨

### Q. value의 최대 크기는 얼마인가요?

서버로 전송되는 최종 바이트가 한도를 초과하면 `IllegalArgumentException`이 발생합니다. 

아래는 Transcoder 기준이며, Transcoder 설정으로 변경할 수 있습니다.

- **Key-Value**: 직렬화 후 크기가 압축 임계값(기본 16 KB)을 넘으면 **GZIP으로 압축**하며, **압축 후** 크기가 **1 MB**를 초과하면 예외가 발생합니다. 따라서 원본이 1 MB를 넘어도 압축 결과가 1 MB 미만이면 저장됩니다.
- **Collection 요소**: 압축하지 않으며, **직렬화한 크기**가 **32 KB**를 초과하면 예외가 발생합니다.

### Q. mKey, bKey에는 어떤 제약이 있나요?

- `mkey`(Map): null 불가, 최대 250 bytes, 빈 문자열 불가, 공백·제어문자 불가
- `bkey`(B+Tree) `long`: 음수 불가(`>= 0`)
- `bkey`(B+Tree) `byte[]`: null 불가, 최대 31 bytes

위반 시 모두 `IllegalArgumentException`이 발생합니다.

### Q. 연속 타임아웃이 쌓이면 어떻게 되나요?

연속으로 발생한 타임아웃 횟수가 임계값을 넘으면 해당 노드와의 연결을 재설정합니다.

임계값은 `setTimeoutExceptionThreshold()`로 조정할 수 있습니다. 기본값과 동작 상세는 [ConnectionFactoryBuilder](../3-세부%20설정%20및%20기능/00-ConnectionFactoryBuilder.md#timeout-및-reconnect)를 참고하세요.

### Q. 연산 큐가 가득 차면 어떻게 되나요?

입력 큐(input queue)는 크기가 제한된 큐이며(기본 `opQueueLen` = 16,384), 큐가 가득 찬 상태로 `opQueueMaxBlockTime`(기본 10초) 동안 자리가 나지 않으면 `IllegalStateException`이 발생합니다.

이는 보통 캐시 노드 장애나 네트워크 지연으로 I/O 스레드가 큐를 비우지 못해 연산이 적체될 때 나타납니다. 두 값 모두 `ConnectionFactoryBuilder`로 조정할 수 있습니다. ([ConnectionFactoryBuilder](../3-세부%20설정%20및%20기능/00-ConnectionFactoryBuilder.md#operation-queues))

### Q. ZooKeeper 연결이 끊기면 클라이언트는 멈추나요?

멈추지 않습니다. ZooKeeper 연결 관리는 캐시 노드 I/O와 분리된 별도 스레드(`CacheManager`)에서 수행됩니다.

- ZooKeeper 연결이 끊겨도 기존 캐시 노드와의 연결과 진행 중인 요청은 그대로 유지됩니다.
- 다만 ZooKeeper가 끊긴 동안에는 **캐시 노드 목록의 변경(추가/제외)이 반영되지 않습니다.**
- `CacheManager`는 백그라운드에서 ZooKeeper 재연결을 시도합니다.

### Q. 캐시 노드 하나에 장애가 생기면 다른 노드 요청도 실패하나요?

아닙니다. ZooKeeper로 연결하는 `ArcusClient`의 기본 `FailureMode`는 **`Cancel`**입니다.

- 장애가 발생한 노드로 향하는 연산은 취소됩니다(해당 `future`가 취소/실패 처리).
- 다른 정상 노드로 향하는 요청은 그대로 처리됩니다.
- 장애 노드는 지수 백오프 방식으로 재연결을 시도합니다.

### Q. `ArcusClient` 하나를 여러 스레드가 공유해도 되나요?

`ArcusClient`는 thread-safe 하기 때문에 여러 스레드가 동시에 호출해도 안전합니다.

사용자 스레드는 연산을 큐에 넣기만 하고, 실제 네트워크 I/O는 클라이언트 내부의 단일 I/O 스레드가 처리하는 producer/consumer 구조입니다. 따라서 다수 스레드가 하나의 인스턴스를 동시에 호출해도 안전합니다.

### Q. `ArcusClientPool`은 요청을 어떻게 분산하나요?

요청마다 풀 안의 클라이언트를 **무작위로 선택**하여 처리합니다.

### Q. `exp`(만료 시간)는 어떻게 해석되나요?

`exp`는 초 단위 정수이며, Arcus Java Client는 값을 **변환하거나 검증하지 않고 그대로 서버로 전달**합니다. 의미론은 memcached/Arcus 서버 규약을 따릅니다.

- `0`: 만료되지 않음(영구)
- 양수: 현재 시각으로부터의 상대 시간(초)
- `2592000`(30일) 초과: 상대 시간이 아닌 **절대 Unix 시각**으로 해석됨

클라이언트에는 `exp`에 대한 범위 검증이 없으므로, 의도한 만료 동작은 서버 규약에 맞춰 값을 전달해야 합니다.
