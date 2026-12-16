# ConnectionFactoryBuilder 설정

`ConnectionFactoryBuilder`는 `ArcusClient`의 동작 방식을 커스터마이징하기 위한 빌더 클래스입니다.

기본 설정만으로도 사용할 수 있지만, 네트워크 환경이나 응용의 요구사항에 따라 queue, timeout, reconnect, network, serialization, front cache, replication 관련 옵션을 조정할 수 있습니다.

```java
ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder()
    .setOpTimeout(1000L)
    .setKeepAlive(true);

ArcusClientPool pool = ArcusClient.createArcusClientPool(
    arcusAdminAddress,
    serviceCode,
    cfb,
    4
);
```

## Operation Queues

애플리케이션 요청은 Operation 객체로 변환된 뒤 연산 Queue를 거쳐 처리됩니다.

```text
애플리케이션 요청 -> Input Queue -> Write Queue -> 캐시 서버 -> Read Queue
```

Queue 관련 설정은 클라이언트 내부 처리량과 메모리 사용량에 직접 영향을 줍니다. 특별한 이유가 없다면 기본값 사용을 권장합니다.

### setOpQueueFactory / setWriteOpQueueFactory / setReadOpQueueFactory

각 Queue의 팩토리 객체를 설정합니다.

- `setOpQueueFactory(OperationQueueFactory)`: Input Queue 팩토리 설정
- `setWriteOpQueueFactory(OperationQueueFactory)`: Write Queue 팩토리 설정
- `setReadOpQueueFactory(OperationQueueFactory)`: Read Queue 팩토리 설정

Queue 팩토리는 다음 구현체를 제공합니다.

| 구현체                           | 내부 Queue              | 크기 지정 |
|-------------------------------|-----------------------|-------|
| `ArrayOperationQueueFactory`  | `ArrayBlockingQueue`  | 가능    |
| `LinkedOperationQueueFactory` | `LinkedBlockingQueue` | 불가능   |

기본값은 다음과 같습니다.

- Input Queue: `ArrayOperationQueueFactory`, 크기 `16,384`
- Write Queue: `LinkedOperationQueueFactory`, unbounded
- Read Queue: `LinkedOperationQueueFactory`, unbounded

### setOpQueueMaxBlockTime

Input Queue가 가득 찬 상태일 때, 사용자 스레드가 Operation을 Queue에 등록하기 위해 대기하는 최대 시간을 설정합니다.

- 기본값: `10,000ms`

## Timeout 및 Reconnect

Timeout 및 reconnect 설정은 캐시 서버 응답 지연, 네트워크 단절, 일시적인 timeout 상황에서 클라이언트가 어떻게 대기하고 재연결할지를 제어합니다.

### setOpTimeout

Operation 수행 시 캐시 서버 응답을 기다리는 기본 timeout을 설정합니다.

- 기본값: `700ms`
- 허용값: `> 0`

`future.get()`에서 timeout을 명시하지 않으면 `setOpTimeout()` 값을 기준으로 대기합니다.

```java
future.get();
future.get(700, TimeUnit.MILLISECONDS);
```

### setMaxReconnectDelay

캐시 서버와 연결 문제가 발생했을 때 지수 백오프(exponential backoff) 방식으로 증가하는 재연결 시도 간격의 최댓값을 설정합니다.

- 기본값: `1s`
- 허용값: `> 0`

### setTimeoutExceptionThreshold / setTimeoutDurationThreshold

연속 timeout이 발생했을 때 reconnect 여부를 판단하기 위한 임계값을 설정합니다.

`setTimeoutExceptionThreshold(int)`: reconnect 판단 시 연속 timeout 발생 횟수 임계값을 설정합니다.

> `setTimeoutExceptionThreshold(int)`로 설정한 값은 내부적으로 2를 뺀 값으로 저장됩니다.

- 기본값: `10`
- 최솟값: `2`

`setTimeoutDurationThreshold(int)`: 첫 timeout 발생 시점부터 현재까지의 지속 시간 임계값을 설정합니다.

- 기본값: `1,600ms`
- 허용값: `0` 또는 `1,000 ~ 5,000ms`

다음 두 조건을 모두 만족하게 되면, 캐시 서버와 통신에 문제가 있다고 판단하여 reconnect를 시도합니다.

- timeout이 `TimeoutExceptionThreshold`회 연속 발생 이후
- 첫 timeout 발생 시점부터 `TimeoutDurationThreshold`를 초과

예를 들어 기본 설정에서는 `1.6초` 동안 timeout이 `10회` 연속 발생하게 되면 reconnect를 시도합니다.

| TimeoutExceptionThreshold | TimeoutDurationThreshold | reconnect 조건                               |
|---------------------------|--------------------------|--------------------------------------------|
| `10`                      | `1,600ms`                | 1.6초 동안 timeout이 10회 연속 발생할 경우             |
| `10`                      | `0`                      | timeout이 10회 연속 발생하면 지속 시간과 관계없이 reconnect |

`TimeoutDurationThreshold`를 `0`으로 설정하면 timeout 지속 시간 조건을 사용하지 않습니다. 
이 경우 burst traffic으로 인한 일시적인 timeout에도 reconnect가 발생할 수 있으므로, burst traffic이 잦은 환경에서는 `TimeoutDurationThreshold` 값을 지정하는 것을 권장합니다.

## Serialization

직렬화 관련 설정은 캐시 데이터와 Java 객체 간 변환에 사용할 Transcoder를 지정합니다.

> 자세한 내용은 [Transcoder](01-Transcoder.md) 문서를 참고해주세요.

### setTranscoder

Key-Value 타입 캐시 데이터와 Java 객체 간 변환에 사용할 Transcoder를 설정합니다.

- 기본값: `SerializingTranscoder.forKV().build()`

```java
SerializingTranscoder transcoder = SerializingTranscoder.forKV()
    .maxSize(CachedData.MAX_SIZE)
    .classLoader(this.getClass().getClassLoader())
    .build();

transcoder.setCharset("EUC-KR");
transcoder.setCompressionThreshold(4096);

ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder();
cfb.setTranscoder(transcoder);
```

`SerializingTranscoder` 외에도 `JsonSerializingTranscoder`, `GenericJsonSerializingTranscoder`를 사용할 수 있습니다.

### setCollectionTranscoder

Collection 타입 캐시 데이터와 Java 객체 간 변환에 사용할 Transcoder를 설정합니다.

- 기본값: `SerializingTranscoder.forCollection().build()`

```java
SerializingTranscoder transcoder = SerializingTranscoder.forCollection()
    .maxSize(16384)
    .classLoader(this.getClass().getClassLoader())
    .build();

transcoder.setCharset("EUC-KR");
transcoder.setCompressionThreshold(4096);

ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder();
cfb.setCollectionTranscoder(transcoder);
```

Collection 아이템에 `String`, `Integer` 등 서로 다른 타입의 값을 함께 저장하는 경우 `forceJDKSerializationForCollection()`을 활성화하여 모든 값에 Java 직렬화를 강제 적용할 수 있습니다.

```java
SerializingTranscoder transcoder = SerializingTranscoder.forCollection()
    .forceJDKSerializationForCollection()
    .build();
```

## Network 및 Connection

네트워크 및 연결 설정은 소켓 버퍼, TCP 옵션, delimiter, DNS cache TTL, 인증 등을 제어합니다.

### setInitialObservers

`setInitialObservers()`는 캐시 서버에 대한 초기 연결 상태를 관찰하기 위한 observer를 등록하는 메서드로 `ArcusClient` 초기화 시에 해당 observer가 등록됩니다.

- 기본값: 등록된 observer 없음

observer는 `ConnectionObserver` 인터페이스를 구현해야 하며, `connectionEstablished()`와 `connectionLost()` 메서드를 통해 연결 상태를 확인할 수 있습니다.

```java
ConnectionObserver observer = new ConnectionObserver() {
  @Override
  public void connectionEstablished(MemcachedNode node, int reconnectCount) {
    log.info("Connected to {}, reconnectCount={}", node, reconnectCount);
  }

  @Override
  public void connectionLost(MemcachedNode node) {
    log.warn("Connection lost: {}", node);
  }
};

ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder()
    .setInitialObservers(Collections.singletonList(observer));
```

### setReadBufferSize

소켓 통신에 사용하는 Read/Write ByteBuffer 크기를 설정합니다.

- 기본값: `16,384 bytes`
- 허용값: `> 0`

읽기/쓰기 버퍼 모두 이 값을 기준으로 생성됩니다. ByteBuffer 크기를 초과하는 데이터가 수신되면, ByteBuffer 크기만큼 처리한 뒤 버퍼를 비우고 다시 사용하는 방식으로 동작합니다.

### setDaemon

Memcached I/O 스레드를 데몬 스레드로 설정할지 여부를 지정합니다.

- 기본값: `true`

기본값 유지를 권장합니다. Graceful shutdown이 필요한 경우 `shutdown(long timeout, TimeUnit unit)`을 명시적으로 호출해야 합니다.

`setDaemon(false)`로 설정하면 Memcached I/O 스레드가 JVM 종료를 막을 수 있으므로, 애플리케이션 종료 시 반드시 `shutdown()`을 호출해야 합니다.

### setUseNagleAlgorithm

Nagle 알고리즘 사용 여부를 설정합니다.

- 기본값: `false`

`false`이면 `TCP_NODELAY`가 활성화되어 `Nagle` 알고리즘을 사용하지 않습니다. 처리량보다 응답 속도가 중요한 일반적인 Arcus 환경에서는 기본값 유지를 권장합니다.

`true`로 설정하면 작은 패킷을 모아 전송하므로 네트워크 효율이 향상될 수 있지만, 캐시 응답 시간이 증가할 수 있습니다.

### setDelimiter

Prefix/Subkey 구분자를 설정합니다.

- 기본값: `:`

캐시 서버에 `-D <char>` 옵션으로 구분자를 직접 지정한 경우, 클라이언트에서도 동일한 구분자를 지정해야 합니다.

서버에 별도 옵션을 지정하지 않았다면 기본값을 그대로 사용하면 됩니다.

### setKeepAlive

TCP KeepAlive 사용 여부를 설정합니다.

- 기본값: `false`

일정 시간 동안 통신이 없으면 KeepAlive probe를 전송하여, 상대 호스트의 비정상 종료나 네트워크 단절로 인해 유효하지 않게 된 연결을 감지하고 종료하는 데 사용할 수 있습니다.

또한, KeepAlive probe 패킷을 주기적으로 전송함으로써 방화벽이나 NAT 등이 유휴 상태의 TCP 연결을 강제로 종료하는 것을 방지하는 데 사용할 수 있습니다.

### setDnsCacheTtlCheck

클라이언트 구동 시 JVM의 DNS cache TTL 검증 여부를 설정합니다.

- 기본값: `true`

ZooKeeper Ensemble을 도메인 주소로 관리하는 경우, DNS에 매핑된 IP 주소가 변경되었을 때, 변경 사항이 정상적으로 반영될 수 있도록 JVM의 DNS cache TTL 값이 `0~300초` 범위에 있는지 검증합니다.

### enableShardKey

key의 `{}` 내부 문자열만 해싱 대상으로 사용할지 여부를 설정합니다.

- 기본값: `false`

`true`로 설정할 경우 key에 `{}`가 포함된 경우, `{}` 내부 문자열만 해싱 대상으로 사용합니다. false이면 기존 방식대로 전체 key를 해싱합니다.

```java
// "user" 부분만 해싱 대상으로 사용
String key = "{user}:profile:1";
```

### setAuthDescriptor

캐시 서버 연결 시 SASL 인증 정보를 설정합니다.

- 기본값: `null`

현재 SHA-256 기반의 SCRAM 인증 방식인 `scramSha256`(SCRAM-SHA-256)만 지원합니다.

```java
ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder();
cfb.setAuthDescriptor(AuthDescriptor.scramSha256("username", "password"));
```

인증에 실패하면 해당 연결을 종료하고 다시 연결을 시도합니다.
재시도 간격은 [`setMaxReconnectDelay`](#setmaxreconnectdelay) 설정을 따르지만, 인증 재시도 특성상 최대 4초 이내에 재시도합니다.

## Optimization

### setShouldOptimize

Write Queue 내 연속된 GET 요청을 묶어 하나의 요청으로 처리할지 여부를 설정합니다.

- 기본값: `false`

이 기능은 기존 spymemcached와의 호환을 위해 존재합니다. cancel, replication 등의 시나리오에서 충분히 검증되지 않았으므로 일반적인 Arcus 사용 환경에서는 기본값인 `false`를 유지하는 것을 권장합니다.

## Front Cache

Front Cache는 아주 빈번하게 접근하는 hot 아이템을 클라이언트 로컬 메모리에 캐싱하는 기능입니다. 
이를 통해 Arcus 접근 시 발생하는 네트워크 지연을 줄이고, 캐시 서버 부하를 완화할 수 있습니다.

하지만, Arcus 서버와 동기화되지 않으므로 캐시 일관성이 필요한 경우에는 사용하지 않는 것을 권장합니다.

> 자세한 내용은 [Front Cache](02-Front%20Cache.md) 문서를 참고해주세요.

### setMaxFrontCacheElements

Front Cache에 저장할 수 있는 최대 item 수를 설정합니다.

- 기본값: `0` (비활성화)
- 허용값: `> 0`

`0`이면 Front Cache가 비활성화됩니다. `0`보다 큰 값을 설정하면 해당 `ArcusClient` 인스턴스에서 Front Cache가 활성화됩니다.

### setFrontCacheExpireTime

Front Cache item 만료 시간을 설정합니다.

- 기본값: `5s`
- 허용값: `> 0`

```java
ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder();
cfb.setMaxFrontCacheElements(10000); // 필수
cfb.setFrontCacheExpireTime(5);      // 선택, 기본값 5초
```

## Replication

캐시 서버들의 복제 환경에서만 사용할 수 있는 설정입니다.

### setReadPriority

Replication 환경에서 Read 요청을 보낼 복제 서버를 선택하는 방안을 설정합니다.

- 기본값: `ReadPriority.MASTER`

| 값                     | 동작                                               |
|-----------------------|--------------------------------------------------|
| `ReadPriority.MASTER` | 읽기 요청을 Master 서버로 전송                             |
| `ReadPriority.SLAVE`  | 읽기 요청을 Slave 서버로 전송. Slave가 없으면 Master로 fallback |
| `ReadPriority.RR`     | Master/Slave 서버에 Round Robin 방식으로 읽기 요청 분산       |

`ReadPriority.SLAVE`로 설정된 상태에서 모든 Slave가 다운되면 자동으로 Master로 fallback되어 읽기 요청을 처리합니다. Slave가 복구되면 다시 Slave로 읽기가 전환됩니다.

### setAPIReadPriority

Replication 환경에서 API 타입별 읽기 요청을 보낼 복제 서버를 개별 설정하며, `setReadPriority()`보다 우선 적용됩니다. 

```java
ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder();
cfb.setReadPriority(ReadPriority.SLAVE);
cfb.setAPIReadPriority(APIType.GET, ReadPriority.MASTER); // GET만 Master로 읽기
```

위 설정에서는 모든 읽기 요청이 `SLAVE`가 기본으로 적용되며, `GET` 요청만 `MASTER`로 읽기 요청이 전송됩니다.

## 주의사항

### setFailureMode

서버 장애 발생 시 동작 방식을 설정합니다.

- 기본값: `FailureMode.Cancel`

| 값                          | 동작                           | 지원 여부 |
|----------------------------|------------------------------|-------|
| `FailureMode.Cancel`       | 장애 서버로 향하는 요청을 취소            | 지원    |
| `FailureMode.Redistribute` | 장애 서버의 요청을 다음 순서 서버로 재분배     | 미지원   |
| `FailureMode.Retry`        | 장애 서버로 향하는 요청을 취소하지 않고 큐에 유지 | 미지원   |


`ArcusClient`에서는 `Cancel` 모드만 사용할 수 있습니다. 

`Redistribute`, `Retry`는 고정 크기 클러스터로 동작하던 원본 Memcached 클라이언트([spymemcached](https://github.com/couchbase/spymemcached))에서 상속된 옵션으로,
ZooKeeper 기반의 클러스터 관리를 하는 ArcusClient에서는 지원하지 않습니다.
