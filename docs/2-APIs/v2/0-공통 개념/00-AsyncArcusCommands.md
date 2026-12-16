# AsyncArcusCommands

- v2 API는 `AsyncArcusCommands` 객체를 통해 비동기로 호출합니다.
- 모든 API가 `ArcusFuture`를 반환하며 [CompletionStage](https://docs.oracle.com/javase/8/docs/api/java/util/concurrent/CompletionStage.html) 기반으로 체이닝할 수 있습니다.


> [!TIP]
> 메서드별 시그니처와 반환 타입은 [Javadoc – AsyncArcusCommands](https://javadoc.io/doc/com.jam2in.arcus/arcus-java-client/latest/net/spy/memcached/v2/AsyncArcusCommands.html)를 참고하세요.

## 생성 및 사용

`ArcusClient` 또는 `ArcusClientPool`에서 `asyncCommands()`를 호출하면 `AsyncArcusCommands`를 얻을 수 있습니다.

**단일 클라이언트 사용**

```java
ArcusClient client = ArcusClient.createArcusClient("10.0.0.1:2181", "test");
AsyncArcusCommands<Object> commands = client.asyncCommands();
```

**클라이언트 풀 사용**

`ArcusClientPool`은 요청마다 풀에서 클라이언트를 무작위로 선택합니다.

```java
ArcusClientPool clientPool = ArcusClient.createArcusClientPool(
    "10.0.0.1:2181", "test", 4
);
AsyncArcusCommands<Object> commands = clientPool.asyncCommands();
```

### 데이터 저장

`set()`의 두 번째 인자는 캐시 아이템의 만료 시간입니다. 다음 예제는 만료 시간을 **60초**로 설정하고, 저장 결과를 `thenAccept()`로 처리합니다.

```java
commands.set("key", 60L, "value")
    .thenAccept(stored -> System.out.println("Set result = " + stored));
```

현재 스레드에서 저장 결과를 기다리려면 `toCompletableFuture().join()`을 사용합니다.
다음 예제는 Repository에서 조회한 게시글을 캐시에 저장한 뒤 결과를 출력합니다.

```java
String key = "post:" + id;
long expireTimeSeconds = 60L;

PostResponse response = postRepository.findById(id)
    .map(PostResponse::from)
    .orElseThrow(() -> new IllegalArgumentException("Post not found"));

Boolean result = commands.set(key, expireTimeSeconds, response)
    .toCompletableFuture()
    .join();

System.out.println("Set result = " + result);
```

결과 조회, 예외 처리, 취소 방법은 [ArcusFuture](01-ArcusFuture.md)를 참고하세요.

## Operation Timeout

Operation Timeout은 각 내부 연산이 캐시 서버의 응답을 기다리는 최대 시간입니다.
Future를 조회하지 않아도 동작하며, 제한 시간 안에 서버 응답을 받지 못하면 클라이언트가 해당 연산을 취소합니다.

반환된 `ArcusFuture`에서 timeout을 처리하는 방법은 [ArcusFuture – Timeout 처리](01-ArcusFuture.md#timeout-처리)를 참고하세요.

### 설정

클라이언트의 기본 Operation Timeout은 **700ms**입니다. [`ConnectionFactoryBuilder.setOpTimeout()`](../../../3-세부%20설정%20및%20기능/00-ConnectionFactoryBuilder.md#setoptimeout)으로 이 값을 변경할 수 있습니다.

일부 요청에만 다른 값을 적용하려면 `withOperationTimeout()`으로 새 `AsyncArcusCommands`를 생성합니다.
예를 들어 클라이언트의 Operation Timeout을 1초로 설정했더라도 다음 예제의 `get()`에는 700ms가 적용됩니다.

```java
AsyncArcusCommands<Object> customTimeoutCommands =
    commands.withOperationTimeout(700L, TimeUnit.MILLISECONDS);

customTimeoutCommands.get("key")
    .thenAccept(value -> doSomething(value));
```

- 기존 `AsyncArcusCommands`의 Operation Timeout 값은 변경되지 않음
- 반환된 객체는 여러 요청에 재사용 가능
- 밀리초(ms) 단위로 적용되며, 밀리초 미만은 버림. 1ms 미만이면 `IllegalArgumentException` 발생

### 측정 구간

Operation Timeout은 **내부 연산이 전송 대기열에 추가된 시점부터 서버의 전체 응답을 받을 때까지**의 시간입니다. 다음 구간은 Operation Timeout에 포함되지 않습니다.

- 요청 값 인코딩
- 전송 대기열이 가득 차서 추가를 기다리는 시간
- 응답 값 디코딩
- `thenApply()`, `thenAccept()` 등 후속 작업

하나의 API 호출이 여러 내부 연산으로 나뉘면 **각 내부 연산에 Operation Timeout이 따로 적용됩니다.** 자세한 내용은 [ArcusMultiFuture – Timeout 처리](01-ArcusFuture.md#timeout-처리-1)를 참고하세요.

### 만료 시 처리

응답을 기다리던 연산의 Operation Timeout이 만료되면 다음 순서로 처리합니다.

1. 내부 연산 취소
2. Future를 예외(`OperationTimeoutException`)로 완료
3. 해당 노드의 연속 timeout 횟수 갱신

Operation Timeout으로 취소된 이후에는 해당 연산의 응답이 오더라도 무시됩니다.
