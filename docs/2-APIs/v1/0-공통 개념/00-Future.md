# Future

Arcus Java Client의 비동기 API는 호출 즉시 `Future` 구현체를 반환합니다. 실제 응답은 `Future.get()`을 통해 조회합니다.

## get 메서드

Java 표준의 `Future.get()`과 달리 Arcus의 `Future.get()`은 기본 타임아웃(700ms)이 적용됩니다.
타임아웃 내에 응답이 없으면 타임아웃 예외가 발생합니다.

```java
V get()
V get(long timeout, TimeUnit unit)
```

- 기본 타임아웃은 `ConnectionFactoryBuilder.setOpTimeout()`으로 변경 가능
- 인터럽트 발생 시 `InterruptedException` 발생
- 내부 오류는 `ExecutionException`으로 래핑

## getSome 메서드

`asyncGetBulk()`가 반환하는 `BulkFuture`에서만 지원합니다.
타임아웃이 발생해도 해당 시점까지 처리된 결과를 반환합니다.

```java
V getSome(long timeout, TimeUnit unit)
```

아래 예제는 동일한 키 목록으로 `get()`과 `getSome()`을 실행하여 차이를 보여주는 예제입니다.

```java
// get() - all or nothing
BulkFuture<Map<String, Object>> future = client.asyncGetBulk(keyList);
try {
  Map<String, Object> map = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(map);
} catch (ExecutionException e) {
  future.cancel(true);
  // 내부 Operation 오류 처리
} catch (TimeoutException e) {
  future.cancel(true);
  // timeout 처리
} catch (Exception e) {
  future.cancel(true);
  // 오류 처리 (InterruptedException 등)
}

// getSome() - partial
BulkFuture<Map<String, Object>> future2 = client.asyncGetBulk(keyList);
try {
  Map<String, Object> map2 = future2.getSome(700L, TimeUnit.MILLISECONDS);
  System.out.println(map2); // {key118=value, key117=value, ...}
} catch (ExecutionException e) {
  future2.cancel(true);
  // 내부 Operation 오류 처리
} catch (TimeoutException e) {
  future2.cancel(true);
  // timeout 처리
} catch (Exception e) {
  future2.cancel(true);
  // 오류 처리 (InterruptedException 등)
}
```

## getStatus, getOperationStatus 메서드

연산 결과의 상태를 조회합니다.

```java
OperationStatus getStatus()
CollectionOperationStatus getOperationStatus()
```

- `getStatus()`: Key-Value 연산(set, get, delete 등)의 성공/실패 상태 반환
- `getOperationStatus()`: 컬렉션 연산의 성공/실패 상태 외에 컬렉션 연산의 수행 결과를 나타내는 `CollectionResponse`를 포함하여 반환

### getStatus 예시

```java
Future<Boolean> future = client.set("myKey", 60, "myValue");

try {
  future.get(700L, TimeUnit.MILLISECONDS);
  OperationStatus status = future.getStatus();

  if (status.isSuccess()) {
    System.out.println("저장 성공");
  } else {
    System.out.println("저장 실패, 상태: " + status.getMessage());
  }
} catch (ExecutionException e) {
  future.cancel(true);
  // 내부 Operation 오류 처리
} catch (TimeoutException e) {
  future.cancel(true);
  // timeout 처리
} catch (Exception e) {
  future.cancel(true);
  // 오류 처리 (InterruptedException 등)
}
```

### getOperationStatus 예시

```java
CollectionFuture<Boolean> future =
    client.asyncLopInsert("myList", 0, "item", null);

try {
  future.get(700L, TimeUnit.MILLISECONDS);
  CollectionOperationStatus status = future.getOperationStatus();

  if (!status.isSuccess()) {
    System.out.println("삽입 실패, 상태: " + status.getResponse());
  }
} catch (ExecutionException e) {
  future.cancel(true);
  // 내부 Operation 오류 처리
} catch (TimeoutException e) {
  future.cancel(true);
  // timeout 처리
} catch (Exception e) {
  future.cancel(true);
  // 오류 처리 (InterruptedException 등)
}
```

## 예외 처리와 취소(cancel)

비동기 연산을 기다리는 중 타임아웃, 인터럽트 등의 예외가 발생하면 호출자는 더 이상 해당 연산의 결과를 사용할 수 없는 상황이 될 수 있습니다.

이러한 경우 `Future.cancel()`을 호출하여 연산 취소를 요청하는 것을 권장합니다.

> [!WARNING] 주의
> `future.get()`이 정상적으로 완료되지 않은 경우에는 `future.cancel(true)`를 호출하여 취소 요청을 전달해야 합니다.
> 취소 요청을 전달하지 않으면 호출자가 더 이상 필요로 하지 않는 연산이 서버에서 계속 수행될 수 있습니다. 

```java
Future<Object> future = client.asyncGet("myKey");

try {
  Object value = future.get(700L, TimeUnit.MILLISECONDS);
} catch (TimeoutException e) {
  future.cancel(true);
  // timeout 처리
} catch (InterruptedException e) {
  future.cancel(true);
  Thread.currentThread().interrupt();
  // interrupted 처리
} catch (ExecutionException e) {
  // 내부 Operation 오류 처리
  future.cancel(true);
} catch (Exception e) {
  future.cancel(true);
  // 오류 처리 (InterruptedException 등)
}
```

`cancel()`은 요청한 연산을 취소합니다. 만약, 현재 연산이 이미 서버에 전달되어 처리되었거나 처리되고 있다면 그 연산은 취소되지 않습니다.

```java
boolean cancel(boolean mayInterruptIfRunning)
```

- `mayInterruptIfRunning` 값은 실제 동작에 영향을 주지 않음
- 취소 요청이 적용되면 `true` 반환
- 이미 완료되었거나 응답 처리가 끝난 연산이면 `false` 반환

> [!WARNING] 주의
> 취소 직후 `getStatus()` 혹은 `getOperationStatus()`는 `CANCELED` 상태를 반환할 수 있지만,
> 이후 서버 응답이 도착하면 실제 응답 상태로 덮어쓰일 수 있습니다.
