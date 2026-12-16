# ArcusFuture

`AsyncArcusCommands`의 API는 `ArcusFuture`를 반환합니다.

- 하나의 연산으로 처리되는 API는 `ArcusFutureImpl` 반환
- 여러 연산으로 나뉠 수 있는 API는 `ArcusMultiFuture` 반환

```java
public interface ArcusFuture<T> extends CompletionStage<T>, Future<T> {
  void complete();
}

public class ArcusFutureImpl<T> extends CompletableFuture<T>
    implements ArcusFuture<T> {
  // ...
}

public final class ArcusMultiFuture<T> extends CompletableFuture<T>
    implements ArcusFuture<T> {
  // ...
}
```

- `complete()`는 클라이언트 내부에서 호출하는 메서드로, **애플리케이션에서 직접 호출하지 않아야 함**
- `ArcusFuture`는 내부 연산에 Operation Timeout이 적용되므로, 서버 응답이 없더라도 무한히 대기하지 않음

## 결과 처리

### 비동기 방식

`ArcusFuture`는 `CompletionStage`를 구현하므로, `thenAccept()`, `thenCompose()` 등으로 후속 작업을 연결해 결과를 비동기로 처리할 수 있습니다.

```java
commands.get("key")
    .thenCompose(value -> processAsync(value))
    .thenAccept(result -> doSomething(result));
```

> [!WARNING]
> `thenAccept()`, `thenCompose()` 등에서 수행하는 후속 작업은 클라이언트 내부 스레드에서 실행되므로, 후속 작업에서 블로킹 작업을 수행하지 않아야 합니다.
> 만약, 블로킹 작업이 필요하다면 `thenAcceptAsync(action, executor)`처럼 별도의 스레드 풀을 지정해 후속 작업을 실행해야 합니다.

### 동기 방식

현재 스레드에서 결과를 기다리려면 `ArcusFuture`의 `get()`을 호출하거나, `toCompletableFuture()`로 변환한 후 `join()`을 호출합니다.

```java
Object result = commands.get("key")
    .toCompletableFuture()
    .join();
```

## 예외 처리

연산이 실패하거나 취소되면 Future는 예외로 완료됩니다. 후속 작업에서는 `exceptionally()`, `handle()`, `whenComplete()`로 예외를 처리하고,
결과를 조회할 때는 다음과 같이 예외가 발생합니다.

- 실패한 경우
    - `join()`: 원인 예외를 `CompletionException`으로 감싸서 전달
    - `get()`: 원인 예외를 `ExecutionException`으로 감싸서 전달
- 취소된 경우
    - `join()`과 `get()` 모두 `CancellationException` 발생

### 주요 예외

| 원인 예외                       | 발생 조건                                    |
|-----------------------------|------------------------------------------|
| `OperationException`        | 캐시 서버가 오류를 응답한 경우                        |
| `OperationTimeoutException` | Operation Timeout이 만료된 경우                |
| `CancellationException`     | `cancel()` 호출이나 연결 끊김 등으로 Future가 취소된 경우 |
| `CompositeException`        | 하나의 API 호출에서 여러 예외가 발생한 경우               |

여러 내부 연산으로 처리되는 API의 예외는 [ArcusMultiFuture의 예외 처리](#예외-처리-1)를 참고하세요.

### 예제

다음 예제는 `join()`으로 결과를 조회하고, 실패와 취소를 구분해 처리합니다.
실패한 경우 `CompletionException`의 `getCause()`로 원인 예외를 확인합니다.

```java
ArcusFuture<Object> future = commands.get("key");

try {
  Object result = future.toCompletableFuture().join();
} catch (CompletionException e) {
  Throwable cause = e.getCause();
  if (cause instanceof OperationTimeoutException) {
    // Operation Timeout 처리
  } else {
    // 연산 오류 처리
  }
} catch (CancellationException e) {
  // 취소 처리
}
```

## Timeout 처리

### get(timeout, unit)과 Operation Timeout 비교

`get(timeout, unit)`은 **현재 스레드가 결과를 기다리는 시간**을 제한합니다.<br/>
Operation Timeout은 **서버 응답 대기 시간**을 제한하며, Future를 조회하지 않아도 각 내부 연산에 적용됩니다.

<div style="overflow-x: auto; white-space: nowrap;">

| 구분       | `get(timeout, unit)` | Operation Timeout           |
|----------|----------------------|-----------------------------|
| 측정 구간    | 호출부터 Future 완료까지     | 전송 대기열 등록부터 전체 응답 수신까지      |
| 만료 시 예외  | `TimeoutException`   | `OperationTimeoutException` |
| 내부 연산 취소 | 취소하지 않음              | 해당 연산 취소                    |
| 응답 값 디코딩 | 대기 중이면 포함            | 제외                          |

</div>

Operation Timeout의 설정 방법과 측정 구간, 만료 시 처리 순서는 [AsyncArcusCommands – Operation Timeout](00-AsyncArcusCommands.md#operation-timeout)을 참고하세요.

### get(timeout, unit)

`get(timeout, unit)`으로 결과를 기다리는 시간은 Operation Timeout과 별개입니다. 하나의 내부 연산으로 처리되는 API에서는 다음 두 경우를 구분합니다.

- **대기 시간이 먼저 만료되면** `TimeoutException`이 발생합니다. Future와 내부 연산은 자동으로 취소되지 않으므로, **결과가 더 이상 필요 없다면 `cancel(boolean)` 호출을 권장합니다.**
- Operation Timeout이 먼저 만료되면 `OperationTimeoutException`이 `ExecutionException`으로 감싸져 전달됩니다.

여러 내부 연산으로 처리되는 API는 [ArcusMultiFuture의 Timeout 처리](#timeout-처리-1)를 참고하세요.

다음 예제는 최대 700ms 동안 결과를 기다리고, 대기 시간이 지나면 취소를 요청합니다.

```java
ArcusFuture<Object> future = commands.get("key");

try {
  Object result = future.get(700L, TimeUnit.MILLISECONDS);
} catch (TimeoutException e) {
  // 결과가 더 이상 필요 없다면 취소를 요청합니다.
  future.cancel(true);
} catch (InterruptedException e) {
  Thread.currentThread().interrupt();
  // interrupted 처리
} catch (CancellationException e) {
  // 취소 처리
} catch (ExecutionException e) {
  Throwable cause = e.getCause();
  if (cause instanceof OperationTimeoutException) {
    // Operation Timeout 처리
  } else {
    // 연산 오류 처리
  }
}
```

`get(timeout, unit)`은 다음 예외를 발생시킬 수 있습니다.

| 예외                      | 발생 조건                                        |
|-------------------------|----------------------------------------------|
| `TimeoutException`      | 제한 시간 안에 Future가 완료되지 않은 경우                  |
| `InterruptedException`  | 대기 중인 스레드가 인터럽트된 경우                          |
| `ExecutionException`    | 연산 처리 중 예외가 발생한 경우 (Operation Timeout 만료 포함) |
| `CancellationException` | Future가 취소된 경우                               |

## 취소

```java
boolean cancel(boolean mayInterruptIfRunning);
```

> `mayInterruptIfRunning` 값은 실제 동작에 영향을 주지 않습니다.

`cancel()`로 내부 연산의 취소를 요청할 수 있습니다.
내부 연산 취소에 성공하면 `ArcusFuture`도 취소 상태가 됩니다.

단, Operation Timeout으로 내부 연산이 취소된 경우에는 `ArcusFuture`가 취소 상태가 되지 않고 `OperationTimeoutException`으로 예외 완료됩니다.

- 연결이 끊기는 등 클라이언트 내부에서 연산이 취소된 경우에도 Future 취소
- 취소된 Future의 후속 작업에는 `CancellationException`이 원인 예외로 전달

`cancel()`의 반환값은 취소를 요청한 시점에 따라 다릅니다.

- 내부 연산의 취소에 성공하면 `true` 반환
- 전체 응답을 받은 뒤에는 디코딩 중이어도 `false` 반환
- Future가 이미 완료 또는 취소된 경우에도 `false` 반환

여러 내부 연산으로 처리되는 API의 취소 결과와 반환값은 [ArcusMultiFuture의 취소](#취소-1)를 참고하세요.

> [!NOTE]
> `cancel()`은 클라이언트 내부 연산만 취소합니다. 이미 서버로 전송된 명령은 취소되지 않으며, 서버에 반영된 결과는 되돌릴 수 없습니다.

## ArcusMultiFuture

`ArcusMultiFuture`는 여러 내부 연산의 결과를 하나로 묶는 `ArcusFuture` 구현체입니다.
내부 연산마다 Future가 하나씩 생성되며, `ArcusMultiFuture`는 모든 Future가 완료된 뒤 결과를 병합합니다.

### 부분 결과 조회

일부 내부 연산이 실패하거나 취소되더라도 `getResultsWithFailures()`를 사용하여 병합된 결과를 확인할 수 있습니다.
아직 결과를 병합하지 않았거나 병합에 실패했다면 `null`을 반환합니다.

요청한 키를 Map의 키로 반환하는 API에서는 다음과 같이 결과가 구성됩니다.

- Map의 키: 요청한 키
- Map의 값: 성공한 경우 정상 처리 결과 / 실패, 취소된 경우 `null`

```java
ArcusMultiFuture<Map<String, Boolean>> future =
    (ArcusMultiFuture<Map<String, Boolean>>) commands.multiSet(items, 0);

future.whenComplete((results, throwable) -> {
  // 전체 연산이 예외 없이 정상 완료된 경우
  if (throwable == null) {
    return;
  }

  Map<String, Boolean> partialResults = future.getResultsWithFailures();
  if (partialResults == null) {
    return;
  }

  for (Map.Entry<String, Boolean> entry : partialResults.entrySet()) {
    if (entry.getValue() == null) {
      System.out.println("Failed key: " + entry.getKey());
    }
  }
});
```

### 예외 처리

결과 병합에 성공하면 내부 연산의 상태에 따라 `ArcusMultiFuture`가 다음과 같이 완료됩니다.
아래 표에서 예외는 취소를 제외한 예외를 말하며, Operation Timeout 만료도 포함합니다.

| 내부 연산    | 취소 없음                   | 취소 있음                              |
|----------|-------------------------|------------------------------------|
| 예외 없음    | 병합한 결과 반환               | 취소                                 |
| 예외 1건    | 해당 예외 전달                | 취소 예외를 포함한 `CompositeException` 전달 |
| 예외 2건 이상 | `CompositeException` 전달 | 취소 예외를 포함한 `CompositeException` 전달 |

- `CompositeException`에 담긴 개별 예외는 `getExceptions()`로 확인할 수 있음
- 취소를 제외한 개별 예외는 `CompletionException`으로 감싸져 있으므로, `getCause()`로 원인 예외를 확인

### Timeout 처리

Operation Timeout은 내부 연산마다 따로 적용됩니다.

- 일부 내부 연산의 Operation Timeout이 만료되어도 다른 내부 연산은 취소되지 않음
- 내부 연산마다 제출 시점이 다르고 결과 병합 시간도 포함되지 않으므로, `ArcusMultiFuture`가 완료되기까지의 시간은 Operation Timeout보다 길어질 수 있음
- `ArcusMultiFuture`는 모든 내부 연산이 끝난 뒤 완료되므로, 일부 내부 연산의 Operation Timeout이 먼저 만료되어도 `get(timeout, unit)`은 `TimeoutException`을 발생시킬 수 있음

### 취소

`cancel()`을 호출하면 아직 완료되지 않은 모든 내부 연산에 취소를 요청합니다. 내부 연산 중 하나라도 취소되면 `true`를 반환합니다.
각 내부 연산은 [ArcusFuture의 취소 규칙](#취소)을 따릅니다.

- 이미 완료된 내부 연산의 결과는 유지
- 취소된 내부 연산의 결과는 `getResultsWithFailures()`에 실패한 경우와 같은 방식으로 반영
- 취소 후 `ArcusMultiFuture`의 최종 상태는 [예외 처리](#예외-처리-1)의 표를 따름
