# Flush API

캐시 서버에 저장된 아이템을 삭제합니다. 

Front Cache는 클라이언트 로컬 캐시이므로 flush 대상에 포함되지 않습니다.

## flush(String prefix)

특정 prefix를 가지는 모든 아이템을 삭제합니다.

```java
Future<Boolean> flush(String prefix)
Future<Boolean> flush(String prefix, int delay)
```

#### 매개변수 (Parameters)

- `prefix`: 삭제 대상 prefix
- `delay`: 삭제 지연 시간. 즉시 삭제하려면 `flush(String prefix)` 사용

#### 반환값

`future.get()`은 prefix flush 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | 설명                     |
|--------------|------------------------|
| `true`       | 해당 prefix의 아이템 삭제 성공   |
| `false`      | 해당 prefix로 삭제할 아이템이 없음 |

#### 예제

```java
// 아래 key들이 저장되어 있다고 가정
// mydata:subkey1, mydata:subkey2, yourdata:subkey3

Future<Boolean> future = client.flush("mydata");

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result); // mydata:subkey1, mydata:subkey2 삭제 성공 시 true 출력
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## flush()

캐시 서버의 모든 아이템을 삭제합니다.

> [!CAUTION] 주의  
> 이 기능은 모든 아이템을 삭제할 수 있으므로, 특별한 경우가 아니라면 사용하지 않는 것을 권장합니다.

```java
Future<Boolean> flush()
Future<Boolean> flush(int delay)
```

#### 매개변수 (Parameters)

- `delay`: 삭제 지연 시간. 즉시 삭제하려면 `flush()` 사용

#### 반환값

`future.get()`은 전체 flush 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | 설명           |
|--------------|--------------|
| `true`       | 전체 아이템 삭제 성공 |

#### 예제

```java
Future<Boolean> future = client.flush();

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```
