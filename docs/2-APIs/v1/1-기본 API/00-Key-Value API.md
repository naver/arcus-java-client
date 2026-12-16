# Key-Value Item API

Key-Value 데이터는 하나의 키에 대해 하나의 값만을 저장하는 기본 데이터 구조입니다.

## Storage API

### set

해당 키의 존재 여부와 무관하게 `<key, value>` 데이터를 저장합니다. 이미 해당 키가 존재하면 값을 교체합니다.

```java
OperationFuture<Boolean> set(String key, int exp, Object value)
```

#### 매개변수 (Parameters)

- `key`: 저장할 key
- `exp`: 만료 시간. 초 단위이며 `0`이면 만료되지 않음
- `value`: 저장할 value

#### 반환값

`future.get()`은 저장 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                |
|--------------|------------------------------------|-----------------------------------|
| `true`       | `StatusCode.SUCCESS`               | 저장 성공                             |
| `false`      | `StatusCode.ERR_TYPE_MISMATCH`     | 저장 실패. key의 Item이 Key-Value 타입 아님 |

### add

해당 키가 존재하지 않을 경우에만 `<key, value>` 데이터를 저장합니다.

```java
OperationFuture<Boolean> add(String key, int exp, Object value)
```

#### 매개변수 (Parameters)

- `key`: 저장할 key
- `exp`: 만료 시간. 초 단위이며 `0`이면 만료되지 않음
- `value`: 저장할 value

#### 반환값

`future.get()`은 저장 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                |
|--------------|------------------------------------|-----------------------------------|
| `true`       | `StatusCode.SUCCESS`               | 저장 성공                             |
| `false`      | `StatusCode.ERR_NOT_STORED`        | 저장 실패. 이미 해당 key가 존재함             |
| `false`      | `StatusCode.ERR_TYPE_MISMATCH`     | 저장 실패. key의 Item이 Key-Value 타입 아님 |

### replace

해당 키가 이미 존재할 경우에만 `<key, value>` 데이터를 교체하여 저장합니다.

```java
OperationFuture<Boolean> replace(String key, int exp, Object value)
```

#### 매개변수 (Parameters)

- `key`: 저장할 key
- `exp`: 만료 시간. 초 단위이며 `0`이면 만료되지 않음
- `value`: 저장할 value

#### 반환값

`future.get()`은 저장 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                |
|--------------|------------------------------------|-----------------------------------|
| `true`       | `StatusCode.SUCCESS`               | 저장 성공                             |
| `false`      | `StatusCode.ERR_NOT_STORED`        | 저장 실패. 해당 key가 존재하지 않음            |
| `false`      | `StatusCode.ERR_TYPE_MISMATCH`     | 저장 실패. key의 Item이 Key-Value 타입 아님 |

### prepend

기존 데이터의 앞쪽에 `value`를 추가합니다.

```java
OperationFuture<Boolean> prepend(long cas, String key, Object value)
```

> [!WARNING]
> `value`는 기존 데이터의 값과 동일한 타입이어야 합니다.
> 타입이 다르면 연산은 성공할 수 있지만 조회 시 역직렬화 오류가 발생할 수 있습니다.

#### 매개변수 (Parameters)

- `cas`: 사용되지 않는 값으로 `0` 사용 권장
- `key`: 값을 추가할 key
- `value`: 기존 데이터의 앞쪽에 추가할 value

#### 반환값

`future.get()`은 추가 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                |
|--------------|------------------------------------|-----------------------------------|
| `true`       | `StatusCode.SUCCESS`               | 추가 성공                             |
| `false`      | `StatusCode.ERR_NOT_STORED`        | 추가 실패. 해당 key가 존재하지 않음            |
| `false`      | `StatusCode.ERR_TYPE_MISMATCH`     | 저장 실패. key의 Item이 Key-Value 타입 아님 |

### append

기존 데이터의 뒤쪽에 `value`를 추가합니다.

```java
OperationFuture<Boolean> append(long cas, String key, Object value)
```

> [!WARNING]
> `value`는 기존 데이터의 값과 동일한 타입이어야 합니다.
> 타입이 다르면 연산은 성공할 수 있지만 조회 시 역직렬화 오류가 발생할 수 있습니다.

#### 매개변수 (Parameters)

- `cas`: 사용되지 않는 값으로 `0` 사용 권장
- `key`: 값을 추가할 key
- `value`: 기존 데이터의 뒤쪽에 추가할 value

#### 반환값

`future.get()`은 추가 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                |
|--------------|------------------------------------|-----------------------------------|
| `true`       | `StatusCode.SUCCESS`               | 추가 성공                             |
| `false`      | `StatusCode.ERR_NOT_STORED`        | 추가 실패. 해당 key가 존재하지 않음            |
| `false`      | `StatusCode.ERR_TYPE_MISMATCH`     | 저장 실패. key의 Item이 Key-Value 타입 아님 |

### asyncStoreBulk

한 번의 API 호출로 다수의 key-value 데이터를 저장합니다.

```java
Future<Map<String, OperationStatus>> asyncStoreBulk(
    StoreType type, List<String> keys, int exp, Object value
)

Future<Map<String, OperationStatus>> asyncStoreBulk(
    StoreType type, Map<String, Object> map, int exp
)
```

#### 매개변수 (Parameters)

`List<String> keys`:

- `type`: 저장 방식 (`StoreType.set`, `StoreType.add`, `StoreType.replace`)
- `keys`: 저장할 key 목록. null, 빈 List 불가
- `exp`: 만료 시간. 초 단위이며 `0`이면 만료되지 않음
- `value`: 모든 key에 저장할 value

`Map<String, Object> map`:

- `type`: 저장 방식 (`StoreType.set`, `StoreType.add`, `StoreType.replace`)
- `map`: 저장할 key-value 쌍. null, 빈 Map 불가
- `exp`: 만료 시간. 초 단위이며 `0`이면 만료되지 않음

#### 반환값

`future.get()`은 저장에 실패한 key와 실패 상태를 `Map<String, OperationStatus>`로 반환합니다.
모든 key의 저장이 성공하면 빈 Map을 반환합니다.

#### 응답 (Response)

| future.get() | future.get().get(key).getStatusCode() | 설명                             |
|--------------|---------------------------------------|--------------------------------|
| 빈 Map        | -                                     | 모든 key 저장 성공                   |
| 실패 key 포함    | `StatusCode.ERR_NOT_STORED`           | 저장 실패. `StoreType` 조건을 만족하지 않음 |
| 실패 key 포함    | `StatusCode.ERR_NOT_FOUND`            | 저장 대상 key가 존재하지 않음             |
| 실패 key 포함    | `StatusCode.ERR_EXISTS`               | 이미 존재하는 item과 충돌               |

## Retrieval API

### asyncGet

주어진 key에 저장된 값을 조회합니다.

```java
GetFuture<Object> asyncGet(String key)
```

#### 매개변수 (Parameters)

- `key`: 조회할 key

#### 반환값

`future.get()`은 저장된 값을 반환합니다.
key가 존재하지 않으면 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명       |
|--------------|------------------------------------|----------|
| 저장된 value    | `StatusCode.SUCCESS`               | 조회 성공    |
| `null`       | `StatusCode.SUCCESS`               | key miss |

### asyncGetBulk

다수 key에 저장된 값을 한 번에 조회합니다.

```java
BulkFuture<Map<String, Object>> asyncGetBulk(Collection<String> keys)

BulkFuture<Map<String, Object>> asyncGetBulk(String... keys)
```

#### 매개변수 (Parameters)

- `keys`: 조회할 key 목록. null 불가. 빈 컬렉션을 전달하면 조회 없이 빈 Map을 반환

#### 반환값

`future.get()`은 조회된 값을 `Map<String, Object>`로 반환합니다.
존재하지 않는 key는 반환 Map에 포함되지 않습니다.

#### 응답 (Response)

| future.get()   | 설명       |
|----------------|----------|
| 반환 Map에 key 포함 | 조회 성공    |
| 반환 Map에 key 없음 | key miss |

### asyncGets

주어진 key에 저장된 값과 CAS 값을 함께 조회합니다.

```java
GetFuture<CASValue<Object>> asyncGets(String key)
```

#### 매개변수 (Parameters)

- `key`: 조회할 key

#### 반환값

`future.get()`은 `CASValue<Object>`를 반환합니다.
key가 존재하지 않으면 `null`을 반환합니다.

#### 응답 (Response)

| future.get()       | future.getStatus().getStatusCode() | 설명       |
|--------------------|------------------------------------|----------|
| `CASValue<Object>` | `StatusCode.SUCCESS`               | 조회 성공    |
| `null`             | `StatusCode.SUCCESS`               | key miss |

### asyncGetsBulk

다수 key에 저장된 값과 CAS 값을 한 번에 조회합니다.

```java
BulkFuture<Map<String, CASValue<Object>>> asyncGetsBulk(Collection<String> keys)

BulkFuture<Map<String, CASValue<Object>>> asyncGetsBulk(String... keys)
```

#### 매개변수 (Parameters)

- `keys`: 조회할 key 목록. null 불가. 빈 컬렉션을 전달하면 조회 없이 빈 Map을 반환

#### 반환값

`future.get()`은 조회된 값을 `Map<String, CASValue<Object>>`로 반환합니다.
존재하지 않는 key는 반환 Map에 포함되지 않습니다.

#### 응답 (Response)

| future.get()   | 설명       |
|----------------|----------|
| 반환 Map에 key 포함 | 조회 성공    |
| 반환 Map에 key 없음 | key miss |

## Arithmetic API

키에 저장된 숫자형 문자열 value를 증가 또는 감소시킵니다.

### asyncIncr

키에 저장된 값을 증가시킵니다.

```java
OperationFuture<Long> asyncIncr(String key, int by)

OperationFuture<Long> asyncIncr(String key, int by, long def, int exp)
```

#### 매개변수 (Parameters)

- `key`: 증가시킬 값을 가진 key
- `by`: 증가시킬 값
- `def`: key가 존재하지 않을 때 저장할 초기값
- `exp`: 초기값으로 새 아이템을 생성할 때 적용할 만료 시간. 초 단위이며 `0`이면 만료되지 않음

#### 반환값

`future.get()`은 증가 후의 값을 `Long`으로 반환합니다.
초기값을 지정한 오버로드에서 key가 존재하지 않으면 초기값을 새로 저장하고 반환합니다.
연산에 실패하면 `-1`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                    |
|--------------|------------------------------------|---------------------------------------|
| 증가 후 값       | `StatusCode.SUCCESS`               | 증가 성공                                 |
| 초기값          | `StatusCode.SUCCESS`               | `def`를 지정한 경우, key가 존재하지 않아 초기값 저장 성공 |
| `-1`         | `StatusCode.ERR_NOT_FOUND`         | `def`를 지정하지 않은 경우, 해당 key가 존재하지 않음    |
| `-1`         | `StatusCode.ERR_TYPE_MISMATCH`     | 숫자로 해석할 수 없는 value에 증가 연산을 수행         |

### asyncDecr

키에 저장된 값을 감소시킵니다. 감소 결과가 0보다 작으면 0을 저장합니다.

```java
OperationFuture<Long> asyncDecr(String key, int by)

OperationFuture<Long> asyncDecr(String key, int by, long def, int exp)
```

#### 매개변수 (Parameters)

- `key`: 감소시킬 값을 가진 key
- `by`: 감소시킬 값
- `def`: key가 존재하지 않을 때 저장할 초기값
- `exp`: 초기값으로 새 아이템을 생성할 때 적용할 만료 시간. 초 단위이며 `0`이면 만료되지 않음

#### 반환값

`future.get()`은 감소 후의 값을 `Long`으로 반환합니다.
초기값을 지정한 오버로드에서 key가 존재하지 않으면 초기값을 새로 저장하고 반환합니다.
연산에 실패하면 `-1`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명                                    |
|--------------|------------------------------------|---------------------------------------|
| 감소 후 값       | `StatusCode.SUCCESS`               | 감소 성공                                 |
| 초기값          | `StatusCode.SUCCESS`               | `def`를 지정한 경우, key가 존재하지 않아 초기값 저장 성공 |
| `-1`         | `StatusCode.ERR_NOT_FOUND`         | `def`를 지정하지 않은 경우, 해당 key가 존재하지 않음    |
| `-1`         | `StatusCode.ERR_TYPE_MISMATCH`     | 숫자로 해석할 수 없는 value에 감소 연산을 수행         |

## Deletion API

### delete

주어진 key를 가진 데이터를 삭제합니다.

```java
OperationFuture<Boolean> delete(String key)
```

#### 매개변수 (Parameters)

- `key`: 삭제할 key

#### 반환값

`future.get()`은 삭제 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명              |
|--------------|------------------------------------|-----------------|
| `true`       | `StatusCode.SUCCESS`               | 삭제 성공           |
| `false`      | `StatusCode.ERR_NOT_FOUND`         | 해당 key가 존재하지 않음 |

## Expiration API

### touch

주어진 key를 가진 데이터의 만료 시간을 갱신합니다.

```java
OperationFuture<Boolean> touch(String key, int exp)
```

#### 매개변수 (Parameters)

- `key`: 만료 시간을 갱신할 key
- `exp`: 새로 적용할 만료 시간. 초 단위이며 `0`이면 만료되지 않음

#### 반환값

`future.get()`은 만료 시간 갱신 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명       |
|--------------|------------------------------------|----------|
| `true`       | `StatusCode.SUCCESS`               | 갱신 성공    |
| `false`      | `StatusCode.ERR_NOT_FOUND`         | key miss |

### asyncGetAndTouch

주어진 key를 조회하면서 만료 시간을 갱신합니다.

```java
GetFuture<Object> asyncGetAndTouch(String key, int exp)
```

#### 매개변수 (Parameters)

- `key`: 조회 및 만료 시간을 갱신할 key
- `exp`: 새로 적용할 만료 시간. 초 단위이며 `0`이면 만료되지 않음

#### 반환값

`future.get()`은 갱신 전 저장된 값을 반환합니다.
key가 존재하지 않으면 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getStatus().getStatusCode() | 설명               |
|--------------|------------------------------------|------------------|
| 저장된 value    | `StatusCode.SUCCESS`               | 만료 시간 갱신 및 조회 성공 |
| `null`       | `StatusCode.SUCCESS`               | key miss         |
