# Map API

Map 컬렉션은 하나의 키에 대해 `mKey`(Map Key)와 값 쌍으로 이루어진 요소들의 집합을 저장합니다.

`mKey`는 String 타입이며 다음 제약을 가집니다. 위반 시 `IllegalArgumentException`이 발생합니다.

- null 불가
- 최대 길이 250바이트
- 빈 문자열 불가
- 공백, `\n`, `\r`, null byte(`\0`) 포함 불가

하나의 Map 내에서 중복 `mKey`는 허용하지 않습니다.

## Creation API

### asyncMopCreate

새로운 빈 Map을 생성합니다.

```java
CollectionFuture<Boolean> asyncMopCreate(
    String key,
    ElementValueType valueType,
    CollectionAttributes attributes
)
```

#### 매개변수 (Parameters)

- `key`: 생성할 Map의 key
- `valueType`: Map에 저장할 요소의 타입
- `attributes`: 생성할 Map의 속성

#### 반환값

`future.get()`은 Map 생성 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명             |
|--------------|-------------------------------------------|----------------|
| `true`       | `CollectionResponse.CREATED`              | 생성 성공          |
| `false`      | `CollectionResponse.EXISTS`               | 동일 key가 이미 존재함 |

#### 예제

```java
String key = "Sample:EmptyMap";
CollectionAttributes attributes = new CollectionAttributes();
attributes.setExpireTime(60);

CollectionFuture<Boolean> future = client.asyncMopCreate(
    key, ElementValueType.STRING, attributes
);

try {
  Boolean result = future.get(1000L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## Storage API

### asyncMopInsert

Map에 하나의 요소를 삽입합니다.

```java
CollectionFuture<Boolean> asyncMopInsert(
    String key,
    String mKey,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `key`: 삽입 대상 Map의 key
- `mKey`: 삽입할 요소의 Map key
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 Map이 존재하지 않을 때의 동작 지정
  - `null`: Map이 없으면 삽입하지 않음
  - `CollectionAttributes`: 지정한 속성으로 빈 Map을 먼저 생성한 후 요소 삽입

#### 반환값

`future.get()`은 요소 삽입 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                     |
|--------------|-------------------------------------------|------------------------|
| `true`       | `CollectionResponse.STORED`               | 기존 Map에 요소 삽입 성공       |
| `true`       | `CollectionResponse.CREATED_STORED`       | Map 생성 후 요소 삽입 성공      |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음        |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Map이 아님        |
| `false`      | `CollectionResponse.ELEMENT_EXISTS`       | 해당 mKey를 가진 요소가 이미 존재함 |
| `false`      | `CollectionResponse.OVERFLOWED`           | Map이 overflow 상태       |

#### 예제

```java
String key = "Prefix:MapKey";
String mKey = "field1";
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncMopInsert(
    key, mKey, value, attributesForCreate
);

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

### asyncMopUpsert

Map에 하나의 요소를 upsert합니다. 해당 `mKey`의 요소가 없으면 삽입하고, 있으면 교체합니다.

```java
CollectionFuture<Boolean> asyncMopUpsert(
    String key,
    String mKey,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `key`: upsert 대상 Map의 key
- `mKey`: upsert할 요소의 Map key
- `value`: upsert할 요소의 값
- `attributesForCreate`: 대상 Map이 존재하지 않을 때의 동작 지정

#### 반환값

`future.get()`은 upsert 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                |
|--------------|-------------------------------------------|-------------------|
| `true`       | `CollectionResponse.STORED`               | 요소 삽입 성공          |
| `true`       | `CollectionResponse.CREATED_STORED`       | Map 생성 후 요소 삽입 성공 |
| `true`       | `CollectionResponse.REPLACED`             | 기존 요소 교체 성공       |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음   |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Map이 아님   |
| `false`      | `CollectionResponse.OVERFLOWED`           | Map이 overflow 상태  |

#### 예제

```java
String key = "Prefix:MapKey";
String mKey = "field1";
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncMopUpsert(
    key, mKey, value, attributesForCreate
);

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

### asyncMopInsertBulk

다수의 key가 가리키는 Map에 동일한 요소를 각각 삽입합니다.

```java
Future<Map<String, CollectionOperationStatus>> asyncMopInsertBulk(
    List<String> keyList,
    String mKey,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `keyList`: 삽입 대상 Map의 key 목록. null, 빈 List, 중복 key 불가
- `mKey`: 삽입할 요소의 Map key
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 Map이 존재하지 않을 때의 동작 지정

#### 반환값

`future.get()`은 삽입에 실패한 key와 실패 상태를 `Map<String, CollectionOperationStatus>`로 반환합니다.
모든 key에 대해 삽입이 성공하면 빈 Map을 반환합니다.

#### 응답 (Response)

| future.get() | future.get().get(key).getResponse() | 설명                     |
|--------------|-------------------------------------|------------------------|
| 빈 Map        | -                                   | 모든 key에 대해 삽입 성공       |
| 실패 key 포함    | `CollectionResponse.NOT_FOUND`      | 해당 key가 존재하지 않음        |
| 실패 key 포함    | `CollectionResponse.TYPE_MISMATCH`  | 해당 key가 Map이 아님        |
| 실패 key 포함    | `CollectionResponse.ELEMENT_EXISTS` | 해당 mKey를 가진 요소가 이미 존재함 |
| 실패 key 포함    | `CollectionResponse.OVERFLOWED`     | Map이 overflow 상태       |

#### 예제

```java
List<String> keyList = Arrays.asList(
    "Sample:Map1",
    "Sample:Map2",
    "Sample:Map3"
);

String mKey = "field1";
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

Future<Map<String, CollectionOperationStatus>> future =
    client.asyncMopInsertBulk(keyList, mKey, value, attributesForCreate);

try {
  Map<String, CollectionOperationStatus> result =
      future.get(700L, TimeUnit.MILLISECONDS);

  if (result.isEmpty()) {
    System.out.println("모든 Map에 삽입 성공");
    return;
  }

  for (Map.Entry<String, CollectionOperationStatus> entry : result.entrySet()) {
    System.out.println("실패한 key: " + entry.getKey());
    System.out.println("실패 원인: " + entry.getValue().getResponse());
  }
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

### asyncMopUpdate

Map에서 하나의 요소 값을 변경합니다.

```java
CollectionFuture<Boolean> asyncMopUpdate(
    String key,
    String mKey,
    Object value
)
```

#### 매개변수 (Parameters)

- `key`: 변경 대상 Map의 key
- `mKey`: 변경 대상 요소의 Map key
- `value`: 새 값

#### 반환값

`future.get()`은 요소 변경 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| `true`       | `CollectionResponse.UPDATED`              | 요소 변경 성공           |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `false`      | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 mKey를 가진 요소가 없음 |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Map이 아님    |

#### 예제

```java
String key = "Prefix:MapKey";
String mKey = "field1";
String newValue = "Updated value.";

CollectionFuture<Boolean> future = client.asyncMopUpdate(
    key, mKey, newValue
);

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## Retrieval API

### asyncMopGet

Map에서 요소를 조회합니다. 전체 조회, 단일 `mKey` 조회, 다수 `mKey` 조회를 지원합니다.

```java
// 전체 조회
CollectionFuture<Map<String, Object>> asyncMopGet(
    String key, boolean withDelete, boolean dropIfEmpty
)

// 단일 mKey 조회
CollectionFuture<Map<String, Object>> asyncMopGet(
    String key, String mKey, boolean withDelete, boolean dropIfEmpty
)

// 다수 mKey 조회
CollectionFuture<Map<String, Object>> asyncMopGet(
    String key, List<String> mKeyList, boolean withDelete, boolean dropIfEmpty
)
```

#### 매개변수 (Parameters)

- `key`: 조회 대상 Map의 key
- `mKey`: 조회할 요소의 Map key
- `mKeyList`: 조회할 요소의 Map key 목록. null, 빈 List 불가
- `withDelete`: 조회와 동시에 해당 요소를 삭제할지 여부
- `dropIfEmpty`: 요소 삭제 후 Map이 비어 있으면 Map도 삭제할지 여부

#### 반환값

`future.get()`은 조회된 요소를 `Map<String, Object>`로 반환합니다.
조건에 맞는 요소가 없으면 빈 Map을 반환하고, 연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                       |
|--------------|-------------------------------------------|--------------------------|
| 요소 Map       | `CollectionResponse.END`                  | 요소 조회 성공                 |
| 요소 Map       | `CollectionResponse.DELETED`              | 요소 조회 후 삭제 성공            |
| 요소 Map       | `CollectionResponse.DELETED_DROPPED`      | 요소 조회 및 삭제 후 빈 Map 삭제    |
| 빈 Map        | `CollectionResponse.NOT_FOUND_ELEMENT`    | Map은 존재하지만 조건에 맞는 요소가 없음 |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음          |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Map이 아님          |
| `null`       | `CollectionResponse.UNREADABLE`           | 해당 key를 읽을 수 없는 상태       |

#### 예제

```java
String key = "Prefix:MapKey";
List<String> mKeyList = Arrays.asList("mKey1", "mKey2");
boolean withDelete = false;
boolean dropIfEmpty = false;

CollectionFuture<Map<String, Object>> future = client.asyncMopGet(
    key, mKeyList, withDelete, dropIfEmpty
);

try {
  Map<String, Object> result = future.get(700L, TimeUnit.MILLISECONDS);
  if (result != null) {
    for (Map.Entry<String, Object> entry : result.entrySet()) {
      System.out.println("mkey: " + entry.getKey()
          + ", value: " + entry.getValue());
    }
  }
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## Deletion API

### asyncMopDelete

Map에서 요소를 삭제합니다. 단일 `mKey` 삭제와 전체 삭제를 지원합니다.

```java
// 전체 요소 삭제
CollectionFuture<Boolean> asyncMopDelete(
    String key, boolean dropIfEmpty
)

// 단일 mKey 삭제
CollectionFuture<Boolean> asyncMopDelete(
    String key, String mKey, boolean dropIfEmpty
)
```

#### 매개변수 (Parameters)

- `key`: 삭제 대상 Map의 key
- `mKey`: 삭제할 요소의 Map key
- `dropIfEmpty`: 요소 삭제 후 Map이 비어 있으면 Map도 삭제할지 여부

#### 반환값

`future.get()`은 요소 삭제 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| `true`       | `CollectionResponse.DELETED`              | 요소 삭제 성공           |
| `true`       | `CollectionResponse.DELETED_DROPPED`      | 요소 삭제 후 빈 Map 삭제   |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `false`      | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 mKey를 가진 요소가 없음 |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Map이 아님    |

#### 예제

```java
String key = "Prefix:MapKey";
String mKey = "field1";
boolean dropIfEmpty = true;

CollectionFuture<Boolean> future = client.asyncMopDelete(
    key, mKey, dropIfEmpty
);

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```
