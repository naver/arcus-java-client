# List API

List 컬렉션은 하나의 키에 대해 여러 요소를 `doubly linked list` 구조로 유지합니다. 따라서 앞/뒤 삽입 및 제거를 권장합니다.

## Creation API

### asyncLopCreate

새로운 빈 List를 생성합니다.

```java
CollectionFuture<Boolean> asyncLopCreate(
    String key,
    ElementValueType valueType,
    CollectionAttributes attributes
)
```

#### 매개변수 (Parameters)

- `key`: 생성할 List의 key
- `valueType`: List에 저장할 요소의 타입
- `attributes`: 생성할 List의 속성

#### 반환값

`future.get()`은 List 생성 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명             |
|--------------|-------------------------------------------|----------------|
| `true`       | `CollectionResponse.CREATED`              | 생성 성공          |
| `false`      | `CollectionResponse.EXISTS`               | 동일 key가 이미 존재함 |

#### 예제

```java
String key = "Sample:EmptyList";
CollectionAttributes attributes = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncLopCreate(
    key, ElementValueType.OTHERS, attributes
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

## Storage API

### asyncLopInsert

List에 하나의 요소를 삽입합니다.

```java
CollectionFuture<Boolean> asyncLopInsert(
    String key,
    int index,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `key`: 삽입 대상 List의 key
- `index`: 삽입 위치
  - `0, 1, 2, ...`: List의 앞에서부터의 위치
  - `-1, -2, -3, ...`: List의 뒤에서부터의 위치
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 List가 없을 때의 생성 속성
  - `null`: List가 없으면 삽입하지 않음
  - `CollectionAttributes`: 지정한 속성으로 List를 생성한 뒤 요소 삽입

#### 반환값

`future.get()`은 요소 삽입 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| `true`       | `CollectionResponse.STORED`               | 기존 List에 요소 삽입 성공  |
| `true`       | `CollectionResponse.CREATED_STORED`       | List 생성 후 요소 삽입 성공 |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 List가 아님   |
| `false`      | `CollectionResponse.OVERFLOWED`           | List가 overflow 상태  |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | 삽입 위치가 유효하지 않음     |

#### 예제

```java
String key = "Sample:List";
int index = -1;
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncLopInsert(
    key, index, value,
    attributesForCreate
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

### asyncLopInsertBulk

다수의 key가 가리키는 List에 동일한 요소를 각각 삽입합니다.

```java
Future<Map<String, CollectionOperationStatus>> asyncLopInsertBulk(
    List<String> keyList,
    int index,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `keyList`: 삽입 대상 List의 key 목록. null, 빈 List, 중복 key 불가
- `index`: 삽입 위치
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 List가 없을 때의 생성 속성

#### 반환값

`future.get()`은 삽입에 실패한 key와 실패 상태를 `Map<String, CollectionOperationStatus>`로 반환합니다.
모든 key에 대해 삽입이 성공하면 빈 Map을 반환합니다.

#### 응답 (Response)

| future.get() | future.get().get(key).getResponse() | 설명                |
|--------------|-------------------------------------|-------------------|
| 빈 Map        | -                                   | 모든 key에 대해 삽입 성공  |
| 실패 key 포함    | `CollectionResponse.NOT_FOUND`      | 해당 key가 존재하지 않음   |
| 실패 key 포함    | `CollectionResponse.TYPE_MISMATCH`  | 해당 key가 List가 아님  |
| 실패 key 포함    | `CollectionResponse.OVERFLOWED`     | List가 overflow 상태 |
| 실패 key 포함    | `CollectionResponse.OUT_OF_RANGE`   | 삽입 위치가 유효하지 않음    |

#### 예제


```java
List<String> keyList = Arrays.asList(
    "Sample:List1",
    "Sample:List2",
    "Sample:List3"
);

int index = -1;
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

Future<Map<String, CollectionOperationStatus>> future =
    client.asyncLopInsertBulk(keyList, index, value, attributesForCreate);

try {
  Map<String, CollectionOperationStatus> result = future.get(700L, TimeUnit.MILLISECONDS);

  if (result.isEmpty()) {
    System.out.println("모든 List에 삽입 성공");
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

## Retrieval API

### asyncLopGet

List에서 하나의 인덱스 또는 인덱스 범위에 해당하는 요소를 조회합니다.

```java
CollectionFuture<List<Object>> asyncLopGet(
    String key, int index, boolean withDelete, boolean dropIfEmpty
)

CollectionFuture<List<Object>> asyncLopGet(
    String key, int from, int to, boolean withDelete, boolean dropIfEmpty
)
```

#### 매개변수 (Parameters)

- `key`: 조회 대상 List의 key
- `index`: 조회할 단일 위치
- `from`: 조회 시작 위치
- `to`: 조회 종료 위치
- `withDelete`: 조회와 동시에 해당 요소를 삭제할지 여부
- `dropIfEmpty`: 요소 삭제 후 List가 비어 있으면 List도 삭제할지 여부

#### 반환값

`future.get()`은 조회된 요소 목록을 `List<Object>`로 반환합니다.
조건에 맞는 요소가 없으면 빈 List를 반환하고, 연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                        |
|--------------|-------------------------------------------|---------------------------|
| 요소 List      | `CollectionResponse.END`                  | 요소 조회 성공                  |
| 요소 List      | `CollectionResponse.DELETED`              | 요소 조회 후 삭제 성공             |
| 요소 List      | `CollectionResponse.DELETED_DROPPED`      | 요소 조회 및 삭제 후 빈 List 삭제    |
| 빈 List       | `CollectionResponse.NOT_FOUND_ELEMENT`    | List는 존재하지만 조건에 맞는 요소가 없음 |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음           |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 List가 아님          |
| `null`       | `CollectionResponse.UNREADABLE`           | 해당 key를 읽을 수 없는 상태        |
| `null`       | `CollectionResponse.OUT_OF_RANGE`         | 조회 범위가 유효하지 않음            |

#### 예제

```java
String key = "Sample:List";
int from = 0;
int to = 5;
boolean withDelete = false;
boolean dropIfEmpty = false;

CollectionFuture<List<Object>> future = client.asyncLopGet(
    key, from, to, withDelete, dropIfEmpty
);

try {
  List<Object> result = future.get(700L, TimeUnit.MILLISECONDS);
  CollectionResponse response = future.getOperationStatus().getResponse();

  System.out.println(result);
  System.out.println(response);
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## Deletion API

### asyncLopDelete

List에서 하나의 인덱스 또는 인덱스 범위에 해당하는 요소를 삭제합니다.

```java
CollectionFuture<Boolean> asyncLopDelete(
    String key, int index, boolean dropIfEmpty
)

CollectionFuture<Boolean> asyncLopDelete(
    String key, int from, int to, boolean dropIfEmpty
)
```

#### 매개변수 (Parameters)

- `key`: 삭제 대상 List의 key
- `index`: 삭제할 단일 위치
- `from`: 삭제 시작 위치
- `to`: 삭제 종료 위치
- `dropIfEmpty`: 요소 삭제 후 List가 비어 있으면 List도 삭제할지 여부

#### 반환값

`future.get()`은 삭제 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| `true`       | `CollectionResponse.DELETED`              | 요소 삭제 성공           |
| `true`       | `CollectionResponse.DELETED_DROPPED`      | 요소 삭제 후 빈 List 삭제  |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `false`      | `CollectionResponse.NOT_FOUND_ELEMENT`    | 조건에 맞는 요소가 존재하지 않음 |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 List가 아님   |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | 삭제 범위가 유효하지 않음     |

#### 예제

```java
String key = "Sample:List";
int from = 0;
int to = 10;
boolean dropIfEmpty = false;

CollectionFuture<Boolean> future = client.asyncLopDelete(
    key, from, to, dropIfEmpty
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
