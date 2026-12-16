# Set API

Set 컬렉션은 하나의 키에 대해 **중복되지 않는 요소들의 집합**을 저장합니다.

## Creation API

### asyncSopCreate

새로운 빈 Set을 생성합니다.

```java
CollectionFuture<Boolean> asyncSopCreate(
    String key,
    ElementValueType valueType,
    CollectionAttributes attributes
)
```

#### 매개변수 (Parameters)

- `key`: 생성할 Set의 key
- `valueType`: Set에 저장할 요소의 타입
- `attributes`: 생성할 Set의 속성

#### 반환값

`future.get()`은 Set 생성 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명             |
|--------------|-------------------------------------------|----------------|
| `true`       | `CollectionResponse.CREATED`              | 생성 성공          |
| `false`      | `CollectionResponse.EXISTS`               | 동일 key가 이미 존재함 |

#### 예제

```java
String key = "Sample:EmptySet";
CollectionAttributes attributes = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncSopCreate(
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

### asyncSopInsert

Set에 하나의 요소를 삽입합니다.

```java
CollectionFuture<Boolean> asyncSopInsert(
    String key,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `key`: 삽입 대상 Set의 key
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 Set이 존재하지 않을 때의 동작 지정
  - `null`: Set이 없으면 삽입하지 않음
  - `CollectionAttributes`: 지정한 속성으로 빈 Set을 먼저 생성한 후 요소 삽입

#### 반환값

`future.get()`은 요소 삽입 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                |
|--------------|-------------------------------------------|-------------------|
| `true`       | `CollectionResponse.STORED`               | 기존 Set에 요소 삽입 성공  |
| `true`       | `CollectionResponse.CREATED_STORED`       | Set 생성 후 요소 삽입 성공 |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음   |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Set이 아님   |
| `false`      | `CollectionResponse.OVERFLOWED`           | Set이 overflow 상태  |
| `false`      | `CollectionResponse.ELEMENT_EXISTS`       | 동일한 값의 요소가 이미 존재함 |

#### 예제

```java
String key = "Sample:Set";
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncSopInsert(
    key, value, attributesForCreate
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

### asyncSopInsertBulk

다수의 key가 가리키는 Set에 동일한 요소를 각각 삽입합니다.

```java
Future<Map<String, CollectionOperationStatus>> asyncSopInsertBulk(
    List<String> keyList,
    Object value,
    CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `keyList`: 삽입 대상 Set의 key 목록. null, 빈 List, 중복 key 불가
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 Set이 존재하지 않을 때의 동작 지정

#### 반환값

`future.get()`은 삽입에 실패한 key와 실패 상태를 `Map<String, CollectionOperationStatus>`로 반환합니다.
모든 key에 대해 삽입이 성공하면 빈 Map을 반환합니다.

#### 응답 (Response)

| future.get() | future.get().get(key).getResponse() | 설명                |
|--------------|-------------------------------------|-------------------|
| 빈 Map        | -                                   | 모든 key에 대해 삽입 성공  |
| 실패 key 포함    | `CollectionResponse.NOT_FOUND`      | 해당 key가 존재하지 않음   |
| 실패 key 포함    | `CollectionResponse.TYPE_MISMATCH`  | 해당 key가 Set이 아님   |
| 실패 key 포함    | `CollectionResponse.OVERFLOWED`     | Set이 overflow 상태  |
| 실패 key 포함    | `CollectionResponse.ELEMENT_EXISTS` | 동일한 값의 요소가 이미 존재함 |

#### 예제

```java
List<String> keyList = Arrays.asList(
    "Sample:Set1",
    "Sample:Set2",
    "Sample:Set3"
);
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

Future<Map<String, CollectionOperationStatus>> future =
    client.asyncSopInsertBulk(keyList, value, attributesForCreate);

try {
  Map<String, CollectionOperationStatus> result =
      future.get(700L, TimeUnit.MILLISECONDS);

  if (result.isEmpty()) {
    System.out.println("모든 Set에 삽입 성공");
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

### asyncSopGet

Set에서 임의의 `count`개 요소를 조회합니다.

```java
CollectionFuture<Set<Object>> asyncSopGet(
    String key,
    int count,
    boolean withDelete,
    boolean dropIfEmpty
)
```

#### 매개변수 (Parameters)

- `key`: 조회 대상 Set의 key
- `count`: 조회할 요소 개수
- `withDelete`: 조회와 동시에 해당 요소를 삭제할지 여부
- `dropIfEmpty`: 요소 삭제 후 Set이 비어 있으면 Set도 삭제할지 여부

#### 반환값

`future.get()`은 조회된 요소를 `Set<Object>`로 반환합니다.
조건에 맞는 요소가 없으면 빈 Set을 반환하고, 연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                    |
|--------------|-------------------------------------------|-----------------------|
| 요소 Set       | `CollectionResponse.END`                  | 요소 조회 성공              |
| 요소 Set       | `CollectionResponse.DELETED`              | 요소 조회 후 삭제 성공         |
| 요소 Set       | `CollectionResponse.DELETED_DROPPED`      | 요소 조회 및 삭제 후 빈 Set 삭제 |
| 빈 Set        | `CollectionResponse.NOT_FOUND_ELEMENT`    | Set은 존재하지만 요소가 없음     |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음       |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Set이 아님       |
| `null`       | `CollectionResponse.UNREADABLE`           | 해당 key를 읽을 수 없는 상태    |
| `null`       | `CollectionResponse.OUT_OF_RANGE`         | 조회 개수가 유효하지 않음        |

#### 예제

```java
String key = "Sample:Set";
int count = 10;
boolean withDelete = false;
boolean dropIfEmpty = false;

CollectionFuture<Set<Object>> future =
    client.asyncSopGet(key, count, withDelete, dropIfEmpty);

try {
  Set<Object> result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

### asyncSopExist

Set에 주어진 값을 가진 요소가 존재하는지 확인합니다.

```java
CollectionFuture<Boolean> asyncSopExist(
    String key,
    Object value
)
```

#### 매개변수 (Parameters)

- `key`: 조회 대상 Set의 key
- `value`: 존재 여부를 확인할 값

#### 반환값

`future.get()`은 요소 존재 여부를 `Boolean`으로 반환합니다.
`CollectionResponse.EXIST`인 경우에만 `true`를 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| `true`       | `CollectionResponse.EXIST`                | 요소가 존재함            |
| `false`      | `CollectionResponse.NOT_EXIST`            | 요소가 존재하지 않음        |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Set이 아님    |
| `false`      | `CollectionResponse.UNREADABLE`           | 해당 key를 읽을 수 없는 상태 |

#### 예제

```java
String key = "Sample:Set";
String value = "This is a value.";

CollectionFuture<Boolean> future = client.asyncSopExist(key, value);

try {
  Boolean result = future.get(700L, TimeUnit.MILLISECONDS);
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

### asyncSopDelete

Set에서 주어진 값을 가진 요소를 삭제합니다.

```java
CollectionFuture<Boolean> asyncSopDelete(
    String key,
    Object value,
    boolean dropIfEmpty
)
```

#### 매개변수 (Parameters)

- `key`: 삭제 대상 Set의 key
- `value`: 삭제할 요소의 값
- `dropIfEmpty`: 요소 삭제 후 Set이 비어 있으면 Set도 삭제할지 여부

#### 반환값

`future.get()`은 요소 삭제 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명               |
|--------------|-------------------------------------------|------------------|
| `true`       | `CollectionResponse.DELETED`              | 요소 삭제 성공         |
| `true`       | `CollectionResponse.DELETED_DROPPED`      | 요소 삭제 후 빈 Set 삭제 |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음  |
| `false`      | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 값을 가진 요소가 없음  |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 Set이 아님  |

#### 예제

```java
String key = "Sample:Set";
String value = "This is a value.";
boolean dropIfEmpty = false;

CollectionFuture<Boolean> future = client.asyncSopDelete(
    key, value, dropIfEmpty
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
