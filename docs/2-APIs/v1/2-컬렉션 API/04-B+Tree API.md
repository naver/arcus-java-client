# B+Tree API

B+Tree 컬렉션은 하나의 키에 대해 `bKey`(B+Tree Key)로 정렬된 요소들의 집합을 저장합니다.

## BKey(B+Tree Key) 타입

하나의 B+Tree 내에서 모든 요소는 동일한 `bKey` 유형을 가져야 합니다.

- `long`: 0 이상의 정수만 허용. 음수 입력 시 `IllegalArgumentException` 발생
- `byte[]`: null 불가. 최대 31바이트까지 사용 가능. null이거나 31바이트 초과 시 `IllegalArgumentException` 발생

## Element Flag 관련 객체

B+Tree 요소는 선택적으로 EFlag(Element Flag)를 가질 수 있습니다.

- EFlag는 `byte[]`로 표현되며, 길이는 1~31바이트
- EFlag가 필요하지 않은 경우 `null` 지정 가능

EFlag는 조회, 삭제, 개수 조회 등의 조건으로 사용할 수 있으며, `asyncBopUpdate()`에서 `ElementFlagUpdate`를 통해 변경하거나 제거할 수 있습니다.

### ElementFlagFilter

요소 조회, 삭제, 개수 조회 시 EFlag 값에 대한 필터 조건을 지정하는 객체입니다.

필터를 사용하지 않을 때는 `ElementFlagFilter.DO_NOT_FILTER` 혹은 `null`을 지정합니다.

#### 생성 및 설정

```java
// 생성자
ElementFlagFilter(
    ElementFlagFilter.CompOperands compOperand,
    byte[] compValue
)

// compare 연산자와 비교 값 설정
ElementFlagFilter setCompareOffset(int offset)

ElementFlagFilter setBitOperand(
    ElementFlagFilter.BitWiseOperands bitOp,
    byte[] bitCompValue
)
```

- compare 연산자와 비교 값은 생성자에서 지정
- bitwise 연산자와 피연산자는 `setBitOperand()`로 선택적으로 지정
- compare를 시작할 바이트 위치는 `setCompareOffset()`으로 지정하며, 기본값은 `0`

#### compare 연산자

| 연산자                                             | 설명  |
|-------------------------------------------------|-----|
| `ElementFlagFilter.CompOperands.Equal`          | 일치  |
| `ElementFlagFilter.CompOperands.NotEqual`       | 불일치 |
| `ElementFlagFilter.CompOperands.LessThan`       | 미만  |
| `ElementFlagFilter.CompOperands.LessOrEqual`    | 이하  |
| `ElementFlagFilter.CompOperands.GreaterThan`    | 초과  |
| `ElementFlagFilter.CompOperands.GreaterOrEqual` | 이상  |

#### bitwise 연산자

| 연산자                                     | 설명  |
|-----------------------------------------|-----|
| `ElementFlagFilter.BitWiseOperands.AND` | AND |
| `ElementFlagFilter.BitWiseOperands.OR`  | OR  |
| `ElementFlagFilter.BitWiseOperands.XOR` | XOR |

#### 예제

```java
// EFlag의 두 번째 바이트를 0x01과 AND 연산한 결과가 0x01인 요소 조회
ElementFlagFilter filter = new ElementFlagFilter(
    ElementFlagFilter.CompOperands.Equal,
    new byte[] { 1 }
);

filter.setBitOperand(
    ElementFlagFilter.BitWiseOperands.AND,
    new byte[] { 1 }
);

filter.setCompareOffset(1);
```

### ElementMultiFlagsFilter

여러 EFlag 값에 대한 IN / NOT IN 연산을 수행하는 필터 객체입니다.

#### 생성 및 설정

```java
ElementMultiFlagsFilter()

ElementMultiFlagsFilter setCompOperand(
    ElementFlagFilter.CompOperands compOperand
)

ElementMultiFlagsFilter addCompValue(byte[] compValue)
```

`ElementMultiFlagsFilter`는 앞에서 설명한 compare 연산자 중 `Equal`과 `NotEqual`만 지원합니다.

- `Equal`: EFlag 값이 비교 값 중 하나와 일치하는 요소를 선택(IN)
- `NotEqual`: EFlag 값이 모든 비교 값과 다른 요소를 선택(NOT IN)

#### 특징

- compare 값은 1~31 bytes여야 하며, 여러 compare 값은 모두 같은 길이여야 함
- 최대 100개까지 추가 가능
- `asyncBopGet`, `asyncBopGetItemCount`, `asyncBopDelete`, `asyncBopSortMergeGet`에서 사용 가능

#### 예제

```java
// EFlag 값이 0x0102 또는 0x0104인 요소 조회 (IN 연산)
ElementMultiFlagsFilter filter = new ElementMultiFlagsFilter();
filter.setCompOperand(ElementFlagFilter.CompOperands.Equal);
filter.addCompValue(new byte[] { 1, 2 });
filter.addCompValue(new byte[] { 1, 4 });
```

### ElementFlagUpdate

`asyncBopUpdate()`에서 EFlag 값을 변경할 때 사용하는 객체입니다.

#### 생성

```java
ElementFlagUpdate(byte[] elementFlag)

ElementFlagUpdate(
    int elementFlagOffset,
    ElementFlagFilter.BitWiseOperands bitOp,
    byte[] elementFlag
)
```

- `new ElementFlagUpdate(byte[])`: EFlag 전체 값을 새 값으로 교체
- `new ElementFlagUpdate(offset, bitOp, byte[])`: EFlag의 offset 위치부터 기존 EFlag와 bitwise 연산을 수행한 결과로 갱신
- `ElementFlagUpdate.RESET_FLAG`: EFlag 제거

## Creation API

### asyncBopCreate

새로운 빈 B+Tree를 생성합니다.

```java
CollectionFuture<Boolean> asyncBopCreate(
    String key,
    ElementValueType valueType,
    CollectionAttributes attributes
)
```

#### 매개변수 (Parameters)

- `key`: 생성할 B+Tree의 key
- `valueType`: B+Tree에 저장할 요소의 타입
- `attributes`: 생성할 B+Tree의 속성

#### 반환값

`future.get()`은 B+Tree 생성 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명             |
|--------------|-------------------------------------------|----------------|
| `true`       | `CollectionResponse.CREATED`              | 생성 성공          |
| `false`      | `CollectionResponse.EXISTS`               | 동일 key가 이미 존재함 |

#### 예제

```java
String key = "Sample:EmptyBTree";
CollectionAttributes attributes = new CollectionAttributes();
attributes.setExpireTime(60);

CollectionFuture<Boolean> future = client.asyncBopCreate(
    key, ElementValueType.STRING, attributes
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

### asyncBopInsert

B+Tree에 하나의 요소를 삽입합니다.

```java
CollectionFuture<Boolean> asyncBopInsert(
    String key, long bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
CollectionFuture<Boolean> asyncBopInsert(
    String key, byte[] bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `key`: 삽입 대상 B+Tree의 key
- `bKey`: 삽입할 요소의 BKey (`long` 또는 `byte[]`)
- `eFlag`: 삽입할 요소의 element flag. 필요하지 않으면 `null`
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 B+Tree가 존재하지 않을 때의 동작 지정
  - `null`: B+Tree가 없으면 삽입하지 않음
  - `CollectionAttributes`: 지정한 속성으로 B+Tree를 생성한 뒤 요소 삽입

#### 반환값

`future.get()`은 요소 삽입 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                           |
|--------------|-------------------------------------------|------------------------------|
| `true`       | `CollectionResponse.STORED`               | 기존 B+Tree에 요소 삽입 성공          |
| `true`       | `CollectionResponse.CREATED_STORED`       | B+Tree 생성 후 요소 삽입 성공         |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음              |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님           |
| `false`      | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름      |
| `false`      | `CollectionResponse.ELEMENT_EXISTS`       | 해당 BKey를 가진 요소가 이미 존재함       |
| `false`      | `CollectionResponse.OVERFLOWED`           | B+Tree가 overflow 상태          |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | BKey가 B+Tree의 trimmed 영역에 해당 |

#### 예제

```java
String key = "Prefix:BTreeKey";
long bKey = 1L;
String value = "This is a value.";
byte[] eFlag = new byte[] { 1, 1, 1, 1 };
CollectionAttributes attributesForCreate = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncBopInsert(
    key, bKey, eFlag, value, attributesForCreate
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

### asyncBopUpsert

B+Tree에 하나의 요소를 upsert합니다. 해당 BKey의 요소가 없으면 삽입하고, 있으면 교체합니다.

```java
CollectionFuture<Boolean> asyncBopUpsert(
    String key, long bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
CollectionFuture<Boolean> asyncBopUpsert(
    String key, byte[] bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

매개변수 (Parameters)는 `asyncBopInsert`와 동일합니다.

#### 반환값

`future.get()`은 upsert 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                           |
|--------------|-------------------------------------------|------------------------------|
| `true`       | `CollectionResponse.STORED`               | 요소 삽입 성공                     |
| `true`       | `CollectionResponse.CREATED_STORED`       | B+Tree 생성 후 요소 삽입 성공         |
| `true`       | `CollectionResponse.REPLACED`             | 기존 요소 교체 성공                  |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음              |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님           |
| `false`      | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름      |
| `false`      | `CollectionResponse.OVERFLOWED`           | B+Tree가 overflow 상태          |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | BKey가 B+Tree의 trimmed 영역에 해당 |

#### 예제

```java
String key = "Prefix:BTreeKey";
long bKey = 1L;
String value = "This is a value.";
byte[] eFlag = new byte[] { 1, 1, 1, 1 };
CollectionAttributes attributesForCreate = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncBopUpsert(
    key, bKey, eFlag, value, attributesForCreate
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

### asyncBopInsertAndGetTrimmed

B+Tree에 요소를 삽입하면서, 삽입으로 인해 암묵적으로 삭제(trim)되는 요소가 있으면 해당 요소를 함께 반환합니다.

```java
BTreeStoreAndGetFuture<Boolean, Object> asyncBopInsertAndGetTrimmed(
    String key, long bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
BTreeStoreAndGetFuture<Boolean, Object> asyncBopInsertAndGetTrimmed(
    String key, byte[] bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

매개변수 (Parameters)는 `asyncBopInsert`와 동일합니다.

#### 반환값

`future.get()`은 요소 삽입 성공 여부를 `Boolean`으로 반환합니다.
trim된 요소가 있으면 `future.getElement()`로 확인합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                           |
|--------------|-------------------------------------------|------------------------------|
| `true`       | `CollectionResponse.STORED`               | 요소 삽입 성공                     |
| `true`       | `CollectionResponse.CREATED_STORED`       | B+Tree 생성 후 요소 삽입 성공         |
| `true`       | `CollectionResponse.TRIMMED`              | 요소 삽입 후 trim된 요소 조회 가능       |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음              |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님           |
| `false`      | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름      |
| `false`      | `CollectionResponse.ELEMENT_EXISTS`       | 해당 BKey를 가진 요소가 이미 존재함       |
| `false`      | `CollectionResponse.OVERFLOWED`           | B+Tree가 overflow 상태          |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | BKey가 B+Tree의 trimmed 영역에 해당 |

`future.getElement()`에서 확인할 수 있는 값은 아래와 같습니다.

| 메서드               | 반환 타입 | 설명 |
|--------------------|----------|------|
| `getValue()`       | Object   | 요소의 값 |
| `getLongBkey()`    | long     | BKey 값 (`long`) |
| `getByteArrayBkey()` | byte[]  | BKey 값 (`byte[]`) |
| `getEFlag()`       | byte[]   | element flag 값 |

### asyncBopUpsertAndGetTrimmed

B+Tree에 요소를 upsert하면서, 저장 과정에서 암묵적으로 삭제(trim)되는 요소가 있으면 해당 요소를 함께 반환합니다.

```java
BTreeStoreAndGetFuture<Boolean, Object> asyncBopUpsertAndGetTrimmed(
    String key, long bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
BTreeStoreAndGetFuture<Boolean, Object> asyncBopUpsertAndGetTrimmed(
    String key, byte[] bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

매개변수 (Parameters)는 `asyncBopUpsert`와 동일합니다.

#### 반환값

`future.get()`은 upsert 성공 여부를 `Boolean`으로 반환합니다.
trim된 요소가 있으면 `future.getElement()`로 확인합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                           |
|--------------|-------------------------------------------|------------------------------|
| `true`       | `CollectionResponse.STORED`               | 요소 삽입 성공                     |
| `true`       | `CollectionResponse.CREATED_STORED`       | B+Tree 생성 후 요소 삽입 성공         |
| `true`       | `CollectionResponse.REPLACED`             | 기존 요소 교체 성공                  |
| `true`       | `CollectionResponse.TRIMMED`              | 요소 저장 후 trim된 요소 조회 가능       |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음              |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님           |
| `false`      | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름      |
| `false`      | `CollectionResponse.OVERFLOWED`           | B+Tree가 overflow 상태          |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | BKey가 B+Tree의 trimmed 영역에 해당 |

trim된 요소 정보는 `asyncBopInsertAndGetTrimmed`와 동일하게 `future.getElement()`로 확인합니다.

### asyncBopInsertBulk

다수의 key가 가리키는 B+Tree에 동일한 요소를 각각 삽입합니다.

```java
Future<Map<String, CollectionOperationStatus>> asyncBopInsertBulk(
    List<String> keyList, long bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
Future<Map<String, CollectionOperationStatus>> asyncBopInsertBulk(
    List<String> keyList, byte[] bKey, byte[] eFlag,
    Object value, CollectionAttributes attributesForCreate
)
```

#### 매개변수 (Parameters)

- `keyList`: 삽입 대상 B+Tree의 key 목록. null, 빈 List, 중복 key 불가
- `bKey`: 삽입할 요소의 BKey
- `eFlag`: 삽입할 요소의 element flag
- `value`: 삽입할 요소의 값
- `attributesForCreate`: 대상 B+Tree가 존재하지 않을 때의 동작 지정

#### 반환값

`future.get()`은 삽입에 실패한 key와 실패 상태를 `Map<String, CollectionOperationStatus>`로 반환합니다.
모든 key에 대해 삽입이 성공하면 빈 Map을 반환합니다.

#### 응답 (Response)

| future.get() | future.get().get(key).getResponse() | 설명                           |
|--------------|-------------------------------------|------------------------------|
| 빈 Map        | -                                   | 모든 key에 대해 삽입 성공             |
| 실패 key 포함    | `CollectionResponse.NOT_FOUND`      | 해당 key가 존재하지 않음              |
| 실패 key 포함    | `CollectionResponse.TYPE_MISMATCH`  | 해당 key가 B+Tree가 아님           |
| 실패 key 포함    | `CollectionResponse.BKEY_MISMATCH`  | BKey 유형이 기존 BKey 유형과 다름      |
| 실패 key 포함    | `CollectionResponse.ELEMENT_EXISTS` | 해당 BKey를 가진 요소가 이미 존재함       |
| 실패 key 포함    | `CollectionResponse.OVERFLOWED`     | B+Tree가 overflow 상태          |
| 실패 key 포함    | `CollectionResponse.OUT_OF_RANGE`   | BKey가 B+Tree의 trimmed 영역에 해당 |

#### 예제

```java
List<String> keyList = Arrays.asList(
    "Sample:BTree1",
    "Sample:BTree2",
    "Sample:BTree3"
);
long bKey = 1L;
byte[] eFlag = new byte[] { 1, 1 };
String value = "This is a value.";
CollectionAttributes attributesForCreate = new CollectionAttributes();

Future<Map<String, CollectionOperationStatus>> future =
    client.asyncBopInsertBulk(
        keyList, bKey, eFlag, value, attributesForCreate
    );

try {
  Map<String, CollectionOperationStatus> result =
      future.get(700L, TimeUnit.MILLISECONDS);

  if (result.isEmpty()) {
    System.out.println("모든 B+Tree에 삽입 성공");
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

### asyncBopUpdate

B+Tree에서 하나의 요소의 EFlag와 value를 변경하거나 둘 중 하나만 변경합니다.

```java
CollectionFuture<Boolean> asyncBopUpdate(
    String key, long bKey,
    ElementFlagUpdate eFlagUpdate, Object value
)
CollectionFuture<Boolean> asyncBopUpdate(
    String key, byte[] bKey,
    ElementFlagUpdate eFlagUpdate, Object value
)
```

#### 매개변수 (Parameters)

- `key`: 변경 대상 B+Tree의 key
- `bKey`: 변경 대상 요소의 BKey
- `eFlagUpdate`: EFlag 변경 내용
  - `null`: EFlag를 변경하지 않음
  - `ElementFlagUpdate.RESET_FLAG`: EFlag 삭제
  - `new ElementFlagUpdate(byte[])`: EFlag 전체를 새 값으로 교체
  - `new ElementFlagUpdate(int offset, BitWiseOperands bitOp, byte[] flag)`: EFlag 부분 변경
- `value`: 새 값. `null`이면 값을 변경하지 않음

#### 반환값

`future.get()`은 요소 변경 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                           |
|--------------|-------------------------------------------|------------------------------|
| `true`       | `CollectionResponse.UPDATED`              | 요소 변경 성공                     |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음              |
| `false`      | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 BKey를 가진 요소가 없음           |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님           |
| `false`      | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름      |
| `false`      | `CollectionResponse.EFLAG_MISMATCH`       | `eFlagUpdate`가 기존 EFlag와 불일치 |

#### 사용 예시

```java
// value만 변경
client.asyncBopUpdate(key, bKey, null, newValue);

// eflag 전체 교체
ElementFlagUpdate eFlagUpdate =
    new ElementFlagUpdate(new byte[] { 1, 0, 1, 0 });
client.asyncBopUpdate(key, bKey, eFlagUpdate, null);

// eflag 삭제
client.asyncBopUpdate(key, bKey, ElementFlagUpdate.RESET_FLAG, null);

// eflag 부분 변경 (offset 1에서 0x01과 AND 연산)
ElementFlagUpdate partialUpdate =
    new ElementFlagUpdate(1, BitWiseOperands.AND, new byte[] { 1 });
client.asyncBopUpdate(key, bKey, partialUpdate, null);
```

#### 예제

```java
String key = "Prefix:BTreeKey";
long bKey = 1L;
ElementFlagUpdate eFlagUpdate =
    new ElementFlagUpdate(new byte[] { 1, 0, 1, 0 });

CollectionFuture<Boolean> future = client.asyncBopUpdate(
    key, bKey, eFlagUpdate, null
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

### asyncBopIncr

B+Tree 요소의 숫자형 문자열 값을 증가시킵니다.

```java
CollectionFuture<Long> asyncBopIncr(
    String key, long bKey, int by
)
CollectionFuture<Long> asyncBopIncr(
    String key, byte[] bKey, int by
)
CollectionFuture<Long> asyncBopIncr(
    String key, long bKey, int by, long initial, byte[] eFlag
)
CollectionFuture<Long> asyncBopIncr(
    String key, byte[] bKey, int by, long initial, byte[] eFlag
)
```

#### 매개변수 (Parameters)

- `key`: B+Tree의 key
- `bKey`: 증가시킬 요소의 BKey
- `by`: 증가시킬 값. 1 이상의 값만 허용
- `initial`: 해당 BKey의 요소가 없을 때 새로 삽입할 초기값. 0 이상의 값만 허용
- `eFlag`: 초기값과 함께 삽입할 element flag. `null` 또는 1~31바이트

#### 반환값

`future.get()`은 증가 후 값을 `Long`으로 반환합니다.
초기값을 지정한 오버로드에서 해당 BKey의 요소가 없으면 초기값을 새로 삽입하고 반환합니다.
연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                             |
|--------------|-------------------------------------------|--------------------------------|
| 증가 후 값       | `CollectionResponse.END`                  | 증가 성공                          |
| 초기값          | `CollectionResponse.END`                  | 해당 BKey의 요소가 없어 초기값 삽입 성공      |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음                |
| `null`       | `CollectionResponse.NOT_FOUND_ELEMENT`    | 초기값을 지정하지 않았으며 해당 BKey의 요소가 없음 |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님             |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름        |
| `null`       | `CollectionResponse.UNREADABLE`           | 읽기 불가 상태의 B+Tree               |
| `null`       | `CollectionResponse.OVERFLOWED`           | 초기값 삽입 시 B+Tree가 overflow 상태   |
| `null`       | `CollectionResponse.OUT_OF_RANGE`         | 초기값 삽입 시 BKey가 trimmed 영역에 해당  |

#### 예제

```java
String key = "Prefix:BTree";
long bKey = 0L;

CollectionFuture<Long> future = client.asyncBopIncr(key, bKey, 2);

try {
  Long result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

### asyncBopDecr

B+Tree 요소의 숫자형 문자열 값을 감소시킵니다. 감소 결과가 0보다 작으면 0을 저장합니다.

```java
CollectionFuture<Long> asyncBopDecr(
    String key, long bKey, int by
)
CollectionFuture<Long> asyncBopDecr(
    String key, byte[] bKey, int by
)
CollectionFuture<Long> asyncBopDecr(
    String key, long bKey, int by, long initial, byte[] eFlag
)
CollectionFuture<Long> asyncBopDecr(
    String key, byte[] bKey, int by, long initial, byte[] eFlag
)
```

#### 매개변수 (Parameters)

- `key`: B+Tree의 key
- `bKey`: 감소시킬 요소의 BKey
- `by`: 감소시킬 값. 1 이상의 값만 허용
- `initial`: 해당 BKey의 요소가 없을 때 새로 삽입할 초기값. 0 이상의 값만 허용
- `eFlag`: 초기값과 함께 삽입할 element flag. `null` 또는 1~31바이트

#### 반환값

`future.get()`은 감소 후 값을 `Long`으로 반환합니다.
초기값을 지정한 오버로드에서 해당 BKey의 요소가 없으면 감소 연산 없이 초기값을 새로 삽입하고 반환합니다.
연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                             |
|--------------|-------------------------------------------|--------------------------------|
| 감소 후 값       | `CollectionResponse.END`                  | 감소 성공                          |
| 초기값          | `CollectionResponse.END`                  | 해당 BKey의 요소가 없어 초기값 삽입 성공      |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음                |
| `null`       | `CollectionResponse.NOT_FOUND_ELEMENT`    | 초기값을 지정하지 않았으며 해당 BKey의 요소가 없음 |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님             |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름        |
| `null`       | `CollectionResponse.UNREADABLE`           | 읽기 불가 상태의 B+Tree               |
| `null`       | `CollectionResponse.OVERFLOWED`           | 초기값 삽입 시 B+Tree가 overflow 상태   |
| `null`       | `CollectionResponse.OUT_OF_RANGE`         | 초기값 삽입 시 BKey가 trimmed 영역에 해당  |

#### 예제

```java
String key = "Prefix:BTree";
long bKey = 0L;

CollectionFuture<Long> future = client.asyncBopDecr(key, bKey, 2);

try {
  Long result = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(result);
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## Retrieval API

### asyncBopGet

B+Tree에서 단일 BKey 또는 BKey range에 해당하는 요소를 조회합니다.

```java
// 단일 bKey 조회
CollectionFuture<Map<Long, Element<Object>>> asyncBopGet(
    String key, long bKey,
    ElementFlagFilter eFlagFilter,
    boolean withDelete, boolean dropIfEmpty
)

// bKey range 조회
CollectionFuture<Map<Long, Element<Object>>> asyncBopGet(
    String key, long from, long to,
    ElementFlagFilter eFlagFilter,
    int offset, int count,
    boolean withDelete, boolean dropIfEmpty
)
```

`byte[]` BKey를 사용하는 오버로드도 동일하게 제공됩니다.

#### 매개변수 (Parameters)

- `key`: 조회 대상 B+Tree의 key
- `bKey` 또는 `from, to`: 조회 대상 BKey 또는 BKey 범위
- `eFlagFilter`: EFlag에 대한 필터 조건. 미사용 시 `ElementFlagFilter.DO_NOT_FILTER`
- `offset, count`: 조건을 만족하는 요소 중 실제 조회할 범위
- `withDelete`: 조회와 동시에 해당 요소를 삭제할지 여부
- `dropIfEmpty`: 요소 삭제 후 B+Tree가 비어 있으면 B+Tree도 삭제할지 여부

#### 반환값

`future.get()`은 조회된 요소를 BKey 기준 Map으로 반환합니다.
조건에 맞는 요소가 없으면 빈 Map을 반환하고, 연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                          |
|--------------|-------------------------------------------|-----------------------------|
| 요소 Map       | `CollectionResponse.END`                  | 요소 조회 성공, trim 영역 없음        |
| 요소 Map       | `CollectionResponse.TRIMMED`              | 요소 조회 성공, 조회 범위에 trim 영역 있음 |
| 요소 Map       | `CollectionResponse.DELETED`              | 요소 조회 후 삭제 성공               |
| 요소 Map       | `CollectionResponse.DELETED_DROPPED`      | 요소 조회 및 삭제 후 빈 B+Tree 삭제    |
| 빈 Map        | `CollectionResponse.NOT_FOUND_ELEMENT`    | 조건에 맞는 요소 없음, trim 영역 없음    |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음             |
| `null`       | `CollectionResponse.OUT_OF_RANGE`         | 조건에 맞는 요소 없음, trim 영역 있음    |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님          |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름     |
| `null`       | `CollectionResponse.UNREADABLE`           | 해당 key를 읽을 수 없는 상태          |

반환된 `Map<Long, Element<Object>>`에서 각 요소의 정보를 확인할 수 있습니다.

| Element 메서드          | 반환 타입  | 설명                |
|----------------------|--------|-------------------|
| `getValue()`         | Object | 요소의 값             |
| `getLongBkey()`      | long   | BKey 값 (`long`)   |
| `getByteArrayBkey()` | byte[] | BKey 값 (`byte[]`) |
| `getEFlag()`         | byte[] | element flag 값    |

#### 예제

```java
String key = "Prefix:BTreeKey";
long from = 1L;
long to = 100L;
ElementFlagFilter filter = ElementFlagFilter.DO_NOT_FILTER;

CollectionFuture<Map<Long, Element<Object>>> future =
    client.asyncBopGet(key, from, to, filter, 0, 10, false, false);

try {
  Map<Long, Element<Object>> result = future.get(700L, TimeUnit.MILLISECONDS);
  if (result != null) {
    for (Map.Entry<Long, Element<Object>> entry : result.entrySet()) {
      System.out.println("bkey: " + entry.getKey());
      System.out.println("value: " + entry.getValue().getValue());
    }
  }
  System.out.println(future.getOperationStatus().getResponse());
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

### asyncBopGetItemCount

B+Tree에서 BKey 범위와 EFlagFilter 조건을 만족하는 요소의 개수를 조회합니다.

```java
CollectionFuture<Integer> asyncBopGetItemCount(
    String key, long from, long to,
    ElementFlagFilter eFlagFilter
)
CollectionFuture<Integer> asyncBopGetItemCount(
    String key, byte[] from, byte[] to,
    ElementFlagFilter eFlagFilter
)
```

#### 매개변수 (Parameters)

- `key`: B+Tree의 key
- `from, to`: 조회 범위의 BKey range
- `eFlagFilter`: EFlag에 대한 필터 조건

#### 반환값

`future.get()`은 조건에 맞는 요소 개수를 `Integer`로 반환합니다.
연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| 요소 개수        | `CollectionResponse.END`                  | 개수 조회 성공           |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님 |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형 불일치        |
| `null`       | `CollectionResponse.UNREADABLE`           | 읽기 불가 상태           |

### asyncBopGetBulk

다수의 B+Tree에서 BKey 범위 조건을 만족하는 요소들을 일괄 조회합니다.

```java
CollectionGetBulkFuture<Map<String, BTreeGetResult<Long, Object>>> asyncBopGetBulk(
    List<String> keyList, long from, long to,
    ElementFlagFilter eFlagFilter, int offset, int count
)
CollectionGetBulkFuture<Map<String, BTreeGetResult<ByteArrayBKey, Object>>> asyncBopGetBulk(
    List<String> keyList, byte[] from, byte[] to,
    ElementFlagFilter eFlagFilter, int offset, int count
)
```

#### 매개변수 (Parameters)

- `keyList`: B+Tree key 목록
- `from, to`: 조회 범위의 BKey range
- `eFlagFilter`: EFlag에 대한 필터 조건
- `offset`: 조회 시작 위치. 0 이상
- `count`: 조회할 요소 개수. 1 이상 50 이하

#### 반환값

`future.get()`은 key별 조회 결과를 `Map<String, BTreeGetResult>`로 반환합니다.

#### 응답 (Response)

| BTreeGetResult.getElements() | BTreeGetResult.getCollectionResponse().getResponse() | 설명                   |
|------------------------------|------------------------------------------------------|----------------------|
| not null                     | `CollectionResponse.OK`                              | 요소 조회 완료, trim 영역 없음 |
| not null                     | `CollectionResponse.TRIMMED`                         | 요소 조회 완료, trim 영역 있음 |
| `null`                       | `CollectionResponse.NOT_FOUND`                       | 해당 key가 존재하지 않음      |
| `null`                       | `CollectionResponse.NOT_FOUND_ELEMENT`               | 조건에 맞는 요소 없음         |
| `null`                       | `CollectionResponse.OUT_OF_RANGE`                    | 요소 없음, trim 영역 있음    |
| `null`                       | `CollectionResponse.TYPE_MISMATCH`                   | 해당 key가 B+Tree가 아님   |
| `null`                       | `CollectionResponse.BKEY_MISMATCH`                   | BKey 유형 불일치          |
| `null`                       | `CollectionResponse.UNREADABLE`                      | 읽기 불가 상태             |

### asyncBopSortMergeGet

여러 B+Tree에 분산된 요소를 sort-merge 방식으로 병합하여 조회합니다. 이때 물리적으로 분리된 B+Tree들은 논리적으로 하나의 B+Tree처럼 처리됩니다.

```java
SMGetFuture<List<SMGetElement<Object>>> asyncBopSortMergeGet(
    List<String> keyList, long from, long to,
    ElementFlagFilter eFlagFilter, int count, boolean unique
)
SMGetFuture<List<SMGetElement<Object>>> asyncBopSortMergeGet(
    List<String> keyList, byte[] from, byte[] to,
    ElementFlagFilter eFlagFilter, int count, boolean unique
)
```

#### 매개변수 (Parameters)

- `keyList`: B+Tree key 목록
- `from, to`: 조회 범위의 BKey range
- `eFlagFilter`: EFlag에 대한 필터 조건
- `count`: 조회할 요소 개수. 1 이상 1,000 이하
- `unique`: `true`이면 중복 BKey를 하나로 병합하고, `false`이면 중복 BKey를 허용

#### 반환값

`future.get()`은 병합 조회된 요소 목록을 `List<SMGetElement<Object>>`로 반환합니다.
`future.getMissedKeys()`로 조회에 참여하지 못한 key를, `future.getTrimmedKeys()`로 trim이 발생한 key를 확인할 수 있습니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| not null     | `CollectionResponse.END`                  | 조회 완료, 중복 BKey 없음  |
| not null     | `CollectionResponse.DUPLICATED`           | 조회 완료, 중복 BKey 존재  |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님 |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형 불일치        |
| `null`       | `CollectionResponse.ATTR_MISMATCH`        | B+Tree 속성이 서로 다름   |

#### 예제

```java
List<String> keyList = Arrays.asList("Prefix:KeyA", "Prefix:KeyB", "Prefix:KeyC");
long from = 0L;
long to = 100L;

SMGetFuture<List<SMGetElement<Object>>> future =
    client.asyncBopSortMergeGet(
        keyList, from, to, ElementFlagFilter.DO_NOT_FILTER, 10, false
    );

try {
  List<SMGetElement<Object>> result = future.get(700L, TimeUnit.MILLISECONDS);
  for (SMGetElement<Object> element : result) {
    System.out.println("key: " + element.getKey()
        + ", bkey: " + element.getBkey()
        + ", value: " + element.getValue());
  }

  for (Map.Entry<String, CollectionOperationStatus> missed
      : future.getMissedKeys().entrySet()) {
    System.out.println("Missed key: " + missed.getKey()
        + ", 원인: " + missed.getValue().getResponse());
  }

  for (SMGetTrimKey trimmed : future.getTrimmedKeys()) {
    System.out.println("Trimmed key: " + trimmed.getKey()
        + ", bkey: " + trimmed.getBkey());
  }
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```
        
### asyncBopFindPosition

B+Tree에서 주어진 BKey의 요소가 정렬 순서상 어떤 위치(position)에 있는지 조회합니다.

```java
CollectionFuture<Integer> asyncBopFindPosition(
    String key, long bKey, BTreeOrder order
)
CollectionFuture<Integer> asyncBopFindPosition(
    String key, byte[] bKey, BTreeOrder order
)
```

#### 매개변수 (Parameters)

- `key`: B+Tree의 key
- `bKey`: 조회할 요소의 BKey
- `order`: 정렬 기준 (`BTreeOrder.ASC` 또는 `BTreeOrder.DESC`). null 불가

#### 반환값

`future.get()`은 요소의 position을 `Integer`로 반환합니다.
연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| position     | `CollectionResponse.OK`                   | 위치 조회 성공           |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `null`       | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 BKey의 요소가 없음    |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님 |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형 불일치        |
| `null`       | `CollectionResponse.UNREADABLE`           | 읽기 불가 상태           |

### asyncBopGetByPosition

B+Tree에서 position 기반으로 요소를 조회합니다.

```java
CollectionFuture<Map<Integer, Element<Object>>> asyncBopGetByPosition(
    String key, BTreeOrder order, int pos
)
CollectionFuture<Map<Integer, Element<Object>>> asyncBopGetByPosition(
    String key, BTreeOrder order, int from, int to
)
```

#### 매개변수 (Parameters)

- `key`: B+Tree의 key
- `order`: 정렬 기준. null 불가
- `pos` 또는 `from, to`: 조회할 position 또는 position 범위. 0 이상

#### 반환값

`future.get()`은 position별 요소를 `Map<Integer, Element<Object>>`로 반환합니다.
해당 position의 요소가 없으면 빈 Map을 반환하고, 연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| 요소 Map       | `CollectionResponse.END`                  | 요소 조회 성공           |
| 빈 Map        | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 position의 요소 없음 |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님 |
| `null`       | `CollectionResponse.UNREADABLE`           | 읽기 불가 상태           |

### asyncBopFindPositionWithGet

B+Tree에서 특정 BKey 요소의 position을 조회하면서, 해당 위치 주변의 요소도 함께 조회합니다.

```java
CollectionFuture<Map<Integer, Element<Object>>> asyncBopFindPositionWithGet(
    String key, long bKey, BTreeOrder order, int count
)
CollectionFuture<Map<Integer, Element<Object>>> asyncBopFindPositionWithGet(
    String key, byte[] bKey, BTreeOrder order, int count
)
```

#### 매개변수 (Parameters)

- `key`: B+Tree의 key
- `bKey`: 기준 요소의 BKey
- `order`: 정렬 기준. null 불가
- `count`: 기준 요소의 앞/뒤로 조회할 요소 개수. 0 이상 100 이하

#### 반환값

`future.get()`은 position별 요소를 `Map<Integer, Element<Object>>`로 반환합니다.
기준 BKey의 요소가 없으면 빈 Map을 반환하고, 연산 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                 |
|--------------|-------------------------------------------|--------------------|
| 요소 Map       | `CollectionResponse.END`                  | 조회 성공              |
| 빈 Map        | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 BKey의 요소가 없음    |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음    |
| `null`       | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님 |
| `null`       | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형 불일치        |
| `null`       | `CollectionResponse.UNREADABLE`           | 읽기 불가 상태           |

## Deletion API

### asyncBopDelete

B+Tree에서 단일 BKey 삭제와 BKey range 삭제를 지원합니다.

```java
// 단일 bKey 삭제
CollectionFuture<Boolean> asyncBopDelete(
    String key,
    long bKey,
    ElementFlagFilter eFlagFilter,
    boolean dropIfEmpty
)

// bKey range 삭제
CollectionFuture<Boolean> asyncBopDelete(
    String key,
    long from,
    long to,
    ElementFlagFilter eFlagFilter,
    int count,
    boolean dropIfEmpty
)
```

`byte[]` BKey를 사용하는 오버로드도 동일하게 제공됩니다.

#### 매개변수 (Parameters)

- `key`: 삭제 대상 B+Tree의 key
- `bKey` 또는 `from, to`: 삭제 대상 BKey 또는 BKey 범위
- `eFlagFilter`: EFlag에 대한 필터 조건
- `count`: 삭제할 요소 개수. 0이면 조건을 만족하는 모든 요소 삭제
- `dropIfEmpty`: 요소 삭제 후 B+Tree가 비어 있으면 B+Tree도 삭제할지 여부

#### 반환값

`future.get()`은 요소 삭제 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                             |
|--------------|-------------------------------------------|--------------------------------|
| `true`       | `CollectionResponse.DELETED`              | 요소 삭제 성공                       |
| `true`       | `CollectionResponse.DELETED_DROPPED`      | 요소 삭제 후 빈 B+Tree 삭제            |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음                |
| `false`      | `CollectionResponse.NOT_FOUND_ELEMENT`    | 해당 BKey를 가진 요소가 없음             |
| `false`      | `CollectionResponse.TYPE_MISMATCH`        | 해당 key가 B+Tree가 아님             |
| `false`      | `CollectionResponse.BKEY_MISMATCH`        | BKey 유형이 기존 BKey 유형과 다름        |
| `false`      | `CollectionResponse.OUT_OF_RANGE`         | 삭제 범위가 유효하지 않거나 trimmed 영역에 해당 |

#### 예제

```java
String key = "Prefix:BTreeKey";
long bKey = 1L;
boolean dropIfEmpty = true;

CollectionFuture<Boolean> future = client.asyncBopDelete(
    key, bKey, ElementFlagFilter.DO_NOT_FILTER, dropIfEmpty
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
