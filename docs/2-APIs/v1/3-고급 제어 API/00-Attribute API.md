# Attribute API

아이템의 Attribute를 조회하거나 변경합니다.

## asyncGetAttr

아이템의 속성을 조회합니다.

```java
CollectionFuture<CollectionAttributes> asyncGetAttr(String key)
```

#### 매개변수 (Parameters)

- `key`: 조회 대상 item의 key

#### 반환값

`future.get()`은 조회된 속성을 `CollectionAttributes`로 반환합니다.
조회 실패 시 `null`을 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                     |
|--------------|-------------------------------------------|------------------------|
| not null     | `CollectionResponse.END`                  | 속성 조회 성공               |
| `null`       | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음        |
| `null`       | `CollectionResponse.ATTR_ERROR_NOT_FOUND` | 조회할 attribute가 존재하지 않음 |

조회된 `CollectionAttributes`에서 확인할 수 있는 속성은 아래와 같습니다.

> `getCount()`, `getMaxCount()`, `getReadable()`, `getOverflowAction()`은 Collection 아이템에서 의미가 있으며, KV 아이템에서는 `null`일 수 있습니다.

| 메서드                   | 설명                                 |
|-----------------------|------------------------------------|
| `getType()`           | 아이템 유형 (kv, list, set, map, btree) |
| `getFlags()`          | value 인코딩 정보                       |
| `getExpireTime()`     | 만료 시간                              |
| `getCount()`          | 현재 요소 개수                           |
| `getMaxCount()`       | 최대 요소 개수                           |
| `getReadable()`       | 읽기 가능 여부                           |
| `getOverflowAction()` | 최대 개수 초과 시 동작                      |

#### 예제

```java
String key = "Sample:List";
CollectionFuture<CollectionAttributes> future = client.asyncGetAttr(key);

try {
  CollectionAttributes attrs = future.get(700L, TimeUnit.MILLISECONDS);
  System.out.println(
      "type :" + attrs.getType() +
      "\n flags :" + attrs.getFlags() +
      "\n expireTime :" + attrs.getExpireTime() +
      "\n count :" + attrs.getCount() +
      "\n maxCount :" + attrs.getMaxCount() +
      "\n readable :" + attrs.getReadable() +
      "\n overflowAction :" + attrs.getOverflowAction()
  );
} catch (TimeoutException e) {
  future.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  future.cancel(true);
}
```

## asyncSetAttr

아이템의 속성을 변경합니다.

```java
CollectionFuture<Boolean> asyncSetAttr(String key, Attributes attr)
```

#### 매개변수 (Parameters)

- `key`: 변경 대상 item의 key
- `attr`: 변경할 속성 값을 담은 객체 (`Attributes` 또는 `CollectionAttributes`)

#### 반환값

`future.get()`은 속성 변경 성공 여부를 `Boolean`으로 반환합니다.

#### 응답 (Response)

| future.get() | future.getOperationStatus().getResponse() | 설명                     |
|--------------|-------------------------------------------|------------------------|
| `true`       | `CollectionResponse.OK`                   | 변경 성공                  |
| `false`      | `CollectionResponse.NOT_FOUND`            | 해당 key가 존재하지 않음        |
| `false`      | `CollectionResponse.ATTR_ERROR_NOT_FOUND` | 변경할 attribute가 존재하지 않음 |
| `false`      | `CollectionResponse.ATTR_ERROR_BAD_VALUE` | attribute 값이 유효하지 않음   |

#### 예제

**KV 아이템의 expireTime 변경**

```java
String key = "Sample:KV";
Attributes attrs = new Attributes();
attrs.setExpireTime(60);

CollectionFuture<Boolean> future = client.asyncSetAttr(key, attrs);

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

**Collection 아이템의 readable 변경**

```java
String key = "Sample:List";

// readable = false로 List 생성
CollectionAttributes createAttrs = new CollectionAttributes();
createAttrs.setReadable(false);

CollectionFuture<Boolean> createFuture = client.asyncLopCreate(
    key,
    ElementValueType.STRING,
    createAttrs
);

try {
  createFuture.get(700L, TimeUnit.MILLISECONDS);
} catch (TimeoutException e) {
  createFuture.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  createFuture.cancel(true);
}

// 요소 삽입
// ...

// readable = true로 변경
CollectionAttributes updateAttrs = new CollectionAttributes();
updateAttrs.setReadable(true);

CollectionFuture<Boolean> setAttrFuture = client.asyncSetAttr(key, updateAttrs);

try {
  setAttrFuture.get(700L, TimeUnit.MILLISECONDS);
} catch (TimeoutException e) {
  setAttrFuture.cancel(true);
} catch (InterruptedException | ExecutionException e) {
  setAttrFuture.cancel(true);
}
```
