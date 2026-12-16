# ElementValueType

`ElementValueType`은 컬렉션에 저장할 요소의 타입을 지정하는 클래스입니다.

List, Set, Map, B+Tree 생성 API의 `valueType` 파라미터에 사용합니다.

```java
CollectionFuture<Boolean> asyncLopCreate(
    String key,
    ElementValueType valueType,
    CollectionAttributes attributes
)
```

컬렉션 생성 시 지정한 타입은 요소를 직렬화하고 역직렬화하는 데 사용됩니다.
컬렉션에 삽입하는 값은 생성 시 지정한 `ElementValueType`에 해당하는 Java 타입을 사용해야 합니다.

## 지원 타입

| `ElementValueType`           | Java 타입   | 설명                             |
|------------------------------|-----------|--------------------------------|
| `ElementValueType.STRING`    | `String`  | 문자열                            |
| `ElementValueType.LONG`      | `Long`    | 64비트 정수                        |
| `ElementValueType.INTEGER`   | `Integer` | 32비트 정수                        |
| `ElementValueType.BOOLEAN`   | `Boolean` | 논리값                            |
| `ElementValueType.DATE`      | `Date`    | 날짜 및 시간                        |
| `ElementValueType.BYTE`      | `Byte`    | 8비트 정수                         |
| `ElementValueType.FLOAT`     | `Float`   | 단정밀도 부동소수점                     |
| `ElementValueType.DOUBLE`    | `Double`  | 배정밀도 부동소수점                     |
| `ElementValueType.BYTEARRAY` | `byte[]`  | 바이트 배열                         |
| `ElementValueType.OTHERS`    | 그 외 객체    | Java 직렬화를 사용하는 사용자 정의 객체 등의 타입 |

## 사용 예제

### 문자열 요소를 저장하는 List 생성

```java
String key = "Sample:StringList";
CollectionAttributes attributes = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncLopCreate(
    key, ElementValueType.STRING, attributes
);
```

### 사용자 정의 객체를 저장하는 Map 생성

```java
String key = "Sample:ObjectMap";
CollectionAttributes attributes = new CollectionAttributes();

CollectionFuture<Boolean> future = client.asyncMopCreate(
    key, ElementValueType.OTHERS, attributes
);
```

> [!WARNING]  
> 생성 시 지정한 `ElementValueType`과 다른 Java 타입의 값을 저장하면,
> 연산이 실패하거나 조회 과정에서 역직렬화 오류가 발생할 수 있습니다.
