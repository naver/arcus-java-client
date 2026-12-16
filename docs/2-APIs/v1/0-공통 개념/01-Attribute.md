# Item Attributes

Item Attributes는 각 아이템의 메타데이터입니다.

- KV 아이템과 컬렉션 아이템 모두 공통 속성을 가짐 (`Attributes`)
- 컬렉션 아이템은 추가로 컬렉션 전용 속성을 가짐 (`CollectionAttributes`)

## Attributes

KV 아이템을 포함한 모든 아이템의 공통 속성을 담는 객체입니다.

### 설정 메서드

| 메서드                                 | 설명       |
|-------------------------------------|----------|
| `setExpireTime(Integer expireTime)` | 만료 시간 설정 |

### 조회 메서드

| 메서드               | 설명                   |
|-------------------|----------------------|
| `getExpireTime()` | 만료 시간 조회             |
| `getFlags()`      | 저장된 value의 인코딩 정보 조회 |
| `getType()`       | 아이템 유형 조회            |

## CollectionAttributes

`Attributes`를 상속하며, 컬렉션 아이템 생성 및 속성 변경에 사용하는 객체입니다.

### 설정 메서드

| 메서드                                                  | 설명                                                      |
|------------------------------------------------------|---------------------------------------------------------|
| `setMaxCount(long maxCount)`                         | 최대 요소 개수 설정 <br/>(기본값: 4,000)                           |
| `setOverflowAction(CollectionOverflowAction action)` | 최대 개수 초과 시 동작 설정<br/>(기본값: CollectionOverflowAction 참고) |
| `setReadable(Boolean readable)`                      | 읽기 가능 여부 설정 <br/>(기본값: true)                            |

기본 동작은 CollectionOverflowAction 참고

### 조회 메서드

| 메서드                   | 설명               |
|-----------------------|------------------|
| `getCount()`          | 현재 요소 개수 조회      |
| `getMaxCount()`       | 최대 요소 개수 조회      |
| `getOverflowAction()` | 최대 개수 초과 시 동작 조회 |
| `getReadable()`       | 읽기 가능 여부 조회      |

### B+Tree 전용 메서드

| 메서드                                           | 설명                                    |
|-----------------------------------------------|---------------------------------------|
| `setMaxBkeyRange(Long maxBkeyRange)`          | `Long` BKey의 범위 설정                    |
| `setMaxBkeyRangeByBytes(byte[] maxBkeyRange)` | `byte[]` BKey의 범위 설정                  |
| `getMaxBkeyRange()`                           | `Long` BKey의 최대 허용 범위 조회              |
| `getMaxBkeyRangeByBytes()`                    | `byte[]` BKey의 최대 허용 범위 조회            |
| `getMinBkey()` / `getMinBkeyByBytes()`        | 현재 최소 BKey 조회 (`Long` / `byte[]`)     |
| `getMaxBkey()` / `getMaxBkeyByBytes()`        | 현재 최대 BKey 조회 (`Long` / `byte[]`)     |
| `getTrimmed()`                                | `maxcount` 초과에 따른 overflow trim 여부 조회 |

### CollectionOverflowAction

컬렉션의 최대 요소 개수를 초과했을 때 수행할 동작을 아래의 값으로 지정합니다.

| 값                                               | 적용 가능 컬렉션              | 설명                                |
|-------------------------------------------------|------------------------|-----------------------------------|
| `CollectionOverflowAction.error`                | List, Set, Map, B+Tree | 오류 반환                             |
| `CollectionOverflowAction.head_trim`            | List                   | 앞에서부터 요소 삭제                       |
| `CollectionOverflowAction.tail_trim`            | List                   | 뒤에서부터 요소 삭제                       |
| `CollectionOverflowAction.smallest_trim`        | B+Tree                 | 가장 작은 BKey 요소 삭제                  |
| `CollectionOverflowAction.largest_trim`         | B+Tree                 | 가장 큰 BKey 요소 삭제                   |
| `CollectionOverflowAction.smallest_silent_trim` | B+Tree                 | 가장 작은 BKey 요소 삭제, `TRIMMED` 응답 없음 |
| `CollectionOverflowAction.largest_silent_trim`  | B+Tree                 | 가장 큰 BKey 요소 삭제, `TRIMMED` 응답 없음  |

`overflowAction`을 지정하지 않고 컬렉션을 생성하면 서버에서 다음 기본값을 적용합니다.

| 컬렉션    | 기본값                                      |
|--------|------------------------------------------|
| List   | `CollectionOverflowAction.tail_trim`     |
| Set    | `CollectionOverflowAction.error`         |
| Map    | `CollectionOverflowAction.error`         |
| B+Tree | `CollectionOverflowAction.smallest_trim` |
