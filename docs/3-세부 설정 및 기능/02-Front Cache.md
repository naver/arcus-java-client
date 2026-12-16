# Front Cache 기능

## 개요

Front Cache는 `ArcusClient` 객체 내부에 짧은 TTL의 로컬 캐시를 두어, 반복적인 Key-Value 조회 요청의 remote access를 줄이는 기능입니다.

`setMaxFrontCacheElements()`에 양수를 설정하면 활성화되며, 조회 요청 시 먼저 Front Cache를 확인하고 값이 없을 때 Arcus 서버를 조회합니다.

이 기능은 Arcus 서버와 동기화되지 않으므로, 값 변경이 드물고 짧은 시간 동안 이전 값을 읽어도 문제가 없는 read-mostly 데이터에만 사용하는 것을 권장합니다.

## 적용 범위

Front Cache는 Key-Value 조회 API에만 적용됩니다.

Front Cache에 값이 저장된 상태에서 같은 키에 대해 `set`을 수행하더라도, 기존 Front Cache 값은 만료되기 전까지 남아 있을 수 있습니다.

## 동작 방식

Front Cache가 활성화되면 기존 조회 API에 자동으로 적용됩니다. 사용자는 별도의 로컬 캐시 조회/저장 코드를 작성하지 않아도 됩니다.

![front-cache](../images/front-cache.svg)


```text
조회 요청
    -> Front Cache 조회
        -> hit: Front Cache 값 반환
        -> miss: Arcus 서버 조회
            -> 조회 결과를 Front Cache에 저장
            -> 값 반환
```

Front Cache는 내부적으로 `Ehcache3` 라이브러리를 사용하며, 최대 아이템 수와 TTL을 기준으로 로컬 캐시를 관리합니다.

최대 아이템 수를 초과하면 Ehcache 내부 정책에 따라 기존 아이템이 제거될 수 있으며, 제거 대상의 순서는 보장하지 않습니다.

## 설정 방법

Front Cache를 사용하려면 `ConnectionFactoryBuilder`에서 `setMaxFrontCacheElements(int)`를 설정한 뒤, `ArcusClient` 생성 시 해당 `ConnectionFactoryBuilder`를 인자로 전달해야 합니다.

### setMaxFrontCacheElements

Front Cache에 저장할 수 있는 최대 아이템 수를 설정합니다.

- 기본값: 0
- 기본값 0은 Front Cache 비활성화를 의미합니다.
- Front Cache를 활성화하려면 양수를 설정해야 합니다.

이 값을 초과하면 Ehcache eviction 정책에 따라 기존 아이템이 제거될 수 있습니다.

### setFrontCacheExpireTime

Front Cache 아이템의 만료 시간(expireTime)을 설정합니다.

- 기본값: 5
- 단위: seconds

Front Cache는 아이템별 만료시간을 따로 지정하지 않고, 모든 아이템에 동일한 만료시간을 적용합니다.

## 사용 예시

```java
ConnectionFactoryBuilder cfb = new ConnectionFactoryBuilder();

cfb.setMaxFrontCacheElements(10_000);
cfb.setFrontCacheExpireTime(300);

ArcusClient client = ArcusClient.createArcusClient(
    ARCUS_ADMIN, 
    SERVICE_CODE,
    cfb
);
```

## 주의사항

- Front Cache는 Arcus 서버와 동기화되지 않아 최신 값 보장이 필요한 데이터에는 적합하지 않습니다.
- `flush()` 또는 `flush(prefix)`를 호출해도 Front Cache에 저장된 아이템은 제거되지 않습니다.
- Front Cache는 로컬에 Java 객체를 저장하므로, mutable 객체를 캐싱하는 경우 애플리케이션 코드에서 객체를 변경하지 않도록 주의해야 합니다.
- Front Cache는 `ArcusClient` 인스턴스 단위로 활성화되므로 하나의 애플리케이션에서 Front Cache를 사용하는 영역과 사용하지 않는 영역이 나뉜다면, 용도별로 `ArcusClient`를 별도로 생성하는 것을 권장합니다.