# Hot Key Replication

## 개요

분산 캐시 환경에서 특정 키에 대한 요청이 급증하는 경우, 키가 저장된 특정 서버에만 부하가 집중될 수 있습니다.
이러한 Hot Key 현상은 특정 서버의 응답 지연이나 과부하를 유발하여 전체 서비스 성능에 영향을 줄 수 있습니다.

이러한 문제를 해결하기 위해 Hot Key Replication 기능을 제공합니다.

이 기능은 클라이언트 레벨에서 하나의 아이템을 여러 복제 key로 저장하고,
조회 시 복제본 중 하나를 임의로 선택하여 읽기 부하를 효과적으로 분산시킵니다.

## 사용하기 적합한 경우

- 특정 Key-Value 아이템에 읽기 요청이 집중되는 경우
- 데이터 변경이 드물고 복제본 간 일시적 불일치를 허용할 수 있는 경우
- 복제본 저장에 따른 추가 쓰기 비용보다 읽기 부하 분산 효과가 더 중요한 경우

## 동작 원리

Hot Key Replication은 Arcus의 표준 분산 방식인 Consistent Hashing 방식을 활용하여 복제 key를 여러 캐시 서버에 분산시킵니다.

### 저장

`replicaCount`는 실제 저장되는 복제 key의 총 개수를 의미합니다. 원본 key 자체는 저장하지 않고, `key#0`부터 `key#replicaCount-1`까지의 복제 key만 저장합니다.

1. 사용자가 요청한 `replicaCount`만큼 복제 key를 생성합니다.
    - 생성 규칙: 원본 key + `#` + 인덱스 (e.g. `hot:item#0`, `hot:item#1`, `hot:item#2`)
2. 생성된 복제 key들은 해시 결과에 따라 여러 캐시 서버에 분산 저장됩니다. 단, 클러스터 구성이나 해시 결과에 따라 일부 복제 key가 같은 서버에 저장될 수도 있습니다.

### 조회

사용자가 조회 요청을 하면 `0 ~ replicaCount - 1` 사이의 인덱스 중 하나를 무작위로 선택하여 key를 생성하고 조회합니다.

## 주의사항

- `replicaCount`는 **2 이상**이어야 함. 1 이하를 지정하면 `IllegalArgumentException`이 발생
- 저장 및 조회 시 `replicaCount`는 반드시 같은 값을 사용
    - 서로 다를 경우 존재하지 않는 복제 key를 조회하거나, 일부 데이터를 조회하지 못할 수 있음
- 복제본 간의 데이터 동기화는 `setReplicas()` 호출 시점에만 이루어짐
    - 갱신 중 아주 짧은 순간이나 일부 서버 저장 실패 시 복제본 간 데이터가 일치하지 않을 수 있음
- 복제본 값을 갱신하려면 동일한 key와 `replicaCount`로 `setReplicas()`를 다시 호출
- 별도의 삭제 API가 없으므로 복제본을 삭제하려면 `key#0`부터 `key#replicaCount-1`까지의 복제 key를 각각 삭제해야 함
- 현재는 Key-Value 아이템에 대해서만 지원

## 사용법

### 저장 (`setReplicas()`)

Hot Key를 여러 서버에 복제하여 비동기적으로 병렬 저장합니다.

`future.get()`은 실패한 복제 key와 해당 `OperationStatus`만 담은 Map을 반환합니다. 모든 복제 key 저장에 성공하면 빈 Map이 반환됩니다. 일부 복제 key 저장에만 실패할 수 있으므로, 호출자는 반환된 Map을 확인하여 후속 처리 방식을 직접 결정해야 합니다.

```java
String key = "product:123:best_seller";
int replicaCount = 3;
int expireTime = 60;
String value = "The Little Prince";

Future<Map<String, OperationStatus>> future = client.setReplicas(
    key,
    replicaCount,
    expireTime,
    value
);

try {
  Map<String, OperationStatus> failedReplicas = future.get(700L, TimeUnit.MILLISECONDS);

  if (!failedReplicas.isEmpty()) {
    for (Map.Entry<String, OperationStatus> entry : failedReplicas.entrySet()) {
      log.error(
          "Failed to store replica. key={}, status={}",
          entry.getKey(), entry.getValue());
    }
  }
} catch (Exception e) {
  // handle exception
}
```

### 비동기 조회 (`asyncGetFromReplica()`)

임의의 복제본 하나를 비동기로 조회합니다. 선택된 복제 key가 존재하지 않거나 조회에 실패해도 다른 복제 key를 추가로 조회하지 않습니다.

```java
String key = "product:123:best_seller";
int replicaCount = 3;

GetFuture<Object> future = client.asyncGetFromReplica(key, replicaCount);
try {
  Object result = future.get(700L, TimeUnit.MILLISECONDS);
  log.info("Result = {}", result);
} catch (Exception e) {
  // handle exception
}
```

### 동기 조회 (`getFromReplica()`)

복제된 데이터 중 하나를 동기 방식으로 조회합니다. 임의로 선택한 첫 번째 복제본 조회에 실패하거나 에러가 발생하면 다른 복제본으로 재시도합니다. 모든 복제본 조회에 실패하면 `null`을 반환합니다.

```java
String key = "product:123:best_seller";
int replicaCount = 3;

Object result = client.getFromReplica(key, replicaCount);

if (result != null) {
  log.info("Result = {}", result);
}
```