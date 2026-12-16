# Logger 설정

Arcus Java Client는 기본적으로 `DefaultLogger`를 사용하며, `INFO` 이상의 로그를 `System.err`로 출력합니다.

```bash
-Dnet.spy.log.LoggerImpl=net.spy.memcached.compat.log.SLF4JLogger
```

또는 `ArcusClient`가 초기화되기 전에 코드에서 직접 설정할 수 있습니다.

```java
public static void main(String[] args) {
  System.setProperty(
      "net.spy.log.LoggerImpl",
      "net.spy.memcached.compat.log.SLF4JLogger"
  );

  SpringApplication.run(Application.class, args);
}
```

> `net.spy.log.LoggerImpl`은 JVM System property입니다.
> `application.yml`에 지정해도 Arcus Logger 구현체가 변경되지 않습니다.

`SLF4JLogger`를 사용하면 Spring Boot의 일반적인 로그 설정으로 Arcus 로그 레벨을 제어할 수 있습니다.

```yaml
logging:
  level:
    net.spy.memcached: WARN
    net.spy.memcached.protocol.ascii.CollectionUpdateOperationImpl: DEBUG
```

Spring Boot 기본 로깅 구성(spring-boot-starter-logging)을 사용하는 경우 별도의 SLF4J 구현체 의존성을 추가할 필요는 없습니다. 단,
spring-boot-starter-logging을 제외했거나 별도 로깅 구성을 사용하는 경우에는 SLF4J 구현체가 클래스패스에 존재해야 합니다.

## 지원 Logger

| Logger          | 설명                                              |
|:----------------|:------------------------------------------------|
| `DefaultLogger` | 별도의 로깅 라이브러리 없이 `INFO` 이상의 로그를 `System.err`로 출력 |
| `SLF4JLogger`   | SLF4J에 연결된 Logback, Log4j2 등의 로깅 구현체를 통해 출력     |
| `Log4JLogger`   | Log4j2를 통해 출력                                   |
| `SunLogger`     | JDK의 `java.util.logging`을 통해 출력                 |

## 주의사항

SLF4J 구현체가 없거나 여러 개 존재하면 로그가 출력되지 않거나 binding 경고가 발생할 수 있습니다. `logback-classic`, `log4j-slf4j-impl`
등 SLF4J 구현체는 하나만 존재하도록 의존성을 관리해야 합니다.