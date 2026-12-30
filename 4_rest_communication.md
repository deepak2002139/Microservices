# Chapter 4 – Service-to-Service REST Communication: the Payment Service

[← Chapter 3](03-testing.md) | [Back to README](../README.md) | [Next: Chapter 5 – Kafka →](05-kafka.md)

In this chapter you build **payment-service** (port 8080). It accepts a payment from a client and
calls **account-service** (port 8081, Chapters 2–3) over HTTP to debit the payer's account.

You will learn the three ways Spring Boot code calls another REST service, and how to survive the
failures that **always** happen in networks:

| Topic | What you learn |
|-------|---------------|
| `RestClient` | The modern **synchronous** HTTP client (Spring Framework 6.1+) |
| `WebClient` | The **reactive** HTTP client, used here in blocking mode |
| OpenFeign | A **declarative** client: you write an interface, Spring Cloud writes the implementation |
| `@Configuration`, `@Bean` | Creating and configuring client objects yourself |
| `@Value`, `@ConfigurationProperties` | Reading settings from `application.yml` |
| Timeouts | Never wait forever for another service |
| `@Retryable` | Retry temporary failures automatically |
| `@CircuitBreaker` | Stop calling a service that keeps failing |
| Idempotency + correlation IDs | Safe retries and traceable logs across services |

---

## 4.1 Theory: synchronous communication and its failures

### How one service calls another

```text
Client ──POST /api/payments──▶ payment-service ──POST /api/accounts/{n}/debits──▶ account-service
                                     ▲                                                   │
                                     └──────────────── 201 DebitResponse ────────────────┘
```

payment-service waits (blocks) until account-service answers. This is **synchronous** communication:
simple to understand, but the caller depends on the callee being available **right now**.

### What can go wrong, and the defence for each

| Failure | Example | Defence in this chapter |
|---------|---------|------------------------|
| Service is down | account-service crashed | Connection error → retry → `FAILED` payment with 503 |
| Service is slow | Database lock on account-service | **Timeouts** (connect 2 s, read 3 s) |
| Temporary error | One 503 during a deployment | **Retry** with exponential backoff (500 ms, 1 s) |
| Long outage | account-service down for 10 minutes | **Circuit breaker**: stop calling for 30 s, fail fast |
| Business rejection | Insufficient funds (422) | **Do not retry**; mark the payment `REJECTED` |
| Response lost | Debit succeeded, but the network dropped the response | **Idempotency**: retry with the same `paymentId`; account-service replays the result |

### Why retries are dangerous without idempotency

If payment-service retries a debit whose first attempt actually succeeded (only the response was
lost), a naive server would debit the customer twice. Our account-service is idempotent by
`paymentId` (Chapter 2), so a retry returns `replayed: true` and moves no money. **Never retry a
non-idempotent write.**

### Why payment-service does not hold a database transaction during the HTTP call

If `createPayment` were `@Transactional`, a database connection would stay borrowed for the whole
HTTP call, including retries and backoff (several seconds). Under load the connection pool (10
connections by default) runs out and the whole service stops. So payment-service:

1. saves the payment as `PENDING` (short transaction),
2. calls account-service (no transaction open),
3. saves the final status (short transaction).

If the service crashes between steps 2 and 3, the payment stays `PENDING`. A production system adds
a background job that re-sends `PENDING` payments; because the debit is idempotent, that is safe.

### Final project layout

```text
payment-service/
├── pom.xml
└── src/
    ├── main/
    │   ├── java/com/bank/payment/
    │   │   ├── PaymentServiceApplication.java
    │   │   ├── config/
    │   │   │   ├── AccountServiceProperties.java
    │   │   │   ├── HttpClientConfig.java
    │   │   │   └── FeignConfig.java
    │   │   ├── domain/
    │   │   │   ├── PaymentStatus.java
    │   │   │   └── Payment.java
    │   │   ├── repository/PaymentRepository.java
    │   │   ├── dto/
    │   │   │   ├── CreatePaymentRequest.java
    │   │   │   └── PaymentResponse.java
    │   │   ├── exception/
    │   │   │   ├── InvalidPaymentException.java
    │   │   │   ├── PaymentNotFoundException.java
    │   │   │   ├── PaymentRejectedException.java
    │   │   │   ├── AccountServiceUnavailableException.java
    │   │   │   ├── ApiError.java
    │   │   │   └── GlobalExceptionHandler.java
    │   │   ├── client/
    │   │   │   ├── DebitRequest.java
    │   │   │   ├── DebitResponse.java
    │   │   │   ├── RemoteAccountError.java
    │   │   │   ├── AccountErrorTranslator.java
    │   │   │   ├── AccountClient.java
    │   │   │   ├── RestClientAccountClient.java
    │   │   │   ├── WebClientAccountClient.java
    │   │   │   ├── AccountFeignApi.java
    │   │   │   ├── FeignAccountClient.java
    │   │   │   └── AccountGateway.java
    │   │   ├── service/PaymentService.java
    │   │   └── web/
    │   │       ├── CorrelationIdProvider.java
    │   │       └── PaymentController.java
    │   └── resources/application.yml
    └── test/java/com/bank/payment/ ...      (section 4.8)
```

---

## 4.2 Example 4.1 – Project setup: pom, main class, configuration

### STEP 1: The problem

payment-service needs web, JPA, validation, three HTTP client technologies, retry and circuit
breaker libraries, and typed configuration for the account-service URL and timeouts.

### STEP 2: The approach

- Maven `pom.xml` with the Spring Boot parent and the Spring Cloud BOM (for OpenFeign).
- Main class with `@EnableRetry` and `@ConfigurationPropertiesScan`.
- Typed settings in an `@ConfigurationProperties` record.
- One `@Configuration` class that builds the `RestClient` and `WebClient` beans with timeouts.
- A separate `@Configuration` class that enables Feign.

### STEP 3: File paths

```text
payment-service/pom.xml
payment-service/src/main/resources/application.yml
payment-service/src/main/java/com/bank/payment/PaymentServiceApplication.java
payment-service/src/main/java/com/bank/payment/config/AccountServiceProperties.java
payment-service/src/main/java/com/bank/payment/config/HttpClientConfig.java
payment-service/src/main/java/com/bank/payment/config/FeignConfig.java
```

### STEP 4: Complete code

**File:** `payment-service/pom.xml`

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.5.10</version>
        <relativePath/>
    </parent>

    <groupId>com.bank</groupId>
    <artifactId>payment-service</artifactId>
    <version>1.0.0</version>
    <name>payment-service</name>
    <description>Accepts payments and debits accounts through account-service</description>

    <properties>
        <java.version>21</java.version>
        <spring-cloud.version>2025.0.0</spring-cloud.version>
        <resilience4j.version>2.3.0</resilience4j.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>io.github.resilience4j</groupId>
                <artifactId>resilience4j-bom</artifactId>
                <version>${resilience4j.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <dependency>
                <groupId>org.springframework.cloud</groupId>
                <artifactId>spring-cloud-dependencies</artifactId>
                <version>${spring-cloud.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-webflux</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-jpa</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-starter-openfeign</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.retry</groupId>
            <artifactId>spring-retry</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-aop</artifactId>
        </dependency>
        <dependency>
            <groupId>io.github.resilience4j</groupId>
            <artifactId>resilience4j-spring-boot3</artifactId>
        </dependency>
        <dependency>
            <groupId>com.h2database</groupId>
            <artifactId>h2</artifactId>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**File:** `payment-service/src/main/resources/application.yml`

```yaml
server:
  port: 8080

spring:
  application:
    name: payment-service
  datasource:
    url: jdbc:h2:mem:paymentdb;DB_CLOSE_DELAY=-1
    username: sa
    password: ""
  jpa:
    hibernate:
      ddl-auto: update
    open-in-view: false
  cloud:
    openfeign:
      client:
        config:
          account-service:
            connect-timeout: 2000
            read-timeout: 3000
            logger-level: basic

payment:
  max-amount: 100000.00
  account-client:
    type: rest-client
  account-service:
    base-url: http://localhost:8081
    connect-timeout: 2s
    read-timeout: 3s
  retry:
    max-attempts: 3
    initial-delay-ms: 500

resilience4j:
  circuitbreaker:
    instances:
      accountService:
        sliding-window-type: COUNT_BASED
        sliding-window-size: 10
        minimum-number-of-calls: 5
        failure-rate-threshold: 50
        wait-duration-in-open-state: 30s
        permitted-number-of-calls-in-half-open-state: 2
        automatic-transition-from-open-to-half-open-enabled: true
        ignore-exceptions:
          - com.bank.payment.exception.PaymentRejectedException

management:
  endpoints:
    web:
      exposure:
        include: health,info,circuitbreakers

logging:
  level:
    com.bank: DEBUG
```

**File:** `payment-service/src/main/java/com/bank/payment/PaymentServiceApplication.java`

```java
package com.bank.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.retry.annotation.EnableRetry;

@SpringBootApplication
@EnableRetry
@ConfigurationPropertiesScan
public class PaymentServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentServiceApplication.class, args);
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/config/AccountServiceProperties.java`

```java
package com.bank.payment.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties(prefix = "payment.account-service")
public record AccountServiceProperties(
        @NotBlank String baseUrl,
        @NotNull Duration connectTimeout,
        @NotNull Duration readTimeout
) {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/config/HttpClientConfig.java`

```java
package com.bank.payment.config;

import io.netty.channel.ChannelOption;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.http.client.reactive.ReactorClientHttpConnector;
import org.springframework.web.client.RestClient;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.netty.http.client.HttpClient;

@Configuration
public class HttpClientConfig {

    @Bean
    public RestClient accountRestClient(RestClient.Builder builder, AccountServiceProperties properties) {
        SimpleClientHttpRequestFactory requestFactory = new SimpleClientHttpRequestFactory();
        requestFactory.setConnectTimeout(properties.connectTimeout());
        requestFactory.setReadTimeout(properties.readTimeout());
        return builder
                .baseUrl(properties.baseUrl())
                .requestFactory(requestFactory)
                .build();
    }

    @Bean
    public WebClient accountWebClient(WebClient.Builder builder, AccountServiceProperties properties) {
        HttpClient httpClient = HttpClient.create()
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) properties.connectTimeout().toMillis())
                .responseTimeout(properties.readTimeout());
        return builder
                .baseUrl(properties.baseUrl())
                .clientConnector(new ReactorClientHttpConnector(httpClient))
                .build();
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/config/FeignConfig.java`

```java
package com.bank.payment.config;

import com.bank.payment.client.AccountFeignApi;
import org.springframework.cloud.openfeign.EnableFeignClients;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableFeignClients(basePackageClasses = AccountFeignApi.class)
public class FeignConfig {
}
```

### STEP 5: Line-by-line explanation

#### `pom.xml` (only what is new compared with account-service)

- `<spring-cloud.version>2025.0.0</spring-cloud.version>` – The Spring Cloud *release train* that
  matches Spring Boot 3.5. Spring Cloud checks the Boot version at startup and fails with a clear
  message if they do not match.
- `<dependencyManagement> ... spring-cloud-dependencies ... <type>pom</type><scope>import</scope>` – A
  **BOM** (Bill of Materials). It does not add libraries; it only supplies tested **versions** for
  all Spring Cloud modules, so `spring-cloud-starter-openfeign` needs no `<version>`.
- `resilience4j-bom` (declared **first**) – The Spring Cloud BOM also manages Resilience4j modules,
  at an older version (2.2.0). If you only set the version on `resilience4j-spring-boot3`, Maven mixes
  2.3.0 with 2.2.0 modules and startup fails with
  `NoClassDefFoundError: io/github/resilience4j/spring6/fallback/RxJava3FallbackDecorator`. When two
  imported BOMs manage the same artifact, **the first one wins**, so importing `resilience4j-bom`
  before Spring Cloud keeps every Resilience4j module on 2.3.0. Check with
  `mvn dependency:tree -Dincludes=io.github.resilience4j`.
- `spring-boot-starter-webflux` – Brings `WebClient` and Reactor Netty. Because `starter-web` is also
  present, Spring Boot still runs a normal **servlet** (Tomcat) application; WebFlux is used only for
  its client.
- `spring-cloud-starter-openfeign` – Declarative HTTP clients (`@FeignClient`).
- `spring-retry` – `@Retryable` and `@Backoff`. Its version is managed by the Boot parent.
- `spring-boot-starter-aop` – AspectJ support. **Both** Spring Retry and Resilience4j annotations
  work through AOP proxies; without this starter they are silently ignored.
- `resilience4j-spring-boot3` – Circuit breaker integration for Boot 3. Its version comes from
  `resilience4j-bom`.

#### `application.yml`

| Property | Meaning |
|----------|---------|
| `server.port: 8080` | payment-service port |
| `spring.datasource.url: jdbc:h2:mem:paymentdb...` | Its **own** database. Services never share databases |
| `spring.cloud.openfeign.client.config.account-service.connect-timeout: 2000` | Feign connect timeout in milliseconds for the client named `account-service` |
| `...read-timeout: 3000` | Feign: maximum wait for the response after connecting |
| `...logger-level: basic` | Feign logs method, URL, status and time. Feign logs at DEBUG level, which `logging.level.com.bank: DEBUG` enables for our Feign interface |
| `payment.max-amount: 100000.00` | Our own property: largest allowed single payment. Read with `@Value` |
| `payment.account-client.type: rest-client` | Our own switch: which client implementation to use (`rest-client`, `web-client` or `feign`) |
| `payment.account-service.base-url` | Where account-service runs. Bound to `AccountServiceProperties.baseUrl` (kebab-case `base-url` maps to camelCase `baseUrl`) |
| `payment.account-service.connect-timeout: 2s` | Max time to open a TCP connection. Spring converts `2s` to `Duration.ofSeconds(2)` |
| `payment.account-service.read-timeout: 3s` | Max time to wait for the response |
| `payment.retry.max-attempts: 3` | Total attempts (1 call + 2 retries) |
| `payment.retry.initial-delay-ms: 500` | First wait between attempts; the multiplier doubles it (500 ms, then 1000 ms) |
| `resilience4j.circuitbreaker.instances.accountService.*` | Circuit breaker named `accountService` (the name used in `@CircuitBreaker(name = ...)`) |
| `sliding-window-type: COUNT_BASED` / `sliding-window-size: 10` | Judge health over the last 10 calls |
| `minimum-number-of-calls: 5` | Do not calculate a failure rate before 5 calls |
| `failure-rate-threshold: 50` | Open the circuit when 50 % or more of the calls failed |
| `wait-duration-in-open-state: 30s` | Stay open (reject calls immediately) for 30 s |
| `permitted-number-of-calls-in-half-open-state: 2` | After 30 s, let 2 test calls through |
| `automatic-transition-from-open-to-half-open-enabled: true` | Move to half-open after 30 s even if no call arrives |
| `ignore-exceptions: PaymentRejectedException` | Business rejections (insufficient funds) are neither success nor failure: they must **never** open the circuit |
| `management.endpoints.web.exposure.include: ...circuitbreakers` | Exposes `/actuator/circuitbreakers` so you can watch the state |

#### `PaymentServiceApplication`

- `@EnableRetry` – Registers the infrastructure that wraps beans with `@Retryable` methods in a retry
  proxy. Without it, `@Retryable` does nothing.
- `@ConfigurationPropertiesScan` – Finds `@ConfigurationProperties` classes (such as
  `AccountServiceProperties`) in this package and below, and registers them as beans.
- Why is `@EnableFeignClients` **not** here? Slice tests such as `@WebMvcTest` use the main class as
  their configuration. If `@EnableFeignClients` were on the main class, every web slice test would
  try to create Feign clients without Feign's auto-configuration and fail. Spring Boot's
  documentation recommends putting such feature switches in their own `@Configuration` class
  (`FeignConfig`), which slice tests do not load.

#### `AccountServiceProperties`

- `@ConfigurationProperties(prefix = "payment.account-service")` – Binds every property under that
  prefix to the record components. Records use *constructor binding*: Spring calls the canonical
  constructor with the converted values.
- `@Validated` – Validates the bound values at startup. A missing `base-url` stops the application
  with a clear message instead of failing later at the first payment.
- `@NotBlank String baseUrl`, `@NotNull Duration connectTimeout`, `@NotNull Duration readTimeout` –
  `Duration` accepts `2s`, `500ms`, `1m` or ISO-8601 `PT2S`.

#### `HttpClientConfig`

- `@Configuration` – A class that declares beans with `@Bean` methods. Spring proxies it (CGLIB) so
  that calling one `@Bean` method from another returns the same singleton.
- `@Bean public RestClient accountRestClient(RestClient.Builder builder, AccountServiceProperties properties)`
  – The return value becomes a bean named `accountRestClient`. **Method parameters are injected**
  like constructor parameters:
  - `RestClient.Builder builder` – auto-configured by Spring Boot, already set up with Boot's Jackson
    `ObjectMapper` and observability. It is a *prototype* bean, so each injection point gets a fresh
    builder and changing it here does not affect other code.
  - `AccountServiceProperties properties` – our typed settings.
- `new SimpleClientHttpRequestFactory()` – A request factory based on the JDK's `HttpURLConnection`.
  The request factory is the part that does the real network I/O.
- `setConnectTimeout(properties.connectTimeout())` / `setReadTimeout(...)` – **The default is
  infinite.** Without timeouts, a hanging account-service would block Tomcat threads forever.
- `builder.baseUrl(...)` – Every relative URI (`/api/accounts/...`) is resolved against it.
- `builder.requestFactory(requestFactory).build()` – Creates an immutable, thread-safe `RestClient`.
- `@Bean public WebClient accountWebClient(WebClient.Builder builder, ...)` – Same idea for WebClient.
  - `HttpClient.create()` – Reactor Netty's non-blocking HTTP client.
  - `.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) ...toMillis())` – A Netty channel option.
    It needs an `int` of milliseconds, hence the cast.
  - `.responseTimeout(properties.readTimeout())` – Maximum wait for the response after the request
    was sent.
  - `new ReactorClientHttpConnector(httpClient)` – Connects WebClient to our configured Netty client.

#### `FeignConfig`

- `@EnableFeignClients(basePackageClasses = AccountFeignApi.class)` – Scans the package of
  `AccountFeignApi` (`com.bank.payment.client`) for `@FeignClient` interfaces and registers a proxy
  bean for each. `basePackageClasses` is type-safe: renaming the package cannot break it silently.

### STEP 6: Annotations used

`@EnableRetry`, `@ConfigurationPropertiesScan`, `@ConfigurationProperties`, `@Validated`,
`@NotBlank`, `@NotNull`, `@Configuration`, `@Bean`, `@EnableFeignClients`.
See [Chapter 10](10-annotation-reference.md#configuration).

### STEP 7: Spring internals

1. `@ConfigurationPropertiesScan` registers `AccountServiceProperties`. The `Binder` reads
   `payment.account-service.*` from the `Environment` (YAML, environment variables such as
   `PAYMENT_ACCOUNTSERVICE_BASEURL`, command-line arguments), converts `"2s"` to `Duration`, calls the
   record constructor and validates it.
2. `HttpClientConfig` is parsed; each `@Bean` method becomes a bean definition. When `accountRestClient`
   is created, Spring resolves its parameters by type.
3. `@EnableRetry` registers `RetryConfiguration`, an *advisor* that matches `@Retryable` methods.
   When `RestClientAccountClient` is created, a post-processor wraps it in a proxy.
4. The Resilience4j auto-configuration creates a `CircuitBreakerRegistry` from the YAML and an aspect
   that matches `@CircuitBreaker`.
5. `@EnableFeignClients` registers a `FeignClientFactoryBean` per `@FeignClient` interface.

### STEP 8: Communication

`AccountServiceProperties` → `HttpClientConfig` → `RestClient` / `WebClient` beans → client
implementations (section 4.5).

### STEP 9: Execution flow

```text
startup → bind + validate AccountServiceProperties
        → create RestClient (base URL + timeouts), WebClient (base URL + timeouts)
        → create Feign proxy for AccountFeignApi
        → create the AccountClient selected by payment.account-client.type, wrapped in a retry proxy
        → create AccountGateway, wrapped in a circuit breaker proxy
```

### STEP 10: Sample output

If you delete `base-url` from the YAML, startup fails:

```text
Binding to target com.bank.payment.config.AccountServiceProperties failed:
    Property: payment.account-service.baseUrl
    Value: "null"
    Reason: must not be blank
```

### STEP 11: Testing

`PaymentServiceApplication` starts in every `@SpringBootTest` in section 4.8, which proves the
configuration binds and all beans can be created.

### STEP 12: Common mistakes and interview questions

- No timeouts on HTTP clients → threads hang forever when the other service hangs.
- Missing `spring-boot-starter-aop` → `@Retryable` and `@CircuitBreaker` silently do nothing.
- Spring Cloud version that does not match Spring Boot → startup fails the compatibility check.
- *`@Value` vs. `@ConfigurationProperties`?* → `@Value` injects one value. `@ConfigurationProperties`
  binds a whole group into a typed, validated object. Prefer it for more than one or two related
  values.
- *Why must `@Configuration` classes be proxied?* → So that inter-`@Bean` method calls return the
  container's singleton rather than creating a new object each time.

---

## 4.3 Example 4.2 – Domain, repository, DTOs and exceptions

### STEP 1: The problem

We must store each payment with its status, and return clear errors.

### STEP 2: The approach

The same layering as account-service: an entity with state transitions, a Spring Data repository,
record DTOs and a `@RestControllerAdvice`.

### STEP 3: File paths

```text
payment-service/src/main/java/com/bank/payment/domain/PaymentStatus.java
payment-service/src/main/java/com/bank/payment/domain/Payment.java
payment-service/src/main/java/com/bank/payment/repository/PaymentRepository.java
payment-service/src/main/java/com/bank/payment/dto/CreatePaymentRequest.java
payment-service/src/main/java/com/bank/payment/dto/PaymentResponse.java
payment-service/src/main/java/com/bank/payment/exception/InvalidPaymentException.java
payment-service/src/main/java/com/bank/payment/exception/PaymentNotFoundException.java
payment-service/src/main/java/com/bank/payment/exception/PaymentRejectedException.java
payment-service/src/main/java/com/bank/payment/exception/AccountServiceUnavailableException.java
payment-service/src/main/java/com/bank/payment/exception/ApiError.java
payment-service/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java
```

### STEP 4: Complete code

**File:** `payment-service/src/main/java/com/bank/payment/domain/PaymentStatus.java`

```java
package com.bank.payment.domain;

public enum PaymentStatus {
    PENDING,
    COMPLETED,
    REJECTED,
    FAILED
}
```

**File:** `payment-service/src/main/java/com/bank/payment/domain/Payment.java`

```java
package com.bank.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;

@Entity
@Table(name = "payments")
public class Payment {

    @Id
    @Column(name = "payment_id", length = 36)
    private String paymentId;

    @Column(name = "debtor_account", nullable = false, length = 11)
    private String debtorAccount;

    @Column(name = "creditor_account", nullable = false, length = 11)
    private String creditorAccount;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10)
    private PaymentStatus status;

    @Column(name = "failure_reason", length = 50)
    private String failureReason;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Version
    private Long version;

    protected Payment() {
        // Required by JPA.
    }

    public Payment(String paymentId, String debtorAccount, String creditorAccount,
                   BigDecimal amount, String currency) {
        this.paymentId = paymentId;
        this.debtorAccount = debtorAccount;
        this.creditorAccount = creditorAccount;
        this.amount = amount.setScale(2, RoundingMode.UNNECESSARY);
        this.currency = currency;
        this.status = PaymentStatus.PENDING;
        this.createdAt = Instant.now();
        this.updatedAt = this.createdAt;
    }

    public void markCompleted() {
        transition(PaymentStatus.COMPLETED, null);
    }

    public void markRejected(String reason) {
        transition(PaymentStatus.REJECTED, reason);
    }

    public void markFailed(String reason) {
        transition(PaymentStatus.FAILED, reason);
    }

    private void transition(PaymentStatus newStatus, String reason) {
        if (status != PaymentStatus.PENDING) {
            throw new IllegalStateException("Payment " + paymentId + " is already " + status);
        }
        this.status = newStatus;
        this.failureReason = reason;
        this.updatedAt = Instant.now();
    }

    public String getPaymentId() {
        return paymentId;
    }

    public String getDebtorAccount() {
        return debtorAccount;
    }

    public String getCreditorAccount() {
        return creditorAccount;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public PaymentStatus getStatus() {
        return status;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public Long getVersion() {
        return version;
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/repository/PaymentRepository.java`

```java
package com.bank.payment.repository;

import com.bank.payment.domain.Payment;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface PaymentRepository extends JpaRepository<Payment, String> {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/dto/CreatePaymentRequest.java`

```java
package com.bank.payment.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record CreatePaymentRequest(

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String debtorAccount,

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String creditorAccount,

        @NotNull
        @Positive
        @Digits(integer = 17, fraction = 2)
        BigDecimal amount,

        @NotNull
        @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter ISO currency code")
        String currency
) {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/dto/PaymentResponse.java`

```java
package com.bank.payment.dto;

import com.bank.payment.domain.Payment;
import com.bank.payment.domain.PaymentStatus;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentResponse(
        String paymentId,
        String debtorAccount,
        String creditorAccount,
        BigDecimal amount,
        String currency,
        PaymentStatus status,
        String failureReason,
        Instant createdAt,
        Instant updatedAt
) {

    public static PaymentResponse from(Payment payment) {
        return new PaymentResponse(
                payment.getPaymentId(),
                payment.getDebtorAccount(),
                payment.getCreditorAccount(),
                payment.getAmount(),
                payment.getCurrency(),
                payment.getStatus(),
                payment.getFailureReason(),
                payment.getCreatedAt(),
                payment.getUpdatedAt());
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/exception/InvalidPaymentException.java`

```java
package com.bank.payment.exception;

public class InvalidPaymentException extends RuntimeException {

    private final String code;

    public InvalidPaymentException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/exception/PaymentNotFoundException.java`

```java
package com.bank.payment.exception;

public class PaymentNotFoundException extends RuntimeException {

    public PaymentNotFoundException(String paymentId) {
        super("Payment " + paymentId + " was not found");
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/exception/PaymentRejectedException.java`

```java
package com.bank.payment.exception;

public class PaymentRejectedException extends RuntimeException {

    private final String code;

    public PaymentRejectedException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/exception/AccountServiceUnavailableException.java`

```java
package com.bank.payment.exception;

public class AccountServiceUnavailableException extends RuntimeException {

    public AccountServiceUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/exception/ApiError.java`

```java
package com.bank.payment.exception;

import java.time.Instant;
import java.util.Map;

public record ApiError(
        Instant timestamp,
        int status,
        String error,
        String code,
        String message,
        String path,
        Map<String, String> fieldErrors
) {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`

```java
package com.bank.payment.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(InvalidPaymentException.class)
    public ResponseEntity<ApiError> handleInvalidPayment(InvalidPaymentException ex, HttpServletRequest request) {
        return build(HttpStatus.UNPROCESSABLE_ENTITY, ex.getCode(), ex.getMessage(), request, Map.of());
    }

    @ExceptionHandler(PaymentNotFoundException.class)
    public ResponseEntity<ApiError> handleNotFound(PaymentNotFoundException ex, HttpServletRequest request) {
        return build(HttpStatus.NOT_FOUND, "PAYMENT_NOT_FOUND", ex.getMessage(), request, Map.of());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> handleValidation(MethodArgumentNotValidException ex,
                                                     HttpServletRequest request) {
        Map<String, String> fieldErrors = ex.getBindingResult().getFieldErrors().stream()
                .collect(Collectors.toMap(
                        FieldError::getField,
                        fieldError -> Objects.requireNonNullElse(fieldError.getDefaultMessage(), "is invalid"),
                        (first, second) -> first + "; " + second,
                        LinkedHashMap::new));
        return build(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Request validation failed", request, fieldErrors);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiError> handleUnreadable(HttpMessageNotReadableException ex,
                                                     HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST, "MALFORMED_REQUEST",
                "The request body is missing or is not valid JSON", request, Map.of());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> handleUnexpected(Exception ex, HttpServletRequest request) {
        if (ex instanceof ErrorResponse errorResponse) {
            String detail = errorResponse.getBody().getDetail();
            return build(errorResponse.getStatusCode(), "REQUEST_REJECTED",
                    detail != null ? detail : "The request was rejected", request, Map.of());
        }
        log.error("Unexpected error on {} {}", request.getMethod(), request.getRequestURI(), ex);
        return build(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                "An unexpected error occurred", request, Map.of());
    }

    private ResponseEntity<ApiError> build(HttpStatusCode status, String code, String message,
                                           HttpServletRequest request, Map<String, String> fieldErrors) {
        HttpStatus resolved = HttpStatus.resolve(status.value());
        String error = resolved != null ? resolved.getReasonPhrase() : "Error";
        ApiError body = new ApiError(Instant.now(), status.value(), error, code, message,
                request.getRequestURI(), fieldErrors);
        return ResponseEntity.status(status).body(body);
    }
}
```

### STEP 5: Line-by-line explanation

#### `Payment`

- `@Id @Column(name = "payment_id", length = 36) private String paymentId;` – The key is **assigned
  by our code** (a UUID, 36 characters), not generated by the database. There is no
  `@GeneratedValue`. Because we know the ID *before* calling account-service, we can use it as the
  idempotency key for the debit.
- `@Version private Long version;` – Optimistic locking, and also how Spring Data decides whether the
  entity is new: with an assigned ID, `save()` cannot use `id == null`, so it checks whether
  `version == null`. `null` → `persist` (INSERT); otherwise → `merge` (UPDATE).
- `failureReason` (`length = 50`) – A short, stable code such as `INSUFFICIENT_FUNDS`.
- `this.updatedAt = this.createdAt;` – Both timestamps start equal.
- `markCompleted()`, `markRejected(String reason)`, `markFailed(String reason)` – The only allowed
  transitions, all from `PENDING`.
- `transition(...)` – Throws `IllegalStateException` if the payment is not `PENDING`, so a finished
  payment can never change again.

#### `PaymentRepository`

- `JpaRepository<Payment, String>` – The ID type is `String`. No extra methods are needed: `save` and
  `findById` are inherited.

#### DTOs

- `CreatePaymentRequest` – `debtorAccount` is the payer (debited); `creditorAccount` is the payee.
  The same rules as account-service validate them, so obviously invalid requests never cause a
  network call.
- `PaymentResponse.from(Payment)` – Maps the entity to the API response.

#### Exceptions

| Exception | Thrown by | HTTP result |
|-----------|-----------|------------|
| `InvalidPaymentException(code, message)` | `PaymentService` local checks | 422 + `code` |
| `PaymentNotFoundException` | `PaymentService.getPayment` | 404 `PAYMENT_NOT_FOUND` |
| `PaymentRejectedException(code, message)` | Account clients when account-service returns 4xx | Caught by `PaymentService` → payment `REJECTED` → 422 |
| `AccountServiceUnavailableException(message, cause)` | Account clients on 5xx, timeouts, connection errors; the circuit breaker fallback | Caught by `PaymentService` → payment `FAILED` → 503 |

- `AccountServiceUnavailableException(String message, Throwable cause)` – Keeps the original
  exception as the **cause**, so the full chain appears in logs.

#### `GlobalExceptionHandler`

The same design as in account-service (Chapter 2, Example 2.4), with handlers for this service's
exceptions. `PaymentRejectedException` and `AccountServiceUnavailableException` do not need handlers
here, because `PaymentService` catches them and records them on the payment.

### STEP 6: Annotations used

`@Entity`, `@Table`, `@Id`, `@Column`, `@Enumerated`, `@Version`, `@Repository`, `@NotNull`,
`@Pattern`, `@Positive`, `@Digits`, `@RestControllerAdvice`, `@ExceptionHandler` – all explained in
Chapter 2 and [Chapter 10](10-annotation-reference.md#entity).

### STEP 7: Spring internals

`SimpleJpaRepository.save` checks `entityInformation.isNew(entity)`. For an entity with a non-primitive
`@Version` attribute, "new" means `version == null`. The first `save` persists the entity (version
becomes 0). The second `save` merges it (`SELECT` + `UPDATE ... WHERE version = 0`), and returns a new
managed copy with version 1.

### STEP 8: Communication

`PaymentService` creates `Payment`, saves it via `PaymentRepository`, and returns `PaymentResponse`.
Exceptions travel to `GlobalExceptionHandler`.

### STEP 9: Execution flow

```text
new Payment(...)                 status PENDING, version null
→ repository.save()  (persist)   INSERT, version 0
→ markCompleted()                status COMPLETED (detached object)
→ repository.save()  (merge)     SELECT + UPDATE ... WHERE version=0 → version 1
```

### STEP 10: Sample data

```text
PAYMENTS
PAYMENT_ID                           | DEBTOR_ACCOUNT | CREDITOR_ACCOUNT | AMOUNT | CURRENCY | STATUS    | FAILURE_REASON
3f1e...-...                          | 12345678901    | 10987654321      | 250.00 | NOK      | COMPLETED | null
9a2b...-...                          | 12345678901    | 10987654321      | 9999.00| NOK      | REJECTED  | INSUFFICIENT_FUNDS
```

### STEP 11: Testing

Covered by `PaymentServiceTest` and `PaymentControllerTest` in section 4.8.

### STEP 12: Common mistakes and interview questions

- Assigned IDs **without** `@Version`: Spring Data treats every entity as "not new" and calls `merge`
  even for new rows (an extra `SELECT`). Add `@Version` or implement `Persistable`.
- *Why generate the payment ID in payment-service and not in account-service?* → The caller must know
  the idempotency key before the first attempt, so that every retry uses the same key.

---

## 4.4 Example 4.3 – `PaymentService`: business flow without a long transaction

### STEP 1: The problem

Create a payment: validate it, record it, debit the payer through account-service, and record the
outcome, including every failure type.

### STEP 2: The approach

- Read the maximum amount with `@Value`.
- No `@Transactional` on `createPayment` (see 4.1).
- Call account-service through `AccountGateway` (circuit breaker) → `AccountClient` (retry + HTTP).
- Turn exceptions into payment statuses.

### STEP 3: File path

```text
payment-service/src/main/java/com/bank/payment/service/PaymentService.java
```

### STEP 4: Complete code

**File:** `payment-service/src/main/java/com/bank/payment/service/PaymentService.java`

```java
package com.bank.payment.service;

import com.bank.payment.client.AccountGateway;
import com.bank.payment.client.DebitRequest;
import com.bank.payment.domain.Payment;
import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.exception.AccountServiceUnavailableException;
import com.bank.payment.exception.InvalidPaymentException;
import com.bank.payment.exception.PaymentNotFoundException;
import com.bank.payment.exception.PaymentRejectedException;
import com.bank.payment.repository.PaymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository paymentRepository;
    private final AccountGateway accountGateway;
    private final BigDecimal maxAmount;

    public PaymentService(PaymentRepository paymentRepository,
                          AccountGateway accountGateway,
                          @Value("${payment.max-amount}") BigDecimal maxAmount) {
        this.paymentRepository = paymentRepository;
        this.accountGateway = accountGateway;
        this.maxAmount = maxAmount;
    }

    public PaymentResponse createPayment(CreatePaymentRequest request, String correlationId) {
        validate(request);

        Payment payment = paymentRepository.save(new Payment(
                UUID.randomUUID().toString(),
                request.debtorAccount(),
                request.creditorAccount(),
                request.amount(),
                request.currency()));
        log.info("Payment {} created as PENDING correlationId={}", payment.getPaymentId(), correlationId);

        DebitRequest debitRequest =
                new DebitRequest(payment.getPaymentId(), payment.getAmount(), payment.getCurrency());
        try {
            accountGateway.debit(payment.getDebtorAccount(), debitRequest, correlationId);
            payment.markCompleted();
        } catch (PaymentRejectedException ex) {
            log.info("Payment {} rejected by account-service: {}", payment.getPaymentId(), ex.getCode());
            payment.markRejected(ex.getCode());
        } catch (AccountServiceUnavailableException ex) {
            log.warn("Payment {} failed: account-service unavailable", payment.getPaymentId());
            payment.markFailed("ACCOUNT_SERVICE_UNAVAILABLE");
        }

        Payment saved = paymentRepository.save(payment);
        log.info("Payment {} finished with status {}", saved.getPaymentId(), saved.getStatus());
        return PaymentResponse.from(saved);
    }

    public PaymentResponse getPayment(String paymentId) {
        return paymentRepository.findById(paymentId)
                .map(PaymentResponse::from)
                .orElseThrow(() -> new PaymentNotFoundException(paymentId));
    }

    private void validate(CreatePaymentRequest request) {
        if (request.amount().compareTo(maxAmount) > 0) {
            throw new InvalidPaymentException("AMOUNT_LIMIT_EXCEEDED",
                    "The amount exceeds the maximum of " + maxAmount);
        }
        if (request.debtorAccount().equals(request.creditorAccount())) {
            throw new InvalidPaymentException("SAME_ACCOUNT",
                    "The debtor and creditor accounts must be different");
        }
    }
}
```

### STEP 5: Line-by-line explanation

- `@Service` – A service-layer bean.
- Constructor parameter `@Value("${payment.max-amount}") BigDecimal maxAmount` – `@Value` injects a
  single property. `${...}` is a **property placeholder**: Spring looks up `payment.max-amount`
  (`100000.00`) and converts the text to `BigDecimal`. If the property is missing, startup fails with
  `Could not resolve placeholder 'payment.max-amount'`. You could write a default:
  `${payment.max-amount:50000}`.
- `createPayment(CreatePaymentRequest request, String correlationId)`:
  - `validate(request)` – Cheap local rules first. No database or network work happens for an invalid
    payment.
  - `UUID.randomUUID().toString()` – A random, practically unique 36-character ID.
  - `paymentRepository.save(new Payment(...))` – Persists `PENDING` in its own short transaction
    (Spring Data repository methods are transactional). The payment is now recorded even if
    everything after this fails.
  - `log.info(... correlationId)` – Every log line carries the correlation ID, so you can search the
    logs of **both** services for one value.
  - `new DebitRequest(payment.getPaymentId(), ...)` – The payment ID is sent as the debit's
    idempotency key.
  - `accountGateway.debit(...)` – The remote call (circuit breaker → retry → HTTP).
  - `catch (PaymentRejectedException ex)` → `markRejected(ex.getCode())` – A final business answer
    (for example `INSUFFICIENT_FUNDS`).
  - `catch (AccountServiceUnavailableException ex)` → `markFailed(...)` – We do not know whether the
    debit happened. The status `FAILED` means "unknown; safe to retry later with the same payment ID".
  - Any **other** exception (a bug) is not caught: the payment stays `PENDING` and the client gets
    500. This is deliberate: we never hide bugs as business results.
  - `Payment saved = paymentRepository.save(payment);` – Merges the final status in a second short
    transaction and returns the managed copy.
- `getPayment(String paymentId)` – `findById` returns `Optional<Payment>`; `map` converts it;
  `orElseThrow` gives 404 when it is missing.
- `validate(...)`:
  - `request.amount().compareTo(maxAmount) > 0` – Above the limit.
  - Debtor equals creditor – Paying yourself from and to the same account makes no sense.

### STEP 6: Annotations used

- `@Service`, `@Value` – [Chapter 10](10-annotation-reference.md#value).

### STEP 7: Spring internals

- `@Value` on a constructor parameter is resolved by `AutowiredAnnotationBeanPostProcessor` using the
  `Environment` and the `ConversionService` (String → `BigDecimal`).
- There is no transaction proxy around `PaymentService` (no `@Transactional`). Each repository call
  opens and commits its own transaction, so no database connection is held during the HTTP call.

### STEP 8: Communication

```text
PaymentController → PaymentService → PaymentRepository (H2)
                                   → AccountGateway (circuit breaker)
                                        → AccountClient (retry) → account-service over HTTP
```

### STEP 9: Execution flow

```text
validate → save PENDING (tx 1, commit)
→ gateway.debit
     ├─ 201/200 → markCompleted
     ├─ 4xx      → PaymentRejectedException → markRejected(code)
     └─ 5xx / timeout / circuit open → AccountServiceUnavailableException → markFailed
→ save final status (tx 2, commit) → PaymentResponse
```

### STEP 10: Sample input/output – see section 4.9.

### STEP 11: Testing – `PaymentServiceTest` in section 4.8.

### STEP 12: Common mistakes and interview questions

- Adding `@Transactional` to `createPayment` → a connection is held during retries; the pool
  starves under load.
- Generating a new payment ID per retry → the account could be debited twice.
- *What does `FAILED` mean for the customer?* → The outcome is unknown. Show "processing", and
  reconcile later by retrying with the same payment ID (safe because the debit is idempotent).
- *How do you give `@Value` a default?* → `${property:default}`.

---

## 4.5 Example 4.4 – Three account clients: RestClient, WebClient, OpenFeign

### STEP 1: The problem

payment-service must send `POST /api/accounts/{accountNumber}/debits` with the `X-Correlation-Id`
header and a JSON body, read the `DebitResponse`, translate errors, and retry temporary failures.

### STEP 2: The approach

- An `AccountClient` **interface** that the rest of the code depends on.
- Three implementations; exactly **one** is active, chosen by `payment.account-client.type` with
  `@ConditionalOnProperty`.
- Each implementation has `@Retryable` for `AccountServiceUnavailableException` only.
- `AccountErrorTranslator` turns a remote error body into our exceptions.
- payment-service has its **own copies** of `DebitRequest`/`DebitResponse`. Sharing a DTO library
  between services couples their release cycles; each service owns its view of the contract.

### STEP 3: File paths

```text
payment-service/src/main/java/com/bank/payment/client/DebitRequest.java
payment-service/src/main/java/com/bank/payment/client/DebitResponse.java
payment-service/src/main/java/com/bank/payment/client/RemoteAccountError.java
payment-service/src/main/java/com/bank/payment/client/AccountErrorTranslator.java
payment-service/src/main/java/com/bank/payment/client/AccountClient.java
payment-service/src/main/java/com/bank/payment/client/RestClientAccountClient.java
payment-service/src/main/java/com/bank/payment/client/WebClientAccountClient.java
payment-service/src/main/java/com/bank/payment/client/AccountFeignApi.java
payment-service/src/main/java/com/bank/payment/client/FeignAccountClient.java
```

### STEP 4: Complete code

**File:** `payment-service/src/main/java/com/bank/payment/client/DebitRequest.java`

```java
package com.bank.payment.client;

import java.math.BigDecimal;

public record DebitRequest(String paymentId, BigDecimal amount, String currency) {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/DebitResponse.java`

```java
package com.bank.payment.client;

import java.math.BigDecimal;
import java.time.Instant;

public record DebitResponse(
        String paymentId,
        String accountNumber,
        BigDecimal debitedAmount,
        BigDecimal currentBalance,
        Instant processedAt,
        boolean replayed
) {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/RemoteAccountError.java`

```java
package com.bank.payment.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public record RemoteAccountError(String code, String message) {
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/AccountErrorTranslator.java`

```java
package com.bank.payment.client;

import com.bank.payment.exception.AccountServiceUnavailableException;
import com.bank.payment.exception.PaymentRejectedException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

@Component
public class AccountErrorTranslator {

    private static final Logger log = LoggerFactory.getLogger(AccountErrorTranslator.class);
    private static final Pattern SAFE_CODE = Pattern.compile("^[A-Z_]{1,50}$");
    private static final RemoteAccountError UNKNOWN =
            new RemoteAccountError("ACCOUNT_REJECTED", "The account service rejected the debit");

    private final ObjectMapper objectMapper;

    public AccountErrorTranslator(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public RuntimeException translateClientError(int status, String body) {
        if (status == 409) {
            return new AccountServiceUnavailableException(
                    "Account service reported a concurrent update; the debit can be retried safely", null);
        }
        RemoteAccountError error = parse(body);
        return new PaymentRejectedException(error.code(), error.message());
    }

    private RemoteAccountError parse(String body) {
        if (body == null || body.isBlank()) {
            return UNKNOWN;
        }
        try {
            RemoteAccountError error = objectMapper.readValue(body, RemoteAccountError.class);
            if (error.code() != null && SAFE_CODE.matcher(error.code()).matches()) {
                return error;
            }
        } catch (JsonProcessingException ex) {
            log.debug("Account service error body is not valid JSON");
        }
        return UNKNOWN;
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/AccountClient.java`

```java
package com.bank.payment.client;

public interface AccountClient {

    DebitResponse debit(String accountNumber, DebitRequest request, String correlationId);
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/RestClientAccountClient.java`

```java
package com.bank.payment.client;

import com.bank.payment.exception.AccountServiceUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

@Component
@ConditionalOnProperty(name = "payment.account-client.type", havingValue = "rest-client", matchIfMissing = true)
public class RestClientAccountClient implements AccountClient {

    private static final Logger log = LoggerFactory.getLogger(RestClientAccountClient.class);

    private final RestClient accountRestClient;
    private final AccountErrorTranslator errorTranslator;

    public RestClientAccountClient(RestClient accountRestClient, AccountErrorTranslator errorTranslator) {
        this.accountRestClient = accountRestClient;
        this.errorTranslator = errorTranslator;
    }

    @Override
    @Retryable(retryFor = AccountServiceUnavailableException.class,
            maxAttemptsExpression = "${payment.retry.max-attempts}",
            backoff = @Backoff(delayExpression = "${payment.retry.initial-delay-ms}", multiplier = 2))
    public DebitResponse debit(String accountNumber, DebitRequest request, String correlationId) {
        log.debug("RestClient debit paymentId={} correlationId={}", request.paymentId(), correlationId);
        try {
            return accountRestClient.post()
                    .uri("/api/accounts/{accountNumber}/debits", accountNumber)
                    .header("X-Correlation-Id", correlationId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(request)
                    .retrieve()
                    .body(DebitResponse.class);
        } catch (HttpClientErrorException ex) {
            throw errorTranslator.translateClientError(ex.getStatusCode().value(), ex.getResponseBodyAsString());
        } catch (HttpServerErrorException | ResourceAccessException ex) {
            log.warn("Account service call failed: {}", ex.getMessage());
            throw new AccountServiceUnavailableException("Account service is unavailable", ex);
        }
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/WebClientAccountClient.java`

```java
package com.bank.payment.client;

import com.bank.payment.exception.AccountServiceUnavailableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientRequestException;
import org.springframework.web.reactive.function.client.WebClientResponseException;

@Component
@ConditionalOnProperty(name = "payment.account-client.type", havingValue = "web-client")
public class WebClientAccountClient implements AccountClient {

    private static final Logger log = LoggerFactory.getLogger(WebClientAccountClient.class);

    private final WebClient accountWebClient;
    private final AccountErrorTranslator errorTranslator;

    public WebClientAccountClient(WebClient accountWebClient, AccountErrorTranslator errorTranslator) {
        this.accountWebClient = accountWebClient;
        this.errorTranslator = errorTranslator;
    }

    @Override
    @Retryable(retryFor = AccountServiceUnavailableException.class,
            maxAttemptsExpression = "${payment.retry.max-attempts}",
            backoff = @Backoff(delayExpression = "${payment.retry.initial-delay-ms}", multiplier = 2))
    public DebitResponse debit(String accountNumber, DebitRequest request, String correlationId) {
        log.debug("WebClient debit paymentId={} correlationId={}", request.paymentId(), correlationId);
        try {
            return accountWebClient.post()
                    .uri("/api/accounts/{accountNumber}/debits", accountNumber)
                    .header("X-Correlation-Id", correlationId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue(request)
                    .retrieve()
                    .bodyToMono(DebitResponse.class)
                    .block();
        } catch (WebClientResponseException ex) {
            if (ex.getStatusCode().is4xxClientError()) {
                throw errorTranslator.translateClientError(ex.getStatusCode().value(), ex.getResponseBodyAsString());
            }
            log.warn("Account service returned {}", ex.getStatusCode().value());
            throw new AccountServiceUnavailableException("Account service is unavailable", ex);
        } catch (WebClientRequestException ex) {
            log.warn("Account service call failed: {}", ex.getMessage());
            throw new AccountServiceUnavailableException("Account service is unavailable", ex);
        }
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/AccountFeignApi.java`

```java
package com.bank.payment.client;

import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;

@FeignClient(name = "account-service", url = "${payment.account-service.base-url}")
public interface AccountFeignApi {

    @PostMapping(value = "/api/accounts/{accountNumber}/debits", consumes = MediaType.APPLICATION_JSON_VALUE)
    DebitResponse debit(@PathVariable("accountNumber") String accountNumber,
                        @RequestHeader("X-Correlation-Id") String correlationId,
                        @RequestBody DebitRequest request);
}
```

**File:** `payment-service/src/main/java/com/bank/payment/client/FeignAccountClient.java`

```java
package com.bank.payment.client;

import com.bank.payment.exception.AccountServiceUnavailableException;
import feign.FeignException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "payment.account-client.type", havingValue = "feign")
public class FeignAccountClient implements AccountClient {

    private static final Logger log = LoggerFactory.getLogger(FeignAccountClient.class);

    private final AccountFeignApi accountFeignApi;
    private final AccountErrorTranslator errorTranslator;

    public FeignAccountClient(AccountFeignApi accountFeignApi, AccountErrorTranslator errorTranslator) {
        this.accountFeignApi = accountFeignApi;
        this.errorTranslator = errorTranslator;
    }

    @Override
    @Retryable(retryFor = AccountServiceUnavailableException.class,
            maxAttemptsExpression = "${payment.retry.max-attempts}",
            backoff = @Backoff(delayExpression = "${payment.retry.initial-delay-ms}", multiplier = 2))
    public DebitResponse debit(String accountNumber, DebitRequest request, String correlationId) {
        log.debug("Feign debit paymentId={} correlationId={}", request.paymentId(), correlationId);
        try {
            return accountFeignApi.debit(accountNumber, correlationId, request);
        } catch (FeignException ex) {
            if (ex.status() >= 400 && ex.status() < 500) {
                throw errorTranslator.translateClientError(ex.status(), ex.contentUTF8());
            }
            log.warn("Account service call failed with status {}: {}", ex.status(), ex.getMessage());
            throw new AccountServiceUnavailableException("Account service is unavailable", ex);
        }
    }
}
```

### STEP 5: Line-by-line explanation

#### `RemoteAccountError` and `AccountErrorTranslator`

- `@JsonIgnoreProperties(ignoreUnknown = true)` – account-service's `ApiError` has more fields
  (`timestamp`, `path`, ...). We only need `code` and `message`; unknown fields are ignored instead of
  failing.
- `SAFE_CODE = ^[A-Z_]{1,50}$` – We **do not trust** remote data blindly. The code is stored in our
  database (`failure_reason`, 50 characters) and returned to our clients, so it must be short and
  harmless. Anything else becomes `ACCOUNT_REJECTED`.
- Constructor parameter `ObjectMapper objectMapper` – Spring Boot's auto-configured Jackson mapper.
- `translateClientError(int status, String body)` – Returns (does not throw) an exception, so each
  caller writes `throw errorTranslator.translateClientError(...)`, and the compiler knows the method
  ends there.
  - `status == 409` → `AccountServiceUnavailableException`: account-service returns 409 for
    `CONCURRENT_UPDATE` and `DATA_CONFLICT`. These are **temporary** and safe to retry, because the
    debit is idempotent.
  - Any other 4xx → `PaymentRejectedException(code, message)`: a final business answer.
- `parse(String body)` – Returns `UNKNOWN` for an empty or invalid body.

#### `AccountClient`

- An interface with one method. Parameters: `accountNumber` (whose account to debit), `request` (the
  debit), `correlationId` (forwarded as a header). `PaymentService` and `AccountGateway` depend only
  on this interface, so the implementation can be switched by configuration.

#### `RestClientAccountClient`

- `@Component` – A bean.
- `@ConditionalOnProperty(name = "payment.account-client.type", havingValue = "rest-client", matchIfMissing = true)`
  – Create this bean only when the property equals `rest-client`, **or** when the property is missing
  (`matchIfMissing = true`), which makes it the default.
- Constructor parameter `RestClient accountRestClient` – The bean from `HttpClientConfig` (with base URL
  and timeouts).
- `@Override` – Compiler check that this method implements the interface method.
- `@Retryable(...)`:
  - `retryFor = AccountServiceUnavailableException.class` – Retry **only** temporary failures. A
    `PaymentRejectedException` is thrown immediately.
  - `maxAttemptsExpression = "${payment.retry.max-attempts}"` – Total attempts from configuration (3).
  - `backoff = @Backoff(delayExpression = "${payment.retry.initial-delay-ms}", multiplier = 2)` – Wait
    500 ms before attempt 2 and 1000 ms before attempt 3. (Backoff prevents a *retry storm* against a
    service that is already struggling.)
  - After the last failed attempt, the last exception is thrown to the caller.
- `accountRestClient.post()` – Starts a POST request.
- `.uri("/api/accounts/{accountNumber}/debits", accountNumber)` – A URI template. The value is
  **URL-encoded** automatically, so a malicious value cannot change the path.
- `.header("X-Correlation-Id", correlationId)` – Propagates the correlation ID.
- `.contentType(MediaType.APPLICATION_JSON)` – Sets `Content-Type: application/json`.
- `.body(request)` – The record is serialized to JSON by Jackson.
- `.retrieve()` – Sends the request. By default, 4xx responses throw `HttpClientErrorException` and
  5xx responses throw `HttpServerErrorException`.
- `.body(DebitResponse.class)` – Reads the JSON body into the record.
- `catch (HttpClientErrorException ex)` – 4xx → translator. `ex.getResponseBodyAsString()` contains
  account-service's `ApiError` JSON.
- `catch (HttpServerErrorException | ResourceAccessException ex)` – 5xx, or an I/O problem
  (connection refused, read timeout) → `AccountServiceUnavailableException` (retryable). We pass `ex`
  as the cause.

#### `WebClientAccountClient`

- `@ConditionalOnProperty(..., havingValue = "web-client")` – Active only when selected.
- `.bodyValue(request)` – Sets the body object (WebClient's name for `body`).
- `.retrieve().bodyToMono(DebitResponse.class)` – Returns a `Mono<DebitResponse>`: a *promise* of zero
  or one value. **Nothing is sent yet**: reactive pipelines are lazy.
- `.block()` – Subscribes and waits for the result on the current thread. We call it on a Tomcat
  thread (allowed; blocking is forbidden only *inside* reactive pipelines on Netty event-loop
  threads). In a fully reactive application you would return the `Mono` instead.
- `catch (WebClientResponseException ex)` – The server answered with 4xx/5xx.
  `ex.getStatusCode().is4xxClientError()` separates rejection from unavailability.
- `catch (WebClientRequestException ex)` – No usable response: connection refused or response timeout.

#### `AccountFeignApi`

- `@FeignClient(name = "account-service", url = "${payment.account-service.base-url}")` – Spring Cloud
  creates a bean implementing this interface.
  - `name` – The client name. It selects `spring.cloud.openfeign.client.config.account-service.*`
    (timeouts, log level).
  - `url` – A fixed base URL (a placeholder resolved from configuration). Without `url`, Feign would
    look the name up through Spring Cloud LoadBalancer (service discovery).
- `@PostMapping(value = "/api/accounts/{accountNumber}/debits", consumes = MediaType.APPLICATION_JSON_VALUE)`
  – The **same** Spring MVC annotations as on a controller, but here they describe the request to
  *send*. `consumes` sets the `Content-Type` header.
- `@PathVariable("accountNumber")` – On Feign interfaces, always give the name explicitly.
- `@RequestHeader("X-Correlation-Id") String correlationId` – Sent as a header.
- `@RequestBody DebitRequest request` – Serialized to JSON by Spring's message converters.

#### `FeignAccountClient`

- Wraps `AccountFeignApi` so error handling and retry are the same as the other two clients.
- `catch (FeignException ex)` – Feign throws `FeignException` for every non-2xx status. Connection
  errors and timeouts become `RetryableException` (a subclass) with `status() == -1`.
- `ex.status() >= 400 && ex.status() < 500` → translator with `ex.contentUTF8()` (the response body).
- Otherwise (5xx, or -1) → `AccountServiceUnavailableException`. Spring Cloud OpenFeign's default
  `Retryer` is `NEVER_RETRY`, so all retrying is done by our `@Retryable`.

### STEP 6: Annotations used

| Annotation | Here |
|------------|------|
| `@Component` | Registers each client and the translator |
| `@ConditionalOnProperty` | Only one client bean exists, chosen by configuration |
| `@Retryable` + `@Backoff` | Retries temporary failures with exponential backoff |
| `@FeignClient` | Generates the HTTP client from the interface |
| `@PostMapping`, `@PathVariable`, `@RequestHeader`, `@RequestBody` | Describe the outgoing request (Feign) |
| `@JsonIgnoreProperties` | Ignore unknown JSON fields |
| `@Override` | Compiler check for interface implementation |

Full entries: [Chapter 10](10-annotation-reference.md#retryable).

### STEP 7: Spring internals

1. **Conditions:** while reading bean definitions, Spring evaluates `@ConditionalOnProperty` against
   the `Environment`. Two of the three client classes are skipped, so exactly one `AccountClient`
   bean exists and `AccountGateway`'s constructor gets it without ambiguity.
2. **Retry proxy:** the active client is wrapped in a proxy. A call goes to
   `AnnotationAwareRetryOperationsInterceptor` → `RetryTemplate`, which:
   1. calls the real method,
   2. on `AccountServiceUnavailableException`, sleeps for the backoff and calls again,
   3. after `maxAttempts`, rethrows the last exception.
3. **RestClient:** builds a `ClientHttpRequest` through the request factory, writes JSON through
   `HttpMessageConverter`s, checks the status with the default `ResponseErrorHandler`, and reads the
   body through converters.
4. **WebClient:** builds a reactive pipeline; `block()` subscribes, Reactor Netty performs the I/O on
   an event-loop thread, and the result is handed back to the waiting Tomcat thread.
5. **Feign:** `FeignClientFactoryBean` builds a JDK dynamic proxy. `SpringMvcContract` reads the MVC
   annotations; `SpringEncoder`/`SpringDecoder` use Spring's message converters (the same Jackson
   setup); the default HTTP client is `HttpURLConnection` with the configured timeouts.

### STEP 8: Communication

```text
AccountGateway → AccountClient (retry proxy) → RestClient | WebClient | AccountFeignApi
                                             → HTTP → account-service AccountController.debit
4xx/409/5xx → AccountErrorTranslator → PaymentRejectedException | AccountServiceUnavailableException
```

### STEP 9: Execution flow with one temporary failure

```text
attempt 1: POST /debits → 503        → AccountServiceUnavailableException → wait 500 ms
attempt 2: POST /debits → 201        → DebitResponse returned to AccountGateway
```

With a business rejection:

```text
attempt 1: POST /debits → 422 {"code":"INSUFFICIENT_FUNDS"} → PaymentRejectedException → no retry
```

### STEP 10: Sample HTTP exchange (as seen by account-service)

```text
POST /api/accounts/12345678901/debits HTTP/1.1
Content-Type: application/json
X-Correlation-Id: 0b6f7a52-3c8e-4f0e-9a3c-2b7d4e1f9a10

{"paymentId":"3f1e9c2a-...","amount":250.00,"currency":"NOK"}
```

### STEP 11: Testing

`RestClientAccountClientTest` (MockRestServiceServer) and the three client-mode tests with a stub
HTTP server, in section 4.8.

### STEP 12: Common mistakes and interview questions

- Retrying on **every** exception, including 4xx: wasted calls and, without idempotency, double
  debits.
- Forgetting `@PathVariable("name")` on Feign interfaces in older setups: `PathVariable annotation was
  empty on param 0`.
- Calling `block()` inside a reactive pipeline: `IllegalStateException: block()/blockFirst()/blockLast()
  are blocking, which is not supported in thread reactor-http-nio-...`.
- Two `AccountClient` beans active at once → `NoUniqueBeanDefinitionException`.
- *RestClient vs. RestTemplate?* → `RestClient` (6.1+) is the modern fluent synchronous API.
  `RestTemplate` is in maintenance mode.
- *RestClient vs. WebClient?* → Use `RestClient` in blocking (servlet) apps; use `WebClient` in
  reactive apps or when you need non-blocking concurrency.
- *Why Feign?* → Less code: the interface **is** the client. Trade-off: more "magic" and an extra
  Spring Cloud dependency.

---

## 4.6 Example 4.5 – `AccountGateway`: the circuit breaker

### STEP 1: The problem

When account-service is down for minutes, every payment would wait for 3 attempts with timeouts and
backoff. Tomcat threads pile up, and a struggling account-service gets hammered with retries.

### STEP 2: The approach

Wrap the client call in a Resilience4j `@CircuitBreaker`. After too many failures, the breaker
**opens** and calls fail immediately (no network) for 30 seconds.

```text
          failure rate ≥ 50% (after ≥ 5 calls)
 CLOSED ───────────────────────────────────────▶ OPEN  (calls rejected instantly)
   ▲                                               │ 30 s
   │   2 test calls succeed                        ▼
   └─────────────────────────────────────────── HALF_OPEN
                   test calls fail → back to OPEN
```

### STEP 3: File path

```text
payment-service/src/main/java/com/bank/payment/client/AccountGateway.java
```

### STEP 4: Complete code

**File:** `payment-service/src/main/java/com/bank/payment/client/AccountGateway.java`

```java
package com.bank.payment.client;

import com.bank.payment.exception.AccountServiceUnavailableException;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class AccountGateway {

    private static final Logger log = LoggerFactory.getLogger(AccountGateway.class);

    private final AccountClient accountClient;

    public AccountGateway(AccountClient accountClient) {
        this.accountClient = accountClient;
    }

    @CircuitBreaker(name = "accountService", fallbackMethod = "debitFallback")
    public DebitResponse debit(String accountNumber, DebitRequest request, String correlationId) {
        return accountClient.debit(accountNumber, request, correlationId);
    }

    private DebitResponse debitFallback(String accountNumber, DebitRequest request, String correlationId,
                                        CallNotPermittedException ex) {
        log.warn("Circuit breaker {} is open; account-service was not called for payment {}",
                ex.getCausingCircuitBreakerName(), request.paymentId());
        throw new AccountServiceUnavailableException("Account service circuit breaker is open", ex);
    }
}
```

### STEP 5: Line-by-line explanation

- `import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;` – The **annotation**.
  (Do not confuse it with `io.github.resilience4j.circuitbreaker.CircuitBreaker`, the runtime object.)
- `import io.github.resilience4j.circuitbreaker.CallNotPermittedException;` – Thrown when the breaker
  is open.
- Why a separate class instead of putting `@CircuitBreaker` on the client? Proxies are layered:
  `AccountGateway` proxy (circuit breaker) → `AccountClient` proxy (retry) → HTTP. The breaker
  therefore sees **one** result per payment after all retries, not each attempt. And it works the same
  for all three client implementations.
- `@CircuitBreaker(name = "accountService", fallbackMethod = "debitFallback")`:
  - `name` – Selects `resilience4j.circuitbreaker.instances.accountService` from the YAML.
  - `fallbackMethod` – A method in the same class with the **same parameters plus one exception
    parameter**. Resilience4j calls it when the exception matches its type.
- `debitFallback(..., CallNotPermittedException ex)` – Accepts **only** `CallNotPermittedException`,
  so:
  - when the breaker is open → fallback → we throw `AccountServiceUnavailableException` (payment
    becomes `FAILED`);
  - when the call itself fails (`AccountServiceUnavailableException` or `PaymentRejectedException`) →
    no matching fallback → the original exception is rethrown unchanged.
  A fallback that caught `Exception` would hide business rejections, which is a common bug.
- The fallback may be `private`: Resilience4j finds it by reflection.
- `ex.getCausingCircuitBreakerName()` – The breaker's name, for the log.

### STEP 6: Annotations used

- `@CircuitBreaker` – [Chapter 10](10-annotation-reference.md#circuitbreaker).
- `@Component`.

### STEP 7: Spring internals

1. `resilience4j-spring-boot3` registers a `CircuitBreakerAspect` (AOP, hence `starter-aop`).
2. `AccountGateway` is wrapped in a CGLIB proxy. On each call the aspect:
   1. gets the `accountService` breaker from the `CircuitBreakerRegistry`;
   2. if OPEN → throws `CallNotPermittedException` without calling the method;
   3. otherwise calls the method and records success or failure in the sliding window (exceptions in
      `ignore-exceptions` are not recorded);
   4. when the failure rate reaches 50 % (after at least 5 calls) → state OPEN;
   5. on exception → looks for a matching fallback method.
3. Breaker state is visible at `/actuator/circuitbreakers` and `/actuator/health`.

### STEP 8: Communication

`PaymentService` → `AccountGateway` (breaker) → `AccountClient` (retry) → account-service.

### STEP 9: Execution flow during an outage

```text
payments 1-5: each → 3 attempts fail → AccountServiceUnavailableException → breaker records failure
after payment 5: failure rate 100% ≥ 50% → OPEN
payment 6: breaker OPEN → CallNotPermittedException → debitFallback → FAILED immediately (no HTTP)
30 s later: HALF_OPEN → 2 test calls → success → CLOSED
```

### STEP 10: Sample output

```text
WARN  c.b.payment.client.AccountGateway : Circuit breaker accountService is open; account-service was not called for payment 6a0f...
```

`GET http://localhost:8080/actuator/circuitbreakers`:

```json
{"circuitBreakers":{"accountService":{"failureRate":"100.0%","slowCallRate":"0.0%","failureRateThreshold":"50.0%","slowCallRateThreshold":"100.0%","bufferedCalls":5,"failedCalls":5,"slowCalls":0,"slowFailedCalls":0,"notPermittedCalls":1,"state":"OPEN"}}}
```

### STEP 11: Testing

`AccountGatewayCircuitBreakerTest` in section 4.8 proves that the breaker opens after 5 failures and
that the 6th payment does not call the client.

### STEP 12: Common mistakes and interview questions

- Counting business errors (422) as failures → the breaker opens because customers have no money.
  Use `ignore-exceptions`.
- A fallback that returns a fake success → money "moves" in your database but not in the account.
- Fallback signature mismatch → `NoSuchMethodException: ... fallback method ...` at the first failure.
- *Retry vs. circuit breaker?* → Retry handles short glitches; the circuit breaker handles long
  outages and protects both services. Use both, with the breaker **outside** the retry.

---

## 4.7 Example 4.6 – `PaymentController` and correlation IDs

### STEP 1: The problem

Clients need an HTTP API to create and read payments, with status codes that match the outcome, and a
correlation ID that follows the request into account-service.

### STEP 2: The approach

- `CorrelationIdProvider` keeps a safe incoming `X-Correlation-Id` or generates a new one.
- `PaymentController` maps `COMPLETED` → 201, `REJECTED` → 422, `FAILED` → 503, and echoes the
  correlation ID.

### STEP 3: File paths

```text
payment-service/src/main/java/com/bank/payment/web/CorrelationIdProvider.java
payment-service/src/main/java/com/bank/payment/web/PaymentController.java
```

### STEP 4: Complete code

**File:** `payment-service/src/main/java/com/bank/payment/web/CorrelationIdProvider.java`

```java
package com.bank.payment.web;

import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.regex.Pattern;

@Component
public class CorrelationIdProvider {

    private static final Pattern VALID = Pattern.compile("^[A-Za-z0-9-]{8,64}$");

    public String resolve(String incoming) {
        if (incoming != null && VALID.matcher(incoming).matches()) {
            return incoming;
        }
        return UUID.randomUUID().toString();
    }
}
```

**File:** `payment-service/src/main/java/com/bank/payment/web/PaymentController.java`

```java
package com.bank.payment.web;

import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.service.PaymentService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;

@RestController
@RequestMapping("/api/payments")
public class PaymentController {

    private final PaymentService paymentService;
    private final CorrelationIdProvider correlationIdProvider;

    public PaymentController(PaymentService paymentService, CorrelationIdProvider correlationIdProvider) {
        this.paymentService = paymentService;
        this.correlationIdProvider = correlationIdProvider;
    }

    @PostMapping
    public ResponseEntity<PaymentResponse> createPayment(
            @Valid @RequestBody CreatePaymentRequest request,
            @RequestHeader(name = "X-Correlation-Id", required = false) String incomingCorrelationId) {

        String correlationId = correlationIdProvider.resolve(incomingCorrelationId);
        PaymentResponse payment = paymentService.createPayment(request, correlationId);

        HttpStatus status = switch (payment.status()) {
            case COMPLETED -> HttpStatus.CREATED;
            case REJECTED -> HttpStatus.UNPROCESSABLE_ENTITY;
            case FAILED -> HttpStatus.SERVICE_UNAVAILABLE;
            case PENDING -> HttpStatus.ACCEPTED;
        };
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{paymentId}")
                .buildAndExpand(payment.paymentId())
                .toUri();

        return ResponseEntity.status(status)
                .location(location)
                .header("X-Correlation-Id", correlationId)
                .body(payment);
    }

    @GetMapping("/{paymentId}")
    public PaymentResponse getPayment(@PathVariable String paymentId) {
        return paymentService.getPayment(paymentId);
    }
}
```

### STEP 5: Line-by-line explanation

#### `CorrelationIdProvider`

- `@Component` – A general-purpose bean (it is neither a controller, a service nor a repository).
- `VALID` – 8–64 letters, digits or hyphens. A UUID fits.
- `resolve(String incoming)` – If the caller sent a safe ID, keep it so the whole chain (client →
  payment-service → account-service) shares one ID. Otherwise (missing or unsafe) generate a new UUID.
  We never forward unsafe input into logs or headers.

#### `PaymentController`

- `@RequestHeader(name = "X-Correlation-Id", required = false) String incomingCorrelationId` – The
  header is **optional** here (`required = false`); `null` when missing. (account-service requires it,
  because its only caller is payment-service, which always sends it.)
- `switch (payment.status()) { case COMPLETED -> ...; }` – A `switch` *expression* (Java 14+). It must
  cover every enum value, otherwise it does not compile, so a new status can never be forgotten.
  - `COMPLETED` → 201 Created: the payment exists and succeeded.
  - `REJECTED` → 422: the payment exists, but the bank refused it (the body says why).
  - `FAILED` → 503: a dependency was unavailable; the client may retry later.
  - `PENDING` → 202 Accepted: never returned by the current flow, but required for completeness.
- `ResponseEntity.status(status).location(location).header(...).body(payment)` – Status, `Location`
  of the stored payment (even rejected payments can be read later), the correlation header, and the
  JSON body.
- `getPayment(@PathVariable String paymentId)` – `GET /api/payments/{paymentId}`.

### STEP 6: Annotations used

`@RestController`, `@RequestMapping`, `@PostMapping`, `@GetMapping`, `@Valid`, `@RequestBody`,
`@RequestHeader` (with `required = false`), `@PathVariable`, `@Component`.
See [Chapter 10](10-annotation-reference.md#requestheader).

### STEP 7: Spring internals

The same request processing as Chapter 2 (`DispatcherServlet` → handler mapping → argument resolvers
→ method → `HttpEntityMethodProcessor`). For `required = false`, the
`RequestHeaderMethodArgumentResolver` passes `null` instead of throwing
`MissingRequestHeaderException`.

### STEP 8: Communication

```text
Client → PaymentController → CorrelationIdProvider
                           → PaymentService → AccountGateway → AccountClient → account-service
```

### STEP 9: Complete execution flow (happy path)

```text
1. Client: POST :8080/api/payments {debtor, creditor, 250.00, NOK}
2. Tomcat → DispatcherServlet → PaymentController.createPayment
3. Jackson + @Valid → CreatePaymentRequest
4. CorrelationIdProvider → keeps/creates the correlation ID
5. PaymentService.validate → OK
6. INSERT payment PENDING
7. AccountGateway (breaker CLOSED) → RestClientAccountClient (retry proxy)
8. HTTP POST :8081/api/accounts/12345678901/debits + X-Correlation-Id
9. account-service: idempotent debit → 201 DebitResponse
10. markCompleted → UPDATE payment COMPLETED
11. 201 Created + Location + X-Correlation-Id + PaymentResponse JSON
```

### STEP 10 and 11: Sample input/output and testing – sections 4.8 and 4.9

### STEP 12: Common mistakes, and 30 questions about `PaymentController`

1. **What is `PaymentController`?** – The REST entry point of payment-service: it receives payment
   requests over HTTP and returns the outcome.
2. **Why is it annotated with `@RestController`?** – It registers the class as a bean and writes every
   return value to the HTTP body as JSON.
3. **What happens if `@RestController` is removed?** – The class is not a bean; `/api/payments` returns
   404.
4. **What does `@RequestMapping("/api/payments")` do?** – Sets the URL prefix for all methods.
5. **How does Spring create `PaymentController`?** – Component scanning finds it; Spring calls its only
   constructor with the `PaymentService` and `CorrelationIdProvider` beans.
6. **Why constructor injection?** – `final` fields, explicit dependencies, easy unit testing, no
   `@Autowired` needed.
7. **Is it a singleton?** – Yes. One instance handles all requests concurrently.
8. **Is it thread-safe?** – Yes: its only fields are thread-safe beans; request data lives in local
   variables.
9. **What does `@PostMapping` mean here?** – `createPayment` handles `POST /api/payments`.
10. **How does JSON become `CreatePaymentRequest`?** – `@RequestBody` →
    `MappingJackson2HttpMessageConverter` → Jackson calls the record's constructor.
11. **What does `@Valid` do?** – Runs the Bean Validation rules on the record before the method body.
12. **What happens if validation fails?** – `MethodArgumentNotValidException` →
    `GlobalExceptionHandler` → 400 with `fieldErrors`. The service is never called.
13. **Why is `X-Correlation-Id` optional here?** – External clients may not send one; we generate it.
14. **What is a correlation ID used for?** – Following one request through the logs of several
    services.
15. **Why validate the incoming correlation ID?** – It is logged and sent onwards; unsafe characters
    could inject log lines or headers.
16. **Where does the business logic live?** – In `PaymentService`. The controller only translates
    between HTTP and Java.
17. **Why does the controller return `ResponseEntity`?** – To choose the status code and add headers.
18. **Why 201 for `COMPLETED`?** – A new payment resource was created successfully.
19. **Why 422 for `REJECTED`?** – The request was valid, but a business rule (for example insufficient
    funds) refused it.
20. **Why 503 for `FAILED`?** – A dependency was unavailable; it tells clients and gateways "try again
    later".
21. **Why is there a `PENDING` case?** – The `switch` expression must be exhaustive.
22. **Why return the `Location` header even for rejected payments?** – The payment record exists and
    can be fetched for its reason.
23. **What does `@GetMapping("/{paymentId}")` do?** – Maps `GET /api/payments/{paymentId}` to
    `getPayment`.
24. **What does `@PathVariable` do?** – Binds the `{paymentId}` part of the URL.
25. **What happens for an unknown payment ID?** – `PaymentNotFoundException` → 404
    `PAYMENT_NOT_FOUND`.
26. **Does the controller open a database transaction?** – No. Transactions are short and live inside
    repository calls.
27. **How does the controller talk to account-service?** – Indirectly: `PaymentService` →
    `AccountGateway` → `AccountClient` → HTTP.
28. **What happens when account-service is down?** – Retries fail → `AccountServiceUnavailableException`
    → payment `FAILED` → 503. After repeated failures, the circuit breaker answers immediately.
29. **Can a client safely retry a `FAILED` payment?** – A *new* POST creates a *new* payment ID. A
    production API would accept a client idempotency key (as account-service does with `paymentId`) so
    that client retries are safe too.
30. **How do you unit test the controller?** – `@WebMvcTest(PaymentController.class)`,
    `@Import(CorrelationIdProvider.class)`, `@MockitoBean PaymentService`, and `MockMvc` (see
    `PaymentControllerTest` below).

---

## 4.8 Testing payment-service

### STEP 1: The problem

We must prove: the service logic, the HTTP contract, the error translation, the retry behaviour of
**all three** clients against a real HTTP server, and the circuit breaker.

### STEP 2: The approach

| Test class | Kind | Proves |
|------------|------|--------|
| `PaymentServiceTest` | Mockito unit test | Validation and status mapping |
| `PaymentControllerTest` | `@WebMvcTest` | Status codes, headers, validation |
| `RestClientAccountClientTest` | `MockRestServiceServer` | Request format and error translation |
| `AccountServiceStubSupport` + `RestClientModeTest`, `WebClientModeTest`, `FeignModeTest` | `@SpringBootTest` + a tiny real HTTP server | Each client: retry on 503, no retry on 422, correct bean selected |
| `AccountGatewayCircuitBreakerTest` | `@SpringBootTest` + `@MockitoBean` | Breaker opens after 5 failures |

### STEP 3: File paths

```text
payment-service/src/test/java/com/bank/payment/service/PaymentServiceTest.java
payment-service/src/test/java/com/bank/payment/web/PaymentControllerTest.java
payment-service/src/test/java/com/bank/payment/client/RestClientAccountClientTest.java
payment-service/src/test/java/com/bank/payment/client/AccountServiceStubSupport.java
payment-service/src/test/java/com/bank/payment/client/RestClientModeTest.java
payment-service/src/test/java/com/bank/payment/client/WebClientModeTest.java
payment-service/src/test/java/com/bank/payment/client/FeignModeTest.java
payment-service/src/test/java/com/bank/payment/client/AccountGatewayCircuitBreakerTest.java
```

### STEP 4: Complete code

**File:** `payment-service/src/test/java/com/bank/payment/service/PaymentServiceTest.java`

```java
package com.bank.payment.service;

import com.bank.payment.client.AccountGateway;
import com.bank.payment.client.DebitRequest;
import com.bank.payment.domain.Payment;
import com.bank.payment.domain.PaymentStatus;
import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.exception.AccountServiceUnavailableException;
import com.bank.payment.exception.InvalidPaymentException;
import com.bank.payment.exception.PaymentRejectedException;
import com.bank.payment.repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock
    private PaymentRepository paymentRepository;

    @Mock
    private AccountGateway accountGateway;

    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        paymentService = new PaymentService(paymentRepository, accountGateway, new BigDecimal("100000.00"));
    }

    @Test
    void completedWhenAccountServiceDebits() {
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> invocation.getArgument(0));

        PaymentResponse response = paymentService.createPayment(request("250.00"), "corr-0001-abcd");

        assertThat(response.status()).isEqualTo(PaymentStatus.COMPLETED);
        verify(accountGateway).debit(eq("12345678901"), any(DebitRequest.class), eq("corr-0001-abcd"));
    }

    @Test
    void rejectedWhenAccountServiceRejects() {
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> invocation.getArgument(0));
        when(accountGateway.debit(any(), any(), any()))
                .thenThrow(new PaymentRejectedException("INSUFFICIENT_FUNDS", "Not enough funds"));

        PaymentResponse response = paymentService.createPayment(request("250.00"), "corr-0001-abcd");

        assertThat(response.status()).isEqualTo(PaymentStatus.REJECTED);
        assertThat(response.failureReason()).isEqualTo("INSUFFICIENT_FUNDS");
    }

    @Test
    void failedWhenAccountServiceIsUnavailable() {
        when(paymentRepository.save(any(Payment.class))).thenAnswer(invocation -> invocation.getArgument(0));
        when(accountGateway.debit(any(), any(), any()))
                .thenThrow(new AccountServiceUnavailableException("down", null));

        PaymentResponse response = paymentService.createPayment(request("250.00"), "corr-0001-abcd");

        assertThat(response.status()).isEqualTo(PaymentStatus.FAILED);
        assertThat(response.failureReason()).isEqualTo("ACCOUNT_SERVICE_UNAVAILABLE");
    }

    @Test
    void rejectsAmountAboveLimitWithoutAnyCalls() {
        assertThatThrownBy(() -> paymentService.createPayment(request("100000.01"), "corr-0001-abcd"))
                .isInstanceOf(InvalidPaymentException.class)
                .hasFieldOrPropertyWithValue("code", "AMOUNT_LIMIT_EXCEEDED");
        verifyNoInteractions(paymentRepository, accountGateway);
    }

    @Test
    void rejectsSameDebtorAndCreditor() {
        CreatePaymentRequest sameAccount =
                new CreatePaymentRequest("12345678901", "12345678901", new BigDecimal("10.00"), "NOK");

        assertThatThrownBy(() -> paymentService.createPayment(sameAccount, "corr-0001-abcd"))
                .isInstanceOf(InvalidPaymentException.class)
                .hasFieldOrPropertyWithValue("code", "SAME_ACCOUNT");
    }

    private static CreatePaymentRequest request(String amount) {
        return new CreatePaymentRequest("12345678901", "10987654321", new BigDecimal(amount), "NOK");
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/web/PaymentControllerTest.java`

```java
package com.bank.payment.web;

import com.bank.payment.domain.PaymentStatus;
import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;

import static org.hamcrest.Matchers.matchesPattern;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(PaymentController.class)
@Import(CorrelationIdProvider.class)
class PaymentControllerTest {

    private static final String BODY = """
            {"debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK"}
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PaymentService paymentService;

    @Test
    void completedPaymentReturns201WithLocationAndCorrelationId() throws Exception {
        when(paymentService.createPayment(any(CreatePaymentRequest.class), eq("corr-0001-abcd")))
                .thenReturn(payment(PaymentStatus.COMPLETED, null));

        mockMvc.perform(post("/api/payments")
                        .header("X-Correlation-Id", "corr-0001-abcd")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(BODY))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "http://localhost/api/payments/pay-1"))
                .andExpect(header().string("X-Correlation-Id", "corr-0001-abcd"))
                .andExpect(jsonPath("$.status").value("COMPLETED"));
    }

    @Test
    void rejectedPaymentReturns422() throws Exception {
        when(paymentService.createPayment(any(CreatePaymentRequest.class), any()))
                .thenReturn(payment(PaymentStatus.REJECTED, "INSUFFICIENT_FUNDS"));

        mockMvc.perform(post("/api/payments").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.failureReason").value("INSUFFICIENT_FUNDS"));
    }

    @Test
    void failedPaymentReturns503AndGeneratesCorrelationId() throws Exception {
        when(paymentService.createPayment(any(CreatePaymentRequest.class), any()))
                .thenReturn(payment(PaymentStatus.FAILED, "ACCOUNT_SERVICE_UNAVAILABLE"));

        mockMvc.perform(post("/api/payments")
                        .header("X-Correlation-Id", "unsafe value!")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(BODY))
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("X-Correlation-Id", matchesPattern("^[0-9a-f-]{36}$")));
    }

    @Test
    void invalidRequestReturns400() throws Exception {
        mockMvc.perform(post("/api/payments")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"debtorAccount":"1","creditorAccount":"10987654321","amount":0,"currency":"NOK"}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.fieldErrors.debtorAccount").exists())
                .andExpect(jsonPath("$.fieldErrors.amount").exists());
    }

    private static PaymentResponse payment(PaymentStatus status, String failureReason) {
        Instant now = Instant.parse("2026-01-15T10:00:00Z");
        return new PaymentResponse("pay-1", "12345678901", "10987654321", new BigDecimal("250.00"),
                "NOK", status, failureReason, now, now);
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/client/RestClientAccountClientTest.java`

```java
package com.bank.payment.client;

import com.bank.payment.exception.AccountServiceUnavailableException;
import com.bank.payment.exception.PaymentRejectedException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;

class RestClientAccountClientTest {

    private static final String URL = "http://account-service.test/api/accounts/12345678901/debits";
    private static final DebitRequest REQUEST = new DebitRequest("pay-1", new BigDecimal("250.00"), "NOK");

    private MockRestServiceServer server;
    private RestClientAccountClient client;

    @BeforeEach
    void setUp() {
        RestClient.Builder builder = RestClient.builder().baseUrl("http://account-service.test");
        server = MockRestServiceServer.bindTo(builder).build();
        client = new RestClientAccountClient(builder.build(), new AccountErrorTranslator(new ObjectMapper()));
    }

    @Test
    void sendsDebitAndReadsResponse() {
        server.expect(requestTo(URL))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("X-Correlation-Id", "corr-0001-abcd"))
                .andExpect(jsonPath("$.paymentId").value("pay-1"))
                .andRespond(withStatus(HttpStatus.CREATED)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("""
                                {"paymentId":"pay-1","accountNumber":"12345678901","debitedAmount":250.00,
                                 "currentBalance":750.00,"processedAt":"2026-01-15T10:00:00Z","replayed":false}
                                """));

        DebitResponse response = client.debit("12345678901", REQUEST, "corr-0001-abcd");

        assertThat(response.currentBalance()).isEqualByComparingTo("750.00");
        server.verify();
    }

    @Test
    void translates422ToPaymentRejected() {
        server.expect(requestTo(URL))
                .andRespond(withStatus(HttpStatus.UNPROCESSABLE_ENTITY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("""
                                {"status":422,"code":"INSUFFICIENT_FUNDS","message":"The account does not have enough funds"}
                                """));

        assertThatThrownBy(() -> client.debit("12345678901", REQUEST, "corr-0001-abcd"))
                .isInstanceOf(PaymentRejectedException.class)
                .hasFieldOrPropertyWithValue("code", "INSUFFICIENT_FUNDS");
    }

    @Test
    void replacesUnsafeRemoteCode() {
        server.expect(requestTo(URL))
                .andRespond(withStatus(HttpStatus.NOT_FOUND)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"code\":\"<script>\",\"message\":\"x\"}"));

        assertThatThrownBy(() -> client.debit("12345678901", REQUEST, "corr-0001-abcd"))
                .isInstanceOf(PaymentRejectedException.class)
                .hasFieldOrPropertyWithValue("code", "ACCOUNT_REJECTED");
    }

    @Test
    void translates503And409ToUnavailable() {
        server.expect(requestTo(URL)).andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));
        assertThatThrownBy(() -> client.debit("12345678901", REQUEST, "corr-0001-abcd"))
                .isInstanceOf(AccountServiceUnavailableException.class);

        server.reset();
        server.expect(requestTo(URL)).andRespond(withStatus(HttpStatus.CONFLICT));
        assertThatThrownBy(() -> client.debit("12345678901", REQUEST, "corr-0001-abcd"))
                .isInstanceOf(AccountServiceUnavailableException.class);
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/client/AccountServiceStubSupport.java`

```java
package com.bank.payment.client;

import com.bank.payment.domain.PaymentStatus;
import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.service.PaymentService;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
abstract class AccountServiceStubSupport {

    record StubResponse(int status, String body) {
    }

    static final Queue<StubResponse> RESPONSES = new ConcurrentLinkedQueue<>();
    static final AtomicInteger CALLS = new AtomicInteger();
    static final HttpServer SERVER;

    private static final String DEBIT_OK = """
            {"paymentId":"x","accountNumber":"12345678901","debitedAmount":250.00,
             "currentBalance":750.00,"processedAt":"2026-01-15T10:00:00Z","replayed":false}
            """;

    static {
        try {
            SERVER = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
        SERVER.createContext("/api/accounts", exchange -> {
            CALLS.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            StubResponse response = RESPONSES.poll();
            if (response == null) {
                response = new StubResponse(500, "{}");
            }
            byte[] bytes = response.body().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(response.status(), bytes.length);
            try (OutputStream body = exchange.getResponseBody()) {
                body.write(bytes);
            }
        });
        SERVER.start();
    }

    @DynamicPropertySource
    static void accountServiceProperties(DynamicPropertyRegistry registry) {
        registry.add("payment.account-service.base-url",
                () -> "http://127.0.0.1:" + SERVER.getAddress().getPort());
        registry.add("payment.retry.initial-delay-ms", () -> "10");
    }

    @Autowired
    private PaymentService paymentService;

    @Autowired
    private AccountClient accountClient;

    protected abstract Class<? extends AccountClient> expectedClientType();

    @BeforeEach
    void resetStub() {
        RESPONSES.clear();
        CALLS.set(0);
    }

    @Test
    void usesConfiguredClientImplementation() {
        assertThat(AopUtils.getTargetClass(accountClient)).isEqualTo(expectedClientType());
    }

    @Test
    void retriesServerErrorAndThenCompletes() {
        RESPONSES.add(new StubResponse(503, "{}"));
        RESPONSES.add(new StubResponse(201, DEBIT_OK));

        PaymentResponse payment = paymentService.createPayment(request(), "stub-corr-0001");

        assertThat(payment.status()).isEqualTo(PaymentStatus.COMPLETED);
        assertThat(CALLS.get()).isEqualTo(2);
    }

    @Test
    void doesNotRetryBusinessRejection() {
        RESPONSES.add(new StubResponse(422,
                "{\"code\":\"INSUFFICIENT_FUNDS\",\"message\":\"The account does not have enough funds\"}"));

        PaymentResponse payment = paymentService.createPayment(request(), "stub-corr-0002");

        assertThat(payment.status()).isEqualTo(PaymentStatus.REJECTED);
        assertThat(payment.failureReason()).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(CALLS.get()).isEqualTo(1);
    }

    @Test
    void failsAfterAllAttemptsAreUsed() {
        PaymentResponse payment = paymentService.createPayment(request(), "stub-corr-0003");

        assertThat(payment.status()).isEqualTo(PaymentStatus.FAILED);
        assertThat(CALLS.get()).isEqualTo(3);
    }

    private static CreatePaymentRequest request() {
        return new CreatePaymentRequest("12345678901", "10987654321", new BigDecimal("250.00"), "NOK");
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/client/RestClientModeTest.java`

```java
package com.bank.payment.client;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "payment.account-client.type=rest-client")
class RestClientModeTest extends AccountServiceStubSupport {

    @Override
    protected Class<? extends AccountClient> expectedClientType() {
        return RestClientAccountClient.class;
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/client/WebClientModeTest.java`

```java
package com.bank.payment.client;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "payment.account-client.type=web-client")
class WebClientModeTest extends AccountServiceStubSupport {

    @Override
    protected Class<? extends AccountClient> expectedClientType() {
        return WebClientAccountClient.class;
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/client/FeignModeTest.java`

```java
package com.bank.payment.client;

import org.springframework.test.context.TestPropertySource;

@TestPropertySource(properties = "payment.account-client.type=feign")
class FeignModeTest extends AccountServiceStubSupport {

    @Override
    protected Class<? extends AccountClient> expectedClientType() {
        return FeignAccountClient.class;
    }
}
```

**File:** `payment-service/src/test/java/com/bank/payment/client/AccountGatewayCircuitBreakerTest.java`

```java
package com.bank.payment.client;

import com.bank.payment.domain.PaymentStatus;
import com.bank.payment.dto.CreatePaymentRequest;
import com.bank.payment.dto.PaymentResponse;
import com.bank.payment.exception.AccountServiceUnavailableException;
import com.bank.payment.service.PaymentService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest
class AccountGatewayCircuitBreakerTest {

    @MockitoBean
    private AccountClient accountClient;

    @Autowired
    private PaymentService paymentService;

    @Autowired
    private CircuitBreakerRegistry circuitBreakerRegistry;

    @Test
    void opensAfterFiveFailuresAndStopsCallingAccountService() {
        when(accountClient.debit(any(), any(), any()))
                .thenThrow(new AccountServiceUnavailableException("down", null));
        CreatePaymentRequest request =
                new CreatePaymentRequest("12345678901", "10987654321", new BigDecimal("250.00"), "NOK");

        for (int i = 0; i < 6; i++) {
            PaymentResponse payment = paymentService.createPayment(request, "cb-test-0001");
            assertThat(payment.status()).isEqualTo(PaymentStatus.FAILED);
        }

        assertThat(circuitBreakerRegistry.circuitBreaker("accountService").getState())
                .isEqualTo(CircuitBreaker.State.OPEN);
        verify(accountClient, times(5)).debit(any(), any(), any());
    }
}
```

### STEP 5: Line-by-line explanation (new ideas only)

- `PaymentServiceTest.setUp()` – `@InjectMocks` cannot supply a `BigDecimal`, so the test calls the
  constructor itself, which is exactly why constructor injection makes testing easy.
- `@BeforeEach` – Runs before every test method; each test gets a fresh service.
- `verifyNoInteractions(paymentRepository, accountGateway)` – Proves invalid payments cause no
  database or network work.
- `@Import(CorrelationIdProvider.class)` – `@WebMvcTest` does not load `@Component` classes; we add the
  real provider because the controller needs it.
- `header().string("X-Correlation-Id", matchesPattern(...))` – Hamcrest matcher: the unsafe incoming
  value was replaced by a generated UUID.
- `MockRestServiceServer.bindTo(builder).build()` – Replaces the builder's request factory with a mock,
  so the `RestClient` built from that builder never touches the network.
  - `server.expect(requestTo(URL)).andExpect(...)` – What the request must look like.
  - `.andRespond(withStatus(...).contentType(...).body(...))` – The fake response.
  - `server.verify()` – All expected requests happened.
  - `server.reset()` – Clears expectations to start a second scenario.
- This test creates the client with `new`, so there is **no retry proxy**; it tests translation only.
- `AccountServiceStubSupport`:
  - `com.sun.net.httpserver.HttpServer` – A tiny HTTP server included in the JDK. Port `0` means "any
    free port"; `InetAddress.getLoopbackAddress()` listens on 127.0.0.1 only.
  - `RESPONSES` – A queue of prepared responses. When it is empty, the server answers 500.
  - `CALLS` – Counts real HTTP calls, so we can prove how many attempts were made.
  - `@DynamicPropertySource` – Adds properties to the Spring `Environment` **before** the context
    starts: the stub server URL, and a 10 ms backoff to keep the test fast.
  - The `@Test` methods are declared in the abstract class and **inherited**; JUnit runs them for each
    subclass. Each subclass selects a client with `@TestPropertySource`, so each gets its own Spring
    context.
  - `AopUtils.getTargetClass(accountClient)` – The injected bean is a retry **proxy**; this returns
    the class behind it.
  - `failsAfterAllAttemptsAreUsed` – No responses queued → 500 three times → `FAILED`; `CALLS == 3`
    proves `max-attempts: 3`.
- `AccountGatewayCircuitBreakerTest`:
  - `@MockitoBean private AccountClient accountClient;` – Replaces the real client bean, so failures
    are instant and the circuit breaker in `AccountGateway` is real.
  - 6 payments → the first 5 reach the client and fail; the breaker opens; the 6th is rejected by the
    breaker. `verify(accountClient, times(5))` proves the 6th never reached the client.

### STEP 6: Annotations used

`@Test`, `@BeforeEach`, `@ExtendWith`, `@Mock`, `@WebMvcTest`, `@Import`, `@MockitoBean`,
`@Autowired`, `@SpringBootTest`, `@DynamicPropertySource`, `@TestPropertySource`, `@Override`.

### STEP 7: Internals

Spring's test framework caches one application context per unique configuration. Here there are five
contexts: the `@WebMvcTest` slice, three client modes, and the context with the `@MockitoBean`
client.

### STEP 8: Communication

```text
ModeTests → PaymentService → AccountGateway → AccountClient (real, retry proxy) → JDK HttpServer stub
CircuitBreakerTest → PaymentService → AccountGateway (real breaker) → AccountClient (mock)
```

### STEP 9: Execution flow

`mvn test` → Surefire runs every `*Test` class → JUnit → Spring contexts start as needed.

### STEP 10: Expected output

```text
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.client.AccountGatewayCircuitBreakerTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.client.FeignModeTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.client.RestClientAccountClientTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.client.RestClientModeTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.client.WebClientModeTest
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.service.PaymentServiceTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.web.PaymentControllerTest
[INFO] Tests run: 26, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

The order of the classes can differ.

### STEP 11: How to run

```bash
cd payment-service
mvn test
```

### STEP 12: Common mistakes and interview questions

- Testing retries with a unit test that creates the client with `new`: there is no proxy, so no retry.
- Using real ports like 8081 in tests: they clash with running applications. Use port 0.
- *How do you test HTTP clients without the real service?* → `MockRestServiceServer` (RestClient /
  RestTemplate), a stub server (JDK `HttpServer`, WireMock, MockWebServer), or contract tests.

---

## 4.9 Run both services together

### Start

Terminal 1:

```bash
cd account-service
mvn spring-boot:run
```

Terminal 2:

```bash
cd payment-service
mvn spring-boot:run
```

Create the two accounts from Chapter 2, section 2.8 (account-service uses an in-memory database, so
they disappear when it restarts).

### 1. Successful payment → 201

```bash
curl -i -X POST http://localhost:8080/api/payments \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: demo-corr-0001" \
  -d '{"debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK"}'
```

```text
HTTP/1.1 201
Location: http://localhost:8080/api/payments/3f1e9c2a-7b4d-4e8f-9a01-6c2d3e4f5a6b
X-Correlation-Id: demo-corr-0001

{"paymentId":"3f1e9c2a-7b4d-4e8f-9a01-6c2d3e4f5a6b","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK","status":"COMPLETED","failureReason":null,"createdAt":"2026-01-15T10:00:00.100Z","updatedAt":"2026-01-15T10:00:00.250Z"}
```

Logs of **both** services contain `demo-corr-0001`:

```text
payment-service : Payment 3f1e... created as PENDING correlationId=demo-corr-0001
account-service : Debit request received correlationId=demo-corr-0001 paymentId=3f1e...
account-service : Debited account 12345678901 for payment 3f1e...
payment-service : Payment 3f1e... finished with status COMPLETED
```

### 2. Insufficient funds → 422 REJECTED

Use `"amount": 99999.00`:

```json
{"paymentId":"...","status":"REJECTED","failureReason":"INSUFFICIENT_FUNDS", "...": "..."}
```

### 3. Local validation → 422 without calling account-service

`"amount": 200000.00` → `{"code":"AMOUNT_LIMIT_EXCEEDED", ...}`.
Same debtor and creditor → `{"code":"SAME_ACCOUNT", ...}`.

### 4. account-service down → 503 FAILED, then circuit open

Stop account-service (Ctrl+C) and send 6 payments. Each of the first 5 takes about 1.5 s (3 attempts
with 500 ms + 1000 ms backoff), then:

```json
{"paymentId":"...","status":"FAILED","failureReason":"ACCOUNT_SERVICE_UNAVAILABLE", "...": "..."}
```

The 6th returns immediately: the circuit is open.

```bash
curl http://localhost:8080/actuator/circuitbreakers
```

Restart account-service. After 30 s the breaker goes HALF_OPEN, and two successful payments close it.

### 5. Switch the client implementation

```bash
mvn spring-boot:run -Dspring-boot.run.arguments=--payment.account-client.type=feign
mvn spring-boot:run -Dspring-boot.run.arguments=--payment.account-client.type=web-client
```

The API behaves identically. The DEBUG log line (`Feign debit ...`, `WebClient debit ...`) shows which
client runs.

[Next: Chapter 5 – Apache Kafka and Amazon MSK →](05-kafka.md)
