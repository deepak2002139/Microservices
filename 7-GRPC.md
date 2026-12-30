# Chapter 7 – gRPC: Fast Balance Checks Between Services

[← Chapter 6](06-rabbitmq.md) | [Back to README](../README.md) | [Next: Chapter 8 – AWS →](08-aws.md)

REST with JSON (Chapters 2–4) is easy to read, but every call sends text field names and needs manual
mapping. **gRPC** is a remote procedure call framework from Google. You write the API once in a
`.proto` file, a code generator creates Java classes for client and server, and the data travels as
compact binary **Protocol Buffers** over **HTTP/2**.

You build two applications:

| Application | Port | Package | Role |
|-------------|------|---------|------|
| account-grpc-server | 9091 (gRPC) | `com.bank.account` | Implements `AccountBalanceService.GetBalance` |
| payment-grpc-client | 8086 (HTTP) | `com.bank.payment` | REST endpoint `GET /api/balance-checks/{accountNumber}` that calls the gRPC server with a deadline and retries |

---

## 7.1 Theory: how gRPC works

| Term | Meaning |
|------|---------|
| `.proto` file | The **contract**: services, methods (`rpc`) and messages. Both sides generate code from the same file. |
| Protocol Buffers (protobuf) | Binary format. Each field has a **number** (`= 1`); the number, not the name, is sent on the wire. |
| `protoc` | The protobuf compiler. With the `protoc-gen-grpc-java` plugin, it also generates the client stub and server base class. |
| Stub | Generated client class. A **blocking stub** waits for the answer; an async stub uses callbacks. |
| `ImplBase` | Generated abstract server class. You extend it and override each `rpc` method. |
| `StreamObserver` | Object used to send the answer: `onNext(value)`, then `onCompleted()`, or `onError(status)`. |
| Channel | Long-lived HTTP/2 connection (pool) from client to server. Create one, reuse it, shut it down at the end. |
| Status code | gRPC's error codes: `OK`, `INVALID_ARGUMENT`, `NOT_FOUND`, `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, … |
| Deadline | The latest moment by which the call must finish. After it, the call fails with `DEADLINE_EXCEEDED`. |

**Four kinds of methods:** unary (one request, one response – used here), server streaming, client
streaming and bidirectional streaming.

**gRPC vs REST:**

| | REST + JSON | gRPC |
|--|-------------|------|
| Contract | Optional (OpenAPI) | Mandatory (`.proto`) |
| Format | Text JSON | Binary protobuf |
| Transport | HTTP/1.1 or 2 | HTTP/2 only |
| Browser support | Native | Needs gRPC-Web proxy |
| Best for | Public APIs | Internal service-to-service calls with high volume |

**Rules for changing a `.proto` contract without breaking clients:**

1. Never change the **number** or **type** of an existing field.
2. Add new fields with new numbers. Old clients ignore unknown fields.
3. When you delete a field, `reserved` its number so nobody reuses it.
4. Enum value `0` must be an "unspecified" value, because `0` is the default when a field is not set.
5. Put a version in the package name (`bank.account.v1`) and create `v2` for breaking changes.

**Money in protobuf:** protobuf has no decimal type. `double` loses cents (0.1 + 0.2 ≠ 0.3). This
chapter sends the balance as a **string** (`"1500.00"`) and converts it to `BigDecimal`. (Another
option is `int64` minor units: `150000` øre.)

**Spring Boot and gRPC:** Spring Boot has no built-in gRPC server starter in version 3.5. This chapter
uses the official `grpc-java` libraries directly and lets Spring manage the server's start and stop
with `SmartLifecycle`. You then see every moving part. (Community starters and the newer Spring gRPC
project hide the same steps behind auto-configuration.)

---

## 7.2 Example 7.1 – The contract and the server: `account-grpc-server`

### STEP 1: Problem

The payment service must check an account balance many times per second. A JSON REST call works, but
the bank wants a strict, versioned contract and lower overhead between internal services.

### STEP 2: Approach

1. Write `account_balance.proto` with one unary method `GetBalance`.
2. Let Maven generate Java code from it (`protobuf-maven-plugin`).
3. Extend the generated `AccountBalanceServiceImplBase` and answer from an in-memory account store.
4. Return gRPC status `INVALID_ARGUMENT` for a bad account number and `NOT_FOUND` for an unknown one.
5. Start a Netty gRPC server on port 9091 when Spring starts, and stop it gracefully when Spring stops.

### STEP 3: File paths

- `grpc/account-grpc-server/pom.xml`
- `grpc/account-grpc-server/src/main/proto/account_balance.proto`
- `grpc/account-grpc-server/src/main/resources/application.yml`
- `grpc/account-grpc-server/src/main/java/com/bank/account/AccountGrpcServerApplication.java`
- `grpc/account-grpc-server/src/main/java/com/bank/account/config/GrpcServerProperties.java`
- `grpc/account-grpc-server/src/main/java/com/bank/account/store/Account.java`
- `grpc/account-grpc-server/src/main/java/com/bank/account/store/AccountStore.java`
- `grpc/account-grpc-server/src/main/java/com/bank/account/grpc/AccountBalanceGrpcService.java`
- `grpc/account-grpc-server/src/main/java/com/bank/account/grpc/GrpcServerLifecycle.java`

### STEP 4: Complete code

**File:** `grpc/account-grpc-server/pom.xml`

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
    <artifactId>account-grpc-server</artifactId>
    <version>1.0.0</version>
    <name>account-grpc-server</name>
    <description>gRPC server for account balances</description>

    <properties>
        <java.version>21</java.version>
        <grpc.version>1.68.1</grpc.version>
        <protobuf.version>3.25.5</protobuf.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>io.grpc</groupId>
                <artifactId>grpc-bom</artifactId>
                <version>${grpc.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter</artifactId>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-netty-shaded</artifactId>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-protobuf</artifactId>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-stub</artifactId>
        </dependency>
        <dependency>
            <groupId>org.apache.tomcat</groupId>
            <artifactId>annotations-api</artifactId>
            <version>6.0.53</version>
            <scope>provided</scope>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-inprocess</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <extensions>
            <extension>
                <groupId>kr.motd.maven</groupId>
                <artifactId>os-maven-plugin</artifactId>
                <version>1.7.1</version>
            </extension>
        </extensions>
        <plugins>
            <plugin>
                <groupId>org.xolstice.maven.plugins</groupId>
                <artifactId>protobuf-maven-plugin</artifactId>
                <version>0.6.1</version>
                <configuration>
                    <protocArtifact>com.google.protobuf:protoc:${protobuf.version}:exe:${os.detected.classifier}</protocArtifact>
                    <pluginId>grpc-java</pluginId>
                    <pluginArtifact>io.grpc:protoc-gen-grpc-java:${grpc.version}:exe:${os.detected.classifier}</pluginArtifact>
                </configuration>
                <executions>
                    <execution>
                        <goals>
                            <goal>compile</goal>
                            <goal>compile-custom</goal>
                        </goals>
                    </execution>
                </executions>
            </plugin>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**File:** `grpc/account-grpc-server/src/main/proto/account_balance.proto`

```proto
syntax = "proto3";

package bank.account.v1;

option java_multiple_files = true;
option java_package = "com.bank.grpc.account.v1";
option java_outer_classname = "AccountBalanceProto";

service AccountBalanceService {
  rpc GetBalance (GetBalanceRequest) returns (GetBalanceResponse);
}

message GetBalanceRequest {
  string account_number = 1;
}

message GetBalanceResponse {
  string account_number = 1;
  string owner_name = 2;
  string balance = 3;
  string currency = 4;
  AccountStatus status = 5;
}

enum AccountStatus {
  ACCOUNT_STATUS_UNSPECIFIED = 0;
  ACCOUNT_STATUS_ACTIVE = 1;
  ACCOUNT_STATUS_BLOCKED = 2;
}
```

**File:** `grpc/account-grpc-server/src/main/resources/application.yml`

```yaml
spring:
  application:
    name: account-grpc-server
  main:
    keep-alive: true

app:
  grpc:
    server:
      port: ${GRPC_PORT:9091}
      shutdown-grace-period: 10s
```

**File:** `grpc/account-grpc-server/src/main/java/com/bank/account/AccountGrpcServerApplication.java`

```java
package com.bank.account;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class AccountGrpcServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountGrpcServerApplication.class, args);
    }
}
```

**File:** `grpc/account-grpc-server/src/main/java/com/bank/account/config/GrpcServerProperties.java`

```java
package com.bank.account.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "app.grpc.server")
public record GrpcServerProperties(int port, Duration shutdownGracePeriod) {
}
```

**File:** `grpc/account-grpc-server/src/main/java/com/bank/account/store/Account.java`

```java
package com.bank.account.store;

import java.math.BigDecimal;

public record Account(String accountNumber, String ownerName, BigDecimal balance, String currency, boolean blocked) {
}
```

**File:** `grpc/account-grpc-server/src/main/java/com/bank/account/store/AccountStore.java`

```java
package com.bank.account.store;

import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;

@Component
public class AccountStore {

    private final Map<String, Account> accounts = Map.of(
            "12345678901", new Account("12345678901", "Ola Nordmann", new BigDecimal("1500.00"), "NOK", false),
            "10987654321", new Account("10987654321", "Kari Nordmann", new BigDecimal("250.50"), "NOK", true));

    public Optional<Account> findByAccountNumber(String accountNumber) {
        return Optional.ofNullable(accounts.get(accountNumber));
    }
}
```

**File:** `grpc/account-grpc-server/src/main/java/com/bank/account/grpc/AccountBalanceGrpcService.java`

```java
package com.bank.account.grpc;

import com.bank.account.store.Account;
import com.bank.account.store.AccountStore;
import com.bank.grpc.account.v1.AccountBalanceServiceGrpc;
import com.bank.grpc.account.v1.AccountStatus;
import com.bank.grpc.account.v1.GetBalanceRequest;
import com.bank.grpc.account.v1.GetBalanceResponse;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.regex.Pattern;

@Component
public class AccountBalanceGrpcService extends AccountBalanceServiceGrpc.AccountBalanceServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(AccountBalanceGrpcService.class);
    private static final Pattern ACCOUNT_NUMBER = Pattern.compile("^\\d{11}$");

    private final AccountStore accountStore;

    public AccountBalanceGrpcService(AccountStore accountStore) {
        this.accountStore = accountStore;
    }

    @Override
    public void getBalance(GetBalanceRequest request, StreamObserver<GetBalanceResponse> responseObserver) {
        String accountNumber = request.getAccountNumber();
        log.info("GetBalance request received");

        if (!ACCOUNT_NUMBER.matcher(accountNumber).matches()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("account_number must be exactly 11 digits")
                    .asRuntimeException());
            return;
        }

        Optional<Account> found = accountStore.findByAccountNumber(accountNumber);
        if (found.isEmpty()) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("Account " + accountNumber + " was not found")
                    .asRuntimeException());
            return;
        }

        Account account = found.get();
        GetBalanceResponse response = GetBalanceResponse.newBuilder()
                .setAccountNumber(account.accountNumber())
                .setOwnerName(account.ownerName())
                .setBalance(account.balance().toPlainString())
                .setCurrency(account.currency())
                .setStatus(account.blocked() ? AccountStatus.ACCOUNT_STATUS_BLOCKED : AccountStatus.ACCOUNT_STATUS_ACTIVE)
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
```

**File:** `grpc/account-grpc-server/src/main/java/com/bank/account/grpc/GrpcServerLifecycle.java`

```java
package com.bank.account.grpc;

import com.bank.account.config.GrpcServerProperties;
import io.grpc.BindableService;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class GrpcServerLifecycle implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(GrpcServerLifecycle.class);

    private final GrpcServerProperties properties;
    private final List<BindableService> services;
    private volatile Server server;

    public GrpcServerLifecycle(GrpcServerProperties properties, List<BindableService> services) {
        this.properties = properties;
        this.services = services;
    }

    @Override
    public void start() {
        ServerBuilder<?> builder = ServerBuilder.forPort(properties.port());
        services.forEach(builder::addService);
        try {
            server = builder.build().start();
        } catch (IOException e) {
            throw new IllegalStateException("Could not start gRPC server on port " + properties.port(), e);
        }
        log.info("gRPC server started on port {} with {} service(s)", server.getPort(), services.size());
    }

    @Override
    public void stop() {
        Server current = server;
        if (current == null) {
            return;
        }
        current.shutdown();
        try {
            if (!current.awaitTermination(properties.shutdownGracePeriod().toMillis(), TimeUnit.MILLISECONDS)) {
                current.shutdownNow();
            }
        } catch (InterruptedException e) {
            current.shutdownNow();
            Thread.currentThread().interrupt();
        }
        server = null;
        log.info("gRPC server stopped");
    }

    @Override
    public boolean isRunning() {
        Server current = server;
        return current != null && !current.isShutdown();
    }

    public int getPort() {
        Server current = server;
        if (current == null) {
            throw new IllegalStateException("gRPC server is not running");
        }
        return current.getPort();
    }
}
```

### STEP 5: Line-by-line explanation

**pom.xml**

- `spring-boot-starter` – Core Spring Boot (context, auto-configuration, logging, YAML). **No** web
  starter: this application has no HTTP endpoints; gRPC brings its own server.
- `grpc.version` / `protobuf.version` – One place for the versions. `protoc` 3.25.5 matches the
  `protobuf-java` runtime that `grpc-protobuf` 1.68.1 brings in; generated code and runtime must match.
- `grpc-bom` with `<scope>import</scope>` – A "bill of materials": it fixes the versions of all
  `io.grpc` artifacts, so the dependencies below need no `<version>`.
- `grpc-netty-shaded` – The transport: an HTTP/2 server and client built on Netty. "Shaded" means
  Netty is renamed inside the jar, so it cannot clash with another Netty version.
- `grpc-protobuf` – Glue between gRPC and protobuf messages (marshalling).
- `grpc-stub` – Base classes for stubs and `StreamObserver`.
- `annotations-api` (`provided`) – The generated code uses `@javax.annotation.Generated`. Java 9+ no
  longer contains it, so this small jar provides it at compile time only.
- `grpc-inprocess` (`test`) – An in-memory transport for fast tests without network ports.
- `os-maven-plugin` extension – Detects your OS and sets `${os.detected.classifier}` (for example
  `windows-x86_64`), so Maven downloads the right native `protoc` program.
- `protobuf-maven-plugin` – Runs `protoc` on `src/main/proto/*.proto` during `generate-sources`.
  - `protocArtifact` – Which `protoc` to download.
  - `pluginId` / `pluginArtifact` – The gRPC code generator plugin.
  - Goal `compile` – Generates the **message** classes (`GetBalanceRequest`, …).
  - Goal `compile-custom` – Generates the **service** class `AccountBalanceServiceGrpc`.
  - The output goes to `target/generated-sources/protobuf` and is compiled automatically.

**account_balance.proto**

- `syntax = "proto3";` – Version 3 of the protobuf language. Fields are optional; unset fields have
  defaults (`""`, `0`, first enum value).
- `package bank.account.v1;` – The protobuf namespace. The full service name becomes
  `bank.account.v1.AccountBalanceService` (used later in the client retry config).
- `java_multiple_files = true` – One Java file per message instead of one big outer class.
- `java_package` – Java package of the generated code.
- `java_outer_classname` – Name of the class that holds the file descriptor.
- `service AccountBalanceService { rpc GetBalance (...) returns (...); }` – One unary method.
- `string account_number = 1;` – Field name in snake_case (protobuf style); the generator creates
  `getAccountNumber()` / `setAccountNumber()`. `1` is the field number on the wire.
- `string balance = 3;` – Money as text to keep exact decimals.
- `enum AccountStatus` – Value `0` is `UNSPECIFIED`; enum values are prefixed with the enum name
  because protobuf enum values share one namespace inside the package.

**Generated classes (you do not write them):**

| Class | Use |
|-------|-----|
| `GetBalanceRequest`, `GetBalanceResponse` | Immutable messages; create them with `newBuilder()...build()` |
| `AccountStatus` | Java enum (plus `UNRECOGNIZED` for unknown numbers) |
| `AccountBalanceServiceGrpc.AccountBalanceServiceImplBase` | Server base class |
| `AccountBalanceServiceGrpc.newBlockingStub(channel)` | Client blocking stub factory |

**application.yml**

- `spring.main.keep-alive: true` – Netty's gRPC threads are **daemon** threads; they do not keep the
  JVM alive. Without a web server, `main` would return and the JVM would exit right after start. This
  Spring Boot property (3.2+) starts one non-daemon thread that keeps the process running until the
  context closes.
- `app.grpc.server.port: ${GRPC_PORT:9091}` – Port from the environment variable `GRPC_PORT`, default
  9091.
- `shutdown-grace-period: 10s` – How long running calls may finish during shutdown.

**AccountGrpcServerApplication**

- `@SpringBootApplication` – Configuration + auto-configuration + component scan of `com.bank.account`.
- `@ConfigurationPropertiesScan` – Finds `@ConfigurationProperties` classes (our record) and registers
  them as beans.

**GrpcServerProperties**

- A record bound to `app.grpc.server.*`. Spring converts `9091` to `int` and `10s` to `Duration`.
  Relaxed binding maps `shutdown-grace-period` to `shutdownGracePeriod`.

**Account / AccountStore**

- `Account` – An immutable record. `blocked` marks a blocked account.
- `AccountStore` – `@Component` with an immutable `Map.of(...)` of two demo accounts. In a real system
  this would be the JPA repository from Chapter 2. `findByAccountNumber` returns `Optional`, so the
  caller must handle "not found".

**AccountBalanceGrpcService**

- `extends AccountBalanceServiceGrpc.AccountBalanceServiceImplBase` – The generated base class. If you
  do not override a method, the base class answers `UNIMPLEMENTED`.
- `@Component` – Spring creates it and injects `AccountStore`. The base class implements
  `BindableService`, so `GrpcServerLifecycle` finds it in the `List<BindableService>`.
- `ACCOUNT_NUMBER = Pattern.compile("^\\d{11}$")` – Compiled once; exactly 11 digits.
- `getBalance(GetBalanceRequest request, StreamObserver<GetBalanceResponse> responseObserver)` –
  `request` is the decoded message; `responseObserver` is where you write the answer. The method
  returns `void`: the answer goes through the observer.
- `log.info("GetBalance request received")` – The account number is **not** logged (personal data).
- `Status.INVALID_ARGUMENT.withDescription(...).asRuntimeException()` – Builds a
  `StatusRuntimeException`. `onError(...)` sends the status to the client and **ends** the call.
- `return;` after `onError` – Mandatory. Calling `onNext` after `onError` throws
  `IllegalStateException`.
- `Status.NOT_FOUND` – The account does not exist.
- `GetBalanceResponse.newBuilder()...build()` – Builder pattern; messages are immutable.
- `account.balance().toPlainString()` – `1500.00` without scientific notation (never `1.5E+3`).
- `onNext(response)` then `onCompleted()` – Unary rule: exactly one `onNext`, then `onCompleted`.

**GrpcServerLifecycle**

- `implements SmartLifecycle` – Spring calls `start()` after **all** beans are created and `stop()`
  when the context closes (Ctrl+C, SIGTERM, test end). `SmartLifecycle` starts automatically
  (`isAutoStartup()` is `true` by default).
- `List<BindableService> services` – Spring injects **every** bean of type `BindableService`. Add a
  new gRPC service class and it is registered automatically.
- `volatile Server server` – Written by the start thread, read by the stop thread; `volatile` makes
  the change visible.
- `ServerBuilder.forPort(port)` – Finds the transport on the classpath (`grpc-netty-shaded`).
- `services.forEach(builder::addService)` – Registers each service.
- `builder.build().start()` – Binds the port. If the port is taken, `IOException` → we wrap it in
  `IllegalStateException`, so Spring startup fails with a clear message.
- `server.getPort()` – The real port. With `port: 0`, the OS picks a free port (used by tests).
- `stop()`:
  - `shutdown()` – Stop accepting new calls; let running calls finish.
  - `awaitTermination(grace)` – Wait up to 10 s.
  - `shutdownNow()` – Cancel calls that are still running.
  - `InterruptedException` – Cancel and restore the interrupt flag (`Thread.currentThread().interrupt()`).
- `isRunning()` – Spring calls `stop()` only when this returns `true`.
- `getPort()` – Helper for tests.

### STEP 6: Annotations used

`@SpringBootApplication`, `@ConfigurationPropertiesScan`, `@ConfigurationProperties`, `@Component`,
`@Override`. See [Chapter 10](10-annotations-reference.md) for the full 8-point explanations.

### STEP 7: Spring Boot internals

1. `SpringApplication.run` creates the context. No servlet classes are on the classpath, so Boot
   creates a plain (non-web) context.
2. `@ConfigurationPropertiesScan` registers `GrpcServerProperties`; the binder fills it from YAML.
3. Component scan creates `AccountStore`, `AccountBalanceGrpcService` and `GrpcServerLifecycle`
   (constructor injection).
4. After all singletons exist, the `DefaultLifecycleProcessor` calls `start()` on every
   `SmartLifecycle` bean → the gRPC server binds port 9091.
5. `spring.main.keep-alive` keeps the JVM alive.
6. On shutdown, the lifecycle processor calls `stop()` first (reverse phase order), then beans are
   destroyed.

### STEP 8: Communication

The client opens an HTTP/2 connection to `localhost:9091` and sends a POST to the path
`/bank.account.v1.AccountBalanceService/GetBalance` with a binary protobuf body. The answer is a binary
body plus **trailers** that contain `grpc-status` (0 = OK, 5 = NOT_FOUND, 3 = INVALID_ARGUMENT, …) and
`grpc-message` (the description).

### STEP 9: Execution flow

```text
client stub ──HTTP/2──> Netty server ──> AccountBalanceGrpcService.getBalance
                                            ├─ invalid number → onError(INVALID_ARGUMENT)
                                            ├─ unknown        → onError(NOT_FOUND)
                                            └─ found          → onNext(response) + onCompleted()
```

### STEP 10: Sample input and output

Start:

```bash
cd grpc/account-grpc-server
mvn spring-boot:run
```

```text
INFO  c.b.account.grpc.GrpcServerLifecycle : gRPC server started on port 9091 with 1 service(s)
```

Optional manual call with the free tool `grpcurl` (the server has no reflection service, so pass the
proto file):

```bash
grpcurl -plaintext -import-path src/main/proto -proto account_balance.proto \
  -d '{"account_number":"12345678901"}' localhost:9091 bank.account.v1.AccountBalanceService/GetBalance
```

```json
{
  "accountNumber": "12345678901",
  "ownerName": "Ola Nordmann",
  "balance": "1500.00",
  "currency": "NOK",
  "status": "ACCOUNT_STATUS_ACTIVE"
}
```

With `"account_number":"00000000000"`:

```text
ERROR:
  Code: NotFound
  Message: Account 00000000000 was not found
```

### STEP 11: Testing

See section 7.4 (in-process tests and a full Spring Boot test on a random port).

### STEP 12: Common mistakes and interview questions

| Mistake | Result | Fix |
|---------|--------|-----|
| No `os-maven-plugin` extension | `${os.detected.classifier}` is unresolved; build fails | Add it under `<extensions>` |
| `protoc` version ≠ `protobuf-java` version | Compile errors in generated code | Keep them equal |
| `onNext` after `onError` | `IllegalStateException` | `return` after `onError` |
| Forgetting `onCompleted()` | Client waits until its deadline | Always complete |
| Throwing a normal exception from the method | Client gets `UNKNOWN` without details | Use `onError(Status....asRuntimeException())` |
| No `keep-alive` and no web server | Application exits right after start | `spring.main.keep-alive: true` |
| Money as `double` | Rounding errors | `string` or `int64` minor units |

**Interview questions**

1. *Why HTTP/2?* – Multiplexing many calls over one connection, header compression, streaming.
2. *How do you evolve a proto?* – Add fields with new numbers; never reuse or change numbers;
   `reserved` removed numbers.
3. *Which status for "account does not exist"?* – `NOT_FOUND`. For bad input: `INVALID_ARGUMENT`.
4. *Why `SmartLifecycle` and not `@PostConstruct`?* – `start()` runs after the whole context is ready,
   and `stop()` is called in order at shutdown.

---

## 7.3 Example 7.2 – The client: `payment-grpc-client`

### STEP 1: Problem

The payment service exposes a REST endpoint for a balance check, and internally calls the account
service over gRPC. It must never hang (deadline), must survive short network errors (retry), and must
turn gRPC status codes into correct HTTP answers.

### STEP 2: Approach

1. Copy the **same** `.proto` file into the client project and generate the stub.
2. Create **one** `ManagedChannel` bean with plaintext (local only), a retry service config and
   `enableRetry()`.
3. Create a blocking stub bean from the channel.
4. In `AccountBalanceClient`, set a **new** 2-second deadline on **every** call.
5. Map status codes: `NOT_FOUND` → 404, `INVALID_ARGUMENT` → 400, `UNAVAILABLE`/`DEADLINE_EXCEEDED`
   → 503, others → 502.

### STEP 3: File paths

- `grpc/payment-grpc-client/pom.xml`
- `grpc/payment-grpc-client/src/main/proto/account_balance.proto`
- `grpc/payment-grpc-client/src/main/resources/application.yml`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/PaymentGrpcClientApplication.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/config/AccountGrpcProperties.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/config/GrpcClientConfig.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/dto/AccountBalance.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/exception/AccountLookupException.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/exception/ApiError.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/client/AccountBalanceClient.java`
- `grpc/payment-grpc-client/src/main/java/com/bank/payment/controller/BalanceCheckController.java`

### STEP 4: Complete code

**File:** `grpc/payment-grpc-client/pom.xml`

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
    <artifactId>payment-grpc-client</artifactId>
    <version>1.0.0</version>
    <name>payment-grpc-client</name>
    <description>REST service that calls the account gRPC service</description>

    <properties>
        <java.version>21</java.version>
        <grpc.version>1.68.1</grpc.version>
        <protobuf.version>3.25.5</protobuf.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>io.grpc</groupId>
                <artifactId>grpc-bom</artifactId>
                <version>${grpc.version}</version>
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
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-netty-shaded</artifactId>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-protobuf</artifactId>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-stub</artifactId>
        </dependency>
        <dependency>
            <groupId>org.apache.tomcat</groupId>
            <artifactId>annotations-api</artifactId>
            <version>6.0.53</version>
            <scope>provided</scope>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.grpc</groupId>
            <artifactId>grpc-inprocess</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <extensions>
            <extension>
                <groupId>kr.motd.maven</groupId>
                <artifactId>os-maven-plugin</artifactId>
                <version>1.7.1</version>
            </extension>
        </extensions>
        <plugins>
            <plugin>
                <groupId>org.xolstice.maven.plugins</groupId>
                <artifactId>protobuf-maven-plugin</artifactId>
                <version>0.6.1</version>
                <configuration>
                    <protocArtifact>com.google.protobuf:protoc:${protobuf.version}:exe:${os.detected.classifier}</protocArtifact>
                    <pluginId>grpc-java</pluginId>
                    <pluginArtifact>io.grpc:protoc-gen-grpc-java:${grpc.version}:exe:${os.detected.classifier}</pluginArtifact>
                </configuration>
                <executions>
                    <execution>
                        <goals>
                            <goal>compile</goal>
                            <goal>compile-custom</goal>
                        </goals>
                    </execution>
                </executions>
            </plugin>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

**File:** `grpc/payment-grpc-client/src/main/proto/account_balance.proto`

```proto
syntax = "proto3";

package bank.account.v1;

option java_multiple_files = true;
option java_package = "com.bank.grpc.account.v1";
option java_outer_classname = "AccountBalanceProto";

service AccountBalanceService {
  rpc GetBalance (GetBalanceRequest) returns (GetBalanceResponse);
}

message GetBalanceRequest {
  string account_number = 1;
}

message GetBalanceResponse {
  string account_number = 1;
  string owner_name = 2;
  string balance = 3;
  string currency = 4;
  AccountStatus status = 5;
}

enum AccountStatus {
  ACCOUNT_STATUS_UNSPECIFIED = 0;
  ACCOUNT_STATUS_ACTIVE = 1;
  ACCOUNT_STATUS_BLOCKED = 2;
}
```

**File:** `grpc/payment-grpc-client/src/main/resources/application.yml`

```yaml
server:
  port: 8086

spring:
  application:
    name: payment-grpc-client

app:
  grpc:
    account-service:
      host: ${ACCOUNT_GRPC_HOST:localhost}
      port: ${ACCOUNT_GRPC_PORT:9091}
      deadline: 2s
      max-attempts: 3

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/PaymentGrpcClientApplication.java`

```java
package com.bank.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class PaymentGrpcClientApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentGrpcClientApplication.class, args);
    }
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/config/AccountGrpcProperties.java`

```java
package com.bank.payment.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "app.grpc.account-service")
public record AccountGrpcProperties(String host, int port, Duration deadline, int maxAttempts) {
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/config/GrpcClientConfig.java`

```java
package com.bank.payment.config;

import com.bank.grpc.account.v1.AccountBalanceServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Map;

@Configuration
public class GrpcClientConfig {

    public static final String ACCOUNT_SERVICE_NAME = "bank.account.v1.AccountBalanceService";

    @Bean(destroyMethod = "shutdown")
    public ManagedChannel accountServiceChannel(AccountGrpcProperties properties) {
        return ManagedChannelBuilder.forAddress(properties.host(), properties.port())
                .usePlaintext()
                .defaultServiceConfig(retryServiceConfig(properties.maxAttempts()))
                .enableRetry()
                .build();
    }

    @Bean
    public AccountBalanceServiceGrpc.AccountBalanceServiceBlockingStub accountBalanceStub(ManagedChannel accountServiceChannel) {
        return AccountBalanceServiceGrpc.newBlockingStub(accountServiceChannel);
    }

    public static Map<String, Object> retryServiceConfig(int maxAttempts) {
        Map<String, Object> retryPolicy = Map.of(
                "maxAttempts", (double) maxAttempts,
                "initialBackoff", "0.2s",
                "maxBackoff", "1s",
                "backoffMultiplier", 2.0,
                "retryableStatusCodes", List.of("UNAVAILABLE"));
        Map<String, Object> methodConfig = Map.of(
                "name", List.of(Map.of("service", ACCOUNT_SERVICE_NAME)),
                "retryPolicy", retryPolicy);
        return Map.of("methodConfig", List.of(methodConfig));
    }
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/dto/AccountBalance.java`

```java
package com.bank.payment.dto;

import java.math.BigDecimal;

public record AccountBalance(String accountNumber, String ownerName, BigDecimal balance, String currency, String status) {
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/exception/AccountLookupException.java`

```java
package com.bank.payment.exception;

import org.springframework.http.HttpStatus;

public class AccountLookupException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public AccountLookupException(HttpStatus status, String code, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
        this.code = code;
    }

    public HttpStatus getStatus() {
        return status;
    }

    public String getCode() {
        return code;
    }
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/exception/ApiError.java`

```java
package com.bank.payment.exception;

import java.time.Instant;

public record ApiError(Instant timestamp, int status, String code, String message, String path) {
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`

```java
package com.bank.payment.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Instant;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(AccountLookupException.class)
    public ResponseEntity<ApiError> handleAccountLookup(AccountLookupException ex, HttpServletRequest request) {
        ApiError body = new ApiError(Instant.now(), ex.getStatus().value(), ex.getCode(), ex.getMessage(),
                request.getRequestURI());
        return ResponseEntity.status(ex.getStatus()).body(body);
    }
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/client/AccountBalanceClient.java`

```java
package com.bank.payment.client;

import com.bank.grpc.account.v1.AccountBalanceServiceGrpc;
import com.bank.grpc.account.v1.GetBalanceRequest;
import com.bank.grpc.account.v1.GetBalanceResponse;
import com.bank.payment.config.AccountGrpcProperties;
import com.bank.payment.dto.AccountBalance;
import com.bank.payment.exception.AccountLookupException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

@Component
public class AccountBalanceClient {

    private static final Logger log = LoggerFactory.getLogger(AccountBalanceClient.class);

    private final AccountBalanceServiceGrpc.AccountBalanceServiceBlockingStub stub;
    private final Duration deadline;

    public AccountBalanceClient(AccountBalanceServiceGrpc.AccountBalanceServiceBlockingStub stub,
                                AccountGrpcProperties properties) {
        this.stub = stub;
        this.deadline = properties.deadline();
    }

    public AccountBalance getBalance(String accountNumber) {
        GetBalanceRequest request = GetBalanceRequest.newBuilder()
                .setAccountNumber(accountNumber)
                .build();
        try {
            GetBalanceResponse response = stub
                    .withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)
                    .getBalance(request);
            return new AccountBalance(
                    response.getAccountNumber(),
                    response.getOwnerName(),
                    new BigDecimal(response.getBalance()),
                    response.getCurrency(),
                    response.getStatus().name().replace("ACCOUNT_STATUS_", ""));
        } catch (StatusRuntimeException e) {
            throw toLookupException(accountNumber, e);
        }
    }

    private AccountLookupException toLookupException(String accountNumber, StatusRuntimeException e) {
        Status.Code code = e.getStatus().getCode();
        log.warn("GetBalance failed with gRPC status {}", code);
        return switch (code) {
            case NOT_FOUND -> new AccountLookupException(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND",
                    "Account " + accountNumber + " was not found", e);
            case INVALID_ARGUMENT -> new AccountLookupException(HttpStatus.BAD_REQUEST, "INVALID_ACCOUNT_NUMBER",
                    "Account number must be exactly 11 digits", e);
            case UNAVAILABLE, DEADLINE_EXCEEDED -> new AccountLookupException(HttpStatus.SERVICE_UNAVAILABLE,
                    "ACCOUNT_SERVICE_UNAVAILABLE", "Account service did not answer (" + code + ")", e);
            default -> new AccountLookupException(HttpStatus.BAD_GATEWAY, "ACCOUNT_SERVICE_ERROR",
                    "Account service failed (" + code + ")", e);
        };
    }
}
```

**File:** `grpc/payment-grpc-client/src/main/java/com/bank/payment/controller/BalanceCheckController.java`

```java
package com.bank.payment.controller;

import com.bank.payment.client.AccountBalanceClient;
import com.bank.payment.dto.AccountBalance;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/balance-checks")
public class BalanceCheckController {

    private final AccountBalanceClient accountBalanceClient;

    public BalanceCheckController(AccountBalanceClient accountBalanceClient) {
        this.accountBalanceClient = accountBalanceClient;
    }

    @GetMapping("/{accountNumber}")
    public AccountBalance check(@PathVariable String accountNumber) {
        return accountBalanceClient.getBalance(accountNumber);
    }
}
```

### STEP 5: Line-by-line explanation

**pom.xml** – Same gRPC setup as the server, plus `spring-boot-starter-web` (REST endpoint on
Tomcat) and `actuator` (`/actuator/health`).

**account_balance.proto** – An exact copy of the server's file. In a real company you publish the
proto (or the generated classes) as a shared Maven artifact, so both sides always use the same
version.

**application.yml**

- `server.port: 8086` – HTTP port of this client service.
- `host` / `port` – Where the gRPC server runs; can be overridden with `ACCOUNT_GRPC_HOST`/`PORT`
  (for example in Docker or Kubernetes).
- `deadline: 2s` – Maximum time for one balance check, **including** all retries.
- `max-attempts: 3` – First try + 2 retries.

**AccountGrpcProperties** – Record bound to `app.grpc.account-service.*`; `max-attempts` →
`maxAttempts`, `2s` → `Duration`.

**GrpcClientConfig**

- `@Configuration` – A class with `@Bean` methods.
- `@Bean(destroyMethod = "shutdown")` – When the context closes, Spring calls
  `channel.shutdown()`, which closes connections cleanly.
- `ManagedChannelBuilder.forAddress(host, port)` – Uses the Netty transport. The channel connects
  **lazily**: nothing happens on the network until the first call.
- `.usePlaintext()` – No TLS. Only for local development. In production use TLS (remove this line and
  configure certificates) or a service mesh with mTLS.
- `.defaultServiceConfig(map)` – A service config written as a Java `Map` (it has the same shape as
  gRPC's JSON service config). **Numbers must be `Double`** – that is why `(double) maxAttempts` and
  `2.0` are used. Durations are strings like `"0.2s"`.
- `retryPolicy`:
  - `maxAttempts` – total attempts (3).
  - `initialBackoff` / `maxBackoff` / `backoffMultiplier` – Wait a random time up to 0.2 s, then up
    to 0.4 s, … but never more than 1 s.
  - `retryableStatusCodes: ["UNAVAILABLE"]` – Retry only when the server could not be reached or was
    restarting. **Never** retry `INVALID_ARGUMENT` or `NOT_FOUND` – the answer would be the same.
    `DEADLINE_EXCEEDED` is also not retried: the time budget is used up.
- `"name": [{"service": "bank.account.v1.AccountBalanceService"}]` – The policy applies to all
  methods of this service (full protobuf name, not the Java name).
- `.enableRetry()` – Turns retries on for this channel.
- `accountBalanceStub(ManagedChannel accountServiceChannel)` – A stub is cheap and thread-safe; one
  bean is shared by all requests.
- `public static Map<String, Object> retryServiceConfig(...)` – `static` so tests can build an
  in-process channel with exactly the same retry rules.

**AccountBalance** – The REST response body; `balance` is `BigDecimal`, `status` is `"ACTIVE"` or
`"BLOCKED"`.

**AccountLookupException** – One exception that carries the HTTP status and an error code. It extends
`RuntimeException` so it can pass through the controller without `throws`.

**ApiError / GlobalExceptionHandler**

- `@RestControllerAdvice` – Applies to all controllers; return values are written as JSON.
- `@ExceptionHandler(AccountLookupException.class)` – Called when that exception leaves a controller.
- `ResponseEntity.status(ex.getStatus()).body(body)` – Uses the status chosen by the client class.
- `request.getRequestURI()` – Path for the error body, for example `/api/balance-checks/00000000000`.

**AccountBalanceClient**

- Constructor – Receives the stub bean and the properties (constructor injection, one constructor, so
  no `@Autowired` is needed).
- `stub.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)` – Returns a **new** stub with a
  deadline of *now + 2 s*. This must be done **per call**: a deadline is a fixed point in time, so a
  stub bean created with a deadline at startup would make every call fail 2 seconds after start.
- `.getBalance(request)` – Blocking call: the Tomcat thread waits for the answer.
- `new BigDecimal(response.getBalance())` – Exact money from the string.
- `response.getStatus().name().replace("ACCOUNT_STATUS_", "")` – `ACCOUNT_STATUS_ACTIVE` → `ACTIVE`.
- `catch (StatusRuntimeException e)` – Every gRPC failure arrives as this exception; the status is in
  `e.getStatus()`.
- `switch (code)` – A switch **expression** that returns an exception:
  - `NOT_FOUND` → 404 `ACCOUNT_NOT_FOUND`.
  - `INVALID_ARGUMENT` → 400 `INVALID_ACCOUNT_NUMBER`.
  - `UNAVAILABLE`, `DEADLINE_EXCEEDED` → 503: the dependency is down or slow; the caller may retry
    later.
  - `default` → 502 Bad Gateway: the dependency answered with an unexpected error.
- The server's description text is **not** copied into the response: internal messages should not
  leak to external callers.

**BalanceCheckController**

- `@RestController` + `@RequestMapping("/api/balance-checks")` – JSON controller with a base path.
- `@GetMapping("/{accountNumber}")` + `@PathVariable String accountNumber` – Reads the number from the
  URL. Validation is done by the gRPC server (`INVALID_ARGUMENT` → 400).

### STEP 6: Annotations used

`@SpringBootApplication`, `@ConfigurationPropertiesScan`, `@ConfigurationProperties`,
`@Configuration`, `@Bean`, `@Component`, `@RestController`, `@RequestMapping`, `@GetMapping`,
`@PathVariable`, `@RestControllerAdvice`, `@ExceptionHandler`. See
[Chapter 10](10-annotations-reference.md).

### STEP 7: Spring Boot internals

1. Boot sees Tomcat on the classpath → servlet web application on port 8086.
2. `GrpcClientConfig` creates the channel (not yet connected) and the stub.
3. `AccountBalanceClient` gets the stub injected; the controller gets the client.
4. On the first request, the channel resolves `localhost`, opens a TCP + HTTP/2 connection and keeps it
   for later calls.
5. On shutdown, Spring calls `shutdown()` on the channel.

### STEP 8: Communication

```text
curl ──HTTP/1.1 JSON──> payment-grpc-client:8086 ──HTTP/2 protobuf──> account-grpc-server:9091
```

### STEP 9: Execution flow (server down)

1. `GET /api/balance-checks/12345678901`.
2. Attempt 1 → connection refused → `UNAVAILABLE`.
3. The channel waits a random time up to 0.2 s → attempt 2 → `UNAVAILABLE`.
4. Waits up to 0.4 s → attempt 3 → `UNAVAILABLE`. No attempts left.
5. `StatusRuntimeException(UNAVAILABLE)` → `AccountLookupException(503)` → JSON error.

### STEP 10: Sample input and output

Start the server (7.2), then the client:

```bash
cd grpc/payment-grpc-client
mvn spring-boot:run
```

```bash
curl -i http://localhost:8086/api/balance-checks/12345678901
```

```text
HTTP/1.1 200
Content-Type: application/json

{"accountNumber":"12345678901","ownerName":"Ola Nordmann","balance":1500.00,"currency":"NOK","status":"ACTIVE"}
```

```bash
curl -i http://localhost:8086/api/balance-checks/00000000000
```

```text
HTTP/1.1 404
{"timestamp":"2026-12-29T10:15:30.123Z","status":404,"code":"ACCOUNT_NOT_FOUND","message":"Account 00000000000 was not found","path":"/api/balance-checks/00000000000"}
```

```bash
curl -i http://localhost:8086/api/balance-checks/123
```

```text
HTTP/1.1 400
{"timestamp":"2026-12-29T10:15:31.456Z","status":400,"code":"INVALID_ACCOUNT_NUMBER","message":"Account number must be exactly 11 digits","path":"/api/balance-checks/123"}
```

Stop the server (Ctrl+C) and call again:

```text
HTTP/1.1 503
{"timestamp":"2026-12-29T10:16:02.789Z","status":503,"code":"ACCOUNT_SERVICE_UNAVAILABLE","message":"Account service did not answer (UNAVAILABLE)","path":"/api/balance-checks/12345678901"}
```

> **PowerShell users:** use `curl.exe -i http://localhost:8086/api/balance-checks/12345678901`.

### STEP 11: Testing

See section 7.4.

### STEP 12: Common mistakes and interview questions

| Mistake | Result | Fix |
|---------|--------|-----|
| New channel per request | Slow (new TCP + HTTP/2 every time), thread and socket leaks | One channel bean |
| Deadline set once on the stub bean | All calls fail after the first 2 s of uptime | `withDeadlineAfter` per call |
| No deadline at all | A slow server blocks Tomcat threads forever | Always set a deadline |
| Integers in the service config map | `ClassCastException`/ignored config | Use `Double` values |
| Retrying `INVALID_ARGUMENT` | Wasted calls | Retry only transient codes |
| `usePlaintext()` in production | Data visible on the network | TLS / mTLS |

**Interview questions**

1. *What is the difference between a timeout and a deadline?* – A timeout is a duration for one step;
   a deadline is an absolute time that is **propagated** to the server and covers all retries.
2. *Why is `UNAVAILABLE` safe to retry but `INTERNAL` usually not?* – `UNAVAILABLE` usually means the
   request did not reach the server logic; `INTERNAL` may mean it ran partly.
3. *Blocking vs async stubs?* – Blocking stubs are simple and fine on a thread-per-request server;
   async/future stubs fit reactive code or fan-out to many services.

---

## 7.4 Example 7.3 – Testing gRPC without a network

### STEP 1: Problem

Tests must cover success, every status mapping, retries and deadlines – fast, and without starting
real servers on fixed ports.

### STEP 2: Approach

- **Server:** call the real service through an **in-process** server and channel; plus one
  `@SpringBootTest` that starts the Netty server on a random port (`port=0`) and calls it.
- **Client:** run a **fake** server implementation in-process that can fail on purpose. Build the
  channel with the same `retryServiceConfig`.
- **Controller:** `@WebMvcTest` with a mocked `AccountBalanceClient`.

### STEP 3: File paths

- `grpc/account-grpc-server/src/test/java/com/bank/account/grpc/AccountBalanceGrpcServiceTest.java`
- `grpc/account-grpc-server/src/test/java/com/bank/account/AccountGrpcServerApplicationTest.java`
- `grpc/payment-grpc-client/src/test/java/com/bank/payment/client/AccountBalanceClientTest.java`
- `grpc/payment-grpc-client/src/test/java/com/bank/payment/controller/BalanceCheckControllerTest.java`
- `grpc/payment-grpc-client/src/test/java/com/bank/payment/PaymentGrpcClientApplicationTest.java`

### STEP 4: Complete code

**File:** `grpc/account-grpc-server/src/test/java/com/bank/account/grpc/AccountBalanceGrpcServiceTest.java`

```java
package com.bank.account.grpc;

import com.bank.account.store.AccountStore;
import com.bank.grpc.account.v1.AccountBalanceServiceGrpc;
import com.bank.grpc.account.v1.AccountStatus;
import com.bank.grpc.account.v1.GetBalanceRequest;
import com.bank.grpc.account.v1.GetBalanceResponse;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AccountBalanceGrpcServiceTest {

    private Server server;
    private ManagedChannel channel;
    private AccountBalanceServiceGrpc.AccountBalanceServiceBlockingStub stub;

    @BeforeEach
    void setUp() throws IOException {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(new AccountBalanceGrpcService(new AccountStore()))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        stub = AccountBalanceServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Test
    void returnsBalanceOfActiveAccount() {
        GetBalanceResponse response = stub.getBalance(request("12345678901"));

        assertThat(response.getOwnerName()).isEqualTo("Ola Nordmann");
        assertThat(response.getBalance()).isEqualTo("1500.00");
        assertThat(response.getCurrency()).isEqualTo("NOK");
        assertThat(response.getStatus()).isEqualTo(AccountStatus.ACCOUNT_STATUS_ACTIVE);
    }

    @Test
    void returnsBlockedStatus() {
        GetBalanceResponse response = stub.getBalance(request("10987654321"));

        assertThat(response.getBalance()).isEqualTo("250.50");
        assertThat(response.getStatus()).isEqualTo(AccountStatus.ACCOUNT_STATUS_BLOCKED);
    }

    @Test
    void unknownAccountReturnsNotFound() {
        assertThatThrownBy(() -> stub.getBalance(request("00000000000")))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e -> {
                    assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
                    assertThat(e.getStatus().getDescription()).isEqualTo("Account 00000000000 was not found");
                });
    }

    @Test
    void invalidAccountNumberReturnsInvalidArgument() {
        assertThatThrownBy(() -> stub.getBalance(request("12AB")))
                .isInstanceOfSatisfying(StatusRuntimeException.class, e ->
                        assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    private static GetBalanceRequest request(String accountNumber) {
        return GetBalanceRequest.newBuilder().setAccountNumber(accountNumber).build();
    }
}
```

**File:** `grpc/account-grpc-server/src/test/java/com/bank/account/AccountGrpcServerApplicationTest.java`

```java
package com.bank.account;

import com.bank.account.grpc.GrpcServerLifecycle;
import com.bank.grpc.account.v1.AccountBalanceServiceGrpc;
import com.bank.grpc.account.v1.GetBalanceRequest;
import com.bank.grpc.account.v1.GetBalanceResponse;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = {"app.grpc.server.port=0", "spring.main.keep-alive=false"})
class AccountGrpcServerApplicationTest {

    @Autowired
    private GrpcServerLifecycle grpcServer;

    @Test
    void startsRealServerOnRandomPortAndAnswers() {
        assertThat(grpcServer.isRunning()).isTrue();
        int port = grpcServer.getPort();
        assertThat(port).isPositive();

        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", port).usePlaintext().build();
        try {
            GetBalanceResponse response = AccountBalanceServiceGrpc.newBlockingStub(channel)
                    .getBalance(GetBalanceRequest.newBuilder().setAccountNumber("12345678901").build());
            assertThat(response.getBalance()).isEqualTo("1500.00");
        } finally {
            channel.shutdownNow();
        }
    }
}
```

**File:** `grpc/payment-grpc-client/src/test/java/com/bank/payment/client/AccountBalanceClientTest.java`

```java
package com.bank.payment.client;

import com.bank.grpc.account.v1.AccountBalanceServiceGrpc;
import com.bank.grpc.account.v1.AccountStatus;
import com.bank.grpc.account.v1.GetBalanceRequest;
import com.bank.grpc.account.v1.GetBalanceResponse;
import com.bank.payment.config.AccountGrpcProperties;
import com.bank.payment.config.GrpcClientConfig;
import com.bank.payment.dto.AccountBalance;
import com.bank.payment.exception.AccountLookupException;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AccountBalanceClientTest {

    private final FakeAccountService fakeService = new FakeAccountService();
    private Server server;
    private ManagedChannel channel;

    @BeforeEach
    void setUp() throws IOException {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).addService(fakeService).build().start();
        channel = InProcessChannelBuilder.forName(name)
                .defaultServiceConfig(GrpcClientConfig.retryServiceConfig(3))
                .enableRetry()
                .build();
    }

    @AfterEach
    void tearDown() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    @Test
    void mapsSuccessfulResponse() {
        AccountBalance balance = client(Duration.ofSeconds(2)).getBalance("12345678901");

        assertThat(balance.accountNumber()).isEqualTo("12345678901");
        assertThat(balance.balance()).isEqualByComparingTo(new BigDecimal("1500.00"));
        assertThat(balance.status()).isEqualTo("ACTIVE");
        assertThat(fakeService.calls).hasValue(1);
    }

    @Test
    void notFoundBecomes404WithoutRetry() {
        fakeService.failures.add(Status.NOT_FOUND.withDescription("internal detail"));

        assertThatThrownBy(() -> client(Duration.ofSeconds(2)).getBalance("00000000000"))
                .isInstanceOfSatisfying(AccountLookupException.class, e -> {
                    assertThat(e.getStatus()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(e.getCode()).isEqualTo("ACCOUNT_NOT_FOUND");
                    assertThat(e.getMessage()).isEqualTo("Account 00000000000 was not found");
                });
        assertThat(fakeService.calls).hasValue(1);
    }

    @Test
    void invalidArgumentBecomes400() {
        fakeService.failures.add(Status.INVALID_ARGUMENT);

        assertThatThrownBy(() -> client(Duration.ofSeconds(2)).getBalance("123"))
                .isInstanceOfSatisfying(AccountLookupException.class, e ->
                        assertThat(e.getStatus()).isEqualTo(HttpStatus.BAD_REQUEST));
    }

    @Test
    void retriesUnavailableAndThenSucceeds() {
        fakeService.failures.add(Status.UNAVAILABLE);
        fakeService.failures.add(Status.UNAVAILABLE);

        AccountBalance balance = client(Duration.ofSeconds(2)).getBalance("12345678901");

        assertThat(balance.ownerName()).isEqualTo("Ola Nordmann");
        assertThat(fakeService.calls).hasValue(3);
    }

    @Test
    void stopsAfterMaxAttemptsAndReturns503() {
        for (int i = 0; i < 5; i++) {
            fakeService.failures.add(Status.UNAVAILABLE);
        }

        assertThatThrownBy(() -> client(Duration.ofSeconds(2)).getBalance("12345678901"))
                .isInstanceOfSatisfying(AccountLookupException.class, e -> {
                    assertThat(e.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(e.getMessage()).isEqualTo("Account service did not answer (UNAVAILABLE)");
                });
        assertThat(fakeService.calls).hasValue(3);
    }

    @Test
    void deadlineExceededReturns503() {
        fakeService.neverAnswer = true;

        assertThatThrownBy(() -> client(Duration.ofMillis(200)).getBalance("12345678901"))
                .isInstanceOfSatisfying(AccountLookupException.class, e -> {
                    assertThat(e.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(e.getMessage()).isEqualTo("Account service did not answer (DEADLINE_EXCEEDED)");
                });
    }

    private AccountBalanceClient client(Duration deadline) {
        AccountGrpcProperties properties = new AccountGrpcProperties("in-process", 0, deadline, 3);
        return new AccountBalanceClient(AccountBalanceServiceGrpc.newBlockingStub(channel), properties);
    }

    static class FakeAccountService extends AccountBalanceServiceGrpc.AccountBalanceServiceImplBase {

        final AtomicInteger calls = new AtomicInteger();
        final Queue<Status> failures = new ConcurrentLinkedQueue<>();
        volatile boolean neverAnswer;

        @Override
        public void getBalance(GetBalanceRequest request, StreamObserver<GetBalanceResponse> responseObserver) {
            calls.incrementAndGet();
            if (neverAnswer) {
                return;
            }
            Status failure = failures.poll();
            if (failure != null) {
                responseObserver.onError(failure.asRuntimeException());
                return;
            }
            responseObserver.onNext(GetBalanceResponse.newBuilder()
                    .setAccountNumber(request.getAccountNumber())
                    .setOwnerName("Ola Nordmann")
                    .setBalance("1500.00")
                    .setCurrency("NOK")
                    .setStatus(AccountStatus.ACCOUNT_STATUS_ACTIVE)
                    .build());
            responseObserver.onCompleted();
        }
    }
}
```

**File:** `grpc/payment-grpc-client/src/test/java/com/bank/payment/controller/BalanceCheckControllerTest.java`

```java
package com.bank.payment.controller;

import com.bank.payment.client.AccountBalanceClient;
import com.bank.payment.dto.AccountBalance;
import com.bank.payment.exception.AccountLookupException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.HttpStatus;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;

import static org.mockito.BDDMockito.given;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(BalanceCheckController.class)
class BalanceCheckControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private AccountBalanceClient accountBalanceClient;

    @Test
    void returnsBalance() throws Exception {
        given(accountBalanceClient.getBalance("12345678901")).willReturn(
                new AccountBalance("12345678901", "Ola Nordmann", new BigDecimal("1500.00"), "NOK", "ACTIVE"));

        mockMvc.perform(get("/api/balance-checks/12345678901"))
                .andExpect(status().isOk())
                .andExpect(content().json("""
                        {"accountNumber":"12345678901","ownerName":"Ola Nordmann","balance":1500.00,"currency":"NOK","status":"ACTIVE"}
                        """));
    }

    @Test
    void unknownAccountReturns404() throws Exception {
        given(accountBalanceClient.getBalance("00000000000")).willThrow(new AccountLookupException(
                HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", "Account 00000000000 was not found", null));

        mockMvc.perform(get("/api/balance-checks/00000000000"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("ACCOUNT_NOT_FOUND"))
                .andExpect(jsonPath("$.path").value("/api/balance-checks/00000000000"));
    }

    @Test
    void unavailableServiceReturns503() throws Exception {
        given(accountBalanceClient.getBalance("12345678901")).willThrow(new AccountLookupException(
                HttpStatus.SERVICE_UNAVAILABLE, "ACCOUNT_SERVICE_UNAVAILABLE",
                "Account service did not answer (UNAVAILABLE)", null));

        mockMvc.perform(get("/api/balance-checks/12345678901"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("ACCOUNT_SERVICE_UNAVAILABLE"));
    }
}
```

**File:** `grpc/payment-grpc-client/src/test/java/com/bank/payment/PaymentGrpcClientApplicationTest.java`

```java
package com.bank.payment;

import com.bank.payment.client.AccountBalanceClient;
import io.grpc.ManagedChannel;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class PaymentGrpcClientApplicationTest {

    @Autowired
    private ManagedChannel accountServiceChannel;

    @Autowired
    private AccountBalanceClient accountBalanceClient;

    @Test
    void contextCreatesLazyChannelAndClient() {
        assertThat(accountServiceChannel.isShutdown()).isFalse();
        assertThat(accountBalanceClient).isNotNull();
    }
}
```

### STEP 5: Line-by-line explanation

- `InProcessServerBuilder.generateName()` – A unique name, so parallel tests never share a server.
- `InProcessServerBuilder.forName(name)...addService(...).build().start()` – A real gRPC server that
  lives only in memory. Messages are still passed through the gRPC call pipeline (status codes,
  deadlines, retries all behave like production).
- `.directExecutor()` (server test) – Runs the call on the calling thread: simpler and faster. It is
  **not** used in the client test, because a call that never answers must not block the test thread
  before the deadline can fire.
- `channel.shutdownNow()` / `server.shutdownNow()` in `@AfterEach` – Free resources after each test.
- `isInstanceOfSatisfying(StatusRuntimeException.class, e -> ...)` – AssertJ: checks the type and then
  runs more assertions on the exception.
- `@SpringBootTest(properties = {"app.grpc.server.port=0", "spring.main.keep-alive=false"})` – Starts
  the full server application on a random free port, without the keep-alive thread.
- `ManagedChannelBuilder.forAddress("localhost", port).usePlaintext()` – A real Netty connection: this
  proves that `GrpcServerLifecycle` registered the service.
- `FakeAccountService` – A test double for the remote server:
  - `calls` – Counts attempts, which proves how many retries happened.
  - `failures` – A queue of statuses to return before succeeding.
  - `neverAnswer` – Simulates a hanging server, so the deadline fires.
- `GrpcClientConfig.retryServiceConfig(3)` – The **production** retry rules, reused.
- `notFoundBecomes404WithoutRetry` – Checks the mapping, that the server's internal description is not
  exposed, and that `NOT_FOUND` is **not** retried (`calls == 1`).
- `retriesUnavailableAndThenSucceeds` – Two failures + one success = 3 calls; the caller sees success.
- `stopsAfterMaxAttemptsAndReturns503` – 3 attempts, then 503.
- `deadlineExceededReturns503` – A 200 ms deadline against a server that never answers.
- `@WebMvcTest(BalanceCheckController.class)` – Only the web layer (controller + advice + Jackson).
- `@MockitoBean` – Replaces `AccountBalanceClient` with a Mockito mock in the Spring context.
- `content().json("""...""")` – Compares JSON (field order does not matter).
- `PaymentGrpcClientApplicationTest` – Proves that the whole context starts **without** a running gRPC
  server, because the channel connects lazily.

### STEP 6: Annotations used

`@Test`, `@BeforeEach`, `@AfterEach`, `@SpringBootTest`, `@WebMvcTest`, `@MockitoBean`, `@Autowired`,
`@Override`.

### STEP 7: Spring Boot internals

`@SpringBootTest` finds `@SpringBootApplication` by searching up the packages from the test package,
and builds the full context once (cached and reused by other tests with the same configuration).
`SmartLifecycle.start()` runs as in production, so the Netty server binds a random port.

### STEP 8: Communication

In-process: no sockets; the channel hands message objects to the server through memory. Application
test: real TCP on `localhost:<random port>`.

### STEP 9: Execution flow

`mvn test` → protobuf plugin generates code → compile → Surefire runs the JUnit 5 tests.

### STEP 10: Sample input and output

```bash
cd grpc/account-grpc-server
mvn test
```

```text
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.AccountGrpcServerApplicationTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.grpc.AccountBalanceGrpcServiceTest
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

```bash
cd grpc/payment-grpc-client
mvn test
```

```text
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.PaymentGrpcClientApplicationTest
[INFO] Tests run: 6, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.client.AccountBalanceClientTest
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.controller.BalanceCheckControllerTest
[INFO] Tests run: 10, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

### STEP 11: Testing

The first build downloads `protoc` and the gRPC plugin for your OS. If a company proxy blocks
executable downloads, ask for them to be allowed in your Maven repository mirror.

### STEP 12: Common mistakes and interview questions

| Mistake | Fix |
|---------|-----|
| Fixed port 9091 in tests | `port=0` and read the real port |
| Forgetting to shut down channels in tests | `shutdownNow()` in `@AfterEach` / `finally` |
| Mocking the generated stub with Mockito | Stubs are `final`; use an in-process fake server instead |
| `directExecutor()` with a hanging fake | The test thread blocks; use the default executor |

**Interview question:** *How do you test retries?* – With a fake server that fails a set number of
times and counts calls, using the real retry configuration.

---

## 7.5 Run everything end to end

1. Terminal 1: `cd grpc/account-grpc-server` → `mvn spring-boot:run`.
2. Terminal 2: `cd grpc/payment-grpc-client` → `mvn spring-boot:run`.
3. `curl http://localhost:8086/api/balance-checks/12345678901` → `200` with the balance.
4. `curl http://localhost:8086/api/balance-checks/10987654321` → `200` with `"status":"BLOCKED"`.
5. `curl -i http://localhost:8086/api/balance-checks/00000000000` → `404`.
6. Stop terminal 1 → step 3 now returns `503` within about one second (3 fast attempts).
7. Start terminal 1 again → step 3 returns `200`; the channel reconnects by itself.

---

## Chapter summary

- The `.proto` file is the contract; Maven generates stubs and base classes from it.
- The server extends `ImplBase`, answers through `StreamObserver`, and reports errors with gRPC status
  codes.
- Spring manages the Netty server with `SmartLifecycle`; `spring.main.keep-alive` keeps a non-web
  application alive.
- The client uses one channel, a per-call deadline, and retries only `UNAVAILABLE`.
- Status codes are mapped to HTTP: 404, 400, 503, 502.
- In-process servers make gRPC tests fast and realistic.

[← Chapter 6](06-rabbitmq.md) | [Back to README](../README.md) | [Next: Chapter 8 – AWS →](08-aws.md)
