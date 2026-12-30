# Java Spring Boot Microservices: Beginner to Practitioner (Banking & Payments Edition)

This guide teaches Spring Boot microservices one small step at a time. Every chapter uses the same
banking example, so you can see how each new idea builds on the last one.

You will not only learn **how** to write the code. You will also learn **why** each line, annotation,
dependency and configuration property is there, and **what happens when something fails**.

---

## 1. How to read this guide

1. Read the chapters in order. Every chapter uses classes from the chapters before it.
2. Type the code yourself instead of copying it. Typing helps you remember it.
3. Run every example and compare your output with the **expected output** section.
4. When you meet a new annotation, read its short explanation in the chapter. Then read the full
   entry in [Chapter 10 – Annotation Reference](#chapter-10--annotation-reference).

### The 12-step format

Every code example follows the same 12 steps:

| Step | What you get |
|------|--------------|
| STEP 1 | The problem we are solving |
| STEP 2 | The approach we take |
| STEP 3 | The complete file path(s) |
| STEP 4 | The complete, working code |
| STEP 5 | A line-by-line explanation |
| STEP 6 | An explanation of every annotation used |
| STEP 7 | How Spring Boot processes the code internally |
| STEP 8 | How this class communicates with other classes |
| STEP 9 | The complete execution flow |
| STEP 10 | Sample input and output |
| STEP 11 | How to test the code |
| STEP 12 | Common mistakes and interview questions |

When one example needs several files (for example, an entity plus its repository), STEP 3 lists all
the paths and STEP 4 shows each file in full. Each file starts with a line like **File:**
`account-service/pom.xml`.

---

## 2. The system we build

We build a small, realistic banking platform. Each box below is a separate Spring Boot application.

```text
                        +-----------------------------+
   Client (curl /       |  payment-service  :8080     |   REST (RestClient / WebClient / OpenFeign)
   Postman) ----------> |  - accepts payments         | ---------------------------------------+
                        |  - retry + circuit breaker  |                                        |
                        +-----------------------------+                                        v
                                                                              +-----------------------------+
                                                                              |  account-service  :8081     |
                                                                              |  - accounts, balances       |
                                                                              |  - idempotent debits        |
                                                                              +-----------------------------+

   Kafka:     payment-event-producer :8082  --(payments.events topic)-->  ledger-consumer :8083 (+ DLT)
   RabbitMQ:  payment-notification-publisher :8084 --(bank.payments exchange)--> notification-service :8085 (+ DLQ)
   gRPC:      payment-grpc-client :8086  --(AccountBalanceService)-->  account-grpc-server :9091
   AWS:       payment-aws-service :8087  --(S3, SQS, SNS, DynamoDB, Secrets Manager)
                                          --> account-aws-consumer :8088
              SQS --> payment-validation-lambda (AWS Lambda)
   MSK:       the Kafka services again, with IAM authentication (configuration profile)
```

### Ports used in this guide

| Application | Port | Chapter |
|-------------|------|---------|
| payment-service | 8080 | 4 |
| account-service | 8081 | 1–4 |
| payment-event-producer | 8082 | 5 |
| ledger-consumer | 8083 | 5 |
| payment-notification-publisher | 8084 | 6 |
| notification-service | 8085 | 6 |
| payment-grpc-client | 8086 | 7 |
| account-grpc-server (gRPC) | 9091 | 7 |
| payment-aws-service | 8087 | 8 |
| account-aws-consumer | 8088 | 8 |
| Kafka broker | 9092 | 5 |
| RabbitMQ (AMQP / management UI) | 5672 / 15672 | 6 |
| LocalStack (AWS emulator) | 4566 | 8–9 |

---

## 3. Chapters

| # | Chapter | What you learn |
|---|---------|----------------|
| 1 | [Spring Boot Foundations](#chapter-1--spring-boot-foundations) | Java basics you need, Maven, `pom.xml`, `@SpringBootApplication`, `application.yml`, IoC, beans, dependency injection, and what happens when Spring Boot starts |
| 2 | [REST API – Account Service](#chapter-2--building-a-rest-api-the-account-service) | Entities, JPA, repositories, DTOs, validation, services, transactions, controllers, every HTTP method, error handling |
| 3 | [Testing Spring Boot Applications](#chapter-3--testing-spring-boot-applications) | Unit tests, `@WebMvcTest`, `@MockitoBean` (the modern replacement for `@MockBean`), `@SpringBootTest` |
| 4 | [Service-to-Service REST Communication](#chapter-4--service-to-service-rest-communication-the-payment-service) | Payment Service → Account Service with RestClient, WebClient and OpenFeign; `@Configuration`, `@Bean`, `@Value`, `@ConfigurationProperties`; timeouts, `@Retryable`, `@CircuitBreaker`, idempotency |
| 5 | [Apache Kafka and Amazon MSK](#chapter-5--apache-kafka-and-amazon-msk-event-driven-payments) | `KafkaTemplate`, `ProducerFactory`, `ConsumerFactory`, serializers, topics, partitions, offsets, consumer groups, manual acknowledgment, retry, Dead Letter Topic, `@KafkaListener`, `@KafkaHandler`, MSK IAM authentication |
| 6 | [RabbitMQ](#chapter-6--rabbitmq-payment-notifications-with-exchanges-queues-and-a-dead-letter-queue) | Exchanges, queues, bindings, publisher confirms, `@RabbitListener`, retry, Dead Letter Queue |
| 7 | [gRPC](#chapter-7--grpc-fast-balance-checks-between-services) | Protocol Buffers, generated stubs, gRPC server and client, deadlines, status codes, built-in retry |
| 8 | [AWS Integration](#chapter-8--aws-s3-sqs-sns-dynamodb-secrets-manager-and-msk-with-spring-boot) | AWS SDK v2: S3, SQS, SNS, DynamoDB, Secrets Manager; credentials, IAM, retries, timeouts, LocalStack |
| 9 | [AWS Lambda](#chapter-9--aws-lambda-serverless-payment-validation) | A Java Lambda triggered by SQS, partial batch failures, packaging, deployment and testing |
| 10 | [Annotation Reference](#chapter-10--annotation-reference) | Every annotation in this guide, each explained with the same 8 points |

---

## 4. Versions used

All code was written for, and checked against, these versions.

| Technology | Version | Why this version |
|------------|---------|------------------|
| Java (JDK) | 21 (LTS) | Long-Term Support release. Supports records, `switch` expressions and text blocks |
| Apache Maven | 3.9.x | Build tool that downloads dependencies and packages the application |
| Spring Boot | 3.5.10 | The stable 3.x line, which most production banking code still uses |
| Spring Cloud | 2025.0.0 | The Spring Cloud release train for Spring Boot 3.5 (provides OpenFeign) |
| Resilience4j | 2.3.0 | Circuit breaker library (`@CircuitBreaker`) |
| Spring Retry | managed by Spring Boot | `@Retryable` |
| Spring for Apache Kafka | managed by Spring Boot | `KafkaTemplate`, `@KafkaListener` |
| gRPC Java / Protobuf | 1.68.1 / 3.25.5 | gRPC runtime and code generator |
| AWS SDK for Java | 2.41.12 (v2) | The current AWS SDK generation (v1 has reached end-of-support) |

> **About Spring Boot 4.x.** Spring Boot 4 is also available. The ideas in this guide stay the same in
> 4.x. The main differences: some starters are renamed, Jackson 3 uses new package names, and some test
> annotations live in new packages. `@MockitoBean` (used in this guide) already works in both lines.
> Learn on 3.5 first, then read the official Spring Boot 4 migration guide.

---

## 5. Install these tools first

| Tool | Check that it is installed | Used for |
|------|---------------------------|----------|
| JDK 21 | `java -version` | Compiling and running Java |
| Maven 3.9+ | `mvn -v` | Building projects |
| Docker Desktop or Podman | `docker version` | Running Kafka, RabbitMQ and LocalStack locally |
| curl | `curl --version` | Calling REST APIs from the terminal |
| Postman (optional) | – | Calling REST APIs from a GUI |
| AWS CLI v2 (chapters 8–9) | `aws --version` | Creating local AWS resources |

> **Windows PowerShell note.** In Windows PowerShell 5.1, `curl` is an alias for `Invoke-WebRequest`.
> Type `curl.exe` to run the real curl. The `curl` commands in this guide use Linux/macOS line
> continuation (`\`). In PowerShell, put the command on one line, or end each line with a backtick
> (`` ` ``) instead.

---

## 6. Recommended folder layout

Create one folder and put every project from this guide inside it:

```text
C:\Users\<you>\Downloads\Microservices\code\
├── account-service\
├── payment-service\
├── kafka\
│   ├── docker-compose.yml
│   ├── payment-event-producer\
│   └── ledger-consumer\
├── rabbitmq\
│   ├── docker-compose.yml
│   ├── payment-notification-publisher\
│   └── notification-service\
├── grpc\
│   ├── account-grpc-server\
│   └── payment-grpc-client\
└── aws\
    ├── docker-compose.yml
    ├── localstack\init-aws.sh
    ├── payment-aws-service\
    ├── account-aws-consumer\
    └── payment-validation-lambda\
```

Every **File:** path in this README is relative to this `code` folder.

---

## 7. Mini glossary (read this once)

| Term | Simple meaning |
|------|----------------|
| Microservice | A small, independent application that owns one business capability (for example, accounts) and its own data |
| REST API | A way to expose operations over HTTP using URLs (`/api/accounts/123`) and methods (`GET`, `POST`, ...) |
| JSON | A text format for data, for example `{"amount": 100.00}` |
| DTO | Data Transfer Object: a simple class that carries data in or out of an API |
| Entity | A Java class that is mapped to a database table |
| Bean | An object that Spring creates and manages for you |
| Dependency Injection (DI) | Spring gives an object the other objects it needs, instead of the object creating them itself |
| Idempotency | Doing the same operation twice has the same effect as doing it once. This is critical for payments: a retried debit must not take the money twice |
| Correlation ID | One ID that travels through every service in a request, so you can follow the request in the logs |
| Circuit breaker | A guard that stops calling a failing service for a while, so the failure does not spread |
| Message broker | A server (Kafka, RabbitMQ, SQS) that stores messages between a sender and a receiver |
| DLT / DLQ | Dead Letter Topic / Queue: where messages go after processing has failed too many times |

Start here: **[Chapter 1 – Spring Boot Foundations](#chapter-1--spring-boot-foundations)**

---

# Chapter 1 – Spring Boot Foundations


In this chapter you will:

1. Learn the Java ideas that every Spring Boot class uses.
2. Learn what a microservice is, using a banking example.
3. Learn what Spring, Spring Boot, beans and dependency injection are.
4. Create the first project: **account-service**.
5. Follow exactly what happens inside Spring Boot when the application starts.

---

## 1.1 The Java you need before Spring Boot

Spring Boot is a Java framework, so every Spring Boot class is ordinary Java code. These are the Java
ideas you will see again and again.

| Java concept | Simple meaning | Banking example |
|--------------|----------------|-----------------|
| **class** | A blueprint for objects. It holds data (fields) and behaviour (methods) | `Account` holds `balance` and has a `debit()` method |
| **object** | One real thing created from a class with `new` | `new Account("12345678901", ...)` is one customer account |
| **interface** | A contract: a list of methods without (usually) any implementation | `AccountClient` says "you can debit an account" but not *how* |
| **record** | A short way to write an immutable data class. Java generates the constructor, getters, `equals`, `hashCode` and `toString` for you | `record DebitRequest(String paymentId, BigDecimal amount, String currency)` |
| **enum** | A fixed set of named values | `AccountStatus { ACTIVE, BLOCKED, CLOSED }` |
| **package** | A folder-like namespace for classes | `com.bank.account.service` |
| **import** | Lets you use a class from another package by its short name | `import java.math.BigDecimal;` |
| **private** | Visible only inside the same class | `private BigDecimal balance;` cannot be changed from outside |
| **public** | Visible from everywhere | `public AccountResponse getAccount(...)` |
| **protected** | Visible in the same package and in subclasses | JPA needs a `protected` no-argument constructor |
| **final** (on a field) | Must be assigned exactly once, normally in the constructor. It cannot change afterwards | `private final AccountService accountService;` |
| **static** | Belongs to the class itself, not to one object | `private static final Logger log = ...` (one logger shared by all objects) |
| **generics** `<T>` | A type parameter, so one class works safely with many types | `List<Account>`, `Optional<Account>`, `ResponseEntity<AccountResponse>` |
| **Optional<T>** | A box that either holds a value or is empty. It is a safer alternative to `null` | `accountRepository.findByAccountNumber(...)` returns `Optional<Account>` |
| **BigDecimal** | An exact decimal number. **Always use it for money.** `double` cannot store 0.1 exactly, so money calculations with `double` produce rounding errors | `new BigDecimal("100.10")` |
| **Instant** | A moment on the UTC timeline | `Instant.now()` for "created at" |
| **unchecked exception** | A subclass of `RuntimeException`. The compiler does not force you to catch it | `InsufficientFundsException` |
| **checked exception** | A subclass of `Exception` that is not a `RuntimeException`. The compiler forces you to catch it or declare it with `throws` | `java.io.IOException` |

> **Why `BigDecimal` and not `double`?** Try `System.out.println(0.1 + 0.2);` in Java. It prints
> `0.30000000000000004`. A bank cannot lose or create fractions of a cent, so money is always
> `BigDecimal`. Compare two `BigDecimal` values with `compareTo(...)`, not `equals(...)`, because
> `new BigDecimal("1.0").equals(new BigDecimal("1.00"))` is `false` (the scale is different).

---

## 1.2 What is a microservice?

### Simple theory

A **monolith** is one big application that does everything: accounts, payments, notifications,
statements. All of it is deployed together and usually shares one database.

A **microservice architecture** splits the system into small applications. Each one:

- owns **one business capability** (for example, accounts),
- owns **its own data** (no other service reads its tables directly),
- is **deployed independently** (you can release the payment service without touching accounts),
- talks to other services only through **well-defined APIs** (REST, gRPC) or **messages** (Kafka,
  RabbitMQ, SQS).

### Real-world banking example

When you pay your electricity bill in a mobile bank app:

1. **Payment Service** receives the payment order.
2. It asks **Account Service** to debit (take money from) your account.
3. It publishes a "payment completed" **event** to Kafka.
4. **Ledger Service** reads the event and writes accounting entries.
5. **Notification Service** sends you a push message.

If Notification Service is down, your payment still succeeds, because it communicates through a
message broker and catches up later. This **failure isolation** is the main reason banks use
microservices.

### The cost of microservices

Microservices make some things harder: network calls can fail or be slow, data is spread across
databases, and debugging needs correlation IDs. Every chapter of this guide shows how to handle these
problems: timeouts, retries, idempotency, circuit breakers and dead-letter queues.

---

## 1.3 Spring, Spring Boot, beans and dependency injection

### What is Spring?

**Spring Framework** is a Java framework whose core is an **IoC container** (Inversion of Control
container). In plain Java, your code creates its own objects:

```java
// Plain Java: the controller creates its own dependencies.
AccountRepository repository = new AccountRepository();
AccountService service = new AccountService(repository);
AccountController controller = new AccountController(service);
```

With Spring, you **describe** your classes with annotations, and the container **creates them and
connects them** for you. This is called *Inversion of Control*: control over object creation moves
from your code to the framework.

### What is a bean?

A **bean** is an object that the Spring container creates, configures and manages. Classes become
beans when:

- they have a *stereotype annotation* (`@Component`, `@Service`, `@Repository`, `@RestController`,
  `@Configuration`) and are inside a package that Spring scans, **or**
- a `@Bean` method in a `@Configuration` class returns them.

By default, a bean is a **singleton**: Spring creates exactly one object and shares it everywhere.
Because one object handles many HTTP requests at the same time, **beans must not keep per-request
data in fields**. Keep only dependencies (other beans) and configuration in fields.

### What is dependency injection (DI)?

**Dependency injection** means a class receives the objects it needs (its *dependencies*) from the
outside. Spring supports three styles:

```java
// 1. Constructor injection (RECOMMENDED)
@Service
public class AccountService {
    private final AccountRepository accountRepository;   // final: can never be null or replaced

    public AccountService(AccountRepository accountRepository) {
        this.accountRepository = accountRepository;      // Spring passes the bean in
    }
}

// 2. Setter injection (only for optional dependencies)
@Service
public class ReportService {
    private AuditClient auditClient;

    @Autowired(required = false)
    public void setAuditClient(AuditClient auditClient) { this.auditClient = auditClient; }
}

// 3. Field injection (AVOID in production code)
@Service
public class LegacyService {
    @Autowired
    private AccountRepository accountRepository;         // hidden dependency, hard to test
}
```

**Why constructor injection is best:**

1. Fields can be `final`, so the object is always fully built and cannot be changed.
2. Dependencies are visible in the constructor, so you see immediately what a class needs.
3. Unit tests can call `new AccountService(mockRepository)` without starting Spring.
4. If a class has **only one constructor**, Spring uses it automatically. You do **not** need
   `@Autowired`.

### What is Spring Boot?

Spring Boot sits on top of Spring Framework and removes most of the setup work:

| Spring Boot feature | What it does for you |
|---------------------|----------------------|
| **Starters** | One dependency (for example, `spring-boot-starter-web`) brings a tested set of libraries (Spring MVC, Jackson, embedded Tomcat) |
| **Auto-configuration** | Creates common beans automatically when the right library is on the classpath. For example, it creates a `DataSource` when it finds H2 and a JDBC URL |
| **Embedded server** | Tomcat runs *inside* your application. You start it with `java -jar app.jar`; no separate server is installed |
| **Externalized configuration** | Settings come from `application.yml`, environment variables or command-line arguments, so the same jar runs in every environment |
| **Actuator** | Ready-made endpoints for health checks and metrics (`/actuator/health`) |

---

## 1.4 Example 1.1 – Create the Account Service project

### STEP 1: The problem we are solving

We need a runnable Spring Boot application for the **Account Service**. Later chapters will add
accounts, balances and debits. First we need the skeleton: the build file, the main class and the
configuration file.

### STEP 2: The approach

1. Write a Maven `pom.xml` that inherits from Spring Boot's parent project and declares the starters
   we need.
2. Write the main class with `@SpringBootApplication`.
3. Write `application.yml` with the port, the database and logging settings.

You can also generate this skeleton at <https://start.spring.io> (choose Maven, Java 21,
Spring Boot 3.5.x, and add the dependencies Web, Data JPA, Validation, Actuator and H2).

### STEP 3: Complete file paths

```text
account-service/
├── pom.xml
└── src/
    ├── main/
    │   ├── java/com/bank/account/AccountServiceApplication.java
    │   └── resources/application.yml
    └── test/
        └── java/com/bank/account/           (tests are added in Chapter 3)
```

### STEP 4: Complete working code

**File:** `account-service/pom.xml`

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
    <artifactId>account-service</artifactId>
    <version>1.0.0</version>
    <name>account-service</name>
    <description>Owns bank accounts, balances and debits</description>

    <properties>
        <java.version>21</java.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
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

**File:** `account-service/src/main/java/com/bank/account/AccountServiceApplication.java`

```java
package com.bank.account;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class AccountServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountServiceApplication.class, args);
    }
}
```

**File:** `account-service/src/main/resources/application.yml`

```yaml
server:
  port: 8081

spring:
  application:
    name: account-service
  datasource:
    url: jdbc:h2:mem:accountdb;DB_CLOSE_DELAY=-1
    username: sa
    password: ""
  jpa:
    hibernate:
      ddl-auto: update
    open-in-view: false
    show-sql: false
  h2:
    console:
      enabled: true

management:
  endpoints:
    web:
      exposure:
        include: health,info

logging:
  level:
    com.bank: DEBUG
```

### STEP 5: Line-by-line explanation

#### `pom.xml`

`pom.xml` (Project Object Model) is Maven's build file. It says what the project is called, which
libraries it needs, and how to build it.

- `<?xml version="1.0" encoding="UTF-8"?>` – Declares this as an XML document in UTF-8.
- `<project xmlns=... xsi:schemaLocation=...>` – The root element. The namespace attributes let your
  IDE validate the file and offer auto-completion.
- `<modelVersion>4.0.0</modelVersion>` – The POM format version. It is always `4.0.0` for Maven 3.
- `<parent> ... spring-boot-starter-parent ... 3.5.10` – Our project **inherits** from Spring Boot's
  parent POM. It gives us:
  - **dependency management**: tested, compatible versions for hundreds of libraries, so most
    `<dependency>` entries need no `<version>`;
  - **plugin configuration**: for example, the compiler is set up with `-parameters`, so Spring can
    read method parameter names (this is why `@PathVariable String accountNumber` works without
    repeating the name);
  - **default resource filtering** for `application.yml`.
  If you remove the parent, you must manage every version and plugin setting yourself.
- `<relativePath/>` – Empty means "do not look for the parent on disk; download it from the Maven
  repository".
- `<groupId>com.bank</groupId>` – The organisation that owns the project (usually a reversed domain
  name).
- `<artifactId>account-service</artifactId>` – The project name. The built jar is called
  `account-service-1.0.0.jar`.
- `<version>1.0.0</version>` – The project version.
- `<name>` / `<description>` – Human-readable labels.
- `<java.version>21</java.version>` – A property that the Spring Boot parent reads to set the
  compiler's `--release 21`.
- `<dependencies>` – The libraries the code needs:
  - `spring-boot-starter-web` – Spring MVC (controllers and request mapping), Jackson (JSON ↔ Java)
    and embedded Tomcat (the HTTP server).
  - `spring-boot-starter-data-jpa` – Spring Data JPA (repositories), Hibernate (the JPA
    implementation that writes SQL for you) and HikariCP (database connection pool).
  - `spring-boot-starter-validation` – Hibernate Validator, which implements Jakarta Bean Validation
    (`@NotBlank`, `@NotNull`, `@Positive`, ...).
  - `spring-boot-starter-actuator` – Health and metrics endpoints such as `/actuator/health`.
  - `h2` with `<scope>runtime</scope>` – An in-memory database for learning. `runtime` means our code
    never imports H2 classes directly; it is only needed while the application runs.
  - `spring-boot-starter-test` with `<scope>test</scope>` – JUnit 5, Mockito, AssertJ and Spring
    Test. `test` scope means it is used for tests only and is not packaged into the jar.
- `<build><plugins> spring-boot-maven-plugin` – Packages the application as an executable "fat jar"
  (your code plus all libraries) and adds the `mvn spring-boot:run` command.

#### `AccountServiceApplication.java`

- `package com.bank.account;` – This class lives in package `com.bank.account`. **This matters:**
  Spring scans this package and all sub-packages (`com.bank.account.service`,
  `com.bank.account.web`, ...) for beans. Classes outside it are not found.
- `import org.springframework.boot.SpringApplication;` – The class that starts a Spring Boot
  application.
- `import org.springframework.boot.autoconfigure.SpringBootApplication;` – The main annotation (see
  STEP 6).
- `@SpringBootApplication` – Turns on configuration, auto-configuration and component scanning.
- `public class AccountServiceApplication {` – A normal public class. Its name is your choice.
- `public static void main(String[] args)` – The standard Java entry point. The JVM calls it when
  you run the jar. `args` holds command-line arguments such as `--server.port=9090`.
- `SpringApplication.run(AccountServiceApplication.class, args);` – Starts Spring. The first argument
  is the *primary configuration class* (Spring reads its annotations). The second passes the
  command-line arguments, so `--server.port=9090` overrides the value in `application.yml`. The
  method returns a `ConfigurableApplicationContext` (the running container), which we don't need
  here.

#### `application.yml`

YAML uses indentation (spaces, **never tabs**) to build a tree. `server: port: 8081` is the same as
the flat property `server.port=8081`.

| Property | Value | Meaning | If removed |
|----------|-------|---------|-----------|
| `server.port` | `8081` | The port embedded Tomcat listens on | Default `8080`, which clashes with payment-service in Chapter 4 |
| `spring.application.name` | `account-service` | The logical service name, used in logs, metrics and tracing | Logs and metrics lose the service name |
| `spring.datasource.url` | `jdbc:h2:mem:accountdb;DB_CLOSE_DELAY=-1` | JDBC URL. `mem:` means an in-memory database called `accountdb`. `DB_CLOSE_DELAY=-1` keeps the database alive while the JVM runs, even when no connection is open | Spring Boot generates a random in-memory database name |
| `spring.datasource.username` / `password` | `sa` / empty | Database login. H2's default admin user is `sa` | Defaults are used (`sa`, empty password) |
| `spring.jpa.hibernate.ddl-auto` | `update` | Hibernate creates or updates tables from your entities at startup. **Use it for learning only.** Production systems use migration tools such as Flyway or Liquibase | Embedded databases default to `create-drop` |
| `spring.jpa.open-in-view` | `false` | Turns off "Open Session in View". When it is `true`, a database session stays open during the whole HTTP request, which hides lazy-loading bugs and holds connections longer | Spring Boot logs a warning and keeps it `true` |
| `spring.jpa.show-sql` | `false` | Set it to `true` to print every SQL statement (useful for learning) | Same as `false` |
| `spring.h2.console.enabled` | `true` | Enables a browser-based database viewer at `/h2-console`. **Local learning only**: never enable it in a shared or production environment | The console is not available |
| `management.endpoints.web.exposure.include` | `health,info` | Which Actuator endpoints are reachable over HTTP. Expose only what you need | Only `health` is exposed |
| `logging.level.com.bank` | `DEBUG` | Log level for our own packages. Others stay at `INFO` | Our debug logs are hidden |

### STEP 6: Every annotation used

#### `@SpringBootApplication` in short

1. **Meaning:** A shortcut that combines three annotations:
   - `@SpringBootConfiguration` – this class is a configuration class (it can declare `@Bean`
     methods);
   - `@EnableAutoConfiguration` – turn on Spring Boot auto-configuration;
   - `@ComponentScan` – scan this package and its sub-packages for beans.
2. **Why we use it:** One annotation sets up a complete application.
3. **What happens internally:** `SpringApplication.run` reads it. Component scanning registers our
   annotated classes. Auto-configuration loads the candidate configuration classes listed in
   `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` inside the
   Spring Boot jars and keeps only those whose `@Conditional...` checks pass (for example,
   `@ConditionalOnClass(DataSource.class)`).
4. **If removed:** `SpringApplication.run` starts an almost empty context. No controllers are found,
   no Tomcat starts, and the program ends.
5. **Where to use it:** Exactly once, on the main class in the **root package**.
6. **Mandatory?** Yes, in practice (or you must use its three parts separately).
7. **Important attributes:** `exclude` (for example,
   `exclude = DataSourceAutoConfiguration.class`) and `scanBasePackages` (scan other packages).
8. **Example:** `@SpringBootApplication(exclude = DataSourceAutoConfiguration.class)`

Full 8-point entry: [Chapter 10](#springbootapplication).

### STEP 7: How Spring Boot processes this code internally

When you run `mvn spring-boot:run` (or `java -jar target/account-service-1.0.0.jar`):

1. **JVM starts** and calls `main`.
2. **`SpringApplication` is created.** It decides the application type: Spring MVC is on the
   classpath, so this is a **servlet web application**.
3. **The environment is prepared.** Spring Boot loads properties in priority order (higher wins):
   command-line arguments → environment variables (for example `SERVER_PORT=9090`) →
   `application-{profile}.yml` → `application.yml` → defaults.
4. **The banner is printed** and the `ApplicationContext` (the IoC container) is created.
5. **Component scan** runs from `com.bank.account` and registers a *bean definition* (a recipe,
   not an object yet) for every annotated class.
6. **Auto-configuration** adds bean definitions whose conditions match. On this classpath you get,
   among others, a `DataSource` (HikariCP + H2), an `EntityManagerFactory` (Hibernate), a
   `TransactionManager`, an `ObjectMapper` (Jackson), a `DispatcherServlet` and a Tomcat web server
   factory.
7. **Beans are created** in dependency order. For each class, Spring calls the constructor and
   passes in the beans it needs (constructor injection).
8. **Bean post-processors** run. They can wrap beans in **proxies**. For example, a class with
   `@Transactional` methods is wrapped so that each call starts and commits a transaction (Chapter 2).
9. **Embedded Tomcat starts** on port 8081 and registers the `DispatcherServlet`, which receives
   every HTTP request.
10. **`ApplicationReadyEvent` is published** and the log shows
    `Started AccountServiceApplication in X seconds`.

### STEP 8: How this class communicates with other classes

The main class does not call your classes directly. It starts the container, and the container
creates and connects every bean. Later, the `DispatcherServlet` sends HTTP requests to your
controllers, which call services, which call repositories.

### STEP 9: Complete execution flow

```text
java -jar account-service.jar
  → main()
  → SpringApplication.run()
      → load application.yml (+ env vars, + CLI args)
      → create ApplicationContext
      → component scan com.bank.account.**
      → auto-configuration (DataSource, JPA, Jackson, MVC, Tomcat, Actuator)
      → create beans + inject dependencies
      → start Tomcat on :8081
  → application ready; waits for HTTP requests
```

### STEP 10: Sample input and output

Start the application:

```bash
cd account-service
mvn spring-boot:run
```

Expected log lines (trimmed):

```text
  .   ____          _            __ _ _
 /\\ / ___'_ __ _ _(_)_ __  __ _ \ \ \ \
...
 :: Spring Boot ::               (v3.5.10)
INFO  c.b.account.AccountServiceApplication : Starting AccountServiceApplication using Java 21 ...
INFO  o.s.b.w.embedded.tomcat.TomcatWebServer : Tomcat initialized with port 8081 (http)
INFO  com.zaxxer.hikari.HikariDataSource      : HikariPool-1 - Start completed.
INFO  o.s.b.w.embedded.tomcat.TomcatWebServer : Tomcat started on port 8081 (http) with context path '/'
INFO  c.b.account.AccountServiceApplication : Started AccountServiceApplication in 3.1 seconds
```

Call the health endpoint:

```bash
curl http://localhost:8081/actuator/health
```

```json
{"status":"UP"}
```

### STEP 11: How to test it

1. `mvn spring-boot:run` – the application must start without errors.
2. `curl http://localhost:8081/actuator/health` – it must return `{"status":"UP"}`.
3. Open <http://localhost:8081/h2-console> in a browser. Use JDBC URL `jdbc:h2:mem:accountdb`, user
   `sa` and an empty password to look at the database.
4. Package and run the jar:

   ```bash
   mvn clean package
   java -jar target/account-service-1.0.0.jar --server.port=9081
   ```

   The command-line argument overrides `server.port` from `application.yml`.

### STEP 12: Common mistakes and interview questions

**Common mistakes**

| Mistake | Symptom | Fix |
|---------|---------|-----|
| The main class is in a sub-package (for example `com.bank.account.app`) | Controllers return 404, because they are not scanned | Put the main class in the root package `com.bank.account` |
| Tabs in `application.yml` | `while scanning for the next token found character '\t'` | Use spaces only |
| Port already in use | `Web server failed to start. Port 8081 was already in use.` | Stop the other process or change `server.port` |
| Wrong Java version | `invalid target release: 21` | Install JDK 21 and point `JAVA_HOME` to it |
| `double` for money | Rounding errors in balances | Use `BigDecimal` |

**Interview questions**

1. *What does `@SpringBootApplication` contain?* → `@SpringBootConfiguration`,
   `@EnableAutoConfiguration`, `@ComponentScan`.
2. *How does auto-configuration decide what to create?* → It reads candidate classes from
   `AutoConfiguration.imports` and evaluates `@Conditional` annotations: is a class on the
   classpath, is a property set, does a bean already exist?
3. *Why constructor injection?* → Immutable `final` fields, explicit dependencies, easy unit tests,
   no `@Autowired` needed for a single constructor.
4. *What is the default bean scope?* → Singleton: one shared instance per container.
5. *How do you override a property without changing the jar?* → Environment variable
   (`SERVER_PORT=9090`) or command-line argument (`--server.port=9090`).
6. *Why must microservices not share a database?* → Shared tables couple deployments and schemas.
   Each service must own its data and expose it only through APIs or events.

[Next: Chapter 2 – REST API →](#chapter-2--building-a-rest-api-the-account-service)

[↑ Back to the chapter list](#3-chapters)

---

# Chapter 2 – Building a REST API: the Account Service


In this chapter, you will build the complete **account-service**. It is a REST API that:

- creates bank accounts,
- reads one account or a list of accounts,
- blocks and unblocks accounts,
- closes accounts,
- debits accounts **idempotently**, so a retried payment never takes the money twice.

This service is the "server" that payment-service calls in [Chapter 4](#chapter-4--service-to-service-rest-communication-the-payment-service).

---

## 2.1 Theory: REST, HTTP and layers

### What is REST?

**REST** (Representational State Transfer) is a style for building APIs over HTTP:

- Every *thing* is a **resource** with a URL: `/api/accounts/12345678901`.
- The **HTTP method** says what to do with it.
- The **status code** says what happened.
- The data is usually **JSON**.

| HTTP method | Meaning | Account Service example | Success status | Safe? | Idempotent? |
|-------------|---------|------------------------|----------------|-------|-------------|
| `GET` | Read | `GET /api/accounts/12345678901` | 200 OK | Yes | Yes |
| `POST` | Create / run a command | `POST /api/accounts` | 201 Created | No | No (unless you design it to be) |
| `PUT` | Replace / set | `PUT /api/accounts/12345678901/status` | 200 OK | No | Yes |
| `DELETE` | Remove | `DELETE /api/accounts/12345678901` | 204 No Content | No | Yes |

*Safe* means "does not change data". *Idempotent* means "calling it twice has the same effect as
calling it once".

`POST` is normally **not** idempotent: if the network drops the response and the client retries, a
second account or a second debit could be created. Banks solve this with an **idempotency key**. In
our debit endpoint, the `paymentId` is the key: a second request with the same `paymentId` returns
the original result and does not debit again.

### HTTP status codes used in this guide

| Code | Name | When we return it |
|------|------|------------------|
| 200 | OK | Successful read or update; a replayed debit |
| 201 | Created | A new account or a new debit was created |
| 204 | No Content | Account closed; there is no body to return |
| 400 | Bad Request | Validation failed, invalid JSON, a header is missing |
| 404 | Not Found | The account does not exist |
| 409 | Conflict | Duplicate account; two requests changed the same account at the same time |
| 422 | Unprocessable Entity | The request is valid, but a business rule rejects it (insufficient funds, blocked account) |
| 500 | Internal Server Error | An unexpected bug. The client gets a generic message; details go to the log only |
| 503 | Service Unavailable | A downstream dependency is unavailable (used in Chapter 4) |

### Layered architecture

```text
HTTP request
   │
   ▼
┌──────────────────────┐   web layer: HTTP ↔ Java, validation, status codes
│ AccountController    │   (@RestController)
└──────────┬───────────┘
           ▼
┌──────────────────────┐   service layer: business rules, transactions
│ AccountService       │   (@Service, @Transactional)
└──────────┬───────────┘
           ▼
┌──────────────────────┐   persistence layer: database access
│ AccountRepository    │   (Spring Data JPA interface)
└──────────┬───────────┘
           ▼
       H2 database
```

Each layer talks only to the layer below it. Controllers never call repositories directly, and
entities are never returned as JSON: we use **DTOs** (Data Transfer Objects) instead. This keeps the
database model private, so it can change without breaking API clients.

### Final package layout

```text
account-service/src/main/java/com/bank/account/
├── AccountServiceApplication.java          (Chapter 1)
├── domain/
│   ├── AccountStatus.java
│   ├── TransactionType.java
│   ├── Account.java
│   └── AccountTransaction.java
├── repository/
│   ├── AccountRepository.java
│   └── AccountTransactionRepository.java
├── dto/
│   ├── CreateAccountRequest.java
│   ├── AccountResponse.java
│   ├── UpdateStatusRequest.java
│   ├── DebitRequest.java
│   └── DebitResponse.java
├── exception/
│   ├── AccountNotFoundException.java
│   ├── DuplicateAccountException.java
│   ├── BusinessRuleException.java
│   ├── ApiError.java
│   └── GlobalExceptionHandler.java
├── service/
│   └── AccountService.java
└── web/
    └── AccountController.java
```

`pom.xml`, `AccountServiceApplication.java` and `application.yml` come from Chapter 1 and do not
change.

---

## 2.2 Example 2.1 – The domain model (JPA entities)

### STEP 1: The problem

We must store accounts and their transactions in a relational database, and the business rules
(for example, "you cannot debit more than the balance") must always be enforced.

### STEP 2: The approach

- Use **JPA** (Jakarta Persistence API) annotations to map Java classes to tables. Hibernate reads
  the annotations and writes the SQL for us.
- Put the business rules **inside the entity** (`debit`, `changeStatus`, `close`), so no code can
  change the balance without going through the rules. This is called a *rich domain model*.
- Use `@Version` for **optimistic locking**, so two simultaneous debits cannot overwrite each
  other's balance.

### STEP 3: File paths

```text
account-service/src/main/java/com/bank/account/domain/AccountStatus.java
account-service/src/main/java/com/bank/account/domain/TransactionType.java
account-service/src/main/java/com/bank/account/domain/Account.java
account-service/src/main/java/com/bank/account/domain/AccountTransaction.java
```

`Account` uses `BusinessRuleException`, which you create in Example 2.4. Create all the files of
this chapter before you compile.

### STEP 4: Complete code

**File:** `account-service/src/main/java/com/bank/account/domain/AccountStatus.java`

```java
package com.bank.account.domain;

public enum AccountStatus {
    ACTIVE,
    BLOCKED,
    CLOSED
}
```

**File:** `account-service/src/main/java/com/bank/account/domain/TransactionType.java`

```java
package com.bank.account.domain;

public enum TransactionType {
    DEBIT,
    CREDIT
}
```

**File:** `account-service/src/main/java/com/bank/account/domain/Account.java`

```java
package com.bank.account.domain;

import com.bank.account.exception.BusinessRuleException;
import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

@Entity
@Table(name = "accounts")
public class Account {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "account_number", nullable = false, unique = true, length = 11)
    private String accountNumber;

    @Column(name = "owner_name", nullable = false, length = 100)
    private String ownerName;

    @Column(nullable = false, length = 3)
    private String currency;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal balance;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10)
    private AccountStatus status;

    @Version
    private Long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @OneToMany(mappedBy = "account", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<AccountTransaction> transactions = new ArrayList<>();

    protected Account() {
        // Required by JPA. Hibernate uses it to create objects when it reads rows.
    }

    public Account(String accountNumber, String ownerName, String currency, BigDecimal openingBalance) {
        this.accountNumber = accountNumber;
        this.ownerName = ownerName;
        this.currency = currency;
        this.balance = openingBalance.setScale(2, RoundingMode.UNNECESSARY);
        this.status = AccountStatus.ACTIVE;
        this.createdAt = Instant.now();
    }

    public AccountTransaction debit(BigDecimal amount, String reference) {
        if (status != AccountStatus.ACTIVE) {
            throw new BusinessRuleException("ACCOUNT_NOT_ACTIVE", "The account is not active");
        }
        BigDecimal scaledAmount = amount.setScale(2, RoundingMode.UNNECESSARY);
        if (balance.compareTo(scaledAmount) < 0) {
            throw new BusinessRuleException("INSUFFICIENT_FUNDS", "The account does not have enough funds");
        }
        balance = balance.subtract(scaledAmount);
        AccountTransaction transaction =
                new AccountTransaction(this, TransactionType.DEBIT, scaledAmount, reference);
        transactions.add(transaction);
        return transaction;
    }

    public void changeStatus(AccountStatus newStatus) {
        if (status == AccountStatus.CLOSED) {
            throw new BusinessRuleException("ACCOUNT_CLOSED", "A closed account cannot be changed");
        }
        if (newStatus == AccountStatus.CLOSED) {
            throw new BusinessRuleException("INVALID_STATUS_CHANGE", "Use DELETE to close an account");
        }
        this.status = newStatus;
    }

    public void close() {
        if (status == AccountStatus.CLOSED) {
            throw new BusinessRuleException("ACCOUNT_CLOSED", "The account is already closed");
        }
        if (balance.compareTo(BigDecimal.ZERO) != 0) {
            throw new BusinessRuleException("BALANCE_NOT_ZERO", "The balance must be zero before closing");
        }
        this.status = AccountStatus.CLOSED;
    }

    public Long getId() {
        return id;
    }

    public String getAccountNumber() {
        return accountNumber;
    }

    public String getOwnerName() {
        return ownerName;
    }

    public String getCurrency() {
        return currency;
    }

    public BigDecimal getBalance() {
        return balance;
    }

    public AccountStatus getStatus() {
        return status;
    }

    public Long getVersion() {
        return version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public List<AccountTransaction> getTransactions() {
        return Collections.unmodifiableList(transactions);
    }
}
```

**File:** `account-service/src/main/java/com/bank/account/domain/AccountTransaction.java`

```java
package com.bank.account.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "account_transactions")
public class AccountTransaction {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "account_id", nullable = false)
    private Account account;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 10)
    private TransactionType type;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, unique = true, length = 64)
    private String reference;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected AccountTransaction() {
        // Required by JPA.
    }

    AccountTransaction(Account account, TransactionType type, BigDecimal amount, String reference) {
        this.account = account;
        this.type = type;
        this.amount = amount;
        this.reference = reference;
        this.createdAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public Account getAccount() {
        return account;
    }

    public TransactionType getType() {
        return type;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getReference() {
        return reference;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
```

### STEP 5: Line-by-line explanation

#### `AccountStatus` and `TransactionType`

- `public enum AccountStatus { ACTIVE, BLOCKED, CLOSED }` – The only three states an account can
  have. An enum makes invalid states such as `"ACTIVEE"` impossible at compile time.
- `TransactionType { DEBIT, CREDIT }` – Money out and money in. This guide uses only `DEBIT`.

#### `Account`

- `import com.bank.account.exception.BusinessRuleException;` – Our own exception for broken business
  rules (Example 2.4).
- `import jakarta.persistence.*` classes – JPA annotations. Spring Boot 3 uses the **`jakarta`**
  namespace. Old tutorials use `javax.persistence`, which does **not** work with Spring Boot 3.
- `import java.math.RoundingMode;` – Needed by `setScale`.
- `@Entity` – This class is mapped to a database table.
- `@Table(name = "accounts")` – The table name. Without it, the name comes from the class name
  (`account`).
- `@Id` – The primary key.
- `@GeneratedValue(strategy = GenerationType.IDENTITY)` – The database generates the key with an
  auto-increment column. `id` is `null` until the row is inserted.
- `private Long id;` – `Long` (not `long`) so that "not saved yet" can be `null`.
- `@Column(name = "account_number", nullable = false, unique = true, length = 11)` – Column name,
  `NOT NULL`, a unique constraint (no two accounts with the same number) and `VARCHAR(11)`.
- `ownerName` – `VARCHAR(100) NOT NULL`. The column name `owner_name` is written explicitly. (Spring
  Boot's naming strategy would also convert `ownerName` to `owner_name`.)
- `currency` – An ISO 4217 code such as `NOK` or `EUR`, so `length = 3`.
- `@Column(nullable = false, precision = 19, scale = 2) BigDecimal balance` – `DECIMAL(19,2)`:
  up to 19 digits in total, 2 after the decimal point.
- `@Enumerated(EnumType.STRING)` – Store the enum **name** (`"ACTIVE"`). The default,
  `EnumType.ORDINAL`, stores the position (`0`), which silently corrupts data if someone reorders the
  enum values.
- `@Version private Long version;` – Optimistic locking. Hibernate adds `WHERE version = ?` to every
  `UPDATE` and increases the number. If another transaction changed the row first, zero rows match
  and Hibernate throws `OptimisticLockException` (Spring translates it to
  `ObjectOptimisticLockingFailureException`). Two parallel debits therefore cannot both succeed
  using the same old balance.
- `@Column(name = "created_at", nullable = false, updatable = false)` – `updatable = false`
  means Hibernate never includes this column in an `UPDATE`.
- `@OneToMany(mappedBy = "account", cascade = CascadeType.ALL, orphanRemoval = true)` – One account
  has many transactions.
  - `mappedBy = "account"`: the foreign key lives in `AccountTransaction.account`; this side does not
    own the relationship.
  - `cascade = CascadeType.ALL`: persist, merge and remove operations on the account also apply to
    its transactions.
  - `orphanRemoval = true`: a transaction removed from the list is deleted from the database.
- `= new ArrayList<>()` – Start with an empty list so `transactions.add(...)` never fails with a
  `NullPointerException`.
- `protected Account() { }` – JPA requires a no-argument constructor. `protected` stops our own code
  from creating half-built accounts.
- `public Account(String accountNumber, String ownerName, String currency, BigDecimal openingBalance)`
  – The only way our code creates an account. Every new account starts `ACTIVE`.
  - `openingBalance.setScale(2, RoundingMode.UNNECESSARY)` – Always store 2 decimal places
    (`1000` becomes `1000.00`). `UNNECESSARY` throws an `ArithmeticException` if rounding would be
    needed (for example `10.005`). Validation in the DTO makes sure that never happens.
- `public AccountTransaction debit(BigDecimal amount, String reference)` – Takes money out.
  - Parameter `amount`: how much to debit (positive, validated in the DTO).
  - Parameter `reference`: the payment ID that makes the debit unique.
  - `if (status != AccountStatus.ACTIVE)` – Blocked and closed accounts cannot be debited.
  - `balance.compareTo(scaledAmount) < 0` – `compareTo` returns a negative number when `balance` is
    smaller. Never use `<` with `BigDecimal` (it does not compile) or `equals` (it compares scale).
  - The error message does **not** include the balance. Error responses may be logged or shown to
    other systems, and a balance is sensitive personal data.
  - `balance = balance.subtract(scaledAmount);` – `BigDecimal` is immutable: `subtract` returns a
    **new** object, so we must assign it.
  - `new AccountTransaction(this, ...)` – Creates the transaction row linked to this account.
  - `transactions.add(transaction);` – Keeps both sides of the relationship consistent in memory.
  - Returns the transaction so the caller can read its timestamp.
- `changeStatus(AccountStatus newStatus)` – Blocks or unblocks the account. A closed account can never
  change, and closing goes through `close()` so the zero-balance rule cannot be skipped.
- `close()` – Closes an account only when the balance is exactly zero.
- Getters – JPA does not need them. Our service and DTOs use them. There are **no setters**: the
  only way to change the state is through the business methods.
- `getTransactions()` returns `Collections.unmodifiableList(...)`, so callers cannot add a
  transaction without going through `debit`.

#### `AccountTransaction`

- `@ManyToOne(fetch = FetchType.LAZY, optional = false)` – Many transactions belong to one account.
  `LAZY` means the account is loaded only when you call `getAccount()` and use it. (The JPA default
  for `@ManyToOne` is `EAGER`, which loads more data than you need.) `optional = false` means every
  transaction must have an account.
- `@JoinColumn(name = "account_id", nullable = false)` – The foreign key column in
  `account_transactions`. This side **owns** the relationship.
- `@Column(nullable = false, unique = true, length = 64) String reference` – The payment ID. The
  **unique constraint** is the database's last line of defence: even if two identical debit requests
  arrive at exactly the same time, only one row can be inserted.
- `AccountTransaction(Account account, ...)` – Package-private (no `public`), so only classes in
  `com.bank.account.domain` (that is, `Account.debit`) can create transactions.

### STEP 6: Annotations used

| Annotation | Short meaning here |
|------------|-------------------|
| `@Entity` | Maps the class to a table; Hibernate manages its objects |
| `@Table` | Sets the table name (`accounts`, `account_transactions`) |
| `@Id` | Marks the primary key |
| `@GeneratedValue` | The database generates the key (`IDENTITY`) |
| `@Column` | Column name, nullability, length, uniqueness, precision |
| `@Enumerated` | Stores enums as text (`STRING`) |
| `@Version` | Optimistic locking column |
| `@OneToMany` | Account → many transactions (inverse side, `mappedBy`) |
| `@ManyToOne` | Transaction → one account (owning side) |
| `@JoinColumn` | Foreign key column name |

Every annotation is explained with all 8 points in [Chapter 10](#entity).

### STEP 7: Spring and Hibernate internals

1. At startup, Spring Boot's JPA auto-configuration creates an `EntityManagerFactory`. Hibernate
   scans packages below the main class for `@Entity` classes and builds metadata (tables, columns,
   relationships).
2. Because `ddl-auto: update`, Hibernate compares the metadata with the database and runs
   `CREATE TABLE accounts (...)` and `CREATE TABLE account_transactions (...)`.
3. Inside a transaction, every entity you load is **managed** by the *persistence context* (a
   first-level cache). Hibernate remembers its original state.
4. On commit, Hibernate performs **dirty checking**: it compares every managed entity with its
   original state and writes an `UPDATE` for each one that changed. That is why `changeStatus` needs
   no `save()` call.
5. For `@Version` entities, the update is
   `UPDATE accounts SET balance=?, status=?, version=? WHERE id=? AND version=?`.

### STEP 8: Communication with other classes

- `AccountService` loads an `Account` through `AccountRepository` and calls `debit`, `changeStatus`
  or `close`.
- `Account.debit` creates an `AccountTransaction`.
- `AccountResponse.from(account)` reads the getters to build the JSON response.
- `BusinessRuleException` travels up to `GlobalExceptionHandler`, which turns it into HTTP 422.

### STEP 9: Execution flow of a debit

```text
AccountService.debit()
  → accountRepository.findByAccountNumber()        SELECT ... FROM accounts WHERE account_number=?
  → account.debit(amount, paymentId)               rules checked in Java; balance changed in memory
      → new AccountTransaction(...)                new object, not yet in the database
  → transactionRepository.saveAndFlush(tx)         INSERT INTO account_transactions ...
                                                   UPDATE accounts SET balance=?, version=? WHERE id=? AND version=?
  → commit
```

### STEP 10: Sample data

After you create one account and debit it once, the tables contain:

```text
ACCOUNTS
ID | ACCOUNT_NUMBER | OWNER_NAME  | CURRENCY | BALANCE | STATUS | VERSION | CREATED_AT
1  | 12345678901    | Ola Nordmann| NOK      | 750.00  | ACTIVE | 1       | 2026-01-15 10:00:00

ACCOUNT_TRANSACTIONS
ID | ACCOUNT_ID | TYPE  | AMOUNT | REFERENCE                            | CREATED_AT
1  | 1          | DEBIT | 250.00 | 7f9c2a4e-1b3d-4c5e-9f00-112233445566 | 2026-01-15 10:01:00
```

### STEP 11: Testing

The business rules are plain Java, so you can test them without Spring:

```java
Account account = new Account("12345678901", "Ola Nordmann", "NOK", new BigDecimal("100.00"));
assertThatThrownBy(() -> account.debit(new BigDecimal("150.00"), "ref-1"))
        .isInstanceOf(BusinessRuleException.class)
        .hasMessage("The account does not have enough funds");
```

Chapter 3 contains the complete test classes.

### STEP 12: Common mistakes and interview questions

| Mistake | What goes wrong |
|---------|-----------------|
| `double balance` | Rounding errors |
| `EnumType.ORDINAL` (the default) | Reordering enum values corrupts stored data |
| No `@Version` | Two parallel debits can both read 1000, both write 750: one debit is lost |
| Public setters on entities | Any code can bypass the business rules |
| `FetchType.EAGER` everywhere | Loads huge object graphs and causes slow queries |
| Returning entities from controllers | Leaks internal fields; lazy loading fails after the transaction ends |
| `javax.persistence` imports | Do not compile with Spring Boot 3 |

1. *What is the difference between the owning and the inverse side of a relationship?* → The
   owning side (`@ManyToOne` + `@JoinColumn`) controls the foreign key. The inverse side
   (`mappedBy`) only mirrors it.
2. *What is dirty checking?* → Hibernate automatically writes changes of managed entities at commit.
3. *Optimistic versus pessimistic locking?* → Optimistic: no lock; detect conflicts with a version
   column and retry. Pessimistic: `SELECT ... FOR UPDATE` blocks other transactions. Optimistic
   locking scales better when conflicts are rare.
4. *Why does JPA need a no-argument constructor?* → Hibernate creates the object first, then fills
   the fields from the result set.

---

## 2.3 Example 2.2 – Repositories (Spring Data JPA)

### STEP 1: The problem

We need to save and query accounts and transactions without writing SQL or JDBC code.

### STEP 2: The approach

Declare **interfaces** that extend `JpaRepository`. Spring Data generates the implementation at
startup, including queries derived from method names.

### STEP 3: File paths

```text
account-service/src/main/java/com/bank/account/repository/AccountRepository.java
account-service/src/main/java/com/bank/account/repository/AccountTransactionRepository.java
```

### STEP 4: Complete code

**File:** `account-service/src/main/java/com/bank/account/repository/AccountRepository.java`

```java
package com.bank.account.repository;

import com.bank.account.domain.Account;
import com.bank.account.domain.AccountStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface AccountRepository extends JpaRepository<Account, Long> {

    Optional<Account> findByAccountNumber(String accountNumber);

    List<Account> findByStatus(AccountStatus status);

    boolean existsByAccountNumber(String accountNumber);
}
```

**File:** `account-service/src/main/java/com/bank/account/repository/AccountTransactionRepository.java`

```java
package com.bank.account.repository;

import com.bank.account.domain.AccountTransaction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface AccountTransactionRepository extends JpaRepository<AccountTransaction, Long> {

    Optional<AccountTransaction> findByReference(String reference);
}
```

### STEP 5: Line-by-line explanation

- `import org.springframework.data.jpa.repository.JpaRepository;` – The base interface. It brings
  `save`, `saveAndFlush`, `findById`, `findAll`, `deleteById`, `count`, `flush` and more.
- `import org.springframework.stereotype.Repository;` – The `@Repository` annotation.
- `@Repository` – Marks the interface as a persistence component. For Spring Data interfaces it is
  **optional**: Spring Data detects every interface that extends `Repository` anyway, and its
  generated proxies already translate exceptions. We keep it because it documents the layer clearly.
- `public interface AccountRepository extends JpaRepository<Account, Long>` – The two generic
  parameters are the entity type (`Account`) and its primary key type (`Long`).
- `Optional<Account> findByAccountNumber(String accountNumber);` – A **derived query**. Spring Data
  parses the method name: `findBy` + property `accountNumber` →
  `select a from Account a where a.accountNumber = ?1`. It returns `Optional` because the account
  may not exist.
- `List<Account> findByStatus(AccountStatus status);` – `where a.status = ?1`; returns an empty list
  when nothing matches (never `null`).
- `boolean existsByAccountNumber(String accountNumber);` – An efficient existence check (it does not
  load the whole entity).
- `Optional<AccountTransaction> findByReference(String reference);` – Finds an earlier debit with
  the same payment ID. This query is the heart of idempotency.

### STEP 6: Annotations used

- `@Repository` – See above. The full 8-point entry is in
  [Chapter 10](#repository).

### STEP 7: Spring internals

1. `JpaRepositoriesAutoConfiguration` enables repository scanning from the main class's package.
2. For each interface, Spring creates a **JDK dynamic proxy** whose target is `SimpleJpaRepository`.
3. At startup, Spring Data parses every derived method name and validates it against the entity. A
   typo such as `findByAccountNumbr` makes **startup fail**:
   `No property 'accountNumbr' found for type 'Account'`. This is good: you find the bug
   immediately.
4. Calls run inside a transaction: the repository's own (`readOnly` for finders), or the caller's
   transaction if one is already active.
5. JPA exceptions are translated into Spring's `DataAccessException` hierarchy (for example
   `DataIntegrityViolationException`), so the service layer does not depend on Hibernate classes.

### STEP 8: Communication

Only `AccountService` uses the repositories. Controllers never do.

### STEP 9: Execution flow

```text
accountRepository.findByAccountNumber("12345678901")
  → proxy → SimpleJpaRepository / derived query
  → EntityManager → Hibernate → SQL: select ... from accounts a1_0 where a1_0.account_number=?
  → row mapped to Account (managed) → Optional.of(account)
```

### STEP 10: Sample input/output

`findByStatus(AccountStatus.ACTIVE)` with two active accounts returns `[Account#1, Account#2]`.
`findByAccountNumber("00000000000")` returns `Optional.empty()`.

### STEP 11: Testing

Repositories are tested in Chapter 3 through the integration test. You can also use `@DataJpaTest`,
which starts only JPA and an embedded database.

### STEP 12: Common mistakes and interview questions

- Returning `Account` (not `Optional<Account>`) from a finder: when no row exists you get `null`
  and later a `NullPointerException`.
- Misspelled property names in method names: startup fails.
- *Where is the implementation of the interface?* → Spring Data generates a proxy at runtime.
- *`save` versus `saveAndFlush`?* → `save` may delay the SQL until commit; `saveAndFlush` runs the
  SQL immediately, so constraint violations surface inside your method.

---

## 2.4 Example 2.3 – DTOs and validation

### STEP 1: The problem

Clients send JSON. We must turn it into Java objects, reject invalid data **before** it reaches
business logic, and return JSON without exposing entities.

### STEP 2: The approach

Use Java **records** as DTOs, with **Jakarta Bean Validation** annotations on their components.
The controller adds `@Valid`, and Spring validates the object automatically.

### STEP 3: File paths

```text
account-service/src/main/java/com/bank/account/dto/CreateAccountRequest.java
account-service/src/main/java/com/bank/account/dto/AccountResponse.java
account-service/src/main/java/com/bank/account/dto/UpdateStatusRequest.java
account-service/src/main/java/com/bank/account/dto/DebitRequest.java
account-service/src/main/java/com/bank/account/dto/DebitResponse.java
```

### STEP 4: Complete code

**File:** `account-service/src/main/java/com/bank/account/dto/CreateAccountRequest.java`

```java
package com.bank.account.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.PositiveOrZero;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record CreateAccountRequest(

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String accountNumber,

        @NotBlank
        @Size(max = 100)
        String ownerName,

        @NotNull
        @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter ISO currency code")
        String currency,

        @NotNull
        @PositiveOrZero
        @Digits(integer = 17, fraction = 2)
        BigDecimal openingBalance
) {
}
```

**File:** `account-service/src/main/java/com/bank/account/dto/AccountResponse.java`

```java
package com.bank.account.dto;

import com.bank.account.domain.Account;
import com.bank.account.domain.AccountStatus;

import java.math.BigDecimal;
import java.time.Instant;

public record AccountResponse(
        String accountNumber,
        String ownerName,
        String currency,
        BigDecimal balance,
        AccountStatus status,
        Instant createdAt
) {

    public static AccountResponse from(Account account) {
        return new AccountResponse(
                account.getAccountNumber(),
                account.getOwnerName(),
                account.getCurrency(),
                account.getBalance(),
                account.getStatus(),
                account.getCreatedAt());
    }
}
```

**File:** `account-service/src/main/java/com/bank/account/dto/UpdateStatusRequest.java`

```java
package com.bank.account.dto;

import com.bank.account.domain.AccountStatus;
import jakarta.validation.constraints.NotNull;

public record UpdateStatusRequest(@NotNull AccountStatus status) {
}
```

**File:** `account-service/src/main/java/com/bank/account/dto/DebitRequest.java`

```java
package com.bank.account.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record DebitRequest(

        @NotNull
        @Pattern(regexp = "^[A-Za-z0-9-]{1,64}$", message = "must be 1-64 letters, digits or hyphens")
        String paymentId,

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

**File:** `account-service/src/main/java/com/bank/account/dto/DebitResponse.java`

```java
package com.bank.account.dto;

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

### STEP 5: Line-by-line explanation

- `public record CreateAccountRequest(...)` – A record. Java generates a constructor with all four
  components, accessor methods named like the components (`accountNumber()`, not
  `getAccountNumber()`), `equals`, `hashCode` and `toString`. Jackson 2.12+ understands records,
  so JSON `{"accountNumber": "..."}` maps to the `accountNumber` component.
- `@NotNull` on `accountNumber` – The field must be present. Other constraints (such as `@Pattern`)
  treat `null` as **valid**, so `@NotNull` is always needed when a value is required.
- `@Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")` – Exactly 11 digits
  (Norwegian account number format). In a Java string, `\\d` is the regex `\d` (a digit). `message`
  replaces the default error text. An empty string fails this pattern too.
- `@NotBlank @Size(max = 100) String ownerName` – `@NotBlank` rejects `null`, `""` and `"   "`.
  `@Size(max = 100)` matches the column length, so the database never receives a value that is too
  long.
- `@Pattern(regexp = "^[A-Z]{3}$") String currency` – Three uppercase letters, for example `NOK`.
- `@NotNull @PositiveOrZero @Digits(integer = 17, fraction = 2) BigDecimal openingBalance` – Required,
  `>= 0`, at most 17 digits before and 2 after the decimal point. This matches `DECIMAL(19,2)` and
  guarantees that `setScale(2, UNNECESSARY)` in `Account` never throws.
- `AccountResponse` – What clients receive. It deliberately leaves out `id` and `version`, which are
  internal database details.
- `public static AccountResponse from(Account account)` – A *static factory method* that maps an
  entity to a DTO in one place. Parameter `account`: the entity to copy.
- `UpdateStatusRequest(@NotNull AccountStatus status)` – Jackson converts `"BLOCKED"` to the enum. An
  unknown value such as `"FROZEN"` fails during JSON reading with `HttpMessageNotReadableException`
  (we turn it into 400).
- `DebitRequest.paymentId` – The **idempotency key**. The pattern allows only letters, digits and
  hyphens (a UUID fits). Restricting characters also makes it safe to write in logs: no line breaks
  can be injected.
- `DebitRequest.amount` – `@Positive` rejects zero and negative debits.
- `DebitResponse.replayed` – `true` when the debit had already been processed earlier and this
  response is a replay. Primitive `boolean` serializes as `"replayed": true/false`.
- `DebitResponse.currentBalance` – This is an **internal** service-to-service API, called only by
  payment-service. Public APIs must decide carefully whether to expose balances.

### STEP 6: Annotations used

| Annotation | Rule |
|------------|------|
| `@NotNull` | Value must not be `null` |
| `@NotBlank` | String must contain at least one non-whitespace character |
| `@Pattern` | String must match the regex (null counts as valid) |
| `@Size` | Length/size limits |
| `@Positive` / `@PositiveOrZero` | Number > 0 / ≥ 0 |
| `@Digits` | Maximum integer and fraction digits |

See [Chapter 10](#notnull) for `@NotNull`, `@NotBlank` and `@Valid` in full.

### STEP 7: Spring internals

1. `spring-boot-starter-validation` puts Hibernate Validator on the classpath. Spring Boot
   auto-configures a `LocalValidatorFactoryBean`.
2. When a controller parameter has `@Valid @RequestBody`, the
   `RequestResponseBodyMethodProcessor` first lets Jackson read the JSON into the record, then
   calls the validator.
3. If there are violations, Spring throws `MethodArgumentNotValidException` **before** your
   controller method runs. `GlobalExceptionHandler` turns it into 400.
4. On the way out, Jackson writes the record components as JSON properties. `Instant` is written as
   an ISO-8601 string (`"2026-01-15T10:00:00Z"`), because Spring Boot disables
   `WRITE_DATES_AS_TIMESTAMPS` by default.

### STEP 8: Communication

`AccountController` receives request DTOs and returns response DTOs. `AccountService` maps
between DTOs and entities.

### STEP 9: Execution flow

```text
JSON body → Jackson → CreateAccountRequest → Validator
   ├─ violations → MethodArgumentNotValidException → 400 VALIDATION_FAILED
   └─ valid → controller → service → entity → AccountResponse → Jackson → JSON
```

### STEP 10: Sample input/output

Invalid request:

```json
{"accountNumber": "123", "ownerName": " ", "currency": "nok", "openingBalance": -5}
```

Response `400 Bad Request` (field order can vary):

```json
{
  "timestamp": "2026-01-15T10:00:00.123Z",
  "status": 400,
  "error": "Bad Request",
  "code": "VALIDATION_FAILED",
  "message": "Request validation failed",
  "path": "/api/accounts",
  "fieldErrors": {
    "accountNumber": "must be exactly 11 digits",
    "ownerName": "must not be blank",
    "currency": "must be a 3-letter ISO currency code",
    "openingBalance": "must be greater than or equal to 0"
  }
}
```

### STEP 11: Testing

Send the invalid request above with curl (section 2.8) or test it with `@WebMvcTest` (Chapter 3).

### STEP 12: Common mistakes and interview questions

- Forgetting `@Valid` on the controller parameter: the annotations on the record are ignored.
- Using only `@Pattern` for a required field: `null` passes.
- Using `@NotBlank` on a number: it fails at runtime with `UnexpectedTypeException`. Use `@NotNull`.
- *Why not use the entity as the request body?* → Clients could set `id`, `version`, `status` or
  `balance` (a *mass-assignment* vulnerability), and the API would break whenever the table changes.

---

## 2.5 Example 2.4 – Exceptions and global error handling

### STEP 1: The problem

Errors must return the right HTTP status and a consistent JSON body. Internal details (stack traces,
SQL) must never reach the client.

### STEP 2: The approach

- Create small exception classes for each business problem.
- Create one `@RestControllerAdvice` class that converts every exception into an `ApiError` JSON body.

### STEP 3: File paths

```text
account-service/src/main/java/com/bank/account/exception/AccountNotFoundException.java
account-service/src/main/java/com/bank/account/exception/DuplicateAccountException.java
account-service/src/main/java/com/bank/account/exception/BusinessRuleException.java
account-service/src/main/java/com/bank/account/exception/ApiError.java
account-service/src/main/java/com/bank/account/exception/GlobalExceptionHandler.java
```

### STEP 4: Complete code

**File:** `account-service/src/main/java/com/bank/account/exception/AccountNotFoundException.java`

```java
package com.bank.account.exception;

public class AccountNotFoundException extends RuntimeException {

    public AccountNotFoundException(String accountNumber) {
        super("Account " + accountNumber + " was not found");
    }
}
```

**File:** `account-service/src/main/java/com/bank/account/exception/DuplicateAccountException.java`

```java
package com.bank.account.exception;

public class DuplicateAccountException extends RuntimeException {

    public DuplicateAccountException(String accountNumber) {
        super("Account " + accountNumber + " already exists");
    }
}
```

**File:** `account-service/src/main/java/com/bank/account/exception/BusinessRuleException.java`

```java
package com.bank.account.exception;

public class BusinessRuleException extends RuntimeException {

    private final String code;

    public BusinessRuleException(String code, String message) {
        super(message);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}
```

**File:** `account-service/src/main/java/com/bank/account/exception/ApiError.java`

```java
package com.bank.account.exception;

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

**File:** `account-service/src/main/java/com/bank/account/exception/GlobalExceptionHandler.java`

```java
package com.bank.account.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.ErrorResponse;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(AccountNotFoundException.class)
    public ResponseEntity<ApiError> handleNotFound(AccountNotFoundException ex, HttpServletRequest request) {
        return build(HttpStatus.NOT_FOUND, "ACCOUNT_NOT_FOUND", ex.getMessage(), request, Map.of());
    }

    @ExceptionHandler(DuplicateAccountException.class)
    public ResponseEntity<ApiError> handleDuplicate(DuplicateAccountException ex, HttpServletRequest request) {
        return build(HttpStatus.CONFLICT, "DUPLICATE_ACCOUNT", ex.getMessage(), request, Map.of());
    }

    @ExceptionHandler(BusinessRuleException.class)
    public ResponseEntity<ApiError> handleBusinessRule(BusinessRuleException ex, HttpServletRequest request) {
        return build(HttpStatus.UNPROCESSABLE_ENTITY, ex.getCode(), ex.getMessage(), request, Map.of());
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

    @ExceptionHandler(OptimisticLockingFailureException.class)
    public ResponseEntity<ApiError> handleOptimisticLock(OptimisticLockingFailureException ex,
                                                         HttpServletRequest request) {
        return build(HttpStatus.CONFLICT, "CONCURRENT_UPDATE",
                "The account was changed by another request. Please retry.", request, Map.of());
    }

    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<ApiError> handleDataIntegrity(DataIntegrityViolationException ex,
                                                        HttpServletRequest request) {
        log.warn("Data integrity violation on {}: {}", request.getRequestURI(), ex.getMostSpecificCause().getMessage());
        return build(HttpStatus.CONFLICT, "DATA_CONFLICT",
                "The request conflicts with existing data. Please retry.", request, Map.of());
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiError> handleUnreadable(HttpMessageNotReadableException ex,
                                                     HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST, "MALFORMED_REQUEST",
                "The request body is missing or is not valid JSON", request, Map.of());
    }

    @ExceptionHandler(MissingRequestHeaderException.class)
    public ResponseEntity<ApiError> handleMissingHeader(MissingRequestHeaderException ex,
                                                        HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST, "MISSING_HEADER",
                "Required header " + ex.getHeaderName() + " is missing", request, Map.of());
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ApiError> handleTypeMismatch(MethodArgumentTypeMismatchException ex,
                                                       HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST, "INVALID_PARAMETER",
                "Parameter '" + ex.getName() + "' has an invalid value", request, Map.of());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> handleUnexpected(Exception ex, HttpServletRequest request) {
        if (ex instanceof ErrorResponse errorResponse) {
            String detail = errorResponse.getBody().getDetail();
            HttpStatusCode status = errorResponse.getStatusCode();
            return build(status, "REQUEST_REJECTED",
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

#### The exception classes

- `extends RuntimeException` – Unchecked exceptions. Services do not need `throws` clauses, and by
  default `@Transactional` **rolls back on unchecked exceptions** (but *not* on checked ones).
- `super("Account " + accountNumber + " was not found")` – Passes the message to `RuntimeException`;
  `getMessage()` returns it later.
- `BusinessRuleException(String code, String message)` – `code` is a stable, machine-readable value
  (`INSUFFICIENT_FUNDS`). Client programs check the code; people read the message. Messages may
  change; codes must not.

#### `ApiError`

- A record with every field of our error JSON. `fieldErrors` holds validation errors (an empty map
  when there are none).

#### `GlobalExceptionHandler`

- `import jakarta.servlet.http.HttpServletRequest;` – Gives us the request path for the error body.
- `import org.slf4j.Logger / LoggerFactory` – SLF4J logging API (Spring Boot uses Logback underneath).
- `@RestControllerAdvice` – This class handles exceptions thrown by **every** controller, and the
  return values are written as JSON (it is `@ControllerAdvice` + `@ResponseBody`).
- `private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);` – One
  logger for the class; the log lines show the class name.
- `@ExceptionHandler(AccountNotFoundException.class)` – This method handles that exception type
  (and its subclasses).
  - Parameter `AccountNotFoundException ex`: the thrown exception, injected by Spring.
  - Parameter `HttpServletRequest request`: the current request, also injected by Spring.
  - Returns `ResponseEntity<ApiError>`: status code + JSON body.
- `handleBusinessRule` – 422, using the exception's own code.
- `handleValidation`:
  - `ex.getBindingResult().getFieldErrors()` – One `FieldError` per broken rule.
  - `Collectors.toMap(key, value, merge, LinkedHashMap::new)`:
    - key: the field name;
    - value: the message; `Objects.requireNonNullElse(..., "is invalid")` protects against `null`,
      because `toMap` throws on `null` values;
    - merge: when one field breaks two rules, both messages are joined with `"; "` (without a merge
      function, `toMap` throws `IllegalStateException` on duplicate keys);
    - `LinkedHashMap::new`: keeps the insertion order.
- `handleOptimisticLock` – Two requests changed the same account simultaneously. 409 tells the client
  "retry".
- `handleDataIntegrity` – A database constraint failed (for example, the unique `reference` when two
  identical debits race). We log the database message for operators but return a **generic**
  message, because database errors can reveal table and column names.
- `handleUnreadable` – Broken JSON, a missing body, or an unknown enum value.
- `handleMissingHeader` – `X-Correlation-Id` is missing on the debit endpoint.
- `handleTypeMismatch` – For example, `GET /api/accounts?status=FROZEN`: Spring cannot convert
  `"FROZEN"` to `AccountStatus`.
- `handleUnexpected(Exception ex, ...)` – The safety net.
  - `if (ex instanceof ErrorResponse errorResponse)` – Spring's own web exceptions (unknown URL →
    `NoResourceFoundException` 404, wrong method → 405, wrong content type → 415,
    `ResponseStatusException`) implement `ErrorResponse` and carry the correct status. We keep that
    status. Without this check, an unknown URL would become a 500.
  - Anything else is a bug: log the full stack trace (`ex` as the last argument), and return a
    generic 500 message so internal details never leak.
- `build(...)` – One private helper that creates every response, so all errors look the same.
  `HttpStatus.resolve` returns `null` for non-standard codes, so we fall back to `"Error"`.

### STEP 6: Annotations used

- `@RestControllerAdvice` – global, JSON-producing exception handling.
- `@ExceptionHandler` – maps an exception type to a handler method.

See [Chapter 10](#exceptionhandler).

### STEP 7: Spring internals

1. An exception escapes the controller and reaches the `DispatcherServlet`.
2. The `DispatcherServlet` asks its `HandlerExceptionResolver`s in order. The first is
   `ExceptionHandlerExceptionResolver`.
3. It looks for an `@ExceptionHandler` first in the controller itself, then in `@ControllerAdvice`
   beans. It chooses the method whose exception type is **closest** in the class hierarchy, so
   `AccountNotFoundException` goes to `handleNotFound`, not to `handleUnexpected`.
4. The return value is written by the same message converters as normal responses (Jackson → JSON).

### STEP 8: Communication

Every layer can throw; only this class translates exceptions to HTTP. Services stay free of HTTP
details.

### STEP 9: Execution flow

```text
AccountService.debit → Account.debit → throw BusinessRuleException("INSUFFICIENT_FUNDS")
  → @Transactional proxy rolls back
  → controller does not catch it
  → DispatcherServlet → ExceptionHandlerExceptionResolver
  → GlobalExceptionHandler.handleBusinessRule → 422 + ApiError JSON
```

### STEP 10: Sample output

```json
{
  "timestamp": "2026-01-15T10:05:00.000Z",
  "status": 422,
  "error": "Unprocessable Entity",
  "code": "INSUFFICIENT_FUNDS",
  "message": "The account does not have enough funds",
  "path": "/api/accounts/12345678901/debits",
  "fieldErrors": {}
}
```

### STEP 11: Testing

`@WebMvcTest` tests in Chapter 3 check status codes and the `code` field for each error.

### STEP 12: Common mistakes and interview questions

- Returning `ex.getMessage()` of unknown exceptions to clients: leaks internals (OWASP *Security
  Misconfiguration*).
- Catching exceptions inside controllers and returning `null`: the error turns into a confusing 200.
- A catch-all `Exception` handler without the `ErrorResponse` check turns 404/405 into 500.
- *`@ControllerAdvice` vs `@RestControllerAdvice`?* → The latter adds `@ResponseBody`, so return
  values are written to the response body (JSON) instead of being treated as view names.
- *Which handler runs when several match?* → The one with the most specific exception type.

---

## 2.6 Example 2.5 – The service layer and transactions

### STEP 1: The problem

We need one place for business operations, where each operation either completes fully or not at
all, and where a debit with the same payment ID is processed only once.

### STEP 2: The approach

- `AccountService` with `@Service`.
- `@Transactional` on each public method that writes data; `@Transactional(readOnly = true)` on
  reads.
- Idempotent debit: look up the payment ID first; if it was already processed, return the earlier
  result instead of debiting again.

### STEP 3: File path

```text
account-service/src/main/java/com/bank/account/service/AccountService.java
```

### STEP 4: Complete code

**File:** `account-service/src/main/java/com/bank/account/service/AccountService.java`

```java
package com.bank.account.service;

import com.bank.account.domain.Account;
import com.bank.account.domain.AccountStatus;
import com.bank.account.domain.AccountTransaction;
import com.bank.account.dto.AccountResponse;
import com.bank.account.dto.CreateAccountRequest;
import com.bank.account.dto.DebitRequest;
import com.bank.account.dto.DebitResponse;
import com.bank.account.exception.AccountNotFoundException;
import com.bank.account.exception.BusinessRuleException;
import com.bank.account.exception.DuplicateAccountException;
import com.bank.account.repository.AccountRepository;
import com.bank.account.repository.AccountTransactionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;

@Service
public class AccountService {

    private static final Logger log = LoggerFactory.getLogger(AccountService.class);

    private final AccountRepository accountRepository;
    private final AccountTransactionRepository transactionRepository;

    public AccountService(AccountRepository accountRepository,
                          AccountTransactionRepository transactionRepository) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
    }

    @Transactional
    public AccountResponse createAccount(CreateAccountRequest request) {
        if (accountRepository.existsByAccountNumber(request.accountNumber())) {
            throw new DuplicateAccountException(request.accountNumber());
        }
        Account account = new Account(
                request.accountNumber(),
                request.ownerName().trim(),
                request.currency(),
                request.openingBalance());
        Account saved = accountRepository.save(account);
        log.info("Created account {}", saved.getAccountNumber());
        return AccountResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public AccountResponse getAccount(String accountNumber) {
        return AccountResponse.from(findAccount(accountNumber));
    }

    @Transactional(readOnly = true)
    public List<AccountResponse> findByStatus(AccountStatus status) {
        return accountRepository.findByStatus(status).stream()
                .map(AccountResponse::from)
                .toList();
    }

    @Transactional
    public AccountResponse updateStatus(String accountNumber, AccountStatus newStatus) {
        Account account = findAccount(accountNumber);
        account.changeStatus(newStatus);
        log.info("Account {} status changed to {}", account.getAccountNumber(), newStatus);
        return AccountResponse.from(account);
    }

    @Transactional
    public void closeAccount(String accountNumber) {
        Account account = findAccount(accountNumber);
        account.close();
        log.info("Account {} closed", account.getAccountNumber());
    }

    @Transactional
    public DebitResponse debit(String accountNumber, DebitRequest request) {
        Optional<AccountTransaction> existing = transactionRepository.findByReference(request.paymentId());
        if (existing.isPresent()) {
            return replay(existing.get(), accountNumber, request);
        }

        Account account = findAccount(accountNumber);
        if (!account.getCurrency().equals(request.currency())) {
            throw new BusinessRuleException("CURRENCY_MISMATCH", "The payment currency does not match the account");
        }

        AccountTransaction transaction = account.debit(request.amount(), request.paymentId());
        transactionRepository.saveAndFlush(transaction);
        log.info("Debited account {} for payment {}", account.getAccountNumber(), request.paymentId());

        return new DebitResponse(request.paymentId(), account.getAccountNumber(), transaction.getAmount(),
                account.getBalance(), transaction.getCreatedAt(), false);
    }

    private DebitResponse replay(AccountTransaction transaction, String accountNumber, DebitRequest request) {
        Account account = transaction.getAccount();
        boolean sameDebit = account.getAccountNumber().equals(accountNumber)
                && account.getCurrency().equals(request.currency())
                && transaction.getAmount().compareTo(request.amount()) == 0;
        if (!sameDebit) {
            throw new BusinessRuleException("PAYMENT_ID_REUSED",
                    "The payment id was already used for a different debit");
        }
        log.info("Replayed debit for payment {}", request.paymentId());
        return new DebitResponse(request.paymentId(), account.getAccountNumber(), transaction.getAmount(),
                account.getBalance(), transaction.getCreatedAt(), true);
    }

    private Account findAccount(String accountNumber) {
        return accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new AccountNotFoundException(accountNumber));
    }
}
```

### STEP 5: Line-by-line explanation

- `@Service` – Registers this class as a bean in the service layer.
- `private final AccountRepository accountRepository;` and `transactionRepository` – Dependencies,
  `final` so they are set once.
- `public AccountService(AccountRepository ..., AccountTransactionRepository ...)` – The **only**
  constructor, so Spring uses it for injection without `@Autowired`. Spring finds the two repository
  beans by type and passes them in.

`createAccount(CreateAccountRequest request)`

- `@Transactional` – The method runs in one database transaction. It commits when the method returns
  normally and rolls back when an unchecked exception escapes.
- `existsByAccountNumber` – A friendly duplicate check. Two parallel requests could both pass it, so
  the **unique constraint** on `account_number` is the real guarantee: the second insert fails with
  `DataIntegrityViolationException` → 409.
- `request.ownerName().trim()` – Removes leading and trailing spaces before saving.
- `accountRepository.save(account)` – The entity is new (`id == null`), so Spring Data calls
  `EntityManager.persist`. Because of `IDENTITY`, Hibernate runs the `INSERT` immediately to get
  the generated ID.
- `log.info("Created account {}", ...)` – `{}` is an SLF4J placeholder. The string is only built if
  INFO is enabled, and it is safer than string concatenation.
- `return AccountResponse.from(saved);` – Never return the entity itself.

`getAccount` and `findByStatus`

- `@Transactional(readOnly = true)` – A read-only hint. Hibernate skips dirty checking (faster), and
  some databases and drivers can route the query to a read replica.
- `.stream().map(AccountResponse::from).toList()` – Converts each entity to a DTO. `toList()`
  (Java 16+) returns an unmodifiable list.

`updateStatus(String accountNumber, AccountStatus newStatus)`

- Loads the account and calls the domain method. There is **no `save()`**: the account is managed,
  so dirty checking writes the `UPDATE` at commit. If another request changed the account in
  between, the version check fails at commit with `ObjectOptimisticLockingFailureException` → 409.

`closeAccount(String accountNumber)`

- A **soft close**: the row stays (banks must keep history), and only the status becomes `CLOSED`.

`debit(String accountNumber, DebitRequest request)`

1. `transactionRepository.findByReference(request.paymentId())` – Was this payment already
   processed?
2. If yes → `replay(...)`: return the original result with `replayed = true`. No money moves.
3. Otherwise, load the account (404 if it does not exist).
4. Currency check – A NOK payment cannot debit a EUR account.
5. `account.debit(...)` – Enforces ACTIVE status and sufficient funds, and changes the balance.
6. `transactionRepository.saveAndFlush(transaction)` – `persist` the new transaction and **flush**
   now: the `INSERT` into `account_transactions` and the versioned `UPDATE accounts` run inside this
   method. If a parallel request with the same payment ID won the race, the unique constraint fails
   here (`DataIntegrityViolationException` → 409); if a parallel debit changed the balance, the
   version check fails (`ObjectOptimisticLockingFailureException` → 409). In both cases the whole
   transaction rolls back and no money moves. A client that retries then gets the replayed result.
7. Returns `replayed = false`.

`replay(AccountTransaction transaction, String accountNumber, DebitRequest request)`

- `transaction.getAccount()` – Loads the lazy account; this works because we are still inside the
  transaction.
- `sameDebit` – The same payment ID must mean the **same** debit: same account, same currency, same
  amount. Otherwise a client bug (reusing an ID) would silently return someone else's result, so we
  reject it with `PAYMENT_ID_REUSED`.

`findAccount(String accountNumber)`

- `orElseThrow(() -> new AccountNotFoundException(accountNumber))` – Returns the account or throws.
  The lambda creates the exception only when it is needed.

### STEP 6: Annotations used

- `@Service` – [Chapter 10](#service)
- `@Transactional` – [Chapter 10](#transactional)

### STEP 7: Spring internals – how `@Transactional` works

1. At startup, Spring sees `@Transactional` methods and creates a **proxy** (a CGLIB subclass) around
   `AccountService`. Other beans receive the proxy, not the real object.
2. When the controller calls `accountService.debit(...)`, the proxy's `TransactionInterceptor` runs:
   1. `JpaTransactionManager` gets a connection from HikariCP and starts a transaction
      (`setAutoCommit(false)`).
   2. It binds an `EntityManager` to the current thread.
   3. It calls the real `debit` method.
   4. On normal return → flush + `commit()`. On an unchecked exception → `rollback()`.
3. **Self-invocation does not work:** if a method inside `AccountService` calls another
   `@Transactional` method on `this`, the call does not go through the proxy, so the annotation on
   the inner method is ignored.
4. Proxies can only intercept **public** (and, since Spring 6, protected/package-visible on CGLIB)
   non-final methods. Keep transactional methods `public`.
