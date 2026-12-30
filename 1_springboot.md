# Chapter 1 – Spring Boot Foundations

[← Back to README](../README.md) | [Next: Chapter 2 – REST API →](02-rest-api-account-service.md)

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

#### `@SpringBootApplication`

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

Full 8-point entry: [Chapter 10](10-annotation-reference.md#springbootapplication).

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

[Next: Chapter 2 – REST API →](02-rest-api-account-service.md)
