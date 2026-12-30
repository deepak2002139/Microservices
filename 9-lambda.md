# Chapter 9 – AWS Lambda: Serverless Payment Validation

[← Chapter 8](08-aws.md) | [Back to README](../README.md) | [Next: Chapter 10 – Annotation reference →](10-annotations-reference.md)

In Chapter 8 `payment-aws-service` published a `PaymentCompletedEvent` to the SNS topic
`payment-completed`. In this chapter a **Lambda function** also receives every event (through its own SQS
queue), checks the business rules again, and logs `ACCEPTED` or `REJECTED`. A message that is not
readable is reported back to SQS as a **partial batch failure**. SQS retries it, and after 3 attempts it
moves to a dead-letter queue.

| Project | Folder | Package | Runs on |
|---------|--------|---------|---------|
| payment-validation-lambda | `aws/payment-validation-lambda` | `com.bank.payment.lambda` | AWS Lambda (runtime `java21`) or LocalStack |

```text
payment-aws-service ──publish──▶ SNS payment-completed ──┬──▶ SQS payment-events      ──▶ account-aws-consumer (Chapter 8)
                                                         └──▶ SQS payment-validation  ──▶ Lambda payment-validation
                                                                     │ 3 failed receives
                                                                     ▼
                                                              SQS payment-validation-dlq
```

---

## 9.1 Theory: how Lambda works

| Term | Meaning | In this chapter |
|------|---------|-----------------|
| **Function** | Your code plus settings (runtime, memory, timeout, role). | `payment-validation` |
| **Handler** | The method Lambda calls for each invocation, written as `package.Class::method`. | `com.bank.payment.lambda.PaymentValidationHandler::handleRequest` |
| **Event** | The JSON input. Lambda converts it to a Java object. | `SQSEvent` (up to 10 messages) |
| **Event source mapping** | A Lambda-owned poller that reads SQS and calls your function with a batch. | Queue `payment-validation` → function |
| **Execution role** | The IAM role the function runs as. Its credentials are injected automatically. | `payment-validation-lambda-role` |
| **Cold start** | The first call in a new environment: JVM start, class loading, static fields. | Kept small by **not** using Spring here |
| **Warm start** | Lambda reuses the environment. Static fields (like `ObjectMapper`) are kept. | `OBJECT_MAPPER` is created once |
| **Partial batch response** | The function returns the IDs of failed messages only. SQS deletes the others. | `SQSBatchResponse` + `ReportBatchItemFailures` |

**How one invocation works internally**

1. The event source mapping long-polls SQS and receives up to 10 messages. They become invisible for the
   queue's visibility timeout (180 s here).
2. Lambda starts (or reuses) a micro-VM with the Java 21 runtime and loads your shaded JAR.
3. On a cold start the runtime calls the **public no-argument constructor** of the handler class once.
4. The runtime deserializes the JSON into `SQSEvent` and calls `handleRequest(event, context)`.
5. Your method returns `SQSBatchResponse`. The runtime serializes it to
   `{"batchItemFailures":[{"itemIdentifier":"<messageId>"}]}`.
6. The poller deletes every message that is **not** in the list. Listed messages become visible again
   after the visibility timeout and are retried. After `maxReceiveCount` (3) they go to the DLQ.
7. If the method **throws**, the whole batch counts as failed and all 10 messages are retried. That is
   why the handler catches errors per message.

**Why no Spring Boot here?** Spring starts a full application context. In a function that runs for a few
milliseconds per message, that startup adds seconds to every cold start. Plain Java with two small
libraries starts fast. (Spring Cloud Function exists if you need Spring inside Lambda.)

**Rule of thumb:** set the queue visibility timeout to at least **6 × the function timeout**
(30 s × 6 = 180 s). Otherwise SQS can deliver the same message again while the first call still runs.

---

## 9.2 Example 9.1 – The Lambda project

**1. Problem.** Every completed payment must be validated again outside the payment service (amount
limits, currency, account format), without running a server all the time.

**2. Approach.** A plain Java 21 Lambda handler for SQS batches, a pure `PaymentValidator` class that is
easy to unit test, Jackson for JSON, and the Maven Shade plugin to build one JAR with all dependencies.

**3. File paths.**

```text
aws/payment-validation-lambda/
├── pom.xml
├── deploy-lambda.sh
├── events/sqs-event.json
└── src/
    ├── main/java/com/bank/payment/lambda/
    │   ├── PaymentCompletedEvent.java
    │   ├── PaymentValidator.java
    │   └── PaymentValidationHandler.java
    └── test/java/com/bank/payment/lambda/
        ├── PaymentValidatorTest.java
        └── PaymentValidationHandlerTest.java
```

**4. Complete code.**

**File:** `aws/payment-validation-lambda/pom.xml`

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.bank</groupId>
    <artifactId>payment-validation-lambda</artifactId>
    <version>1.0.0</version>
    <packaging>jar</packaging>

    <properties>
        <maven.compiler.release>21</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <aws-lambda-java-core.version>1.2.3</aws-lambda-java-core.version>
        <aws-lambda-java-events.version>3.14.0</aws-lambda-java-events.version>
        <jackson.version>2.18.2</jackson.version>
        <junit.version>5.11.4</junit.version>
        <mockito.version>5.14.2</mockito.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>com.amazonaws</groupId>
            <artifactId>aws-lambda-java-core</artifactId>
            <version>${aws-lambda-java-core.version}</version>
        </dependency>
        <dependency>
            <groupId>com.amazonaws</groupId>
            <artifactId>aws-lambda-java-events</artifactId>
            <version>${aws-lambda-java-events.version}</version>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
            <version>${jackson.version}</version>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.datatype</groupId>
            <artifactId>jackson-datatype-jsr310</artifactId>
            <version>${jackson.version}</version>
        </dependency>

        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <version>${junit.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.mockito</groupId>
            <artifactId>mockito-junit-jupiter</artifactId>
            <version>${mockito.version}</version>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.13.0</version>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-surefire-plugin</artifactId>
                <version>3.5.2</version>
            </plugin>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>3.6.0</version>
                <configuration>
                    <createDependencyReducedPom>false</createDependencyReducedPom>
                    <filters>
                        <filter>
                            <artifact>*:*</artifact>
                            <excludes>
                                <exclude>META-INF/*.SF</exclude>
                                <exclude>META-INF/*.DSA</exclude>
                                <exclude>META-INF/*.RSA</exclude>
                            </excludes>
                        </filter>
                    </filters>
                </configuration>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals>
                            <goal>shade</goal>
                        </goals>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
```

**File:** `aws/payment-validation-lambda/src/main/java/com/bank/payment/lambda/PaymentCompletedEvent.java`

```java
package com.bank.payment.lambda;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentCompletedEvent(
        String eventId,
        String paymentId,
        String debtorAccount,
        String creditorAccount,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {
}
```

**File:** `aws/payment-validation-lambda/src/main/java/com/bank/payment/lambda/PaymentValidator.java`

```java
package com.bank.payment.lambda;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

public class PaymentValidator {

    static final BigDecimal MAX_AMOUNT = new BigDecimal("1000000.00");
    private static final Pattern ACCOUNT_NUMBER = Pattern.compile("\\d{11}");

    public List<String> validate(PaymentCompletedEvent payment) {
        List<String> violations = new ArrayList<>();

        if (payment.paymentId() == null || payment.paymentId().isBlank()) {
            violations.add("paymentId is required");
        }
        if (!isAccountNumber(payment.debtorAccount())) {
            violations.add("debtorAccount must be 11 digits");
        }
        if (!isAccountNumber(payment.creditorAccount())) {
            violations.add("creditorAccount must be 11 digits");
        }
        if (payment.debtorAccount() != null && payment.debtorAccount().equals(payment.creditorAccount())) {
            violations.add("debtorAccount and creditorAccount must be different");
        }

        BigDecimal amount = payment.amount();
        if (amount == null) {
            violations.add("amount is required");
        } else if (amount.signum() <= 0) {
            violations.add("amount must be greater than 0");
        } else if (amount.compareTo(MAX_AMOUNT) > 0) {
            violations.add("amount must not be greater than 1000000.00");
        } else if (amount.stripTrailingZeros().scale() > 2) {
            violations.add("amount must have at most 2 decimals");
        }

        if (!"NOK".equals(payment.currency())) {
            violations.add("currency must be NOK");
        }
        return violations;
    }

    private static boolean isAccountNumber(String value) {
        return value != null && ACCOUNT_NUMBER.matcher(value).matches();
    }
}
```

**File:** `aws/payment-validation-lambda/src/main/java/com/bank/payment/lambda/PaymentValidationHandler.java`

```java
package com.bank.payment.lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.LambdaLogger;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.util.ArrayList;
import java.util.List;

public class PaymentValidationHandler implements RequestHandler<SQSEvent, SQSBatchResponse> {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private final ObjectMapper objectMapper;
    private final PaymentValidator validator;

    public PaymentValidationHandler() {
        this(OBJECT_MAPPER, new PaymentValidator());
    }

    PaymentValidationHandler(ObjectMapper objectMapper, PaymentValidator validator) {
        this.objectMapper = objectMapper;
        this.validator = validator;
    }

    @Override
    public SQSBatchResponse handleRequest(SQSEvent event, Context context) {
        LambdaLogger logger = context.getLogger();
        List<SQSBatchResponse.BatchItemFailure> failures = new ArrayList<>();
        List<SQSEvent.SQSMessage> messages = event.getRecords() == null ? List.of() : event.getRecords();

        for (SQSEvent.SQSMessage message : messages) {
            try {
                PaymentCompletedEvent payment = parse(message.getBody());
                List<String> violations = validator.validate(payment);
                if (violations.isEmpty()) {
                    logger.log("ACCEPTED paymentId=" + safe(payment.paymentId())
                            + " messageId=" + safe(message.getMessageId()));
                } else {
                    logger.log("REJECTED paymentId=" + safe(payment.paymentId())
                            + " messageId=" + safe(message.getMessageId()) + " reasons=" + violations);
                }
            } catch (JsonProcessingException | RuntimeException e) {
                logger.log("FAILED messageId=" + safe(message.getMessageId())
                        + " error=" + e.getClass().getSimpleName());
                failures.add(new SQSBatchResponse.BatchItemFailure(message.getMessageId()));
            }
        }
        return new SQSBatchResponse(failures);
    }

    private PaymentCompletedEvent parse(String body) throws JsonProcessingException {
        if (body == null || body.isBlank()) {
            throw new IllegalArgumentException("Message body is empty");
        }
        return objectMapper.readValue(body, PaymentCompletedEvent.class);
    }

    private static String safe(String value) {
        return value == null ? "null" : value.replaceAll("[\\r\\n]", "_");
    }
}
```

**File:** `aws/payment-validation-lambda/events/sqs-event.json`

```json
{
  "Records": [
    {
      "messageId": "m-1",
      "receiptHandle": "rh-1",
      "body": "{\"eventId\":\"evt-1\",\"paymentId\":\"pay-1\",\"debtorAccount\":\"12345678901\",\"creditorAccount\":\"10987654321\",\"amount\":1500.00,\"currency\":\"NOK\",\"occurredAt\":\"2026-01-15T10:15:30Z\"}",
      "attributes": {"ApproximateReceiveCount": "1"},
      "messageAttributes": {},
      "eventSource": "aws:sqs",
      "eventSourceARN": "arn:aws:sqs:eu-north-1:000000000000:payment-validation",
      "awsRegion": "eu-north-1"
    },
    {
      "messageId": "m-2",
      "receiptHandle": "rh-2",
      "body": "{not json",
      "attributes": {"ApproximateReceiveCount": "1"},
      "messageAttributes": {},
      "eventSource": "aws:sqs",
      "eventSourceARN": "arn:aws:sqs:eu-north-1:000000000000:payment-validation",
      "awsRegion": "eu-north-1"
    }
  ]
}
```

**5. Line-by-line explanation.**

*pom.xml*

- No `<parent>`: this is not a Spring Boot project, so we set every plugin version ourselves.
- `maven.compiler.release` 21 – Compiles for Java 21, the same version as the Lambda runtime `java21`.
- `aws-lambda-java-core` – Gives `RequestHandler`, `Context` and `LambdaLogger`. The real runtime
  provides the implementations.
- `aws-lambda-java-events` – Ready-made Java classes for AWS events: `SQSEvent`, `SQSBatchResponse`.
- `jackson-databind` + `jackson-datatype-jsr310` – Parse the JSON body into a record; the JSR-310 module
  understands `Instant` values such as `"2026-01-15T10:15:30Z"`.
- `junit-jupiter`, `mockito-junit-jupiter` (`test` scope) – Only for tests; not in the JAR.
- `maven-surefire-plugin` 3.5.2 – Runs JUnit 5 tests during `mvn test`.
- `maven-shade-plugin` – At `package`, copies all dependency classes into **one** JAR, because Lambda
  needs everything in one upload. `createDependencyReducedPom=false` stops it writing an extra
  `dependency-reduced-pom.xml`. The `META-INF/*.SF|DSA|RSA` excludes remove signature files of signed
  libraries; otherwise the merged JAR fails with "Invalid signature file digest".

*PaymentCompletedEvent*

- The same fields as the Chapter 8 event, but a **separate copy** in this project. Services share the
  JSON contract, not Java classes, so each can change its code independently.

*PaymentValidator*

- `MAX_AMOUNT` – `new BigDecimal("1000000.00")` from a **string**, so the value is exact. Package-private
  so tests can use it.
- `Pattern.compile("\\d{11}")` – Compiled once (it is `static final`) because compiling a pattern is
  slower than matching. `matches()` requires the **whole** string to be 11 digits.
- `validate(...)` – Returns a list of all problems, not just the first, so the log shows everything that
  is wrong.
- `payment.debtorAccount() != null && ...equals(...)` – The null check comes first to avoid a
  `NullPointerException`.
- `amount.signum() <= 0` – `signum()` returns -1, 0 or 1. Zero and negative amounts are invalid.
- `amount.compareTo(MAX_AMOUNT) > 0` – Always use `compareTo` for `BigDecimal`; `equals` also compares
  scale (`1.0` is not `equals` to `1.00`).
- `amount.stripTrailingZeros().scale() > 2` – `1500.00` becomes `15E+2` with scale -2 (fine);
  `10.005` keeps scale 3 (invalid). This allows `1500.00` but rejects fractions of an øre.
- `else if` chain – Once the amount is negative there is no point checking decimals.
- `!"NOK".equals(payment.currency())` – Constant first, so a `null` currency gives `false` instead of an
  exception.

*PaymentValidationHandler*

- `implements RequestHandler<SQSEvent, SQSBatchResponse>` – Input type and output type. The runtime uses
  these generic types to convert JSON in and out.
- `OBJECT_MAPPER` (static) – Built once per environment, reused on warm starts. `FAIL_ON_UNKNOWN_PROPERTIES`
  false means a new field added by the producer does not break this consumer.
- `public PaymentValidationHandler()` – **Mandatory**: Lambda creates the handler with a public no-argument
  constructor. It delegates to the second constructor.
- Package-private constructor – Lets tests pass their own `ObjectMapper` or validator. This is manual
  dependency injection (no framework).
- `context.getLogger()` – Lines written here go to CloudWatch Logs, log group `/aws/lambda/<function>`.
- `event.getRecords() == null ? List.of() : ...` – Defensive: a test or a wrong event may have no records.
- `for (... message : messages)` – Handle each message alone, so one bad message cannot fail the batch.
- `try { ... } catch (JsonProcessingException | RuntimeException e)` – A multi-catch. Bad JSON
  (`JsonProcessingException`) and any unexpected bug (`RuntimeException`) mark **only this message** as
  failed.
- `new SQSBatchResponse.BatchItemFailure(message.getMessageId())` – The ID SQS uses to find the message.
  It must be the `messageId`, not the receipt handle.
- `REJECTED` is **not** a failure – A payment that breaks a business rule will break it on every retry,
  so retrying is useless. We record the decision and let SQS delete the message.
- `FAILED` **is** a failure – The message cannot even be read. After 3 attempts it goes to the DLQ where a
  person can inspect it.
- `e.getClass().getSimpleName()` – We log the error type, not `e.getMessage()`. Jackson messages can contain
  parts of the message body, and logs must not leak payment data.
- `safe(...)` – Replaces line breaks. Without it a value like `"pay-1\nACCEPTED paymentId=fake"` could add
  a fake line to the log (**log injection**).
- `parse(...)` – Throws `IllegalArgumentException` for an empty body, otherwise lets Jackson map the JSON
  to the record (Jackson supports records since 2.12).

*events/sqs-event.json* – A sample event with the exact shape the event source mapping sends: one valid
message (`m-1`) and one broken message (`m-2`). Used in section 9.4 for a direct invoke.

**6. Annotations used.**

| Annotation | Where | Short meaning |
|------------|-------|---------------|
| `@Override` | `handleRequest` | The compiler checks that the method really implements `RequestHandler.handleRequest`. If you misspell the name or parameter types, compilation fails instead of Lambda failing at runtime. Not mandatory, but always recommended. |

There are no Spring annotations: Lambda finds the handler from the `--handler` setting, not by scanning.

**7. Spring Boot internals.** Not used here on purpose. Compare: in Chapter 8 the
`account-aws-consumer` is a Spring Boot app running all the time, polling SQS itself with `@Scheduled`.
Here AWS runs the poller (event source mapping), and the code only exists while a batch is processed.

**8. Communication.** Asynchronous: SNS → SQS (fan-out, raw delivery) → Lambda poller → function.
The producer does not know the Lambda exists. The response (`batchItemFailures`) goes back to the poller,
not to the producer.

**9. Execution flow.**

```text
1. SQS payment-validation holds 2 messages
2. Event source mapping receives both → calls handleRequest(SQSEvent[m-1, m-2], context)
3. m-1: parse OK → validate → no violations → log "ACCEPTED paymentId=pay-1 messageId=m-1"
4. m-2: parse throws JsonParseException → log "FAILED messageId=m-2 error=JsonParseException" → add m-2 to failures
5. return {"batchItemFailures":[{"itemIdentifier":"m-2"}]}
6. Poller deletes m-1; m-2 becomes visible again after 180 s
7. m-2 fails on receive 2 and 3 → SQS moves it to payment-validation-dlq
```

**10. Sample input and output.** Input: `events/sqs-event.json`. Output:

```json
{"batchItemFailures":[{"itemIdentifier":"m-2"}]}
```

CloudWatch log lines:

```text
ACCEPTED paymentId=pay-1 messageId=m-1
FAILED messageId=m-2 error=JsonParseException
```

**11. Testing.** See section 9.3.

**12. Common mistakes and interview questions.**

| Mistake | What happens | Fix |
|---------|--------------|-----|
| Throwing an exception from `handleRequest` | The whole batch is retried, also the good messages (duplicates) | Catch per message and return `batchItemFailures` |
| Returning failures without `ReportBatchItemFailures` on the mapping | Lambda ignores the response; all messages are deleted | Create the mapping with `--function-response-types ReportBatchItemFailures` |
| Putting the receipt handle in `itemIdentifier` | SQS treats the whole batch as failed | Use `messageId` |
| Visibility timeout shorter than the function timeout | The same message is processed twice in parallel | Visibility ≥ 6 × function timeout |
| Uploading the normal JAR instead of the shaded JAR | `ClassNotFoundException: com.fasterxml.jackson...` | Run `mvn package` and upload the JAR built by the Shade plugin |
| No public no-arg constructor | `Class ... has no public zero-argument constructor` | Keep the public default constructor |
| Creating `ObjectMapper` inside `handleRequest` | Slower on every call | Make it a static field |

Interview questions:

1. *What is a cold start and how do you reduce it?* – The first call in a new environment (JVM start,
   class loading, static init). Reduce it with fewer libraries, no heavy frameworks, more memory (more CPU),
   SnapStart, or provisioned concurrency.
2. *What happens to an SQS message when the Lambda throws?* – The whole batch becomes visible again after the
   visibility timeout and is retried until `maxReceiveCount`, then goes to the DLQ.
3. *Why is the validator a separate class?* – Pure logic without AWS types is easy to unit test and reuse.
4. *Lambda or a Spring Boot service?* – Lambda for short, event-driven, spiky work. A long-running service
   for steady traffic, long connections (gRPC streams, WebSockets) or work longer than 15 minutes.

---

## 9.3 Example 9.2 – Unit tests for the validator and the handler

**1. Problem.** We want to prove the rules and the partial batch behavior without deploying anything.

**2. Approach.** Plain JUnit 5. The validator needs no mocks. For the handler we mock only `Context`
(Mockito) and use a small `RecordingLogger` to capture log lines.

**3. File paths.** `src/test/java/com/bank/payment/lambda/PaymentValidatorTest.java` and
`PaymentValidationHandlerTest.java`.

**4. Complete code.**

**File:** `aws/payment-validation-lambda/src/test/java/com/bank/payment/lambda/PaymentValidatorTest.java`

```java
package com.bank.payment.lambda;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaymentValidatorTest {

    private final PaymentValidator validator = new PaymentValidator();

    @Test
    void validPaymentHasNoViolations() {
        assertTrue(validator.validate(payment("12345678901", "10987654321", "1500.00", "NOK")).isEmpty());
    }

    @Test
    void zeroAmountAndWrongCurrencyAreBothReported() {
        List<String> violations = validator.validate(payment("12345678901", "10987654321", "0", "SEK"));

        assertEquals(List.of("amount must be greater than 0", "currency must be NOK"), violations);
    }

    @Test
    void amountAboveLimitIsRejected() {
        List<String> violations = validator.validate(
                payment("12345678901", "10987654321", "1000000.01", "NOK"));

        assertEquals(List.of("amount must not be greater than 1000000.00"), violations);
    }

    @Test
    void moreThanTwoDecimalsIsRejected() {
        List<String> violations = validator.validate(payment("12345678901", "10987654321", "10.005", "NOK"));

        assertEquals(List.of("amount must have at most 2 decimals"), violations);
    }

    @Test
    void sameOrMalformedAccountsAreRejected() {
        assertEquals(List.of("debtorAccount and creditorAccount must be different"),
                validator.validate(payment("12345678901", "12345678901", "10.00", "NOK")));
        assertEquals(List.of("debtorAccount must be 11 digits"),
                validator.validate(payment("1234", "10987654321", "10.00", "NOK")));
    }

    private static PaymentCompletedEvent payment(String debtor, String creditor, String amount, String currency) {
        return new PaymentCompletedEvent("evt-1", "pay-1", debtor, creditor,
                new BigDecimal(amount), currency, Instant.parse("2026-01-15T10:15:30Z"));
    }
}
```

**File:** `aws/payment-validation-lambda/src/test/java/com/bank/payment/lambda/PaymentValidationHandlerTest.java`

```java
package com.bank.payment.lambda;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.LambdaLogger;
import com.amazonaws.services.lambda.runtime.events.SQSBatchResponse;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaymentValidationHandlerTest {

    private static final String VALID_BODY = """
            {"eventId":"evt-1","paymentId":"pay-1","debtorAccount":"12345678901",
             "creditorAccount":"10987654321","amount":1500.00,"currency":"NOK",
             "occurredAt":"2026-01-15T10:15:30Z"}
            """;
    private static final String INVALID_BODY = """
            {"eventId":"evt-2","paymentId":"pay-2","debtorAccount":"12345678901",
             "creditorAccount":"10987654321","amount":0,"currency":"SEK",
             "occurredAt":"2026-01-15T10:15:30Z"}
            """;

    private final PaymentValidationHandler handler = new PaymentValidationHandler();
    private final RecordingLogger logger = new RecordingLogger();
    private Context context;

    @BeforeEach
    void setUp() {
        context = mock(Context.class);
        when(context.getLogger()).thenReturn(logger);
    }

    @Test
    void validPaymentIsAcceptedAndNotReportedAsFailure() {
        SQSBatchResponse response = handler.handleRequest(event(message("m-1", VALID_BODY)), context);

        assertTrue(response.getBatchItemFailures().isEmpty());
        assertEquals(List.of("ACCEPTED paymentId=pay-1 messageId=m-1"), logger.lines);
    }

    @Test
    void ruleViolationIsRejectedButNotRetried() {
        SQSBatchResponse response = handler.handleRequest(event(message("m-2", INVALID_BODY)), context);

        assertTrue(response.getBatchItemFailures().isEmpty());
        assertEquals(List.of("REJECTED paymentId=pay-2 messageId=m-2 "
                + "reasons=[amount must be greater than 0, currency must be NOK]"), logger.lines);
    }

    @Test
    void onlyUnreadableMessagesAreReturnedAsBatchItemFailures() {
        SQSEvent event = event(
                message("m-1", VALID_BODY),
                message("m-2", "{not json"),
                message("m-3", INVALID_BODY),
                message("m-4", " "));

        SQSBatchResponse response = handler.handleRequest(event, context);

        List<String> failedIds = response.getBatchItemFailures().stream()
                .map(SQSBatchResponse.BatchItemFailure::getItemIdentifier)
                .toList();
        assertEquals(List.of("m-2", "m-4"), failedIds);
        assertTrue(logger.lines.contains("FAILED messageId=m-2 error=JsonParseException"));
        assertTrue(logger.lines.contains("FAILED messageId=m-4 error=IllegalArgumentException"));
    }

    @Test
    void lineBreaksInValuesCannotCreateFakeLogLines() {
        String body = VALID_BODY.replace("\"pay-1\"", "\"pay-1\\nACCEPTED paymentId=fake\"");

        handler.handleRequest(event(message("m-5", body)), context);

        assertEquals(List.of("ACCEPTED paymentId=pay-1_ACCEPTED paymentId=fake messageId=m-5"), logger.lines);
    }

    @Test
    void eventWithoutRecordsReturnsNoFailures() {
        SQSBatchResponse response = handler.handleRequest(new SQSEvent(), context);

        assertTrue(response.getBatchItemFailures().isEmpty());
    }

    private static SQSEvent event(SQSEvent.SQSMessage... messages) {
        SQSEvent event = new SQSEvent();
        event.setRecords(List.of(messages));
        return event;
    }

    private static SQSEvent.SQSMessage message(String id, String body) {
        SQSEvent.SQSMessage message = new SQSEvent.SQSMessage();
        message.setMessageId(id);
        message.setBody(body);
        return message;
    }

    static final class RecordingLogger implements LambdaLogger {

        final List<String> lines = new ArrayList<>();

        @Override
        public void log(String message) {
            lines.add(message);
        }

        @Override
        public void log(byte[] message) {
            lines.add(new String(message, StandardCharsets.UTF_8));
        }
    }
}
```

**5. Line-by-line explanation.**

- `payment(...)` helper – Builds an event with only the parts each test changes; `new BigDecimal(amount)`
  from a string keeps the exact scale (`"1500.00"` stays `1500.00`).
- `assertEquals(List.of(...), violations)` – Checks the exact messages **and** their order, so a changed
  rule is noticed.
- `sameOrMalformedAccountsAreRejected` – Two assertions for two account rules in one test.
- `VALID_BODY` text block (`"""`) – Multi-line JSON without escaping quotes. The JSON allows line breaks
  between fields.
- `mock(Context.class)` + `when(context.getLogger()).thenReturn(logger)` – Only `getLogger()` is used by the
  handler, so only that is stubbed.
- `RecordingLogger` – A tiny fake that implements both abstract `log` methods of `LambdaLogger` and keeps
  lines in a list. A fake is easier to read than verifying mock calls.
- `onlyUnreadableMessagesAreReturnedAsBatchItemFailures` – The key test: 4 messages, two failed (bad JSON
  and blank body), and the valid and rejected ones are **not** in the list.
- `lineBreaksInValuesCannotCreateFakeLogLines` – Puts `\n` (an escaped newline inside the JSON string) into
  `paymentId` and proves the log still has one line with `_`.
- `eventWithoutRecordsReturnsNoFailures` – `new SQSEvent()` has `null` records; the handler must not throw.

**6. Annotations used.**

| Annotation | Short meaning |
|------------|---------------|
| [`@Test`](10-annotations-reference.md#test) | Marks a JUnit 5 test method. |
| `@BeforeEach` | JUnit runs this method before **every** test, so each test gets a fresh mock. If removed, `context` is `null` and every test fails with `NullPointerException`. |
| `@Override` | Checks the logger methods really implement `LambdaLogger`. |

**7. Internals.** JUnit creates a **new instance** of the test class for each test method, so `logger` starts
empty every time. Surefire finds classes whose names end with `Test`.

**8. Communication.** None – no network, no LocalStack, no AWS account.

**9. Execution flow.** `mvn test` → compile main and test code → Surefire starts the JUnit Platform →
10 tests run → report.

**10. Sample input and output.**

```text
cd aws/payment-validation-lambda
mvn test

[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.lambda.PaymentValidationHandlerTest
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.lambda.PaymentValidatorTest
[INFO] Tests run: 10, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

**11. Testing.** This *is* the test layer. Section 9.4 adds a manual test against LocalStack.

**12. Common mistakes and interview questions.**

- Mistake: testing the handler only with valid messages. The partial batch failure path is the important
  part. Mistake: comparing `BigDecimal` with `assertEquals(new BigDecimal("10"), new BigDecimal("10.00"))` –
  it fails because the scale differs.
- *How do you test a Lambda without AWS?* – Call `handleRequest` directly with event objects and a fake
  `Context`; keep business logic in plain classes. Then do a smaller number of tests against LocalStack or a
  real test account.

---

## 9.4 Example 9.3 – Deploy to LocalStack and IAM

**1. Problem.** Run the function for real: SNS → SQS → Lambda, with retries and a DLQ.

**2. Approach.** Build the shaded JAR, copy it and a deploy script into the LocalStack container from
Chapter 8, and run the script with `awslocal`.

**3. File paths.** `aws/payment-validation-lambda/deploy-lambda.sh`, plus IAM JSON for real AWS.

**4. Complete code.**

**File:** `aws/payment-validation-lambda/deploy-lambda.sh`

```bash
#!/bin/bash
set -euo pipefail

FUNCTION_NAME=payment-validation
JAR_PATH=/tmp/payment-validation-lambda.jar

echo "Creating the validation queue and its dead-letter queue"
DLQ_URL=$(awslocal sqs create-queue --queue-name payment-validation-dlq --query QueueUrl --output text)
DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url "$DLQ_URL" --attribute-names QueueArn \
  --query Attributes.QueueArn --output text)
QUEUE_ATTRIBUTES=$(python3 -c 'import json, sys; print(json.dumps({"VisibilityTimeout": "180", "RedrivePolicy": json.dumps({"deadLetterTargetArn": sys.argv[1], "maxReceiveCount": "3"})}))' "$DLQ_ARN")
QUEUE_URL=$(awslocal sqs create-queue --queue-name payment-validation --attributes "$QUEUE_ATTRIBUTES" \
  --query QueueUrl --output text)
QUEUE_ARN=$(awslocal sqs get-queue-attributes --queue-url "$QUEUE_URL" --attribute-names QueueArn \
  --query Attributes.QueueArn --output text)

echo "Subscribing the queue to the payment-completed topic"
TOPIC_ARN=$(awslocal sns create-topic --name payment-completed --query TopicArn --output text)
awslocal sns subscribe --topic-arn "$TOPIC_ARN" --protocol sqs --notification-endpoint "$QUEUE_ARN" \
  --attributes RawMessageDelivery=true

echo "Creating the Lambda function"
awslocal lambda create-function --function-name "$FUNCTION_NAME" --runtime java21 \
  --handler com.bank.payment.lambda.PaymentValidationHandler::handleRequest \
  --role arn:aws:iam::000000000000:role/payment-validation-lambda-role \
  --zip-file "fileb://$JAR_PATH" --timeout 30 --memory-size 512
awslocal lambda wait function-active-v2 --function-name "$FUNCTION_NAME"

echo "Connecting the queue to the function"
awslocal lambda create-event-source-mapping --function-name "$FUNCTION_NAME" \
  --event-source-arn "$QUEUE_ARN" --batch-size 10 \
  --function-response-types ReportBatchItemFailures

echo "Lambda payment-validation is deployed"
```

IAM for real AWS (replace `111122223333` and the Region with your own). **Trust policy** – who may use the
role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "lambda.amazonaws.com" },
      "Action": "sts:AssumeRole"
    }
  ]
}
```

**Permissions policy** – what the function may do (least privilege: one queue, its own log group):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadValidationQueue",
      "Effect": "Allow",
      "Action": ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"],
      "Resource": "arn:aws:sqs:eu-north-1:111122223333:payment-validation"
    },
    {
      "Sid": "WriteOwnLogs",
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:eu-north-1:111122223333:log-group:/aws/lambda/payment-validation:*"
    }
  ]
}
```

**SQS queue policy** – lets only the `payment-completed` topic send to the queue:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "sns.amazonaws.com" },
      "Action": "sqs:SendMessage",
      "Resource": "arn:aws:sqs:eu-north-1:111122223333:payment-validation",
      "Condition": {
        "ArnEquals": { "aws:SourceArn": "arn:aws:sns:eu-north-1:111122223333:payment-completed" }
      }
    }
  ]
}
```

**5. Line-by-line explanation.**

- `set -euo pipefail` – Stop at the first failing command, unknown variable or failed pipe.
- DLQ first – The main queue's `RedrivePolicy` needs the DLQ ARN. `python3` builds the attribute JSON so
  quoting is correct (the inner redrive policy is a JSON **string** inside JSON).
- `VisibilityTimeout 180` – 6 × the function timeout of 30 s.
- `sns create-topic` – Returns the existing ARN if the topic from Chapter 8 already exists (the call is
  idempotent), so the script does not need to look it up.
- `RawMessageDelivery=true` – The SQS body is the event JSON itself, not an SNS envelope. The handler
  expects exactly that.
- `--handler package.Class::method` – How Lambda finds the code.
- `--role` – LocalStack accepts any role ARN; in AWS it must be the role with the policies above.
- `--zip-file fileb://...` – Lambda accepts a JAR as the deployment package.
- `--memory-size 512` – Lambda gives CPU in proportion to memory; Java starts noticeably faster with
  512 MB than with 128 MB.
- `lambda wait function-active-v2` – Waits until the function is `Active`; creating the mapping earlier
  can fail.
- `--batch-size 10` – Up to 10 messages per call.
- `--function-response-types ReportBatchItemFailures` – **Without this, Lambda ignores
  `batchItemFailures`.**
- Trust policy – Only the Lambda service may assume the role.
- Queue policy `aws:SourceArn` condition – Without it, any SNS topic in any account could send messages
  to the queue.

**6. Annotations used.** None.

**7. Internals.** LocalStack runs the function in a separate Docker container (that is why Chapter 8
mounted `/var/run/docker.sock`). Its event source mapping polls SQS like the AWS one.

**8. Communication.** Section 9.2, step 8.

**9. Execution flow / run commands.** Start LocalStack from Chapter 8 first (`docker compose up -d` in the
`aws` folder), then in PowerShell from the `aws/payment-validation-lambda` folder:

```powershell
mvn -B package
docker cp target/payment-validation-lambda-1.0.0.jar bank-localstack:/tmp/payment-validation-lambda.jar
docker cp deploy-lambda.sh bank-localstack:/tmp/deploy-lambda.sh
docker cp events/sqs-event.json bank-localstack:/tmp/sqs-event.json
docker exec bank-localstack bash -c "tr -d '\r' < /tmp/deploy-lambda.sh > /tmp/deploy.sh && bash /tmp/deploy.sh"
```

The `tr -d '\r'` removes Windows line endings; bash fails on `\r` with "set: pipefail: invalid option".

**10. Sample input and output.**

Direct invoke with the sample event:

```powershell
docker exec bank-localstack awslocal lambda invoke --function-name payment-validation --payload fileb:///tmp/sqs-event.json /tmp/out.json
docker exec bank-localstack cat /tmp/out.json
```

```json
{"batchItemFailures":[{"itemIdentifier":"m-2"}]}
```

Through SNS (the real path):

```powershell
docker exec bank-localstack awslocal sns publish --topic-arn arn:aws:sns:eu-north-1:000000000000:payment-completed --message '{"eventId":"evt-9","paymentId":"pay-9","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK","occurredAt":"2026-01-15T10:15:30Z"}'
docker exec bank-localstack awslocal logs filter-log-events --log-group-name /aws/lambda/payment-validation --query "events[].message" --output text
```

```text
ACCEPTED paymentId=pay-9 messageId=3f1c...
```

If PowerShell strips the inner double quotes of `--message`, run the command inside the container instead:
`docker exec -it bank-localstack bash`, then paste it there.

You can also call `POST http://localhost:8087/api/payments` from Chapter 8: the same event reaches both
`account-aws-consumer` and this Lambda.

**11. Testing.** Publish `{not json` to the topic; after 3 receives (about 3 × 180 s) check the DLQ:

```powershell
docker exec bank-localstack awslocal sqs get-queue-attributes --queue-url http://sqs.eu-north-1.localhost.localstack.cloud:4566/000000000000/payment-validation-dlq --attribute-names ApproximateNumberOfMessages
```

**12. Common mistakes and interview questions.**

| Mistake | Fix |
|---------|-----|
| Lambda container cannot start in LocalStack | Mount `/var/run/docker.sock` and include `lambda` in `SERVICES` |
| `Handler not found` | Check the exact `package.Class::method` and that you uploaded the shaded JAR |
| Messages never reach the queue in AWS | Add the queue policy that allows the SNS topic |
| Role has `sqs:*` on `*` | Grant only the three SQS actions on one queue |

*What is the maximum Lambda run time?* – 15 minutes. *How does Lambda scale with SQS?* – The poller adds
concurrent batches as the queue grows; limit it with the mapping's maximum concurrency or the function's
reserved concurrency so a database behind it is not overloaded.

---

## Chapter summary

- A Lambda handler implements `RequestHandler<I, O>` and needs a public no-argument constructor.
- With SQS, return `SQSBatchResponse` and enable `ReportBatchItemFailures` so only failed messages are
  retried. Never throw for one bad message.
- Separate "cannot read" (retry → DLQ) from "business rule broken" (decide and delete).
- Keep heavy objects in static fields, avoid big frameworks, and build one shaded JAR.
- Give the role access to exactly one queue and its own log group.

[← Chapter 8](08-aws.md) | [Back to README](../README.md) | [Next: Chapter 10 – Annotation reference →](10-annotations-reference.md)
