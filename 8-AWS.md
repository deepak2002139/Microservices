# Chapter 8 – AWS: S3, SQS, SNS, DynamoDB, Secrets Manager and MSK with Spring Boot

[← Chapter 7](07-grpc.md) | [Back to README](../README.md) | [Next: Chapter 9 – AWS Lambda →](09-aws-lambda.md)

Banks run many microservices on AWS. In this chapter you call AWS services with the **AWS SDK for
Java v2**, and run everything locally with **LocalStack** (a local AWS emulator in Docker).

| Application | Port | Package | Role |
|-------------|------|---------|------|
| payment-aws-service | 8087 | `com.bank.payment` | Saves a payment in **DynamoDB**, stores a receipt in **S3**, publishes an event to **SNS**, checks an API key from **Secrets Manager** |
| account-aws-consumer | 8088 | `com.bank.account` | Long-polls an **SQS** queue (subscribed to the SNS topic), credits the creditor account, deletes the message only after success; failed messages go to a **DLQ** |

**MSK** (managed Kafka) is summarized in section 8.6 (full code in Chapter 5), and
**Lambda** has its own chapter (Chapter 9).

---

## 8.1 Theory: the AWS SDK v2 in a Spring Boot service

| Term | Meaning |
|------|---------|
| Region | A geographic AWS location, for example `eu-north-1` (Stockholm). Every client is bound to one region. |
| Client | One object per service: `S3Client`, `SqsClient`, `SnsClient`, `DynamoDbClient`, `SecretsManagerClient`. Thread-safe and expensive to create → **one Spring bean each**, closed at shutdown. |
| Request / response | Immutable objects built with builders: `PutObjectRequest.builder()...build()` → `PutObjectResponse`. |
| Credentials provider | Where the client gets its access key. `DefaultCredentialsProvider` checks, in order: Java system properties, environment variables, web identity token (EKS), `~/.aws` profile files, ECS container role, EC2 instance role. |
| IAM | Identity and Access Management. A **role** with a **policy** says which actions (for example `s3:PutObject`) are allowed on which resources (ARNs). |
| ARN | Amazon Resource Name, for example `arn:aws:sns:eu-north-1:123456789012:payment-completed`. |
| Endpoint override | Send requests to another URL (LocalStack `http://localhost:4566`) instead of the real AWS endpoint. |

**Exceptions:**

| Exception | Meaning | HTTP answer in this chapter |
|-----------|---------|-----------------------------|
| `AwsServiceException` (and subclasses like `NoSuchKeyException`, `ConditionalCheckFailedException`) | AWS received the request and answered with an error (403 AccessDenied, 404, throttling, …) | 502 Bad Gateway (or a specific code: 404, 409) |
| `SdkClientException` | The request did not get an AWS answer: no network, DNS error, timeout, no credentials | 503 Service Unavailable |

**Timeouts and retries (always set them):**

- `apiCallAttemptTimeout` – Maximum time for **one** HTTP attempt.
- `apiCallTimeout` – Maximum time for the **whole** call including retries.
- `RetryMode.STANDARD` – Up to 3 attempts with exponential backoff and jitter for throttling, 5xx and
  network errors. Never retried: 4xx client errors like `AccessDenied` or `ValidationException`.

**Security rules:**

1. **Never** put access keys in code or `application.yml`. In AWS, the application gets temporary
   credentials from its role (ECS task role, EKS IRSA/Pod Identity, EC2 instance profile).
2. Least privilege: allow only the actions and resources the service needs (section 8.3 STEP 7).
3. Encrypt data at rest (S3 SSE, DynamoDB encryption is on by default) and use HTTPS (the SDK default).
4. Secrets come from Secrets Manager at runtime; never log them.

**SNS + SQS fan-out:** SNS is publish/subscribe (one message → many subscribers). SQS is a queue (one
message → one consumer group). Publishing to an SNS topic that has SQS queues subscribed lets many
services each get their own copy. SQS is **at-least-once**: a message can arrive twice, so consumers
must be idempotent.

**SQS message life cycle:**

1. `ReceiveMessage` – the message becomes **invisible** for the visibility timeout (30 s here).
2. Process it.
3. `DeleteMessage` with the **receipt handle** – done.
4. If the consumer crashes or does not delete, the message becomes visible again after 30 s and its
   `ApproximateReceiveCount` grows. After `maxReceiveCount` (3), SQS moves it to the **DLQ**.

---

## 8.2 Example 8.1 – LocalStack with all resources

### STEP 1: Problem

Developers need S3, SQS, SNS, DynamoDB and Secrets Manager on their laptop – without an AWS account
and without costs.

### STEP 2: Approach

Run LocalStack in Docker and create all resources with an **init hook** script that LocalStack runs
when it is ready.

### STEP 3: File paths

- `aws/docker-compose.yml`
- `aws/localstack/init-aws.sh`

### STEP 4: Complete code

**File:** `aws/docker-compose.yml`

```yaml
services:
  localstack:
    image: localstack/localstack:4
    container_name: bank-localstack
    ports:
      - "127.0.0.1:4566:4566"
    environment:
      SERVICES: s3,sqs,sns,dynamodb,secretsmanager,lambda,iam,logs
      AWS_DEFAULT_REGION: eu-north-1
      LOCALSTACK_AUTH_TOKEN: ${LOCALSTACK_AUTH_TOKEN:-}
    volumes:
      - ./localstack/init-aws.sh:/etc/localstack/init/ready.d/init-aws.sh
      - /var/run/docker.sock:/var/run/docker.sock
```

**File:** `aws/localstack/init-aws.sh`

```bash
#!/bin/bash
set -euo pipefail

REGION=eu-north-1
export AWS_DEFAULT_REGION=$REGION

echo "Creating S3 bucket"
awslocal s3api create-bucket --bucket bank-payment-receipts \
  --create-bucket-configuration LocationConstraint=$REGION

echo "Creating SQS queues"
DLQ_URL=$(awslocal sqs create-queue --queue-name payment-events-dlq --query QueueUrl --output text)
DLQ_ARN=$(awslocal sqs get-queue-attributes --queue-url "$DLQ_URL" --attribute-names QueueArn \
  --query Attributes.QueueArn --output text)
QUEUE_ATTRIBUTES=$(python3 -c 'import json, sys; print(json.dumps({"VisibilityTimeout": "30", "RedrivePolicy": json.dumps({"deadLetterTargetArn": sys.argv[1], "maxReceiveCount": "3"})}))' "$DLQ_ARN")
QUEUE_URL=$(awslocal sqs create-queue --queue-name payment-events --attributes "$QUEUE_ATTRIBUTES" \
  --query QueueUrl --output text)
QUEUE_ARN=$(awslocal sqs get-queue-attributes --queue-url "$QUEUE_URL" --attribute-names QueueArn \
  --query Attributes.QueueArn --output text)

echo "Creating SNS topic and SQS subscription"
TOPIC_ARN=$(awslocal sns create-topic --name payment-completed --query TopicArn --output text)
awslocal sns subscribe --topic-arn "$TOPIC_ARN" --protocol sqs --notification-endpoint "$QUEUE_ARN" \
  --attributes RawMessageDelivery=true

echo "Creating DynamoDB table"
awslocal dynamodb create-table --table-name payments \
  --attribute-definitions AttributeName=paymentId,AttributeType=S \
  --key-schema AttributeName=paymentId,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

echo "Creating secret with a random API key"
API_KEY=$(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')
awslocal secretsmanager create-secret --name bank/payment-service/api-key --secret-string "$API_KEY"

echo "AWS resources are ready"
```

### STEP 5: Line-by-line explanation

**docker-compose.yml**

- `image: localstack/localstack:4` – LocalStack major version 4. Newer LocalStack images may require
  a (free) account **auth token**; set it in your shell as `LOCALSTACK_AUTH_TOKEN` and Compose passes it
  in. `${LOCALSTACK_AUTH_TOKEN:-}` means "empty if not set".
- `"127.0.0.1:4566:4566"` – All AWS services on one port ("edge port"), reachable only from your own
  machine.
- `SERVICES` – Start only what we need (faster startup).
- `AWS_DEFAULT_REGION` – Default region inside the container.
- First volume – Mounts the script into `/etc/localstack/init/ready.d/`. LocalStack runs every script
  there when all services are ready.
- `/var/run/docker.sock` – LocalStack starts Lambda functions in separate containers (Chapter 9).

**init-aws.sh**

- `set -euo pipefail` – Stop at the first error (`-e`), fail on unset variables (`-u`), and on errors
  inside pipes.
- `awslocal` – The AWS CLI preconfigured to call LocalStack (`--endpoint-url` and test credentials).
- `s3api create-bucket ... LocationConstraint=$REGION` – Outside `us-east-1`, S3 needs the location
  constraint.
- `payment-events-dlq` – The dead letter queue, created first because the main queue refers to its
  ARN.
- `--query ... --output text` – Extracts one value from the JSON answer (JMESPath).
- `QUEUE_ATTRIBUTES=$(python3 ...)` – Builds the attribute JSON safely. `RedrivePolicy` is itself a
  JSON **string** inside JSON, which is error-prone to escape by hand.
  - `VisibilityTimeout: 30` – A received message is hidden for 30 seconds.
  - `maxReceiveCount: 3` – After the third failed receive, SQS moves the message to the DLQ.
- `sns subscribe --protocol sqs ... RawMessageDelivery=true` – The queue gets the message body
  exactly as published (without the SNS JSON envelope).
- `dynamodb create-table` – Table `payments` with partition key `paymentId` (string), on-demand
  billing (`PAY_PER_REQUEST`, no capacity planning).
- `secrets.token_urlsafe(32)` – A random 256-bit API key; no shared password is written in any file.

**Windows note:** the script must have **LF** line endings (not CRLF), otherwise bash fails with
`$'\r': command not found`. In VS Code, click `CRLF` in the status bar and choose `LF`. On Linux/macOS,
also run `chmod +x aws/localstack/init-aws.sh`.

### STEP 6: Annotations used

None (infrastructure files).

### STEP 7: Spring Boot internals

None yet – the applications in 8.3 and 8.4 connect to `http://localhost:4566`.

### STEP 8: Communication

Apps → HTTP → `localhost:4566` → LocalStack routes by the request's service signature (S3, SQS, …).

### STEP 9: Execution flow

`docker compose up -d` → LocalStack starts → services ready → `init-aws.sh` runs → "AWS resources are
ready" in the log.

### STEP 10: Sample input and output

```bash
cd aws
docker compose up -d
docker logs -f bank-localstack
```

```text
Creating S3 bucket
...
AWS resources are ready
Ready.
```

```bash
docker exec bank-localstack awslocal sqs list-queues
```

```json
{
    "QueueUrls": [
        "http://sqs.eu-north-1.localhost.localstack.cloud:4566/000000000000/payment-events-dlq",
        "http://sqs.eu-north-1.localhost.localstack.cloud:4566/000000000000/payment-events"
    ]
}
```

LocalStack always uses the account id `000000000000`.

### STEP 11: Testing

```bash
docker exec bank-localstack awslocal dynamodb list-tables
docker exec bank-localstack awslocal sns list-subscriptions
```

### STEP 12: Common mistakes and interview questions

| Mistake | Fix |
|---------|-----|
| CRLF line endings in the script | Save as LF |
| Region in the app ≠ region of the resources | Use `eu-north-1` everywhere |
| Port 4566 already used | Stop the other process or change the host port |
| Image asks for a license | Set `LOCALSTACK_AUTH_TOKEN` |

*Interview:* **Why a DLQ?** – A "poison" message that always fails would otherwise be retried forever
and block or slow processing. The DLQ keeps it for inspection and manual replay.

---

## 8.3 Example 8.2 – `payment-aws-service`: DynamoDB, S3, SNS and Secrets Manager

### STEP 1: Problem

`POST /api/aws-payments` must:

1. Check the caller's `X-Api-Key` header against a key stored in Secrets Manager.
2. Store the payment in DynamoDB – **exactly once** per `paymentId`.
3. Store a text receipt in S3 (encrypted).
4. Publish `PaymentCompletedEvent` to SNS.

AWS errors must become clear HTTP errors.

### STEP 2: Approach

1. One `@Configuration` creates all clients with region, credentials, endpoint, timeouts and retries.
2. LocalStack: static test credentials and path-style S3 URLs. AWS: `DefaultCredentialsProvider`.
3. A small class per AWS service: `PaymentRecordRepository` (DynamoDB), `ReceiptStorageService` (S3),
   `PaymentEventPublisher` (SNS), `ApiKeySecretService` (Secrets Manager, cached).
4. `AwsPaymentService` runs the steps in order. A DynamoDB **conditional write** prevents duplicates.
5. `GlobalExceptionHandler` maps exceptions to `ApiError` JSON.

### STEP 3: File paths

- `aws/payment-aws-service/pom.xml`
- `aws/payment-aws-service/src/main/resources/application.yml`
- `aws/payment-aws-service/src/main/java/com/bank/payment/PaymentAwsServiceApplication.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/config/AwsProperties.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/config/AwsClientConfig.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/dto/AwsPaymentRequest.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/dto/PaymentRecord.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/dto/PaymentResult.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/event/PaymentCompletedEvent.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/exception/ApiError.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/exception/DuplicatePaymentException.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/exception/InvalidApiKeyException.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/exception/ResourceNotFoundException.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/secret/ApiKey.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/secret/ApiKeySecretService.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/repository/PaymentRecordRepository.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/storage/ReceiptStorageService.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/messaging/PaymentEventPublisher.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/service/AwsPaymentService.java`
- `aws/payment-aws-service/src/main/java/com/bank/payment/controller/AwsPaymentController.java`

### STEP 4: Complete code

**File:** `aws/payment-aws-service/pom.xml`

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
    <artifactId>payment-aws-service</artifactId>
    <version>1.0.0</version>
    <name>payment-aws-service</name>
    <description>Payment service using DynamoDB, S3, SNS and Secrets Manager</description>

    <properties>
        <java.version>21</java.version>
        <aws.sdk.version>2.41.12</aws.sdk.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>software.amazon.awssdk</groupId>
                <artifactId>bom</artifactId>
                <version>${aws.sdk.version}</version>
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
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>software.amazon.awssdk</groupId>
            <artifactId>s3</artifactId>
        </dependency>
        <dependency>
            <groupId>software.amazon.awssdk</groupId>
            <artifactId>sns</artifactId>
        </dependency>
        <dependency>
            <groupId>software.amazon.awssdk</groupId>
            <artifactId>dynamodb</artifactId>
        </dependency>
        <dependency>
            <groupId>software.amazon.awssdk</groupId>
            <artifactId>secretsmanager</artifactId>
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

**File:** `aws/payment-aws-service/src/main/resources/application.yml`

```yaml
server:
  port: 8087

spring:
  application:
    name: payment-aws-service

app:
  aws:
    region: ${AWS_REGION:eu-north-1}
    endpoint: ${APP_AWS_ENDPOINT:http://localhost:4566}
    localstack: ${APP_AWS_LOCALSTACK:true}
    receipts-bucket: ${RECEIPTS_BUCKET:bank-payment-receipts}
    payments-table: ${PAYMENTS_TABLE:payments}
    payment-topic-arn: ${PAYMENT_TOPIC_ARN:arn:aws:sns:eu-north-1:000000000000:payment-completed}
    api-key-secret-id: ${API_KEY_SECRET_ID:bank/payment-service/api-key}
    secret-cache-ttl: 5m
    api-call-timeout: 10s
    api-call-attempt-timeout: 3s

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/PaymentAwsServiceApplication.java`

```java
package com.bank.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class PaymentAwsServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentAwsServiceApplication.class, args);
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/config/AwsProperties.java`

```java
package com.bank.payment.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

@ConfigurationProperties(prefix = "app.aws")
public record AwsProperties(
        String region,
        String endpoint,
        boolean localstack,
        String receiptsBucket,
        String paymentsTable,
        String paymentTopicArn,
        String apiKeySecretId,
        Duration secretCacheTtl,
        Duration apiCallTimeout,
        Duration apiCallAttemptTimeout) {
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/config/AwsClientConfig.java`

```java
package com.bank.payment.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.client.builder.AwsClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryMode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.sns.SnsClient;

import java.net.URI;
import java.time.Clock;

@Configuration
public class AwsClientConfig {

    private final AwsProperties properties;

    public AwsClientConfig(AwsProperties properties) {
        this.properties = properties;
    }

    @Bean
    public AwsCredentialsProvider awsCredentialsProvider() {
        if (properties.localstack()) {
            return StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));
        }
        return DefaultCredentialsProvider.builder().build();
    }

    @Bean
    public S3Client s3Client(AwsCredentialsProvider credentialsProvider) {
        return configure(S3Client.builder(), credentialsProvider)
                .forcePathStyle(properties.localstack())
                .build();
    }

    @Bean
    public DynamoDbClient dynamoDbClient(AwsCredentialsProvider credentialsProvider) {
        return configure(DynamoDbClient.builder(), credentialsProvider).build();
    }

    @Bean
    public SnsClient snsClient(AwsCredentialsProvider credentialsProvider) {
        return configure(SnsClient.builder(), credentialsProvider).build();
    }

    @Bean
    public SecretsManagerClient secretsManagerClient(AwsCredentialsProvider credentialsProvider) {
        return configure(SecretsManagerClient.builder(), credentialsProvider).build();
    }

    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    private <B extends AwsClientBuilder<B, ?>> B configure(B builder, AwsCredentialsProvider credentialsProvider) {
        builder.region(Region.of(properties.region()))
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallTimeout(properties.apiCallTimeout())
                        .apiCallAttemptTimeout(properties.apiCallAttemptTimeout())
                        .retryStrategy(RetryMode.STANDARD)
                        .build());
        if (StringUtils.hasText(properties.endpoint())) {
            builder.endpointOverride(URI.create(properties.endpoint()));
        }
        return builder;
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/dto/AwsPaymentRequest.java`

```java
package com.bank.payment.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.math.BigDecimal;

public record AwsPaymentRequest(
        @NotBlank @Pattern(regexp = "^[A-Za-z0-9-]{1,64}$", message = "must be 1-64 letters, digits or hyphens")
        String paymentId,

        @NotBlank @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String debtorAccount,

        @NotBlank @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String creditorAccount,

        @NotNull @DecimalMin(value = "0.01") @Digits(integer = 15, fraction = 2)
        BigDecimal amount,

        @NotBlank @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter ISO currency code")
        String currency) {
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/dto/PaymentRecord.java`

```java
package com.bank.payment.dto;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentRecord(
        String paymentId,
        String debtorAccount,
        String creditorAccount,
        BigDecimal amount,
        String currency,
        String status,
        Instant createdAt) {
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/dto/PaymentResult.java`

```java
package com.bank.payment.dto;

public record PaymentResult(String paymentId, String status, String receiptKey, String messageId) {
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/event/PaymentCompletedEvent.java`

```java
package com.bank.payment.event;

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

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/exception/ApiError.java`

```java
package com.bank.payment.exception;

import java.time.Instant;
import java.util.Map;

public record ApiError(Instant timestamp, int status, String code, String message, String path,
                       Map<String, String> fieldErrors) {
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/exception/DuplicatePaymentException.java`

```java
package com.bank.payment.exception;

public class DuplicatePaymentException extends RuntimeException {

    public DuplicatePaymentException(String paymentId) {
        super("Payment " + paymentId + " already exists");
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/exception/InvalidApiKeyException.java`

```java
package com.bank.payment.exception;

public class InvalidApiKeyException extends RuntimeException {

    public InvalidApiKeyException() {
        super("Missing or invalid API key");
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/exception/ResourceNotFoundException.java`

```java
package com.bank.payment.exception;

public class ResourceNotFoundException extends RuntimeException {

    public ResourceNotFoundException(String message) {
        super(message);
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`

```java
package com.bank.payment.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> handleValidation(MethodArgumentNotValidException ex, HttpServletRequest request) {
        Map<String, String> fieldErrors = new LinkedHashMap<>();
        ex.getBindingResult().getFieldErrors()
                .forEach(error -> fieldErrors.putIfAbsent(error.getField(), error.getDefaultMessage()));
        return build(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Request validation failed", request, fieldErrors);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiError> handleUnreadable(HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST, "MALFORMED_REQUEST", "Request body is missing or not valid JSON", request, Map.of());
    }

    @ExceptionHandler({InvalidApiKeyException.class, MissingRequestHeaderException.class})
    public ResponseEntity<ApiError> handleApiKey(HttpServletRequest request) {
        return build(HttpStatus.UNAUTHORIZED, "INVALID_API_KEY", "Missing or invalid API key", request, Map.of());
    }

    @ExceptionHandler(DuplicatePaymentException.class)
    public ResponseEntity<ApiError> handleDuplicate(DuplicatePaymentException ex, HttpServletRequest request) {
        return build(HttpStatus.CONFLICT, "DUPLICATE_PAYMENT", ex.getMessage(), request, Map.of());
    }

    @ExceptionHandler(ResourceNotFoundException.class)
    public ResponseEntity<ApiError> handleNotFound(ResourceNotFoundException ex, HttpServletRequest request) {
        return build(HttpStatus.NOT_FOUND, "NOT_FOUND", ex.getMessage(), request, Map.of());
    }

    @ExceptionHandler(AwsServiceException.class)
    public ResponseEntity<ApiError> handleAwsService(AwsServiceException ex, HttpServletRequest request) {
        String errorCode = ex.awsErrorDetails() != null ? ex.awsErrorDetails().errorCode() : "Unknown";
        log.error("AWS service error {} (HTTP {}, request id {})", errorCode, ex.statusCode(), ex.requestId());
        return build(HttpStatus.BAD_GATEWAY, "AWS_SERVICE_ERROR", "AWS request failed: " + errorCode, request, Map.of());
    }

    @ExceptionHandler(SdkClientException.class)
    public ResponseEntity<ApiError> handleAwsClient(SdkClientException ex, HttpServletRequest request) {
        log.error("AWS not reachable: {}", ex.getMessage());
        return build(HttpStatus.SERVICE_UNAVAILABLE, "AWS_UNAVAILABLE", "AWS is not reachable, try again later", request, Map.of());
    }

    private ResponseEntity<ApiError> build(HttpStatus status, String code, String message, HttpServletRequest request,
                                           Map<String, String> fieldErrors) {
        ApiError body = new ApiError(Instant.now(), status.value(), code, message, request.getRequestURI(), fieldErrors);
        return ResponseEntity.status(status).body(body);
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/secret/ApiKey.java`

```java
package com.bank.payment.secret;

public record ApiKey(String value) {

    @Override
    public String toString() {
        return "ApiKey[value=****]";
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/secret/ApiKeySecretService.java`

```java
package com.bank.payment.secret;

import com.bank.payment.config.AwsProperties;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

@Service
public class ApiKeySecretService {

    private final SecretsManagerClient secretsManager;
    private final String secretId;
    private final Duration cacheTtl;
    private final Clock clock;
    private volatile CachedKey cached;

    public ApiKeySecretService(SecretsManagerClient secretsManager, AwsProperties properties, Clock clock) {
        this.secretsManager = secretsManager;
        this.secretId = properties.apiKeySecretId();
        this.cacheTtl = properties.secretCacheTtl();
        this.clock = clock;
    }

    public boolean matches(String presentedKey) {
        if (presentedKey == null || presentedKey.isEmpty()) {
            return false;
        }
        byte[] expected = currentKey().value().getBytes(StandardCharsets.UTF_8);
        byte[] presented = presentedKey.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(expected, presented);
    }

    ApiKey currentKey() {
        CachedKey current = cached;
        if (current != null && clock.instant().isBefore(current.expiresAt())) {
            return current.key();
        }
        synchronized (this) {
            current = cached;
            if (current == null || !clock.instant().isBefore(current.expiresAt())) {
                String value = secretsManager.getSecretValue(GetSecretValueRequest.builder()
                        .secretId(secretId)
                        .build()).secretString();
                current = new CachedKey(new ApiKey(value), clock.instant().plus(cacheTtl));
                cached = current;
            }
            return current.key();
        }
    }

    private record CachedKey(ApiKey key, Instant expiresAt) {
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/repository/PaymentRecordRepository.java`

```java
package com.bank.payment.repository;

import com.bank.payment.config.AwsProperties;
import com.bank.payment.dto.PaymentRecord;
import com.bank.payment.exception.DuplicatePaymentException;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

@Repository
public class PaymentRecordRepository {

    private final DynamoDbClient dynamoDb;
    private final String tableName;

    public PaymentRecordRepository(DynamoDbClient dynamoDb, AwsProperties properties) {
        this.dynamoDb = dynamoDb;
        this.tableName = properties.paymentsTable();
    }

    public void saveNew(PaymentRecord record) {
        Map<String, AttributeValue> item = Map.of(
                "paymentId", AttributeValue.fromS(record.paymentId()),
                "debtorAccount", AttributeValue.fromS(record.debtorAccount()),
                "creditorAccount", AttributeValue.fromS(record.creditorAccount()),
                "amount", AttributeValue.fromN(record.amount().toPlainString()),
                "currency", AttributeValue.fromS(record.currency()),
                "status", AttributeValue.fromS(record.status()),
                "createdAt", AttributeValue.fromS(record.createdAt().toString()));
        PutItemRequest request = PutItemRequest.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression("attribute_not_exists(paymentId)")
                .build();
        try {
            dynamoDb.putItem(request);
        } catch (ConditionalCheckFailedException e) {
            throw new DuplicatePaymentException(record.paymentId());
        }
    }

    public Optional<PaymentRecord> findById(String paymentId) {
        GetItemResponse response = dynamoDb.getItem(GetItemRequest.builder()
                .tableName(tableName)
                .key(Map.of("paymentId", AttributeValue.fromS(paymentId)))
                .consistentRead(true)
                .build());
        if (!response.hasItem() || response.item().isEmpty()) {
            return Optional.empty();
        }
        Map<String, AttributeValue> item = response.item();
        return Optional.of(new PaymentRecord(
                item.get("paymentId").s(),
                item.get("debtorAccount").s(),
                item.get("creditorAccount").s(),
                new BigDecimal(item.get("amount").n()),
                item.get("currency").s(),
                item.get("status").s(),
                Instant.parse(item.get("createdAt").s())));
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/storage/ReceiptStorageService.java`

```java
package com.bank.payment.storage;

import com.bank.payment.config.AwsProperties;
import com.bank.payment.dto.PaymentRecord;
import com.bank.payment.exception.ResourceNotFoundException;
import org.springframework.stereotype.Service;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.nio.charset.StandardCharsets;

@Service
public class ReceiptStorageService {

    private final S3Client s3;
    private final String bucket;

    public ReceiptStorageService(S3Client s3, AwsProperties properties) {
        this.s3 = s3;
        this.bucket = properties.receiptsBucket();
    }

    public String storeReceipt(PaymentRecord record) {
        String key = keyFor(record.paymentId());
        String text = """
                Payment receipt
                Payment ID: %s
                From account: %s
                To account: %s
                Amount: %s %s
                Time: %s
                """.formatted(record.paymentId(), record.debtorAccount(), record.creditorAccount(),
                record.amount().toPlainString(), record.currency(), record.createdAt());
        PutObjectRequest request = PutObjectRequest.builder()
                .bucket(bucket)
                .key(key)
                .contentType("text/plain; charset=utf-8")
                .serverSideEncryption(ServerSideEncryption.AES256)
                .build();
        s3.putObject(request, RequestBody.fromString(text, StandardCharsets.UTF_8));
        return key;
    }

    public String readReceipt(String paymentId) {
        GetObjectRequest request = GetObjectRequest.builder()
                .bucket(bucket)
                .key(keyFor(paymentId))
                .build();
        try {
            return s3.getObjectAsBytes(request).asUtf8String();
        } catch (NoSuchKeyException e) {
            throw new ResourceNotFoundException("Receipt for payment " + paymentId + " was not found");
        }
    }

    static String keyFor(String paymentId) {
        return "receipts/" + paymentId + ".txt";
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/messaging/PaymentEventPublisher.java`

```java
package com.bank.payment.messaging;

import com.bank.payment.config.AwsProperties;
import com.bank.payment.event.PaymentCompletedEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.MessageAttributeValue;
import software.amazon.awssdk.services.sns.model.PublishRequest;

import java.util.Map;

@Component
public class PaymentEventPublisher {

    private final SnsClient sns;
    private final ObjectMapper objectMapper;
    private final String topicArn;

    public PaymentEventPublisher(SnsClient sns, ObjectMapper objectMapper, AwsProperties properties) {
        this.sns = sns;
        this.objectMapper = objectMapper;
        this.topicArn = properties.paymentTopicArn();
    }

    public String publish(PaymentCompletedEvent event) {
        String json;
        try {
            json = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize event " + event.eventId(), e);
        }
        PublishRequest request = PublishRequest.builder()
                .topicArn(topicArn)
                .message(json)
                .messageAttributes(Map.of("eventType", MessageAttributeValue.builder()
                        .dataType("String")
                        .stringValue("PaymentCompleted")
                        .build()))
                .build();
        return sns.publish(request).messageId();
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/service/AwsPaymentService.java`

```java
package com.bank.payment.service;

import com.bank.payment.dto.AwsPaymentRequest;
import com.bank.payment.dto.PaymentRecord;
import com.bank.payment.dto.PaymentResult;
import com.bank.payment.event.PaymentCompletedEvent;
import com.bank.payment.exception.ResourceNotFoundException;
import com.bank.payment.messaging.PaymentEventPublisher;
import com.bank.payment.repository.PaymentRecordRepository;
import com.bank.payment.storage.ReceiptStorageService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

@Service
public class AwsPaymentService {

    private static final Logger log = LoggerFactory.getLogger(AwsPaymentService.class);

    private final PaymentRecordRepository repository;
    private final ReceiptStorageService receipts;
    private final PaymentEventPublisher publisher;
    private final Clock clock;

    public AwsPaymentService(PaymentRecordRepository repository, ReceiptStorageService receipts,
                             PaymentEventPublisher publisher, Clock clock) {
        this.repository = repository;
        this.receipts = receipts;
        this.publisher = publisher;
        this.clock = clock;
    }

    public PaymentResult create(AwsPaymentRequest request) {
        Instant now = clock.instant();
        PaymentRecord record = new PaymentRecord(request.paymentId(), request.debtorAccount(),
                request.creditorAccount(), request.amount(), request.currency(), "COMPLETED", now);

        repository.saveNew(record);
        String receiptKey = receipts.storeReceipt(record);
        String messageId = publisher.publish(new PaymentCompletedEvent(UUID.randomUUID().toString(),
                record.paymentId(), record.debtorAccount(), record.creditorAccount(), record.amount(),
                record.currency(), now));

        log.info("Payment {} stored, receipt {}, SNS message {}", record.paymentId(), receiptKey, messageId);
        return new PaymentResult(record.paymentId(), record.status(), receiptKey, messageId);
    }

    public PaymentRecord find(String paymentId) {
        return repository.findById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment " + paymentId + " was not found"));
    }

    public String receipt(String paymentId) {
        return receipts.readReceipt(paymentId);
    }
}
```

**File:** `aws/payment-aws-service/src/main/java/com/bank/payment/controller/AwsPaymentController.java`

```java
package com.bank.payment.controller;

import com.bank.payment.dto.AwsPaymentRequest;
import com.bank.payment.dto.PaymentRecord;
import com.bank.payment.dto.PaymentResult;
import com.bank.payment.exception.InvalidApiKeyException;
import com.bank.payment.secret.ApiKeySecretService;
import com.bank.payment.service.AwsPaymentService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/aws-payments")
public class AwsPaymentController {

    private static final String API_KEY_HEADER = "X-Api-Key";

    private final AwsPaymentService paymentService;
    private final ApiKeySecretService apiKeys;

    public AwsPaymentController(AwsPaymentService paymentService, ApiKeySecretService apiKeys) {
        this.paymentService = paymentService;
        this.apiKeys = apiKeys;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public PaymentResult create(@RequestHeader(API_KEY_HEADER) String apiKey,
                                @Valid @RequestBody AwsPaymentRequest request) {
        requireValidKey(apiKey);
        return paymentService.create(request);
    }

    @GetMapping("/{paymentId}")
    public PaymentRecord find(@RequestHeader(API_KEY_HEADER) String apiKey, @PathVariable String paymentId) {
        requireValidKey(apiKey);
        return paymentService.find(paymentId);
    }

    @GetMapping(value = "/{paymentId}/receipt", produces = MediaType.TEXT_PLAIN_VALUE)
    public String receipt(@RequestHeader(API_KEY_HEADER) String apiKey, @PathVariable String paymentId) {
        requireValidKey(apiKey);
        return paymentService.receipt(paymentId);
    }

    private void requireValidKey(String apiKey) {
        if (!apiKeys.matches(apiKey)) {
            throw new InvalidApiKeyException();
        }
    }
}
```

### STEP 5: Line-by-line explanation

**pom.xml**

- `software.amazon.awssdk:bom` (import) – Fixes the version of all AWS SDK v2 modules.
- `s3`, `sns`, `dynamodb`, `secretsmanager` – One small module per service. Each brings `apache-client`
  (the default synchronous HTTP client) and the core SDK. Only add the services you use.
- No AWS credentials library is needed: `DefaultCredentialsProvider` is in the core `auth` module.

**application.yml**

- `region: ${AWS_REGION:eu-north-1}` – `AWS_REGION` is set automatically in ECS/Lambda.
- `endpoint: ${APP_AWS_ENDPOINT:http://localhost:4566}` – LocalStack by default. In AWS, set
  `APP_AWS_ENDPOINT=` (empty) so the SDK uses the real endpoint. (The name is not `AWS_ENDPOINT_URL`,
  because the SDK reads that name itself.)
- `localstack: ${APP_AWS_LOCALSTACK:true}` – Turns on test credentials and path-style S3. Set to
  `false` in AWS.
- `receipts-bucket`, `payments-table`, `payment-topic-arn`, `api-key-secret-id` – Resource names; each
  can be overridden by an environment variable per environment.
- `secret-cache-ttl: 5m` – Read the secret at most every 5 minutes (cost and latency); key rotation
  takes effect within 5 minutes.
- `api-call-timeout: 10s`, `api-call-attempt-timeout: 3s` – See section 8.1.

**AwsProperties** – A record bound to `app.aws.*`. Relaxed binding: `receipts-bucket` →
`receiptsBucket`, `5m` → `Duration`.

**AwsClientConfig**

- Constructor injection of `AwsProperties` into a `@Configuration` class.
- `awsCredentialsProvider()`:
  - LocalStack → `StaticCredentialsProvider` with `test`/`test`. LocalStack accepts any key. These are
    **not** real secrets.
  - AWS → `DefaultCredentialsProvider.builder().build()` – the provider chain from 8.1. In ECS it
    finds the **task role**; on your laptop it finds your `~/.aws` profile or SSO session.
- `s3Client(...)` – `configure(...)` then `.forcePathStyle(properties.localstack())`. Path style means
  `http://localhost:4566/bank-payment-receipts/key` instead of `http://bank-payment-receipts.localhost:4566/key`
  (virtual-host style needs DNS that does not exist locally). Real AWS should use the default
  (virtual-host style).
- `dynamoDbClient`, `snsClient`, `secretsManagerClient` – Same settings.
- Every client bean is closed automatically at shutdown: Spring infers the public `close()` method.
- `clock()` – A `Clock` bean, so time can be fixed in tests.
- `private <B extends AwsClientBuilder<B, ?>> B configure(B builder, ...)` – A generic helper that works
  for every client builder, because all of them extend `AwsClientBuilder`.
  - `region(Region.of(...))` – Region from configuration.
  - `credentialsProvider(...)` – Where the keys come from.
  - `overrideConfiguration(...)` – Timeouts and `RetryMode.STANDARD`.
  - `endpointOverride(URI.create(...))` – Only when an endpoint is configured (LocalStack).

**AwsPaymentRequest** – Validation like Chapter 2: 11-digit accounts, amount ≥ 0.01 with at most
2 decimals, 3 capital letters for the currency, and a safe `paymentId` (it becomes part of an S3 key,
so only letters, digits and hyphens are allowed – no `/` or `..`).

**PaymentRecord / PaymentResult / PaymentCompletedEvent** – Immutable records for the stored item, the
HTTP answer, and the SNS message body.

**Exceptions and GlobalExceptionHandler**

- `MethodArgumentNotValidException` → 400 with `fieldErrors`.
- `HttpMessageNotReadableException` → 400 for broken JSON.
- `InvalidApiKeyException` and `MissingRequestHeaderException` (header absent) → 401. The message is
  the same in both cases, so an attacker learns nothing.
- `DuplicatePaymentException` → 409, `ResourceNotFoundException` → 404.
- `AwsServiceException` → 502. `awsErrorDetails().errorCode()` (for example `AccessDenied`,
  `ResourceNotFoundException`) and `requestId()` are **logged** – the request id is what AWS support
  asks for. The response only contains the error code.
- `SdkClientException` → 503 (network, timeout or missing credentials).

**ApiKey** – A record whose `toString()` hides the value, so `log.info("{}", key)` can never print the
secret.

**ApiKeySecretService**

- `volatile CachedKey cached` – The cached secret and its expiry time.
- `matches(presentedKey)`:
  - `null` or empty → `false`.
  - `MessageDigest.isEqual(expected, presented)` – A **constant-time** comparison. `String.equals`
    stops at the first different character, and the response time could reveal how many characters
    were correct (timing attack).
- `currentKey()` – Package-private for tests.
  - Fast path: the cache is still valid → no AWS call.
  - `synchronized (this)` + second check ("double-checked locking") – When the cache expires, only one
    thread calls Secrets Manager; the others wait and reuse the result.
  - `getSecretValue(GetSecretValueRequest.builder().secretId(secretId).build()).secretString()` – Reads
    the current version (`AWSCURRENT`) of the secret.
- In production you can also use the AWS "Secrets Manager caching client" library; this class shows
  the same idea in a few lines.

**PaymentRecordRepository**

- `@Repository` – A data-access component.
- `AttributeValue.fromS(...)` – A DynamoDB string. `fromN(amount.toPlainString())` – A DynamoDB number
  (sent as text, stored exactly – no floating point).
- `conditionExpression("attribute_not_exists(paymentId)")` – Write **only if** no item with this key
  exists. DynamoDB checks this atomically on the server. Without it, `PutItem` silently **overwrites**.
- `ConditionalCheckFailedException` → `DuplicatePaymentException` (409). This makes `POST` safe to
  retry: the second call cannot create a second payment.
- `findById` – `GetItem` with `consistentRead(true)` (read your own write immediately).
  `response.hasItem()` is `false` when the key does not exist.

**ReceiptStorageService**

- `keyFor(paymentId)` – `receipts/<id>.txt`. Keys look like paths, but S3 is a flat key-value store.
- Text block `"""..."""` + `formatted(...)` – The receipt text.
- `PutObjectRequest` – `bucket`, `key`, `contentType`, and
  `serverSideEncryption(ServerSideEncryption.AES256)` (S3-managed keys; use `AWS_KMS` with a KMS key
  for stricter control).
- `RequestBody.fromString(text, UTF_8)` – The body; the SDK computes length and checksum.
- `getObjectAsBytes(request).asUtf8String()` – Downloads the whole object into memory (fine for small
  files; use `getObject(request, Path)` or a stream for large files).
- `NoSuchKeyException` → 404.

**PaymentEventPublisher**

- `objectMapper.writeValueAsString(event)` – Boot's `ObjectMapper` writes `Instant` as ISO-8601 text.
- `PublishRequest` – `topicArn`, `message`, and a `messageAttributes` entry `eventType=PaymentCompleted`.
  Subscribers can use an SNS **filter policy** on attributes to receive only some event types.
- `sns.publish(request).messageId()` – The id assigned by SNS; returned to the caller for tracing.

**AwsPaymentService**

- Order: DynamoDB (duplicate check) → S3 → SNS. If S3 or SNS fails after the DynamoDB write, the
  client gets 502/503 and a retry returns 409. A production system solves this with the **transactional
  outbox** pattern (or DynamoDB Streams to publish events) so that "saved" and "published" cannot drift
  apart. This is a common interview topic.
- `UUID.randomUUID()` – A new `eventId` for consumer deduplication.

**AwsPaymentController**

- `@RequestHeader("X-Api-Key") String apiKey` – Reads the header. Required by default → missing header
  throws `MissingRequestHeaderException` (→ 401).
- `@Valid @RequestBody` – JSON → record → validation.
- `@ResponseStatus(HttpStatus.CREATED)` – 201 on success.
- `produces = MediaType.TEXT_PLAIN_VALUE` – The receipt is returned as plain text.
- `requireValidKey` – Throws 401 when the key does not match.

### STEP 6: Annotations used

`@SpringBootApplication`, `@ConfigurationPropertiesScan`, `@ConfigurationProperties`, `@Configuration`,
`@Bean`, `@Service`, `@Repository`, `@Component`, `@RestController`, `@RequestMapping`,
`@PostMapping`, `@GetMapping`, `@RequestHeader`, `@PathVariable`, `@RequestBody`, `@Valid`,
`@ResponseStatus`, `@RestControllerAdvice`, `@ExceptionHandler`, `@NotBlank`, `@NotNull`, `@Pattern`,
`@DecimalMin`, `@Digits`. See [Chapter 10](10-annotations-reference.md#requestheader).

### STEP 7: IAM – the permissions this service needs in AWS

Attach this policy to the service's **ECS task role** (or EKS service-account role). Replace the
account id `123456789012` with yours.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "PaymentsTable",
      "Effect": "Allow",
      "Action": ["dynamodb:PutItem", "dynamodb:GetItem"],
      "Resource": "arn:aws:dynamodb:eu-north-1:123456789012:table/payments"
    },
    {
      "Sid": "Receipts",
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject"],
      "Resource": "arn:aws:s3:::bank-payment-receipts/receipts/*"
    },
    {
      "Sid": "PaymentEvents",
      "Effect": "Allow",
      "Action": "sns:Publish",
      "Resource": "arn:aws:sns:eu-north-1:123456789012:payment-completed"
    },
    {
      "Sid": "ApiKeySecret",
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:eu-north-1:123456789012:secret:bank/payment-service/api-key-*"
    }
  ]
}
```

- Only the exact actions used by the code; no `*`.
- The secret ARN ends with `-*` because Secrets Manager adds 6 random characters to every secret ARN.
- If S3 uses `AWS_KMS` encryption or the secret uses a customer-managed KMS key, also allow
  `kms:GenerateDataKey` / `kms:Decrypt` on that key.
- Spring Boot internals: unchanged from earlier chapters, plus the client beans from `AwsClientConfig`.
  No AWS call happens at startup; the first call happens on the first request.

### STEP 8: Communication

```text
curl ──> payment-aws-service:8087 ──> Secrets Manager (cached)
                                  ├──> DynamoDB PutItem (conditional)
                                  ├──> S3 PutObject (SSE AES256)
                                  └──> SNS Publish ──> SQS payment-events ──> account-aws-consumer (8.4)
```

All SDK calls are HTTPS requests signed with **Signature Version 4** (SigV4) using the credentials.

### STEP 9: Execution flow

1. `POST /api/aws-payments` with `X-Api-Key`.
2. Jackson → `AwsPaymentRequest`; `@Valid` checks fields.
3. `apiKeys.matches` → first call loads the secret, later calls use the cache.
4. `saveNew` → `PutItem` with condition. Duplicate → 409.
5. `storeReceipt` → `PutObject`.
6. `publish` → `Publish` → SNS delivers the message to the SQS queue.
7. 201 with `PaymentResult`.

### STEP 10: Sample input and output

```bash
cd aws/payment-aws-service
mvn spring-boot:run
```

Read the random local API key from LocalStack (bash):

```bash
API_KEY=$(docker exec bank-localstack awslocal secretsmanager get-secret-value \
  --secret-id bank/payment-service/api-key --query SecretString --output text)
```

```bash
curl -i -X POST http://localhost:8087/api/aws-payments \
  -H "Content-Type: application/json" -H "X-Api-Key: $API_KEY" \
  -d '{"paymentId":"PAY-2026-0001","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK"}'
```

```text
HTTP/1.1 201
{"paymentId":"PAY-2026-0001","status":"COMPLETED","receiptKey":"receipts/PAY-2026-0001.txt","messageId":"6f1c2e0a-4b7d-4c1e-9a55-0d2f3b8e7c91"}
```

Same request again:

```text
HTTP/1.1 409
{"timestamp":"2026-12-29T10:20:00.000Z","status":409,"code":"DUPLICATE_PAYMENT","message":"Payment PAY-2026-0001 already exists","path":"/api/aws-payments","fieldErrors":{}}
```

```bash
curl -H "X-Api-Key: $API_KEY" http://localhost:8087/api/aws-payments/PAY-2026-0001/receipt
```

```text
Payment receipt
Payment ID: PAY-2026-0001
From account: 12345678901
To account: 10987654321
Amount: 250.00 NOK
Time: 2026-12-29T10:19:58.123456Z
```

Wrong key → `401 INVALID_API_KEY`. LocalStack stopped → `503 AWS_UNAVAILABLE` (after about 10 seconds
of retries, limited by `api-call-timeout`).

Check the data directly:

```bash
docker exec bank-localstack awslocal dynamodb get-item --table-name payments \
  --key '{"paymentId":{"S":"PAY-2026-0001"}}'
docker exec bank-localstack awslocal s3 ls s3://bank-payment-receipts/receipts/
```

> **PowerShell users:** read the key with
> `$API_KEY = docker exec bank-localstack awslocal secretsmanager get-secret-value --secret-id bank/payment-service/api-key --query SecretString --output text`,
> save the JSON body to `payment.json`, and run
> `curl.exe -i -X POST http://localhost:8087/api/aws-payments -H "Content-Type: application/json" -H "X-Api-Key: $API_KEY" -d "@payment.json"`.

### STEP 11: Testing

See section 8.5.

### STEP 12: Common mistakes and interview questions

| Mistake | Result | Fix |
|---------|--------|-----|
| Access keys in `application.yml` | Leaked keys, account takeover | Roles + `DefaultCredentialsProvider` |
| New client per request | Slow, too many connections | One client bean |
| No timeouts | Threads hang when AWS is slow | `apiCallTimeout` + attempt timeout |
| `PutItem` without condition | Duplicates overwrite data | `attribute_not_exists` |
| Money as DynamoDB float in Java (`double`) | Rounding errors | `BigDecimal` ↔ `fromN(toPlainString())` |
| User input in S3 key without validation | Keys like `../x` or overwriting other files | Strict pattern for `paymentId` |
| Forgetting path style with LocalStack | `UnknownHostException` for bucket host names | `forcePathStyle(true)` only locally |
| Logging secrets | Secret in log files | Masked `toString`, never log values |

**Interview questions**

1. *How does an app on ECS get AWS credentials?* – From the task role through the container
   credentials endpoint; `DefaultCredentialsProvider` finds it automatically, and it refreshes the
   temporary credentials.
2. *What is idempotency here?* – The conditional write makes repeated `POST`s with the same
   `paymentId` harmless.
3. *SNS vs SQS vs EventBridge?* – SNS: push fan-out; SQS: durable queue with pull; EventBridge: event
   bus with content-based routing rules.

---

## 8.4 Example 8.3 – `account-aws-consumer`: SQS long polling and DLQ

### STEP 1: Problem

The account service must credit the creditor account for each `PaymentCompletedEvent`. It must not lose
a message when it crashes, must not credit twice, and must move broken messages out of the way.

### STEP 2: Approach

1. `@EnableScheduling` + a poller that calls `ReceiveMessage` with **long polling** (wait up to 10 s).
2. For each message: parse JSON → credit (idempotent by `paymentId`) → `DeleteMessage`.
3. On any error: do **not** delete. SQS shows the message again after the visibility timeout; after 3
   receives, the redrive policy moves it to the DLQ.
4. The poller can be switched off (`app.aws.polling-enabled=false`) for tests.

### STEP 3: File paths

- `aws/account-aws-consumer/pom.xml`
- `aws/account-aws-consumer/src/main/resources/application.yml`
- `aws/account-aws-consumer/src/main/java/com/bank/account/AccountAwsConsumerApplication.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/config/ConsumerAwsProperties.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/config/SqsConfig.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/event/PaymentCompletedEvent.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/service/InvalidEventException.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/service/CreditService.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/messaging/PaymentQueuePoller.java`
- `aws/account-aws-consumer/src/main/java/com/bank/account/controller/CreditController.java`

### STEP 4: Complete code

**File:** `aws/account-aws-consumer/pom.xml`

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
    <artifactId>account-aws-consumer</artifactId>
    <version>1.0.0</version>
    <name>account-aws-consumer</name>
    <description>Consumes payment events from SQS</description>

    <properties>
        <java.version>21</java.version>
        <aws.sdk.version>2.41.12</aws.sdk.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>software.amazon.awssdk</groupId>
                <artifactId>bom</artifactId>
                <version>${aws.sdk.version}</version>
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
            <groupId>software.amazon.awssdk</groupId>
            <artifactId>sqs</artifactId>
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

**File:** `aws/account-aws-consumer/src/main/resources/application.yml`

```yaml
server:
  port: 8088

spring:
  application:
    name: account-aws-consumer

app:
  aws:
    region: ${AWS_REGION:eu-north-1}
    endpoint: ${APP_AWS_ENDPOINT:http://localhost:4566}
    localstack: ${APP_AWS_LOCALSTACK:true}
    payment-queue: ${PAYMENT_QUEUE:payment-events}
    wait-time-seconds: 10
    max-messages: 10
    polling-enabled: true
    poll-delay-ms: 1000

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/AccountAwsConsumerApplication.java`

```java
package com.bank.account;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
public class AccountAwsConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountAwsConsumerApplication.class, args);
    }
}
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/config/ConsumerAwsProperties.java`

```java
package com.bank.account.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.aws")
public record ConsumerAwsProperties(
        String region,
        String endpoint,
        boolean localstack,
        String paymentQueue,
        int waitTimeSeconds,
        int maxMessages) {
}
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/config/SqsConfig.java`

```java
package com.bank.account.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryMode;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsClientBuilder;

import java.net.URI;
import java.time.Duration;

@Configuration
public class SqsConfig {

    @Bean
    public SqsClient sqsClient(ConsumerAwsProperties properties) {
        AwsCredentialsProvider credentials = properties.localstack()
                ? StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"))
                : DefaultCredentialsProvider.builder().build();
        Duration attemptTimeout = Duration.ofSeconds(properties.waitTimeSeconds() + 5L);
        SqsClientBuilder builder = SqsClient.builder()
                .region(Region.of(properties.region()))
                .credentialsProvider(credentials)
                .overrideConfiguration(ClientOverrideConfiguration.builder()
                        .apiCallAttemptTimeout(attemptTimeout)
                        .apiCallTimeout(attemptTimeout.multipliedBy(3))
                        .retryStrategy(RetryMode.STANDARD)
                        .build());
        if (StringUtils.hasText(properties.endpoint())) {
            builder.endpointOverride(URI.create(properties.endpoint()));
        }
        return builder.build();
    }
}
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/event/PaymentCompletedEvent.java`

```java
package com.bank.account.event;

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

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/service/InvalidEventException.java`

```java
package com.bank.account.service;

public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }
}
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/service/CreditService.java`

```java
package com.bank.account.service;

import com.bank.account.event.PaymentCompletedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class CreditService {

    private static final Logger log = LoggerFactory.getLogger(CreditService.class);

    private final Map<String, BigDecimal> creditedByAccount = new ConcurrentHashMap<>();
    private final Set<String> processedPaymentIds = ConcurrentHashMap.newKeySet();

    public boolean apply(PaymentCompletedEvent event) {
        validate(event);
        if (!processedPaymentIds.add(event.paymentId())) {
            log.info("Payment {} already credited, skipping duplicate", event.paymentId());
            return false;
        }
        creditedByAccount.merge(event.creditorAccount(), event.amount(), BigDecimal::add);
        log.info("Credited {} {} for payment {}", event.amount(), event.currency(), event.paymentId());
        return true;
    }

    public BigDecimal totalCredited(String accountNumber) {
        return creditedByAccount.getOrDefault(accountNumber, BigDecimal.ZERO);
    }

    private static void validate(PaymentCompletedEvent event) {
        if (event.paymentId() == null || event.paymentId().isBlank()) {
            throw new InvalidEventException("paymentId is missing");
        }
        if (event.creditorAccount() == null || !event.creditorAccount().matches("^\\d{11}$")) {
            throw new InvalidEventException("creditorAccount must be exactly 11 digits");
        }
        if (event.amount() == null || event.amount().signum() <= 0) {
            throw new InvalidEventException("amount must be positive");
        }
    }
}
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/messaging/PaymentQueuePoller.java`

```java
package com.bank.account.messaging;

import com.bank.account.config.ConsumerAwsProperties;
import com.bank.account.event.PaymentCompletedEvent;
import com.bank.account.service.CreditService;
import com.bank.account.service.InvalidEventException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.List;

@Component
@ConditionalOnProperty(prefix = "app.aws", name = "polling-enabled", havingValue = "true", matchIfMissing = true)
public class PaymentQueuePoller {

    private static final Logger log = LoggerFactory.getLogger(PaymentQueuePoller.class);

    private final SqsClient sqs;
    private final ObjectMapper objectMapper;
    private final CreditService creditService;
    private final ConsumerAwsProperties properties;
    private volatile String queueUrl;

    public PaymentQueuePoller(SqsClient sqs, ObjectMapper objectMapper, CreditService creditService,
                              ConsumerAwsProperties properties) {
        this.sqs = sqs;
        this.objectMapper = objectMapper;
        this.creditService = creditService;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${app.aws.poll-delay-ms:1000}")
    public void poll() {
        try {
            pollOnce();
        } catch (SdkException e) {
            log.warn("SQS receive failed, will try again: {}", e.getMessage());
        }
    }

    public int pollOnce() {
        List<Message> messages = sqs.receiveMessage(ReceiveMessageRequest.builder()
                .queueUrl(queueUrl())
                .maxNumberOfMessages(properties.maxMessages())
                .waitTimeSeconds(properties.waitTimeSeconds())
                .messageSystemAttributeNames(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                .build()).messages();

        int deleted = 0;
        for (Message message : messages) {
            String receiveCount = message.attributes().get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT);
            try {
                PaymentCompletedEvent event = objectMapper.readValue(message.body(), PaymentCompletedEvent.class);
                creditService.apply(event);
                sqs.deleteMessage(DeleteMessageRequest.builder()
                        .queueUrl(queueUrl())
                        .receiptHandle(message.receiptHandle())
                        .build());
                deleted++;
            } catch (JsonProcessingException | InvalidEventException e) {
                log.warn("Message {} rejected (receive count {}): {}", message.messageId(), receiveCount, e.getMessage());
            } catch (RuntimeException e) {
                log.error("Message {} failed (receive count {}), it will be retried", message.messageId(), receiveCount, e);
            }
        }
        return deleted;
    }

    private String queueUrl() {
        String current = queueUrl;
        if (current == null) {
            current = sqs.getQueueUrl(GetQueueUrlRequest.builder().queueName(properties.paymentQueue()).build()).queueUrl();
            queueUrl = current;
        }
        return current;
    }
}
```

**File:** `aws/account-aws-consumer/src/main/java/com/bank/account/controller/CreditController.java`

```java
package com.bank.account.controller;

import com.bank.account.service.CreditService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;

@RestController
@RequestMapping("/api/credits")
public class CreditController {

    private final CreditService creditService;

    public CreditController(CreditService creditService) {
        this.creditService = creditService;
    }

    @GetMapping("/{accountNumber}")
    public CreditSummary totalCredited(@PathVariable String accountNumber) {
        return new CreditSummary(accountNumber, creditService.totalCredited(accountNumber));
    }

    public record CreditSummary(String accountNumber, BigDecimal totalCredited) {
    }
}
```

### STEP 5: Line-by-line explanation

**pom.xml / application.yml**

- Only the `sqs` SDK module.
- `wait-time-seconds: 10` – Long polling: SQS keeps the request open up to 10 s until a message
  arrives. Fewer empty responses = lower cost and less CPU than short polling (wait time 0).
- `max-messages: 10` – SQS returns at most 10 messages per receive.
- `polling-enabled` – Switch the poller off (tests, maintenance).
- `poll-delay-ms: 1000` – Pause between two polls.

**AccountAwsConsumerApplication** – `@EnableScheduling` turns on processing of `@Scheduled` methods.
Without it, `@Scheduled` is silently ignored.

**SqsConfig**

- Same credentials logic as 8.3, written inline.
- `attemptTimeout = waitTimeSeconds + 5` – **Important:** a long poll lasts up to 10 s, so the attempt
  timeout must be longer. With the 3 s attempt timeout from 8.3, every empty long poll would fail with
  a timeout.
- `apiCallTimeout = 3 × attemptTimeout` – Room for the standard retries.

**CreditService**

- `creditedByAccount` – Total credited per account (in memory for the demo; in production it is the
  account table with a unique constraint on `paymentId`, updated in one DB transaction).
- `processedPaymentIds.add(...)` – `Set.add` returns `false` if the id is already present: an atomic
  "first time?" check. Duplicate deliveries are acknowledged but not credited again.
- `merge(account, amount, BigDecimal::add)` – Adds atomically per key.
- `validate` – Business validation; failures throw `InvalidEventException`.

**PaymentQueuePoller**

- `@ConditionalOnProperty(prefix = "app.aws", name = "polling-enabled", havingValue = "true",
  matchIfMissing = true)` – Creates the bean only if the property is `true` or missing.
- `@Scheduled(fixedDelayString = "${app.aws.poll-delay-ms:1000}")` – Runs `poll()` again 1 s after the
  previous run **finished** (fixed delay, not fixed rate), so runs never overlap.
- `poll()` catches `SdkException` – When LocalStack/AWS is down, log a short warning instead of a long
  stack trace; the next run tries again.
- `pollOnce()` – Public so tests can call one cycle directly.
- `ReceiveMessageRequest` – Queue URL, max 10, wait 10 s, and the system attribute
  `ApproximateReceiveCount` (how many times this message has been received).
- For each message:
  1. `objectMapper.readValue(body, PaymentCompletedEvent.class)` – JSON → record.
  2. `creditService.apply(event)`.
  3. `deleteMessage(... receiptHandle ...)` – **Only after success.** The receipt handle identifies
     this receive, not the message.
- `catch (JsonProcessingException | InvalidEventException e)` – Broken or invalid messages are **not**
  deleted. They come back 2 more times and then move to the DLQ (`maxReceiveCount: 3`).
- `catch (RuntimeException e)` – Unexpected errors (database down) – also not deleted → retried after
  the visibility timeout.
- `queueUrl()` – `GetQueueUrl` once, then cached in a `volatile` field. API calls use the URL, not the
  name.

**CreditController** – `GET /api/credits/{accountNumber}` returns the total; `CreditSummary` is a
nested record.

### STEP 6: Annotations used

`@EnableScheduling`, `@Scheduled`, `@ConditionalOnProperty`, `@ConfigurationProperties`,
`@ConfigurationPropertiesScan`, `@Configuration`, `@Bean`, `@Service`, `@Component`, `@RestController`,
`@RequestMapping`, `@GetMapping`, `@PathVariable`.

### STEP 7: Spring Boot internals and IAM

- `@EnableScheduling` registers `ScheduledAnnotationBeanPostProcessor`; it finds `@Scheduled` methods
  after bean creation and schedules them on a single-thread `TaskScheduler` that Boot auto-configures.
- On shutdown, the scheduler stops, then the `SqsClient` bean is closed.

IAM policy for the consumer's task role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["sqs:GetQueueUrl", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"],
      "Resource": "arn:aws:sqs:eu-north-1:123456789012:payment-events"
    }
  ]
}
```

In AWS, the **queue** also needs a resource policy that lets the SNS topic send to it (LocalStack does
not check this):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": { "Service": "sns.amazonaws.com" },
      "Action": "sqs:SendMessage",
      "Resource": "arn:aws:sqs:eu-north-1:123456789012:payment-events",
      "Condition": { "ArnEquals": { "aws:SourceArn": "arn:aws:sns:eu-north-1:123456789012:payment-completed" } }
    }
  ]
}
```

### STEP 8: Communication

SNS pushes into SQS; the consumer **pulls** from SQS over HTTPS. The consumer and payment service never
talk directly – if the consumer is down, messages wait in the queue (up to the retention period, 4 days
by default).

### STEP 9: Execution flow (bad message)

1. Receive → count 1 → JSON error → not deleted.
2. After 30 s → receive → count 2 → error.
3. After 30 s → receive → count 3 → error.
4. The next time SQS would deliver it, the count would exceed 3 → SQS moves it to
   `payment-events-dlq`.

### STEP 10: Sample input and output

```bash
cd aws/account-aws-consumer
mvn spring-boot:run
```

After the `POST` in 8.3:

```text
INFO  c.b.account.service.CreditService : Credited 250.00 NOK for payment PAY-2026-0001
```

```bash
curl http://localhost:8088/api/credits/10987654321
```

```json
{"accountNumber":"10987654321","totalCredited":250.00}
```

Send a broken message straight to SQS:

```bash
docker exec bank-localstack awslocal sqs send-message \
  --queue-url http://sqs.eu-north-1.localhost.localstack.cloud:4566/000000000000/payment-events \
  --message-body 'not json'
```

```text
WARN  c.b.a.messaging.PaymentQueuePoller : Message 3f2a... rejected (receive count 1): Unrecognized token 'not': ...
WARN  c.b.a.messaging.PaymentQueuePoller : Message 3f2a... rejected (receive count 2): ...
WARN  c.b.a.messaging.PaymentQueuePoller : Message 3f2a... rejected (receive count 3): ...
```

About 90 seconds later:

```bash
docker exec bank-localstack awslocal sqs get-queue-attributes \
  --queue-url http://sqs.eu-north-1.localhost.localstack.cloud:4566/000000000000/payment-events-dlq \
  --attribute-names ApproximateNumberOfMessages
```

```json
{ "Attributes": { "ApproximateNumberOfMessages": "1" } }
```

### STEP 11: Testing

See section 8.5.

### STEP 12: Common mistakes and interview questions

| Mistake | Fix |
|---------|-----|
| Deleting before processing | Message lost if processing fails → delete after success |
| Attempt timeout shorter than the long poll | Attempt timeout > wait time |
| Visibility timeout shorter than processing time | Message processed twice in parallel → increase it or call `ChangeMessageVisibility` |
| No DLQ | Poison messages loop forever |
| Non-idempotent consumer | Double credits on redelivery |

*Interview:* **Standard vs FIFO queue?** – Standard: almost unlimited throughput, at-least-once, best-
effort order. FIFO: exactly-once processing within a 5-minute dedup window and strict order per
message group, with lower throughput.

---

## 8.5 Example 8.4 – Testing AWS code without AWS

### STEP 1: Problem

Tests must check requests and error handling without network access, LocalStack or AWS accounts.

### STEP 2: Approach

The SDK clients (`S3Client`, `DynamoDbClient`, …) are **interfaces**, so Mockito can mock them. Tests
capture the request objects with `ArgumentCaptor` and check every important field. Exceptions are
created with the SDK builders. A `@WebMvcTest` checks the HTTP mapping of every error type.

### STEP 3: File paths

- `aws/payment-aws-service/src/test/java/com/bank/payment/repository/PaymentRecordRepositoryTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/storage/ReceiptStorageServiceTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/messaging/PaymentEventPublisherTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/secret/ApiKeySecretServiceTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/service/AwsPaymentServiceTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/controller/AwsPaymentControllerTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/config/AwsClientConfigTest.java`
- `aws/payment-aws-service/src/test/java/com/bank/payment/PaymentAwsServiceApplicationTest.java`
- `aws/account-aws-consumer/src/test/java/com/bank/account/service/CreditServiceTest.java`
- `aws/account-aws-consumer/src/test/java/com/bank/account/messaging/PaymentQueuePollerTest.java`
- `aws/account-aws-consumer/src/test/java/com/bank/account/AccountAwsConsumerApplicationTest.java`

### STEP 4: Complete code

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/repository/PaymentRecordRepositoryTest.java`

```java
package com.bank.payment.repository;

import com.bank.payment.config.AwsProperties;
import com.bank.payment.dto.PaymentRecord;
import com.bank.payment.exception.DuplicatePaymentException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class PaymentRecordRepositoryTest {

    public static final AwsProperties PROPERTIES = new AwsProperties("eu-north-1", "http://localhost:4566", true,
            "bank-payment-receipts", "payments", "arn:aws:sns:eu-north-1:000000000000:payment-completed",
            "bank/payment-service/api-key", Duration.ofMinutes(5), Duration.ofSeconds(10), Duration.ofSeconds(3));

    public static final PaymentRecord RECORD = new PaymentRecord("PAY-1", "12345678901", "10987654321",
            new BigDecimal("250.00"), "NOK", "COMPLETED", Instant.parse("2026-12-29T10:00:00Z"));

    private DynamoDbClient dynamoDb;
    private PaymentRecordRepository repository;

    @BeforeEach
    void setUp() {
        dynamoDb = mock(DynamoDbClient.class);
        repository = new PaymentRecordRepository(dynamoDb, PROPERTIES);
    }

    @Test
    void saveNewUsesConditionalPut() {
        repository.saveNew(RECORD);

        ArgumentCaptor<PutItemRequest> captor = ArgumentCaptor.forClass(PutItemRequest.class);
        verify(dynamoDb).putItem(captor.capture());
        PutItemRequest request = captor.getValue();
        assertThat(request.tableName()).isEqualTo("payments");
        assertThat(request.conditionExpression()).isEqualTo("attribute_not_exists(paymentId)");
        assertThat(request.item().get("amount").n()).isEqualTo("250.00");
        assertThat(request.item().get("paymentId").s()).isEqualTo("PAY-1");
    }

    @Test
    void conditionFailureBecomesDuplicate() {
        when(dynamoDb.putItem(any(PutItemRequest.class)))
                .thenThrow(ConditionalCheckFailedException.builder().message("The conditional request failed").build());

        assertThatThrownBy(() -> repository.saveNew(RECORD))
                .isInstanceOf(DuplicatePaymentException.class)
                .hasMessage("Payment PAY-1 already exists");
    }

    @Test
    void findByIdMapsItem() {
        when(dynamoDb.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().item(Map.of(
                "paymentId", AttributeValue.fromS("PAY-1"),
                "debtorAccount", AttributeValue.fromS("12345678901"),
                "creditorAccount", AttributeValue.fromS("10987654321"),
                "amount", AttributeValue.fromN("250.00"),
                "currency", AttributeValue.fromS("NOK"),
                "status", AttributeValue.fromS("COMPLETED"),
                "createdAt", AttributeValue.fromS("2026-12-29T10:00:00Z"))).build());

        Optional<PaymentRecord> found = repository.findById("PAY-1");

        assertThat(found).contains(RECORD);
    }

    @Test
    void findByIdReturnsEmptyWhenNoItem() {
        when(dynamoDb.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());

        assertThat(repository.findById("PAY-404")).isEmpty();
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/storage/ReceiptStorageServiceTest.java`

```java
package com.bank.payment.storage;

import com.bank.payment.exception.ResourceNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import static com.bank.payment.repository.PaymentRecordRepositoryTest.PROPERTIES;
import static com.bank.payment.repository.PaymentRecordRepositoryTest.RECORD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ReceiptStorageServiceTest {

    private S3Client s3;
    private ReceiptStorageService service;

    @BeforeEach
    void setUp() {
        s3 = mock(S3Client.class);
        service = new ReceiptStorageService(s3, PROPERTIES);
    }

    @Test
    void storesEncryptedTextReceipt() {
        String key = service.storeReceipt(RECORD);

        ArgumentCaptor<PutObjectRequest> captor = ArgumentCaptor.forClass(PutObjectRequest.class);
        verify(s3).putObject(captor.capture(), any(RequestBody.class));
        PutObjectRequest request = captor.getValue();
        assertThat(key).isEqualTo("receipts/PAY-1.txt");
        assertThat(request.bucket()).isEqualTo("bank-payment-receipts");
        assertThat(request.key()).isEqualTo("receipts/PAY-1.txt");
        assertThat(request.serverSideEncryption()).isEqualTo(ServerSideEncryption.AES256);
        assertThat(request.contentType()).isEqualTo("text/plain; charset=utf-8");
    }

    @Test
    void missingReceiptBecomesNotFound() {
        when(s3.getObjectAsBytes(any(GetObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("The specified key does not exist.").build());

        assertThatThrownBy(() -> service.readReceipt("PAY-404"))
                .isInstanceOf(ResourceNotFoundException.class)
                .hasMessage("Receipt for payment PAY-404 was not found");
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/messaging/PaymentEventPublisherTest.java`

```java
package com.bank.payment.messaging;

import com.bank.payment.event.PaymentCompletedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.model.PublishRequest;
import software.amazon.awssdk.services.sns.model.PublishResponse;

import java.math.BigDecimal;
import java.time.Instant;

import static com.bank.payment.repository.PaymentRecordRepositoryTest.PROPERTIES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentEventPublisherTest {

    @Test
    void publishesJsonWithEventTypeAttribute() {
        SnsClient sns = mock(SnsClient.class);
        when(sns.publish(any(PublishRequest.class))).thenReturn(PublishResponse.builder().messageId("msg-1").build());
        PaymentEventPublisher publisher = new PaymentEventPublisher(sns, new ObjectMapper().findAndRegisterModules(), PROPERTIES);

        String messageId = publisher.publish(new PaymentCompletedEvent("evt-1", "PAY-1", "12345678901",
                "10987654321", new BigDecimal("250.00"), "NOK", Instant.parse("2026-12-29T10:00:00Z")));

        ArgumentCaptor<PublishRequest> captor = ArgumentCaptor.forClass(PublishRequest.class);
        verify(sns).publish(captor.capture());
        assertThat(messageId).isEqualTo("msg-1");
        assertThat(captor.getValue().topicArn()).isEqualTo("arn:aws:sns:eu-north-1:000000000000:payment-completed");
        assertThat(captor.getValue().message()).contains("\"paymentId\":\"PAY-1\"");
        assertThat(captor.getValue().messageAttributes().get("eventType").stringValue()).isEqualTo("PaymentCompleted");
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/secret/ApiKeySecretServiceTest.java`

```java
package com.bank.payment.secret;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.secretsmanager.SecretsManagerClient;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueRequest;
import software.amazon.awssdk.services.secretsmanager.model.GetSecretValueResponse;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static com.bank.payment.repository.PaymentRecordRepositoryTest.PROPERTIES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ApiKeySecretServiceTest {

    @Test
    void comparesKeyAndCachesSecret() {
        SecretsManagerClient secretsManager = mock(SecretsManagerClient.class);
        when(secretsManager.getSecretValue(any(GetSecretValueRequest.class)))
                .thenReturn(GetSecretValueResponse.builder().secretString("correct-key").build());
        Clock clock = Clock.fixed(Instant.parse("2026-12-29T10:00:00Z"), ZoneOffset.UTC);
        ApiKeySecretService service = new ApiKeySecretService(secretsManager, PROPERTIES, clock);

        assertThat(service.matches("correct-key")).isTrue();
        assertThat(service.matches("wrong-key")).isFalse();
        assertThat(service.matches(null)).isFalse();
        verify(secretsManager, times(1)).getSecretValue(any(GetSecretValueRequest.class));
    }

    @Test
    void toStringNeverShowsTheSecret() {
        assertThat(new ApiKey("correct-key").toString()).isEqualTo("ApiKey[value=****]");
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/service/AwsPaymentServiceTest.java`

```java
package com.bank.payment.service;

import com.bank.payment.dto.AwsPaymentRequest;
import com.bank.payment.dto.PaymentRecord;
import com.bank.payment.dto.PaymentResult;
import com.bank.payment.event.PaymentCompletedEvent;
import com.bank.payment.exception.DuplicatePaymentException;
import com.bank.payment.messaging.PaymentEventPublisher;
import com.bank.payment.repository.PaymentRecordRepository;
import com.bank.payment.storage.ReceiptStorageService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class AwsPaymentServiceTest {

    private final AwsPaymentRequest request = new AwsPaymentRequest("PAY-1", "12345678901", "10987654321",
            new BigDecimal("250.00"), "NOK");

    private PaymentRecordRepository repository;
    private ReceiptStorageService receipts;
    private PaymentEventPublisher publisher;
    private AwsPaymentService service;

    @BeforeEach
    void setUp() {
        repository = mock(PaymentRecordRepository.class);
        receipts = mock(ReceiptStorageService.class);
        publisher = mock(PaymentEventPublisher.class);
        Clock clock = Clock.fixed(Instant.parse("2026-12-29T10:00:00Z"), ZoneOffset.UTC);
        service = new AwsPaymentService(repository, receipts, publisher, clock);
    }

    @Test
    void storesReceiptAndPublishesEvent() {
        when(receipts.storeReceipt(any(PaymentRecord.class))).thenReturn("receipts/PAY-1.txt");
        when(publisher.publish(any(PaymentCompletedEvent.class))).thenReturn("msg-1");

        PaymentResult result = service.create(request);

        assertThat(result).isEqualTo(new PaymentResult("PAY-1", "COMPLETED", "receipts/PAY-1.txt", "msg-1"));
    }

    @Test
    void duplicateStopsBeforeS3AndSns() {
        doThrow(new DuplicatePaymentException("PAY-1")).when(repository).saveNew(any(PaymentRecord.class));

        assertThatThrownBy(() -> service.create(request)).isInstanceOf(DuplicatePaymentException.class);
        verifyNoInteractions(receipts, publisher);
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/controller/AwsPaymentControllerTest.java`

```java
package com.bank.payment.controller;

import com.bank.payment.dto.AwsPaymentRequest;
import com.bank.payment.dto.PaymentResult;
import com.bank.payment.exception.DuplicatePaymentException;
import com.bank.payment.secret.ApiKeySecretService;
import com.bank.payment.service.AwsPaymentService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(AwsPaymentController.class)
class AwsPaymentControllerTest {

    private static final String BODY = """
            {"paymentId":"PAY-1","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK"}
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private AwsPaymentService paymentService;

    @MockitoBean
    private ApiKeySecretService apiKeys;

    @BeforeEach
    void validKey() {
        given(apiKeys.matches("good-key")).willReturn(true);
    }

    @Test
    void createsPayment() throws Exception {
        given(paymentService.create(any(AwsPaymentRequest.class)))
                .willReturn(new PaymentResult("PAY-1", "COMPLETED", "receipts/PAY-1.txt", "msg-1"));

        mockMvc.perform(post("/api/aws-payments").header("X-Api-Key", "good-key")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.receiptKey").value("receipts/PAY-1.txt"))
                .andExpect(jsonPath("$.messageId").value("msg-1"));
    }

    @Test
    void wrongOrMissingKeyReturns401() throws Exception {
        mockMvc.perform(post("/api/aws-payments").header("X-Api-Key", "bad-key")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.code").value("INVALID_API_KEY"));

        mockMvc.perform(post("/api/aws-payments").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void invalidBodyReturns400() throws Exception {
        mockMvc.perform(post("/api/aws-payments").header("X-Api-Key", "good-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"paymentId":"../x","debtorAccount":"123","creditorAccount":"10987654321","amount":0,"currency":"nok"}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.paymentId").exists())
                .andExpect(jsonPath("$.fieldErrors.debtorAccount").value("must be exactly 11 digits"))
                .andExpect(jsonPath("$.fieldErrors.amount").exists())
                .andExpect(jsonPath("$.fieldErrors.currency").exists());
    }

    @Test
    void duplicateReturns409() throws Exception {
        given(paymentService.create(any(AwsPaymentRequest.class))).willThrow(new DuplicatePaymentException("PAY-1"));

        mockMvc.perform(post("/api/aws-payments").header("X-Api-Key", "good-key")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("DUPLICATE_PAYMENT"));
    }

    @Test
    void awsServiceErrorReturns502() throws Exception {
        given(paymentService.create(any(AwsPaymentRequest.class))).willThrow(AwsServiceException.builder()
                .message("Access Denied")
                .statusCode(403)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDenied").errorMessage("Access Denied").build())
                .build());

        mockMvc.perform(post("/api/aws-payments").header("X-Api-Key", "good-key")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.message").value("AWS request failed: AccessDenied"));
    }

    @Test
    void awsClientErrorReturns503() throws Exception {
        given(paymentService.create(any(AwsPaymentRequest.class)))
                .willThrow(SdkClientException.create("Unable to execute HTTP request"));

        mockMvc.perform(post("/api/aws-payments").header("X-Api-Key", "good-key")
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("AWS_UNAVAILABLE"));
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/config/AwsClientConfigTest.java`

```java
package com.bank.payment.config;

import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.time.Duration;

import static com.bank.payment.repository.PaymentRecordRepositoryTest.PROPERTIES;
import static org.assertj.core.api.Assertions.assertThat;

class AwsClientConfigTest {

    @Test
    void localstackUsesTestCredentialsAndConfiguredRegion() {
        AwsClientConfig config = new AwsClientConfig(PROPERTIES);
        AwsCredentialsProvider credentials = config.awsCredentialsProvider();

        assertThat(credentials.resolveCredentials().accessKeyId()).isEqualTo("test");
        try (S3Client s3 = config.s3Client(credentials)) {
            assertThat(s3.serviceClientConfiguration().region()).isEqualTo(Region.EU_NORTH_1);
        }
    }

    @Test
    void awsUsesDefaultCredentialsChain() {
        AwsProperties aws = new AwsProperties("eu-north-1", "", false, "b", "t", "arn", "s",
                Duration.ofMinutes(5), Duration.ofSeconds(10), Duration.ofSeconds(3));

        assertThat(new AwsClientConfig(aws).awsCredentialsProvider()).isInstanceOf(DefaultCredentialsProvider.class);
    }
}
```

**File:** `aws/payment-aws-service/src/test/java/com/bank/payment/PaymentAwsServiceApplicationTest.java`

```java
package com.bank.payment;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.s3.S3Client;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class PaymentAwsServiceApplicationTest {

    @Autowired
    private S3Client s3Client;

    @Autowired
    private DynamoDbClient dynamoDbClient;

    @Test
    void contextStartsWithoutCallingAws() {
        assertThat(s3Client).isNotNull();
        assertThat(dynamoDbClient).isNotNull();
    }
}
```

**File:** `aws/account-aws-consumer/src/test/java/com/bank/account/service/CreditServiceTest.java`

```java
package com.bank.account.service;

import com.bank.account.event.PaymentCompletedEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CreditServiceTest {

    private final CreditService service = new CreditService();

    @Test
    void creditsOncePerPayment() {
        assertThat(service.apply(event("PAY-1", "100.00"))).isTrue();
        assertThat(service.apply(event("PAY-1", "100.00"))).isFalse();
        assertThat(service.apply(event("PAY-2", "50.50"))).isTrue();

        assertThat(service.totalCredited("10987654321")).isEqualByComparingTo("150.50");
    }

    @Test
    void rejectsInvalidAmount() {
        assertThatThrownBy(() -> service.apply(event("PAY-3", "-1.00")))
                .isInstanceOf(InvalidEventException.class)
                .hasMessage("amount must be positive");
    }

    static PaymentCompletedEvent event(String paymentId, String amount) {
        return new PaymentCompletedEvent("evt-" + paymentId, paymentId, "12345678901", "10987654321",
                new BigDecimal(amount), "NOK", Instant.parse("2026-12-29T10:00:00Z"));
    }
}
```

**File:** `aws/account-aws-consumer/src/test/java/com/bank/account/messaging/PaymentQueuePollerTest.java`

```java
package com.bank.account.messaging;

import com.bank.account.config.ConsumerAwsProperties;
import com.bank.account.service.CreditService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentQueuePollerTest {

    private static final String QUEUE_URL = "http://localhost:4566/000000000000/payment-events";
    private static final String VALID_BODY = """
            {"eventId":"evt-1","paymentId":"PAY-1","debtorAccount":"12345678901","creditorAccount":"10987654321",
             "amount":250.00,"currency":"NOK","occurredAt":"2026-12-29T10:00:00Z"}
            """;

    private SqsClient sqs;
    private CreditService creditService;
    private PaymentQueuePoller poller;

    @BeforeEach
    void setUp() {
        sqs = mock(SqsClient.class);
        creditService = new CreditService();
        when(sqs.getQueueUrl(any(GetQueueUrlRequest.class)))
                .thenReturn(GetQueueUrlResponse.builder().queueUrl(QUEUE_URL).build());
        ConsumerAwsProperties properties = new ConsumerAwsProperties("eu-north-1", "", true, "payment-events", 10, 10);
        poller = new PaymentQueuePoller(sqs, new ObjectMapper().findAndRegisterModules(), creditService, properties);
    }

    @Test
    void deletesMessageAfterSuccessfulCredit() {
        receive(VALID_BODY);

        assertThat(poller.pollOnce()).isEqualTo(1);

        ArgumentCaptor<ReceiveMessageRequest> receive = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
        verify(sqs).receiveMessage(receive.capture());
        assertThat(receive.getValue().waitTimeSeconds()).isEqualTo(10);
        ArgumentCaptor<DeleteMessageRequest> delete = ArgumentCaptor.forClass(DeleteMessageRequest.class);
        verify(sqs).deleteMessage(delete.capture());
        assertThat(delete.getValue().receiptHandle()).isEqualTo("rh-1");
        assertThat(creditService.totalCredited("10987654321")).isEqualByComparingTo("250.00");
    }

    @Test
    void keepsBrokenJsonForRedeliveryAndDlq() {
        receive("not json");

        assertThat(poller.pollOnce()).isZero();

        verify(sqs, never()).deleteMessage(any(DeleteMessageRequest.class));
    }

    @Test
    void keepsInvalidEventForRedeliveryAndDlq() {
        receive(VALID_BODY.replace("250.00", "-5"));

        assertThat(poller.pollOnce()).isZero();

        verify(sqs, never()).deleteMessage(any(DeleteMessageRequest.class));
        assertThat(creditService.totalCredited("10987654321")).isEqualByComparingTo("0");
    }

    private void receive(String body) {
        when(sqs.receiveMessage(any(ReceiveMessageRequest.class))).thenReturn(ReceiveMessageResponse.builder()
                .messages(Message.builder().messageId("m-1").receiptHandle("rh-1").body(body).build())
                .build());
    }
}
```

**File:** `aws/account-aws-consumer/src/test/java/com/bank/account/AccountAwsConsumerApplicationTest.java`

```java
package com.bank.account;

import com.bank.account.messaging.PaymentQueuePoller;
import com.bank.account.service.CreditService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "app.aws.polling-enabled=false")
class AccountAwsConsumerApplicationTest {

    @Autowired
    private ApplicationContext context;

    @Test
    void pollerIsDisabledButServicesExist() {
        assertThat(context.getBeansOfType(PaymentQueuePoller.class)).isEmpty();
        assertThat(context.getBean(CreditService.class)).isNotNull();
    }
}
```

### STEP 5: Line-by-line explanation

- `mock(DynamoDbClient.class)` – SDK clients are interfaces → easy to mock. `Mockito.mock` is used
  directly (no strict-stubs extension), so shared stubs in `@BeforeEach` are allowed.
- `ArgumentCaptor.forClass(PutItemRequest.class)` + `verify(...).putItem(captor.capture())` – Captures
  the request the code built, so the test can check table, condition and attribute values.
- `ConditionalCheckFailedException.builder().message(...).build()` – SDK exceptions are created with
  builders, exactly like requests.
- `GetItemResponse.builder().build()` – A response without an item, like DynamoDB returns for an
  unknown key.
- `any(PutObjectRequest.class)` / `any(RequestBody.class)` – `putObject` has several overloads; typed
  matchers select the right one.
- `public class` + `public static final PROPERTIES` / `RECORD` – Shared test data reused by test classes
  in **other packages** through a static import. Without `public`, Java only allows access from the
  same package (`com.bank.payment.repository`).
- `Clock.fixed(...)` – A frozen clock: the secret cache never expires during the test, so exactly one
  Secrets Manager call is expected (`times(1)`).
- `verifyNoInteractions(receipts, publisher)` – Proves that after a duplicate, nothing is written to S3
  or SNS.
- `AwsServiceException.builder()...awsErrorDetails(...)` – Simulates an AWS `AccessDenied` answer.
- `SdkClientException.create(...)` – Simulates a network failure.
- `config.s3Client(credentials)` inside `try (...)` – Builds a real client (no network call) and closes
  it; `serviceClientConfiguration().region()` returns the configured region.
- `PaymentAwsServiceApplicationTest` – The whole context starts without LocalStack, because building
  clients does not call AWS.
- `PaymentQueuePollerTest` – Uses the real `CreditService` and a mocked `SqsClient`; checks the long-poll
  wait time, that the receipt handle is used for delete, and that bad messages are **never** deleted.
- `@SpringBootTest(properties = "app.aws.polling-enabled=false")` – The conditional poller bean is not
  created, so the test never tries to reach SQS.

### STEP 6: Annotations used

`@Test`, `@BeforeEach`, `@SpringBootTest`, `@WebMvcTest`, `@MockitoBean`, `@Autowired`.

### STEP 7: Spring Boot internals

`@WebMvcTest` loads only MVC components; `AwsPaymentService` and `ApiKeySecretService` are replaced by
mocks, and `GlobalExceptionHandler` is included because it is a `@RestControllerAdvice`.

### STEP 8: Communication

No network: all AWS interactions are mocked.

### STEP 9: Execution flow

`mvn test` → compile → Surefire runs all JUnit 5 classes.

### STEP 10: Sample input and output

```bash
cd aws/payment-aws-service
mvn test
```

```text
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.PaymentAwsServiceApplicationTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.config.AwsClientConfigTest
[INFO] Tests run: 6, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.controller.AwsPaymentControllerTest
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.messaging.PaymentEventPublisherTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.repository.PaymentRecordRepositoryTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.secret.ApiKeySecretServiceTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.service.AwsPaymentServiceTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.storage.ReceiptStorageServiceTest
[INFO] Tests run: 20, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

```bash
cd aws/account-aws-consumer
mvn test
```

```text
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.AccountAwsConsumerApplicationTest
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.messaging.PaymentQueuePollerTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.service.CreditServiceTest
[INFO] Tests run: 6, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

### STEP 11: Testing against LocalStack

Mocks check **your** code. To check the real AWS behaviour (conditions, redrive), run section 8.7
against LocalStack, or use Testcontainers' `LocalStackContainer` in integration tests.

### STEP 12: Common mistakes and interview questions

| Mistake | Fix |
|---------|-----|
| Mocking with the wrong overload (`putObject(any(), any())`) | Use typed matchers |
| Tests that need real AWS credentials | Mock clients or use LocalStack |
| Only testing the happy path | Test duplicate, not found, AWS errors, network errors |

---

## 8.6 Amazon MSK (managed Kafka)

MSK is covered completely in [Chapter 5, section 5.10](05-kafka.md#510-running-on-amazon-msk-with-iam-authentication):
the `aws-msk-iam-auth` runtime dependency, the `msk` Spring profile with `SASL_SSL` + `AWS_MSK_IAM`, the
IAM policies (`kafka-cluster:Connect`, `DescribeTopic`, `WriteData`, `ReadData`, `AlterGroup`,
`DescribeGroup`) and the run commands. The credentials come from the same `DefaultCredentialsProvider`
chain explained in section 8.1, so the Kafka code itself does not change between local Kafka and MSK.

| MSK fact | Value |
|----------|-------|
| Bootstrap port with IAM auth | 9098 (9198 for public access) |
| Protocol | `SASL_SSL` |
| Auth mechanism | `AWS_MSK_IAM` |
| Credentials | Task role / profile through the default chain |
| Local testing | Use the local Kafka from Chapter 5; MSK is not part of LocalStack's free edition |

---
## 8.7 Run everything end to end

1. `cd aws` → `docker compose up -d` → wait for "AWS resources are ready".
2. Terminal 1: `cd aws/payment-aws-service` → `mvn spring-boot:run`.
3. Terminal 2: `cd aws/account-aws-consumer` → `mvn spring-boot:run`.
4. Read `API_KEY` and send the `POST` from 8.3 → `201`.
5. Within a few seconds, the consumer logs `Credited 250.00 NOK for payment PAY-2026-0001`.
6. `curl http://localhost:8088/api/credits/10987654321` → `250.00`.
7. Send the same `POST` again → `409`; the consumer total stays `250.00`.
8. Send `not json` to the queue (8.4 STEP 10) → after 3 receives it is in the DLQ.
9. `docker compose down` to stop LocalStack (all data is in memory and disappears).

---

## Chapter summary

- One SDK client bean per service, with region, credentials provider, endpoint override (LocalStack
  only), timeouts and standard retries.
- Credentials come from roles in AWS (`DefaultCredentialsProvider`), never from files in the project.
- `AwsServiceException` = AWS said no (→ 502 or a specific code); `SdkClientException` = AWS not reached
  (→ 503).
- DynamoDB conditional writes give idempotency; S3 objects are encrypted; SNS fans out to SQS.
- SQS consumers long-poll, delete only after success, are idempotent, and rely on a DLQ.
- Least-privilege IAM policies list the exact actions and resources.
- MSK uses SASL/IAM with the same credentials chain.

[← Chapter 7](07-grpc.md) | [Back to README](../README.md) | [Next: Chapter 9 – AWS Lambda →](09-aws-lambda.md)
