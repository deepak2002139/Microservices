# Chapter 6 – RabbitMQ: Payment Notifications with Exchanges, Queues and a Dead Letter Queue

[← Chapter 5](05-kafka.md) | [Back to README](../README.md) | [Next: Chapter 7 – gRPC →](07-grpc.md)

In Chapter 5, Kafka stored every event in a log that many services can read again and again. RabbitMQ
works differently: it is a **message broker** that **routes** each message to one or more **queues**.
A consumer takes a message from a queue, processes it and **acknowledges** it. After the
acknowledgment, the message is gone.

That model is perfect for **work items** such as "send an SMS to the customer because the payment is
completed". You build two applications:

| Application | Port | Package | Role |
|-------------|------|---------|------|
| payment-notification-publisher | 8084 | `com.bank.payment` | Receives a REST call and publishes `PaymentCompletedNotification` to the exchange `bank.payments` with routing key `payment.completed`. Waits for the broker's **publisher confirm**. |
| notification-service | 8085 | `com.bank.notification` | Reads the queue `notification.payment-completed`, sends the customer notification once per event (idempotent), retries temporary failures and moves broken messages to the Dead Letter Queue `notification.payment-completed.dlq` |

| Topic | What you learn |
|-------|---------------|
| AMQP basics | Exchange, queue, binding, routing key, virtual host, connection, channel |
| Exchange types | direct, topic, fanout, headers |
| `RabbitTemplate` | How Spring sends messages; `Jackson2JsonMessageConverter` |
| Publisher confirms and returns | How the publisher knows that the broker stored and routed the message |
| `@RabbitListener` | Turning a method into a message consumer |
| Acknowledgment modes | `AUTO`, `MANUAL`, `NONE` and what happens on an exception |
| Retry | Spring Retry around the listener; retryable and non-retryable exceptions |
| Dead Letter Exchange / Queue | Where messages go after retries are used up |
| Idempotent consumer | Never sending the same SMS twice |

---

## 6.1 Theory: how RabbitMQ works

### Kafka or RabbitMQ?

| | Kafka (Chapter 5) | RabbitMQ (this chapter) |
|---|---|---|
| Storage model | Append-only log; records stay until retention expires | Queue; a message is deleted after it is acknowledged |
| Who decides where a message goes | The producer picks the topic (and the key picks the partition) | The **exchange** routes the message using **bindings** |
| Reading again later | Yes – reset the offset | No – once acknowledged, it is gone |
| Many independent readers | Yes, one consumer group per reader | Yes, one queue per reader, each bound to the exchange |
| Typical banking use | Event streams: ledger, fraud, reporting, audit | Commands and work items: send notification, generate statement PDF |
| Retry and dead letter | Done by the consumer (error handler + DLT) | Built into the broker (reject → dead letter exchange) |

Both are good. Many banks use both: Kafka for the event history, RabbitMQ (or SQS, Chapter 8) for work
queues.

### The vocabulary

| Term | Simple meaning | In our example |
|------|---------------|----------------|
| **Broker** | The RabbitMQ server | `localhost:5672` |
| **Virtual host (vhost)** | A separate "namespace" inside one broker, with its own exchanges, queues and permissions | The default vhost `/` |
| **Connection** | One TCP connection from the application to the broker | Spring creates it with `CachingConnectionFactory` |
| **Channel** | A light "virtual connection" inside a connection. Every send or receive uses a channel | Spring caches channels for you |
| **Exchange** | A router. Producers always publish **to an exchange**, never directly to a queue | `bank.payments` (topic exchange) |
| **Routing key** | A label on the message that the exchange uses to decide where it goes | `payment.completed` |
| **Queue** | Stores messages until a consumer takes and acknowledges them | `notification.payment-completed` |
| **Binding** | A rule: "send messages from exchange X with routing key pattern P to queue Q" | `bank.payments` + `payment.*` → `notification.payment-completed` |
| **Acknowledgment (ack)** | The consumer tells the broker "done, delete it" | Sent by Spring after the listener method returns |
| **Reject / nack** | The consumer tells the broker "I could not process it" – either put it back (`requeue=true`) or drop/dead-letter it (`requeue=false`) | Rejected without requeue → dead-lettered |
| **Dead Letter Exchange (DLX)** | The exchange that receives rejected or expired messages from a queue | `bank.payments.dlx` |
| **Dead Letter Queue (DLQ)** | A normal queue bound to the DLX | `notification.payment-completed.dlq` |
| **Prefetch** | How many unacknowledged messages the broker may push to one consumer at once | 10 |
| **Durable / persistent** | A durable queue survives a broker restart; a persistent message is written to disk | Both used |

### Exchange types

| Type | How it routes | Example |
|------|--------------|---------|
| **direct** | Routing key must be **exactly equal** to the binding key | DLX: key `payment.completed.dlq` → DLQ |
| **topic** | Binding key is a **pattern**: `*` = exactly one word, `#` = zero or more words, words separated by dots | `payment.*` matches `payment.completed` and `payment.reversed` |
| **fanout** | Ignores the key; copies the message to **every** bound queue | Broadcast "system maintenance" |
| **headers** | Routes on message header values instead of the key | Rarely used |

We use a **topic** exchange. Later, an `audit-service` can bind its own queue with `payment.#` and get
every payment message, without any change to the publisher.

### The full message flow in this chapter

```text
 curl POST /api/payment-notifications
        │
        ▼
 payment-notification-publisher :8084
   RabbitTemplate.convertAndSend("bank.payments", "payment.completed", notification, correlationData)
        │  waits for: publisher confirm (ack)  +  no "returned" (unroutable) message
        ▼
 ┌─────────────── RabbitMQ ──────────────────────────────────────────────────────────────┐
 │ exchange bank.payments (topic)                                                         │
 │     │ binding "payment.*"                                                              │
 │     ▼                                                                                  │
 │ queue notification.payment-completed   (x-dead-letter-exchange = bank.payments.dlx,    │
 │     │                                   x-dead-letter-routing-key = payment.completed.dlq)
 │     │ on reject(requeue=false)                                                         │
 │     └──────────▶ exchange bank.payments.dlx (direct) ──▶ queue notification.payment-completed.dlq
 └────────────────────────────────────────────────────────────────────────────────────────┘
        │ push (prefetch 10)
        ▼
 notification-service :8085
   @RabbitListener → NotificationService.handle(...)
     success              → method returns → Spring sends ack → message deleted
     temporary exception  → Spring Retry: attempt 2 after 1 s, attempt 3 after 2 s → then reject → DLQ
     InvalidNotificationException → not retried → reject → DLQ
     duplicate eventId    → logged and skipped → ack
```

### Acknowledgment modes (`spring.rabbitmq.listener.simple.acknowledge-mode`)

| Mode | What happens | When to use |
|------|-------------|-------------|
| `auto` (default) | Spring acks when the listener method returns normally; on an exception, Spring rejects the message | Almost always. This chapter uses it |
| `manual` | Your code calls `channel.basicAck(...)` / `basicNack(...)` | When you hand work to another thread |
| `none` | The broker deletes the message as soon as it sends it | Never for money-related messages: a crash loses the message |

> **Important default.** When the listener throws, Spring **requeues** the message by default. The
> same broken message would come back forever (a *poison message*). We set
> `default-requeue-rejected: false` so that a rejected message goes to the DLX instead.

---

## 6.2 Example 6.1 – Start RabbitMQ locally with Docker Compose

### STEP 1: Problem

Both applications need a running RabbitMQ broker, and we want to look inside it (queues, messages) with
a web UI.

### STEP 2: Approach

Run the official `rabbitmq:4-management` image. The `-management` variant includes the web UI on port
15672 and the HTTP API that we use later to publish a broken test message.

### STEP 3: File path

- `rabbitmq/docker-compose.yml`

### STEP 4: Complete code

**File:** `rabbitmq/docker-compose.yml`

```yaml
services:
  rabbitmq:
    image: rabbitmq:4-management
    container_name: bank-rabbitmq
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: ${RABBITMQ_USERNAME:-bank}
      RABBITMQ_DEFAULT_PASS: ${RABBITMQ_PASSWORD:-bank-local-only}
    volumes:
      - rabbitmq-data:/var/lib/rabbitmq

volumes:
  rabbitmq-data:
```

### STEP 5: Line-by-line explanation

- `services:` – The list of containers Compose starts.
- `rabbitmq:` – The service name. Other containers on the same Compose network can reach it with this
  host name.
- `image: rabbitmq:4-management` – RabbitMQ 4 plus the management plugin.
- `container_name: bank-rabbitmq` – A fixed name, so `docker logs bank-rabbitmq` works.
- `"5672:5672"` – AMQP, the protocol the Spring applications use (`host:container`).
- `"15672:15672"` – The management web UI and HTTP API.
- `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` – Creates this user on the first start.
  `${RABBITMQ_USERNAME:-bank}` means "use the environment variable `RABBITMQ_USERNAME`, or `bank` if it
  is not set". The fallback password is for your laptop only. **Never** use it in a shared environment.
  (Without these variables, RabbitMQ creates `guest`/`guest`, which can only log in from `localhost`
  inside the container – a common beginner surprise.)
- `volumes: - rabbitmq-data:/var/lib/rabbitmq` – Stores durable queues and persistent messages in a
  Docker volume, so they survive `docker compose restart`.
- The top-level `volumes: rabbitmq-data:` – Declares the named volume.

### STEP 6: Annotations used

None. This is configuration for Docker, not Java.

### STEP 7: Spring Boot internals

Spring is not involved yet. In the next examples, Spring Boot's `RabbitAutoConfiguration` reads
`spring.rabbitmq.host/port/username/password` and creates a `CachingConnectionFactory` that connects
to this container.

### STEP 8: Communication

`payment-notification-publisher` and `notification-service` (running on your machine) → TCP
`localhost:5672` → container. Your browser → `http://localhost:15672`.

### STEP 9: Execution flow

`docker compose up -d` → Docker pulls the image (first time only) → starts the broker → the broker
creates the user `bank` and the default vhost `/` → it listens on 5672 and 15672.

### STEP 10: Sample input and output

```bash
cd code/rabbitmq
docker compose up -d
docker ps --filter name=bank-rabbitmq --format "{{.Names}} {{.Status}}"
```

Expected output:

```text
bank-rabbitmq Up 12 seconds
```

Open `http://localhost:15672` and log in with `bank` / `bank-local-only`. You see the **Overview** page.
The **Queues and Streams** tab is still empty – the applications create the queues.

### STEP 11: Testing

```bash
docker exec bank-rabbitmq rabbitmq-diagnostics -q ping
```

Expected output:

```text
Ping succeeded
```

### STEP 12: Common mistakes and interview questions

- Using the image without `-management` and wondering why port 15672 does not answer.
- Logging in as `guest` from another machine – `guest` is limited to localhost.
- Port 5672 already in use by another local RabbitMQ → change the left side: `"5673:5672"` and set
  `RABBITMQ_PORT=5673` for the applications.
- *What is the difference between a connection and a channel?* → A connection is a TCP socket; channels
  are lightweight sessions multiplexed over it. Opening a TCP connection per message is slow, so
  applications reuse one connection and many channels.

---

## 6.3 Example 6.2 – The publisher: `payment-notification-publisher`

### STEP 1: Problem

After a payment is completed, the bank must notify the customer. The payment flow must not wait for
the SMS provider, but it **must know** that the notification request is safely stored in the broker.
If RabbitMQ is down, or the message cannot be routed to any queue, the caller must get an error and
retry – the notification must not silently disappear.

### STEP 2: Approach

1. Declare the topic exchange `bank.payments` as a Spring bean (Spring creates it in RabbitMQ).
2. Use `Jackson2JsonMessageConverter`, so the Java record is sent as JSON.
3. Enable **publisher confirms** (`publisher-confirm-type: correlated`): the broker answers `ack` when
   it has taken responsibility for the message.
4. Enable **mandatory** publishing and **returns** (`publisher-returns: true`,
   `template.mandatory: true`): if no queue is bound for the routing key, the broker returns the
   message instead of dropping it.
5. For every message, create a `CorrelationData`, send, then wait (max 5 seconds) for the confirm.
6. Answer `202 Accepted` only when the confirm is an `ack` and the message was not returned. Otherwise
   answer `503 Service Unavailable`.

### STEP 3: File paths

- `rabbitmq/payment-notification-publisher/pom.xml`
- `rabbitmq/payment-notification-publisher/src/main/resources/application.yml`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/PaymentNotificationPublisherApplication.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/config/RabbitPublisherConfig.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/event/PaymentCompletedNotification.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/dto/PaymentNotificationRequest.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/dto/PublishResult.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/exception/NotificationPublishException.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/exception/ApiError.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/service/PaymentNotificationPublisher.java`
- `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/controller/PaymentNotificationController.java`

### STEP 4: Complete code

**File:** `rabbitmq/payment-notification-publisher/pom.xml`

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
    <artifactId>payment-notification-publisher</artifactId>
    <version>1.0.0</version>
    <name>payment-notification-publisher</name>
    <description>Publishes payment notifications to RabbitMQ</description>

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
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-amqp</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.amqp</groupId>
            <artifactId>spring-rabbit-test</artifactId>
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

**File:** `rabbitmq/payment-notification-publisher/src/main/resources/application.yml`

```yaml
server:
  port: 8084

spring:
  application:
    name: payment-notification-publisher
  rabbitmq:
    host: ${RABBITMQ_HOST:localhost}
    port: ${RABBITMQ_PORT:5672}
    username: ${RABBITMQ_USERNAME:bank}
    password: ${RABBITMQ_PASSWORD:bank-local-only}
    virtual-host: /
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      mandatory: true

app:
  rabbit:
    exchange: bank.payments
    routing-key: payment.completed
    confirm-timeout: 5s

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/PaymentNotificationPublisherApplication.java`

```java
package com.bank.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class PaymentNotificationPublisherApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentNotificationPublisherApplication.class, args);
    }
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/config/RabbitPublisherConfig.java`

```java
package com.bank.payment.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class RabbitPublisherConfig {

    @Bean
    public TopicExchange paymentsExchange(@Value("${app.rabbit.exchange}") String exchangeName) {
        return new TopicExchange(exchangeName, true, false);
    }

    @Bean
    public MessageConverter jsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/event/PaymentCompletedNotification.java`

```java
package com.bank.payment.event;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentCompletedNotification(
        String eventId,
        String paymentId,
        String debtorAccount,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/dto/PaymentNotificationRequest.java`

```java
package com.bank.payment.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record PaymentNotificationRequest(
        @NotBlank(message = "paymentId is required")
        String paymentId,

        @NotBlank(message = "debtorAccount is required")
        @Pattern(regexp = "\\d{11}", message = "debtorAccount must be exactly 11 digits")
        String debtorAccount,

        @NotNull(message = "amount is required")
        @Positive(message = "amount must be greater than zero")
        @Digits(integer = 13, fraction = 2, message = "amount must have at most 2 decimals")
        BigDecimal amount,

        @NotBlank(message = "currency is required")
        @Pattern(regexp = "[A-Z]{3}", message = "currency must be a 3-letter ISO code")
        String currency) {
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/dto/PublishResult.java`

```java
package com.bank.payment.dto;

public record PublishResult(String eventId, String exchange, String routingKey) {
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/exception/NotificationPublishException.java`

```java
package com.bank.payment.exception;

public class NotificationPublishException extends RuntimeException {

    public NotificationPublishException(String message) {
        super(message);
    }

    public NotificationPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/exception/ApiError.java`

```java
package com.bank.payment.exception;

import java.time.Instant;
import java.util.Map;

public record ApiError(
        Instant timestamp,
        int status,
        String code,
        String message,
        String path,
        Map<String, String> fieldErrors) {
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`

```java
package com.bank.payment.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(NotificationPublishException.class)
    public ResponseEntity<ApiError> handlePublishFailure(NotificationPublishException ex,
                                                         HttpServletRequest request) {
        log.warn("Notification publish failed: {}", ex.getMessage());
        return build(HttpStatus.SERVICE_UNAVAILABLE, "NOTIFICATION_PUBLISH_FAILED",
                "The notification could not be stored in RabbitMQ. Please retry.", request, Map.of());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> handleValidation(MethodArgumentNotValidException ex,
                                                     HttpServletRequest request) {
        Map<String, String> fieldErrors = new LinkedHashMap<>();
        for (FieldError fieldError : ex.getBindingResult().getFieldErrors()) {
            fieldErrors.merge(fieldError.getField(), String.valueOf(fieldError.getDefaultMessage()),
                    (first, second) -> first + "; " + second);
        }
        return build(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Request validation failed", request, fieldErrors);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiError> handleUnreadable(HttpMessageNotReadableException ex,
                                                     HttpServletRequest request) {
        return build(HttpStatus.BAD_REQUEST, "MALFORMED_REQUEST",
                "The request body is missing or is not valid JSON", request, Map.of());
    }

    private ResponseEntity<ApiError> build(HttpStatus status, String code, String message,
                                           HttpServletRequest request, Map<String, String> fieldErrors) {
        ApiError body = new ApiError(Instant.now(), status.value(), code, message,
                request.getRequestURI(), fieldErrors);
        return ResponseEntity.status(status).body(body);
    }
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/service/PaymentNotificationPublisher.java`

```java
package com.bank.payment.service;

import com.bank.payment.dto.PaymentNotificationRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.event.PaymentCompletedNotification;
import com.bank.payment.exception.NotificationPublishException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class PaymentNotificationPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentNotificationPublisher.class);

    private final RabbitTemplate rabbitTemplate;
    private final String exchange;
    private final String routingKey;
    private final Duration confirmTimeout;

    public PaymentNotificationPublisher(RabbitTemplate rabbitTemplate,
                                        @Value("${app.rabbit.exchange}") String exchange,
                                        @Value("${app.rabbit.routing-key}") String routingKey,
                                        @Value("${app.rabbit.confirm-timeout}") Duration confirmTimeout) {
        this.rabbitTemplate = rabbitTemplate;
        this.exchange = exchange;
        this.routingKey = routingKey;
        this.confirmTimeout = confirmTimeout;
    }

    public PublishResult publish(PaymentNotificationRequest request) {
        PaymentCompletedNotification notification = new PaymentCompletedNotification(
                UUID.randomUUID().toString(),
                request.paymentId(),
                request.debtorAccount(),
                request.amount(),
                request.currency(),
                Instant.now());
        CorrelationData correlationData = new CorrelationData(notification.eventId());

        try {
            rabbitTemplate.convertAndSend(exchange, routingKey, notification, message -> {
                message.getMessageProperties().setMessageId(notification.eventId());
                return message;
            }, correlationData);

            CorrelationData.Confirm confirm =
                    correlationData.getFuture().get(confirmTimeout.toMillis(), TimeUnit.MILLISECONDS);

            ReturnedMessage returned = correlationData.getReturned();
            if (returned != null) {
                throw new NotificationPublishException("Message was not routed to any queue: "
                        + returned.getReplyCode() + " " + returned.getReplyText());
            }
            if (!confirm.isAck()) {
                throw new NotificationPublishException("Broker refused the message: " + confirm.getReason());
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new NotificationPublishException("Interrupted while waiting for the broker confirm", ex);
        } catch (TimeoutException ex) {
            throw new NotificationPublishException("No broker confirm within " + confirmTimeout, ex);
        } catch (ExecutionException ex) {
            throw new NotificationPublishException("Broker confirm failed", ex.getCause());
        } catch (AmqpException ex) {
            throw new NotificationPublishException("Could not send the message to RabbitMQ", ex);
        }

        log.info("Published notification eventId={} paymentId={} to {} with key {}",
                notification.eventId(), notification.paymentId(), exchange, routingKey);
        return new PublishResult(notification.eventId(), exchange, routingKey);
    }
}
```

**File:** `rabbitmq/payment-notification-publisher/src/main/java/com/bank/payment/controller/PaymentNotificationController.java`

```java
package com.bank.payment.controller;

import com.bank.payment.dto.PaymentNotificationRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.service.PaymentNotificationPublisher;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/payment-notifications")
public class PaymentNotificationController {

    private final PaymentNotificationPublisher publisher;

    public PaymentNotificationController(PaymentNotificationPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public PublishResult publish(@Valid @RequestBody PaymentNotificationRequest request) {
        return publisher.publish(request);
    }
}
```

### STEP 5: Line-by-line explanation

#### `pom.xml`

- `spring-boot-starter-parent` 3.5.10 – Manages all versions (Spring AMQP, the RabbitMQ Java client,
  Jackson). You do not write versions for Spring dependencies.
- `spring-boot-starter-amqp` – Brings **Spring AMQP** (`spring-rabbit`), the **RabbitMQ Java client**
  (`amqp-client`) and **Spring Retry**. AMQP (Advanced Message Queuing Protocol) is the protocol
  RabbitMQ speaks.
- `spring-boot-starter-web` / `-validation` / `-actuator` – REST endpoint, `@Valid` and `/actuator/health`.
  When `spring-boot-starter-amqp` is present, Actuator adds a **rabbit** health indicator: the health
  is `DOWN` when the broker cannot be reached.
- `spring-rabbit-test` (test) – Test helpers for Spring AMQP (for example `TestRabbitTemplate`). Our
  tests mainly use Mockito, but it is the standard dependency to add.

#### `application.yml`

- `spring.rabbitmq.host/port/username/password` – Where the broker is. `${RABBITMQ_HOST:localhost}` =
  environment variable or default. In production, the password comes from a secret store (Chapter 8),
  never from Git.
- `virtual-host: /` – The default vhost.
- `publisher-confirm-type: correlated` – Turns on **publisher confirms**. The broker sends `basic.ack`
  for each message after it has routed it and (for persistent messages on durable queues) written it to
  disk. `correlated` means Spring matches each confirm to the `CorrelationData` you passed.
  Other values: `none` (default – you never learn if the broker got the message) and `simple`.
- `publisher-returns: true` – Turns on **returns**: the broker sends back a message that could not be
  routed to any queue.
- `template.mandatory: true` – Sets the `mandatory` flag on every publish. Without `mandatory`, an
  unroutable message is **silently dropped** and you still get an `ack`! With it, the broker returns it
  first, then sends the `ack`.
- `app.rabbit.exchange` / `routing-key` / `confirm-timeout` – Our own settings, read with `@Value`.
  `5s` becomes a `java.time.Duration` automatically.
- `management.endpoints.web.exposure.include: health,info` – Exposes only these Actuator endpoints.

#### `RabbitPublisherConfig`

- `@Configuration` – This class defines beans.
- `@Bean public TopicExchange paymentsExchange(@Value("${app.rabbit.exchange}") String exchangeName)` –
  Declares the exchange. Spring Boot creates a `RabbitAdmin` bean. When the first connection opens,
  `RabbitAdmin` finds every `Exchange`, `Queue` and `Binding` bean and **declares** it in the broker
  (creates it if it is missing; does nothing if it already exists with the same settings).
- `new TopicExchange(exchangeName, true, false)` – Parameters: name, `durable = true` (survives broker
  restart), `autoDelete = false` (not deleted when the last queue is unbound).
- `@Bean public MessageConverter jsonMessageConverter(ObjectMapper objectMapper)` – Spring Boot's
  `RabbitTemplate` auto-configuration uses **any** `MessageConverter` bean it finds. Without it, the
  default `SimpleMessageConverter` would use Java serialization (unsafe and unreadable for other
  languages), and it fails for a record that does not implement `Serializable`.
- `new Jackson2JsonMessageConverter(objectMapper)` – Writes the object as JSON, sets
  `content_type=application/json` and adds the header `__TypeId__` with the Java class name. We pass
  Spring Boot's `ObjectMapper`, so `Instant` is written as an ISO-8601 string such as
  `"2026-12-28T10:15:30.123Z"`.

#### `PaymentCompletedNotification`

- A Java **record**: an immutable data class. The compiler creates the constructor, the accessor
  methods (`eventId()`, ...), `equals`, `hashCode` and `toString`.
- `eventId` – A unique ID per message. The consumer uses it to detect duplicates.
- `BigDecimal amount` – Never `double` for money: `0.1 + 0.2` is not exactly `0.3` in binary floating
  point.
- `Instant occurredAt` – A point in time in UTC.

#### `PaymentNotificationRequest`

- `@NotBlank` – Not `null`, not `""`, not only spaces.
- `@Pattern(regexp = "\\d{11}")` – Exactly 11 digits (a Norwegian account number). In Java strings, the
  backslash must be doubled.
- `@NotNull` + `@Positive` – The amount must exist and be greater than zero.
- `@Digits(integer = 13, fraction = 2)` – At most 13 digits before and 2 after the decimal point.
- `@Pattern(regexp = "[A-Z]{3}")` – Currency code like `NOK`.
- These annotations do nothing on their own. They are checked because the controller parameter has
  `@Valid`.

#### `PublishResult` and `ApiError`

- `PublishResult(eventId, exchange, routingKey)` – The `202` response body. The caller can log the
  `eventId` to trace the notification later.
- `ApiError(...)` – One JSON format for every error.

#### `NotificationPublishException`

- Extends `RuntimeException` (unchecked), so it does not need `throws` in method signatures.
- Two constructors: message only, or message + cause (keeps the original stack trace).

#### `GlobalExceptionHandler`

- `@RestControllerAdvice` – Applies the `@ExceptionHandler` methods to every controller, and writes the
  return value as JSON.
- `@ExceptionHandler(NotificationPublishException.class)` → `503 Service Unavailable`. `503` tells the
  client "temporary problem, retry later". We do not return the internal reason to the client; we log
  it.
- `@ExceptionHandler(MethodArgumentNotValidException.class)` → `400`. Thrown by Spring when `@Valid`
  fails. `fieldErrors.merge(...)` joins two messages for the same field with `"; "`.
- `@ExceptionHandler(HttpMessageNotReadableException.class)` → `400` when the body is not valid JSON.
- `build(...)` – Creates the `ApiError` and the `ResponseEntity`.

#### `PaymentNotificationPublisher`

- `@Service` – A Spring bean that holds business logic.
- `RabbitTemplate rabbitTemplate` – Created by Spring Boot (`RabbitAutoConfiguration`) with our
  `MessageConverter` and `mandatory=true`. It is thread-safe; one instance for the whole application.
- Constructor with four parameters – **Constructor injection**. Spring sees one constructor and calls
  it with the `RabbitTemplate` bean and three `@Value` properties.
- `new PaymentCompletedNotification(UUID.randomUUID().toString(), ..., Instant.now())` – Builds the
  message. A random UUID makes each `eventId` unique.
- `new CorrelationData(notification.eventId())` – An object that "follows" this message. Its ID is
  sent with the publish; when the broker's confirm arrives, Spring completes this object's future.
- `rabbitTemplate.convertAndSend(exchange, routingKey, notification, message -> {...}, correlationData)`:
  - `exchange` – `bank.payments`;
  - `routingKey` – `payment.completed`;
  - `notification` – converted to a `Message` (JSON bytes + properties) by the converter;
  - `message -> {...}` – a `MessagePostProcessor`: it can change the `Message` after conversion and
    before sending. We set the AMQP `message_id` property to the `eventId`. The message is
    `PERSISTENT` by default (written to disk on durable queues);
  - `correlationData` – links the confirm to this message.
- `convertAndSend` returns as soon as the bytes are written to the socket – **it does not wait** for
  the broker. That is why we wait on the future next.
- `correlationData.getFuture().get(confirmTimeout.toMillis(), TimeUnit.MILLISECONDS)` – Blocks this
  request thread until the confirm arrives, or 5 seconds pass. It returns a `CorrelationData.Confirm`.
- `correlationData.getReturned()` – Not `null` when the broker returned the message (no queue bound for
  the routing key). The broker always sends the return **before** the confirm, so when the future is
  complete, the returned message (if any) is already set. Reply code `312` with text `NO_ROUTE` is what
  you will see.
- `confirm.isAck()` – `true` = the broker accepted the message. `false` (a *nack*) = the broker could not
  handle it (for example, an internal error or a queue length limit with `reject-publish`);
  `confirm.getReason()` explains why.
- `catch (InterruptedException ex)` – Someone interrupted the waiting thread (for example, during
  shutdown). We restore the interrupt flag with `Thread.currentThread().interrupt()` – never swallow it –
  and fail the request.
- `catch (TimeoutException ex)` – No confirm within 5 s. The message **may or may not** be in the
  broker. We return `503`; the client retries. A retry creates a new `eventId`; if you need
  exactly-one notification across client retries, let the client send its own idempotency key and use
  it as `eventId` (as in Chapter 4).
- `catch (ExecutionException ex)` – The future completed with an exception (for example, the channel
  was closed). `ex.getCause()` is the real error.
- `catch (AmqpException ex)` – Spring AMQP's root exception. `AmqpConnectException` (a subclass) is
  thrown when RabbitMQ is down: `Connection refused`.
- `log.info(...)` – Only after success. Never log full account numbers in production; here the log line
  contains IDs only.

#### `PaymentNotificationController`

- `@RestController` + `@RequestMapping("/api/payment-notifications")` – Base path of the endpoint.
- `@PostMapping` – Handles `POST /api/payment-notifications`.
- `@ResponseStatus(HttpStatus.ACCEPTED)` – Success status `202 Accepted` = "I took your request; it
  will be processed later". The SMS has not been sent yet, so `200 OK` or `201 Created` would be
  misleading.
- `@Valid @RequestBody PaymentNotificationRequest request` – Read JSON into the record, then validate it.

### STEP 6: Annotations used

| Annotation | Short explanation | Full entry |
|------------|------------------|------------|
| `@SpringBootApplication` | Starts auto-configuration and component scanning | [Chapter 10](10-annotation-reference.md#springbootapplication) |
| `@Configuration`, `@Bean` | Class with bean factory methods | [Chapter 10](10-annotation-reference.md#configuration) |
| `@Value` | Injects a property value | [Chapter 10](10-annotation-reference.md#value) |
| `@Service` | Business-logic bean | [Chapter 10](10-annotation-reference.md#service) |
| `@RestController`, `@RequestMapping`, `@PostMapping`, `@RequestBody` | REST endpoint | [Chapter 10](10-annotation-reference.md#restcontroller) |
| `@ResponseStatus` | Sets the success status code of a handler method (here `202`) | – |
| `@Valid`, `@NotBlank`, `@NotNull`, `@Pattern`, `@Positive`, `@Digits` | Bean Validation | [Chapter 10](10-annotation-reference.md#notnull) |
| `@RestControllerAdvice`, `@ExceptionHandler` | Global error handling | [Chapter 10](10-annotation-reference.md#exceptionhandler) |

### STEP 7: Spring Boot internals

1. `RabbitAutoConfiguration` sees `RabbitTemplate` on the classpath and creates:
   - `CachingConnectionFactory` – from `spring.rabbitmq.*`, with `publisherConfirmType=CORRELATED` and
     `publisherReturns=true`. It opens **one** TCP connection (lazily, on first use) and caches channels.
   - `RabbitTemplate` – using our `MessageConverter` bean and `mandatory=true`.
   - `RabbitAdmin` – declares our `TopicExchange` bean when the connection opens.
2. On `convertAndSend`, `RabbitTemplate`:
   1. calls `Jackson2JsonMessageConverter.toMessage(...)` → JSON bytes + `content_type` + `__TypeId__`;
   2. runs our `MessagePostProcessor` (sets `message_id`);
   3. takes a channel from the cache (in confirm mode, a `PublisherCallbackChannel`);
   4. registers the `CorrelationData` as "pending" for the channel's next publish sequence number;
   5. calls `channel.basicPublish(exchange, routingKey, mandatory=true, properties, body)`.
3. The broker routes the message. If no queue matches, it sends `basic.return` → Spring stores it in
   `correlationData.setReturned(...)`. Then the broker sends `basic.ack` (or `basic.nack`) → Spring
   completes `correlationData.getFuture()`.

### STEP 8: Communication

```text
HTTP client ──JSON──▶ PaymentNotificationController ──▶ PaymentNotificationPublisher
                                                          │ RabbitTemplate (AMQP 0-9-1 over TCP 5672)
                                                          ▼
                                       RabbitMQ exchange bank.payments ──▶ (queues bound by notification-service)
                                                          │ basic.return? basic.ack/nack
                                                          ▼
                                        CorrelationData future completes ──▶ 202 or 503
```

The publisher knows **nothing** about notification-service. It only knows the exchange and the routing
key. That is loose coupling.

### STEP 9: Execution flow

1. `POST /api/payment-notifications` arrives. Jackson creates `PaymentNotificationRequest`.
2. Validation runs. Invalid → `MethodArgumentNotValidException` → `400`.
3. The controller calls `publisher.publish(request)`.
4. A new notification and `CorrelationData` are created; `convertAndSend` writes the message.
5. The thread waits for the confirm (max 5 s).
6. Routed + ack → log line → `202` with `PublishResult`.
7. Returned (no queue) → `503`. Nack → `503`. Timeout → `503`. Broker down → `AmqpConnectException` → `503`.

### STEP 10: Sample input and output

Request (notification-service must have created its queue first – see section 6.7):

```bash
curl -i -X POST http://localhost:8084/api/payment-notifications \
  -H "Content-Type: application/json" \
  -d '{"paymentId":"PAY-1001","debtorAccount":"12345678901","amount":250.00,"currency":"NOK"}'
```

Response:

```text
HTTP/1.1 202
Content-Type: application/json

{"eventId":"0b6f6f0e-8c55-4d1e-9a51-3f7e1a0c2b11","exchange":"bank.payments","routingKey":"payment.completed"}
```

Publisher log:

```text
INFO ... c.b.p.s.PaymentNotificationPublisher : Published notification eventId=0b6f6f0e-8c55-4d1e-9a51-3f7e1a0c2b11 paymentId=PAY-1001 to bank.payments with key payment.completed
```

Validation error:

```bash
curl -i -X POST http://localhost:8084/api/payment-notifications \
  -H "Content-Type: application/json" \
  -d '{"paymentId":"PAY-1002","debtorAccount":"123","amount":-1,"currency":"NOK"}'
```

```text
HTTP/1.1 400

{"timestamp":"2026-12-28T10:16:02.511Z","status":400,"code":"VALIDATION_FAILED","message":"Request validation failed","path":"/api/payment-notifications","fieldErrors":{"debtorAccount":"debtorAccount must be exactly 11 digits","amount":"amount must be greater than zero"}}
```

(The order of the two field errors can differ.)

Queue not created yet (notification-service never started) – the message is **returned**:

```text
HTTP/1.1 503

{"timestamp":"2026-12-28T10:17:40.002Z","status":503,"code":"NOTIFICATION_PUBLISH_FAILED","message":"The notification could not be stored in RabbitMQ. Please retry.","path":"/api/payment-notifications","fieldErrors":{}}
```

```text
WARN ... c.b.p.e.GlobalExceptionHandler : Notification publish failed: Message was not routed to any queue: 312 NO_ROUTE
```

### STEP 11: Testing

The automated tests are in section 6.6. Manual checks:

- Stop RabbitMQ (`docker compose stop`) and call the endpoint → `503`, log:
  `Notification publish failed: Could not send the message to RabbitMQ`.
- `curl http://localhost:8084/actuator/health` → `{"status":"DOWN"}` while RabbitMQ is stopped, `UP` again
  after `docker compose start`.

### STEP 12: Common mistakes and interview questions

- **Fire-and-forget without confirms.** `convertAndSend` returning normally does **not** mean the broker
  has the message.
- **Confirms without `mandatory`.** An unroutable message gets an `ack` and disappears. Use both.
- **Waiting for the confirm with no timeout** → a request thread can hang forever.
- **Java serialization** (no JSON converter) → security risk and `IllegalArgumentException` for
  non-`Serializable` objects.
- *What is the difference between a publisher confirm and a consumer ack?* → A publisher confirm is from
  broker to producer ("I have your message"). A consumer ack is from consumer to broker ("I processed it,
  delete it").
- *Why does a producer publish to an exchange instead of a queue?* → So that routing can change (new
  queues, new consumers) without changing the producer.

---

## 6.4 Example 6.3 – The consumer topology: queues, bindings, DLX and retry

### STEP 1: Problem

notification-service needs its own queue, bound to `bank.payments`. Messages that fail must be retried a
few times (the SMS provider can be briefly unavailable), but a message that can **never** succeed (for
example, a negative amount) must not be retried, and no failed message may block the queue or be lost.

### STEP 2: Approach

1. Declare (as beans): the topic exchange, the queue with dead-letter arguments, the dead letter
   exchange, the dead letter queue, and two bindings.
2. Configure the listener in `application.yml`: auto ack, prefetch, concurrency, Spring Retry with
   exponential back-off and `default-requeue-rejected: false`.
3. Add a `RabbitRetryTemplateCustomizer` that marks `InvalidNotificationException` as **not
   retryable**.
4. Use the same JSON converter as the publisher.

### STEP 3: File paths

- `rabbitmq/notification-service/pom.xml`
- `rabbitmq/notification-service/src/main/resources/application.yml`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/NotificationServiceApplication.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/exception/InvalidNotificationException.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/config/RabbitTopologyConfig.java`

### STEP 4: Complete code

**File:** `rabbitmq/notification-service/pom.xml`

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
    <artifactId>notification-service</artifactId>
    <version>1.0.0</version>
    <name>notification-service</name>
    <description>Consumes payment notifications from RabbitMQ</description>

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
            <artifactId>spring-boot-starter-amqp</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.amqp</groupId>
            <artifactId>spring-rabbit-test</artifactId>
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

**File:** `rabbitmq/notification-service/src/main/resources/application.yml`

```yaml
server:
  port: 8085

spring:
  application:
    name: notification-service
  rabbitmq:
    host: ${RABBITMQ_HOST:localhost}
    port: ${RABBITMQ_PORT:5672}
    username: ${RABBITMQ_USERNAME:bank}
    password: ${RABBITMQ_PASSWORD:bank-local-only}
    virtual-host: /
    listener:
      simple:
        acknowledge-mode: auto
        prefetch: 10
        concurrency: 1
        max-concurrency: 3
        default-requeue-rejected: false
        retry:
          enabled: true
          max-attempts: 3
          initial-interval: 1s
          multiplier: 2.0
          max-interval: 5s

app:
  rabbit:
    exchange: bank.payments
    binding-pattern: payment.*
    queue: notification.payment-completed
    dead-letter-exchange: bank.payments.dlx
    dead-letter-queue: notification.payment-completed.dlq
    dead-letter-routing-key: payment.completed.dlq

management:
  endpoints:
    web:
      exposure:
        include: health,info
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/NotificationServiceApplication.java`

```java
package com.bank.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/exception/InvalidNotificationException.java`

```java
package com.bank.notification.exception;

import org.springframework.amqp.AmqpRejectAndDontRequeueException;

public class InvalidNotificationException extends AmqpRejectAndDontRequeueException {

    public InvalidNotificationException(String message) {
        super(message);
    }
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/config/RabbitTopologyConfig.java`

```java
package com.bank.notification.config;

import com.bank.notification.exception.InvalidNotificationException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.boot.autoconfigure.amqp.RabbitRetryTemplateCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.retry.policy.SimpleRetryPolicy;

import java.util.Map;

@Configuration
public class RabbitTopologyConfig {

    @Bean
    public TopicExchange paymentsExchange(@Value("${app.rabbit.exchange}") String name) {
        return new TopicExchange(name, true, false);
    }

    @Bean
    public DirectExchange deadLetterExchange(@Value("${app.rabbit.dead-letter-exchange}") String name) {
        return new DirectExchange(name, true, false);
    }

    @Bean
    public Queue paymentCompletedQueue(@Value("${app.rabbit.queue}") String name,
                                       @Value("${app.rabbit.dead-letter-exchange}") String deadLetterExchange,
                                       @Value("${app.rabbit.dead-letter-routing-key}") String deadLetterRoutingKey) {
        return QueueBuilder.durable(name)
                .deadLetterExchange(deadLetterExchange)
                .deadLetterRoutingKey(deadLetterRoutingKey)
                .build();
    }

    @Bean
    public Queue paymentCompletedDeadLetterQueue(@Value("${app.rabbit.dead-letter-queue}") String name) {
        return QueueBuilder.durable(name).build();
    }

    @Bean
    public Binding paymentCompletedBinding(@Qualifier("paymentCompletedQueue") Queue queue,
                                           TopicExchange paymentsExchange,
                                           @Value("${app.rabbit.binding-pattern}") String bindingPattern) {
        return BindingBuilder.bind(queue).to(paymentsExchange).with(bindingPattern);
    }

    @Bean
    public Binding paymentCompletedDeadLetterBinding(@Qualifier("paymentCompletedDeadLetterQueue") Queue queue,
                                                     DirectExchange deadLetterExchange,
                                                     @Value("${app.rabbit.dead-letter-routing-key}") String routingKey) {
        return BindingBuilder.bind(queue).to(deadLetterExchange).with(routingKey);
    }

    @Bean
    public MessageConverter jsonMessageConverter(ObjectMapper objectMapper) {
        return new Jackson2JsonMessageConverter(objectMapper);
    }

    @Bean
    public RabbitRetryTemplateCustomizer notRetryableInvalidNotifications(RabbitProperties rabbitProperties) {
        int maxAttempts = rabbitProperties.getListener().getSimple().getRetry().getMaxAttempts();
        return (target, retryTemplate) -> {
            if (target == RabbitRetryTemplateCustomizer.Target.LISTENER) {
                retryTemplate.setRetryPolicy(new SimpleRetryPolicy(maxAttempts,
                        Map.of(InvalidNotificationException.class, false), true, true));
            }
        };
    }
}
```

### STEP 5: Line-by-line explanation

#### `pom.xml`

- Same starters as the publisher, without validation (the consumer validates business rules in code).

#### `application.yml` – the listener settings

- `listener.simple` – Settings for the `SimpleMessageListenerContainer` (the default container type).
- `acknowledge-mode: auto` – Ack on success, reject on exception.
- `prefetch: 10` – The broker pushes at most 10 unacknowledged messages to each consumer. Higher =
  faster, but more messages are "in flight" (redelivered if the app crashes). Low values spread work
  more evenly between instances.
- `concurrency: 1` / `max-concurrency: 3` – Start with 1 consumer thread; Spring adds threads (up to 3)
  when messages keep arriving. Each thread processes messages one by one, so a queue with several
  threads does **not** keep strict order.
- `default-requeue-rejected: false` – When the listener finally fails, reject with `requeue=false`. The
  broker then sends the message to the queue's **dead letter exchange**. With `true` (the default) the
  message is put back at the head of the queue and comes back immediately – an endless loop.
- `retry.enabled: true` – Wraps the listener in a **Spring Retry** interceptor. Retries happen **inside
  the application, on the same thread**, before Spring acks or rejects. The broker does not see the
  retries.
- `max-attempts: 3` – 3 attempts in total (1 + 2 retries).
- `initial-interval: 1s`, `multiplier: 2.0`, `max-interval: 5s` – Wait 1 s, then 2 s (then 4 s, capped
  at 5 s, if you allowed more attempts). While the thread waits, it does not process other messages –
  keep total retry time short (seconds, not minutes).
- When all attempts fail, Spring Boot's recoverer (`RejectAndDontRequeueRecoverer`) throws
  `AmqpRejectAndDontRequeueException` → the container rejects without requeue → DLQ.

#### `app.rabbit.*`

- `binding-pattern: payment.*` – Our queue gets `payment.completed` (and later `payment.reversed`).
- `dead-letter-*` – Names for the DLX, the DLQ and the key that connects them.

#### `InvalidNotificationException`

- Extends `AmqpRejectAndDontRequeueException`. When a listener throws this type (directly or as the
  cause), the container **always** rejects without requeue, even if `default-requeue-rejected` were
  `true`. So the class name documents the intent: "this message is broken – do not try again".

#### `RabbitTopologyConfig`

- `paymentsExchange(...)` – The consumer **also** declares `bank.payments`. Declarations are idempotent:
  both services declare the same exchange with the same settings, so it does not matter which one starts
  first. (If the settings differ – for example, durable in one and not the other – the broker refuses with
  `PRECONDITION_FAILED – inequivalent arg 'durable'`.)
- `new DirectExchange(name, true, false)` – The DLX: durable, not auto-deleted. Direct = exact key match.
- `QueueBuilder.durable(name)` – A durable queue (it survives a broker restart). The alternative
  `nonDurable(...)` is for temporary data only.
- `.deadLetterExchange(deadLetterExchange)` – Adds the queue argument `x-dead-letter-exchange =
  bank.payments.dlx`. Rejected (requeue=false), expired (TTL) or overflowing messages are re-published
  there.
- `.deadLetterRoutingKey(deadLetterRoutingKey)` – Adds `x-dead-letter-routing-key =
  payment.completed.dlq`. Without it, the message keeps its original key `payment.completed`.
- **Queue arguments cannot be changed later.** Declaring an existing queue with different arguments fails
  with `PRECONDITION_FAILED – inequivalent arg 'x-dead-letter-exchange'`. Delete the queue (or use a
  policy) when you need to change them.
- `paymentCompletedDeadLetterQueue(...)` – A plain durable queue for broken messages. Operations staff
  inspect it in the UI and can move messages back after a fix ("shovel").
- `@Qualifier("paymentCompletedQueue") Queue queue` – There are **two** `Queue` beans. `@Qualifier`
  says which one to inject by bean name (the method name).
- `BindingBuilder.bind(queue).to(paymentsExchange).with(bindingPattern)` – Creates the binding
  `bank.payments --payment.*--> notification.payment-completed`.
- `BindingBuilder.bind(queue).to(deadLetterExchange).with(routingKey)` – `bank.payments.dlx
  --payment.completed.dlq--> notification.payment-completed.dlq`.
- `jsonMessageConverter(...)` – Spring Boot sets this converter on the listener container factory too,
  so `@RabbitListener` methods receive Java objects.
- `RabbitRetryTemplateCustomizer` – A Spring Boot callback interface. Boot calls it with every
  `RetryTemplate` it builds for RabbitMQ (`Target.SENDER` for `RabbitTemplate` retries,
  `Target.LISTENER` for listener retries). We change only the listener one.
- `rabbitProperties.getListener().getSimple().getRetry().getMaxAttempts()` – Reads `max-attempts: 3`
  from YAML, so there is only one place to change it.
- `new SimpleRetryPolicy(maxAttempts, Map.of(InvalidNotificationException.class, false), true, true)`:
  - `maxAttempts` – 3;
  - `Map.of(InvalidNotificationException.class, false)` – this exception type is **not** retryable;
  - first `true` – `traverseCauses`: look at the **cause chain** too. The listener's exception reaches
    the retry interceptor wrapped in `ListenerExecutionFailedException`, so without this flag the
    policy would never see our exception;
  - second `true` – `defaultValue`: every **other** exception is retryable.
- When the policy says "do not retry", Spring Retry calls the recoverer **immediately** → reject → DLQ
  after 1 attempt.

### STEP 6: Annotations used

| Annotation | Short explanation | Full entry |
|------------|------------------|------------|
| `@Configuration`, `@Bean` | Bean factory class and methods | [Chapter 10](10-annotation-reference.md#configuration) |
| `@Value` | Property injection | [Chapter 10](10-annotation-reference.md#value) |
| `@Qualifier` | Chooses one bean when several beans have the same type | – |

### STEP 7: Spring Boot internals

1. `RabbitAutoConfiguration` creates the `CachingConnectionFactory`, `RabbitTemplate` and `RabbitAdmin`.
2. `RabbitAnnotationDrivenConfiguration` creates the `SimpleRabbitListenerContainerFactory` named
   `rabbitListenerContainerFactory`, using `listener.simple.*`, our `MessageConverter` and a retry
   interceptor (`RetryInterceptorBuilder.stateless()`) built from `retry.*` **plus our customizer**, with
   `RejectAndDontRequeueRecoverer` as the final step.
3. When the listener container starts, it opens a connection. `RabbitAdmin` listens for "connection
   created" and declares all `Exchange`, `Queue` and `Binding` beans in the broker. It does this again
   after every reconnect, so a broker reset recreates the topology automatically.

### STEP 8: Communication

`RabbitAdmin` → broker: `exchange.declare`, `queue.declare` (with arguments), `queue.bind`. The listener
container → broker: `basic.qos(prefetch=10)`, `basic.consume(queue)`; the broker pushes
`basic.deliver`; the container answers `basic.ack` or `basic.reject(requeue=false)`.

### STEP 9: Execution flow (one failing message)

```text
deliver → attempt 1 throws RuntimeException  → wait 1 s
        → attempt 2 throws RuntimeException  → wait 2 s
        → attempt 3 throws RuntimeException  → retries exhausted
        → RejectAndDontRequeueRecoverer → AmqpRejectAndDontRequeueException
        → container: basic.reject(requeue=false)
        → broker: queue's x-dead-letter-exchange → bank.payments.dlx --payment.completed.dlq--> DLQ

deliver → attempt 1 throws InvalidNotificationException → policy: not retryable
        → recoverer immediately → reject → DLQ
```

The broker adds an `x-death` header to a dead-lettered message: original queue, reason (`rejected`),
original exchange and routing keys, and a count.

### STEP 10: Sample input and output

Start notification-service (section 6.7), then:

```bash
docker exec bank-rabbitmq rabbitmqctl list_queues name arguments messages
```

Expected output (format can differ slightly between versions):

```text
name	arguments	messages
notification.payment-completed.dlq	[]	0
notification.payment-completed	[{"x-dead-letter-exchange","bank.payments.dlx"},{"x-dead-letter-routing-key","payment.completed.dlq"}]	0
```

```bash
docker exec bank-rabbitmq rabbitmqctl list_bindings source_name routing_key destination_name
```

```text
source_name	routing_key	destination_name
	notification.payment-completed	notification.payment-completed
	notification.payment-completed.dlq	notification.payment-completed.dlq
bank.payments	payment.*	notification.payment-completed
bank.payments.dlx	payment.completed.dlq	notification.payment-completed.dlq
```

(The bindings with an empty source are the **default exchange**: every queue is automatically bound to
it with its own name.)

### STEP 11: Testing

`RabbitTopologyConfigTest` and `RetryPolicyTest` in section 6.6 check the queue arguments and the retry
decisions without a broker.

### STEP 12: Common mistakes and interview questions

- **Changing queue arguments in code** and getting `PRECONDITION_FAILED` at startup. Queue arguments are
  fixed when the queue is created.
- **Forgetting the DLQ binding** → dead-lettered messages are dropped by the DLX, because no queue
  matches.
- **Long retry intervals** (minutes) inside the listener → the consumer thread is blocked; use a delayed
  retry queue (TTL + DLX) for long waits.
- **Retrying validation errors** → wasted time and noisy logs. Mark them as not retryable.
- *How does a dead letter exchange work?* → It is a queue argument. When a message is rejected without
  requeue, expires, or exceeds the queue length, the broker re-publishes it to the DLX with the DLX
  routing key, and adds the `x-death` header.
- *Stateless vs stateful retry?* → Stateless retry repeats the call in memory on the same thread (our
  case). Stateful retry rejects and requeues the message and needs a message ID to count attempts; it is
  used with transactions.

---

## 6.5 Example 6.4 – The listener, the idempotent notification service and a status endpoint

### STEP 1: Problem

Each `PaymentCompletedNotification` must produce **exactly one** customer notification. RabbitMQ
guarantees *at-least-once* delivery: after a consumer crash, an unacknowledged message is delivered
again. Without protection, the customer gets two SMS messages for one payment.

### STEP 2: Approach

1. `PaymentCompletedListener` – a thin `@RabbitListener` that only passes the message to the service.
2. `NotificationService` – validates the message, checks the `eventId` (duplicate → skip), formats the
   text with a **masked** account number, calls the sender, and stores the result.
3. `NotificationSender` – the boundary to the SMS/email provider (here it writes a log line). If it
   throws, the listener throws, and Spring retries.
4. `NotificationController` – `GET /api/notifications` to see what was sent.

> **About the in-memory store.** We keep sent notifications in a `ConcurrentHashMap` so that the example
> needs no database. It is lost on restart and not shared between instances. In production, store
> processed `eventId`s in a database table with a **unique constraint** (exactly like `ProcessedEvent`
> in Chapter 5).

### STEP 3: File paths

- `rabbitmq/notification-service/src/main/java/com/bank/notification/event/PaymentCompletedNotification.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/model/SentNotification.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/service/NotificationSender.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/service/NotificationService.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/listener/PaymentCompletedListener.java`
- `rabbitmq/notification-service/src/main/java/com/bank/notification/controller/NotificationController.java`

### STEP 4: Complete code

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/event/PaymentCompletedNotification.java`

```java
package com.bank.notification.event;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentCompletedNotification(
        String eventId,
        String paymentId,
        String debtorAccount,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/model/SentNotification.java`

```java
package com.bank.notification.model;

import java.time.Instant;

public record SentNotification(
        String eventId,
        String paymentId,
        String maskedAccount,
        String text,
        Instant sentAt) {
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/service/NotificationSender.java`

```java
package com.bank.notification.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class NotificationSender {

    private static final Logger log = LoggerFactory.getLogger(NotificationSender.class);

    public void send(String maskedAccount, String text) {
        log.info("SMS to owner of account {}: {}", maskedAccount, text);
    }
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/service/NotificationService.java`

```java
package com.bank.notification.service;

import com.bank.notification.event.PaymentCompletedNotification;
import com.bank.notification.exception.InvalidNotificationException;
import com.bank.notification.model.SentNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class NotificationService {

    private static final Logger log = LoggerFactory.getLogger(NotificationService.class);

    private final NotificationSender sender;
    private final Clock clock;
    private final Map<String, SentNotification> sentByEventId = new ConcurrentHashMap<>();
    private final Set<String> inProgress = ConcurrentHashMap.newKeySet();

    @Autowired
    public NotificationService(NotificationSender sender) {
        this(sender, Clock.systemUTC());
    }

    NotificationService(NotificationSender sender, Clock clock) {
        this.sender = sender;
        this.clock = clock;
    }

    public boolean handle(PaymentCompletedNotification notification) {
        validate(notification);
        String eventId = notification.eventId();
        if (sentByEventId.containsKey(eventId) || !inProgress.add(eventId)) {
            log.info("Duplicate notification eventId={} skipped", eventId);
            return false;
        }
        try {
            String maskedAccount = mask(notification.debtorAccount());
            String text = "Payment %s of %s %s from account %s is completed.".formatted(
                    notification.paymentId(), notification.amount().toPlainString(),
                    notification.currency(), maskedAccount);
            sender.send(maskedAccount, text);
            sentByEventId.put(eventId, new SentNotification(eventId, notification.paymentId(),
                    maskedAccount, text, Instant.now(clock)));
            return true;
        } finally {
            inProgress.remove(eventId);
        }
    }

    public List<SentNotification> findAll() {
        return sentByEventId.values().stream()
                .sorted(Comparator.comparing(SentNotification::sentAt))
                .toList();
    }

    public Optional<SentNotification> findByEventId(String eventId) {
        return Optional.ofNullable(sentByEventId.get(eventId));
    }

    private static void validate(PaymentCompletedNotification notification) {
        if (notification == null) {
            throw new InvalidNotificationException("Notification body is missing");
        }
        if (isBlank(notification.eventId()) || isBlank(notification.paymentId())) {
            throw new InvalidNotificationException("eventId and paymentId are required");
        }
        if (notification.debtorAccount() == null || !notification.debtorAccount().matches("\\d{11}")) {
            throw new InvalidNotificationException("debtorAccount must be 11 digits for eventId=" + notification.eventId());
        }
        if (notification.amount() == null || notification.amount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new InvalidNotificationException("amount must be positive for eventId=" + notification.eventId());
        }
        if (notification.currency() == null || !notification.currency().matches("[A-Z]{3}")) {
            throw new InvalidNotificationException("currency must be a 3-letter code for eventId=" + notification.eventId());
        }
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    static String mask(String accountNumber) {
        return "*".repeat(accountNumber.length() - 4) + accountNumber.substring(accountNumber.length() - 4);
    }
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/listener/PaymentCompletedListener.java`

```java
package com.bank.notification.listener;

import com.bank.notification.event.PaymentCompletedNotification;
import com.bank.notification.service.NotificationService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
public class PaymentCompletedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentCompletedListener.class);

    private final NotificationService notificationService;

    public PaymentCompletedListener(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    @RabbitListener(id = "paymentCompletedListener", queues = "${app.rabbit.queue}")
    public void onPaymentCompleted(@Payload PaymentCompletedNotification notification,
                                   @Header(name = AmqpHeaders.MESSAGE_ID, required = false) String messageId,
                                   @Header(name = AmqpHeaders.REDELIVERED, required = false) Boolean redelivered) {
        log.info("Received messageId={} eventId={} redelivered={}", messageId,
                notification == null ? null : notification.eventId(), redelivered);
        notificationService.handle(notification);
    }
}
```

**File:** `rabbitmq/notification-service/src/main/java/com/bank/notification/controller/NotificationController.java`

```java
package com.bank.notification.controller;

import com.bank.notification.model.SentNotification;
import com.bank.notification.service.NotificationService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/notifications")
public class NotificationController {

    private final NotificationService notificationService;

    public NotificationController(NotificationService notificationService) {
        this.notificationService = notificationService;
    }

    @GetMapping
    public List<SentNotification> findAll() {
        return notificationService.findAll();
    }

    @GetMapping("/{eventId}")
    public ResponseEntity<SentNotification> findOne(@PathVariable String eventId) {
        return ResponseEntity.of(notificationService.findByEventId(eventId));
    }
}
```

### STEP 5: Line-by-line explanation

#### `PaymentCompletedNotification` (consumer copy)

- The **same field names** as the publisher's record, in the consumer's own package. Each service owns
  its classes; they share only the JSON contract. The publisher's `__TypeId__` header names
  `com.bank.payment.event.PaymentCompletedNotification`, a class that does not exist here. That is fine:
  for `@RabbitListener` methods, the converter uses the **method parameter type** (it is "inferred") and
  ignores the header.

#### `SentNotification`

- What we store and return: IDs, masked account, the text and the send time.

#### `NotificationSender`

- `@Component` – A general Spring bean.
- `send(maskedAccount, text)` – The integration point. A real version calls an SMS provider over HTTP
  (with timeouts, like Chapter 4). Any exception it throws travels up to the listener and triggers a
  retry.

#### `NotificationService`

- `private final Map<String, SentNotification> sentByEventId = new ConcurrentHashMap<>()` – Thread-safe
  map. With `max-concurrency: 3`, three threads can call `handle` at the same time.
- `Set<String> inProgress = ConcurrentHashMap.newKeySet()` – Event IDs being processed right now.
  `inProgress.add(eventId)` returns `false` if another thread is already handling the same ID. That
  closes the race "two copies of one message arrive at the same moment".
- `@Autowired public NotificationService(NotificationSender sender)` – The constructor Spring uses. It
  delegates to the second constructor with `Clock.systemUTC()` (the real UTC clock).
- `NotificationService(NotificationSender sender, Clock clock)` – Package-private, for tests: they pass
  a fixed clock.
- **How Spring chooses a constructor:** one constructor → Spring uses it (no annotation needed).
  Several constructors → Spring uses the one marked `@Autowired`; if none is marked, it tries a no-arg
  constructor and fails with `No default constructor found` when there is none. Visibility
  (`public` or not) does not matter. Our class has two constructors, so `@Autowired` is **required**
  here.
- `handle(notification)` returns `true` when an SMS was sent, `false` for a duplicate.
- `validate(notification)` – Business checks. Broken data → `InvalidNotificationException` → no retry →
  DLQ.
- `sentByEventId.containsKey(eventId) || !inProgress.add(eventId)` – Already sent, or being sent now →
  log and return. The listener returns normally, so the duplicate is **acked** and removed from the
  queue.
- `mask(...)` – `12345678901` → `*******8901`. Personal data (full account numbers) must not appear in
  SMS texts or logs.
- `"...".formatted(...)` – Java 15+ shortcut for `String.format`.
- `amount().toPlainString()` – `250.00`, never scientific notation like `2.5E+2`.
- `sender.send(...)` **before** `sentByEventId.put(...)` – We record "sent" only after the provider
  accepted it. If `send` throws, nothing is stored, so the retry sends again.
- `finally { inProgress.remove(eventId); }` – Always clear the "in progress" mark, also when `send`
  throws; otherwise retries would be treated as duplicates.
- `findAll()` – Sorted by send time for a stable API response.
- `findByEventId(...)` – `Optional` = "maybe a value".

#### `PaymentCompletedListener`

- `@Component` – The listener must be a bean, otherwise Spring never finds the `@RabbitListener`.
- `@RabbitListener(id = "paymentCompletedListener", queues = "${app.rabbit.queue}")`:
  - `id` – The container's name in the `RabbitListenerEndpointRegistry`. Useful to stop/start it and
    in log thread names.
  - `queues` – The queue to consume. `${...}` reads the property. The queue must **exist**: by default
    the container fails to start consuming if it is missing (`missingQueuesFatal`). Our `Queue` bean
    makes sure it exists.
  - Other useful attributes: `concurrency = "1-3"` (overrides YAML for this listener),
    `containerFactory = "..."`, `ackMode = "MANUAL"`, `bindings = @QueueBinding(...)` (declare the
    queue inline).
- `@Payload PaymentCompletedNotification notification` – The message body, converted from JSON.
  `@Payload` is optional for the single un-annotated parameter, but it makes the code clear.
- `@Header(name = AmqpHeaders.MESSAGE_ID, required = false) String messageId` – The AMQP `message_id`
  property that the publisher set. `required = false` – older messages may not have it; without it,
  Spring would throw `MessageHandlingException: Missing header`.
- `@Header(name = AmqpHeaders.REDELIVERED, required = false) Boolean redelivered` – `true` when the
  broker delivers a message again after the consumer did not ack it (for example, after a crash). It is
  a hint to be careful – your idempotency check is what protects you.
- The method returns `void`. Returning normally = success → ack.

#### `NotificationController`

- `@GetMapping` – `GET /api/notifications` → list.
- `@GetMapping("/{eventId}")` + `@PathVariable String eventId` – One notification.
- `ResponseEntity.of(optional)` – `200` with the body when present, `404` with an empty body when empty.

### STEP 6: Annotations used

| Annotation | Short explanation | Full entry |
|------------|------------------|------------|
| `@Component` | Generic bean | [Chapter 10](10-annotation-reference.md#component) |
| `@Service` | Business-logic bean | [Chapter 10](10-annotation-reference.md#service) |
| `@Autowired` | Selects the constructor Spring uses | [Chapter 10](10-annotation-reference.md#autowired) |
| `@RabbitListener` | Turns a method into a queue consumer | below |
| `@Payload`, `@Header` | Bind the body / one header to a parameter | [Chapter 10](10-annotation-reference.md#kafkalistener) (same annotations as Kafka) |
| `@RestController`, `@GetMapping`, `@PathVariable` | REST endpoints | [Chapter 10](10-annotation-reference.md#restcontroller) |

**`@RabbitListener` in 8 points**

1. **Meaning** – "Call this method for every message in these queues."
2. **Why** – You write business code; Spring handles connections, channels, threads, conversion, acks
   and retries.
3. **Internals** – `RabbitListenerAnnotationBeanPostProcessor` finds the annotation after the bean is
   created and registers an endpoint. `RabbitListenerEndpointRegistry` creates a
   `SimpleMessageListenerContainer` for it from `rabbitListenerContainerFactory`. The container's
   threads receive `basic.deliver`, convert the message, call your method through a
   `MessagingMessageListenerAdapter`, then ack or reject.
4. **If removed** – The method is a normal method; nobody consumes the queue; messages pile up.
5. **Where** – On a method of a Spring bean (or on a class, with `@RabbitHandler` methods – the same idea
   as `@KafkaHandler`).
6. **Mandatory?** – Yes for annotation-driven consumers (the alternative is building a container by hand).
7. **Attributes** – `id`, `queues`, `queuesToDeclare`, `bindings`, `containerFactory`, `concurrency`,
   `ackMode`, `autoStartup`, `exclusive`, `priority`, `errorHandler`, `returnExceptions`.
8. **Example** – `@RabbitListener(queues = "notification.payment-completed")`.

`@EnableRabbit` (the twin of `@EnableKafka`) is added automatically by Spring Boot.

### STEP 7: Spring Boot internals

When a message arrives:

1. A container thread receives `basic.deliver` (body + properties + delivery tag).
2. The retry interceptor starts attempt 1.
3. `Jackson2JsonMessageConverter.fromMessage` reads `content_type=application/json` and creates
   `PaymentCompletedNotification` (the inferred parameter type).
4. Spring resolves `@Header` parameters from the message properties.
5. Your method runs. It returns → the container sends `basic.ack(deliveryTag)`.
6. It throws → the exception is wrapped in `ListenerExecutionFailedException` → the retry policy decides
   → retry or recover → `basic.reject(deliveryTag, requeue=false)`.
7. If JSON conversion itself fails (for example, the body is not JSON), Spring treats it as **fatal**
   (`MessageConversionException`): no retry, rejected without requeue → DLQ.

### STEP 8: Communication

```text
RabbitMQ queue ──deliver──▶ container thread ──▶ PaymentCompletedListener ──▶ NotificationService
                                                                               ├──▶ NotificationSender (SMS provider)
                                                                               └──▶ in-memory store
HTTP client ──GET /api/notifications──▶ NotificationController ──▶ NotificationService.findAll()
```

### STEP 9: Execution flow

1. Message delivered → converted → `onPaymentCompleted` logs `Received messageId=...`.
2. `handle` validates → not duplicate → masks → sends → stores → returns `true`.
3. Listener returns → ack → message removed.
4. Same message again (redelivery) → `Duplicate notification ... skipped` → ack.
5. Negative amount → `InvalidNotificationException` → not retried → DLQ.
6. Sender throws `IllegalStateException` three times → DLQ after ~3 s.

### STEP 10: Sample input and output

After the publisher call from section 6.3:

```text
INFO ... [ntListener-1] c.b.n.l.PaymentCompletedListener : Received messageId=0b6f6f0e-8c55-4d1e-9a51-3f7e1a0c2b11 eventId=0b6f6f0e-8c55-4d1e-9a51-3f7e1a0c2b11 redelivered=false
INFO ... [ntListener-1] c.b.n.service.NotificationSender  : SMS to owner of account *******8901: Payment PAY-1001 of 250.00 NOK from account *******8901 is completed.
```

```bash
curl http://localhost:8085/api/notifications
```

```json
[{"eventId":"0b6f6f0e-8c55-4d1e-9a51-3f7e1a0c2b11","paymentId":"PAY-1001","maskedAccount":"*******8901","text":"Payment PAY-1001 of 250.00 NOK from account *******8901 is completed.","sentAt":"2026-12-28T10:15:30.456Z"}]
```

```bash
curl -i http://localhost:8085/api/notifications/unknown-id
```

```text
HTTP/1.1 404
Content-Length: 0
```

### STEP 11: Testing

See section 6.6: `NotificationServiceTest` (send, duplicate, invalid, sender failure) and
`PaymentCompletedListenerTest`.

### STEP 12: Common mistakes and interview questions

- **Catching every exception in the listener and logging it** → the message is acked and lost. Let
  exceptions escape so Spring can retry and dead-letter.
- **Marking "processed" before the side effect succeeded** → a failure after the mark means the SMS is
  never sent.
- **Expecting strict order with several consumers** – RabbitMQ delivers in order, but parallel consumers
  finish in any order.
- *What does at-least-once mean, and how do you handle it?* → A message can be delivered more than once
  (never zero times, if you ack after processing). Make the consumer idempotent with a unique ID.
- *Why does the consumer declare its own queue?* → The consumer owns its queue (name, DLQ, limits). The
  publisher only knows the exchange.

---

## 6.6 Example 6.5 – Tests for both applications

### STEP 1: Problem

We must prove, without a running RabbitMQ:

- the publisher answers `202` only after an `ack`, and `503` for return, nack, timeout and broker down;
- the controller validates input;
- the queue has the right dead-letter arguments;
- validation errors are not retried, other errors are retried 3 times;
- the consumer is idempotent and lets failures escape.

### STEP 2: Approach

- Publisher: a **unit test** with a mocked `RabbitTemplate`. A Mockito `doAnswer` plays the broker: it
  completes the `CorrelationData` future with an ack/nack or sets a returned message. A `@WebMvcTest` for
  the controller.
- Consumer: plain unit tests for the topology config, the retry policy, the service and the listener,
  and one `@SpringBootTest` with `auto-startup=false` that checks the wiring.

### STEP 3: File paths

- `rabbitmq/payment-notification-publisher/src/test/java/com/bank/payment/service/PaymentNotificationPublisherTest.java`
- `rabbitmq/payment-notification-publisher/src/test/java/com/bank/payment/controller/PaymentNotificationControllerTest.java`
- `rabbitmq/notification-service/src/test/java/com/bank/notification/config/RabbitTopologyConfigTest.java`
- `rabbitmq/notification-service/src/test/java/com/bank/notification/config/RetryPolicyTest.java`
- `rabbitmq/notification-service/src/test/java/com/bank/notification/service/NotificationServiceTest.java`
- `rabbitmq/notification-service/src/test/java/com/bank/notification/listener/PaymentCompletedListenerTest.java`
- `rabbitmq/notification-service/src/test/java/com/bank/notification/NotificationServiceApplicationTest.java`

### STEP 4: Complete code

**File:** `rabbitmq/payment-notification-publisher/src/test/java/com/bank/payment/service/PaymentNotificationPublisherTest.java`

```java
package com.bank.payment.service;

import com.bank.payment.dto.PaymentNotificationRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.event.PaymentCompletedNotification;
import com.bank.payment.exception.NotificationPublishException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.math.BigDecimal;
import java.net.ConnectException;
import java.time.Duration;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

class PaymentNotificationPublisherTest {

    private static final String EXCHANGE = "bank.payments";
    private static final String ROUTING_KEY = "payment.completed";

    private RabbitTemplate rabbitTemplate;
    private PaymentNotificationPublisher publisher;
    private final PaymentNotificationRequest request =
            new PaymentNotificationRequest("PAY-1001", "12345678901", new BigDecimal("250.00"), "NOK");

    @BeforeEach
    void setUp() {
        rabbitTemplate = mock(RabbitTemplate.class);
        publisher = new PaymentNotificationPublisher(rabbitTemplate, EXCHANGE, ROUTING_KEY, Duration.ofMillis(200));
    }

    private void brokerAnswers(Consumer<CorrelationData> broker) {
        doAnswer(invocation -> {
            broker.accept(invocation.getArgument(4, CorrelationData.class));
            return null;
        }).when(rabbitTemplate).convertAndSend(eq(EXCHANGE), eq(ROUTING_KEY),
                any(PaymentCompletedNotification.class), any(MessagePostProcessor.class), any(CorrelationData.class));
    }

    @Test
    void returnsResultWhenBrokerAcks() {
        brokerAnswers(correlation -> correlation.getFuture().complete(new CorrelationData.Confirm(true, null)));

        PublishResult result = publisher.publish(request);

        assertThat(result.exchange()).isEqualTo(EXCHANGE);
        assertThat(result.routingKey()).isEqualTo(ROUTING_KEY);
        assertThat(result.eventId()).hasSize(36);
    }

    @Test
    void failsWhenMessageIsReturnedAsUnroutable() {
        brokerAnswers(correlation -> {
            Message message = new Message("{}".getBytes(), new MessageProperties());
            correlation.setReturned(new ReturnedMessage(message, 312, "NO_ROUTE", EXCHANGE, ROUTING_KEY));
            correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
        });

        assertThatThrownBy(() -> publisher.publish(request))
                .isInstanceOf(NotificationPublishException.class)
                .hasMessage("Message was not routed to any queue: 312 NO_ROUTE");
    }

    @Test
    void failsWhenBrokerNacks() {
        brokerAnswers(correlation -> correlation.getFuture()
                .complete(new CorrelationData.Confirm(false, "queue limit reached")));

        assertThatThrownBy(() -> publisher.publish(request))
                .isInstanceOf(NotificationPublishException.class)
                .hasMessage("Broker refused the message: queue limit reached");
    }

    @Test
    void failsWhenNoConfirmArrivesInTime() {
        brokerAnswers(correlation -> { });

        assertThatThrownBy(() -> publisher.publish(request))
                .isInstanceOf(NotificationPublishException.class)
                .hasMessage("No broker confirm within PT0.2S");
    }

    @Test
    void failsWhenBrokerIsDown() {
        doThrow(new AmqpConnectException(new ConnectException("Connection refused")))
                .when(rabbitTemplate).convertAndSend(eq(EXCHANGE), eq(ROUTING_KEY),
                        any(PaymentCompletedNotification.class), any(MessagePostProcessor.class),
                        any(CorrelationData.class));

        assertThatThrownBy(() -> publisher.publish(request))
                .isInstanceOf(NotificationPublishException.class)
                .hasMessage("Could not send the message to RabbitMQ")
                .hasCauseInstanceOf(AmqpConnectException.class);
    }
}
```

**File:** `rabbitmq/payment-notification-publisher/src/test/java/com/bank/payment/controller/PaymentNotificationControllerTest.java`

```java
package com.bank.payment.controller;

import com.bank.payment.dto.PaymentNotificationRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.exception.NotificationPublishException;
import com.bank.payment.service.PaymentNotificationPublisher;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(PaymentNotificationController.class)
class PaymentNotificationControllerTest {

    private static final String VALID_BODY =
            "{\"paymentId\":\"PAY-1001\",\"debtorAccount\":\"12345678901\",\"amount\":250.00,\"currency\":\"NOK\"}";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PaymentNotificationPublisher publisher;

    @Test
    void returns202WithEventId() throws Exception {
        when(publisher.publish(any(PaymentNotificationRequest.class)))
                .thenReturn(new PublishResult("evt-1", "bank.payments", "payment.completed"));

        mockMvc.perform(post("/api/payment-notifications")
                        .contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("evt-1"))
                .andExpect(jsonPath("$.routingKey").value("payment.completed"));
    }

    @Test
    void returns400ForInvalidRequestAndDoesNotPublish() throws Exception {
        mockMvc.perform(post("/api/payment-notifications")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"paymentId\":\"PAY-1002\",\"debtorAccount\":\"123\",\"amount\":-1,\"currency\":\"NOK\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.fieldErrors.debtorAccount").value("debtorAccount must be exactly 11 digits"))
                .andExpect(jsonPath("$.fieldErrors.amount").value("amount must be greater than zero"));

        verify(publisher, never()).publish(any());
    }

    @Test
    void returns503WhenBrokerDoesNotConfirm() throws Exception {
        when(publisher.publish(any(PaymentNotificationRequest.class)))
                .thenThrow(new NotificationPublishException("No broker confirm within PT5S"));

        mockMvc.perform(post("/api/payment-notifications")
                        .contentType(MediaType.APPLICATION_JSON).content(VALID_BODY))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("NOTIFICATION_PUBLISH_FAILED"));
    }
}
```

**File:** `rabbitmq/notification-service/src/test/java/com/bank/notification/config/RabbitTopologyConfigTest.java`

```java
package com.bank.notification.config;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;

import static org.assertj.core.api.Assertions.assertThat;

class RabbitTopologyConfigTest {

    private final RabbitTopologyConfig config = new RabbitTopologyConfig();

    @Test
    void mainQueueIsDurableAndDeadLettersToTheDlx() {
        Queue queue = config.paymentCompletedQueue("notification.payment-completed",
                "bank.payments.dlx", "payment.completed.dlq");

        assertThat(queue.isDurable()).isTrue();
        assertThat(queue.getArguments())
                .containsEntry("x-dead-letter-exchange", "bank.payments.dlx")
                .containsEntry("x-dead-letter-routing-key", "payment.completed.dlq");
    }

    @Test
    void bindingsConnectExchangesToQueues() {
        TopicExchange exchange = config.paymentsExchange("bank.payments");
        DirectExchange dlx = config.deadLetterExchange("bank.payments.dlx");
        Queue queue = config.paymentCompletedQueue("notification.payment-completed",
                "bank.payments.dlx", "payment.completed.dlq");
        Queue dlq = config.paymentCompletedDeadLetterQueue("notification.payment-completed.dlq");

        Binding main = config.paymentCompletedBinding(queue, exchange, "payment.*");
        Binding dead = config.paymentCompletedDeadLetterBinding(dlq, dlx, "payment.completed.dlq");

        assertThat(main.getExchange()).isEqualTo("bank.payments");
        assertThat(main.getRoutingKey()).isEqualTo("payment.*");
        assertThat(main.getDestination()).isEqualTo("notification.payment-completed");
        assertThat(dead.getExchange()).isEqualTo("bank.payments.dlx");
        assertThat(dead.getRoutingKey()).isEqualTo("payment.completed.dlq");
        assertThat(dead.getDestination()).isEqualTo("notification.payment-completed.dlq");
    }
}
```

**File:** `rabbitmq/notification-service/src/test/java/com/bank/notification/config/RetryPolicyTest.java`

```java
package com.bank.notification.config;

import com.bank.notification.exception.InvalidNotificationException;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.rabbit.support.ListenerExecutionFailedException;
import org.springframework.boot.autoconfigure.amqp.RabbitProperties;
import org.springframework.boot.autoconfigure.amqp.RabbitRetryTemplateCustomizer;
import org.springframework.retry.support.RetryTemplate;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RetryPolicyTest {

    private RetryTemplate listenerRetryTemplate() {
        RabbitProperties properties = new RabbitProperties();
        properties.getListener().getSimple().getRetry().setMaxAttempts(3);
        RetryTemplate retryTemplate = new RetryTemplate();
        new RabbitTopologyConfig().notRetryableInvalidNotifications(properties)
                .customize(RabbitRetryTemplateCustomizer.Target.LISTENER, retryTemplate);
        return retryTemplate;
    }

    private int attemptsFor(RuntimeException cause) {
        AtomicInteger attempts = new AtomicInteger();
        assertThatThrownBy(() -> listenerRetryTemplate().execute(context -> {
            attempts.incrementAndGet();
            throw new ListenerExecutionFailedException("Listener failed", cause);
        })).isInstanceOf(ListenerExecutionFailedException.class);
        return attempts.get();
    }

    @Test
    void invalidNotificationIsNotRetried() {
        assertThat(attemptsFor(new InvalidNotificationException("amount must be positive"))).isEqualTo(1);
    }

    @Test
    void temporaryFailureIsRetriedThreeTimes() {
        assertThat(attemptsFor(new IllegalStateException("SMS provider unavailable"))).isEqualTo(3);
    }
}
```

**File:** `rabbitmq/notification-service/src/test/java/com/bank/notification/service/NotificationServiceTest.java`

```java
package com.bank.notification.service;

import com.bank.notification.event.PaymentCompletedNotification;
import com.bank.notification.exception.InvalidNotificationException;
import com.bank.notification.model.SentNotification;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class NotificationServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-28T10:15:30Z");

    private NotificationSender sender;
    private NotificationService service;

    @BeforeEach
    void setUp() {
        sender = mock(NotificationSender.class);
        service = new NotificationService(sender, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static PaymentCompletedNotification notification(String eventId, String amount) {
        return new PaymentCompletedNotification(eventId, "PAY-1001", "12345678901",
                new BigDecimal(amount), "NOK", NOW);
    }

    @Test
    void sendsMaskedTextAndStoresIt() {
        boolean sent = service.handle(notification("evt-1", "250.00"));

        String expectedText = "Payment PAY-1001 of 250.00 NOK from account *******8901 is completed.";
        assertThat(sent).isTrue();
        verify(sender).send("*******8901", expectedText);
        assertThat(service.findByEventId("evt-1")).contains(
                new SentNotification("evt-1", "PAY-1001", "*******8901", expectedText, NOW));
    }

    @Test
    void duplicateEventIsSkipped() {
        service.handle(notification("evt-2", "10.00"));

        boolean sentAgain = service.handle(notification("evt-2", "10.00"));

        assertThat(sentAgain).isFalse();
        verify(sender, times(1)).send(anyString(), anyString());
    }

    @Test
    void invalidAmountIsRejectedWithoutSending() {
        assertThatThrownBy(() -> service.handle(notification("evt-3", "-5.00")))
                .isInstanceOf(InvalidNotificationException.class)
                .hasMessage("amount must be positive for eventId=evt-3");
        verify(sender, never()).send(anyString(), anyString());
    }

    @Test
    void senderFailureEscapesAndAllowsRetry() {
        doThrow(new IllegalStateException("SMS provider unavailable"))
                .doNothing()
                .when(sender).send(anyString(), anyString());

        assertThatThrownBy(() -> service.handle(notification("evt-4", "99.90")))
                .isInstanceOf(IllegalStateException.class);
        assertThat(service.findByEventId("evt-4")).isEmpty();

        assertThat(service.handle(notification("evt-4", "99.90"))).isTrue();
        verify(sender, times(2)).send(anyString(), anyString());
    }
}
```

**File:** `rabbitmq/notification-service/src/test/java/com/bank/notification/listener/PaymentCompletedListenerTest.java`

```java
package com.bank.notification.listener;

import com.bank.notification.event.PaymentCompletedNotification;
import com.bank.notification.service.NotificationService;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentCompletedListenerTest {

    private final NotificationService service = mock(NotificationService.class);
    private final PaymentCompletedListener listener = new PaymentCompletedListener(service);
    private final PaymentCompletedNotification notification = new PaymentCompletedNotification(
            "evt-1", "PAY-1001", "12345678901", new BigDecimal("250.00"), "NOK", Instant.now());

    @Test
    void passesTheMessageToTheService() {
        listener.onPaymentCompleted(notification, "evt-1", false);

        verify(service).handle(notification);
    }

    @Test
    void letsFailuresEscapeSoSpringCanRetry() {
        when(service.handle(notification)).thenThrow(new IllegalStateException("SMS provider unavailable"));

        assertThatThrownBy(() -> listener.onPaymentCompleted(notification, "evt-1", true))
                .isInstanceOf(IllegalStateException.class);
    }
}
```

**File:** `rabbitmq/notification-service/src/test/java/com/bank/notification/NotificationServiceApplicationTest.java`

```java
package com.bank.notification;

import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.listener.MessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "spring.rabbitmq.listener.simple.auto-startup=false")
class NotificationServiceApplicationTest {

    @Autowired
    private RabbitListenerEndpointRegistry registry;

    @Autowired
    @Qualifier("paymentCompletedQueue")
    private Queue paymentCompletedQueue;

    @Test
    void listenerIsRegisteredButNotStarted() {
        MessageListenerContainer container = registry.getListenerContainer("paymentCompletedListener");

        assertThat(container).isNotNull();
        assertThat(container.isRunning()).isFalse();
        assertThat(paymentCompletedQueue.getName()).isEqualTo("notification.payment-completed");
    }
}
```

### STEP 5: Line-by-line explanation

#### `PaymentNotificationPublisherTest`

- `mock(RabbitTemplate.class)` – A fake template. No broker, no network.
- `new PaymentNotificationPublisher(rabbitTemplate, EXCHANGE, ROUTING_KEY, Duration.ofMillis(200))` –
  We create the class ourselves (no Spring) with a short timeout so the timeout test is fast.
- `brokerAnswers(Consumer<CorrelationData> broker)` – A helper. `doAnswer(...)` replaces the real
  `convertAndSend` with our code: `invocation.getArgument(4, CorrelationData.class)` is the fifth
  argument (index 4), the `CorrelationData`. The lambda then "plays the broker".
- `correlation.getFuture().complete(new CorrelationData.Confirm(true, null))` – Simulates `basic.ack`.
- `correlation.setReturned(new ReturnedMessage(message, 312, "NO_ROUTE", EXCHANGE, ROUTING_KEY))` –
  Simulates `basic.return`. `312` is the AMQP reply code for "no route".
- `new CorrelationData.Confirm(false, "queue limit reached")` – Simulates `basic.nack`.
- `brokerAnswers(correlation -> { })` – The broker never answers → the 200 ms wait times out.
  `Duration.toString()` of 200 ms is `PT0.2S` (ISO-8601 duration format).
- `doThrow(new AmqpConnectException(new ConnectException("Connection refused")))` – What Spring AMQP
  throws when RabbitMQ is down.
- `hasCauseInstanceOf(AmqpConnectException.class)` – Our exception keeps the original cause.

#### `PaymentNotificationControllerTest`

- `@WebMvcTest(PaymentNotificationController.class)` – Starts only the MVC layer for this controller
  (plus `@RestControllerAdvice` classes). RabbitMQ auto-configuration is not loaded.
- `@MockitoBean private PaymentNotificationPublisher publisher` – Puts a Mockito mock into the Spring
  context in place of the real bean.
- `status().isAccepted()` – `202`.
- `verify(publisher, never()).publish(any())` – Invalid input never reaches the broker.

#### `RabbitTopologyConfigTest`

- `new RabbitTopologyConfig()` – Bean methods are normal methods; we call them directly.
- `queue.getArguments()` – The map that becomes the AMQP queue arguments. We check both dead-letter
  arguments.
- `Binding.getExchange()/getRoutingKey()/getDestination()` – The parts of each binding.

#### `RetryPolicyTest`

- `new RabbitProperties()` + `setMaxAttempts(3)` – The same object Spring Boot fills from YAML.
- `new RetryTemplate()` – Default: no back-off (fast test). We apply **our customizer** for the
  `LISTENER` target.
- `throw new ListenerExecutionFailedException("Listener failed", cause)` – Exactly how the container
  wraps the listener's exception. This proves `traverseCauses = true` works.
- Expected attempts: 1 for `InvalidNotificationException`, 3 for `IllegalStateException`.

#### `NotificationServiceTest`

- `Clock.fixed(NOW, ZoneOffset.UTC)` – The service's "now" is always `NOW`, so we can compare
  `sentAt` exactly. That is why the package-private constructor exists.
- `sendsMaskedTextAndStoresIt` – Checks the exact text, the masking and the stored record.
- `duplicateEventIsSkipped` – `times(1)` proves the second delivery did not send again.
- `invalidAmountIsRejectedWithoutSending` – The exception type and message; `never()` sent.
- `senderFailureEscapesAndAllowsRetry` – `doThrow(...).doNothing()` = first call fails, second works.
  After the failure nothing is stored, so the retry sends (2 calls in total). This is the behavior Spring
  Retry relies on.

#### `PaymentCompletedListenerTest`

- The listener only delegates and must **not** swallow exceptions.

#### `NotificationServiceApplicationTest`

- `@SpringBootTest(properties = "spring.rabbitmq.listener.simple.auto-startup=false")` – Starts the full
  context but does **not** start listener containers, so no broker connection is opened and no
  declarations are sent.
- `registry.getListenerContainer("paymentCompletedListener")` – Finds the container by the `id` in
  `@RabbitListener`. Not `null` = the annotation was processed.
- `container.isRunning()` is `false` – because of `auto-startup=false`.
- `@Qualifier("paymentCompletedQueue")` – Injects the main queue bean (there are two `Queue` beans).

### STEP 6: Annotations used

| Annotation | Full entry |
|------------|------------|
| `@Test` | [Chapter 10](10-annotation-reference.md#test) |
| `@BeforeEach` | Runs before each test method (JUnit 5) |
| `@WebMvcTest` | [Chapter 3](03-testing.md) |
| `@MockitoBean` | [Chapter 10](10-annotation-reference.md#mockitobean-the-modern-replacement-for-mockbean) |
| `@SpringBootTest` | [Chapter 10](10-annotation-reference.md#springboottest) |
| `@Autowired`, `@Qualifier` | [Chapter 10](10-annotation-reference.md#autowired) |

### STEP 7: Spring Boot internals

- Plain unit tests do not start Spring at all – they run in milliseconds.
- `@WebMvcTest` uses a filter that includes only web components; `RabbitPublisherConfig` and the
  `@Service` are excluded, which is why the publisher must be provided as a `@MockitoBean`.
- In `@SpringBootTest`, `RabbitListenerEndpointRegistry` creates the container but, with
  `autoStartup=false`, does not call `start()` during `SmartLifecycle` startup.

### STEP 8: Communication

Tests → class under test → mocks. No TCP connections.

### STEP 9: Execution flow

```text
mvn test → Surefire → JUnit 5 → each test class → assertions → report in target/surefire-reports
```

### STEP 10: Sample input and output

```bash
cd code/rabbitmq/payment-notification-publisher
mvn test
```

```text
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.controller.PaymentNotificationControllerTest
[INFO] Tests run: 5, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.service.PaymentNotificationPublisherTest
[INFO] Tests run: 8, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

```bash
cd ../notification-service
mvn test
```

```text
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.notification.NotificationServiceApplicationTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.notification.config.RabbitTopologyConfigTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.notification.config.RetryPolicyTest
[INFO] Tests run: 2, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.notification.listener.PaymentCompletedListenerTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.notification.service.NotificationServiceTest
[INFO] Tests run: 11, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

(The order of the test classes can differ.)

### STEP 11: Testing

Run `mvn test` in each project. To test against a **real** broker in CI, add Testcontainers'
`org.testcontainers:rabbitmq` module and start `RabbitMQContainer("rabbitmq:4-management")` with
`@ServiceConnection` – the same pattern as Chapter 3.

### STEP 12: Common mistakes and interview questions

- **Testing the retry with a real `Thread.sleep` back-off** → slow tests. Test the policy with a plain
  `RetryTemplate`.
- **`@SpringBootTest` without `auto-startup=false`** and no broker → the test still passes, but logs fill
  with connection-refused retries and declarations fail.
- *How do you unit-test publisher confirms?* → Mock `RabbitTemplate` and complete the
  `CorrelationData` future yourself.

---

## 6.7 Run everything end to end

1. Start RabbitMQ:

   ```bash
   cd code/rabbitmq
   docker compose up -d
   ```

2. Start notification-service **first** (it declares the queue and bindings):

   ```bash
   cd notification-service
   mvn spring-boot:run
   ```

   Look for:

   ```text
   INFO ... o.s.a.r.c.CachingConnectionFactory : Created new connection: rabbitConnectionFactory#...:0/SimpleConnection@...
   INFO ... c.b.n.NotificationServiceApplication : Started NotificationServiceApplication in 2.9 seconds
   ```

3. In a second terminal, start the publisher:

   ```bash
   cd code/rabbitmq/payment-notification-publisher
   mvn spring-boot:run
   ```

4. Publish a notification:

   ```bash
   curl -i -X POST http://localhost:8084/api/payment-notifications \
     -H "Content-Type: application/json" \
     -d '{"paymentId":"PAY-1001","debtorAccount":"12345678901","amount":250.00,"currency":"NOK"}'
   ```

   → `202` (section 6.3 STEP 10). notification-service logs the SMS line (section 6.5 STEP 10).

5. Check the result:

   ```bash
   curl http://localhost:8085/api/notifications
   ```

6. **Send a broken message straight to the exchange** with the management HTTP API (amount is negative):

   ```bash
   curl -u bank:bank-local-only -H "Content-Type: application/json" \
     -X POST http://localhost:15672/api/exchanges/%2F/bank.payments/publish \
     -d '{"properties":{"content_type":"application/json","message_id":"evt-bad-1"},"routing_key":"payment.completed","payload":"{\"eventId\":\"evt-bad-1\",\"paymentId\":\"PAY-BAD\",\"debtorAccount\":\"12345678901\",\"amount\":-5,\"currency\":\"NOK\",\"occurredAt\":\"2026-12-28T10:00:00Z\"}","payload_encoding":"string"}'
   ```

   Response:

   ```json
   {"routed":true}
   ```

   notification-service log (one attempt only, then the message is rejected):

   ```text
   INFO ... c.b.n.l.PaymentCompletedListener : Received messageId=evt-bad-1 eventId=evt-bad-1 redelivered=false
   WARN ... o.s.a.r.r.RejectAndDontRequeueRecoverer : Retries exhausted for message (Body:'...' MessageProperties [...])
   ```

   (`%2F` is the URL-encoded name of the default vhost `/`.)

7. Check the DLQ:

   ```bash
   docker exec bank-rabbitmq rabbitmqctl list_queues name messages
   ```

   ```text
   name	messages
   notification.payment-completed.dlq	1
   notification.payment-completed	0
   ```

   In the web UI: **Queues and Streams → notification.payment-completed.dlq → Get messages**. The message
   has an `x-death` header with `reason: rejected` and `queue: notification.payment-completed`.

8. Duplicate test – publish the **same** valid body twice with the management API (same `eventId`):
   the second delivery logs `Duplicate notification eventId=... skipped`.

9. Broker outage – `docker compose stop`, call step 4 again → `503`; notification-service logs connection
   retries. `docker compose start` → both apps reconnect by themselves, and `RabbitAdmin` declares the
   topology again.

10. Clean up: `docker compose down` (add `-v` to delete the stored messages too).

> **PowerShell users:** use `curl.exe`, and write each command on one line. For the JSON bodies, it is
> easier to save the body in a file and pass `-d "@body.json"`.

---

## Chapter summary

- Producers publish to **exchanges**; **bindings** route messages to **queues**; consumers ack messages
  to delete them.
- Reliable publishing = **publisher confirms** + **mandatory/returns** + waiting (with a timeout) for the
  confirm before answering the client.
- Reliable consuming = auto ack after success + `default-requeue-rejected: false` + a **dead letter
  exchange/queue** + a short Spring Retry with non-retryable business errors.
- Consumers must be **idempotent**, because delivery is at-least-once.
- Tests mock `RabbitTemplate` and `CorrelationData` to cover every publish outcome, and check the queue
  arguments and retry policy without a broker.

[← Chapter 5](05-kafka.md) | [Back to README](../README.md) | [Next: Chapter 7 – gRPC →](07-grpc.md)
