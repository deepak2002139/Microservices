# Chapter 5 – Apache Kafka and Amazon MSK: Event-Driven Payments

[← Chapter 4](04-rest-communication-payment-service.md) | [Back to README](../README.md) | [Next: Chapter 6 – RabbitMQ →](06-rabbitmq.md)

In Chapter 4, payment-service called account-service and **waited** for the answer. That is
*synchronous* communication. In this chapter, a service **publishes an event** ("payment completed")
to Apache Kafka and continues immediately. Another service reads the event later, at its own speed.
That is *asynchronous*, *event-driven* communication.

You build two applications:

| Application | Port | Package | Role |
|-------------|------|---------|------|
| payment-event-producer | 8082 | `com.bank.payment` | Receives a REST call and publishes `PaymentCompletedEvent` / `PaymentReversedEvent` to the topic `payments.events` |
| ledger-consumer | 8083 | `com.bank.ledger` | Reads the events, writes double-entry ledger lines (one DEBIT, one CREDIT) to its database, and sends events it cannot process to the Dead Letter Topic `payments.events.DLT` |

| Topic | What you learn |
|-------|---------------|
| Kafka basics | Broker, topic, partition, offset, key, consumer group, rebalance, replication |
| `ProducerFactory`, `KafkaTemplate` | How a Spring application creates Kafka producers and sends records |
| Serializer / Deserializer | How Java objects become bytes and back (`JsonSerializer`, `JsonDeserializer`, `ErrorHandlingDeserializer`) |
| `ConsumerFactory`, `KafkaListenerContainerFactory` | How Spring creates consumers and the threads that poll them |
| `@EnableKafka`, `@KafkaListener`, `@KafkaHandler` | Turning a method into a message handler |
| Acknowledgment | Committing offsets yourself, only after the database write succeeded |
| Retry and DLT | `DefaultErrorHandler`, `FixedBackOff`, `DeadLetterPublishingRecoverer` |
| Idempotent consumer | Processing the same event twice without booking the money twice |
| Amazon MSK | The same code against AWS-managed Kafka with IAM authentication |

---

## 5.1 Theory: how Kafka works

### Why events instead of REST calls?

Imagine that after every payment, five systems need to know about it: the ledger, notifications,
fraud detection, reporting and the data warehouse. With REST, payment-service would call all five, wait
for all five, and fail when one of them is down. With Kafka, payment-service writes **one** event. Each
system reads it independently. If the ledger is down for ten minutes, the events wait in Kafka and the
ledger catches up when it starts again. Nothing is lost and payment-service does not even notice.

| | REST (Chapter 4) | Kafka (this chapter) |
|---|---|---|
| Caller waits for the answer | Yes | No |
| Receiver must be running | Yes | No – events are stored |
| Number of receivers | One per call | Any number, each reads independently |
| Typical use | "Debit this account now and tell me if it worked" | "This payment happened – whoever cares, react to it" |
| Consistency | Immediate | Eventual (the ledger is updated a few milliseconds later) |

### The vocabulary

| Term | Simple meaning | In our example |
|------|---------------|----------------|
| **Broker** | One Kafka server. It stores records on disk and serves them to clients. A production cluster has 3 or more brokers. | One local broker on `localhost:9092` |
| **Topic** | A named stream of records, like a table that you can only append to. | `payments.events` |
| **Partition** | A topic is split into partitions. Each partition is an ordered, append-only log stored on one broker (plus replicas). Partitions let several consumers read in parallel. | 3 partitions: 0, 1, 2 |
| **Record** (message) | One entry in a partition: **key**, **value**, **headers** and a timestamp. Key and value are just bytes to Kafka. | key `12345678901`, value = JSON of the event, header `__TypeId__=paymentCompleted` |
| **Key** | Decides the partition: same key → same partition → **same order**. | The debtor account number, so all events of one account stay in order |
| **Offset** | The position of a record inside its partition: 0, 1, 2, ... It never changes. | "partition 1, offset 42" identifies one record |
| **Producer** | A client that writes records. | payment-event-producer |
| **Consumer** | A client that reads records by polling. | ledger-consumer |
| **Consumer group** | Consumers that share the work. Each partition is read by **exactly one** consumer of the group. Different groups each get **all** records. | group `ledger-service` |
| **Committed offset** | The group's bookmark per partition: "everything before this offset is done". After a restart, the group continues from here. | committed after the ledger rows are saved |
| **Rebalance** | Re-assigning partitions when a consumer joins, leaves or crashes. | Start a second ledger-consumer and the 3 partitions are split between the two |
| **Replication factor** | How many brokers keep a copy of each partition. | 1 locally, 3 on MSK |
| **ISR** (in-sync replicas) | Replicas that are fully up to date with the leader. | With `acks=all`, the leader waits for all ISRs |
| **DLT** (Dead Letter Topic) | A separate topic for records that could not be processed. | `payments.events.DLT` |

### Partitions, keys and consumer groups in one picture

```text
                       topic payments.events
 producer           +---------------------------------------+
 key=12345678901 -->| partition 0 | 0 | 1 | 2 | 3 | ...     |---> ledger consumer thread #1 ┐
 key=10987654321 -->| partition 1 | 0 | 1 | 2 | ...         |---> ledger consumer thread #2 ├ group "ledger-service"
 key=55555555555 -->| partition 2 | 0 | 1 | ...             |---> ledger consumer thread #3 ┘
                    +---------------------------------------+
                                    |
                                    +-------> fraud-service (another group) reads ALL partitions too
```

- The producer computes `partition = hash(key) % 3`. The same account always lands in the same
  partition, so its events are read in the order they were written.
- With 3 partitions, **at most 3** consumers of one group do useful work. A fourth consumer would be
  idle. That is why the number of partitions is the upper limit of parallelism.
- There is **no ordering across partitions**. Never rely on "event A of account X happens before
  event B of account Y".

### Delivery guarantees

| Guarantee | What it means | How you get it |
|-----------|--------------|----------------|
| At most once | A record may be lost, never duplicated | Commit **before** processing. Bad for payments. |
| **At least once** | A record is never lost, but may be processed twice | Commit **after** processing. **We use this.** |
| Exactly once | Processed once, even after failures | Kafka transactions for Kafka-to-Kafka flows. For Kafka-to-database flows you still need an idempotent consumer. |

At least once means **duplicates will happen** (for example, the consumer saves to the database and
crashes before committing). Our ledger therefore stores each `eventId` in a `processed_events` table
and skips an event it has already seen. That is called an **idempotent consumer**.

### The complete data flow

This is the path of one event. Each step is implemented in this chapter.

```text
 1. App          PaymentEventController receives POST /api/payment-events/completed
 2. Producer     PaymentEventPublisher builds PaymentCompletedEvent and calls KafkaTemplate.send(topic, key, event)
 3. Serialization  StringSerializer turns the key into bytes; JsonSerializer turns the event into JSON bytes
                 and adds header __TypeId__=paymentCompleted
 4. Broker       The KafkaProducer batches the record (linger.ms=5) and sends it to the partition leader
 5. Partition    The leader appends it to partition hash(key)%3 at the next offset, waits for replicas
                 (acks=all), and answers with (partition, offset). send(...).get() returns.
 6. Group        The broker's group coordinator has assigned each partition to one consumer of group
                 "ledger-service"
 7. Consumer     A listener container thread calls poll() and receives a batch of up to 50 records
 8. Deserialization ErrorHandlingDeserializer → JsonDeserializer reads __TypeId__, maps "paymentCompleted"
                 to com.bank.ledger.event.PaymentCompletedEvent, and builds the object
 9. Logic        The container calls PaymentEventListener.onPaymentCompleted(...), which calls LedgerService
10. DB           LedgerService saves 2 ledger rows + 1 processed-event row in ONE transaction;
                 then the listener calls acknowledgment.acknowledge() → the offset is committed
    Failure      An exception → DefaultErrorHandler retries 3 times, 1 s apart → still failing →
                 DeadLetterPublishingRecoverer writes the record to payments.events.DLT → offset committed
```

### The Spring for Apache Kafka building blocks

| Class / interface | Package | Job |
|-------------------|---------|-----|
| `ProducerFactory<K, V>` / `DefaultKafkaProducerFactory` | `org.springframework.kafka.core` | Holds producer configuration and creates the (thread-safe, shared) `KafkaProducer` |
| `KafkaTemplate<K, V>` | `org.springframework.kafka.core` | The object you call: `send(topic, key, value)` returns a `CompletableFuture<SendResult<K, V>>` |
| `SendResult<K, V>` | `org.springframework.kafka.support` | The sent `ProducerRecord` plus Kafka's `RecordMetadata` (topic, partition, offset) |
| `ConsumerFactory<K, V>` / `DefaultKafkaConsumerFactory` | `org.springframework.kafka.core` | Holds consumer configuration and creates `KafkaConsumer` objects (one per thread; consumers are **not** thread-safe) |
| `KafkaListenerContainerFactory` / `ConcurrentKafkaListenerContainerFactory` | `org.springframework.kafka.config` | Creates a **listener container** for each `@KafkaListener` |
| `ConcurrentMessageListenerContainer` | `org.springframework.kafka.listener` | Runs N `KafkaMessageListenerContainer`s, each with its own thread and consumer, polling in a loop |
| `Acknowledgment` | `org.springframework.kafka.support` | Passed to your method when the ack mode is manual; `acknowledge()` commits the offset |
| `DefaultErrorHandler` | `org.springframework.kafka.listener` | Decides what happens when your listener throws: retry with back-off, then recover |
| `DeadLetterPublishingRecoverer` | `org.springframework.kafka.listener` | The "recoverer" that writes the failed record to a dead-letter topic (this project names it explicitly: `payments.events.DLT`) |
| `Serializer<T>` / `Deserializer<T>` | `org.apache.kafka.common.serialization` | Convert objects to bytes and back |
| `JsonSerializer` / `JsonDeserializer` | `org.springframework.kafka.support.serializer` | Jackson-based JSON (de)serialization with type headers |
| `ErrorHandlingDeserializer` | `org.springframework.kafka.support.serializer` | Wraps a deserializer. If the bytes are bad, it does **not** crash the consumer; it hands the error to the error handler |
| `NewTopic` / `TopicBuilder` | `org.apache.kafka.clients.admin` / `org.springframework.kafka.config` | Declares topics. Spring Boot's `KafkaAdmin` creates missing ones at startup |
| `KafkaProperties` | `org.springframework.boot.autoconfigure.kafka` | The Java view of `spring.kafka.*` in `application.yml` |

### Final project layout

```text
code/kafka/
├── docker-compose.yml
├── payment-event-producer/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/bank/payment/
│       │   ├── PaymentEventProducerApplication.java
│       │   ├── config/KafkaProducerConfig.java
│       │   ├── dto/PaymentCompletedRequest.java
│       │   ├── dto/PaymentReversedRequest.java
│       │   ├── dto/PublishResult.java
│       │   ├── event/PaymentCompletedEvent.java
│       │   ├── event/PaymentReversedEvent.java
│       │   ├── exception/ApiError.java
│       │   ├── exception/EventPublishException.java
│       │   ├── exception/GlobalExceptionHandler.java
│       │   ├── service/PaymentEventPublisher.java
│       │   └── web/PaymentEventController.java
│       ├── main/resources/application.yml
│       ├── main/resources/application-msk.yml
│       └── test/java/com/bank/payment/
│           ├── PaymentEventProducerIntegrationTest.java
│           └── web/PaymentEventControllerTest.java
└── ledger-consumer/
    ├── pom.xml
    └── src/
        ├── main/java/com/bank/ledger/
        │   ├── LedgerConsumerApplication.java
        │   ├── config/KafkaConsumerConfig.java
        │   ├── domain/EntryType.java
        │   ├── domain/LedgerEntry.java
        │   ├── domain/ProcessedEvent.java
        │   ├── dto/LedgerEntryResponse.java
        │   ├── event/PaymentCompletedEvent.java
        │   ├── event/PaymentReversedEvent.java
        │   ├── exception/InvalidEventException.java
        │   ├── listener/PaymentEventListener.java
        │   ├── repository/LedgerEntryRepository.java
        │   ├── repository/ProcessedEventRepository.java
        │   ├── service/LedgerService.java
        │   └── web/LedgerController.java
        ├── main/resources/application.yml
        ├── main/resources/application-msk.yml
        └── test/java/com/bank/ledger/
            ├── LedgerKafkaIntegrationTest.java
            ├── event/AccountFrozenEvent.java
            └── service/LedgerServiceTest.java
```

---

## 5.2 Example 5.1 – Run Kafka locally with Docker Compose

### STEP 1: The problem

Both applications need a Kafka broker. Installing Kafka by hand (Java, configuration, start scripts) is
slow and different on every computer.

### STEP 2: The approach

Run the official `apache/kafka` image in **KRaft mode** (Kafka's built-in controller; ZooKeeper is no
longer needed). One container acts as both broker and controller.

### STEP 3: File path

```text
kafka/docker-compose.yml
```

### STEP 4: Complete code

**File:** `kafka/docker-compose.yml`

```yaml
services:
  kafka:
    image: apache/kafka:3.9.0
    container_name: bank-kafka
    ports:
      - "127.0.0.1:9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
```

### STEP 5: Line-by-line explanation

- `image: apache/kafka:3.9.0` – The official image from the Apache Kafka project. A fixed version
  means everyone gets the same broker.
- `container_name: bank-kafka` – A fixed name, so the commands later in this chapter can use
  `docker exec bank-kafka ...`.
- `ports: "127.0.0.1:9092:9092"` – Publish container port 9092 **only on your own computer**
  (127.0.0.1). Without the `127.0.0.1:` prefix, anyone on your network could reach this unsecured
  broker.
- `KAFKA_NODE_ID: 1` – Every Kafka node needs a unique number.
- `KAFKA_PROCESS_ROLES: broker,controller` – This one node stores data (broker) **and** manages the
  cluster metadata (controller). In production these roles are usually on separate nodes.
- `KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093` – The ports the process listens on inside
  the container: 9092 for clients, 9093 for controller traffic.
- `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092` – The address the broker **tells clients
  to use**. A client first connects to the bootstrap address, receives this advertised address in the
  metadata, and then reconnects to it. If it were the container's internal hostname, your Spring
  application on the host could not connect.
- `KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER` – Which listener is used for controller traffic.
- `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` – Both listeners use plain TCP without encryption. Fine on a
  laptop; never in production.
- `KAFKA_CONTROLLER_QUORUM_VOTERS: 1@localhost:9093` – The list of controller nodes (`id@host:port`).
- `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1` (and the two transaction settings) – Kafka's internal
  topics default to 3 replicas. With only one broker, they must be 1 or the broker cannot create them
  and consumer groups never work.
- `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0` – Do not wait 3 seconds before the first group
  assignment. Faster local start.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"` – A typo in a topic name must fail loudly instead of
  silently creating a new topic. Our applications create their topics with `NewTopic` beans.

### STEP 6: Annotations used

None (this is a YAML file for Docker).

### STEP 7: Internals

On start, the node formats its storage, elects itself as the controller, and opens port 9092. When a
Spring application connects, it asks for **metadata** (brokers, topics, partition leaders) and then
talks to the partition leaders directly.

### STEP 8: Communication

```text
payment-event-producer ──TCP 9092──▶ bank-kafka ◀──TCP 9092── ledger-consumer
```

### STEP 9: Execution flow

`docker compose up -d` → container starts → broker ready on `localhost:9092` → the applications start
and create the topics.

### STEP 10: Sample input/output

```bash
cd code/kafka
docker compose up -d
docker compose ps
```

Expected output (shortened):

```text
NAME         IMAGE                COMMAND                  SERVICE   STATUS         PORTS
bank-kafka   apache/kafka:3.9.0   "/__cacert_entrypoin…"   kafka     Up 5 seconds   127.0.0.1:9092->9092/tcp
```

### STEP 11: Testing

List topics (empty until the applications start):

```bash
docker exec bank-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

With Podman, replace `docker` with `podman` (and `docker compose` with `podman compose`).

### STEP 12: Common mistakes and interview questions

- Wrong `KAFKA_ADVERTISED_LISTENERS` → the client connects once, then fails with
  `Connection to node 1 (/172.18.0.2:9092) could not be established`.
- Leaving internal topic replication at 3 on a single broker → consumers hang in "joining group".
- *Why KRaft instead of ZooKeeper?* → Kafka 4.0 removed ZooKeeper. KRaft stores metadata in Kafka
  itself: one system to run and faster failover.

---

## 5.3 Example 5.2 – Producer project setup: `ProducerFactory`, `KafkaTemplate`, topics

### STEP 1: The problem

payment-event-producer must connect to Kafka, turn Java events into bytes, send them safely (no loss,
no duplicates caused by producer retries), and make sure the topic exists.

### STEP 2: The approach

- Add `spring-kafka`.
- Define our own `ProducerFactory` bean with explicit, safe settings, a `KafkaTemplate` that uses it,
  and a `NewTopic` bean.
- Keep the broker address in `application.yml` (`spring.kafka.bootstrap-servers`) and connection
  security in `spring.kafka.properties.*`, so the MSK profile (section 5.10) can change both without
  code changes.

> Spring Boot can auto-configure a `ProducerFactory` and `KafkaTemplate` from `spring.kafka.producer.*`
> properties. We write them ourselves so that you can see every setting. Boot's auto-configured beans
> are annotated `@ConditionalOnMissingBean`, so **our beans replace them**. One consequence:
> `spring.kafka.producer.*` properties are ignored by our factory; only the values set in code (plus
> `spring.kafka.bootstrap-servers` and `spring.kafka.properties.*`) are used.

### STEP 3: File paths

```text
kafka/payment-event-producer/pom.xml
kafka/payment-event-producer/src/main/java/com/bank/payment/PaymentEventProducerApplication.java
kafka/payment-event-producer/src/main/resources/application.yml
kafka/payment-event-producer/src/main/java/com/bank/payment/config/KafkaProducerConfig.java
```

### STEP 4: Complete code

**File:** `kafka/payment-event-producer/pom.xml`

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
    <artifactId>payment-event-producer</artifactId>
    <version>1.0.0</version>
    <name>payment-event-producer</name>
    <description>Publishes payment events to Apache Kafka</description>

    <properties>
        <java.version>21</java.version>
        <aws-msk-iam-auth.version>2.2.0</aws-msk-iam-auth.version>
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
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>software.amazon.msk</groupId>
            <artifactId>aws-msk-iam-auth</artifactId>
            <version>${aws-msk-iam-auth.version}</version>
            <scope>runtime</scope>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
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

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/PaymentEventProducerApplication.java`

```java
package com.bank.payment;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class PaymentEventProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(PaymentEventProducerApplication.class, args);
    }
}
```

**File:** `kafka/payment-event-producer/src/main/resources/application.yml`

```yaml
server:
  port: 8082

spring:
  application:
    name: payment-event-producer
  kafka:
    bootstrap-servers: localhost:9092

app:
  kafka:
    topic: payments.events
    partitions: 3
    replicas: 1
    send-timeout: 10s

management:
  endpoints:
    web:
      exposure:
        include: health,info

logging:
  level:
    com.bank: DEBUG
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/config/KafkaProducerConfig.java`

```java
package com.bank.payment.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaProducerConfig {

    static final String TYPE_MAPPINGS =
            "paymentCompleted:com.bank.payment.event.PaymentCompletedEvent,"
                    + "paymentReversed:com.bank.payment.event.PaymentReversedEvent";

    @Bean
    public ProducerFactory<String, Object> producerFactory(KafkaProperties kafkaProperties) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.getProperties());
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        config.put(JsonSerializer.TYPE_MAPPINGS, TYPE_MAPPINGS);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public NewTopic paymentEventsTopic(@Value("${app.kafka.topic}") String topic,
                                       @Value("${app.kafka.partitions}") int partitions,
                                       @Value("${app.kafka.replicas}") int replicas) {
        return TopicBuilder.name(topic)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }
}
```

### STEP 5: Line-by-line explanation

#### `pom.xml`

- `spring-kafka` – Spring for Apache Kafka: `KafkaTemplate`, `@KafkaListener`, containers, error
  handlers, JSON serializers. It pulls in `kafka-clients` (the official Apache Kafka Java client). No
  `<version>`: the Spring Boot parent manages it, so it always matches Boot.
- `aws-msk-iam-auth` with `<scope>runtime</scope>` – Amazon's library that lets the Kafka client log
  in to MSK with IAM credentials (section 5.10). `runtime` means our code never imports it; Kafka loads
  it by class name from the configuration. Locally it is on the classpath but unused.
- `spring-kafka-test` (test scope) – Gives `@EmbeddedKafka`: a real Kafka broker that runs inside the
  test JVM, so tests do not need Docker.
- `spring-boot-starter-web`, `validation`, `actuator`, `test` – The same starters as in Chapter 2.

#### `application.yml`

- `server.port: 8082` – Ports 8080/8081 are used by the services from Chapter 4.
- `spring.kafka.bootstrap-servers: localhost:9092` – The first broker(s) to contact. It is a list:
  `host1:9092,host2:9092`. The client only needs one working address to discover the whole cluster.
  Spring Boot binds it to `KafkaProperties.getBootstrapServers()`.
- `app.kafka.topic` – Our own setting (not a Spring property) with the topic name, so code never hard-codes it.
- `app.kafka.partitions: 3` / `replicas: 1` – Used by the `NewTopic` bean. Three partitions allow three
  parallel consumers. One replica because we have one broker.
- `app.kafka.send-timeout: 10s` – How long the publisher waits for the broker's confirmation (see
  Example 5.3). Spring converts `10s` to a `java.time.Duration`.

#### `KafkaProducerConfig`

- `@Configuration` – This class declares beans.
- `static final String TYPE_MAPPINGS = "paymentCompleted:...PaymentCompletedEvent,..."` – A list of
  `token:class` pairs. Without it, `JsonSerializer` writes the **full Java class name** into the
  `__TypeId__` header. The consumer would then need a class with exactly the same package name
  (`com.bank.payment.event...`), which couples the two services. With mappings, the header holds a
  short, stable token (`paymentCompleted`), and each side maps the token to **its own** class.
- `public ProducerFactory<String, Object> producerFactory(KafkaProperties kafkaProperties)` – A bean
  method. Generic types: keys are `String`, values are any `Object` (both event types).
  `KafkaProperties` is created by Spring Boot from `spring.kafka.*` and injected as a parameter.
- `new HashMap<>(kafkaProperties.getProperties())` – Starts with `spring.kafka.properties.*`. That map
  is empty locally; in the MSK profile it contains the SASL/IAM settings. Copying it first means the
  security settings reach the producer without code changes.
- `ProducerConfig.BOOTSTRAP_SERVERS_CONFIG` → `kafkaProperties.getBootstrapServers()` – The broker list
  from YAML. The `ProducerConfig` constants are the official property names (`"bootstrap.servers"`),
  so a typo becomes a compile error instead of a silently ignored setting.
- `KEY_SERIALIZER_CLASS_CONFIG` → `StringSerializer.class` – Key `"12345678901"` → UTF-8 bytes.
- `VALUE_SERIALIZER_CLASS_CONFIG` → `JsonSerializer.class` – Event object → JSON bytes using Jackson,
  plus the type header.
- `ACKS_CONFIG` → `"all"` – The leader answers only after **all in-sync replicas** have the record.
  `acks=1` (leader only) can lose a record if the leader dies right after answering; `acks=0` does not
  wait at all. For money: always `all`.
- `ENABLE_IDEMPOTENCE_CONFIG` → `true` – The producer retries automatically when a request times out.
  Without idempotence, a retry of a write that actually succeeded creates a **duplicate**. With it, the
  broker tracks a producer ID and sequence number per partition and discards the duplicate. (It is the
  default since Kafka 3.0; we set it so the intent is visible.)
- `LINGER_MS_CONFIG` → `5` – Wait up to 5 ms to collect more records into one batch. Better throughput
  for a tiny delay.
- `REQUEST_TIMEOUT_MS_CONFIG` → `10_000` – Maximum wait for one broker response before retrying.
- `DELIVERY_TIMEOUT_MS_CONFIG` → `30_000` – Upper limit for the **whole** send, including all automatic
  retries. After 30 s the future fails. Kafka requires `delivery.timeout.ms ≥ linger.ms +
  request.timeout.ms`; otherwise the producer refuses to start.
- `MAX_BLOCK_MS_CONFIG` → `10_000` – How long `send()` itself may block, for example while fetching
  metadata when the broker is unreachable. Without it the default is 60 s and HTTP threads hang.
- `JsonSerializer.TYPE_MAPPINGS` → our mappings – A Spring Kafka property read by `JsonSerializer`
  when Kafka configures it.
- `return new DefaultKafkaProducerFactory<>(config);` – The factory lazily creates **one**
  `KafkaProducer` and shares it between all threads (the Kafka producer is thread-safe).
- `kafkaTemplate(ProducerFactory<String, Object> producerFactory)` – The template is a thin, friendly
  wrapper: `send(topic, key, value)`, futures, observation, default topic support.
- `paymentEventsTopic(@Value("${app.kafka.topic}") String topic, ...)` – `@Value` on bean-method
  parameters reads the settings. `TopicBuilder.name(topic).partitions(partitions).replicas(replicas).build()`
  returns a `NewTopic`. At startup, Spring Boot's auto-configured `KafkaAdmin` collects all `NewTopic`
  beans and creates missing topics. An existing topic is **left unchanged** (partitions are increased
  only if you ask for more; they are never decreased).

### STEP 6: Annotations used

- `@SpringBootApplication` – [Chapter 10](10-annotation-reference.md#springbootapplication).
- `@Configuration`, `@Bean` – [Chapter 10](10-annotation-reference.md#configuration).
- `@Value` – [Chapter 10](10-annotation-reference.md#value).

### STEP 7: Spring internals

1. `KafkaAutoConfiguration` runs because `spring-kafka` is on the classpath. It binds `spring.kafka.*`
   to a `KafkaProperties` bean and creates a `KafkaAdmin`.
2. It would also create a `ProducerFactory` and a `KafkaTemplate`, but both are
   `@ConditionalOnMissingBean`. Our beans exist, so Boot skips its own.
3. When the context is refreshed, `KafkaAdmin` (a `SmartInitializingSingleton`) opens an
   `AdminClient`, lists the topics and creates `payments.events` with 3 partitions if it is missing.
4. The first `kafkaTemplate.send(...)` makes the factory create the `KafkaProducer`, which starts a
   background **sender thread** (`kafka-producer-network-thread`). Your thread only puts the record in
   an in-memory buffer; the sender thread batches and transmits it.
5. On shutdown, Spring closes the factory, which flushes and closes the producer.

### STEP 8: Communication

```text
PaymentEventPublisher ──uses──▶ KafkaTemplate ──gets producer from──▶ ProducerFactory ──▶ KafkaProducer ──TCP──▶ broker
KafkaAdmin ──reads──▶ NewTopic beans ──AdminClient──▶ broker (create topic)
```

### STEP 9: Execution flow (startup)

```text
SpringApplication.run
 → KafkaProperties bound (bootstrap-servers=localhost:9092)
 → KafkaProducerConfig.producerFactory(...)   (no connection yet)
 → KafkaProducerConfig.kafkaTemplate(...)
 → KafkaProducerConfig.paymentEventsTopic("payments.events", 3, 1)
 → KafkaAdmin connects and creates payments.events if missing
 → Tomcat starts on 8082
```

### STEP 10: Sample output

```text
INFO  o.a.k.clients.admin.AdminClientConfig : AdminClientConfig values: bootstrap.servers = [localhost:9092] ...
INFO  o.s.b.w.embedded.tomcat.TomcatWebServer : Tomcat started on port 8082 (http) with context path '/'
INFO  c.b.payment.PaymentEventProducerApplication : Started PaymentEventProducerApplication in 2.1 seconds
```

```bash
docker exec bank-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic payments.events
```

```text
Topic: payments.events  TopicId: ...  PartitionCount: 3  ReplicationFactor: 1  Configs:
    Topic: payments.events  Partition: 0  Leader: 1  Replicas: 1  Isr: 1
    Topic: payments.events  Partition: 1  Leader: 1  Replicas: 1  Isr: 1
    Topic: payments.events  Partition: 2  Leader: 1  Replicas: 1  Isr: 1
```

### STEP 11: Testing

`PaymentEventProducerIntegrationTest` (section 5.8) starts an embedded broker and reads the produced
record back.

### STEP 12: Common mistakes and interview questions

- Setting `spring.kafka.producer.acks=all` **and** defining your own `ProducerFactory` → the YAML value
  is silently ignored. Configure in one place.
- Topic name hard-coded in several classes → a typo sends events nowhere (or to an auto-created topic).
- `delivery.timeout.ms` smaller than `linger.ms + request.timeout.ms` → `ConfigException` at the first send.
- *Is `KafkaTemplate` thread-safe?* → Yes. One shared instance for the whole application.
- *What does `acks=all` protect against?* → Losing an acknowledged record when the partition leader
  fails. Combine it with `min.insync.replicas=2` on a 3-replica topic in production.
- *What does idempotence protect against?* → Duplicates caused by the producer's **own** retries. It
  does not protect against your application calling `send()` twice; that is what event IDs and
  idempotent consumers are for.

---

## 5.4 Example 5.3 – Events, publisher and REST endpoint

### STEP 1: The problem

When a payment completes or is reversed, other systems must be told. The call must return quickly,
but the caller must also know whether Kafka **really stored** the event. "Fire and forget" is not
acceptable for financial events.

### STEP 2: The approach

- Two immutable event records: `PaymentCompletedEvent` and `PaymentReversedEvent`. Each has a unique
  `eventId` (for idempotent consumers) and the time it happened.
- `PaymentEventPublisher` builds the event, sends it with the **debtor account as key** (ordering per
  account), and waits up to 10 s for the broker's confirmation.
- `PaymentEventController` exposes `POST /api/payment-events/completed` and `/reversed` and answers
  `202 Accepted` with the topic, partition and offset.
- If Kafka does not confirm, the client gets `503 EVENT_PUBLISH_FAILED` and can retry.

> **Teaching shortcut.** The request deliberately does **not** check that `amount` is positive. This
> lets you send a bad event and watch the consumer route it to the Dead Letter Topic (section 5.9).
> In a real system, validate at both ends.

### STEP 3: File paths

```text
kafka/payment-event-producer/src/main/java/com/bank/payment/event/PaymentCompletedEvent.java
kafka/payment-event-producer/src/main/java/com/bank/payment/event/PaymentReversedEvent.java
kafka/payment-event-producer/src/main/java/com/bank/payment/dto/PaymentCompletedRequest.java
kafka/payment-event-producer/src/main/java/com/bank/payment/dto/PaymentReversedRequest.java
kafka/payment-event-producer/src/main/java/com/bank/payment/dto/PublishResult.java
kafka/payment-event-producer/src/main/java/com/bank/payment/exception/EventPublishException.java
kafka/payment-event-producer/src/main/java/com/bank/payment/exception/ApiError.java
kafka/payment-event-producer/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java
kafka/payment-event-producer/src/main/java/com/bank/payment/service/PaymentEventPublisher.java
kafka/payment-event-producer/src/main/java/com/bank/payment/web/PaymentEventController.java
```

### STEP 4: Complete code

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/event/PaymentCompletedEvent.java`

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
        Instant occurredAt
) {
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/event/PaymentReversedEvent.java`

```java
package com.bank.payment.event;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentReversedEvent(
        String eventId,
        String paymentId,
        String debtorAccount,
        String creditorAccount,
        BigDecimal amount,
        String currency,
        String reason,
        Instant occurredAt
) {
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/dto/PaymentCompletedRequest.java`

```java
package com.bank.payment.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.math.BigDecimal;

public record PaymentCompletedRequest(
        @NotBlank
        @Pattern(regexp = "^[A-Za-z0-9-]{1,64}$", message = "must be 1-64 letters, digits or hyphens")
        String paymentId,

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String debtorAccount,

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String creditorAccount,

        @NotNull
        @Digits(integer = 17, fraction = 2)
        BigDecimal amount,

        @NotNull
        @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter ISO currency code")
        String currency
) {
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/dto/PaymentReversedRequest.java`

```java
package com.bank.payment.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record PaymentReversedRequest(
        @NotBlank
        @Pattern(regexp = "^[A-Za-z0-9-]{1,64}$", message = "must be 1-64 letters, digits or hyphens")
        String paymentId,

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String debtorAccount,

        @NotNull
        @Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")
        String creditorAccount,

        @NotNull
        @Digits(integer = 17, fraction = 2)
        BigDecimal amount,

        @NotNull
        @Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter ISO currency code")
        String currency,

        @NotBlank
        @Size(max = 200)
        String reason
) {
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/dto/PublishResult.java`

```java
package com.bank.payment.dto;

public record PublishResult(
        String eventId,
        String topic,
        int partition,
        long offset,
        String key
) {
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/exception/EventPublishException.java`

```java
package com.bank.payment.exception;

public class EventPublishException extends RuntimeException {

    public EventPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/exception/ApiError.java`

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

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/exception/GlobalExceptionHandler.java`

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

    @ExceptionHandler(EventPublishException.class)
    public ResponseEntity<ApiError> handlePublishFailure(EventPublishException ex, HttpServletRequest request) {
        return build(HttpStatus.SERVICE_UNAVAILABLE, "EVENT_PUBLISH_FAILED",
                "The event could not be stored in Kafka. Please retry.", request, Map.of());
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

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/service/PaymentEventPublisher.java`

```java
package com.bank.payment.service;

import com.bank.payment.dto.PaymentCompletedRequest;
import com.bank.payment.dto.PaymentReversedRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.event.PaymentCompletedEvent;
import com.bank.payment.event.PaymentReversedEvent;
import com.bank.payment.exception.EventPublishException;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
public class PaymentEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;
    private final Duration sendTimeout;

    public PaymentEventPublisher(KafkaTemplate<String, Object> kafkaTemplate,
                                 @Value("${app.kafka.topic}") String topic,
                                 @Value("${app.kafka.send-timeout}") Duration sendTimeout) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.sendTimeout = sendTimeout;
    }

    public PublishResult publishCompleted(PaymentCompletedRequest request) {
        PaymentCompletedEvent event = new PaymentCompletedEvent(
                UUID.randomUUID().toString(),
                request.paymentId(),
                request.debtorAccount(),
                request.creditorAccount(),
                request.amount(),
                request.currency(),
                Instant.now());
        return send(event.debtorAccount(), event.eventId(), event);
    }

    public PublishResult publishReversed(PaymentReversedRequest request) {
        PaymentReversedEvent event = new PaymentReversedEvent(
                UUID.randomUUID().toString(),
                request.paymentId(),
                request.debtorAccount(),
                request.creditorAccount(),
                request.amount(),
                request.currency(),
                request.reason(),
                Instant.now());
        return send(event.debtorAccount(), event.eventId(), event);
    }

    private PublishResult send(String key, String eventId, Object event) {
        try {
            SendResult<String, Object> result = kafkaTemplate.send(topic, key, event)
                    .get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
            RecordMetadata metadata = result.getRecordMetadata();
            log.info("Published {} {} to {}-{} at offset {}", event.getClass().getSimpleName(), eventId,
                    metadata.topic(), metadata.partition(), metadata.offset());
            return new PublishResult(eventId, metadata.topic(), metadata.partition(), metadata.offset(), key);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new EventPublishException("Interrupted while publishing event " + eventId, ex);
        } catch (ExecutionException | TimeoutException | KafkaException ex) {
            log.error("Kafka did not confirm event {}", eventId, ex);
            throw new EventPublishException("Kafka did not confirm event " + eventId, ex);
        }
    }
}
```

**File:** `kafka/payment-event-producer/src/main/java/com/bank/payment/web/PaymentEventController.java`

```java
package com.bank.payment.web;

import com.bank.payment.dto.PaymentCompletedRequest;
import com.bank.payment.dto.PaymentReversedRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.service.PaymentEventPublisher;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/payment-events")
public class PaymentEventController {

    private final PaymentEventPublisher publisher;

    public PaymentEventController(PaymentEventPublisher publisher) {
        this.publisher = publisher;
    }

    @PostMapping("/completed")
    public ResponseEntity<PublishResult> publishCompleted(@Valid @RequestBody PaymentCompletedRequest request) {
        return ResponseEntity.accepted().body(publisher.publishCompleted(request));
    }

    @PostMapping("/reversed")
    public ResponseEntity<PublishResult> publishReversed(@Valid @RequestBody PaymentReversedRequest request) {
        return ResponseEntity.accepted().body(publisher.publishReversed(request));
    }
}
```

### STEP 5: Line-by-line explanation

#### The event records

- `public record PaymentCompletedEvent(...)` – An event is a **fact that already happened**, so it
  should never change. A Java `record` is immutable: all fields are `final`, and it has no setters.
  Jackson (2.12+) can serialize and deserialize records without annotations.
- `String eventId` – A UUID created once per event. It identifies the *event*, not the payment. The
  consumer uses it to detect duplicates.
- `String paymentId` – The *business* identifier, so the ledger can link its rows to the payment.
- `BigDecimal amount` – Money is never `double` (`0.1 + 0.2 != 0.3` in binary floating point).
- `Instant occurredAt` – When it happened, in UTC. `Instant` has no time zone, so there is no
  confusion between servers in different zones.
- `PaymentReversedEvent` adds `String reason` – why the money is sent back.
- The class is in `com.bank.payment.event`. The consumer has its **own** copy in
  `com.bank.ledger.event`. The services share the **JSON contract**, not Java classes. Each team can
  release independently.

#### The request DTOs

- The same validation annotations as in Chapter 2. Account numbers must be 11 digits, currency 3
  upper-case letters, `paymentId` only safe characters (it ends up in logs and in the ledger).
- `@Digits(integer = 17, fraction = 2)` – At most 2 decimals. There is intentionally **no**
  `@Positive` (see the teaching shortcut above).
- `PaymentReversedRequest.reason` – `@NotBlank` and `@Size(max = 200)` so a huge text cannot be
  pushed into every consumer's database.

#### `PublishResult`

- What the client receives: the event ID plus **where** Kafka stored it (`topic`, `partition`,
  `offset`). With these three values you can find the exact record in Kafka tools.

#### `EventPublishException`, `ApiError`, `GlobalExceptionHandler`

- `EventPublishException` – Unchecked; it carries the original cause for the log.
- `handlePublishFailure` → `503 Service Unavailable` with code `EVENT_PUBLISH_FAILED`. 503 tells the
  client "temporary, retry later". The message does **not** include broker addresses or stack traces
  (information leakage); those go only to the server log.
- The other handlers are the same as in Chapter 4: `400 VALIDATION_FAILED`, `400 MALFORMED_REQUEST`,
  framework errors keep their status, anything else `500 INTERNAL_ERROR`.

#### `PaymentEventPublisher`

- `@Service` – A Spring bean holding business logic.
- Constructor parameters:
  - `KafkaTemplate<String, Object> kafkaTemplate` – The bean from `KafkaProducerConfig`.
  - `@Value("${app.kafka.topic}") String topic` – The topic name.
  - `@Value("${app.kafka.send-timeout}") Duration sendTimeout` – `10s` from YAML becomes
    `Duration.ofSeconds(10)`. Spring Boot registers converters for this format.
- `publishCompleted(...)`:
  - `UUID.randomUUID().toString()` – A new event ID. If the client calls the endpoint twice, there are
    two events with different IDs. Preventing **that** duplicate would need a client-supplied
    idempotency key (as in Chapter 2's debit). The `eventId` protects against Kafka **redelivery**.
  - `Instant.now()` – The event time.
  - `send(event.debtorAccount(), event.eventId(), event)` – Key = debtor account.
- `publishReversed(...)` – Same idea. The key is again the **debtor** account, so a reversal goes to the
  same partition as the original completion and is processed **after** it.
- `send(String key, String eventId, Object event)`:
  - `kafkaTemplate.send(topic, key, event)` – Serializes the key and value, puts the record in the
    producer buffer and returns a `CompletableFuture<SendResult<String, Object>>` immediately.
  - `.get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS)` – Blocks the HTTP thread until the broker
    confirms (`acks=all`) or 10 s pass. This makes the REST answer truthful: `202` means "stored in
    Kafka". (The non-blocking alternative is `.whenComplete(...)`, useful when you do not need to tell
    the caller.)
  - `result.getRecordMetadata()` – Kafka's answer: `topic()`, `partition()`, `offset()`.
  - `catch (InterruptedException ex)` – Someone interrupted this thread (for example, shutdown). We
    restore the interrupt flag with `Thread.currentThread().interrupt()` so the caller can still see
    it, then fail the request.
  - `catch (ExecutionException | TimeoutException | KafkaException ex)`:
    - `ExecutionException` – The send failed (broker said no, or `delivery.timeout.ms` passed). The real
      reason is `ex.getCause()`.
    - `TimeoutException` (from `java.util.concurrent`) – Our 10 s wait ran out. Careful: the record
      **may still be written** later. That is one more reason consumers must be idempotent.
    - `KafkaException` (from `org.apache.kafka.common`) – Thrown **synchronously** by `send()` itself,
      for example when serialization fails.
  - Every failure becomes `EventPublishException` → 503.

#### `PaymentEventController`

- `@RestController` + `@RequestMapping("/api/payment-events")` – Base path for both endpoints.
- `@PostMapping("/completed")` with `@Valid @RequestBody PaymentCompletedRequest request` – Parse JSON,
  validate, call the publisher.
- `ResponseEntity.accepted().body(...)` – **202 Accepted**: "your request is accepted for processing,
  but processing (the ledger update) is not finished yet". `201 Created` would be wrong, because no
  resource exists at a URL yet.

### STEP 6: Annotations used

- `@RestController`, `@RequestMapping`, `@PostMapping`, `@RequestBody` –
  [Chapter 10](10-annotation-reference.md#restcontroller).
- `@Valid`, `@NotNull`, `@NotBlank` – [Chapter 10](10-annotation-reference.md#notnull).
  `@Pattern`, `@Digits`, `@Size` work the same way.
- `@Service` – [Chapter 10](10-annotation-reference.md#service).
- `@Value` – [Chapter 10](10-annotation-reference.md#value).
- `@RestControllerAdvice`, `@ExceptionHandler` – [Chapter 10](10-annotation-reference.md#exceptionhandler).

### STEP 7: Spring internals

1. `DispatcherServlet` routes `POST /api/payment-events/completed` to `publishCompleted`.
2. Jackson creates the `PaymentCompletedRequest` record; Hibernate Validator checks it. On failure →
   `MethodArgumentNotValidException` → `GlobalExceptionHandler` → 400.
3. `KafkaTemplate.send` calls `KafkaProducer.send(ProducerRecord)`:
   1. `StringSerializer.serialize("payments.events", "12345678901")` → key bytes.
   2. `JsonSerializer.serialize(topic, headers, event)` → looks up the class in its type mappings, adds
      header `__TypeId__ = paymentCompleted`, and writes JSON with Jackson.
   3. The default partitioner computes `murmur2(keyBytes) % 3` → partition.
   4. The record is appended to an in-memory batch for that partition.
4. The sender thread sends the batch to the partition leader. The leader appends it, waits for the
   in-sync replicas, and replies with the offset. The future completes.
5. `get()` returns, and the controller writes the JSON response with status 202.

### STEP 8: Communication

```text
client ──HTTP──▶ PaymentEventController ──▶ PaymentEventPublisher ──▶ KafkaTemplate ──▶ Kafka (payments.events)
                       ▲                             │ EventPublishException
                       └──── GlobalExceptionHandler ◀┘ → 503
```

### STEP 9: Execution flow

```text
POST /api/payment-events/completed {"paymentId":"PAY-1001", ...}
 → validation OK
 → event = PaymentCompletedEvent(eventId=7c1e..., occurredAt=now)
 → kafkaTemplate.send("payments.events", "12345678901", event)
 → JsonSerializer → {"eventId":"7c1e...","paymentId":"PAY-1001",...} + __TypeId__=paymentCompleted
 → broker: partition 0, offset 0  (acks=all)
 → PublishResult(eventId, "payments.events", 0, 0, "12345678901")
 → HTTP 202
```

### STEP 10: Sample input/output

Request:

```bash
curl -i -X POST http://localhost:8082/api/payment-events/completed \
  -H "Content-Type: application/json" \
  -d '{"paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK"}'
```

Response:

```text
HTTP/1.1 202
Content-Type: application/json

{"eventId":"7c1e5d0a-2f0b-4a8e-9a57-3b1f6f3f6c11","topic":"payments.events","partition":0,"offset":0,"key":"12345678901"}
```

The partition number depends on the hash of the key; the same key always gives the same partition.

Kafka stopped:

```text
HTTP/1.1 503
{"timestamp":"2026-01-15T10:00:10.512Z","status":503,"error":"Service Unavailable","code":"EVENT_PUBLISH_FAILED","message":"The event could not be stored in Kafka. Please retry.","path":"/api/payment-events/completed","fieldErrors":{}}
```

Invalid account:

```text
HTTP/1.1 400
{"timestamp":"...","status":400,"error":"Bad Request","code":"VALIDATION_FAILED","message":"Request validation failed","path":"/api/payment-events/completed","fieldErrors":{"debtorAccount":"must be exactly 11 digits"}}
```

### STEP 11: Testing

- `PaymentEventControllerTest` (section 5.8) – 202, 400 and 503 without Kafka.
- `PaymentEventProducerIntegrationTest` – real embedded broker; checks key, header and JSON.

### STEP 12: Common mistakes and interview questions

- Calling `send()` and returning immediately while telling the client "done" → the event can be lost
  without anyone knowing. Either wait for the future or handle failures in a callback.
- Using a random key (or no key) for account events → events of one account spread over partitions
  and can be processed out of order (a reversal before its completion).
- Sharing a Java "events" library between services → every change forces all services to redeploy
  together. Share a documented JSON schema instead.
- *Why 202 and not 201?* → The ledger update happens later, asynchronously.
- *What happens if `get()` times out but Kafka stores the event later?* → The client retries and a
  second event (new `eventId`) is produced. Producer-side idempotency keys or consumer-side business
  checks (for example, "one completion per `paymentId`") handle this.

---

## 5.5 Example 5.4 – Consumer project setup: `@EnableKafka`, `ConsumerFactory`, container factory, retry and DLT

### STEP 1: The problem

ledger-consumer must read `payments.events` with three parallel threads, turn JSON back into objects
safely (bad bytes must not crash the consumer), commit offsets only after successful processing, retry
temporary failures, and move permanently failing records to a Dead Letter Topic instead of blocking the
partition forever.

### STEP 2: The approach

| Need | Spring Kafka piece |
|------|-------------------|
| Consumer settings (group, offsets, deserializers) | `ConsumerFactory` bean |
| 3 threads, manual commits, error handling | `ConcurrentKafkaListenerContainerFactory` bean named `kafkaListenerContainerFactory` |
| Bad JSON must not kill the poll loop | `ErrorHandlingDeserializer` wrapping `JsonDeserializer` |
| Retry 3 times, 1 s apart | `DefaultErrorHandler` + `FixedBackOff(1000, 3)` |
| Then send to `payments.events.DLT` | `DeadLetterPublishingRecoverer` + its own `KafkaTemplate` |
| Validation errors are never retried | `addNotRetryableExceptions(InvalidEventException.class)` |
| Topics exist | `NewTopic` beans for the main topic and the DLT |

### STEP 3: File paths

```text
kafka/ledger-consumer/pom.xml
kafka/ledger-consumer/src/main/java/com/bank/ledger/LedgerConsumerApplication.java
kafka/ledger-consumer/src/main/resources/application.yml
kafka/ledger-consumer/src/main/java/com/bank/ledger/exception/InvalidEventException.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/config/KafkaConsumerConfig.java
```

### STEP 4: Complete code

**File:** `kafka/ledger-consumer/pom.xml`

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
    <artifactId>ledger-consumer</artifactId>
    <version>1.0.0</version>
    <name>ledger-consumer</name>
    <description>Consumes payment events and writes ledger entries</description>

    <properties>
        <java.version>21</java.version>
        <aws-msk-iam-auth.version>2.2.0</aws-msk-iam-auth.version>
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
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>software.amazon.msk</groupId>
            <artifactId>aws-msk-iam-auth</artifactId>
            <version>${aws-msk-iam-auth.version}</version>
            <scope>runtime</scope>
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
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.awaitility</groupId>
            <artifactId>awaitility</artifactId>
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

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/LedgerConsumerApplication.java`

```java
package com.bank.ledger;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class LedgerConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(LedgerConsumerApplication.class, args);
    }
}
```

**File:** `kafka/ledger-consumer/src/main/resources/application.yml`

```yaml
server:
  port: 8083

spring:
  application:
    name: ledger-consumer
  kafka:
    bootstrap-servers: localhost:9092
  datasource:
    url: jdbc:h2:mem:ledgerdb;DB_CLOSE_DELAY=-1
    username: sa
    password: ""
  jpa:
    hibernate:
      ddl-auto: update
    open-in-view: false

app:
  kafka:
    topic: payments.events
    dead-letter-topic: payments.events.DLT
    consumer-group: ledger-service
    partitions: 3
    replicas: 1
    concurrency: 3
    retry-interval: 1s
    retry-attempts: 3

management:
  endpoints:
    web:
      exposure:
        include: health,info

logging:
  level:
    com.bank: DEBUG
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/exception/InvalidEventException.java`

```java
package com.bank.ledger.exception;

public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/config/KafkaConsumerConfig.java`

```java
package com.bank.ledger.config;

import com.bank.ledger.exception.InvalidEventException;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@EnableKafka
@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    static final String TYPE_MAPPINGS =
            "paymentCompleted:com.bank.ledger.event.PaymentCompletedEvent,"
                    + "paymentReversed:com.bank.ledger.event.PaymentReversedEvent";

    @Bean
    public ConsumerFactory<String, Object> consumerFactory(KafkaProperties kafkaProperties,
                                                           @Value("${app.kafka.consumer-group}") String groupId) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.getProperties());
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        config.put(JsonDeserializer.TRUSTED_PACKAGES, "com.bank.ledger.event");
        config.put(JsonDeserializer.TYPE_MAPPINGS, TYPE_MAPPINGS);
        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> deadLetterKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> config = new HashMap<>(kafkaProperties.getProperties());
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaProperties.getBootstrapServers());
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        Map<Class<?>, Serializer<?>> valueSerializers = new LinkedHashMap<>();
        valueSerializers.put(byte[].class, new ByteArraySerializer());
        valueSerializers.put(Object.class, new JsonSerializer<>());

        ProducerFactory<String, Object> producerFactory = new DefaultKafkaProducerFactory<>(
                config, new StringSerializer(), new DelegatingByTypeSerializer(valueSerializers, true));
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, Object> deadLetterKafkaTemplate,
                                                 @Value("${app.kafka.dead-letter-topic}") String deadLetterTopic,
                                                 @Value("${app.kafka.retry-interval}") Duration retryInterval,
                                                 @Value("${app.kafka.retry-attempts}") long retryAttempts) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(deadLetterKafkaTemplate,
                (record, exception) -> new TopicPartition(deadLetterTopic, record.partition()));
        DefaultErrorHandler errorHandler =
                new DefaultErrorHandler(recoverer, new FixedBackOff(retryInterval.toMillis(), retryAttempts));
        errorHandler.addNotRetryableExceptions(InvalidEventException.class);
        errorHandler.setCommitRecovered(true);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Delivery attempt {} failed for {}-{}@{}: {}", deliveryAttempt,
                        record.topic(), record.partition(), record.offset(), ex.getMessage()));
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            DefaultErrorHandler kafkaErrorHandler,
            @Value("${app.kafka.concurrency}") int concurrency) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(concurrency);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean
    public NewTopic paymentEventsTopic(@Value("${app.kafka.topic}") String topic,
                                       @Value("${app.kafka.partitions}") int partitions,
                                       @Value("${app.kafka.replicas}") int replicas) {
        return TopicBuilder.name(topic).partitions(partitions).replicas(replicas).build();
    }

    @Bean
    public NewTopic paymentEventsDeadLetterTopic(@Value("${app.kafka.dead-letter-topic}") String topic,
                                                 @Value("${app.kafka.partitions}") int partitions,
                                                 @Value("${app.kafka.replicas}") int replicas) {
        return TopicBuilder.name(topic).partitions(partitions).replicas(replicas).build();
    }
}
```

### STEP 5: Line-by-line explanation

#### `pom.xml`

- `spring-boot-starter-data-jpa` + `h2` – The ledger stores its rows in its own database (each
  microservice owns its data).
- `awaitility` (test) – A small library that waits until an assertion becomes true. Kafka processing is
  asynchronous, so tests must wait for it. Version managed by Spring Boot.
- The rest is the same as the producer.

#### `application.yml`

- `app.kafka.dead-letter-topic: payments.events.DLT` – The name of the Dead Letter Topic. We use it
  twice: for the `NewTopic` bean (so the topic exists) and in the recoverer's destination resolver (so
  failed records go exactly there). Do not rely on the recoverer's default name: the default suffix
  changed between Spring Kafka versions (this project's version writes to `payments.events-dlt`
  when you do not pass a resolver).
- `app.kafka.consumer-group: ledger-service` – The group ID. All ledger instances use the same group, so
  they share the partitions. Name groups after the **consuming service**, never after a person or a
  machine.
- `concurrency: 3` – Three consumer threads (one per partition).
- `retry-interval: 1s` / `retry-attempts: 3` – 1 first attempt + 3 retries = **4 deliveries** in total
  before the record goes to the DLT.

#### `InvalidEventException`

- Thrown when an event breaks a business rule (for example, negative amount). Retrying such a record
  can never succeed, so we mark this type as **not retryable**.

#### `KafkaConsumerConfig`

- `@EnableKafka` – Registers the infrastructure that finds `@KafkaListener` methods and creates
  listener containers for them. Spring Boot already enables it automatically when `spring-kafka` is on
  the classpath, so here it is **optional**. We add it so that you see where the feature comes from.
- `@Configuration` – This class declares beans.
- `TYPE_MAPPINGS` – The **same tokens** as the producer (`paymentCompleted`, `paymentReversed`), but
  mapped to the consumer's own classes in `com.bank.ledger.event`.

`consumerFactory(...)`:

- `new HashMap<>(kafkaProperties.getProperties())` – Starts with `spring.kafka.properties.*` (MSK
  security settings in the `msk` profile).
- `BOOTSTRAP_SERVERS_CONFIG` – Broker list from YAML.
- `GROUP_ID_CONFIG` → `ledger-service` – Which consumer group this consumer joins. The committed
  offsets are stored per group.
- `AUTO_OFFSET_RESET_CONFIG` → `"earliest"` – What to do when the group has **no committed offset** yet
  (first start, or the offset has expired): `earliest` = start from the oldest record, `latest` = only
  new records. For a ledger, missing events is worse than reading old ones, so `earliest`.
- `ENABLE_AUTO_COMMIT_CONFIG` → `false` – The Kafka client must not commit on its own timer. With auto
  commit, the client might commit a record that your code has not finished saving, and a crash would
  lose it. Spring's container commits instead, at the moment we choose.
- `MAX_POLL_RECORDS_CONFIG` → `50` – At most 50 records per `poll()`. The whole batch must be processed
  within `max.poll.interval.ms` (default 5 minutes), or Kafka thinks the consumer is dead and
  rebalances. Smaller batches = safer with slow database writes.
- `KEY_DESERIALIZER_CLASS_CONFIG` → `StringDeserializer.class` – Key bytes → `"12345678901"`.
- `VALUE_DESERIALIZER_CLASS_CONFIG` → `ErrorHandlingDeserializer.class` – The **wrapper**. If the inner
  deserializer throws, the wrapper catches the exception, returns `null` as the value and stores the
  exception (and the raw bytes) in a record header. The container then passes the failure to the error
  handler. Without the wrapper, the failure happens inside `poll()`, before Spring can do anything:
  the consumer would retry the same bad record forever (a **poison pill**).
- `ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS` → `JsonDeserializer.class` – The real
  (inner) deserializer.
- `JsonDeserializer.TRUSTED_PACKAGES` → `"com.bank.ledger.event"` – **Security setting.** The type
  header tells the deserializer which class to create. Without a whitelist, a malicious producer could
  ask for any class on the classpath (a known attack pattern with JSON polymorphism). Only classes in
  this package are allowed. Never use `"*"` in production.
- `JsonDeserializer.TYPE_MAPPINGS` – `paymentCompleted` → our `PaymentCompletedEvent`.
- `new DefaultKafkaConsumerFactory<>(config)` – Creates a new `KafkaConsumer` for every container
  thread.

`deadLetterKafkaTemplate(...)`:

- The recoverer needs a producer to write to the DLT. We give it its **own** template, because the value
  can be of two kinds:
  - a deserialized object (for example, a `PaymentCompletedEvent` with a negative amount) → must be
    written as JSON;
  - the **raw bytes** of a record that could not be deserialized → must be written unchanged.
- `ACKS_CONFIG "all"` and idempotence – A DLT record is important evidence; do not lose it.
- `valueSerializers.put(byte[].class, new ByteArraySerializer())` and
  `valueSerializers.put(Object.class, new JsonSerializer<>())` – A `LinkedHashMap` keeps this order.
- `new DelegatingByTypeSerializer(valueSerializers, true)` – Picks the serializer by the value's
  runtime type. `true` = "assignable": `Object.class` matches every type that has no exact entry. An
  exact match (`byte[]`) is checked first.
- `new DefaultKafkaProducerFactory<>(config, new StringSerializer(), ...)` – A factory built with
  serializer **instances** instead of class names.

`kafkaErrorHandler(...)`:

- `@Value("${app.kafka.dead-letter-topic}") String deadLetterTopic` – Injects `payments.events.DLT`.
- `new DeadLetterPublishingRecoverer(deadLetterKafkaTemplate, (record, exception) -> ...)` – On final
  failure, publishes the record. The second argument is the **destination resolver**, a
  `BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition>`: it receives the failed record and the
  exception and returns where to write.
- `new TopicPartition(deadLetterTopic, record.partition())` – Topic `payments.events.DLT`, **same
  partition number** as the original. That is why the DLT has the same number of partitions (3). If you
  return a negative partition, Kafka's partitioner chooses one. The recoverer also adds headers
  explaining the failure:
  `kafka_dlt-original-topic`, `kafka_dlt-original-partition`, `kafka_dlt-original-offset`,
  `kafka_dlt-exception-fqcn`, `kafka_dlt-exception-message`, `kafka_dlt-exception-stacktrace`, ...
- `new FixedBackOff(retryInterval.toMillis(), retryAttempts)` – Wait 1000 ms between attempts, 3
  retries. (`ExponentialBackOff` grows the wait: 1 s, 2 s, 4 s, ...)
- `new DefaultErrorHandler(recoverer, backOff)` – How retry works: the container **seeks back** to the
  failed record's offset, so the next `poll()` returns it again. Records after it in the same
  partition wait. Order is kept, but a failing record blocks its partition for the retry time (here
  about 3 s), which is why the retries are short.
- `addNotRetryableExceptions(InvalidEventException.class)` – Goes straight to the recoverer. The error
  handler looks at the exception **and its causes**, so it also finds our exception inside Spring's
  `ListenerExecutionFailedException` wrapper. Some exceptions are not retryable by default, for example
  `DeserializationException`, `MessageConversionException` and `ClassCastException`.
- `setCommitRecovered(true)` – After the record has been written to the DLT, **commit its offset**
  immediately (this option works with `MANUAL_IMMEDIATE`). Otherwise, a restart before the next
  successful record would read and dead-letter it again.
- `setRetryListeners((record, ex, deliveryAttempt) -> log.warn(...))` – Called after each failed
  attempt. Good for logs and metrics.

`kafkaListenerContainerFactory(...)`:

- The bean **name** matters: `@KafkaListener` uses the bean named `kafkaListenerContainerFactory`
  unless you set its `containerFactory` attribute. Spring Boot's own factory has the same name and is
  `@ConditionalOnMissingBean`, so ours replaces it.
- `setConsumerFactory(consumerFactory)` – Where consumers come from.
- `setConcurrency(concurrency)` – 3 child containers, each with **its own thread and its own
  `KafkaConsumer`**. Kafka assigns one partition to each.
- `setCommonErrorHandler(kafkaErrorHandler)` – Our retry + DLT policy.
- `setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE)` – The offset is committed **only** when
  our code calls `acknowledgment.acknowledge()`, and immediately (synchronously) at that moment. The
  ack modes:

  | Ack mode | When the offset is committed |
  |----------|------------------------------|
  | `BATCH` (Spring default) | After all records from one `poll()` were processed |
  | `RECORD` | After each record's listener returns |
  | `TIME` / `COUNT` / `COUNT_TIME` | After a time span and/or number of records |
  | `MANUAL` | When `acknowledge()` is called; commits are queued and done after the batch |
  | `MANUAL_IMMEDIATE` | When `acknowledge()` is called; commit happens right away |

`paymentEventsTopic` / `paymentEventsDeadLetterTopic`:

- The consumer also declares the main topic. Whichever service starts first creates it; the other finds
  it already there. The DLT belongs to the consumer, because the consumer writes to it.

### STEP 6: Annotations used

- `@EnableKafka` – [Chapter 10](10-annotation-reference.md#enablekafka).
- `@Configuration`, `@Bean` – [Chapter 10](10-annotation-reference.md#configuration).
- `@Value` – [Chapter 10](10-annotation-reference.md#value).

### STEP 7: Spring internals

1. `@EnableKafka` imports `KafkaListenerConfigurationSelector`, which registers the
   `KafkaListenerAnnotationBeanPostProcessor` and the `KafkaListenerEndpointRegistry`.
2. When a bean with `@KafkaListener` is created (Example 5.6), the post-processor builds an
   **endpoint** description (topics, group, handler methods) and registers it.
3. After all singletons exist, the registry asks `kafkaListenerContainerFactory` to create a
   `ConcurrentMessageListenerContainer` for each endpoint, configured with our consumer factory,
   concurrency, ack mode and error handler.
4. The container is a `SmartLifecycle` bean. When the context starts, it starts 3 child containers.
   Each child:
   1. creates a `KafkaConsumer` from the consumer factory;
   2. subscribes to `payments.events` with group `ledger-service`;
   3. joins the group → the group coordinator assigns one partition to each child;
   4. loops: `poll()` → for each record, call the listener → handle ack/commit → poll again.
5. When the listener throws, the child container calls `DefaultErrorHandler`. It increases the failure
   count for that record, waits (back-off), seeks back, and the record is polled again. When the
   attempts are used up (or the exception is not retryable), the recoverer publishes to the DLT and the
   offset is committed.

### STEP 8: Communication

```text
KafkaListenerEndpointRegistry ──uses──▶ kafkaListenerContainerFactory ──creates──▶ ConcurrentMessageListenerContainer (3 threads)
   each thread: KafkaConsumer (from ConsumerFactory) ──poll──▶ broker
                ErrorHandlingDeserializer → JsonDeserializer → event object → PaymentEventListener
                on exception: DefaultErrorHandler ──(retries exhausted)──▶ DeadLetterPublishingRecoverer ──▶ deadLetterKafkaTemplate ──▶ payments.events.DLT
```

### STEP 9: Execution flow for one failing record

```text
offset 7 (amount = -10.00) polled by thread #2
 → listener → LedgerService throws InvalidEventException
 → DefaultErrorHandler: InvalidEventException is not retryable
 → DeadLetterPublishingRecoverer → payments.events.DLT partition 2 (same partition), headers added
 → offset 8 committed for payments.events-2 (commitRecovered=true)
 → thread #2 continues with offset 8

offset 9 fails with a database timeout (retryable)
 → attempt 1 fails → wait 1 s → seek to 9 → attempt 2 fails → ... → attempt 4 fails
 → DLT → commit 10 → continue
```

### STEP 10: Sample output

Startup:

```text
INFO  o.s.k.l.KafkaMessageListenerContainer : ledger-service: partitions assigned: [payments.events-0]
INFO  o.s.k.l.KafkaMessageListenerContainer : ledger-service: partitions assigned: [payments.events-1]
INFO  o.s.k.l.KafkaMessageListenerContainer : ledger-service: partitions assigned: [payments.events-2]
INFO  c.b.ledger.LedgerConsumerApplication   : Started LedgerConsumerApplication in 3.4 seconds
```

A retryable failure:

```text
WARN  c.b.ledger.config.KafkaConsumerConfig : Delivery attempt 1 failed for payments.events-2@9: ...
WARN  c.b.ledger.config.KafkaConsumerConfig : Delivery attempt 2 failed for payments.events-2@9: ...
```

### STEP 11: Testing

`LedgerKafkaIntegrationTest` (section 5.8) proves: valid events are saved, duplicates are skipped,
invalid events and malformed JSON go to the DLT, and the offset is committed after recovery.

### STEP 12: Common mistakes and interview questions

- `enable.auto.commit=true` with slow processing → records committed before they are saved → lost on crash.
- No `ErrorHandlingDeserializer` → one bad message stops the partition forever (endless deserialization errors in the log).
- `TRUSTED_PACKAGES = "*"` → deserialization of arbitrary classes from untrusted input.
- DLT with fewer partitions than the main topic → the recoverer tries to write to a partition that does
  not exist and fails. Give the DLT at least as many partitions, or configure a custom destination resolver.
- Long back-off (for example, 10 retries × 1 minute) with the default error handler → the partition is
  blocked for 10 minutes and the consumer may exceed `max.poll.interval.ms`. For long delays, use
  Spring Kafka's **non-blocking retries** (`@RetryableTopic`), which move the record to retry topics.
- *What is a consumer group?* → Consumers sharing the work of a topic; each partition goes to exactly
  one member; each group gets every record.
- *What happens if there are more consumers than partitions?* → The extra consumers are idle.
- *Why `MANUAL_IMMEDIATE`?* → We commit exactly after the database transaction has committed.

---

## 5.6 Example 5.5 – Ledger domain and the idempotent `LedgerService`

### STEP 1: The problem

For every completed payment, the ledger must record **double-entry** bookkeeping: a DEBIT on the payer's
account and a CREDIT on the payee's account. A reversal records the opposite. Because Kafka delivers
**at least once**, the same event can arrive twice; it must still be booked only once. Invalid events
must be rejected clearly so they go to the DLT.

### STEP 2: The approach

- `LedgerEntry` entity: one row per DEBIT or CREDIT.
- `ProcessedEvent` entity: one row per handled `eventId`. Its primary key makes a duplicate impossible.
- `LedgerService` validates the event, checks `processed_events`, and saves the two entries **and** the
  processed-event row in **one transaction**: all three rows are saved, or none.
- `LedgerController` exposes `GET /api/ledger/{accountNumber}` so you can see the result.

### STEP 3: File paths

```text
kafka/ledger-consumer/src/main/java/com/bank/ledger/event/PaymentCompletedEvent.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/event/PaymentReversedEvent.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/domain/EntryType.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/domain/LedgerEntry.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/domain/ProcessedEvent.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/repository/LedgerEntryRepository.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/repository/ProcessedEventRepository.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/dto/LedgerEntryResponse.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/service/LedgerService.java
kafka/ledger-consumer/src/main/java/com/bank/ledger/web/LedgerController.java
```

### STEP 4: Complete code

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/event/PaymentCompletedEvent.java`

```java
package com.bank.ledger.event;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentCompletedEvent(
        String eventId,
        String paymentId,
        String debtorAccount,
        String creditorAccount,
        BigDecimal amount,
        String currency,
        Instant occurredAt
) {
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/event/PaymentReversedEvent.java`

```java
package com.bank.ledger.event;

import java.math.BigDecimal;
import java.time.Instant;

public record PaymentReversedEvent(
        String eventId,
        String paymentId,
        String debtorAccount,
        String creditorAccount,
        BigDecimal amount,
        String currency,
        String reason,
        Instant occurredAt
) {
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/domain/EntryType.java`

```java
package com.bank.ledger.domain;

public enum EntryType {
    DEBIT,
    CREDIT
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/domain/LedgerEntry.java`

```java
package com.bank.ledger.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "ledger_entries", indexes = @Index(name = "idx_ledger_account", columnList = "account_number"))
public class LedgerEntry {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "event_id", nullable = false, length = 36)
    private String eventId;

    @Column(name = "payment_id", nullable = false, length = 64)
    private String paymentId;

    @Column(name = "account_number", nullable = false, length = 11)
    private String accountNumber;

    @Enumerated(EnumType.STRING)
    @Column(name = "entry_type", nullable = false, length = 6)
    private EntryType entryType;

    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 3)
    private String currency;

    @Column(nullable = false, length = 255)
    private String description;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    @Column(name = "recorded_at", nullable = false)
    private Instant recordedAt;

    protected LedgerEntry() {
    }

    public LedgerEntry(String eventId, String paymentId, String accountNumber, EntryType entryType,
                       BigDecimal amount, String currency, String description, Instant occurredAt) {
        this.eventId = eventId;
        this.paymentId = paymentId;
        this.accountNumber = accountNumber;
        this.entryType = entryType;
        this.amount = amount;
        this.currency = currency;
        this.description = description;
        this.occurredAt = occurredAt;
        this.recordedAt = Instant.now();
    }

    public Long getId() {
        return id;
    }

    public String getEventId() {
        return eventId;
    }

    public String getPaymentId() {
        return paymentId;
    }

    public String getAccountNumber() {
        return accountNumber;
    }

    public EntryType getEntryType() {
        return entryType;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public String getDescription() {
        return description;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public Instant getRecordedAt() {
        return recordedAt;
    }
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/domain/ProcessedEvent.java`

```java
package com.bank.ledger.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "processed_events")
public class ProcessedEvent {

    @Id
    @Column(name = "event_id", length = 36)
    private String eventId;

    @Column(name = "event_type", nullable = false, length = 30)
    private String eventType;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    protected ProcessedEvent() {
    }

    public ProcessedEvent(String eventId, String eventType) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.processedAt = Instant.now();
    }

    public String getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/repository/LedgerEntryRepository.java`

```java
package com.bank.ledger.repository;

import com.bank.ledger.domain.LedgerEntry;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, Long> {

    List<LedgerEntry> findByAccountNumberOrderByIdAsc(String accountNumber);

    long countByPaymentId(String paymentId);
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/repository/ProcessedEventRepository.java`

```java
package com.bank.ledger.repository;

import com.bank.ledger.domain.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, String> {
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/dto/LedgerEntryResponse.java`

```java
package com.bank.ledger.dto;

import com.bank.ledger.domain.EntryType;
import com.bank.ledger.domain.LedgerEntry;

import java.math.BigDecimal;
import java.time.Instant;

public record LedgerEntryResponse(
        Long id,
        String eventId,
        String paymentId,
        String accountNumber,
        EntryType entryType,
        BigDecimal amount,
        String currency,
        String description,
        Instant occurredAt,
        Instant recordedAt
) {

    public static LedgerEntryResponse from(LedgerEntry entry) {
        return new LedgerEntryResponse(
                entry.getId(),
                entry.getEventId(),
                entry.getPaymentId(),
                entry.getAccountNumber(),
                entry.getEntryType(),
                entry.getAmount(),
                entry.getCurrency(),
                entry.getDescription(),
                entry.getOccurredAt(),
                entry.getRecordedAt());
    }
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/service/LedgerService.java`

```java
package com.bank.ledger.service;

import com.bank.ledger.domain.EntryType;
import com.bank.ledger.domain.LedgerEntry;
import com.bank.ledger.domain.ProcessedEvent;
import com.bank.ledger.dto.LedgerEntryResponse;
import com.bank.ledger.event.PaymentCompletedEvent;
import com.bank.ledger.event.PaymentReversedEvent;
import com.bank.ledger.exception.InvalidEventException;
import com.bank.ledger.repository.LedgerEntryRepository;
import com.bank.ledger.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.List;
import java.util.regex.Pattern;

@Service
public class LedgerService {

    private static final Logger log = LoggerFactory.getLogger(LedgerService.class);

    private static final Pattern EVENT_ID = Pattern.compile("^[A-Za-z0-9-]{1,36}$");
    private static final Pattern PAYMENT_ID = Pattern.compile("^[A-Za-z0-9-]{1,64}$");
    private static final Pattern ACCOUNT_NUMBER = Pattern.compile("^\\d{11}$");
    private static final Pattern CURRENCY = Pattern.compile("^[A-Z]{3}$");

    private final LedgerEntryRepository ledgerEntryRepository;
    private final ProcessedEventRepository processedEventRepository;

    public LedgerService(LedgerEntryRepository ledgerEntryRepository,
                         ProcessedEventRepository processedEventRepository) {
        this.ledgerEntryRepository = ledgerEntryRepository;
        this.processedEventRepository = processedEventRepository;
    }

    @Transactional
    public boolean recordCompleted(PaymentCompletedEvent event) {
        validate(event.eventId(), event.paymentId(), event.debtorAccount(), event.creditorAccount(),
                event.amount(), event.currency(), event.occurredAt());
        if (processedEventRepository.existsById(event.eventId())) {
            log.info("Event {} was already processed; skipping duplicate", event.eventId());
            return false;
        }
        BigDecimal amount = event.amount().setScale(2, RoundingMode.UNNECESSARY);
        String description = "Payment " + event.paymentId();
        ledgerEntryRepository.save(new LedgerEntry(event.eventId(), event.paymentId(), event.debtorAccount(),
                EntryType.DEBIT, amount, event.currency(), description, event.occurredAt()));
        ledgerEntryRepository.save(new LedgerEntry(event.eventId(), event.paymentId(), event.creditorAccount(),
                EntryType.CREDIT, amount, event.currency(), description, event.occurredAt()));
        processedEventRepository.save(new ProcessedEvent(event.eventId(), "PAYMENT_COMPLETED"));
        log.info("Recorded payment {} ({} {}) from {} to {}", event.paymentId(), amount, event.currency(),
                event.debtorAccount(), event.creditorAccount());
        return true;
    }

    @Transactional
    public boolean recordReversed(PaymentReversedEvent event) {
        validate(event.eventId(), event.paymentId(), event.debtorAccount(), event.creditorAccount(),
                event.amount(), event.currency(), event.occurredAt());
        require(event.reason() != null && !event.reason().isBlank() && event.reason().length() <= 200,
                "reason must be 1-200 characters");
        if (processedEventRepository.existsById(event.eventId())) {
            log.info("Event {} was already processed; skipping duplicate", event.eventId());
            return false;
        }
        BigDecimal amount = event.amount().setScale(2, RoundingMode.UNNECESSARY);
        String description = "Reversal: " + event.reason();
        ledgerEntryRepository.save(new LedgerEntry(event.eventId(), event.paymentId(), event.debtorAccount(),
                EntryType.CREDIT, amount, event.currency(), description, event.occurredAt()));
        ledgerEntryRepository.save(new LedgerEntry(event.eventId(), event.paymentId(), event.creditorAccount(),
                EntryType.DEBIT, amount, event.currency(), description, event.occurredAt()));
        processedEventRepository.save(new ProcessedEvent(event.eventId(), "PAYMENT_REVERSED"));
        log.info("Recorded reversal of payment {} ({} {})", event.paymentId(), amount, event.currency());
        return true;
    }

    @Transactional(readOnly = true)
    public List<LedgerEntryResponse> findEntries(String accountNumber) {
        return ledgerEntryRepository.findByAccountNumberOrderByIdAsc(accountNumber).stream()
                .map(LedgerEntryResponse::from)
                .toList();
    }

    private void validate(String eventId, String paymentId, String debtorAccount, String creditorAccount,
                          BigDecimal amount, String currency, Instant occurredAt) {
        require(eventId != null && EVENT_ID.matcher(eventId).matches(), "eventId is missing or invalid");
        require(paymentId != null && PAYMENT_ID.matcher(paymentId).matches(), "paymentId is missing or invalid");
        require(debtorAccount != null && ACCOUNT_NUMBER.matcher(debtorAccount).matches(),
                "debtorAccount must be exactly 11 digits");
        require(creditorAccount != null && ACCOUNT_NUMBER.matcher(creditorAccount).matches(),
                "creditorAccount must be exactly 11 digits");
        require(amount != null && amount.signum() > 0, "amount must be greater than zero");
        require(amount.stripTrailingZeros().scale() <= 2, "amount must have at most 2 decimals");
        require(currency != null && CURRENCY.matcher(currency).matches(),
                "currency must be a 3-letter ISO code");
        require(occurredAt != null, "occurredAt is missing");
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new InvalidEventException(message);
        }
    }
}
```

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/web/LedgerController.java`

```java
package com.bank.ledger.web;

import com.bank.ledger.dto.LedgerEntryResponse;
import com.bank.ledger.service.LedgerService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/ledger")
public class LedgerController {

    private final LedgerService ledgerService;

    public LedgerController(LedgerService ledgerService) {
        this.ledgerService = ledgerService;
    }

    @GetMapping("/{accountNumber}")
    public List<LedgerEntryResponse> getEntries(@PathVariable String accountNumber) {
        return ledgerService.findEntries(accountNumber);
    }
}
```

### STEP 5: Line-by-line explanation

#### Consumer-side events

- Same field names as the producer's records, so the JSON matches. Different package
  (`com.bank.ledger.event`), which is the package listed in `TRUSTED_PACKAGES`.
- If the producer adds a new field later, the consumer still works: Spring Kafka's `JsonDeserializer`
  ignores unknown properties by default. Removing or renaming a field is a **breaking change**.

#### `EntryType`

- `DEBIT` (money leaves an account) and `CREDIT` (money arrives). Stored as text thanks to
  `@Enumerated(EnumType.STRING)`.

#### `LedgerEntry`

- `@Table(name = "ledger_entries", indexes = @Index(name = "idx_ledger_account", columnList = "account_number"))`
  – Table name plus an index, because the ledger is queried by account number. `columnList` uses the
  **column** name, not the Java field name.
- `@Id @GeneratedValue(strategy = GenerationType.IDENTITY) private Long id;` – The database assigns
  the ID (auto-increment). The ID also gives a stable order for queries.
- `event_id` (36) and `payment_id` (64) – Links each row back to the event and payment.
- `@Column(nullable = false, precision = 19, scale = 2) private BigDecimal amount;` – `DECIMAL(19,2)`.
- `description` – Human-readable text, for example `Payment PAY-1001` or `Reversal: Customer complaint`.
- `occurredAt` – Business time from the event. `recordedAt` – When **we** saved it (set in the
  constructor). The difference between the two shows the consumer lag.
- `protected LedgerEntry() {}` – JPA needs a no-argument constructor; `protected` stops other code
  from creating empty entries.
- There are getters but no setters: a ledger row is never changed. Corrections are new rows (that is
  why a reversal adds entries instead of deleting the old ones).

#### `ProcessedEvent`

- `@Id @Column(name = "event_id", length = 36) private String eventId;` – The primary key **is** the
  event ID. The database cannot store the same event ID twice, even if two threads try at the same moment.
- `eventType` – `PAYMENT_COMPLETED` or `PAYMENT_REVERSED`, useful for support.
- Note: because the ID is assigned (not generated) and there is no `@Version`, `save()` uses
  `merge()`, which first runs a `SELECT`. That is acceptable here; we already called `existsById`.

#### Repositories

- `findByAccountNumberOrderByIdAsc(String accountNumber)` – A **derived query**. Spring Data reads the
  method name and generates
  `select e from LedgerEntry e where e.accountNumber = ?1 order by e.id asc`. The value is a bound
  parameter, so there is no SQL injection risk.
- `countByPaymentId(String paymentId)` – Another derived query, used by the tests.
- `ProcessedEventRepository extends JpaRepository<ProcessedEvent, String>` – The key type is `String`.
  `existsById(eventId)` comes from `CrudRepository`.

#### `LedgerEntryResponse`

- The API never returns entities directly. `from(LedgerEntry)` copies the fields into a record.

#### `LedgerService`

- `Pattern` constants – Compiled once. They define what a valid event looks like. The service checks
  everything, because a consumer must **never trust** data from a topic: any producer with write access
  could send anything.
- `@Transactional public boolean recordCompleted(PaymentCompletedEvent event)`:
  1. `validate(...)` – Throws `InvalidEventException` → not retryable → DLT.
  2. `processedEventRepository.existsById(event.eventId())` – Already handled? Then log and
     `return false`. The listener still acknowledges, so the duplicate is skipped cleanly.
  3. `event.amount().setScale(2, RoundingMode.UNNECESSARY)` – Normalizes `250.5` to `250.50`. `UNNECESSARY`
     throws if rounding would be needed; validation already ensures at most 2 decimals.
  4. Two `ledgerEntryRepository.save(...)` calls – DEBIT on the debtor, CREDIT on the creditor. The sum
     of all entries of one payment is always zero: that is the point of double-entry bookkeeping.
  5. `processedEventRepository.save(new ProcessedEvent(...))` – Remember the event.
  6. Because of `@Transactional`, steps 2–5 run in **one** database transaction. If anything fails, all
     rows are rolled back, the listener does not acknowledge, and the error handler retries. There is
     never "a debit without a credit".
  7. Returns `true` when new rows were written.
- `recordReversed(...)` – Same structure. Extra check: `reason` must be 1–200 characters (it goes into
  `description`, which is 255 long: `"Reversal: "` + 200 fits). Entry directions are swapped: CREDIT the
  original debtor (money back), DEBIT the original creditor.
- `@Transactional(readOnly = true) findEntries(...)` – A read-only transaction lets Hibernate skip
  dirty checking; some databases also optimize read-only transactions.
- `validate(...)` – One rule per line; the first broken rule throws. `amount.stripTrailingZeros().scale() <= 2`
  allows `250`, `250.5`, `250.50` and rejects `250.555`. The check runs only after `amount != null`
  passed, because `require` throws immediately.
- `private static void require(boolean condition, String message)` – A tiny helper that keeps
  `validate` readable. The messages never contain the event data itself (no personal data in logs).

**What about two copies of the same event processed at the same time?** Both threads could see
`existsById == false`. Both insert a `processed_events` row with the same primary key; the second
commit fails with a constraint violation, its transaction rolls back (no duplicate entries), the error
handler retries it, and on retry `existsById` is `true`. In practice this is rare anyway, because the
same key always goes to the same partition, which only one thread reads.

#### `LedgerController`

- `@GetMapping("/{accountNumber}")` + `@PathVariable String accountNumber` – Returns all entries of
  the account as JSON (an empty list for unknown accounts).

### STEP 6: Annotations used

- `@Entity`, `@Table`, `@Id`, `@GeneratedValue`, `@Column` – [Chapter 10](10-annotation-reference.md#entity).
  `@Enumerated` and `@Index` are explained in the same section.
- `@Service` – [Chapter 10](10-annotation-reference.md#service).
- `@Transactional` – [Chapter 10](10-annotation-reference.md#transactional).
- `@RestController`, `@GetMapping`, `@PathVariable` – [Chapter 10](10-annotation-reference.md#restcontroller).

### STEP 7: Spring internals

1. Hibernate creates the tables `ledger_entries` and `processed_events` (plus the index) at startup
   because of `ddl-auto: update`.
2. `LedgerService` is wrapped in a transactional proxy. A call from the listener goes through the proxy:
   `TransactionInterceptor` → begin transaction → method → commit (or rollback on a `RuntimeException`).
3. With `IDENTITY` IDs, Hibernate must run each `INSERT` for `LedgerEntry` immediately to get the ID;
   the `processed_events` row is inserted at commit (flush).
4. Only after the commit returns does control go back to the listener, which then acknowledges the
   Kafka record.

### STEP 8: Communication

```text
PaymentEventListener ──▶ LedgerService (transaction) ──▶ ProcessedEventRepository / LedgerEntryRepository ──▶ H2
LedgerController ──▶ LedgerService.findEntries ──▶ LedgerEntryRepository
```

### STEP 9: Execution flow

```text
recordCompleted(eventId=7c1e..., PAY-1001, 12345678901 → 10987654321, 250.00 NOK)
 → BEGIN
 → validate OK
 → SELECT count(*) FROM processed_events WHERE event_id='7c1e...'      → 0
 → INSERT ledger_entries (... '12345678901', 'DEBIT', 250.00 ...)
 → INSERT ledger_entries (... '10987654321', 'CREDIT', 250.00 ...)
 → SELECT ... processed_events (merge), INSERT processed_events ('7c1e...', 'PAYMENT_COMPLETED')
 → COMMIT
 → return true
```

### STEP 10: Sample output

```bash
curl -s http://localhost:8083/api/ledger/12345678901
```

```json
[{"id":1,"eventId":"7c1e5d0a-2f0b-4a8e-9a57-3b1f6f3f6c11","paymentId":"PAY-1001","accountNumber":"12345678901","entryType":"DEBIT","amount":250.00,"currency":"NOK","description":"Payment PAY-1001","occurredAt":"2026-01-15T10:00:00.123456Z","recordedAt":"2026-01-15T10:00:00.181234Z"}]
```

### STEP 11: Testing

`LedgerServiceTest` (section 5.8) tests the rules with Mockito; `LedgerKafkaIntegrationTest` tests them
through Kafka.

### STEP 12: Common mistakes and interview questions

- Saving the entries in one transaction and the processed-event row in another → a crash between the
  two books the payment twice on redelivery.
- Checking for duplicates by `paymentId` instead of `eventId` → a legitimate second event for the same
  payment (the reversal) would be dropped.
- Deleting or updating ledger rows to "fix" them → the audit trail is lost. Always add correcting entries.
- *What is an idempotent consumer?* → A consumer that gives the same result whether a message is
  processed once or many times, usually by recording processed message IDs in the same transaction as
  the business change.
- *Why not rely on Kafka exactly-once?* → Kafka transactions cover Kafka reads and writes. A database
  write is outside Kafka's transaction, so the database side still needs its own duplicate protection.

---

## 5.7 Example 5.6 – `PaymentEventListener`: `@KafkaListener`, `@KafkaHandler` and manual acknowledgment

### STEP 1: The problem

One topic carries **two** event types. The ledger needs a different method for each, access to Kafka
metadata (key, partition, offset) for logging, and must commit the offset only after the database
transaction has succeeded.

### STEP 2: The approach

- Put `@KafkaListener` on the **class**. Then each method annotated with `@KafkaHandler` handles one
  payload type. Spring picks the method by the Java type that `JsonDeserializer` created.
- Add a default handler (`@KafkaHandler(isDefault = true)`) for event types the ledger does not know
  yet: it logs and acknowledges them, so new producer features do not break the ledger.
- Each handler calls `LedgerService` and then `acknowledgment.acknowledge()`. If the service throws,
  the acknowledgment is never reached and the error handler takes over.

### STEP 3: File path

```text
kafka/ledger-consumer/src/main/java/com/bank/ledger/listener/PaymentEventListener.java
```

### STEP 4: Complete code

**File:** `kafka/ledger-consumer/src/main/java/com/bank/ledger/listener/PaymentEventListener.java`

```java
package com.bank.ledger.listener;

import com.bank.ledger.event.PaymentCompletedEvent;
import com.bank.ledger.event.PaymentReversedEvent;
import com.bank.ledger.service.LedgerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(id = "ledgerPaymentEvents", topics = "${app.kafka.topic}", groupId = "${app.kafka.consumer-group}")
public class PaymentEventListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventListener.class);

    private final LedgerService ledgerService;

    public PaymentEventListener(LedgerService ledgerService) {
        this.ledgerService = ledgerService;
    }

    @KafkaHandler
    public void onPaymentCompleted(@Payload PaymentCompletedEvent event,
                                   @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                                   @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                   @Header(KafkaHeaders.OFFSET) long offset,
                                   Acknowledgment acknowledgment) {
        log.info("Received PaymentCompletedEvent {} key={} partition={} offset={}",
                event.eventId(), key, partition, offset);
        boolean recorded = ledgerService.recordCompleted(event);
        acknowledgment.acknowledge();
        log.debug("Acknowledged partition={} offset={} (new entries written: {})", partition, offset, recorded);
    }

    @KafkaHandler
    public void onPaymentReversed(@Payload PaymentReversedEvent event,
                                  @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key,
                                  @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                  @Header(KafkaHeaders.OFFSET) long offset,
                                  Acknowledgment acknowledgment) {
        log.info("Received PaymentReversedEvent {} key={} partition={} offset={}",
                event.eventId(), key, partition, offset);
        boolean recorded = ledgerService.recordReversed(event);
        acknowledgment.acknowledge();
        log.debug("Acknowledged partition={} offset={} (new entries written: {})", partition, offset, recorded);
    }

    @KafkaHandler(isDefault = true)
    public void onUnknownEvent(@Payload Object event,
                               @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                               @Header(KafkaHeaders.OFFSET) long offset,
                               Acknowledgment acknowledgment) {
        log.warn("Skipping unsupported event type {} at partition={} offset={}",
                event.getClass().getName(), partition, offset);
        acknowledgment.acknowledge();
    }
}
```

### STEP 5: Line-by-line explanation

- `import org.springframework.messaging.handler.annotation.Header;` / `Payload` – These annotations come
  from **Spring Messaging** (shared with RabbitMQ, JMS and WebSocket), not from Spring Kafka.
- `import org.springframework.kafka.support.KafkaHeaders;` – Constants for the names of Kafka metadata
  headers (`kafka_receivedMessageKey`, `kafka_receivedPartitionId`, `kafka_offset`, ...).
- `@Component` – The listener must be a Spring bean; otherwise nobody scans its annotations.
- `@KafkaListener(...)` on the class:
  - `id = "ledgerPaymentEvents"` – The container's name. You can use it to stop/start the container
    via `KafkaListenerEndpointRegistry` and to find it in tests. **Trap:** if you set `id` but **not**
    `groupId`, Spring uses the `id` as the consumer group (attribute `idIsGroup = true` by default). We
    set `groupId` explicitly.
  - `topics = "${app.kafka.topic}"` – Topic(s) to subscribe to. Property placeholders and SpEL
    (`#{...}`) are allowed.
  - `groupId = "${app.kafka.consumer-group}"` – Overrides `group.id` from the consumer factory (same
    value here; shown so that you know the attribute).
  - Not set, so default: `containerFactory` → the bean named `kafkaListenerContainerFactory`;
    `concurrency` → from the factory (3).
- `private final LedgerService ledgerService;` + constructor – Constructor injection.
- `@KafkaHandler public void onPaymentCompleted(...)`:
  - `@Payload PaymentCompletedEvent event` – The deserialized record value. Spring chooses **this**
    method because the payload's class is `PaymentCompletedEvent`. `@Payload` is optional for the one
    unannotated parameter, but writing it makes the intent clear.
  - `@Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key` – The record key.
    `required = false` because a record can have no key; a required missing header would make the
    call fail.
  - `@Header(KafkaHeaders.RECEIVED_PARTITION) int partition` and `@Header(KafkaHeaders.OFFSET) long offset`
    – Where the record came from. Logging them makes every log line traceable to one exact record.
  - `Acknowledgment acknowledgment` – Injected because the ack mode is manual. (With a non-manual ack
    mode, this parameter is not available.)
  - `ledgerService.recordCompleted(event)` – The business work, in its own transaction.
  - `acknowledgment.acknowledge()` – With `MANUAL_IMMEDIATE`, this commits offset `offset + 1` for this
    partition **now**. It runs only if the service returned normally.
  - If the service throws, the exception leaves the method, the container wraps it in a
    `ListenerExecutionFailedException`, and the `DefaultErrorHandler` retries or dead-letters the record.
    Never catch and swallow exceptions here: the error handler would never see them, and the failed
    event would be silently lost.
- `onPaymentReversed(...)` – The same for `PaymentReversedEvent`.
- `@KafkaHandler(isDefault = true) onUnknownEvent(@Payload Object event, ...)` – Called when the payload
  type matches no other handler. This happens when a new event class (allowed by `TRUSTED_PACKAGES`)
  arrives. We log the class name (no payload, no personal data) and acknowledge, so the partition is not
  blocked. Only **one** handler per class may have `isDefault = true`.

### STEP 6: Annotations used

- `@KafkaListener` – [Chapter 10](10-annotation-reference.md#kafkalistener).
- `@KafkaHandler` – [Chapter 10](10-annotation-reference.md#kafkahandler).
- `@Component` – [Chapter 10](10-annotation-reference.md#component).
- `@Payload`, `@Header` – Spring Messaging annotations: `@Payload` binds the message body, `@Header`
  binds one header by name (attributes `name`/`value`, `required`, `defaultValue`). Explained with
  `@KafkaListener` in Chapter 10.

### STEP 7: Spring internals

1. `KafkaListenerAnnotationBeanPostProcessor` sees `@KafkaListener` on the class. It collects all
   `@KafkaHandler` methods and creates a `MultiMethodKafkaListenerEndpoint`.
2. The container factory creates a `ConcurrentMessageListenerContainer` for the endpoint. Its message
   listener is a `KafkaMessagingMessageListenerAdapter` wrapping a `DelegatingInvocableHandler`.
3. For each record the adapter:
   1. converts the `ConsumerRecord` into a Spring `Message` (payload + headers such as
      `kafka_receivedPartitionId`);
   2. asks the `DelegatingInvocableHandler` for the method whose `@Payload` type matches the payload's
      class (exact type first, then assignable types, then the default handler);
   3. resolves each parameter (`@Header` from the headers, `Acknowledgment` from the container);
   4. invokes the method.
4. `acknowledge()` calls back into the container, which runs `consumer.commitSync({partition: offset+1})`
   on the consumer thread.

### STEP 8: Communication

```text
Kafka ──poll──▶ container thread ──▶ adapter ──▶ PaymentEventListener.onPaymentCompleted
                                                  └─▶ LedgerService.recordCompleted (DB transaction)
                                                  └─▶ Acknowledgment.acknowledge() ──▶ commitSync ──▶ Kafka
```

### STEP 9: Execution flow (happy path, end to end)

```text
1. Producer: POST /api/payment-events/completed → record (key 12345678901) → payments.events-0 offset 0
2. Ledger thread #1 (assigned payments.events-0) polls → ConsumerRecord(offset 0)
3. ErrorHandlingDeserializer → JsonDeserializer: __TypeId__=paymentCompleted → PaymentCompletedEvent
4. DelegatingInvocableHandler → onPaymentCompleted(event, key, 0, 0, ack)
5. LedgerService.recordCompleted → DEBIT + CREDIT + processed_events → COMMIT
6. ack.acknowledge() → commit offset 1 for payments.events-0 (group ledger-service)
7. Next poll
```

### STEP 10: Sample output

```text
INFO  c.b.ledger.listener.PaymentEventListener : Received PaymentCompletedEvent 7c1e5d0a-... key=12345678901 partition=0 offset=0
INFO  c.bank.ledger.service.LedgerService      : Recorded payment PAY-1001 (250.00 NOK) from 12345678901 to 10987654321
DEBUG c.b.ledger.listener.PaymentEventListener : Acknowledged partition=0 offset=0 (new entries written: true)
```

The same event delivered again:

```text
INFO  c.b.ledger.listener.PaymentEventListener : Received PaymentCompletedEvent 7c1e5d0a-... key=12345678901 partition=0 offset=3
INFO  c.bank.ledger.service.LedgerService      : Event 7c1e5d0a-... was already processed; skipping duplicate
DEBUG c.b.ledger.listener.PaymentEventListener : Acknowledged partition=0 offset=3 (new entries written: false)
```

### STEP 11: Testing

`LedgerKafkaIntegrationTest` (section 5.8) sends real records and also checks that an unknown (but
trusted) event type is acknowledged by the default handler.

### STEP 12: Common mistakes and interview questions

- `try { ... } catch (Exception e) { log.error(...); }` inside the listener → no retry, no DLT, data loss.
- Calling `acknowledge()` **before** the database work → at-most-once delivery.
- Two `@KafkaHandler(isDefault = true)` methods in one class → startup error.
- Setting `id` without `groupId` → the consumer joins a group named after the `id`, and offsets of the
  intended group are not used.
- *Method-level vs class-level `@KafkaListener`?* → Method-level: one method per listener, payload type
  fixed by the parameter. Class-level + `@KafkaHandler`: one listener, several methods chosen by payload type.
- *How do you get the key, partition and offset?* → `@Header(KafkaHeaders.RECEIVED_KEY)`,
  `RECEIVED_PARTITION`, `OFFSET`, or accept the whole `ConsumerRecord<K, V>` as the parameter.

---

## 5.8 Example 5.7 – Testing Kafka code: `@EmbeddedKafka`, `KafkaTestUtils` and Awaitility

### STEP 1: The problem

We must prove, automatically and without Docker, that:

- the producer writes the right key, header and JSON;
- the REST layer returns 202, 400 and 503 correctly;
- the ledger books valid events once, skips duplicates, handles reversals;
- invalid and malformed records reach the DLT, and their offsets are committed;
- unknown event types do not block the partition.

### STEP 2: The approach

| Test | Kind | What runs |
|------|------|-----------|
| `PaymentEventControllerTest` | `@WebMvcTest` slice | Controller + exception handler; the publisher is a mock |
| `PaymentEventProducerIntegrationTest` | `@SpringBootTest` + `@EmbeddedKafka` | Whole producer app + a real in-memory Kafka broker |
| `LedgerServiceTest` | Plain JUnit + Mockito | Only `LedgerService`; repositories are mocks |
| `LedgerKafkaIntegrationTest` | `@SpringBootTest` + `@EmbeddedKafka` | Whole ledger app + broker + H2 |

`@EmbeddedKafka` (from `spring-kafka-test`) starts a real Kafka broker **inside the test JVM** on a
random port. With `bootstrapServersProperty = "spring.kafka.bootstrap-servers"` it writes that port into
the Spring property, so the application connects to it automatically.

Because Kafka processing is asynchronous, the consumer tests use **Awaitility**: "wait up to 30 s until
this assertion is true".

### STEP 3: File paths

```text
kafka/payment-event-producer/src/test/java/com/bank/payment/web/PaymentEventControllerTest.java
kafka/payment-event-producer/src/test/java/com/bank/payment/PaymentEventProducerIntegrationTest.java
kafka/ledger-consumer/src/test/java/com/bank/ledger/event/AccountFrozenEvent.java
kafka/ledger-consumer/src/test/java/com/bank/ledger/service/LedgerServiceTest.java
kafka/ledger-consumer/src/test/java/com/bank/ledger/LedgerKafkaIntegrationTest.java
```

### STEP 4: Complete code

**File:** `kafka/payment-event-producer/src/test/java/com/bank/payment/web/PaymentEventControllerTest.java`

```java
package com.bank.payment.web;

import com.bank.payment.dto.PaymentCompletedRequest;
import com.bank.payment.dto.PaymentReversedRequest;
import com.bank.payment.dto.PublishResult;
import com.bank.payment.exception.EventPublishException;
import com.bank.payment.service.PaymentEventPublisher;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.TimeoutException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(PaymentEventController.class)
class PaymentEventControllerTest {

    private static final String COMPLETED_JSON = """
            {"paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321",
             "amount":250.00,"currency":"NOK"}
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PaymentEventPublisher publisher;

    @Test
    void returnsAcceptedWithPublishResult() throws Exception {
        given(publisher.publishCompleted(any(PaymentCompletedRequest.class)))
                .willReturn(new PublishResult("evt-1", "payments.events", 1, 42L, "12345678901"));

        mockMvc.perform(post("/api/payment-events/completed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(COMPLETED_JSON))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.eventId").value("evt-1"))
                .andExpect(jsonPath("$.topic").value("payments.events"))
                .andExpect(jsonPath("$.partition").value(1))
                .andExpect(jsonPath("$.offset").value(42))
                .andExpect(jsonPath("$.key").value("12345678901"));
    }

    @Test
    void rejectsInvalidAccountNumber() throws Exception {
        String body = """
                {"paymentId":"PAY-1001","debtorAccount":"123","creditorAccount":"10987654321",
                 "amount":250.00,"currency":"NOK"}
                """;

        mockMvc.perform(post("/api/payment-events/completed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.fieldErrors.debtorAccount").value("must be exactly 11 digits"));

        verifyNoInteractions(publisher);
    }

    @Test
    void returnsServiceUnavailableWhenKafkaDoesNotConfirm() throws Exception {
        given(publisher.publishReversed(any(PaymentReversedRequest.class)))
                .willThrow(new EventPublishException("Kafka did not confirm event evt-2", new TimeoutException()));
        String body = """
                {"paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321",
                 "amount":250.00,"currency":"NOK","reason":"Customer complaint"}
                """;

        mockMvc.perform(post("/api/payment-events/reversed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("EVENT_PUBLISH_FAILED"))
                .andExpect(jsonPath("$.message").value("The event could not be stored in Kafka. Please retry."));
    }
}
```

**File:** `kafka/payment-event-producer/src/test/java/com/bank/payment/PaymentEventProducerIntegrationTest.java`

```java
package com.bank.payment;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 3, topics = "payments.events",
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class PaymentEventProducerIntegrationTest {

    private static final String TOPIC = "payments.events";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void publishesCompletedEventWithAccountKeyAndTypeHeader() throws Exception {
        String body = """
                {"paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321",
                 "amount":250.00,"currency":"NOK"}
                """;

        mockMvc.perform(post("/api/payment-events/completed")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.topic").value(TOPIC))
                .andExpect(jsonPath("$.key").value("12345678901"))
                .andExpect(jsonPath("$.offset").value(0))
                .andExpect(jsonPath("$.eventId").isNotEmpty());

        Map<String, Object> consumerConfig = new HashMap<>();
        consumerConfig.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        consumerConfig.put(ConsumerConfig.GROUP_ID_CONFIG, "producer-integration-test");
        consumerConfig.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                consumerConfig, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            embeddedKafka.consumeFromAnEmbeddedTopic(consumer, TOPIC);
            ConsumerRecord<String, String> record =
                    KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(10));
            System.out.println("Kafka record value: " + record.value());

            assertThat(record.key()).isEqualTo("12345678901");
            Header typeHeader = record.headers().lastHeader("__TypeId__");
            assertThat(typeHeader).isNotNull();
            assertThat(new String(typeHeader.value(), StandardCharsets.UTF_8)).isEqualTo("paymentCompleted");
            assertThat(record.value())
                    .contains("\"eventId\":")
                    .contains("\"paymentId\":\"PAY-1001\"")
                    .contains("\"amount\":250.00")
                    .contains("\"currency\":\"NOK\"");
        }
    }
}
```

**File:** `kafka/ledger-consumer/src/test/java/com/bank/ledger/event/AccountFrozenEvent.java`

```java
package com.bank.ledger.event;

public record AccountFrozenEvent(String accountNumber, String reason) {
}
```

**File:** `kafka/ledger-consumer/src/test/java/com/bank/ledger/service/LedgerServiceTest.java`

```java
package com.bank.ledger.service;

import com.bank.ledger.domain.EntryType;
import com.bank.ledger.domain.LedgerEntry;
import com.bank.ledger.domain.ProcessedEvent;
import com.bank.ledger.event.PaymentCompletedEvent;
import com.bank.ledger.event.PaymentReversedEvent;
import com.bank.ledger.exception.InvalidEventException;
import com.bank.ledger.repository.LedgerEntryRepository;
import com.bank.ledger.repository.ProcessedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class LedgerServiceTest {

    @Mock
    private LedgerEntryRepository ledgerEntryRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    private LedgerService ledgerService;

    @BeforeEach
    void setUp() {
        ledgerService = new LedgerService(ledgerEntryRepository, processedEventRepository);
    }

    @Test
    void recordCompletedWritesDebitCreditAndProcessedEvent() {
        PaymentCompletedEvent event = new PaymentCompletedEvent("evt-1", "PAY-1", "12345678901",
                "10987654321", new BigDecimal("250.5"), "NOK", Instant.parse("2026-01-15T10:00:00Z"));
        given(processedEventRepository.existsById("evt-1")).willReturn(false);

        boolean recorded = ledgerService.recordCompleted(event);

        assertThat(recorded).isTrue();
        ArgumentCaptor<LedgerEntry> entries = ArgumentCaptor.forClass(LedgerEntry.class);
        verify(ledgerEntryRepository, times(2)).save(entries.capture());
        List<LedgerEntry> saved = entries.getAllValues();
        assertThat(saved.get(0).getAccountNumber()).isEqualTo("12345678901");
        assertThat(saved.get(0).getEntryType()).isEqualTo(EntryType.DEBIT);
        assertThat(saved.get(0).getAmount()).isEqualTo(new BigDecimal("250.50"));
        assertThat(saved.get(0).getDescription()).isEqualTo("Payment PAY-1");
        assertThat(saved.get(1).getAccountNumber()).isEqualTo("10987654321");
        assertThat(saved.get(1).getEntryType()).isEqualTo(EntryType.CREDIT);

        ArgumentCaptor<ProcessedEvent> processed = ArgumentCaptor.forClass(ProcessedEvent.class);
        verify(processedEventRepository).save(processed.capture());
        assertThat(processed.getValue().getEventId()).isEqualTo("evt-1");
        assertThat(processed.getValue().getEventType()).isEqualTo("PAYMENT_COMPLETED");
    }

    @Test
    void recordCompletedSkipsDuplicateEvent() {
        PaymentCompletedEvent event = new PaymentCompletedEvent("evt-1", "PAY-1", "12345678901",
                "10987654321", new BigDecimal("250.00"), "NOK", Instant.now());
        given(processedEventRepository.existsById("evt-1")).willReturn(true);

        boolean recorded = ledgerService.recordCompleted(event);

        assertThat(recorded).isFalse();
        verify(ledgerEntryRepository, never()).save(any());
        verify(processedEventRepository, never()).save(any());
    }

    @Test
    void recordCompletedRejectsNonPositiveAmount() {
        PaymentCompletedEvent event = new PaymentCompletedEvent("evt-2", "PAY-2", "12345678901",
                "10987654321", new BigDecimal("-10.00"), "NOK", Instant.now());

        assertThatThrownBy(() -> ledgerService.recordCompleted(event))
                .isInstanceOf(InvalidEventException.class)
                .hasMessage("amount must be greater than zero");

        verifyNoInteractions(ledgerEntryRepository, processedEventRepository);
    }

    @Test
    void recordReversedSwapsEntryDirections() {
        PaymentReversedEvent event = new PaymentReversedEvent("evt-3", "PAY-1", "12345678901",
                "10987654321", new BigDecimal("250.00"), "NOK", "Customer complaint", Instant.now());
        given(processedEventRepository.existsById("evt-3")).willReturn(false);

        boolean recorded = ledgerService.recordReversed(event);

        assertThat(recorded).isTrue();
        ArgumentCaptor<LedgerEntry> entries = ArgumentCaptor.forClass(LedgerEntry.class);
        verify(ledgerEntryRepository, times(2)).save(entries.capture());
        List<LedgerEntry> saved = entries.getAllValues();
        assertThat(saved.get(0).getAccountNumber()).isEqualTo("12345678901");
        assertThat(saved.get(0).getEntryType()).isEqualTo(EntryType.CREDIT);
        assertThat(saved.get(0).getDescription()).isEqualTo("Reversal: Customer complaint");
        assertThat(saved.get(1).getAccountNumber()).isEqualTo("10987654321");
        assertThat(saved.get(1).getEntryType()).isEqualTo(EntryType.DEBIT);
    }
}
```

**File:** `kafka/ledger-consumer/src/test/java/com/bank/ledger/LedgerKafkaIntegrationTest.java`

```java
package com.bank.ledger;

import com.bank.ledger.domain.EntryType;
import com.bank.ledger.domain.LedgerEntry;
import com.bank.ledger.event.AccountFrozenEvent;
import com.bank.ledger.event.PaymentCompletedEvent;
import com.bank.ledger.event.PaymentReversedEvent;
import com.bank.ledger.repository.LedgerEntryRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"payments.events", "payments.events.DLT"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@TestPropertySource(properties = "app.kafka.retry-interval=100ms")
class LedgerKafkaIntegrationTest {

    private static final String TOPIC = "payments.events";
    private static final String DEAD_LETTER_TOPIC = "payments.events.DLT";
    private static final String GROUP = "ledger-service";
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final String TYPE_MAPPINGS =
            "paymentCompleted:com.bank.ledger.event.PaymentCompletedEvent,"
                    + "paymentReversed:com.bank.ledger.event.PaymentReversedEvent";

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Autowired
    private KafkaListenerEndpointRegistry registry;

    @Autowired
    private LedgerEntryRepository ledgerEntryRepository;

    private DefaultKafkaProducerFactory<String, Object> eventProducerFactory;
    private DefaultKafkaProducerFactory<String, String> rawProducerFactory;
    private KafkaTemplate<String, Object> eventTemplate;
    private KafkaTemplate<String, String> rawTemplate;

    @BeforeEach
    void setUp() {
        MessageListenerContainer container = registry.getListenerContainer("ledgerPaymentEvents");
        ContainerTestUtils.waitForAssignment(container, 3);

        Map<String, Object> eventConfig = new HashMap<>();
        eventConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        eventConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        eventConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        eventConfig.put(JsonSerializer.TYPE_MAPPINGS, TYPE_MAPPINGS);
        eventProducerFactory = new DefaultKafkaProducerFactory<>(eventConfig);
        eventTemplate = new KafkaTemplate<>(eventProducerFactory);

        Map<String, Object> rawConfig = new HashMap<>();
        rawConfig.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        rawConfig.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        rawConfig.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        rawProducerFactory = new DefaultKafkaProducerFactory<>(rawConfig);
        rawTemplate = new KafkaTemplate<>(rawProducerFactory);
    }

    @AfterEach
    void tearDown() {
        eventProducerFactory.destroy();
        rawProducerFactory.destroy();
    }

    @Test
    void completedEventCreatesDebitAndCreditEntries() throws Exception {
        PaymentCompletedEvent event = completed("PAY-IT-1", "11111111111", "22222222222", "125.50");

        eventTemplate.send(TOPIC, event.debtorAccount(), event).get(10, TimeUnit.SECONDS);

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(ledgerEntryRepository.countByPaymentId("PAY-IT-1")).isEqualTo(2));
        List<LedgerEntry> debtorEntries = ledgerEntryRepository.findByAccountNumberOrderByIdAsc("11111111111");
        assertThat(debtorEntries).hasSize(1);
        assertThat(debtorEntries.get(0).getEntryType()).isEqualTo(EntryType.DEBIT);
        assertThat(debtorEntries.get(0).getAmount()).isEqualByComparingTo("125.50");
        assertThat(debtorEntries.get(0).getDescription()).isEqualTo("Payment PAY-IT-1");
        List<LedgerEntry> creditorEntries = ledgerEntryRepository.findByAccountNumberOrderByIdAsc("22222222222");
        assertThat(creditorEntries).hasSize(1);
        assertThat(creditorEntries.get(0).getEntryType()).isEqualTo(EntryType.CREDIT);
    }

    @Test
    void duplicateEventIsRecordedOnlyOnce() throws Exception {
        PaymentCompletedEvent event = completed("PAY-IT-2", "33333333333", "30000000003", "75.00");
        PaymentCompletedEvent marker = completed("PAY-IT-2-MARKER", "33333333333", "30000000003", "1.00");

        eventTemplate.send(TOPIC, event.debtorAccount(), event).get(10, TimeUnit.SECONDS);
        eventTemplate.send(TOPIC, event.debtorAccount(), event).get(10, TimeUnit.SECONDS);
        eventTemplate.send(TOPIC, marker.debtorAccount(), marker).get(10, TimeUnit.SECONDS);

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(ledgerEntryRepository.countByPaymentId("PAY-IT-2-MARKER")).isEqualTo(2));
        assertThat(ledgerEntryRepository.countByPaymentId("PAY-IT-2")).isEqualTo(2);
    }

    @Test
    void reversedEventCreatesOppositeEntries() throws Exception {
        PaymentReversedEvent event = new PaymentReversedEvent(UUID.randomUUID().toString(), "PAY-IT-3",
                "66666666666", "77777777777", new BigDecimal("40.00"), "NOK", "Customer complaint", Instant.now());

        eventTemplate.send(TOPIC, event.debtorAccount(), event).get(10, TimeUnit.SECONDS);

        await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(ledgerEntryRepository.countByPaymentId("PAY-IT-3")).isEqualTo(2));
        LedgerEntry debtorEntry = ledgerEntryRepository.findByAccountNumberOrderByIdAsc("66666666666").get(0);
        assertThat(debtorEntry.getEntryType()).isEqualTo(EntryType.CREDIT);
        assertThat(debtorEntry.getDescription()).isEqualTo("Reversal: Customer complaint");
        LedgerEntry creditorEntry = ledgerEntryRepository.findByAccountNumberOrderByIdAsc("77777777777").get(0);
        assertThat(creditorEntry.getEntryType()).isEqualTo(EntryType.DEBIT);
    }

    @Test
    void invalidEventGoesToDeadLetterTopicAndOffsetIsCommitted() throws Exception {
        PaymentCompletedEvent event = completed("PAY-IT-4", "44444444444", "40000000004", "-10.00");

        SendResult<String, Object> sent = eventTemplate.send(TOPIC, event.debtorAccount(), event)
                .get(10, TimeUnit.SECONDS);
        RecordMetadata metadata = sent.getRecordMetadata();

        ConsumerRecord<String, String> deadLetter = awaitDeadLetter("44444444444");
        System.out.println("Dead-letter value: " + deadLetter.value());
        System.out.println("Dead-letter exception classes: " + exceptionClasses(deadLetter));
        assertThat(deadLetter.partition()).isEqualTo(metadata.partition());
        assertThat(deadLetter.value()).contains("\"amount\":-10.00");
        assertThat(headerText(deadLetter, "kafka_dlt-original-topic")).isEqualTo(TOPIC);
        assertThat(exceptionClasses(deadLetter)).contains("InvalidEventException");
        assertThat(ledgerEntryRepository.countByPaymentId("PAY-IT-4")).isZero();
        awaitCommittedPast(metadata.partition(), metadata.offset());
    }

    @Test
    void malformedJsonGoesToDeadLetterTopicUnchanged() throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, "55555555555", "this is not json");
        record.headers().add("__TypeId__", "paymentCompleted".getBytes(StandardCharsets.UTF_8));

        SendResult<String, String> sent = rawTemplate.send(record).get(10, TimeUnit.SECONDS);
        RecordMetadata metadata = sent.getRecordMetadata();

        ConsumerRecord<String, String> deadLetter = awaitDeadLetter("55555555555");
        System.out.println("Dead-letter exception classes: " + exceptionClasses(deadLetter));
        assertThat(deadLetter.value()).isEqualTo("this is not json");
        assertThat(exceptionClasses(deadLetter)).contains("DeserializationException");
        awaitCommittedPast(metadata.partition(), metadata.offset());
    }

    @Test
    void unknownTrustedEventTypeIsAcknowledgedBySkipping() throws Exception {
        AccountFrozenEvent event = new AccountFrozenEvent("88888888888", "Fraud investigation");

        SendResult<String, Object> sent = eventTemplate.send(TOPIC, event.accountNumber(), event)
                .get(10, TimeUnit.SECONDS);
        RecordMetadata metadata = sent.getRecordMetadata();

        awaitCommittedPast(metadata.partition(), metadata.offset());
        assertThat(readAllDeadLetters()).extracting(ConsumerRecord::key).doesNotContain("88888888888");
    }

    private static PaymentCompletedEvent completed(String paymentId, String debtor, String creditor, String amount) {
        return new PaymentCompletedEvent(UUID.randomUUID().toString(), paymentId, debtor, creditor,
                new BigDecimal(amount), "NOK", Instant.now());
    }

    private ConsumerRecord<String, String> awaitDeadLetter(String key) {
        return await().atMost(TIMEOUT)
                .until(() -> readAllDeadLetters().stream()
                        .filter(record -> key.equals(record.key()))
                        .findFirst(), Optional::isPresent)
                .orElseThrow();
    }

    private List<ConsumerRecord<String, String>> readAllDeadLetters() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        List<TopicPartition> partitions = IntStream.range(0, 3)
                .mapToObj(partition -> new TopicPartition(DEAD_LETTER_TOPIC, partition))
                .toList();
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                config, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (partitions.stream().anyMatch(tp -> consumer.position(tp) < endOffsets.get(tp))) {
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Could not read the dead-letter topic within " + TIMEOUT);
                }
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
        }
        return records;
    }

    private void awaitCommittedPast(int partition, long offset) {
        await().atMost(TIMEOUT).untilAsserted(() -> {
            OffsetAndMetadata committed = KafkaTestUtils.getCurrentOffset(
                    embeddedKafka.getBrokersAsString(), GROUP, TOPIC, partition);
            assertThat(committed).isNotNull();
            assertThat(committed.offset()).isGreaterThan(offset);
        });
    }

    private static String headerText(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static String exceptionClasses(ConsumerRecord<String, String> record) {
        return headerText(record, "kafka_dlt-exception-fqcn") + " / "
                + headerText(record, "kafka_dlt-exception-cause-fqcn");
    }
}
```

### STEP 5: Line-by-line explanation

#### `PaymentEventControllerTest`

- `@WebMvcTest(PaymentEventController.class)` – Starts only the web layer for this controller (plus
  `@RestControllerAdvice` classes). `KafkaProducerConfig` is **not** loaded: test slices skip scanned
  `@Configuration` classes, and Kafka auto-configuration is not part of the web slice. No broker needed.
- `@MockitoBean private PaymentEventPublisher publisher;` – Puts a Mockito mock into the Spring context
  in place of the real publisher.
- `given(...).willReturn(new PublishResult(...))` – The mock's answer. The test checks the JSON that
  the controller writes.
- `rejectsInvalidAccountNumber` – `"123"` fails `@Pattern`. `verifyNoInteractions(publisher)` proves that
  invalid requests never reach Kafka.
- `returnsServiceUnavailableWhenKafkaDoesNotConfirm` – The mock throws `EventPublishException`; the
  handler turns it into `503 EVENT_PUBLISH_FAILED`.

#### `PaymentEventProducerIntegrationTest`

- `@SpringBootTest` – The full application context, including `KafkaProducerConfig`.
- `@AutoConfigureMockMvc` – Lets us call the real controller through `MockMvc` (no HTTP port).
- `@EmbeddedKafka(partitions = 3, topics = "payments.events", bootstrapServersProperty = "spring.kafka.bootstrap-servers")`
  – Starts a broker, creates the topic with 3 partitions and sets `spring.kafka.bootstrap-servers` to
  the broker's address **before** the application context starts.
- `@Autowired private EmbeddedKafkaBroker embeddedKafka;` – The broker object is a bean; it gives us
  `getBrokersAsString()` and helper methods.
- `.andExpect(jsonPath("$.offset").value(0))` – This is the first record of this topic in a fresh
  broker, so its offset is 0 (whatever partition the key hashed to).
- `consumerConfig` – A test consumer reading raw **strings**, so we see exactly what is on the wire.
- `new DefaultKafkaConsumerFactory<>(config, new StringDeserializer(), new StringDeserializer()).createConsumer()`
  – Creates a plain `KafkaConsumer`. `try (...)` closes it at the end.
- `embeddedKafka.consumeFromAnEmbeddedTopic(consumer, TOPIC)` – Subscribes and waits until partitions
  are assigned.
- `KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(10))` – Polls until a record of
  the topic arrives, or fails after 10 s.
- `System.out.println(...)` – Prints the raw JSON so you can see it in the test output (shown below).
- Assertions: key = debtor account; header `__TypeId__` = `paymentCompleted` (the token, not the class
  name); the JSON contains the business fields. `"amount":250.00` proves that `BigDecimal` kept its scale.

#### `AccountFrozenEvent` (test only)

- A record in the **trusted** package that has no `@KafkaHandler` method. Because it lives in
  `src/test/java`, it exists only in tests. It simulates "the producer team added a new event type".

#### `LedgerServiceTest`

- `@ExtendWith(MockitoExtension.class)` + `@Mock` – Plain unit test; no Spring, no database. Runs in
  milliseconds.
- `new BigDecimal("250.5")` → saved amount `250.50`: proves the `setScale(2)` normalization.
- `ArgumentCaptor<LedgerEntry>` – Captures the objects passed to `save(...)` so we can inspect them.
  `getAllValues()` returns them in call order: debit first, credit second.
- `recordCompletedSkipsDuplicateEvent` – `existsById` returns `true` → nothing saved.
- `recordCompletedRejectsNonPositiveAmount` – Expects `InvalidEventException` with the exact message,
  and `verifyNoInteractions` proves validation happens **before** any database access.
- `recordReversedSwapsEntryDirections` – Debtor gets CREDIT, creditor DEBIT.

#### `LedgerKafkaIntegrationTest`

- `@EmbeddedKafka(... topics = {"payments.events", "payments.events.DLT"} ...)` – Both topics, 3
  partitions each.
- `@TestPropertySource(properties = "app.kafka.retry-interval=100ms")` – Overrides one property only
  for this test class, so retries are fast.
- `@BeforeEach setUp()`:
  - `registry.getListenerContainer("ledgerPaymentEvents")` – Finds our listener container by its `id`.
  - `ContainerTestUtils.waitForAssignment(container, 3)` – Waits until the 3 consumer threads own the
    3 partitions. Without this, a record could be sent before the consumers have joined; it would still
    be read (`earliest`), but tests that measure timing would be flaky.
  - `eventTemplate` – A producer with the same type mappings as the real producer, but using the
    consumer's classes. It plays the role of payment-event-producer.
  - `rawTemplate` – A producer with `StringSerializer` for the value, used to send broken JSON.
- `@AfterEach tearDown()` – `destroy()` closes the test producers.
- `completedEventCreatesDebitAndCreditEntries`:
  - `.get(10, TimeUnit.SECONDS)` – Make sure the record is in Kafka before waiting.
  - `await().atMost(TIMEOUT).untilAsserted(() -> ...)` – Repeats the assertion (every 100 ms by
    default) until it passes or 30 s pass.
  - `isEqualByComparingTo("125.50")` – Compares `BigDecimal` values ignoring scale.
- `duplicateEventIsRecordedOnlyOnce` – Sends the same event (same `eventId`) twice, then a **marker**
  event with the same key. Same key → same partition → processed in order. When the marker's rows exist,
  both copies have definitely been processed, so we can safely check "still exactly 2 rows". (Waiting
  for "2 rows" alone would pass even before the duplicate arrived.)
- `reversedEventCreatesOppositeEntries` – The reversal direction through real Kafka.
- `invalidEventGoesToDeadLetterTopicAndOffsetIsCommitted`:
  - `sent.getRecordMetadata()` – Where the bad record was stored.
  - `awaitDeadLetter("44444444444")` – Waits until the DLT contains a record with this key.
  - `deadLetter.partition() == metadata.partition()` – The recoverer keeps the partition number.
  - `deadLetter.value()` contains `"amount":-10.00` – The DLT holds the full event, so support staff can
    see it, fix it and replay it.
  - `kafka_dlt-original-topic` header = `payments.events`.
  - `exceptionClasses(...)` contains `InvalidEventException`.
  - No ledger rows for `PAY-IT-4`.
  - `awaitCommittedPast(...)` – The group's committed offset moved **past** the bad record:
    `setCommitRecovered(true)` works and the partition is not blocked.
- `malformedJsonGoesToDeadLetterTopicUnchanged` – A record with a valid type header but a body that is
  not JSON. `ErrorHandlingDeserializer` catches the parse failure; the recoverer publishes the
  **original bytes**, so the DLT value is exactly `this is not json`.
- `unknownTrustedEventTypeIsAcknowledgedBySkipping` – `AccountFrozenEvent` has no mapping token, so
  `JsonSerializer` writes its class name in `__TypeId__`. The consumer trusts the package, creates the
  object and calls the **default** handler, which acknowledges. We prove the offset was committed and
  that the record did **not** go to the DLT.
- `awaitDeadLetter(String key)` – `await().until(supplier, predicate)` repeats `readAllDeadLetters()`
  until a record with the key is present, then returns it.
- `readAllDeadLetters()` – Reads the whole DLT **without a consumer group**:
  `assign(partitions)` (we choose the partitions ourselves, no group join), `seekToBeginning`, then
  poll until the position of every partition reaches its `endOffsets`. This is deterministic: it
  returns as soon as everything currently in the topic is read.
- `awaitCommittedPast(partition, offset)` – `KafkaTestUtils.getCurrentOffset(brokers, group, topic, partition)`
  asks the broker for the group's committed offset. A committed offset is "the **next** record to read",
  so `committed > offset` means the record at `offset` was finished.
- `exceptionClasses(...)` – Combines the `kafka_dlt-exception-fqcn` and
  `kafka_dlt-exception-cause-fqcn` headers. The listener's exception reaches the recoverer wrapped in
  `ListenerExecutionFailedException`, so the real class may be in either header. For a
  deserialization failure, both headers show `DeserializationException` (there is no listener wrapper,
  because the listener was never called).

### STEP 6: Annotations used

- `@SpringBootTest` – [Chapter 10](10-annotation-reference.md#springboottest).
- `@MockitoBean` – [Chapter 10](10-annotation-reference.md#mockitobean-the-modern-replacement-for-mockbean).
- `@Test` – [Chapter 10](10-annotation-reference.md#test).
- `@EmbeddedKafka` – From `spring-kafka-test`. Main attributes: `partitions` (per topic, default 2),
  `topics`, `count` (number of brokers, default 1), `brokerProperties`, `bootstrapServersProperty`
  (which Spring property receives the address; default `spring.embedded.kafka.brokers`), `kraft`.
- `@WebMvcTest`, `@AutoConfigureMockMvc`, `@TestPropertySource`, `@BeforeEach`, `@AfterEach`,
  `@ExtendWith`, `@Mock` – Standard Spring Test / JUnit 5 / Mockito annotations used as in Chapters 2–4.

### STEP 7: Spring internals

1. The Spring Test framework sees `@EmbeddedKafka` and its `ContextCustomizer` starts an
   `EmbeddedKafkaKraftBroker` before the context is built, registers it as a bean and adds the
   bootstrap property to the environment.
2. The context is **cached** between test classes with the same configuration, so the broker and the
   app start only once per configuration.
3. In the ledger test, the listener containers start with the context; `waitForAssignment` checks the
   containers' assigned partitions.
4. When the test JVM ends (or the context is closed), the broker is stopped and its temporary log
   directories are deleted.

### STEP 8: Communication in the tests

```text
Producer test:  MockMvc ─▶ Controller ─▶ Publisher ─▶ KafkaTemplate ─▶ EmbeddedKafka ─▶ test consumer (strings)
Ledger test:    test KafkaTemplate ─▶ EmbeddedKafka ─▶ PaymentEventListener ─▶ LedgerService ─▶ H2
                                                         └─(failure)─▶ DLT ─▶ readAllDeadLetters()
                test ─▶ KafkaTestUtils.getCurrentOffset ─▶ broker (group ledger-service)
```

### STEP 9: Execution flow of the DLT test

```text
send(-10.00, key 44444444444) → payments.events-p @ n
listener → LedgerService.validate → InvalidEventException
DefaultErrorHandler → not retryable → DeadLetterPublishingRecoverer → payments.events.DLT-p
commitRecovered → committed offset for (ledger-service, payments.events-p) = n+1
test: awaitDeadLetter finds the key → assertions → awaitCommittedPast(p, n) passes
```

### STEP 10: Run the tests and expected output

```bash
cd code/kafka/payment-event-producer
mvn test
```

```text
Kafka record value: {"eventId":"0b8f6f5e-...","paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK","occurredAt":1768471200.123456789}
...
[INFO] Tests run: 1, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.PaymentEventProducerIntegrationTest
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.payment.web.PaymentEventControllerTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

Notice `"occurredAt":1768471200.123456789`: Spring Kafka's `JsonSerializer` uses its own `ObjectMapper`
(not Spring Boot's), which writes `Instant` as **seconds since 1970** with a fraction. The consumer's
`JsonDeserializer` reads that format back without any configuration. If other teams read the topic, you
can agree on ISO-8601 text instead by giving the serializer an `ObjectMapper` with
`WRITE_DATES_AS_TIMESTAMPS` disabled.

```bash
cd ../ledger-consumer
mvn test
```

```text
WARN  c.b.ledger.listener.PaymentEventListener : Skipping unsupported event type com.bank.ledger.event.AccountFrozenEvent at partition=... offset=...
Dead-letter value: {"eventId":"...","paymentId":"PAY-IT-4","debtorAccount":"44444444444","creditorAccount":"40000000004","amount":-10.00,"currency":"NOK","occurredAt":...}
Dead-letter exception classes: org.springframework.kafka.listener.ListenerExecutionFailedException / com.bank.ledger.exception.InvalidEventException
Dead-letter exception classes: org.springframework.kafka.support.serializer.DeserializationException / org.springframework.kafka.support.serializer.DeserializationException
...
[INFO] Tests run: 6, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.ledger.LedgerKafkaIntegrationTest
[INFO] Tests run: 4, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.ledger.service.LedgerServiceTest
[INFO] Tests run: 10, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

The test order and log lines can differ between runs. The ledger integration test takes some seconds
because of the broker start and the group joins.

### STEP 11: How to test more

- Stop the broker in the middle of a test (`embeddedKafka.destroy()` in a dedicated test class) to see
  the producer's 503 path for real.
- Throw a `RuntimeException` from a test double of `LedgerService` and check the
  `Delivery attempt N failed` log lines: 1 attempt + 3 retries before the DLT.
- For the most realistic tests, use **Testcontainers** with the `apache/kafka` image; the test code
  stays almost the same.

### STEP 12: Common mistakes and interview questions

- Asserting immediately after `send()` in a consumer test → flaky. Always wait with Awaitility (or a
  latch), never `Thread.sleep(5000)`.
- Reusing the same keys or IDs in several tests that share one context → tests influence each other.
  Use distinct accounts and payment IDs per test (as here).
- Forgetting `bootstrapServersProperty` → the application tries `localhost:9092` while the embedded
  broker runs on a random port.
- *How do you test a Kafka consumer?* → Unit-test the business logic with mocks; integration-test
  the listener with an embedded broker or Testcontainers; assert the database state and the DLT.
- *How do you test that a duplicate is ignored?* → Send it twice, then a marker on the same partition,
  and check after the marker is processed.

---

## 5.9 Run everything end to end

### Step 1 – Start Kafka

```bash
cd code/kafka
docker compose up -d
docker compose ps
```

```text
NAME         IMAGE               STATUS                   PORTS
bank-kafka   apache/kafka:3.9.0  Up 20 seconds            127.0.0.1:9092->9092/tcp
```

### Step 2 – Start the ledger consumer (terminal 1)

```bash
cd code/kafka/ledger-consumer
mvn spring-boot:run
```

Wait for `partitions assigned: [payments.events-0]` (and -1, -2). The consumer created both topics.

### Step 3 – Start the producer (terminal 2)

```bash
cd code/kafka/payment-event-producer
mvn spring-boot:run
```

### Step 4 – Publish a completed payment (terminal 3)

```bash
curl -s -X POST http://localhost:8082/api/payment-events/completed \
  -H "Content-Type: application/json" \
  -d '{"paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK"}'
```

```json
{"eventId":"7c1e5d0a-2f0b-4a8e-9a57-3b1f6f3f6c11","topic":"payments.events","partition":0,"offset":0,"key":"12345678901"}
```

Ledger log (terminal 1):

```text
INFO  c.b.ledger.listener.PaymentEventListener : Received PaymentCompletedEvent 7c1e5d0a-... key=12345678901 partition=0 offset=0
INFO  c.bank.ledger.service.LedgerService      : Recorded payment PAY-1001 (250.00 NOK) from 12345678901 to 10987654321
```

### Step 5 – Reverse it

```bash
curl -s -X POST http://localhost:8082/api/payment-events/reversed \
  -H "Content-Type: application/json" \
  -d '{"paymentId":"PAY-1001","debtorAccount":"12345678901","creditorAccount":"10987654321","amount":250.00,"currency":"NOK","reason":"Customer complaint"}'
```

The response shows the **same partition** as before (same key), with the next offset.

### Step 6 – Read the ledger

```bash
curl -s http://localhost:8083/api/ledger/12345678901
```

```json
[
  {"id":1,"eventId":"7c1e5d0a-...","paymentId":"PAY-1001","accountNumber":"12345678901","entryType":"DEBIT","amount":250.00,"currency":"NOK","description":"Payment PAY-1001","occurredAt":"2026-01-15T10:00:00.123456Z","recordedAt":"2026-01-15T10:00:00.181234Z"},
  {"id":3,"eventId":"5d2b...","paymentId":"PAY-1001","accountNumber":"12345678901","entryType":"CREDIT","amount":250.00,"currency":"NOK","description":"Reversal: Customer complaint","occurredAt":"2026-01-15T10:01:00.456789Z","recordedAt":"2026-01-15T10:01:00.501234Z"}
]
```

(Pretty-printed here; the service returns one line.) IDs 2 and 4 belong to the creditor account.

### Step 7 – Send an invalid event and inspect the DLT

```bash
curl -s -X POST http://localhost:8082/api/payment-events/completed \
  -H "Content-Type: application/json" \
  -d '{"paymentId":"PAY-BAD-1","debtorAccount":"44444444444","creditorAccount":"10987654321","amount":-10.00,"currency":"NOK"}'
```

The producer answers `202` (it does not check the sign, on purpose). The ledger rejects the event:

```text
ERROR o.s.k.l.DeadLetterPublishingRecoverer ... (or a WARN/ERROR line from the error handler)
```

Read the DLT with the Kafka command-line tools inside the container:

```bash
docker exec -it bank-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic payments.events.DLT --from-beginning \
  --property print.key=true --property print.headers=true \
  --timeout-ms 10000
```

```text
__TypeId__:com.bank.ledger.event.PaymentCompletedEvent,kafka_dlt-exception-fqcn:org.springframework.kafka.listener.ListenerExecutionFailedException,kafka_dlt-exception-cause-fqcn:com.bank.ledger.exception.InvalidEventException,kafka_dlt-exception-message:...amount must be greater than zero,kafka_dlt-original-topic:payments.events,...	44444444444	{"eventId":"...","paymentId":"PAY-BAD-1",...,"amount":-10.00,...}
```

Some header values (such as the original partition and offset) are binary numbers and print as
unreadable characters; that is normal. The exact header list depends on the Spring Kafka version.

### Step 8 – Look at the consumer group

```bash
docker exec -it bank-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group ledger-service
```

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID ...
ledger-service  payments.events 0          2               2               0    consumer-ledger-service-1-...
ledger-service  payments.events 1          0               0               0    consumer-ledger-service-2-...
ledger-service  payments.events 2          1               1               0    consumer-ledger-service-3-...
```

`LAG` = how many records the group has not processed yet. Zero means "up to date". Lag that keeps
growing is the most important Kafka alarm.

### Step 9 – Watch a rebalance

Start a **second** ledger instance on another port (terminal 4):

```bash
cd code/kafka/ledger-consumer
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8093
```

Both instances log `partitions revoked` / `partitions assigned`. Each instance runs 3 threads, so 6
consumers share 3 partitions: 3 threads get one partition each and 3 stay **idle**. Stop the second
instance (Ctrl+C) and the first one gets all partitions back. (Each instance has its own in-memory H2
database, so in this demo the ledger rows are split between them; a real deployment uses one shared
database.)

> **PowerShell:** use `curl.exe` and the hints from the README for quoting JSON.

### Step 10 – Stop

```bash
cd code/kafka
docker compose down
```

---

## 5.10 Running on Amazon MSK with IAM authentication

### STEP 1: The problem

In AWS, the same applications must connect to **Amazon MSK** (Managed Streaming for Apache Kafka). MSK
clusters should use **IAM authentication**: no Kafka passwords to store, access controlled by IAM
policies, and every connection tied to an AWS role.

### STEP 2: The approach

- Add a Spring **profile** `msk` with an `application-msk.yml` in each project.
- The profile sets `spring.kafka.properties.*` – and both our factories start from
  `kafkaProperties.getProperties()`, so the security settings reach the producer, the consumer, the DLT
  producer and `KafkaAdmin` without code changes.
- `aws-msk-iam-auth` (already a `runtime` dependency) signs the connection with the AWS credentials of
  the application's role.

### STEP 3: File paths

```text
kafka/payment-event-producer/src/main/resources/application-msk.yml
kafka/ledger-consumer/src/main/resources/application-msk.yml
```

### STEP 4: Complete code

**File:** `kafka/payment-event-producer/src/main/resources/application-msk.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: ${MSK_BOOTSTRAP_SERVERS}
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: AWS_MSK_IAM
      sasl.jaas.config: software.amazon.msk.auth.iam.IAMLoginModule required;
      sasl.client.callback.handler.class: software.amazon.msk.auth.iam.IAMClientCallbackHandler

app:
  kafka:
    replicas: 3
```

**File:** `kafka/ledger-consumer/src/main/resources/application-msk.yml`

```yaml
spring:
  kafka:
    bootstrap-servers: ${MSK_BOOTSTRAP_SERVERS}
    properties:
      security.protocol: SASL_SSL
      sasl.mechanism: AWS_MSK_IAM
      sasl.jaas.config: software.amazon.msk.auth.iam.IAMLoginModule required;
      sasl.client.callback.handler.class: software.amazon.msk.auth.iam.IAMClientCallbackHandler

app:
  kafka:
    replicas: 3
```

IAM policy for the **producer** role (example account `111122223333`, cluster `bank-msk`, Region
`eu-west-1`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ConnectToCluster",
      "Effect": "Allow",
      "Action": ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"],
      "Resource": "arn:aws:kafka:eu-west-1:111122223333:cluster/bank-msk/*"
    },
    {
      "Sid": "WritePaymentEvents",
      "Effect": "Allow",
      "Action": [
        "kafka-cluster:DescribeTopic",
        "kafka-cluster:CreateTopic",
        "kafka-cluster:WriteData"
      ],
      "Resource": "arn:aws:kafka:eu-west-1:111122223333:topic/bank-msk/*/payments.events"
    }
  ]
}
```

IAM policy for the **ledger** role:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ConnectToCluster",
      "Effect": "Allow",
      "Action": ["kafka-cluster:Connect", "kafka-cluster:DescribeCluster"],
      "Resource": "arn:aws:kafka:eu-west-1:111122223333:cluster/bank-msk/*"
    },
    {
      "Sid": "ReadPaymentEvents",
      "Effect": "Allow",
      "Action": ["kafka-cluster:DescribeTopic", "kafka-cluster:CreateTopic", "kafka-cluster:ReadData"],
      "Resource": "arn:aws:kafka:eu-west-1:111122223333:topic/bank-msk/*/payments.events"
    },
    {
      "Sid": "WriteDeadLetters",
      "Effect": "Allow",
      "Action": ["kafka-cluster:DescribeTopic", "kafka-cluster:CreateTopic", "kafka-cluster:WriteData"],
      "Resource": "arn:aws:kafka:eu-west-1:111122223333:topic/bank-msk/*/payments.events.DLT"
    },
    {
      "Sid": "UseConsumerGroup",
      "Effect": "Allow",
      "Action": ["kafka-cluster:AlterGroup", "kafka-cluster:DescribeGroup"],
      "Resource": "arn:aws:kafka:eu-west-1:111122223333:group/bank-msk/*/ledger-service"
    }
  ]
}
```

### STEP 5: Line-by-line explanation

- `bootstrap-servers: ${MSK_BOOTSTRAP_SERVERS}` – Read from an environment variable, for example
  `b-1.bankmsk.abc123.c2.kafka.eu-west-1.amazonaws.com:9098,b-2...:9098`. Port **9098** is MSK's port for
  IAM authentication (inside the VPC). If the variable is missing, startup fails with a clear
  "Could not resolve placeholder" error – much better than silently connecting to `localhost`.
- `security.protocol: SASL_SSL` – Encrypt the connection with TLS **and** authenticate with SASL.
- `sasl.mechanism: AWS_MSK_IAM` – The SASL mechanism implemented by `aws-msk-iam-auth`.
- `sasl.jaas.config: software.amazon.msk.auth.iam.IAMLoginModule required;` – The login module. The
  trailing `;` is part of JAAS syntax. You can add `awsProfileName="name"` or
  `awsRoleArn="arn:..."` inside it for special cases.
- `sasl.client.callback.handler.class: ...IAMClientCallbackHandler` – Creates a signed authentication
  token (AWS Signature Version 4) from the current credentials whenever the client connects.
- `app.kafka.replicas: 3` – MSK clusters normally have 3 brokers in 3 Availability Zones; with 3 replicas
  the topic survives the loss of one AZ. (With `acks=all` also set `min.insync.replicas=2` on the topic
  or cluster, so a write is confirmed by at least 2 brokers.)
- **Credentials** – The library uses the AWS SDK's **default credentials provider chain**: environment
  variables → Java system properties → web identity token (EKS IRSA / Pod Identity) → shared
  `~/.aws` profiles → container credentials (ECS task role) → EC2 instance profile. In AWS, attach the
  policy to the task role / pod role / instance role. Never put access keys in YAML.
- **IAM policy** – Resources use the formats `cluster/<name>/<uuid>`, `topic/<cluster>/<uuid>/<topic>`
  and `group/<cluster>/<uuid>/<group>`; `*` replaces the cluster UUID. Each role gets only what it needs
  (least privilege): the producer cannot read, the ledger cannot write to the main topic.
  `CreateTopic` is needed only because our apps declare `NewTopic` beans; in many companies topics are
  created by infrastructure code instead, and you remove that action.

### STEP 6: Annotations used

None. Profiles are activated by configuration, not annotations.

### STEP 7: Spring internals

1. `--spring.profiles.active=msk` makes Spring Boot load `application.yml` **and then**
   `application-msk.yml`; profile values override the defaults.
2. `KafkaProperties.getProperties()` now contains the four `security.protocol`/`sasl.*` entries; our
   factories copy them into every producer and consumer config. Spring Boot's `KafkaAdmin` reads the
   same properties.
3. On connect, the Kafka client loads `IAMLoginModule`, the callback handler gets credentials from the
   chain and signs a token; the broker checks the signature and the IAM policy for each action
   (`WriteData` on `send`, `ReadData` on `poll`, `AlterGroup` on commit, ...).

### STEP 8: Communication

```text
ECS task / EKS pod (IAM role) ──credentials──▶ aws-msk-iam-auth ──SASL_SSL :9098──▶ MSK brokers
                                                                       └─▶ IAM policy check per action
```

### STEP 9: Execution flow

```text
java -jar app.jar --spring.profiles.active=msk
 → MSK_BOOTSTRAP_SERVERS resolved
 → producer/consumer created with SASL_SSL + AWS_MSK_IAM
 → TLS handshake → SASL authenticate with signed token
 → KafkaAdmin: topics exist? (DescribeTopic) → create if needed (CreateTopic)
 → normal produce/consume, each request authorized by IAM
```

### STEP 10: Run it

```bash
export MSK_BOOTSTRAP_SERVERS="b-1.bankmsk.abc123.c2.kafka.eu-west-1.amazonaws.com:9098,b-2.bankmsk.abc123.c2.kafka.eu-west-1.amazonaws.com:9098"
java -jar target/ledger-consumer-1.0.0.jar --spring.profiles.active=msk
```

Typical failures:

| Log message | Meaning | Fix |
|-------------|---------|-----|
| `Failed authentication ... Access denied` | The role's policy is missing `kafka-cluster:Connect`, or the credentials are wrong | Check the role and the cluster ARN |
| `TopicAuthorizationException: Not authorized to access topics: [payments.events]` | Missing `WriteData`/`ReadData`/`DescribeTopic` on the topic | Add the topic action |
| `GroupAuthorizationException: Not authorized to access group: ledger-service` | Missing `AlterGroup`/`DescribeGroup` | Add the group statement |
| `Timeout expired while fetching topic metadata` / connection timeouts | Network: security group, wrong port, not in the VPC | Allow port 9098 from the app's security group |
| `Unable to load AWS credentials from any provider in the chain` | No role attached / no profile locally | Attach a task/pod role, or set `AWS_PROFILE` locally |

### STEP 11: Testing

- The automated tests do not need MSK; they use the embedded broker.
- In a test environment, run the app with the `msk` profile and check the log for `partitions assigned`,
  then repeat the curl commands from section 5.9 against the deployed producer.
- `aws kafka get-bootstrap-brokers --cluster-arn <cluster ARN>` shows the IAM bootstrap string
  (`BootstrapBrokerStringSaslIam`).

### STEP 12: Common mistakes and interview questions

- Using port 9092 (plaintext) or 9094 (TLS) with IAM settings → the handshake fails. IAM uses 9098 (9198
  for public access).
- Forgetting the DLT in the consumer's IAM policy → the first failing record cannot be dead-lettered; the
  error handler keeps failing on it.
- Putting AWS access keys in `application-msk.yml` → secrets in Git. Use roles.
- *How does a Spring Boot app authenticate to MSK without passwords?* → SASL mechanism `AWS_MSK_IAM` via
  `aws-msk-iam-auth`, using the default AWS credentials chain and IAM policies with `kafka-cluster:*`
  actions.
- *How do you switch between local Kafka and MSK?* → Spring profiles; the code stays the same.

---

## Chapter summary

- Kafka stores events in partitioned, replicated logs. Keys decide partitions; partitions give order;
  consumer groups share partitions; offsets remember progress.
- The producer uses `KafkaTemplate` with `acks=all`, idempotence, JSON values with type tokens, and waits
  for the broker's confirmation before answering `202`.
- The consumer uses `ErrorHandlingDeserializer` + trusted packages, manual immediate acknowledgments
  after the database commit, `DefaultErrorHandler` retries and a Dead Letter Topic.
- Consumers must be idempotent: the ledger records each `eventId` in the same transaction as its entries.
- `@EmbeddedKafka` + Awaitility tests prove the whole flow without Docker.
- A Spring profile switches the same code to Amazon MSK with IAM authentication.

[← Chapter 4](04-rest-communication-payment-service.md) | [Back to README](../README.md) | [Next: Chapter 6 – RabbitMQ →](06-rabbitmq.md)
