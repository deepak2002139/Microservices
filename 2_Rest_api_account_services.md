# Chapter 2 – Building a REST API: the Account Service

[← Chapter 1](01-spring-boot-foundations.md) | [Back to README](../README.md) | [Next: Chapter 3 – Testing →](03-testing.md)

In this chapter, you will build the complete **account-service**. It is a REST API that:

- creates bank accounts,
- reads one account or a list of accounts,
- blocks and unblocks accounts,
- closes accounts,
- debits accounts **idempotently**, so a retried payment never takes the money twice.

This service is the "server" that payment-service calls in [Chapter 4](04-rest-communication-payment-service.md).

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

Every annotation is explained with all 8 points in [Chapter 10](10-annotation-reference.md#entity).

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
  [Chapter 10](10-annotation-reference.md#repository).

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

See [Chapter 10](10-annotation-reference.md#notnull) for `@NotNull`, `@NotBlank` and `@Valid` in full.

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

See [Chapter 10](10-annotation-reference.md#exceptionhandler).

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

- `@Service` – [Chapter 10](10-annotation-reference.md#service)
- `@Transactional` – [Chapter 10](10-annotation-reference.md#transactional)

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

### STEP 8: Communication

```text
AccountController → AccountService (proxy) → AccountRepository / AccountTransactionRepository
                                           → Account (domain rules) → BusinessRuleException
```

### STEP 9: Execution flow – first debit and a retried debit

```text
POST /debits {paymentId: P1, amount: 250}
  → findByReference(P1)            → empty
  → findByAccountNumber            → Account(balance 1000.00)
  → account.debit(250)             → balance 750.00
  → saveAndFlush                   → INSERT tx(P1); UPDATE account (version 0 → 1)
  → commit                         → 201 {replayed: false, currentBalance: 750.00}

Network timeout; client retries the same request
  → findByReference(P1)            → found
  → replay                         → same account/amount/currency
  → commit (nothing changed)       → 200 {replayed: true, currentBalance: 750.00}
```

### STEP 10: Sample input/output

See section 2.8.

### STEP 11: Testing

`AccountServiceTest` in Chapter 3 tests create, duplicate, debit, replay and `PAYMENT_ID_REUSED`
with Mockito.

### STEP 12: Common mistakes and interview questions

- Putting `@Transactional` on a `private` method or calling it through `this`: no transaction.
- Catching an exception inside a `@Transactional` method and continuing: the transaction may already
  be marked rollback-only, and the commit fails with `UnexpectedRollbackException`.
- Calling a remote service inside a long `@Transactional` method: the database connection is held
  during the whole network call (Chapter 4 explains how payment-service avoids this).
- *Default rollback rule?* → Rollback for `RuntimeException` and `Error`; commit for checked
  exceptions unless you set `rollbackFor`.
- *What is propagation `REQUIRED`?* → The default: join an existing transaction or start a new one.
- *How do you make a POST idempotent?* → Require a client-generated key, store it with a unique
  constraint, and return the stored result on repeat.

---

## 2.7 Example 2.6 – The REST controller

### STEP 1: The problem

We need HTTP endpoints that clients (Postman, payment-service) can call.

### STEP 2: The approach

A `@RestController` at `/api/accounts` with one method per operation. Each method uses the right
HTTP method, binds the URL, query parameters, headers and body, and returns the correct status code.

### STEP 3: File path

```text
account-service/src/main/java/com/bank/account/web/AccountController.java
```

### STEP 4: Complete code

**File:** `account-service/src/main/java/com/bank/account/web/AccountController.java`

```java
package com.bank.account.web;

import com.bank.account.domain.AccountStatus;
import com.bank.account.dto.AccountResponse;
import com.bank.account.dto.CreateAccountRequest;
import com.bank.account.dto.DebitRequest;
import com.bank.account.dto.DebitResponse;
import com.bank.account.dto.UpdateStatusRequest;
import com.bank.account.service.AccountService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;
import java.util.List;
import java.util.regex.Pattern;

@RestController
@RequestMapping("/api/accounts")
public class AccountController {

    private static final Logger log = LoggerFactory.getLogger(AccountController.class);
    private static final Pattern CORRELATION_ID = Pattern.compile("^[A-Za-z0-9-]{8,64}$");

    private final AccountService accountService;

    public AccountController(AccountService accountService) {
        this.accountService = accountService;
    }

    @PostMapping
    public ResponseEntity<AccountResponse> createAccount(@Valid @RequestBody CreateAccountRequest request) {
        AccountResponse created = accountService.createAccount(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{accountNumber}")
                .buildAndExpand(created.accountNumber())
                .toUri();
        return ResponseEntity.created(location).body(created);
    }

    @GetMapping("/{accountNumber}")
    public AccountResponse getAccount(@PathVariable String accountNumber) {
        return accountService.getAccount(accountNumber);
    }

    @GetMapping
    public List<AccountResponse> findByStatus(
            @RequestParam(name = "status", defaultValue = "ACTIVE") AccountStatus status) {
        return accountService.findByStatus(status);
    }

    @PutMapping("/{accountNumber}/status")
    public AccountResponse updateStatus(@PathVariable String accountNumber,
                                        @Valid @RequestBody UpdateStatusRequest request) {
        return accountService.updateStatus(accountNumber, request.status());
    }

    @DeleteMapping("/{accountNumber}")
    public ResponseEntity<Void> closeAccount(@PathVariable String accountNumber) {
        accountService.closeAccount(accountNumber);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{accountNumber}/debits")
    public ResponseEntity<DebitResponse> debit(@PathVariable String accountNumber,
                                               @RequestHeader("X-Correlation-Id") String correlationId,
                                               @Valid @RequestBody DebitRequest request) {
        if (!CORRELATION_ID.matcher(correlationId).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "X-Correlation-Id must be 8-64 letters, digits or hyphens");
        }
        log.info("Debit request received correlationId={} paymentId={}", correlationId, request.paymentId());

        DebitResponse response = accountService.debit(accountNumber, request);
        HttpStatus status = response.replayed() ? HttpStatus.OK : HttpStatus.CREATED;
        return ResponseEntity.status(status)
                .header("X-Correlation-Id", correlationId)
                .body(response);
    }
}
```

### STEP 5: Line-by-line explanation

- `import jakarta.validation.Valid;` – Triggers validation of the request body.
- `import org.springframework.web.server.ResponseStatusException;` – An exception that carries an
  HTTP status.
- `import org.springframework.web.servlet.support.ServletUriComponentsBuilder;` – Builds URLs from the
  current request.
- `import java.util.regex.Pattern;` – Compiled regular expressions.
- `@RestController` – A controller whose return values are written straight to the HTTP body as JSON.
- `@RequestMapping("/api/accounts")` – Common URL prefix for every method in this class.
- `private static final Pattern CORRELATION_ID = Pattern.compile("^[A-Za-z0-9-]{8,64}$");` –
  Compiled **once** (compiling a regex is expensive). Allows 8–64 letters, digits and hyphens.
- `private final AccountService accountService;` + constructor – Constructor injection. The
  controller receives the transactional **proxy** of `AccountService`.

`createAccount`

- `@PostMapping` – Handles `POST /api/accounts`.
- `@Valid @RequestBody CreateAccountRequest request` – Read JSON into the record, then validate.
- `ServletUriComponentsBuilder.fromCurrentRequest()` – Starts from the current URL
  (`http://localhost:8081/api/accounts`).
- `.path("/{accountNumber}")` – Appends a URI template.
- `.buildAndExpand(created.accountNumber())` – Replaces `{accountNumber}` and encodes the value.
- `.toUri()` – Converts to `java.net.URI`.
- `ResponseEntity.created(location).body(created)` – Status 201, header
  `Location: http://localhost:8081/api/accounts/12345678901`, and the account as JSON. The `Location`
  header tells the client where the new resource lives.

`getAccount`

- `@GetMapping("/{accountNumber}")` – `GET /api/accounts/12345678901`.
- `@PathVariable String accountNumber` – Takes `12345678901` from the URL. The name comes from the
  parameter name (the Boot parent compiles with `-parameters`).
- Returns `AccountResponse` directly; Spring uses status 200.

`findByStatus`

- `@GetMapping` (no path) – `GET /api/accounts?status=BLOCKED`.
- `@RequestParam(name = "status", defaultValue = "ACTIVE") AccountStatus status` – Reads the query
  parameter and converts the text to the enum. `defaultValue` makes it optional:
  `GET /api/accounts` lists active accounts. An invalid value causes
  `MethodArgumentTypeMismatchException` → 400.

`updateStatus`

- `@PutMapping("/{accountNumber}/status")` – Sets the status. `PUT` fits because setting the same
  status twice gives the same result (idempotent).

`closeAccount`

- `@DeleteMapping("/{accountNumber}")` – `DELETE /api/accounts/12345678901`.
- `ResponseEntity<Void>` + `ResponseEntity.noContent().build()` – 204, no body.

`debit`

- `@PostMapping("/{accountNumber}/debits")` – Creates a debit *sub-resource* of the account.
- `@RequestHeader("X-Correlation-Id") String correlationId` – Reads the header. It is **required** by
  default; a missing header causes `MissingRequestHeaderException` → 400.
- The correlation ID is checked against the pattern **before** it is logged or echoed. Unchecked
  header values in logs allow *log injection* (fake log lines through line breaks) and in response
  headers can allow *header injection*.
- `log.info(... correlationId, paymentId)` – Both values are validated, so they are safe to log.
  The account number from the URL is not logged here, because it has not been validated yet.
- `response.replayed() ? HttpStatus.OK : HttpStatus.CREATED` – 201 for a new debit, 200 for a replay.
  The client can tell the difference, but both mean "the money has been debited exactly once".
- `.header("X-Correlation-Id", correlationId)` – Echoes the ID so the caller can match logs.

### STEP 6: Annotations used

| Annotation | Here |
|------------|------|
| `@RestController` | JSON controller bean |
| `@RequestMapping` | Class-level prefix `/api/accounts` |
| `@PostMapping`, `@GetMapping`, `@PutMapping`, `@DeleteMapping` | One HTTP method + path each |
| `@RequestBody` | JSON body → record |
| `@Valid` | Validate the record |
| `@PathVariable` | URL segment → parameter |
| `@RequestParam` | Query parameter → parameter (with default) |
| `@RequestHeader` | HTTP header → parameter |

All with 8 points: [Chapter 10](10-annotation-reference.md#restcontroller).

### STEP 7: Spring internals – the life of a request

1. Tomcat accepts the TCP connection and parses the HTTP request on a worker thread (default pool:
   200 threads).
2. The request passes the servlet filter chain, then reaches the `DispatcherServlet`.
3. `RequestMappingHandlerMapping` (built at startup from every `@RequestMapping`) finds the method
   for `POST /api/accounts/{accountNumber}/debits`.
4. `RequestMappingHandlerAdapter` resolves each parameter with a `HandlerMethodArgumentResolver`:
   - `@PathVariable` → `PathVariableMethodArgumentResolver`;
   - `@RequestHeader` → `RequestHeaderMethodArgumentResolver`;
   - `@RequestBody` → `RequestResponseBodyMethodProcessor` → `MappingJackson2HttpMessageConverter`
     → validator.
5. Your method runs.
6. The return value (`ResponseEntity`) is handled by `HttpEntityMethodProcessor`: it sets the status
   and headers, and Jackson writes the body. The `Content-Type` is `application/json`.
7. If anything throws, `GlobalExceptionHandler` produces the response instead.

### STEP 8: Communication

- Inbound: clients over HTTP (curl, Postman, payment-service in Chapter 4).
- Outbound: only `AccountService`.

### STEP 9: Execution flow

```text
curl POST /api/accounts/12345678901/debits  (X-Correlation-Id, JSON)
 → Tomcat → DispatcherServlet → HandlerMapping → AccountController.debit
     → @PathVariable, @RequestHeader, @RequestBody + @Valid
     → correlation ID pattern check
     → AccountService proxy → transaction → debit → commit
 → ResponseEntity 201 + X-Correlation-Id header → Jackson → JSON
```

### STEP 10 and 11: Run and test – see section 2.8

### STEP 12: Common mistakes, and 30 questions about `AccountController`

**Common mistakes**

- Using `@Controller` instead of `@RestController`: Spring looks for a view template named like the
  return value and returns 404/500.
- Forgetting `@RequestBody`: the record stays empty (fields are `null`).
- Different names in `{accountNumber}` and the parameter without `-parameters` compilation:
  `IllegalArgumentException: Name for argument ... not specified`. Fix: `@PathVariable("accountNumber")`.
- Returning 200 for creation instead of 201 + `Location`.

**30 questions and answers**

1. *What is `AccountController`?* – The web layer of account-service. It turns HTTP requests into
   Java calls and Java results into HTTP responses.
2. *Why is it a separate class from `AccountService`?* – Separation of concerns: HTTP details
   (status codes, headers) stay in the controller, business rules in the service. The service can
   then be reused by other entry points (for example, a Kafka listener).
3. *What does `@RestController` do?* – Registers the class as a bean and makes every method write its
   return value to the response body.
4. *What happens if you remove `@RestController`?* – The class is not a bean. No endpoints exist; every
   URL returns 404.
5. *Why `@RequestMapping("/api/accounts")` on the class?* – A shared prefix, so method paths are short
   and consistent.
6. *Why the `/api` prefix?* – It separates API endpoints from others (such as `/actuator`) and makes
   gateway routing easy.
7. *How does Spring find the right method for a request?* – `RequestMappingHandlerMapping` matches
   the HTTP method, the path pattern, and optionally headers and content types.
8. *Why is the constructor not annotated with `@Autowired`?* – A class with a single constructor is
   injected automatically.
9. *Why is `accountService` `final`?* – It must be set once and never replaced; it is also
   thread-safe to share.
10. *Is the controller thread-safe?* – Yes: it is a singleton with no mutable state. All request data
    lives in method parameters and local variables.
11. *What does `@PostMapping` mean?* – Shortcut for `@RequestMapping(method = RequestMethod.POST)`.
12. *Why does `createAccount` return `ResponseEntity`?* – To control the status (201) and add the
    `Location` header.
13. *What is the `Location` header?* – The URL of the newly created resource.
14. *What does `@RequestBody` do?* – Uses an `HttpMessageConverter` (Jackson) to read the JSON body
    into the parameter type.
15. *What does `@Valid` do?* – Runs Bean Validation on the parameter. Violations throw
    `MethodArgumentNotValidException` before the method body runs.
16. *What happens if the JSON is broken?* – `HttpMessageNotReadableException` → our handler returns
    400 `MALFORMED_REQUEST`.
17. *What does `@PathVariable` do?* – Binds a `{placeholder}` segment of the URL to the parameter.
18. *What does `@RequestParam(defaultValue = "ACTIVE")` do?* – Reads `?status=...` and uses `ACTIVE`
    when the parameter is missing. A default also makes the parameter optional.
19. *How is `"BLOCKED"` converted to `AccountStatus.BLOCKED`?* – Spring's `ConversionService` has a
    built-in String-to-Enum converter.
20. *What does `@RequestHeader("X-Correlation-Id")` do?* – Binds the header value. It is required
    unless `required = false` or a `defaultValue` is set.
21. *Why validate the correlation ID manually?* – It is logged and echoed in a header, so it must not
    contain line breaks or unexpected characters (log/header injection).
22. *Why does the debit endpoint return 201 or 200?* – 201: a new debit was created. 200: the same
    request was replayed and nothing new was created.
23. *Why is debit a `POST` and not a `PUT`?* – It is a command that creates a transaction. We make it
    idempotent with the `paymentId` key rather than relying on HTTP method semantics.
24. *Why does `closeAccount` return 204?* – The operation succeeded and there is nothing to return.
25. *Why is `DELETE` a soft close?* – Banking records must be kept; only the status changes.
26. *Where are exceptions handled?* – In `GlobalExceptionHandler` (`@RestControllerAdvice`); the
    controller has no `try/catch`.
27. *Why does the controller return DTOs and not entities?* – To hide internal fields, avoid lazy
    loading errors and keep the API stable when the database changes.
28. *What converts the return value into JSON?* – `MappingJackson2HttpMessageConverter`, chosen from
    the `Accept` header (default `application/json`).
29. *What is the transaction boundary for a request?* – The `AccountService` method. The controller
    is outside the transaction (and `open-in-view` is off).
30. *How do you unit test this controller?* – With `@WebMvcTest(AccountController.class)`, `MockMvc`
    to send fake requests, and `@MockitoBean AccountService` to replace the real service (Chapter 3).

---

## 2.8 Run and test the complete Account Service

### Start it

```bash
cd account-service
mvn spring-boot:run
```

### 1. Create an account → 201

```bash
curl -i -X POST http://localhost:8081/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"accountNumber":"12345678901","ownerName":"Ola Nordmann","currency":"NOK","openingBalance":1000.00}'
```

```text
HTTP/1.1 201
Location: http://localhost:8081/api/accounts/12345678901
Content-Type: application/json

{"accountNumber":"12345678901","ownerName":"Ola Nordmann","currency":"NOK","balance":1000.00,"status":"ACTIVE","createdAt":"2026-01-15T10:00:00.123456Z"}
```

Create a second account for later chapters:

```bash
curl -X POST http://localhost:8081/api/accounts \
  -H "Content-Type: application/json" \
  -d '{"accountNumber":"10987654321","ownerName":"Kari Nordmann","currency":"NOK","openingBalance":500.00}'
```

> **PowerShell:** put the command on one line and run `curl.exe`. To avoid quote problems in
> Windows PowerShell 5.1, save the JSON in a file (`account.json`) and use `-d "@account.json"`.

### 2. Create the same account again → 409

```json
{"timestamp":"...","status":409,"error":"Conflict","code":"DUPLICATE_ACCOUNT","message":"Account 12345678901 already exists","path":"/api/accounts","fieldErrors":{}}
```

### 3. Read the account → 200

```bash
curl http://localhost:8081/api/accounts/12345678901
```

### 4. Read an unknown account → 404

```bash
curl http://localhost:8081/api/accounts/00000000000
```

```json
{"timestamp":"...","status":404,"error":"Not Found","code":"ACCOUNT_NOT_FOUND","message":"Account 00000000000 was not found","path":"/api/accounts/00000000000","fieldErrors":{}}
```

### 5. List accounts by status → 200

```bash
curl "http://localhost:8081/api/accounts?status=ACTIVE"
curl "http://localhost:8081/api/accounts?status=FROZEN"     # 400 INVALID_PARAMETER
```

### 6. Debit → 201, then replay → 200

```bash
curl -i -X POST http://localhost:8081/api/accounts/12345678901/debits \
  -H "Content-Type: application/json" \
  -H "X-Correlation-Id: corr-0001-abcd" \
  -d '{"paymentId":"7f9c2a4e-1b3d-4c5e-9f00-112233445566","amount":250.00,"currency":"NOK"}'
```

```text
HTTP/1.1 201
X-Correlation-Id: corr-0001-abcd

{"paymentId":"7f9c2a4e-1b3d-4c5e-9f00-112233445566","accountNumber":"12345678901","debitedAmount":250.00,"currentBalance":750.00,"processedAt":"2026-01-15T10:01:00.000Z","replayed":false}
```

Run the **same** command again:

```text
HTTP/1.1 200

{"paymentId":"7f9c2a4e-1b3d-4c5e-9f00-112233445566","accountNumber":"12345678901","debitedAmount":250.00,"currentBalance":750.00,"processedAt":"2026-01-15T10:01:00.000Z","replayed":true}
```

The balance is still 750.00: the money was debited only once.

### 7. Error cases

| Request | Status | `code` |
|---------|--------|--------|
| Same `paymentId`, different `amount` | 422 | `PAYMENT_ID_REUSED` |
| `amount` 999999 | 422 | `INSUFFICIENT_FUNDS` |
| `currency` `"EUR"` | 422 | `CURRENCY_MISMATCH` |
| No `X-Correlation-Id` header | 400 | `MISSING_HEADER` |
| `X-Correlation-Id: bad id!` | 400 | `REQUEST_REJECTED` |
| `amount` -5 | 400 | `VALIDATION_FAILED` |

### 8. Block, debit, unblock

```bash
curl -X PUT http://localhost:8081/api/accounts/12345678901/status \
  -H "Content-Type: application/json" -d '{"status":"BLOCKED"}'
# a new debit now returns 422 ACCOUNT_NOT_ACTIVE
curl -X PUT http://localhost:8081/api/accounts/12345678901/status \
  -H "Content-Type: application/json" -d '{"status":"ACTIVE"}'
```

### 9. Close

```bash
curl -i -X DELETE http://localhost:8081/api/accounts/12345678901
# 422 BALANCE_NOT_ZERO, because the balance is 750.00
```

Create an account with `openingBalance` 0 and delete it: you get `204 No Content`, and a following
`GET` shows `"status":"CLOSED"`.

[Next: Chapter 3 – Testing →](03-testing.md)
