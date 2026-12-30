# Chapter 3 – Testing Spring Boot Applications

[← Chapter 2](02-rest-api-account-service.md) | [Back to README](../README.md) | [Next: Chapter 4 – Service-to-Service REST →](04-rest-communication-payment-service.md)

Untested banking code is not finished code. In this chapter, you write three kinds of tests for
account-service:

| Test type | Starts Spring? | Speed | What it proves | Class |
|-----------|---------------|-------|----------------|-------|
| **Unit test** | No | Milliseconds | Business logic in `AccountService` is correct | `AccountServiceTest` |
| **Web slice test** | Only the web layer | ~1–2 s | URLs, JSON, validation, status codes and error bodies are correct | `AccountControllerTest` |
| **Integration test** | Everything + a real HTTP port | ~3–5 s | All layers work together with a real database | `AccountApiIntegrationTest` |

This is the **test pyramid**: many fast unit tests, fewer slice tests, a few integration tests.

---

## 3.1 The testing toolbox

`spring-boot-starter-test` (already in the `pom.xml` from Chapter 1) contains:

| Library | What it gives you |
|---------|-------------------|
| **JUnit 5 (Jupiter)** | `@Test`, `@BeforeEach`, `@ExtendWith`, test runner |
| **Mockito** | Mocks: fake objects whose behaviour you control (`when(...).thenReturn(...)`) and verify (`verify(...)`) |
| **AssertJ** | Readable assertions: `assertThat(balance).isEqualByComparingTo("750.00")` |
| **Spring Test / Spring Boot Test** | `@SpringBootTest`, `@WebMvcTest`, `MockMvc`, `TestRestTemplate`, `@MockitoBean` |
| **JsonPath** | Reads values from JSON in assertions: `jsonPath("$.code")` |

### `@MockBean` and its modern replacement `@MockitoBean`

Older tutorials use `@MockBean` (from Spring Boot). It is **deprecated since Spring Boot 3.4** and
removed in Spring Boot 4. The replacement is **`@MockitoBean`** from Spring Framework 6.2:

```java
// Old (deprecated)
import org.springframework.boot.test.mock.mockito.MockBean;
@MockBean AccountService accountService;

// New (use this)
import org.springframework.test.context.bean.override.mockito.MockitoBean;
@MockitoBean AccountService accountService;
```

Both replace a bean in the Spring test context with a Mockito mock. `@MockitoSpyBean` replaces
`@SpyBean` in the same way.

### Where test files go

```text
account-service/src/test/java/com/bank/account/
├── service/AccountServiceTest.java
├── web/AccountControllerTest.java
└── AccountApiIntegrationTest.java
```

Test classes use the **same package** as the class they test. Maven Surefire runs every class whose
name ends with `Test`.

Run all tests:

```bash
cd account-service
mvn test
```

---

## 3.2 Example 3.1 – Unit test for `AccountService` (Mockito)

### STEP 1: The problem

We must prove the business rules (duplicate check, debit, replay, reused payment ID, insufficient
funds, currency mismatch) without a database or a web server.

### STEP 2: The approach

Create `AccountService` with **mock repositories**. Program the mocks with `when(...)`, call the
service, check the result with AssertJ, and check the interactions with `verify(...)`.

### STEP 3: File path

```text
account-service/src/test/java/com/bank/account/service/AccountServiceTest.java
```

### STEP 4: Complete code

**File:** `account-service/src/test/java/com/bank/account/service/AccountServiceTest.java`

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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class AccountServiceTest {

    private static final String ACCOUNT_NUMBER = "12345678901";

    @Mock
    private AccountRepository accountRepository;

    @Mock
    private AccountTransactionRepository transactionRepository;

    @InjectMocks
    private AccountService accountService;

    @Test
    void createAccountSavesNewActiveAccount() {
        CreateAccountRequest request =
                new CreateAccountRequest(ACCOUNT_NUMBER, "  Ola Nordmann ", "NOK", new BigDecimal("1000"));
        when(accountRepository.existsByAccountNumber(ACCOUNT_NUMBER)).thenReturn(false);
        when(accountRepository.save(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));

        AccountResponse response = accountService.createAccount(request);

        ArgumentCaptor<Account> saved = ArgumentCaptor.forClass(Account.class);
        verify(accountRepository).save(saved.capture());
        assertThat(saved.getValue().getOwnerName()).isEqualTo("Ola Nordmann");
        assertThat(response.balance()).isEqualByComparingTo("1000.00");
        assertThat(response.status()).isEqualTo(AccountStatus.ACTIVE);
    }

    @Test
    void createAccountRejectsDuplicateAccountNumber() {
        CreateAccountRequest request =
                new CreateAccountRequest(ACCOUNT_NUMBER, "Ola Nordmann", "NOK", BigDecimal.TEN);
        when(accountRepository.existsByAccountNumber(ACCOUNT_NUMBER)).thenReturn(true);

        assertThatThrownBy(() -> accountService.createAccount(request))
                .isInstanceOf(DuplicateAccountException.class)
                .hasMessage("Account 12345678901 already exists");
        verify(accountRepository, never()).save(any());
    }

    @Test
    void getAccountThrowsWhenAccountDoesNotExist() {
        when(accountRepository.findByAccountNumber("00000000000")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> accountService.getAccount("00000000000"))
                .isInstanceOf(AccountNotFoundException.class);
    }

    @Test
    void debitNewPaymentReducesBalance() {
        Account account = activeAccount("1000.00");
        when(transactionRepository.findByReference("pay-1")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.of(account));

        DebitResponse response = accountService.debit(ACCOUNT_NUMBER,
                new DebitRequest("pay-1", new BigDecimal("250.00"), "NOK"));

        assertThat(response.replayed()).isFalse();
        assertThat(response.currentBalance()).isEqualByComparingTo("750.00");
        verify(transactionRepository).saveAndFlush(any(AccountTransaction.class));
    }

    @Test
    void debitWithSamePaymentIdReplaysWithoutDebitingAgain() {
        Account account = activeAccount("1000.00");
        AccountTransaction earlierDebit = account.debit(new BigDecimal("250.00"), "pay-1");
        when(transactionRepository.findByReference("pay-1")).thenReturn(Optional.of(earlierDebit));

        DebitResponse response = accountService.debit(ACCOUNT_NUMBER,
                new DebitRequest("pay-1", new BigDecimal("250.00"), "NOK"));

        assertThat(response.replayed()).isTrue();
        assertThat(response.currentBalance()).isEqualByComparingTo("750.00");
        verify(transactionRepository, never()).saveAndFlush(any());
        verify(accountRepository, never()).findByAccountNumber(any());
    }

    @Test
    void debitRejectsReusedPaymentIdWithDifferentAmount() {
        Account account = activeAccount("1000.00");
        AccountTransaction earlierDebit = account.debit(new BigDecimal("250.00"), "pay-1");
        when(transactionRepository.findByReference("pay-1")).thenReturn(Optional.of(earlierDebit));

        assertThatThrownBy(() -> accountService.debit(ACCOUNT_NUMBER,
                new DebitRequest("pay-1", new BigDecimal("999.00"), "NOK")))
                .isInstanceOf(BusinessRuleException.class)
                .hasFieldOrPropertyWithValue("code", "PAYMENT_ID_REUSED");
    }

    @Test
    void debitRejectsInsufficientFunds() {
        Account account = activeAccount("100.00");
        when(transactionRepository.findByReference("pay-2")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.of(account));

        assertThatThrownBy(() -> accountService.debit(ACCOUNT_NUMBER,
                new DebitRequest("pay-2", new BigDecimal("150.00"), "NOK")))
                .isInstanceOf(BusinessRuleException.class)
                .hasFieldOrPropertyWithValue("code", "INSUFFICIENT_FUNDS");
        assertThat(account.getBalance()).isEqualByComparingTo("100.00");
        verify(transactionRepository, never()).saveAndFlush(any());
    }

    @Test
    void debitRejectsCurrencyMismatch() {
        Account account = activeAccount("1000.00");
        when(transactionRepository.findByReference("pay-3")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.of(account));

        assertThatThrownBy(() -> accountService.debit(ACCOUNT_NUMBER,
                new DebitRequest("pay-3", new BigDecimal("10.00"), "EUR")))
                .isInstanceOf(BusinessRuleException.class)
                .hasFieldOrPropertyWithValue("code", "CURRENCY_MISMATCH");
    }

    private static Account activeAccount(String balance) {
        return new Account(ACCOUNT_NUMBER, "Ola Nordmann", "NOK", new BigDecimal(balance));
    }
}
```

### STEP 5: Line-by-line explanation

- `import static org.assertj.core.api.Assertions.assertThat;` – Static import, so you can write
  `assertThat(...)` instead of `Assertions.assertThat(...)`.
- `import static org.mockito.ArgumentMatchers.any;` – Matches any argument of a type.
- `@ExtendWith(MockitoExtension.class)` – Plugs Mockito into JUnit 5. Before each test, it creates the
  `@Mock` fields and the `@InjectMocks` object. It also uses **strict stubs**: a stubbed `when(...)`
  that the test never uses makes the test fail, which keeps tests clean.
- `class AccountServiceTest` – Package-private (no `public`): JUnit 5 does not need public classes
  or methods.
- `@Mock private AccountRepository accountRepository;` – A fake repository. Every method returns a
  default value (`null`, `false`, `Optional.empty()`, empty list) until you stub it.
- `@InjectMocks private AccountService accountService;` – Mockito calls the constructor
  `AccountService(AccountRepository, AccountTransactionRepository)` and passes the two mocks.
- `@Test` – Marks a test method. Method names describe the behaviour being tested.

`createAccountSavesNewActiveAccount`

- **Arrange**: a request with extra spaces in the name; `existsByAccountNumber` returns `false`.
- `when(accountRepository.save(any(Account.class))).thenAnswer(invocation -> invocation.getArgument(0));`
  – `save` returns the object it was given, like the real repository does.
- **Act**: `accountService.createAccount(request)`.
- **Assert**:
  - `ArgumentCaptor<Account>` captures the object passed to `save`, so we can check that the name
    was trimmed.
  - `isEqualByComparingTo("1000.00")` compares `BigDecimal` values with `compareTo` (ignoring scale).
    `isEqualTo` would compare scale too.

`createAccountRejectsDuplicateAccountNumber`

- `assertThatThrownBy(() -> ...)` – Runs the lambda and asserts that it throws.
- `verify(accountRepository, never()).save(any());` – Proves nothing was saved.

`debitWithSamePaymentIdReplaysWithoutDebitingAgain`

- `account.debit(...)` creates a real `AccountTransaction`. (Its constructor is package-private in
  the `domain` package, so the test creates it through the public domain method, just like
  production code.)
- The repository returns that transaction for `pay-1`. The service must replay, and must **never**
  call `saveAndFlush` or load the account again.

`debitRejectsReusedPaymentIdWithDifferentAmount`

- `.hasFieldOrPropertyWithValue("code", "PAYMENT_ID_REUSED")` – AssertJ reads `getCode()` on the
  exception.

`debitRejectsInsufficientFunds`

- Also checks that the balance is unchanged after the failed debit.

`activeAccount(String balance)` – A small helper that creates test data.

### STEP 6: Annotations used

| Annotation | Package | Meaning |
|------------|---------|---------|
| `@Test` | `org.junit.jupiter.api` | A test method |
| `@ExtendWith(MockitoExtension.class)` | JUnit + Mockito | Enables Mockito annotations |
| `@Mock` | `org.mockito` | Create a mock |
| `@InjectMocks` | `org.mockito` | Create the tested object and inject mocks |

See [Chapter 10](10-annotation-reference.md#test).

### STEP 7: Internals

No Spring container starts. Mockito creates mock subclasses at runtime (with ByteBuddy). Calls on a
mock are recorded, so `verify` can check them later. `@Transactional` has **no effect** here,
because no Spring proxy exists: this test checks logic, not transactions.

### STEP 8: Communication

```text
AccountServiceTest → AccountService (real) → AccountRepository (mock)
                                           → AccountTransactionRepository (mock)
                                           → Account (real domain object)
```

### STEP 9: Execution flow

```text
JUnit → MockitoExtension creates mocks and AccountService
  → test method: arrange (when) → act (call) → assert (assertThat/verify)
  → strict stubs check: no unused stubs
```

### STEP 10: Expected output

```text
[INFO] Tests run: 8, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.service.AccountServiceTest
```

### STEP 11: How to run

```bash
mvn test -Dtest=AccountServiceTest
```

### STEP 12: Common mistakes and interview questions

- `UnnecessaryStubbingException` – You stubbed something the code never calls. Remove the stub.
- Comparing `BigDecimal` with `isEqualTo(new BigDecimal("750"))` – fails because `750.00` has scale 2.
- *Mock vs. stub vs. spy?* → A stub returns prepared answers; a mock also records calls so you can
  verify them; a spy wraps a real object and calls real methods unless stubbed.
- *Why test without Spring?* → Fast, focused, and failures point directly at the logic.

---

## 3.3 Example 3.2 – Web slice test for `AccountController`

### STEP 1: The problem

We must prove the HTTP contract: URLs, status codes, headers, JSON fields, validation and error
bodies.

### STEP 2: The approach

`@WebMvcTest(AccountController.class)` starts **only** the Spring MVC infrastructure, this controller
and `@ControllerAdvice` classes. The service is replaced with `@MockitoBean`. `MockMvc` sends requests
without a real network.

### STEP 3: File path

```text
account-service/src/test/java/com/bank/account/web/AccountControllerTest.java
```

### STEP 4: Complete code

**File:** `account-service/src/test/java/com/bank/account/web/AccountControllerTest.java`

```java
package com.bank.account.web;

import com.bank.account.domain.AccountStatus;
import com.bank.account.dto.AccountResponse;
import com.bank.account.dto.CreateAccountRequest;
import com.bank.account.dto.DebitRequest;
import com.bank.account.dto.DebitResponse;
import com.bank.account.exception.AccountNotFoundException;
import com.bank.account.exception.BusinessRuleException;
import com.bank.account.service.AccountService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(AccountController.class)
class AccountControllerTest {

    private static final Instant NOW = Instant.parse("2026-01-15T10:00:00Z");
    private static final String DEBIT_JSON = """
            {"paymentId":"pay-1","amount":250.00,"currency":"NOK"}
            """;

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private AccountService accountService;

    @Test
    void createAccountReturns201WithLocationHeader() throws Exception {
        AccountResponse created = new AccountResponse("12345678901", "Ola Nordmann", "NOK",
                new BigDecimal("1000.00"), AccountStatus.ACTIVE, NOW);
        when(accountService.createAccount(any(CreateAccountRequest.class))).thenReturn(created);

        mockMvc.perform(post("/api/accounts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"accountNumber":"12345678901","ownerName":"Ola Nordmann",
                                 "currency":"NOK","openingBalance":1000.00}
                                """))
                .andExpect(status().isCreated())
                .andExpect(header().string("Location", "http://localhost/api/accounts/12345678901"))
                .andExpect(jsonPath("$.accountNumber").value("12345678901"))
                .andExpect(jsonPath("$.status").value("ACTIVE"));
    }

    @Test
    void createAccountWithInvalidBodyReturns400WithFieldErrors() throws Exception {
        mockMvc.perform(post("/api/accounts")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"accountNumber":"123","ownerName":" ","currency":"nok","openingBalance":-5}
                                """))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.fieldErrors.accountNumber").value("must be exactly 11 digits"))
                .andExpect(jsonPath("$.fieldErrors.currency").value("must be a 3-letter ISO currency code"))
                .andExpect(jsonPath("$.fieldErrors.ownerName").exists())
                .andExpect(jsonPath("$.fieldErrors.openingBalance").exists());
        verifyNoInteractions(accountService);
    }

    @Test
    void getUnknownAccountReturns404() throws Exception {
        when(accountService.getAccount("00000000000")).thenThrow(new AccountNotFoundException("00000000000"));

        mockMvc.perform(get("/api/accounts/00000000000"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("ACCOUNT_NOT_FOUND"))
                .andExpect(jsonPath("$.path").value("/api/accounts/00000000000"));
    }

    @Test
    void listWithInvalidStatusReturns400() throws Exception {
        mockMvc.perform(get("/api/accounts").param("status", "FROZEN"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_PARAMETER"));
    }

    @Test
    void newDebitReturns201AndEchoesCorrelationId() throws Exception {
        when(accountService.debit(eq("12345678901"), any(DebitRequest.class))).thenReturn(
                new DebitResponse("pay-1", "12345678901", new BigDecimal("250.00"),
                        new BigDecimal("750.00"), NOW, false));

        mockMvc.perform(post("/api/accounts/12345678901/debits")
                        .header("X-Correlation-Id", "corr-0001-abcd")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(DEBIT_JSON))
                .andExpect(status().isCreated())
                .andExpect(header().string("X-Correlation-Id", "corr-0001-abcd"))
                .andExpect(jsonPath("$.replayed").value(false));
    }

    @Test
    void replayedDebitReturns200() throws Exception {
        when(accountService.debit(eq("12345678901"), any(DebitRequest.class))).thenReturn(
                new DebitResponse("pay-1", "12345678901", new BigDecimal("250.00"),
                        new BigDecimal("750.00"), NOW, true));

        mockMvc.perform(post("/api/accounts/12345678901/debits")
                        .header("X-Correlation-Id", "corr-0001-abcd")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(DEBIT_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.replayed").value(true));
    }

    @Test
    void debitWithoutCorrelationIdReturns400() throws Exception {
        mockMvc.perform(post("/api/accounts/12345678901/debits")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(DEBIT_JSON))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MISSING_HEADER"));
        verifyNoInteractions(accountService);
    }

    @Test
    void debitWithUnsafeCorrelationIdReturns400() throws Exception {
        mockMvc.perform(post("/api/accounts/12345678901/debits")
                        .header("X-Correlation-Id", "bad id!")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(DEBIT_JSON))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("REQUEST_REJECTED"));
        verifyNoInteractions(accountService);
    }

    @Test
    void debitWithInsufficientFundsReturns422() throws Exception {
        when(accountService.debit(eq("12345678901"), any(DebitRequest.class)))
                .thenThrow(new BusinessRuleException("INSUFFICIENT_FUNDS", "The account does not have enough funds"));

        mockMvc.perform(post("/api/accounts/12345678901/debits")
                        .header("X-Correlation-Id", "corr-0001-abcd")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(DEBIT_JSON))
                .andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("INSUFFICIENT_FUNDS"));
    }
}
```

### STEP 5: Line-by-line explanation

- `@WebMvcTest(AccountController.class)` – Starts a small Spring context with: MVC infrastructure,
  Jackson, validation, `AccountController`, and `@ControllerAdvice` beans (our
  `GlobalExceptionHandler`). Services, repositories and the database are **not** created.
- `@Autowired private MockMvc mockMvc;` – `@WebMvcTest` auto-configures `MockMvc`, which calls the
  `DispatcherServlet` directly in memory. Field injection with `@Autowired` is normal in tests.
- `@MockitoBean private AccountService accountService;` – Registers a Mockito mock as the
  `AccountService` bean, so the controller's constructor receives it. Without it, the context fails
  to start: `No qualifying bean of type 'AccountService'`.
- `DEBIT_JSON = """ ... """` – A Java *text block* (Java 15+), handy for JSON.
- `mockMvc.perform(post("/api/accounts").contentType(...).content(...))` – Builds and sends a fake
  request:
  - `post(url)` – HTTP method and path;
  - `.contentType(MediaType.APPLICATION_JSON)` – the `Content-Type` header (needed for
    `@RequestBody`);
  - `.content(json)` – the body;
  - `.header(name, value)` – any header;
  - `.param(name, value)` – a query parameter.
- `.andExpect(status().isCreated())` – Asserts status 201.
- `.andExpect(header().string("Location", "http://localhost/api/accounts/12345678901"))` – MockMvc
  uses `http://localhost` as the default host.
- `.andExpect(jsonPath("$.accountNumber").value("12345678901"))` – `$` is the JSON root;
  `$.fieldErrors.currency` reads a nested field.
- `verifyNoInteractions(accountService);` – Proves invalid requests never reach the service.
- `when(accountService.debit(eq("12345678901"), any(DebitRequest.class)))` – When you use a matcher
  (`any`) for one argument, **every** argument must be a matcher, so the plain string is wrapped in
  `eq(...)`.
- `.thenThrow(new BusinessRuleException(...))` – Makes the mock throw, so we can test error mapping.

### STEP 6: Annotations used

| Annotation | Meaning |
|------------|---------|
| `@WebMvcTest` | Web-layer slice test context |
| `@MockitoBean` | Replace a bean in the context with a Mockito mock (modern `@MockBean`) |
| `@Autowired` | Inject a bean from the test context |
| `@Test` | Test method |

See [Chapter 10](10-annotation-reference.md#mockitobean-the-modern-replacement-for-mockbean).

### STEP 7: Internals

1. The Spring TestContext framework builds the slice context once and **caches** it for all test
   methods (and for other test classes with the same configuration).
2. `@MockitoBean` is handled by a `BeanOverrideContextCustomizer`. It replaces the bean definition
   **before** the context refreshes, and Mockito resets the mock after each test.
3. `MockMvc.perform` creates a `MockHttpServletRequest`, runs it through the real `DispatcherServlet`,
   argument resolvers, validation, Jackson and exception handlers, and captures a
   `MockHttpServletResponse`.

### STEP 8: Communication

```text
Test → MockMvc → DispatcherServlet → AccountController → AccountService (mock)
                                   → GlobalExceptionHandler (real)
```

### STEP 9: Execution flow

```text
Context starts (slice) → mock injected → perform(request)
→ controller code + validation + error handler run for real
→ result matchers check status, headers and JSON
```

### STEP 10: Expected output

```text
[INFO] Tests run: 9, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.web.AccountControllerTest
```

### STEP 11: How to run

```bash
mvn test -Dtest=AccountControllerTest
```

Add `.andDo(org.springframework.test.web.servlet.result.MockMvcResultHandlers.print())` after
`perform(...)` to print the full request and response while debugging.

### STEP 12: Common mistakes and interview questions

- Forgetting `contentType(...)` → 415 Unsupported Media Type.
- Mixing matchers and raw values in `when(...)` → `InvalidUseOfMatchersException`.
- Using `@SpringBootTest` for controller tests → slow, and it needs a database.
- *What does `@WebMvcTest` load?* → Controllers, `@ControllerAdvice`, `WebMvcConfigurer`, filters,
  Jackson, validation; **not** `@Service`, `@Repository` or `@Component` beans.
- *`@MockBean` vs. `@MockitoBean`?* → Same purpose; `@MockBean` is deprecated since Boot 3.4, and
  `@MockitoBean` is the Spring Framework replacement.

---

## 3.4 Example 3.3 – Full integration test

### STEP 1: The problem

Unit and slice tests use mocks. We also need proof that the real controller, service, transaction,
repository, Hibernate and database work together over real HTTP.

### STEP 2: The approach

`@SpringBootTest(webEnvironment = RANDOM_PORT)` starts the whole application on a free port.
`TestRestTemplate` sends real HTTP requests. The H2 in-memory database is real.

### STEP 3: File path

```text
account-service/src/test/java/com/bank/account/AccountApiIntegrationTest.java
```

### STEP 4: Complete code

**File:** `account-service/src/test/java/com/bank/account/AccountApiIntegrationTest.java`

```java
package com.bank.account;

import com.bank.account.dto.AccountResponse;
import com.bank.account.dto.CreateAccountRequest;
import com.bank.account.dto.DebitRequest;
import com.bank.account.dto.DebitResponse;
import com.bank.account.exception.ApiError;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class AccountApiIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void createDebitAndReplayDebitsOnlyOnce() {
        CreateAccountRequest create =
                new CreateAccountRequest("22222222222", "Integration Test", "NOK", new BigDecimal("1000.00"));
        ResponseEntity<AccountResponse> created =
                restTemplate.postForEntity("/api/accounts", create, AccountResponse.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getHeaders().getLocation()).hasPath("/api/accounts/22222222222");

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Correlation-Id", "it-corr-0001");
        HttpEntity<DebitRequest> debit =
                new HttpEntity<>(new DebitRequest("it-payment-0001", new BigDecimal("250.00"), "NOK"), headers);

        ResponseEntity<DebitResponse> first = restTemplate.exchange(
                "/api/accounts/22222222222/debits", HttpMethod.POST, debit, DebitResponse.class);
        ResponseEntity<DebitResponse> second = restTemplate.exchange(
                "/api/accounts/22222222222/debits", HttpMethod.POST, debit, DebitResponse.class);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(first.getBody().replayed()).isFalse();
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(second.getBody().replayed()).isTrue();

        AccountResponse account =
                restTemplate.getForObject("/api/accounts/22222222222", AccountResponse.class);
        assertThat(account.balance()).isEqualByComparingTo("750.00");
    }

    @Test
    void unknownAccountReturnsApiError() {
        ResponseEntity<ApiError> response =
                restTemplate.getForEntity("/api/accounts/00000000000", ApiError.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody().code()).isEqualTo("ACCOUNT_NOT_FOUND");
    }

    @Test
    void unknownUrlKeeps404InsteadOf500() {
        ResponseEntity<ApiError> response = restTemplate.getForEntity("/api/unknown", ApiError.class);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }
}
```

### STEP 5: Line-by-line explanation

- `@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)` – Starts the full
  application context from `AccountServiceApplication`, with embedded Tomcat on a random free port
  (so tests never clash with an application you are already running on 8081).
- `@Autowired private TestRestTemplate restTemplate;` – Spring Boot creates a `TestRestTemplate`
  that already knows the random port, so relative URLs such as `/api/accounts` work. Unlike
  `RestTemplate`, it does **not** throw on 4xx/5xx; it returns the response so you can assert on it.
- `restTemplate.postForEntity("/api/accounts", create, AccountResponse.class)` – Serializes `create`
  to JSON, POSTs it, and deserializes the response body into `AccountResponse`.
  - Parameter 1: the URL; parameter 2: the request body; parameter 3: the response type.
- `getLocation()` + `hasPath(...)` – Checks the `Location` header path (the port is random, so we do
  not compare the full URL).
- `HttpHeaders` + `HttpEntity` – Needed when you must send custom headers; `exchange(url, method,
  entity, responseType)` is the general-purpose method.
- The same `debit` entity is sent **twice** – first 201, then 200 with `replayed = true`, and the
  balance shows only one debit. This proves idempotency through every real layer, including the
  database unique constraint and transactions.
- The account number `22222222222` differs from other tests because all tests in the run share the
  same in-memory database (the context is cached).
- `unknownUrlKeeps404InsteadOf500` – Proves the `ErrorResponse` check in `GlobalExceptionHandler`.

### STEP 6: Annotations used

- `@SpringBootTest` – Full application context for tests.
  See [Chapter 10](10-annotation-reference.md#springboottest).
- `@Autowired`, `@Test` – As above.

### STEP 7: Internals

1. `SpringBootTestContextBootstrapper` finds the `@SpringBootConfiguration` class by searching up
   the package tree from the test's package (`com.bank.account`).
2. It starts the application exactly like `main()` does, but on a random port, and publishes the port
   as `local.server.port`.
3. The context is cached and reused by other `@SpringBootTest` classes with the same configuration.

### STEP 8: Communication

```text
Test → TestRestTemplate → real HTTP → Tomcat → controller → service proxy → repositories → H2
```

### STEP 9: Execution flow

Create (201) → debit (201) → same debit (200, replayed) → GET (balance 750.00).

### STEP 10: Expected output

```text
[INFO] Tests run: 3, Failures: 0, Errors: 0, Skipped: 0 -- in com.bank.account.AccountApiIntegrationTest
...
[INFO] Tests run: 20, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

### STEP 11: How to run

```bash
mvn test
```

### STEP 12: Common mistakes and interview questions

- Running integration tests against a shared database: tests interfere with each other. Use an
  in-memory database or Testcontainers.
- Reusing the same test data in several tests: the second test fails with 409. Use unique IDs.
- Using `@SpringBootTest` for everything: slow test suites that nobody runs.
- *`MOCK` vs. `RANDOM_PORT`?* → `MOCK` (default) starts no server; use it with `MockMvc`.
  `RANDOM_PORT` starts a real server for real HTTP.
- *How does Spring keep integration tests fast?* → It caches application contexts between test
  classes with identical configuration. Each different `@MockitoBean` or property set creates a new
  context, so keep test configurations consistent.

[Next: Chapter 4 – Service-to-Service REST Communication →](04-rest-communication-payment-service.md)
