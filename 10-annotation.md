# Chapter 10 – Annotation Reference

[← Chapter 9](09-aws-lambda.md) | [Back to README](../README.md)

Every annotation used in this guide, each with the same 8 points:

1. **Meaning** – what it is
2. **Why** – the problem it solves
3. **Internals** – what Spring (or the library) does with it
4. **If removed** – what breaks
5. **Where** – where you put it
6. **Mandatory?**
7. **Attributes** – the important ones
8. **Example** – from this guide

**How annotations work in general.** An annotation is metadata: it does nothing by itself. Some code reads
it, either the **compiler** (`@Override`), a **framework at startup** (Spring reads `@Service` while
scanning classes, Hibernate reads `@Entity`), or a **proxy at runtime** (`@Transactional`, `@Retryable` and
`@CircuitBreaker` work because Spring wraps your bean in a proxy that runs extra code around the method).
Proxy-based annotations only work when the call comes **from another bean through the proxy**; calling the
method from the same class (`this.method()`) skips the proxy.

| Group | Annotations |
|-------|-------------|
| [10.1 Application and beans](#101-application-and-beans) | `@SpringBootApplication`, `@Configuration`, `@Bean`, `@Component`, `@Service`, `@Repository`, `@Autowired`, `@Qualifier`, `@Value`, `@ConfigurationProperties`, `@ConfigurationPropertiesScan`, `@Import`, `@ConditionalOnProperty` |
| [10.2 Web layer](#102-web-layer) | `@RestController`, `@RequestMapping`, `@GetMapping`, `@PostMapping`, `@PutMapping`, `@DeleteMapping`, `@PathVariable`, `@RequestParam`, `@RequestBody`, `@RequestHeader`, `@ResponseStatus`, `@RestControllerAdvice`, `@ExceptionHandler` |
| [10.3 Validation](#103-validation) | `@Valid`, `@Validated`, `@NotNull`, `@NotBlank`, `@Size`, `@Pattern`, `@Positive`, `@PositiveOrZero`, `@DecimalMin`, `@Digits` |
| [10.4 JPA and transactions](#104-jpa-and-transactions) | `@Entity`, `@Table`, `@Index`, `@Id`, `@GeneratedValue`, `@Column`, `@Enumerated`, `@Version`, `@ManyToOne`, `@OneToMany`, `@JoinColumn`, `@Transactional` |
| [10.5 Resilience and HTTP clients](#105-resilience-and-http-clients) | `@EnableRetry`, `@Retryable`, `@Backoff`, `@CircuitBreaker`, `@EnableFeignClients`, `@FeignClient` |
| [10.6 Messaging](#106-messaging) | `@EnableKafka`, `@KafkaListener`, `@KafkaHandler`, `@Payload`, `@Header`, `@RabbitListener` |
| [10.7 Scheduling](#107-scheduling) | `@EnableScheduling`, `@Scheduled` |
| [10.8 Testing](#108-testing) | `@Test`, `@BeforeEach`, `@AfterEach`, `@ExtendWith`, `@Mock`, `@InjectMocks`, `@SpringBootTest`, `@WebMvcTest`, `@AutoConfigureMockMvc`, `@MockitoBean`, `@TestPropertySource`, `@DynamicPropertySource`, `@EmbeddedKafka` |
| [10.9 Java and Jackson](#109-java-and-jackson) | `@Override`, `@SuppressWarnings`, `@JsonIgnoreProperties` |

---

## 10.1 Application and beans

### @SpringBootApplication

1. **Meaning:** Marks the main class. It combines `@SpringBootConfiguration` (a `@Configuration`),
   `@EnableAutoConfiguration` and `@ComponentScan`.
2. **Why:** One annotation starts component scanning, auto-configuration and Java configuration.
3. **Internals:** `SpringApplication.run` creates the `ApplicationContext`. `@ComponentScan` scans the
   main class's package and all sub-packages for `@Component` classes. `@EnableAutoConfiguration` loads the
   classes listed in `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`
   of every JAR; each one has conditions (`@ConditionalOnClass`, `@ConditionalOnMissingBean`) and only
   creates beans you have not defined yourself (DataSource, Jackson `ObjectMapper`, Tomcat, `KafkaTemplate`...).
4. **If removed:** No scanning and no auto-configuration: no web server, no beans, `run` fails or exits.
5. **Where:** On the one main class, in the **root package** (`com.bank.account`), so scanning covers all
   sub-packages.
6. **Mandatory?** Yes for a Spring Boot app (or the three annotations separately).
7. **Attributes:** `exclude` / `excludeName` (skip an auto-configuration), `scanBasePackages`,
   `scanBasePackageClasses`, `proxyBeanMethods`.
8. **Example:** `@SpringBootApplication public class AccountServiceApplication { ... }` (Chapter 1).

### @Configuration

1. **Meaning:** A class that defines beans with `@Bean` methods.
2. **Why:** To create objects Spring cannot create by scanning: library classes (`RestClient`,
   `S3Client`, `KafkaTemplate`) or objects that need custom setup.
3. **Internals:** It is also a `@Component`, so it is scanned. With `proxyBeanMethods = true` (default)
   Spring subclasses it with CGLIB: calling one `@Bean` method from another returns the **same** singleton
   instead of a new object.
4. **If removed:** The `@Bean` methods are not processed (the class is not scanned), so injection of those
   beans fails with `NoSuchBeanDefinitionException`.
5. **Where:** On classes in a `config` package.
6. **Mandatory?** Only when you have `@Bean` methods.
7. **Attributes:** `value` (bean name), `proxyBeanMethods` (`false` is faster when methods do not call
   each other).
8. **Example:** `@Configuration public class AwsClientConfig { @Bean S3Client s3Client(...) { ... } }`
   (Chapter 8).

### @Bean

1. **Meaning:** The return value of this method becomes a Spring bean.
2. **Why:** Full control over how an object is built.
3. **Internals:** Spring calls the method once (singleton scope), resolving its **parameters** from other
   beans, and stores the result. The method name is the bean name.
4. **If removed:** The method is a normal method; nobody can inject its result.
5. **Where:** On methods inside a `@Configuration` class.
6. **Mandatory?** For every object you build yourself and want injected.
7. **Attributes:** `name`/`value`, `initMethod`, `destroyMethod` (for example `"shutdown"` for the gRPC
   `ManagedChannel`), `autowireCandidate`.
8. **Example:** `@Bean(destroyMethod = "shutdown") ManagedChannel accountChannel(...)` (Chapter 7).

### @Component

1. **Meaning:** "Spring, create one instance of this class and manage it."
2. **Why:** Lets Spring build and inject your classes instead of using `new`.
3. **Internals:** `ClassPathBeanDefinitionScanner` finds it during `@ComponentScan`, registers a bean
   definition, and later calls the constructor, injecting the parameters.
4. **If removed:** The class is not a bean; injecting it fails with `NoSuchBeanDefinitionException`.
5. **Where:** General helpers that are not a service, repository or controller (pollers, clients,
   lifecycle classes).
6. **Mandatory?** One of `@Component`/`@Service`/`@Repository`/`@RestController`, or a `@Bean`, is needed
   for a class to be a bean.
7. **Attributes:** `value` – the bean name (default: class name with a lower-case first letter).
8. **Example:** `@Component public class PaymentQueuePoller { ... }` (Chapter 8).

### @Service

1. **Meaning:** A `@Component` for business logic.
2. **Why:** Same as `@Component`, but it tells readers "this is the business layer".
3. **Internals:** Exactly like `@Component` (it is meta-annotated with it). No extra behavior.
4. **If removed:** The class is not scanned and cannot be injected.
5. **Where:** Classes in `service` packages: `AccountService`, `PaymentService`, `LedgerService`.
6. **Mandatory?** Yes, if the class should be a bean (or use `@Component`).
7. **Attributes:** `value` (bean name).
8. **Example:** `@Service public class AccountService { ... }` (Chapter 2).

### @Repository

1. **Meaning:** A `@Component` for data access.
2. **Why:** Marks the persistence layer and turns on **exception translation**.
3. **Internals:** `PersistenceExceptionTranslationPostProcessor` wraps the bean so database-specific
   exceptions become Spring's `DataAccessException` family. For Spring Data interfaces
   (`extends JpaRepository`) Spring creates the implementation at startup **even without** this annotation.
4. **If removed:** On a Spring Data interface: nothing changes. On your own class (like
   `PaymentRecordRepository` with DynamoDB): it is not a bean anymore.
5. **Where:** Repository interfaces and data-access classes.
6. **Mandatory?** Not for Spring Data interfaces (we add it for readability); yes for your own classes.
7. **Attributes:** `value` (bean name).
8. **Example:** `@Repository public interface AccountRepository extends JpaRepository<Account, Long>`
   (Chapter 2).

### @Autowired

1. **Meaning:** "Inject a bean here."
2. **Why:** Spring passes dependencies in, so classes do not create them with `new` (easy to test and swap).
3. **Internals:** `AutowiredAnnotationBeanPostProcessor` finds the matching bean **by type**; if there are
   several, it uses `@Qualifier`, `@Primary` or the parameter name.
4. **If removed:** On the **only** constructor: nothing, Spring uses it automatically (since Spring 4.3).
   On one of **several** constructors: Spring does not know which one to use and calls the no-arg one, or
   fails. On a field: the field stays `null`.
5. **Where:** Prefer constructors. In tests, `@Autowired` on fields is normal (`@Autowired MockMvc mockMvc`).
6. **Mandatory?** No for a single constructor; yes to choose between several constructors (Chapter 6
   `NotificationService`).
7. **Attributes:** `required` (default `true`; `false` leaves it `null` if no bean exists).
8. **Example:** `@Autowired public NotificationService(NotificationSender sender)` (Chapter 6).

### @Qualifier

1. **Meaning:** Chooses **which** bean when several beans have the same type.
2. **Why:** Avoids `NoUniqueBeanDefinitionException`.
3. **Internals:** During injection Spring filters candidates by qualifier value (default: the bean name).
4. **If removed:** With two beans of the same type, startup fails (unless one is `@Primary` or the
   parameter name matches a bean name).
5. **Where:** On constructor parameters, fields or `@Bean` methods.
6. **Mandatory?** Only when the type is ambiguous.
7. **Attributes:** `value` – the qualifier / bean name.
8. **Example:** `paymentCompletedBinding(@Qualifier("paymentCompletedQueue") Queue queue, ...)` – two
   `Queue` beans exist, so the name picks the right one (Chapter 6).

### @Value

1. **Meaning:** Injects one configuration value or expression.
2. **Why:** Reads a setting from `application.yml`, environment variables or system properties.
3. **Internals:** `${...}` is resolved from the `Environment` (property sources in order: command line,
   environment variables, `application-{profile}.yml`, `application.yml`). `#{...}` is a SpEL expression.
   The text is converted to the parameter type (`int`, `Duration`...).
4. **If removed:** Spring tries to inject a **bean** of that type (for `String`: fails).
5. **Where:** Constructor parameters or fields, for one or two values. Use `@ConfigurationProperties` for
   groups.
6. **Mandatory?** No.
7. **Attributes:** `value` – the expression; `${name:default}` gives a default.
8. **Example:** `@Value("${app.kafka.dead-letter-topic}") String deadLetterTopic` (Chapter 5).
   With a default: `${app.aws.poll-delay-ms:1000}` (Chapter 8).

### @ConfigurationProperties

1. **Meaning:** Binds a whole group of settings (a prefix) to a class or record.
2. **Why:** Type-safe, grouped configuration with validation, instead of many `@Value`s.
3. **Internals:** Spring Boot's `Binder` maps `app.aws.receipts-bucket` to `receiptsBucket` (relaxed
   binding: kebab-case, camelCase and `APP_AWS_RECEIPTSBUCKET` env vars all work). For a **record**, it
   calls the canonical constructor.
4. **If removed:** The record is not filled; if it is still registered, startup fails.
5. **Where:** On a record in `config`, registered by `@ConfigurationPropertiesScan` or
   `@EnableConfigurationProperties`.
6. **Mandatory?** No, but recommended for any group of settings.
7. **Attributes:** `prefix`/`value`, `ignoreUnknownFields` (default `true`), `ignoreInvalidFields`.
8. **Example:** `@ConfigurationProperties(prefix = "app.aws") public record AwsProperties(...)` (Chapter 8).

### @ConfigurationPropertiesScan

1. **Meaning:** Finds all `@ConfigurationProperties` classes in the package and registers them as beans.
2. **Why:** Records are not `@Component`s, so they need to be registered somehow.
3. **Internals:** Scans like `@ComponentScan`, but only for `@ConfigurationProperties` types.
4. **If removed:** `No qualifying bean of type 'AwsProperties'` at startup.
5. **Where:** On the main class.
6. **Mandatory?** Yes, unless you use `@EnableConfigurationProperties(MyProps.class)`.
7. **Attributes:** `basePackages`/`value`, `basePackageClasses`.
8. **Example:** `@SpringBootApplication @EnableRetry @ConfigurationPropertiesScan public class
   PaymentServiceApplication` (Chapter 4).

### @Import

1. **Meaning:** Adds specific configuration or component classes to the context.
2. **Why:** In slice tests (`@WebMvcTest`) only web classes are loaded; `@Import` adds the extra one you need.
3. **Internals:** The imported class is registered as a bean definition, like a scanned class.
4. **If removed:** The class is missing in that context: `NoSuchBeanDefinitionException`.
5. **Where:** On test classes or `@Configuration` classes.
6. **Mandatory?** No.
7. **Attributes:** `value` – the classes.
8. **Example:** `@WebMvcTest(PaymentController.class) @Import(CorrelationIdProvider.class)` (Chapter 4).

### @ConditionalOnProperty

1. **Meaning:** Create this bean only if a property has a given value.
2. **Why:** Turn features on or off by configuration, for example disable the SQS poller in tests.
3. **Internals:** Evaluated while bean definitions are registered, before any bean is created.
4. **If removed:** The bean is always created (the poller would run in every test).
5. **Where:** On `@Component`, `@Configuration` or `@Bean`.
6. **Mandatory?** No.
7. **Attributes:** `prefix`, `name`/`value`, `havingValue`, `matchIfMissing` (default `false`).
8. **Example:** `@ConditionalOnProperty(prefix = "app.aws", name = "polling-enabled", havingValue = "true",
   matchIfMissing = true)` (Chapter 8).

---

## 10.2 Web layer

### @RestController

1. **Meaning:** A web controller whose method return values are written to the HTTP body (as JSON).
2. **Why:** Builds REST APIs.
3. **Internals:** `@Controller` + `@ResponseBody`. `RequestMappingHandlerMapping` collects its
   `@...Mapping` methods at startup. Per request, `DispatcherServlet` finds the method, argument resolvers
   fill the parameters, and `MappingJackson2HttpMessageConverter` turns the return value into JSON.
4. **If removed:** No endpoints: every URL returns 404.
5. **Where:** Classes in a `controller` package.
6. **Mandatory?** Yes for REST controllers.
7. **Attributes:** `value` (bean name).
8. **Example:** `@RestController @RequestMapping("/api/accounts") public class AccountController` (Chapter 2).

### @RequestMapping

1. **Meaning:** Maps URLs (and optionally methods, headers, content types) to a class or method.
2. **Why:** A common base path for all methods in a controller.
3. **Internals:** The class-level path is combined with each method path.
4. **If removed:** Method paths become absolute (`/{id}` instead of `/api/accounts/{id}`).
5. **Where:** Usually on the controller class.
6. **Mandatory?** No.
7. **Attributes:** `path`/`value`, `method`, `params`, `headers`, `consumes`, `produces`.
8. **Example:** `@RequestMapping("/api/payments")` (Chapter 4).

### @GetMapping

1. **Meaning:** `@RequestMapping(method = GET)`. Reads data.
2. **Why:** Short and clear.
3. **Internals:** Registered as a handler for `GET` + the path.
4. **If removed:** The method is not reachable over HTTP.
5. **Where:** Controller methods that read.
6. **Mandatory?** One mapping annotation per endpoint method.
7. **Attributes:** `path`/`value`, `params`, `headers`, `produces`.
8. **Example:** `@GetMapping("/{accountNumber}")` (Chapter 2).

### @PostMapping

1. **Meaning:** `@RequestMapping(method = POST)`. Creates something.
2. **Why:** Standard method for "create" and "send a command".
3. **Internals:** Same as `@GetMapping` for `POST`.
4. **If removed:** `POST` to the path returns 404/405.
5. **Where:** Create endpoints.
6. **Mandatory?** For POST endpoints.
7. **Attributes:** `path`/`value`, `consumes`, `produces`, `headers`.
8. **Example:** `@PostMapping public ResponseEntity<AccountResponse> createAccount(...)` and
   `@PostMapping("/{accountNumber}/debits")` (Chapter 2).

### @PutMapping

1. **Meaning:** `@RequestMapping(method = PUT)`. Replaces or updates something.
2. **Why:** Standard method for updates.
3. **Internals:** Same as above for `PUT`.
4. **If removed:** `PUT` returns 405 Method Not Allowed.
5. **Where:** Update endpoints.
6. **Mandatory?** For PUT endpoints.
7. **Attributes:** `path`/`value`, `consumes`, `produces`.
8. **Example:** `@PutMapping("/{accountNumber}/status")` (Chapter 2).

### @DeleteMapping

1. **Meaning:** `@RequestMapping(method = DELETE)`.
2. **Why:** Standard method for deleting/closing.
3. **Internals:** Same as above for `DELETE`.
4. **If removed:** `DELETE` returns 405.
5. **Where:** Delete endpoints.
6. **Mandatory?** For DELETE endpoints.
7. **Attributes:** `path`/`value`.
8. **Example:** `@DeleteMapping("/{accountNumber}")` (Chapter 2).

### @PathVariable

1. **Meaning:** Takes a value from the URL path, e.g. `{accountNumber}`.
2. **Why:** Identify a resource in the URL.
3. **Internals:** `PathVariableMethodArgumentResolver` reads the matched template variable and converts it
   to the parameter type.
4. **If removed:** Spring treats the parameter as a request parameter or model attribute; the value is
   missing.
5. **Where:** Controller method parameters.
6. **Mandatory?** Yes for path values.
7. **Attributes:** `name`/`value`, `required` (default `true`).
8. **Example:** `getAccount(@PathVariable String accountNumber)` (Chapter 2).

### @RequestParam

1. **Meaning:** Takes a query parameter, e.g. `?page=0`.
2. **Why:** Filters, paging and options.
3. **Internals:** Reads `request.getParameter(...)` and converts the type.
4. **If removed:** For simple types Spring still binds by name, but you lose `required`/`defaultValue`
   control and clarity.
5. **Where:** Controller method parameters.
6. **Mandatory?** Recommended.
7. **Attributes:** `name`/`value`, `required` (default `true`), `defaultValue`.
8. **Example:** `@RequestParam(name = "status", defaultValue = "ACTIVE") AccountStatus status` (Chapter 2).

### @RequestBody

1. **Meaning:** Reads the HTTP body (JSON) into an object.
2. **Why:** Receive create/update requests.
3. **Internals:** An `HttpMessageConverter` (Jackson) deserializes the body based on `Content-Type`.
   With `@Valid` the object is validated next.
4. **If removed:** Spring binds query parameters instead; the JSON body is ignored and fields are `null`.
5. **Where:** One parameter per method.
6. **Mandatory?** Yes for JSON bodies.
7. **Attributes:** `required` (default `true`; an empty body gives 400).
8. **Example:** `createAccount(@Valid @RequestBody CreateAccountRequest request)` (Chapter 2).

### @RequestHeader

1. **Meaning:** Reads one HTTP header.
2. **Why:** Values like `X-Correlation-Id` or `X-Api-Key` travel in headers, not in the body.
3. **Internals:** `RequestHeaderMethodArgumentResolver`. A missing required header throws
   `MissingRequestHeaderException` (400 by default).
4. **If removed:** The parameter is not filled from the header.
5. **Where:** Controller method parameters.
6. **Mandatory?** Yes to read headers this way.
7. **Attributes:** `name`/`value`, `required` (default `true`), `defaultValue`.
8. **Example:** `@RequestHeader("X-Correlation-Id") String correlationId` (Chapter 2);
   `@RequestHeader(API_KEY_HEADER) String apiKey` with `API_KEY_HEADER = "X-Api-Key"` (Chapter 8).

### @ResponseStatus

1. **Meaning:** The HTTP status to return when the method finishes normally (or when an exception class
   annotated with it is thrown).
2. **Why:** `201 Created` for create, `204 No Content` for delete, etc.
3. **Internals:** `ServletInvocableHandlerMethod` sets the status before writing the body.
4. **If removed:** The default status is `200 OK`.
5. **Where:** Controller methods, `@ExceptionHandler` methods, exception classes.
6. **Mandatory?** No.
7. **Attributes:** `code`/`value`, `reason` (avoid it on methods: it sends an HTML error page instead of
   your body).
8. **Example:** `@ResponseStatus(HttpStatus.CREATED)` on `AwsPaymentController.create` (Chapter 8);
   `@ResponseStatus(HttpStatus.ACCEPTED)` (Chapter 6).

### @RestControllerAdvice

1. **Meaning:** A global class whose `@ExceptionHandler` methods apply to all controllers and write JSON.
2. **Why:** One place for error responses instead of `try/catch` in every controller.
3. **Internals:** `@ControllerAdvice` + `@ResponseBody`. `ExceptionHandlerExceptionResolver` looks here when a
   controller throws.
4. **If removed:** Exceptions reach Spring Boot's default error handling (a generic JSON with status 500).
5. **Where:** One class, e.g. `GlobalExceptionHandler`.
6. **Mandatory?** No, but standard practice.
7. **Attributes:** `basePackages`, `basePackageClasses`, `assignableTypes`, `annotations` (limit which
   controllers it covers).
8. **Example:** `@RestControllerAdvice public class GlobalExceptionHandler` (Chapter 2).

### @ExceptionHandler

1. **Meaning:** This method handles the listed exception types.
2. **Why:** Map each exception to the right status and a clear `ApiError` body.
3. **Internals:** The resolver picks the handler with the **closest** matching exception type (a handler for
   `AccountNotFoundException` wins over one for `RuntimeException`).
4. **If removed:** That exception is not handled: usually a 500.
5. **Where:** Methods in a `@RestControllerAdvice` (or in one controller).
6. **Mandatory?** No.
7. **Attributes:** `value` – the exception classes (default: the method parameter type); `produces`.
8. **Example:** `@ExceptionHandler(AccountNotFoundException.class) @ResponseStatus(HttpStatus.NOT_FOUND)`
   (Chapter 2).

---

## 10.3 Validation

All constraints come from `jakarta.validation.constraints` (Hibernate Validator, from
`spring-boot-starter-validation`). They all have the attributes `message`, `groups` and `payload`.

### @Valid

1. **Meaning:** "Validate this object (and its nested objects)."
2. **Why:** Triggers the constraints on a request body.
3. **Internals:** Before the controller method runs, the argument resolver calls the `Validator`. Errors
   throw `MethodArgumentNotValidException` (400), which our handler turns into `fieldErrors`.
4. **If removed:** No validation: invalid data reaches the service.
5. **Where:** Before `@RequestBody` parameters, and on nested fields.
6. **Mandatory?** Yes for validation to happen.
7. **Attributes:** None.
8. **Example:** `@Valid @RequestBody DebitRequest request` (Chapter 2).

### @Validated

1. **Meaning:** Spring's variant: enables method-level validation on a bean, or validation groups.
2. **Why:** Validate `@ConfigurationProperties` at startup or method parameters in services.
3. **Internals:** On a `@ConfigurationProperties` class, Boot validates after binding and fails startup if
   invalid. On other beans, `MethodValidationPostProcessor` creates a proxy.
4. **If removed:** The constraints on that class are not checked.
5. **Where:** On configuration-properties records or beans.
6. **Mandatory?** Only for those cases.
7. **Attributes:** `value` – validation groups.
8. **Example:** `@Validated @ConfigurationProperties(prefix = "payment.account-service") public record
   AccountServiceProperties(...)` (Chapter 4).

### @NotNull

1. **Meaning:** The value must not be `null`.
2. **Why:** Required fields such as `amount`.
3. **Internals:** Checked by the `Validator` when `@Valid`/`@Validated` triggers it.
4. **If removed:** `null` is accepted and may cause a `NullPointerException` later.
5. **Where:** Fields or record components of request DTOs.
6. **Mandatory?** No.
7. **Attributes:** `message`, `groups`, `payload`.
8. **Example:** `@NotNull @Positive @Digits(integer = 17, fraction = 2) BigDecimal amount` in
   `DebitRequest` (Chapter 2).

### @NotBlank

1. **Meaning:** A `String` must not be `null`, empty or only spaces.
2. **Why:** Names, IDs and codes.
3. **Internals:** Checks `value != null && !value.trim().isEmpty()`.
4. **If removed:** `""` and `"   "` are accepted.
5. **Where:** `String` fields.
6. **Mandatory?** No.
7. **Attributes:** `message`, `groups`, `payload`.
8. **Example:** `@NotBlank @Size(max = 100) String ownerName` in `CreateAccountRequest` (Chapter 2).

### @Size

1. **Meaning:** Length limits for a `String` or collection.
2. **Why:** Matches database column length; stops huge inputs.
3. **Internals:** Checks `min <= length <= max`; `null` is valid (combine with `@NotBlank`).
4. **If removed:** Too-long values fail later in the database.
5. **Where:** `String` and collection fields.
6. **Mandatory?** No.
7. **Attributes:** `min` (default 0), `max`, `message`.
8. **Example:** `@Size(max = 100)` on `ownerName` (Chapter 2); `@Size(max = 200)` on the reversal reason
   (Chapter 5).

### @Pattern

1. **Meaning:** A `String` must match a regular expression (the whole string).
2. **Why:** Formats like the 11-digit account number.
3. **Internals:** Uses `java.util.regex`; `null` is valid.
4. **If removed:** Any format is accepted.
5. **Where:** `String` fields.
6. **Mandatory?** No.
7. **Attributes:** `regexp`, `flags`, `message`.
8. **Example:** `@Pattern(regexp = "^\\d{11}$", message = "must be exactly 11 digits")` and
   `@Pattern(regexp = "^[A-Z]{3}$", message = "must be a 3-letter ISO currency code")` (Chapter 2).

### @Positive

1. **Meaning:** A number must be greater than 0.
2. **Why:** Payment amounts.
3. **Internals:** Works for `BigDecimal`, `int`, `long`, etc.; `null` is valid.
4. **If removed:** `0` and negative amounts are accepted.
5. **Where:** Numeric fields.
6. **Mandatory?** No.
7. **Attributes:** `message`, `groups`, `payload`.
8. **Example:** `@NotNull @Positive BigDecimal amount` in `CreatePaymentRequest` (Chapter 4).

### @PositiveOrZero

1. **Meaning:** A number must be 0 or greater.
2. **Why:** Opening balances may be zero.
3. **Internals:** Same as `@Positive`, allowing 0.
4. **If removed:** Negative values are accepted.
5. **Where:** Numeric fields.
6. **Mandatory?** No.
7. **Attributes:** `message`, `groups`, `payload`.
8. **Example:** `@PositiveOrZero` on the opening balance in `CreateAccountRequest` (Chapter 2).

### @DecimalMin

1. **Meaning:** A decimal must be at least a value (given as a string for exactness).
2. **Why:** Minimum amounts such as `0.01`.
3. **Internals:** Compares with `BigDecimal`; `inclusive = false` means "greater than".
4. **If removed:** Smaller amounts are accepted.
5. **Where:** `BigDecimal` fields.
6. **Mandatory?** No.
7. **Attributes:** `value`, `inclusive` (default `true`), `message`.
8. **Example:** `@NotNull @DecimalMin(value = "0.01") @Digits(integer = 15, fraction = 2) BigDecimal amount`
   (Chapter 8).

### @Digits

1. **Meaning:** Limits the number of digits before and after the decimal point.
2. **Why:** Money has at most 2 decimals; matches `DECIMAL(19,2)` columns.
3. **Internals:** Checks the integer and fraction digit counts of the `BigDecimal`.
4. **If removed:** `10.005` is accepted and rounded or rejected by the database later.
5. **Where:** `BigDecimal` fields.
6. **Mandatory?** No.
7. **Attributes:** `integer`, `fraction`, `message`.
8. **Example:** `@Digits(integer = 17, fraction = 2) BigDecimal amount` (Chapter 2).

---

## 10.4 JPA and transactions

### @Entity

1. **Meaning:** This class is a database table row managed by JPA (Hibernate).
2. **Why:** Save and load objects without writing SQL.
3. **Internals:** At startup Hibernate scans entities and builds metadata (table, columns, types). The
   `EntityManager` tracks loaded entities in the **persistence context**; at commit, changed fields are
   written automatically (**dirty checking**). Hibernate needs a no-argument constructor (it can be
   `protected`) and creates proxies for lazy loading, so the class must not be `final`.
4. **If removed:** `Not a managed type: class Account` when the repository is created.
5. **Where:** Domain classes in an `entity`/`domain` package. Not records (they are final and immutable).
6. **Mandatory?** Yes for JPA classes.
7. **Attributes:** `name` (entity name used in JPQL).
8. **Example:** `@Entity @Table(name = "accounts") public class Account` (Chapter 2).

Related mapping annotations used with `@Entity`:

### @Table

1. **Meaning:** Table name and table-level settings.
2. **Why:** Use a plural table name, add indexes and unique constraints.
3. **Internals:** Used by Hibernate for SQL and by `ddl-auto` schema generation.
4. **If removed:** The table name defaults to the entity name (`account`).
5. **Where:** On the entity class.
6. **Mandatory?** No.
7. **Attributes:** `name`, `schema`, `uniqueConstraints`, `indexes`.
8. **Example:** `@Table(name = "accounts")` (Chapter 2); `@Table(name = "ledger_entries", indexes =
   @Index(name = "idx_ledger_account", columnList = "account_number"))` (Chapter 5).

### @Index

1. **Meaning:** A database index, declared inside `@Table`.
2. **Why:** Fast lookups (e.g. ledger lines by `account_number`); `unique = true` also enforces uniqueness.
3. **Internals:** Only used when Hibernate creates the schema (`ddl-auto`); with Flyway you write the index
   in SQL.
4. **If removed:** No index is generated: slower queries, and no unique protection.
5. **Where:** In `@Table(indexes = ...)`.
6. **Mandatory?** No.
7. **Attributes:** `name`, `columnList`, `unique`.
8. **Example:** `@Index(name = "idx_ledger_account", columnList = "account_number")` (Chapter 5).

### @Id

1. **Meaning:** The primary key field.
2. **Why:** JPA needs to identify each row.
3. **Internals:** Used for `findById`, the persistence-context cache and `isNew` checks.
4. **If removed:** `No identifier specified for entity`.
5. **Where:** One field per entity.
6. **Mandatory?** Yes.
7. **Attributes:** None.
8. **Example:** `@Id @GeneratedValue(strategy = GenerationType.IDENTITY) private Long id;` (Chapter 2).

### @GeneratedValue

1. **Meaning:** The database (or Hibernate) generates the key.
2. **Why:** You do not choose IDs yourself.
3. **Internals:** `IDENTITY` uses an auto-increment column: Hibernate must `INSERT` immediately to get the ID.
4. **If removed:** You must set the ID before `save`, or `save` treats the entity as existing.
5. **Where:** With `@Id`.
6. **Mandatory?** No (not for natural keys).
7. **Attributes:** `strategy` (`IDENTITY`, `SEQUENCE`, `UUID`, `AUTO`), `generator`.
8. **Example:** `@GeneratedValue(strategy = GenerationType.IDENTITY)` (Chapter 2).

### @Column

1. **Meaning:** Column details for a field.
2. **Why:** Column name, `NOT NULL`, uniqueness, length, and **precision/scale for money**.
3. **Internals:** Used for SQL and schema generation. `nullable = false` is a schema hint, not validation.
4. **If removed:** Defaults: column name = field name, nullable, `VARCHAR(255)`, and a default decimal
   scale that may cut øre.
5. **Where:** Entity fields.
6. **Mandatory?** No, but needed for money columns.
7. **Attributes:** `name`, `nullable`, `unique`, `length`, `precision`, `scale`, `updatable`, `insertable`.
8. **Example:** `@Column(nullable = false, precision = 19, scale = 2) private BigDecimal balance;` and
   `@Column(name = "account_number", nullable = false, unique = true, length = 11)` (Chapter 2).

### @Enumerated

1. **Meaning:** How an enum is stored.
2. **Why:** `EnumType.STRING` stores `"ACTIVE"`; the default `ORDINAL` stores `0`, which breaks if you
   reorder the enum.
3. **Internals:** Hibernate converts between enum and column value.
4. **If removed:** Stored as `ORDINAL` numbers.
5. **Where:** Enum fields of entities.
6. **Mandatory?** No, but always use `STRING`.
7. **Attributes:** `value` (`EnumType.STRING` / `ORDINAL`).
8. **Example:** `@Enumerated(EnumType.STRING) private AccountStatus status;` (Chapter 2).

### @Version

1. **Meaning:** A version number for **optimistic locking**.
2. **Why:** Two transfers updating the same balance at the same time must not overwrite each other.
3. **Internals:** Hibernate adds `WHERE version = ?` to every `UPDATE` and increments it. If 0 rows
   change, it throws `ObjectOptimisticLockingFailureException`.
4. **If removed:** Last write wins: lost updates on balances.
5. **Where:** One numeric field per entity.
6. **Mandatory?** No, but important for balances.
7. **Attributes:** None.
8. **Example:** `@Version private Long version;` (Chapter 2).

### @ManyToOne

1. **Meaning:** Many rows of this entity point to one row of another entity.
2. **Why:** Example: many transactions belong to one account.
3. **Internals:** Stored as a foreign-key column. Default fetch is `EAGER`; use `LAZY` to avoid extra joins.
4. **If removed:** Hibernate cannot map the field (`Could not determine type`).
5. **Where:** On the "child" side.
6. **Mandatory?** For entity references.
7. **Attributes:** `fetch`, `optional`, `cascade`.
8. **Example:** `@ManyToOne(fetch = FetchType.LAZY, optional = false) @JoinColumn(name = "account_id")
   private Account account;` (Chapter 2).

### @OneToMany

1. **Meaning:** One entity has a collection of child entities.
2. **Why:** Navigate from an account to its transactions.
3. **Internals:** `mappedBy` says the child owns the foreign key; default fetch is `LAZY`.
4. **If removed:** No collection mapping (and an error if the field stays).
5. **Where:** On the "parent" side.
6. **Mandatory?** Only if you need the collection.
7. **Attributes:** `mappedBy`, `cascade`, `orphanRemoval`, `fetch`.
8. **Example:** `@OneToMany(mappedBy = "account", cascade = CascadeType.ALL, orphanRemoval = true)` on
   the transactions list of `Account` (Chapter 2).

### @JoinColumn

1. **Meaning:** The foreign-key column name for a relationship.
2. **Why:** Clear column names like `account_id`.
3. **Internals:** Used in SQL joins and schema generation.
4. **If removed:** Default name `account_id` (field + `_` + key); fine, but implicit.
5. **Where:** With `@ManyToOne`.
6. **Mandatory?** No.
7. **Attributes:** `name`, `nullable`, `referencedColumnName`, `foreignKey`.
8. **Example:** `@JoinColumn(name = "account_id", nullable = false)` (Chapter 2).

### @Transactional

1. **Meaning:** Run the method in one database transaction: all or nothing.
2. **Why:** A transfer must debit and credit together, or neither.
3. **Internals:** Spring creates a **proxy**. Before the method: get a connection, `begin`. After: `commit`,
   or `rollback` on a `RuntimeException`/`Error`. **Checked exceptions do not roll back** unless listed in
   `rollbackFor`. Self-invocation (`this.method()`) skips the proxy, so no transaction starts.
4. **If removed:** Each repository call is its own transaction: partial updates, and lazy loading outside
   a session fails.
5. **Where:** Public service methods (or the service class). Not on controllers.
6. **Mandatory?** For multi-step writes.
7. **Attributes:** `readOnly`, `propagation` (default `REQUIRED`), `isolation`, `timeout`, `rollbackFor`,
   `noRollbackFor`, `transactionManager`.
8. **Example:** `@Transactional public boolean recordCompleted(PaymentCompletedEvent event)` (Chapter 5);
   `@Transactional(readOnly = true)` for reads (Chapters 2 and 5).

---

## 10.5 Resilience and HTTP clients

### @EnableRetry

1. **Meaning:** Turns on Spring Retry's annotation support.
2. **Why:** `@Retryable` only works with it.
3. **Internals:** Registers a post-processor that wraps beans with `@Retryable` methods in a proxy.
4. **If removed:** `@Retryable` is ignored silently: no retries.
5. **Where:** Main class or a `@Configuration`.
6. **Mandatory?** Yes when using `@Retryable`.
7. **Attributes:** `proxyTargetClass`, `order`.
8. **Example:** `@EnableRetry` on `PaymentServiceApplication` (Chapter 4).

### @Retryable

1. **Meaning:** Call the method again if it throws a listed exception (Spring Retry,
   `org.springframework.retry.annotation`).
2. **Why:** Temporary errors (timeouts, 503) often succeed on the second try.
3. **Internals:** The retry proxy catches the exception, waits (see `@Backoff`) and calls again up to
   `maxAttempts` (this count **includes** the first call). Then it rethrows or calls a `@Recover` method.
4. **If removed:** One attempt only.
5. **Where:** Public methods of beans that call other services.
6. **Mandatory?** No.
7. **Attributes:** `retryFor`, `noRetryFor`, `maxAttempts` (default 3), `maxAttemptsExpression`, `backoff`,
   `recover`.
8. **Example:** `@Retryable(retryFor = AccountServiceUnavailableException.class, maxAttemptsExpression =
   "${payment.retry.max-attempts}", backoff = @Backoff(delayExpression = "${payment.retry.initial-delay-ms}",
   multiplier = 2))` (Chapter 4).

**Never retry non-idempotent calls** (like "debit account") unless the call carries an idempotency key.

### @Backoff

1. **Meaning:** The wait between retry attempts.
2. **Why:** Immediate retries make an overloaded service worse.
3. **Internals:** `delay` × `multiplier`ⁿ, capped by `maxDelay`; `random` adds jitter.
4. **If removed:** Default fixed delay of 1000 ms.
5. **Where:** Inside `@Retryable(backoff = ...)`.
6. **Mandatory?** No.
7. **Attributes:** `delay`/`delayExpression`, `maxDelay`, `multiplier`, `random`.
8. **Example:** `@Backoff(delayExpression = "${payment.retry.initial-delay-ms}", multiplier = 2)` → with
   200 ms: wait 200 ms, then 400 ms (Chapter 4).

### @CircuitBreaker

1. **Meaning:** Resilience4j circuit breaker (`io.github.resilience4j.circuitbreaker.annotation`).
2. **Why:** When a service keeps failing, stop calling it for a while and fail fast.
3. **Internals:** An AOP aspect records results in a sliding window. Above `failureRateThreshold` the circuit
   **opens**: calls fail at once with `CallNotPermittedException` (or go to the fallback). After
   `waitDurationInOpenState` it is **half-open** and lets test calls through. Needs `spring-boot-starter-aop`.
4. **If removed:** Every call waits for the timeout even when the service is down.
5. **Where:** Public methods of client beans.
6. **Mandatory?** No.
7. **Attributes:** `name` (matches `resilience4j.circuitbreaker.instances.<name>`), `fallbackMethod`
   (same parameters plus a `Throwable`).
8. **Example:** `@CircuitBreaker(name = "accountService", fallbackMethod = "debitFallback")` on
   `AccountGateway` (Chapter 4).

### @EnableFeignClients

1. **Meaning:** Scans for `@FeignClient` interfaces and creates implementations.
2. **Why:** Declarative HTTP clients.
3. **Internals:** Registers a factory bean per interface that builds a proxy at startup.
4. **If removed:** `No qualifying bean of type AccountFeignApi`.
5. **Where:** Main class or a `@Configuration`.
6. **Mandatory?** Yes with Feign.
7. **Attributes:** `basePackages`, `clients`, `defaultConfiguration`.
8. **Example:** `@EnableFeignClients(basePackageClasses = AccountFeignApi.class)` on `FeignConfig` (Chapter 4).

### @FeignClient

1. **Meaning:** An interface that becomes an HTTP client; methods use Spring MVC annotations.
2. **Why:** Less code than building requests by hand.
3. **Internals:** Each method call is turned into an HTTP request using the mapping annotations;
   the response JSON is decoded to the return type.
4. **If removed:** No implementation is created.
5. **Where:** On interfaces.
6. **Mandatory?** Yes for Feign clients.
7. **Attributes:** `name`/`value`, `url`, `path`, `configuration`, `fallback`, `fallbackFactory`,
   `dismiss404`.
8. **Example:** `@FeignClient(name = "account-service", url = "${payment.account-service.base-url}")`
   (Chapter 4).

---

## 10.6 Messaging

### @EnableKafka

1. **Meaning:** Turns on detection of `@KafkaListener` methods.
2. **Why:** Creates listener containers for annotated methods.
3. **Internals:** Registers `KafkaListenerAnnotationBeanPostProcessor`. Spring Boot's auto-configuration
   already adds it; we write it to make the setup explicit when we define our own container factory.
4. **If removed:** With Boot auto-configuration: still works. Without Boot: listeners never start.
5. **Where:** A `@Configuration` class.
6. **Mandatory?** Not with Spring Boot.
7. **Attributes:** None.
8. **Example:** `@EnableKafka @Configuration public class KafkaConsumerConfig` (Chapter 5).

### @KafkaListener

1. **Meaning:** Consume records from Kafka topics.
2. **Why:** Event-driven processing without writing the poll loop.
3. **Internals:** A `ConcurrentMessageListenerContainer` per listener runs a thread per `concurrency` that
   calls `poll()`, deserializes, calls your method, and commits offsets according to the `AckMode`. Errors go
   to the container's error handler (`DefaultErrorHandler` → retries → DLT).
4. **If removed:** Nothing reads the topic.
5. **Where:** On a method, or on a class combined with `@KafkaHandler` methods.
6. **Mandatory?** Yes for annotation-based consumers.
7. **Attributes:** `id`, `topics`, `topicPattern`, `groupId`, `containerFactory`, `concurrency`,
   `autoStartup`, `properties`.
8. **Example:** `@KafkaListener(id = "ledgerPaymentEvents", topics = "${app.kafka.topic}",
   groupId = "${app.kafka.consumer-group}")` on `PaymentEventListener` (Chapter 5).

### @KafkaHandler

1. **Meaning:** In a class-level `@KafkaListener`, one method per payload type.
2. **Why:** One topic carries `PaymentCompletedEvent` and `PaymentReversedEvent`.
3. **Internals:** After deserialization, Spring picks the method whose parameter type matches the payload.
4. **If removed:** No method matches: the record fails and goes to the error handler.
5. **Where:** Methods inside a class annotated with `@KafkaListener`.
6. **Mandatory?** For class-level listeners.
7. **Attributes:** `isDefault` – fallback for unknown types.
8. **Example:** `@KafkaHandler public void onPaymentCompleted(@Payload PaymentCompletedEvent event, ...)`
   (Chapter 5).

### @Payload

1. **Meaning:** This parameter is the message body.
2. **Why:** Makes it clear when other parameters are headers.
3. **Internals:** Resolved by the messaging argument resolvers; can trigger validation.
4. **If removed:** A single unannotated parameter is still treated as the payload.
5. **Where:** Listener method parameters.
6. **Mandatory?** No.
7. **Attributes:** `value` (expression), `required`.
8. **Example:** `@Payload PaymentCompletedEvent event` (Chapter 5).

### @Header

1. **Meaning:** Injects one message header (`org.springframework.messaging.handler.annotation.Header`).
2. **Why:** Read the Kafka key, partition or offset for logging and idempotency.
3. **Internals:** Reads from the converted `Message` headers, e.g. `KafkaHeaders.RECEIVED_KEY`.
4. **If removed:** The parameter would be treated as a second payload: the method fails.
5. **Where:** Listener method parameters.
6. **Mandatory?** To read headers.
7. **Attributes:** `name`/`value`, `required`, `defaultValue`.
8. **Example:** `@Header(KafkaHeaders.RECEIVED_PARTITION) int partition` and
   `@Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String key` (Chapter 5).

### @RabbitListener

1. **Meaning:** Consume messages from RabbitMQ queues.
2. **Why:** Same idea as `@KafkaListener` for RabbitMQ.
3. **Internals:** A `SimpleMessageListenerContainer` consumes from the queue, converts the JSON with the
   `MessageConverter`, calls your method, and acks. Throwing rejects the message; with
   `default-requeue-rejected: false` it goes to the dead-letter exchange.
4. **If removed:** Messages stay in the queue.
5. **Where:** Bean methods.
6. **Mandatory?** For annotation-based consumers.
7. **Attributes:** `queues`, `id`, `containerFactory`, `concurrency`, `ackMode`, `bindings`.
8. **Example:** `@RabbitListener(id = "paymentCompletedListener", queues = "${app.rabbit.queue}")` (Chapter 6).

---

## 10.7 Scheduling

### @EnableScheduling

1. **Meaning:** Turns on `@Scheduled` methods.
2. **Why:** Run tasks repeatedly (polling SQS).
3. **Internals:** Registers `ScheduledAnnotationBeanPostProcessor` and a task scheduler.
4. **If removed:** `@Scheduled` methods never run.
5. **Where:** Main class or a `@Configuration`.
6. **Mandatory?** Yes with `@Scheduled`.
7. **Attributes:** None.
8. **Example:** `@EnableScheduling` on `AccountAwsConsumerApplication` (Chapter 8).

### @Scheduled

1. **Meaning:** Run this method on a schedule.
2. **Why:** Periodic polling or clean-up.
3. **Internals:** The scheduler calls the method. `fixedDelay` waits **after** each run ends (no overlap);
   `fixedRate` starts at fixed intervals.
4. **If removed:** The method is never called automatically.
5. **Where:** No-argument `void` methods of beans.
6. **Mandatory?** For scheduled work.
7. **Attributes:** `fixedDelay`/`fixedDelayString`, `fixedRate`, `initialDelay`, `cron`, `zone`, `timeUnit`.
8. **Example:** `@Scheduled(fixedDelayString = "${app.aws.poll-delay-ms:1000}")` (Chapter 8).

---

## 10.8 Testing

### @Test

1. **Meaning:** A JUnit 5 test method (`org.junit.jupiter.api.Test`).
2. **Why:** Tells JUnit which methods to run.
3. **Internals:** The JUnit Platform (started by Maven Surefire) finds these methods, creates a **new
   instance** of the test class for each, runs `@BeforeEach`, the test, then `@AfterEach`.
4. **If removed:** The method is not run; no failure is reported either.
5. **Where:** Non-private `void` methods in test classes.
6. **Mandatory?** Yes for each test.
7. **Attributes:** None (JUnit 5).
8. **Example:** `@Test void createAccountSavesNewActiveAccount() { ... }` (Chapter 3).

### @BeforeEach

1. **Meaning:** Runs before every test method.
2. **Why:** Fresh setup (mocks, data) per test.
3. **Internals:** Called on the new test instance before each `@Test`.
4. **If removed:** Setup does not run: fields are `null` or contain data from nowhere.
5. **Where:** Test classes.
6. **Mandatory?** No.
7. **Attributes:** None.
8. **Example:** `@BeforeEach void setUp() { context = mock(Context.class); ... }` (Chapter 9).

### @AfterEach

1. **Meaning:** Runs after every test method.
2. **Why:** Clean up shared state (database rows) so tests do not affect each other.
3. **Internals:** Runs even when the test fails.
4. **If removed:** Leftover data can make later tests fail.
5. **Where:** Test classes.
6. **Mandatory?** No.
7. **Attributes:** None.
8. **Example:** `@AfterEach` in the gRPC tests shuts down the in-process server and channel (Chapter 7).

### @ExtendWith

1. **Meaning:** Adds a JUnit 5 extension.
2. **Why:** `MockitoExtension` creates `@Mock` and `@InjectMocks` objects.
3. **Internals:** The extension hooks into the test lifecycle (before each test it initializes mocks; after
   it checks for unused stubs).
4. **If removed:** `@Mock` fields stay `null`.
5. **Where:** Test classes.
6. **Mandatory?** For Mockito annotations in plain unit tests.
7. **Attributes:** `value` – extension classes.
8. **Example:** `@ExtendWith(MockitoExtension.class) class AccountServiceTest` (Chapter 3).

### @Mock

1. **Meaning:** Create a Mockito mock (a fake) for this field.
2. **Why:** Test a class without its real dependencies (no database).
3. **Internals:** Mockito generates a subclass/inline mock; unstubbed methods return defaults (`null`, `0`,
   empty).
4. **If removed:** The field is `null`.
5. **Where:** Fields of tests using `MockitoExtension`.
6. **Mandatory?** No (you can call `mock(...)`).
7. **Attributes:** `answer`, `name`, `strictness`.
8. **Example:** `@Mock AccountRepository accountRepository;` (Chapter 3).

### @InjectMocks

1. **Meaning:** Create the class under test and inject the `@Mock` fields into it.
2. **Why:** Less setup code.
3. **Internals:** Tries constructor injection first (largest constructor), then setters, then fields.
4. **If removed:** The field is `null`; create it with `new` yourself.
5. **Where:** One field per test class.
6. **Mandatory?** No (`new AccountService(repository)` is often clearer).
7. **Attributes:** None.
8. **Example:** `@InjectMocks AccountService accountService;` (Chapter 3).

### @SpringBootTest

1. **Meaning:** Start the **full** application context for a test.
2. **Why:** Integration tests across layers (controller → service → database).
3. **Internals:** Finds the `@SpringBootApplication` class, starts the context once, and **caches** it for
   other test classes with the same configuration.
4. **If removed:** No Spring context: `@Autowired` fields are `null`.
5. **Where:** Integration test classes.
6. **Mandatory?** For full-context tests.
7. **Attributes:** `webEnvironment` (`MOCK` default, `RANDOM_PORT`, `DEFINED_PORT`, `NONE`), `properties`,
   `classes`, `args`.
8. **Example:** `@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)` on
   `AccountApiIntegrationTest` (Chapter 3); `@SpringBootTest(properties = "app.aws.polling-enabled=false")`
   (Chapter 8).

### @WebMvcTest

1. **Meaning:** A **slice** test: only the web layer (controllers, advice, Jackson, validation).
2. **Why:** Fast controller tests without database.
3. **Internals:** Loads only MVC-related beans and auto-configures `MockMvc`. Services must be mocked with
   `@MockitoBean`.
4. **If removed:** No context and no `MockMvc`.
5. **Where:** Controller test classes.
6. **Mandatory?** For slice tests.
7. **Attributes:** `controllers`/`value`, `properties`.
8. **Example:** `@WebMvcTest(AccountController.class)` (Chapter 3).

### @AutoConfigureMockMvc

1. **Meaning:** Adds a `MockMvc` bean to a `@SpringBootTest`.
2. **Why:** Send HTTP requests to the app in memory, without a real port.
3. **Internals:** Builds `MockMvc` from the web application context, including filters.
4. **If removed:** `No qualifying bean of type MockMvc`.
5. **Where:** With `@SpringBootTest`.
6. **Mandatory?** To inject `MockMvc` there.
7. **Attributes:** `addFilters` (default `true`), `print`.
8. **Example:** `@SpringBootTest @AutoConfigureMockMvc` on `PaymentEventProducerIntegrationTest` (Chapter 5).

### @MockitoBean (the modern replacement for @MockBean)

1. **Meaning:** Replace (or add) a bean in the Spring test context with a Mockito mock
   (`org.springframework.test.context.bean.override.mockito.MockitoBean`).
2. **Why:** In `@WebMvcTest` the service bean does not exist; in `@SpringBootTest` you may want to fake a
   remote client.
3. **Internals:** Spring Framework's bean-override support replaces the bean definition before the context
   starts, and resets the mock after each test. The mock configuration is part of the context cache key.
4. **If removed:** `NoSuchBeanDefinitionException` (in slice tests) or the real bean is used.
5. **Where:** Fields in Spring test classes.
6. **Mandatory?** No.
7. **Attributes:** `name`/`value`, `types`, `reset`, `answers`, `extraInterfaces`, `serializable`.
8. **Example:** `@MockitoBean AccountService accountService;` (Chapter 3). `@MockBean` from Spring Boot is
   **deprecated since Boot 3.4**; use `@MockitoBean` in new code.

### @TestPropertySource

1. **Meaning:** Override properties for one test class.
2. **Why:** Test-specific settings (a different URL, a feature flag).
3. **Internals:** Adds a property source with the **highest** priority for that test context.
4. **If removed:** Normal `application.yml` values are used.
5. **Where:** Spring test classes.
6. **Mandatory?** No.
7. **Attributes:** `properties`, `locations`.
8. **Example:** `@TestPropertySource(properties = "payment.account-client.type=feign")` (Chapter 4);
   `@TestPropertySource(properties = "app.kafka.retry-interval=100ms")` (Chapter 5).

### @DynamicPropertySource

1. **Meaning:** Register properties whose values are known only at runtime.
2. **Why:** WireMock or embedded brokers start on a random port.
3. **Internals:** Spring calls the `static` method with a `DynamicPropertyRegistry` before the context starts.
4. **If removed:** The app uses the configured URL, not the test server.
5. **Where:** `static void` methods in Spring test classes.
6. **Mandatory?** For runtime-only values.
7. **Attributes:** None.
8. **Example:** `@DynamicPropertySource static void accountServiceProperties(DynamicPropertyRegistry registry)`
   with `registry.add("payment.account-service.base-url", ...)` and
   `registry.add("payment.retry.initial-delay-ms", () -> "10")` (Chapter 4).

### @EmbeddedKafka

1. **Meaning:** Start an in-memory Kafka broker for the test (`spring-kafka-test`).
2. **Why:** Real Kafka behavior without Docker.
3. **Internals:** Starts a broker before the context and sets `spring.embedded.kafka.brokers`; creates the
   listed topics.
4. **If removed:** The app tries to connect to `localhost:9092` and the test hangs or fails.
5. **Where:** Kafka integration test classes.
6. **Mandatory?** For embedded broker tests.
7. **Attributes:** `partitions`, `topics`, `bootstrapServersProperty`, `brokerProperties`, `count`.
8. **Example:** `@EmbeddedKafka(partitions = 3, topics = {"payments.events", "payments.events.DLT"},
   bootstrapServersProperty = "spring.kafka.bootstrap-servers")` (Chapter 5).

---

## 10.9 Java and Jackson

### @Override

1. **Meaning:** This method overrides or implements a method from a parent type.
2. **Why:** Catches typos in method names and parameters at compile time.
3. **Internals:** Only the compiler reads it; it is not in the bytecode at runtime.
4. **If removed:** The code still runs, but a typo creates a new method silently.
5. **Where:** Every overriding method (`handleRequest`, `toString`, `log`).
6. **Mandatory?** No, but always use it.
7. **Attributes:** None.
8. **Example:** `@Override public SQSBatchResponse handleRequest(SQSEvent event, Context context)` (Chapter 9).

### @SuppressWarnings

1. **Meaning:** Hide a specific compiler warning.
2. **Why:** When you know an unchecked cast or similar is safe.
3. **Internals:** Compiler only.
4. **If removed:** The warning shows again; behavior does not change.
5. **Where:** As close to the code as possible (a method or variable, not the whole class).
6. **Mandatory?** No.
7. **Attributes:** `value` – e.g. `"unchecked"`.
8. **Example:** The Java classes generated from the `.proto` file contain `@SuppressWarnings("serial")`
   and `@SuppressWarnings({"unused"})` (Chapter 7, `target/generated-sources`).

### @JsonIgnoreProperties

1. **Meaning:** Jackson setting for unknown or ignored JSON fields.
2. **Why:** With `ignoreUnknown = true`, a new field added by another service does not break this one.
3. **Internals:** Jackson skips unknown properties instead of throwing `UnrecognizedPropertyException`.
4. **If removed:** Unknown fields fail deserialization (unless the `ObjectMapper` is configured not to fail;
   Spring Boot's default mapper already does not fail).
5. **Where:** DTOs/records received from other services.
6. **Mandatory?** No.
7. **Attributes:** `ignoreUnknown`, `value` (names to ignore), `allowGetters`, `allowSetters`.
8. **Example:** `@JsonIgnoreProperties(ignoreUnknown = true) public record RemoteAccountError(String code,
   String message)` (Chapter 4).

---

[← Chapter 9](09-aws-lambda.md) | [Back to README](../README.md)
