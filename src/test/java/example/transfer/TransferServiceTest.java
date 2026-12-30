package example.transfer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Проверяет транзакции и ограничения в PostgreSQL. Отправка в Kafka заменена заглушкой,
 * чтобы вручную задать результат и момент её завершения.
 */
@Testcontainers
@SpringBootTest(
    classes = TransferServiceTest.TestConfig.class,
    webEnvironment = SpringBootTest.WebEnvironment.NONE
)
class TransferServiceTest {
    @Container
    static final PostgreSQLContainer<?> DATABASE = new PostgreSQLContainer<>("postgres:16");

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
    }

    private static final UUID CLIENT_ID = UUID.randomUUID();
    private static final UUID SOURCE_ID = UUID.randomUUID();
    private static final UUID DESTINATION_ID = UUID.randomUUID();
    private static final BigDecimal INITIAL_BALANCE = new BigDecimal("200");
    private static final String TOPIC = "transfer-created";

    @Autowired private TransferService service;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private PlatformTransactionManager transactions;
    @Autowired private TransferOutboxPublisher publisher;
    @Autowired private KafkaTemplate<String, TransferCreated> kafka;

    @BeforeEach
    void setUp() {
        jdbc.update("delete from transfer_outbox");
        jdbc.update("delete from transfer_idempotency");
        jdbc.update("delete from transfer_record");
        jdbc.update("delete from account");
        jdbc.update("insert into account (id, balance) values (?, ?)", SOURCE_ID, INITIAL_BALANCE);
        jdbc.update("insert into account (id, balance) values (?, ?)", DESTINATION_ID, BigDecimal.ZERO);
        reset(kafka);
        when(kafka.send(eq(TOPIC), anyString(), any(TransferCreated.class)))
            .thenReturn(CompletableFuture.completedFuture(null));
    }

    /**
     * На счёте 200. Перевод на 150 фиксируется в БД до того, как приходит
     * запрос на перевод 100 с другим ключом идемпотентности.
     *
     * <p>Ожидаем: первый запрос возвращает {@code PENDING}, второй завершается
     * ошибкой {@link InsufficientFunds}. В БД остаётся один перевод, на счёте — 50.
     */
    @Test
    void sequentialRequestsUseTheCommittedBalance() {
        assertThat(service.create(command("150"), "first").status()).isEqualTo("PENDING");
        assertThatThrownBy(() -> service.create(command("100"), "second"))
            .isInstanceOf(InsufficientFunds.class);
        assertThat(transferCount()).isEqualTo(1);
        assertThat(keyCount()).isEqualTo(1);
        assertThat(outboxCount()).isEqualTo(1);
        assertThat(balance()).isEqualByComparingTo("50");
    }

    /**
     * Запрос на перевод 100 ждёт, пока завершится транзакция перевода на 150 с другим ключом.
     *
     * <p>При исходном балансе 200 второй запрос отклоняется. В базе остаётся один перевод,
     * на счёте — 50.
     */
    @Test
    void concurrentRequestsWithDifferentKeysCannotBothSpendTheSameBalance() {
        var responses = runOverlapping(command("150"), "first", command("100"), "second");

        assertAll(
            () -> assertThat(responses.first().status()).isEqualTo("PENDING"),
            () -> assertThatThrownBy(responses.second()::join).hasCauseInstanceOf(InsufficientFunds.class),
            () -> assertThat(transferCount()).as("committed transfers").isEqualTo(1),
            () -> assertThat(balance()).isEqualByComparingTo("50")
        );
    }

    /**
     * Два запроса с разными ключами пытаются перевести 150 и 50 со счёта с балансом 200.
     * Денег хватает на оба перевода: в БД остаются две записи и нулевой остаток.
     */
    @Test
    void concurrentRequestsWithDifferentKeysBothSucceedWhenFundsCoverBoth() {
        var responses = runOverlapping(command("150"), "first", command("50"), "second");

        assertAll(
            () -> assertThat(responses.first().status()).isEqualTo("PENDING"),
            () -> assertThat(responses.second().join().status()).isEqualTo("PENDING"),
            () -> assertThat(transferCount()).isEqualTo(2),
            () -> assertThat(balance()).isZero()
        );
    }

    /**
     * Два запроса на перевод 100 одновременно приходят с одинаковым ключом и параметрами.
     *
     * <p>Ожидаем: оба запроса возвращают один и тот же ID. В БД остаётся один перевод,
     * одна запись для отправки в Kafka, а на счёте — 100.
     */
    @Test
    void concurrentRequestsWithTheSameKeyReturnTheSameTransfer() {
        var command = command("100");
        var responses = runOverlapping(command, "same-key", command, "same-key");

        assertAll(
            () -> assertThat(responses.second().join()).isEqualTo(responses.first()),
            () -> assertThat(transferCount()).as("committed transfers").isEqualTo(1),
            () -> assertThat(keyCount()).isEqualTo(1),
            () -> assertThat(outboxCount()).isEqualTo(1),
            () -> assertThat(balance()).isEqualByComparingTo("100")
        );
    }

    /** Повтор с другой суммой не создаёт ещё один перевод, а эквивалентная сумма возвращает исходный ID. */
    @Test
    void reusedKeyMustHaveTheSameRequest() {
        var first = service.create(command("100"), "same-key");

        assertThat(service.create(command("100.00"), "same-key")).isEqualTo(first);
        assertThatThrownBy(() -> service.create(command("50"), "same-key"))
            .isInstanceOf(IdempotencyConflict.class);
        assertThat(transferCount()).isEqualTo(1);
        assertThat(outboxCount()).isEqualTo(1);
        assertThat(balance()).isEqualByComparingTo("100");
    }

    /** Одинаковый ключ не связывает операции разных клиентов. */
    @Test
    void theSameKeyCanBeUsedByDifferentClients() {
        var first = service.create(command("100"), "shared-key");
        var second = service.create(new CreateTransfer(
            UUID.randomUUID(), SOURCE_ID, DESTINATION_ID, new BigDecimal("100"), "USD"), "shared-key");

        assertThat(first.id()).isNotEqualTo(second.id());
        assertThat(keyCount()).isEqualTo(2);
        assertThat(transferCount()).isEqualTo(2);
        assertThat(outboxCount()).isEqualTo(2);
        assertThat(balance()).isZero();
    }

    /** Отрицательная сумма отклоняется без изменения баланса и без новых записей в БД. */
    @Test
    void negativeAmountDoesNotChangeTheBalanceOrCreateATransfer() {
        assertThatThrownBy(() -> service.create(command("-10"), "negative-amount"))
            .isInstanceOf(IllegalArgumentException.class);

        assertThat(balance()).isEqualByComparingTo(INITIAL_BALANCE);
        assertThat(keyCount()).isZero();
        assertThat(transferCount()).isZero();
        assertThat(outboxCount()).isZero();
    }

    /** Если денег недостаточно, ключ не занят навсегда: после пополнения тот же запрос проходит. */
    @Test
    void failedDebitDoesNotReserveTheKey() {
        assertThatThrownBy(() -> service.create(command("250"), "retry"))
            .isInstanceOf(InsufficientFunds.class);
        assertThat(keyCount()).isZero();
        assertThat(transferCount()).isZero();
        assertThat(outboxCount()).isZero();

        jdbc.update("update account set balance = 300 where id = ?", SOURCE_ID);
        assertThat(service.create(command("250"), "retry").status()).isEqualTo("PENDING");
        assertThat(balance()).isEqualByComparingTo("50");
    }

    /**
     * Отправщик не видит перевод до коммита. После отката не остаётся ни списания,
     * ни перевода, ни ключа, ни события для отправки.
     *
     * <p>Повтор с тем же ключом после отката должен создать новый перевод.
     */
    @Test
    void rolledBackTransferMustNotBeSentToKafka() {
        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            service.create(command("150"), "rolled-back");
            publisher.publishPending();
            verifyNoInteractions(kafka);
            status.setRollbackOnly();
        });

        assertThat(transferCount()).isZero();
        assertThat(keyCount()).isZero();
        assertThat(outboxCount()).isZero();
        assertThat(balance()).isEqualByComparingTo(INITIAL_BALANCE);
        publisher.publishPending();
        verifyNoInteractions(kafka);
        assertThat(service.create(command("150"), "rolled-back").status()).isEqualTo("PENDING");
    }

    /**
     * После ошибки отправки событие остаётся в БД. Повторная попытка отправляет тот же
     * {@code eventId}, а подтверждённое событие больше не отправляется.
     */
    @Test
    void outboxRetriesTheSameEventAfterKafkaFailure() {
        var response = service.create(command("150"), "failed-delivery");
        var event = new TransferCreated(response.id(), eventId(response.id()));
        CompletableFuture<SendResult<String, TransferCreated>> failure =
            CompletableFuture.failedFuture(new IllegalStateException("Broker did not acknowledge send"));
        when(kafka.send(TOPIC, response.id().toString(), event))
            .thenReturn(failure)
            .thenReturn(CompletableFuture.completedFuture(null));

        verifyNoInteractions(kafka);
        publisher.publishPending();
        assertThat(unpublishedCount()).isEqualTo(1);
        assertThat(balance()).isEqualByComparingTo("50");

        jdbc.update("update transfer_outbox set next_attempt_at = now() where event_id = ?", event.eventId());
        publisher.publishPending();
        publisher.publishPending();

        verify(kafka, times(2)).send(TOPIC, response.id().toString(), event);
        assertThat(unpublishedCount()).isZero();
        assertThat(outboxCount()).isEqualTo(1);
        assertThat(balance()).isEqualByComparingTo("50");
    }

    private BigDecimal balance() {
        return jdbc.queryForObject("select balance from account where id = ?", BigDecimal.class, SOURCE_ID);
    }

    private long transferCount() {
        return jdbc.queryForObject("select count(*) from transfer_record", Long.class);
    }

    private long keyCount() {
        return jdbc.queryForObject("select count(*) from transfer_idempotency", Long.class);
    }

    private long outboxCount() {
        return jdbc.queryForObject("select count(*) from transfer_outbox", Long.class);
    }

    private long unpublishedCount() {
        return jdbc.queryForObject("select count(*) from transfer_outbox where published_at is null", Long.class);
    }

    private UUID eventId(UUID transferId) {
        return jdbc.queryForObject("select event_id from transfer_outbox where transfer_id = ?", UUID.class, transferId);
    }

    private CreateTransfer command(String amount) {
        return new CreateTransfer(CLIENT_ID, SOURCE_ID, DESTINATION_ID, new BigDecimal(amount), "USD");
    }

    /** Первую транзакцию фиксируем только после того, как PostgreSQL подтвердит ожидание второй. */
    private TransferAttempts runOverlapping(CreateTransfer first, String firstKey, CreateTransfer second, String secondKey) {
        var worker = Executors.newSingleThreadExecutor();
        var transaction = new TransactionTemplate(transactions);
        var secondPid = new AtomicInteger();
        try {
            var responses = transaction.execute(status -> {
                int firstPid = jdbc.queryForObject("select pg_backend_pid()", Integer.class);
                var firstResponse = service.create(first, firstKey);
                var secondResponse = CompletableFuture.supplyAsync(() -> transaction.execute(secondStatus -> {
                    secondPid.set(jdbc.queryForObject("select pg_backend_pid()", Integer.class));
                    return service.create(second, secondKey);
                }), worker);

                await("вторая транзакция ждёт блокировку первой")
                    .atMost(Duration.ofSeconds(10))
                    .failFast("вторая транзакция завершилась до ожидания блокировки", secondResponse::isDone)
                    .until(() -> secondPid.get() != 0 && Boolean.TRUE.equals(jdbc.queryForObject(
                        "select ? = any(pg_blocking_pids(?))", Boolean.class, firstPid, secondPid.get())));
                return new TransferAttempts(firstResponse, secondResponse);
            });

            await("вторая транзакция завершилась после фиксации первой")
                .atMost(Duration.ofSeconds(10))
                .until(responses.second()::isDone);
            return responses;
        } finally {
            worker.shutdownNow();
        }
    }

    private record TransferAttempts(TransferResponse first, CompletableFuture<TransferResponse> second) {}

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import({TransferService.class, AccountRepository.class, TransferRepository.class,
        TransferOutboxStore.class, TransferOutboxPublisher.class})
    static class TestConfig {
        @Bean
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, TransferCreated> kafkaTemplate() {
            return mock(KafkaTemplate.class);
        }
    }
}
