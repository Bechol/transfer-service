package example.transfer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Интеграционные тесты списания со счёта, идемпотентности и отправки событий в Kafka.
 * Транзакции выполняются в H2 через Spring, Kafka заменена заглушкой.
 */
@SpringBootTest(
    classes = TransferServiceTest.TestConfig.class,
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = {
        "spring.datasource.url=jdbc:h2:mem:transfers;DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=5000",
        "spring.jpa.hibernate.ddl-auto=create-drop"
    }
)
class TransferServiceTest {
    private static final UUID SOURCE_ID = UUID.randomUUID();
    private static final UUID DESTINATION_ID = UUID.randomUUID();
    private static final BigDecimal INITIAL_BALANCE = new BigDecimal("200");
    private static final String TOPIC = "transfer-created";

    @Autowired private TransferService service;
    @Autowired private JdbcTemplate jdbc;
    @Autowired private PlatformTransactionManager transactions;
    @Autowired private AccountReadBarrier barrier;
    @Autowired private KafkaTemplate<String, TransferCreated> kafka;

    @BeforeEach
    void setUp() {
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
        assertThat(balance()).isEqualByComparingTo("50");
    }

    /**
     * Два запроса с разными ключами пытаются перевести 150 и 100 с одного счёта.
     * Оба читают исходный баланс 200 до того, как кто-либо его обновит.
     *
     * <p>Ожидаем: сохраняется только один перевод. Его сумма и остаток на счёте в сумме дают 200.
     *
     * <p>Сейчас: сохраняются оба перевода, но одно обновление баланса затирает другое.
     */
    @Test
    void concurrentRequestsWithDifferentKeysCannotBothSpendTheSameBalance() throws Exception {
        var responses = concurrently(
            () -> createUnlessInsufficientFunds(command("150"), "first"),
            () -> createUnlessInsufficientFunds(command("100"), "second")
        );
        var recordedAmount = jdbc.queryForObject("select sum(amount) from transfer_record", BigDecimal.class);

        assertAll(
            () -> assertThat(responses.stream().flatMap(Optional::stream).toList())
                .as("successful requests").hasSize(1),
            () -> assertThat(transferCount()).as("committed transfers").isEqualTo(1),
            () -> assertThat(balance().add(recordedAmount))
                .as("remaining balance plus recorded transfers").isEqualByComparingTo(INITIAL_BALANCE)
        );
    }

    /**
     * Два запроса на перевод 100 приходят с одинаковым ключом и одинаковыми параметрами.
     * Оба проверяют ключ до фиксации перевода, поэтому ни один не находит записи.
     *
     * <p>Ожидаем: оба запроса возвращают один и тот же ID. В БД остаётся один перевод,
     * на счёте — 100.
     *
     * <p>Сейчас: каждый запрос создаёт свою запись и возвращает свой ID.
     */
    @Test
    void concurrentRequestsWithTheSameKeyReturnTheSameTransfer() throws Exception {
        var command = command("100");
        var responses = concurrently(
            () -> service.create(command, "same-key"),
            () -> service.create(command, "same-key")
        );

        assertAll(
            () -> assertThat(responses).extracting(TransferResponse::id)
                .as("IDs returned to both clients").containsOnly(responses.get(0).id()),
            () -> assertThat(transferCount()).as("committed transfers").isEqualTo(1),
            () -> assertThat(balance()).isEqualByComparingTo("100")
        );
    }

    /**
     * При балансе 200 запрашиваем перевод на 150. После возврата из сервиса
     * откатываем внешнюю транзакцию.
     *
     * <p>Ожидаем: баланс остаётся 200, перевода в БД нет, отправка в Kafka не запускается.
     *
     * <p>Сейчас: БД откатывает изменения, но сервис уже вызвал {@code send}.
     */
    @Test
    void rolledBackTransferMustNotBeSentToKafka() {
        new TransactionTemplate(transactions).executeWithoutResult(status -> {
            service.create(command("150"), "rolled-back");
            status.setRollbackOnly();
        });

        assertThat(transferCount()).isZero();
        assertThat(balance()).isEqualByComparingTo(INITIAL_BALANCE);
        verifyNoInteractions(kafka);
    }

    /**
     * Перевод на 150 при исходном балансе 200 фиксируется в БД, пока отправка в Kafka
     * ещё не завершена. После возврата из сервиса имитируем ошибку отправки.
     *
     * <p>Сейчас: клиент уже получил {@code PENDING}, а в БД остаются перевод и баланс 50.
     */
    @Test
    void aLateKafkaFailureLeavesTheDebitAndPendingTransferCommitted() {
        var delivery = new CompletableFuture<SendResult<String, TransferCreated>>();
        when(kafka.send(eq(TOPIC), anyString(), any(TransferCreated.class))).thenReturn(delivery);

        var response = service.create(command("150"), "failed-delivery");
        assertThat(delivery.completeExceptionally(new IllegalStateException("Broker did not acknowledge send")))
            .isTrue();

        verify(kafka).send(TOPIC, response.id().toString(), new TransferCreated(response.id()));
        assertThat(response.status()).isEqualTo("PENDING");
        assertThat(jdbc.queryForObject("select status from transfer_record where id = ?", String.class, response.id()))
            .isEqualTo("PENDING");
        assertThat(balance()).isEqualByComparingTo("50");
    }

    private BigDecimal balance() {
        return jdbc.queryForObject("select balance from account where id = ?", BigDecimal.class, SOURCE_ID);
    }

    private long transferCount() {
        return jdbc.queryForObject("select count(*) from transfer_record", Long.class);
    }

    private CreateTransfer command(String amount) {
        return new CreateTransfer(SOURCE_ID, DESTINATION_ID, new BigDecimal(amount), "USD");
    }

    private Optional<TransferResponse> createUnlessInsufficientFunds(CreateTransfer command, String key) {
        try {
            return Optional.of(service.create(command, key));
        } catch (InsufficientFunds ignored) {
            return Optional.empty();
        }
    }

    private <T> List<T> concurrently(Callable<T> first, Callable<T> second) throws Exception {
        var workers = Executors.newFixedThreadPool(2);
        barrier.arm();
        try {
            var firstResult = workers.submit(first);
            var secondResult = workers.submit(second);
            return List.of(firstResult.get(15, TimeUnit.SECONDS), secondResult.get(15, TimeUnit.SECONDS));
        } finally {
            workers.shutdownNow();
            barrier.disarm();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @EntityScan(basePackageClasses = Account.class)
    @Import(TransferService.class)
    static class TestConfig {
        @Bean
        AccountReadBarrier accountReadBarrier() {
            return new AccountReadBarrier();
        }

        @Bean
        AccountRepository accountRepository(AccountReadBarrier barrier) {
            return new AccountRepository(barrier);
        }

        @Bean
        TransferRepository transferRepository() {
            return new TransferRepository();
        }

        @Bean
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, TransferCreated> kafkaTemplate() {
            return mock(KafkaTemplate.class);
        }
    }
}
