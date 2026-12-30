package example.transfer;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@EmbeddedKafka(partitions = 1, topics = TransferKafkaTest.TOPIC)
@SpringBootTest(
    classes = TransferApplication.class,
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = "transfer.outbox.poll-delay-ms=100"
)
class TransferKafkaTest {
    static final String TOPIC = "transfer-created";

    @Container
    static final PostgreSQLContainer<?> DATABASE = new PostgreSQLContainer<>("postgres:16");

    @DynamicPropertySource
    static void databaseProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DATABASE::getJdbcUrl);
        registry.add("spring.datasource.username", DATABASE::getUsername);
        registry.add("spring.datasource.password", DATABASE::getPassword);
    }

    @Autowired private JdbcTemplate jdbc;
    @Autowired private TransferService service;
    @Autowired private EmbeddedKafkaBroker broker;

    /** После коммита фоновый отправщик доставляет в Kafka событие с сохранённым идентификатором. */
    @Test
    @DirtiesContext
    void scheduledPublisherDeliversTheCommittedEvent() throws Exception {
        UUID sourceId = UUID.randomUUID();
        UUID destinationId = UUID.randomUUID();
        jdbc.update("insert into account (id, balance) values (?, 200), (?, 0)", sourceId, destinationId);
        var properties = KafkaTestUtils.consumerProps("transfer-test", "false", broker);

        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            broker.consumeFromAnEmbeddedTopic(consumer, TOPIC);
            var cmd = new CreateTransfer(UUID.randomUUID(), sourceId, destinationId, new BigDecimal("150"), "USD");
            var transfer = service.create(cmd, "kafka-test");
            var record = KafkaTestUtils.getSingleRecord(consumer, TOPIC, Duration.ofSeconds(15));
            UUID eventId = jdbc.queryForObject(
                "select event_id from transfer_outbox where transfer_id = ?", UUID.class, transfer.id());

            assertThat(record.key()).isEqualTo(transfer.id().toString());
            assertThat(new ObjectMapper().readValue(record.value(), TransferCreated.class))
                .isEqualTo(new TransferCreated(transfer.id(), eventId));
        }
    }
}
