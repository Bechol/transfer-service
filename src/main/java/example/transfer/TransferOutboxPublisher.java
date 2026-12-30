package example.transfer;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
class TransferOutboxPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(TransferOutboxPublisher.class);
    private static final String TOPIC = "transfer-created";
    private static final int BATCH_SIZE = 20;

    private final TransferOutboxStore outbox;
    private final KafkaTemplate<String, TransferCreated> kafka;

    TransferOutboxPublisher(TransferOutboxStore outbox, KafkaTemplate<String, TransferCreated> kafka) {
        this.outbox = outbox;
        this.kafka = kafka;
    }

    // Отправляем только зафиксированные записи и не держим транзакцию БД в ожидании Kafka.
    @Scheduled(fixedDelayString = "${transfer.outbox.poll-delay-ms:1000}")
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void publishPending() {
        for (var event : outbox.findDue(BATCH_SIZE)) {
            UUID token = UUID.randomUUID();
            if (!outbox.claim(event.eventId(), token)) {
                continue;
            }

            try {
                kafka.send(TOPIC, event.id().toString(), event).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException failure) {
                LOG.warn("Не удалось подтвердить отправку события {}", event.eventId(), failure);
                outbox.retryLater(event.eventId(), token);
                continue;
            }

            outbox.markPublished(event.eventId(), token);
        }
    }
}
