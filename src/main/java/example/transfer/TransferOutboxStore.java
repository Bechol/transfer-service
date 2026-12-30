package example.transfer;

import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class TransferOutboxStore {
    private final JdbcClient jdbc;

    TransferOutboxStore(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void enqueue(TransferCreated event) {
        jdbc.sql("insert into transfer_outbox (event_id, transfer_id) values (:eventId, :transferId)")
            .param("eventId", event.eventId())
            .param("transferId", event.id())
            .update();
    }

    List<TransferCreated> findDue(int batchSize) {
        return jdbc.sql("""
                select event_id, transfer_id
                  from transfer_outbox
                 where published_at is null and next_attempt_at <= now()
                 order by next_attempt_at, event_id
                 limit :batchSize
                """)
            .param("batchSize", batchSize)
            .query((rs, row) -> new TransferCreated(
                rs.getObject("transfer_id", UUID.class), rs.getObject("event_id", UUID.class)))
            .list();
    }

    // Если процесс остановится до подтверждения, запись снова станет доступна по окончании аренды.
    boolean claim(UUID eventId, UUID token) {
        return jdbc.sql("""
                update transfer_outbox
                   set claim_token = :token, next_attempt_at = now() + interval '2 minutes'
                 where event_id = :eventId and published_at is null and next_attempt_at <= now()
                """)
            .param("eventId", eventId)
            .param("token", token)
            .update() == 1;
    }

    void markPublished(UUID eventId, UUID token) {
        jdbc.sql("""
                update transfer_outbox
                   set claim_token = null, published_at = now()
                 where event_id = :eventId and claim_token = :token
                """)
            .param("eventId", eventId)
            .param("token", token)
            .update();
    }

    void retryLater(UUID eventId, UUID token) {
        jdbc.sql("""
                update transfer_outbox
                   set claim_token = null, next_attempt_at = now() + interval '1 second'
                 where event_id = :eventId and claim_token = :token
                """)
            .param("eventId", eventId)
            .param("token", token)
            .update();
    }
}
