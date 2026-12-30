package example.transfer;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class TransferRepository {
    private final JdbcClient jdbc;

    TransferRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    // Уникальный индекс разрешает гонку за ключ. После конфликта читаем уже зафиксированный перевод.
    Optional<Transfer> reserveOrFind(CreateTransfer cmd, String key, UUID transferId) {
        int reserved = jdbc.sql("""
                insert into transfer_idempotency (client_id, idempotency_key, transfer_id, request_amount)
                values (:clientId, :key, :transferId, :amount)
                on conflict (client_id, idempotency_key) do nothing
                """)
            .param("clientId", cmd.clientId())
            .param("key", key)
            .param("transferId", transferId)
            .param("amount", canonicalAmount(cmd.amount()))
            .update();
        if (reserved == 1) {
            return Optional.empty();
        }

        return Optional.of(jdbc.sql("""
                select t.id, t.status, t.from_account_id, t.to_account_id, t.amount, t.currency, i.request_amount
                  from transfer_idempotency i
                  join transfer_record t on t.id = i.transfer_id
                 where i.client_id = :clientId and i.idempotency_key = :key
                """)
            .param("clientId", cmd.clientId())
            .param("key", key)
            .query((rs, row) -> {
                var existing = new Transfer(
                    rs.getObject("id", UUID.class), key, rs.getObject("from_account_id", UUID.class),
                    rs.getObject("to_account_id", UUID.class), rs.getBigDecimal("amount"),
                    rs.getString("currency"), rs.getString("status")
                );
                if (!Objects.equals(cmd.fromAccountId(), existing.fromAccountId())
                    || !Objects.equals(cmd.toAccountId(), existing.toAccountId())
                    || !Objects.equals(cmd.currency(), existing.currency())
                    || !canonicalAmount(cmd.amount()).equals(rs.getString("request_amount"))) {
                    throw new IdempotencyConflict();
                }
                return existing;
            })
            .single());
    }

    Transfer save(Transfer transfer) {
        jdbc.sql("""
                insert into transfer_record (id, idempotency_key, from_account_id, to_account_id, amount, currency, status)
                values (:id, :key, :from, :to, :amount, :currency, :status)
                """)
            .param("id", transfer.getId())
            .param("key", transfer.idempotencyKey())
            .param("from", transfer.fromAccountId())
            .param("to", transfer.toAccountId())
            .param("amount", transfer.amount())
            .param("currency", transfer.currency())
            .param("status", transfer.status())
            .update();
        return transfer;
    }

    private static String canonicalAmount(BigDecimal amount) {
        return amount.stripTrailingZeros().toString();
    }
}
