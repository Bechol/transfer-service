package example.transfer;

import java.math.BigDecimal;
import java.util.UUID;

/** Внутренняя команда: {@code clientId} передаёт вызывающий код из контекста аутентификации. */
record CreateTransfer(UUID clientId, UUID fromAccountId, UUID toAccountId, BigDecimal amount, String currency) {}

record Transfer(
    UUID id, String idempotencyKey, UUID fromAccountId, UUID toAccountId,
    BigDecimal amount, String currency, String status
) {
    static Transfer pending(UUID id, String key, UUID from, UUID to, BigDecimal amount, String currency) {
        return new Transfer(id, key, from, to, amount, currency, "PENDING");
    }

    UUID getId() {
        return id;
    }
}

record TransferResponse(UUID id, String status) {
    static TransferResponse from(Transfer transfer) {
        return new TransferResponse(transfer.getId(), transfer.status());
    }
}

class AccountNotFound extends RuntimeException {}

class InsufficientFunds extends RuntimeException {}

class IdempotencyConflict extends RuntimeException {}
