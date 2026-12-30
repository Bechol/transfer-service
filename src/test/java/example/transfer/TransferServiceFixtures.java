package example.transfer;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.Id;
import jakarta.persistence.NoResultException;
import jakarta.persistence.PersistenceContext;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

// Тестовая модель без контроля версии счёта и ограничения уникальности ключа идемпотентности.
@Entity
@Table(name = "account")
class Account {
    @Id
    private UUID id;
    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal balance;

    protected Account() {}

    BigDecimal getBalance() {
        return balance;
    }

    void setBalance(BigDecimal balance) {
        this.balance = balance;
    }
}

@Entity
@Table(name = "transfer_record")
class Transfer {
    @Id
    private UUID id;
    @Column(nullable = false)
    private String idempotencyKey;
    private UUID fromAccountId;
    private UUID toAccountId;
    @Column(nullable = false, precision = 19, scale = 2)
    private BigDecimal amount;
    private String currency;
    private String status;

    protected Transfer() {}

    static Transfer pending(UUID id, String key, UUID from, UUID to, BigDecimal amount, String currency) {
        Transfer transfer = new Transfer();
        transfer.id = id;
        transfer.idempotencyKey = key;
        transfer.fromAccountId = from;
        transfer.toAccountId = to;
        transfer.amount = amount;
        transfer.currency = currency;
        transfer.status = "PENDING";
        return transfer;
    }

    UUID getId() {
        return id;
    }

    String getStatus() {
        return status;
    }
}

class AccountRepository {
    @PersistenceContext
    private EntityManager entityManager;
    private final AccountReadBarrier barrier;

    AccountRepository(AccountReadBarrier barrier) {
        this.barrier = barrier;
    }

    Optional<Account> findById(UUID id) {
        Account account = entityManager.find(Account.class, id);
        barrier.afterRead();
        return Optional.ofNullable(account);
    }
}

class TransferRepository {
    @PersistenceContext
    private EntityManager entityManager;

    Optional<Transfer> findByIdempotencyKey(String key) {
        try {
            return Optional.of(entityManager.createQuery(
                    "select t from Transfer t where t.idempotencyKey = :key", Transfer.class)
                .setParameter("key", key)
                .getSingleResult());
        } catch (NoResultException ignored) {
            return Optional.empty();
        }
    }

    Transfer save(Transfer transfer) {
        entityManager.persist(transfer);
        return transfer;
    }
}

class AccountReadBarrier {
    private volatile CyclicBarrier barrier;

    void arm() {
        barrier = new CyclicBarrier(2);
    }

    void disarm() {
        barrier = null;
    }

    void afterRead() {
        CyclicBarrier current = barrier;
        if (current == null) {
            return;
        }
        try {
            current.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while aligning the account reads", e);
        } catch (BrokenBarrierException | TimeoutException e) {
            throw new IllegalStateException("Both requests did not reach the account read", e);
        }
    }
}

record CreateTransfer(UUID fromAccountId, UUID toAccountId, BigDecimal amount, String currency) {}

record TransferResponse(UUID id, String status) {
    static TransferResponse from(Transfer transfer) {
        return new TransferResponse(transfer.getId(), transfer.getStatus());
    }
}

record TransferCreated(UUID id) {}

class AccountNotFound extends RuntimeException {}

class InsufficientFunds extends RuntimeException {}
