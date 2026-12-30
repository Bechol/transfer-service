package example.transfer;

import java.math.BigDecimal;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class AccountRepository {
    private final JdbcClient jdbc;

    AccountRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void debit(UUID accountId, BigDecimal amount) {
        int updated = jdbc.sql("""
                update account
                   set balance = balance - :amount
                 where id = :id and balance >= :amount
                """)
            .param("id", accountId)
            .param("amount", amount)
            .update();
        if (updated == 1) {
            return;
        }

        boolean exists = jdbc.sql("select exists (select 1 from account where id = :id)")
            .param("id", accountId)
            .query(Boolean.class)
            .single();
        if (!exists) {
            throw new AccountNotFound();
        }
        throw new InsufficientFunds();
    }
}
