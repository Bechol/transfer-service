package example.transfer;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
class TransferService {
    private final AccountRepository accountRepository;
    private final TransferRepository transferRepository;
    private final TransferOutboxStore outbox;

    @Transactional
    public TransferResponse create(CreateTransfer cmd, String idempotencyKey) {
        if (cmd.amount().signum() < 0) {
            throw new IllegalArgumentException("Transfer amount must not be negative");
        }

        UUID transferId = UUID.randomUUID();
        return transferRepository.reserveOrFind(cmd, idempotencyKey, transferId)
            .map(TransferResponse::from)
            .orElseGet(() -> {
                accountRepository.debit(cmd.fromAccountId(), cmd.amount());

                Transfer transfer = transferRepository.save(
                    Transfer.pending(
                        transferId,
                        idempotencyKey,
                        cmd.fromAccountId(),
                        cmd.toAccountId(),
                        cmd.amount(),
                        cmd.currency()
                    )
                );

                outbox.enqueue(new TransferCreated(transfer.getId(), UUID.randomUUID()));

                return TransferResponse.from(transfer);
            });
    }
}
