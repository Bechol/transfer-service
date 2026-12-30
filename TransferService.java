package example.transfer;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
class TransferService {
    private final AccountRepository accountRepository;
    private final TransferRepository transferRepository;
    private final KafkaTemplate<String, TransferCreated> kafkaTemplate;

    @Transactional
    public TransferResponse create(CreateTransfer cmd, String idempotencyKey) {
        return transferRepository.findByIdempotencyKey(idempotencyKey)
            .map(TransferResponse::from)
            .orElseGet(() -> {
                Account source = accountRepository.findById(cmd.fromAccountId())
                    .orElseThrow(AccountNotFound::new);

                if (source.getBalance().compareTo(cmd.amount()) < 0) {
                    throw new InsufficientFunds();
                }

                source.setBalance(source.getBalance().subtract(cmd.amount()));

                Transfer transfer = transferRepository.save(
                    Transfer.pending(
                        UUID.randomUUID(),
                        idempotencyKey,
                        cmd.fromAccountId(),
                        cmd.toAccountId(),
                        cmd.amount(),
                        cmd.currency()
                    )
                );

                kafkaTemplate.send(
                    "transfer-created",
                    transfer.getId().toString(),
                    new TransferCreated(transfer.getId())
                );

                return TransferResponse.from(transfer);
            });
    }
}
