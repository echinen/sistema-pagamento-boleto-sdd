package br.com.boleto.payment;

import br.com.boleto.infrastructure.messaging.Outbox;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
class OutboxPublisher extends Outbox {
    private final SagaStore store;

    OutboxPublisher(JdbcTemplate db, ObjectMapper mapper, SagaStore store) {
        super(db, mapper, "payment");
        this.store = store;
    }

    @Override
    protected void afterDelivery(Event event, boolean ack) {
        int step = switch (event.type()) {
            case "ReserveBalance" -> 2;
            case "SettlePayment", "QuerySettlement" -> 3;
            case "ConfirmBalance" -> 4;
            case "ReleaseBalance" -> 5;
            default -> 1;
        };
        if (!ack) {
            db.update("""
                    UPDATE payment.saga_steps SET recovery_required=true,failure_reason='OUTBOX_SUSPENDED'
                    WHERE saga_id=? AND step_number=? AND status IN ('PENDENTE','EXECUTANDO')
                    """, event.saga(), step);
        } else if (event.type().equals("ValidatePayment") || step == 2 || step == 4 || step == 5) {
            // A fast result may already have completed the step before this ACK was recorded.
            int started = db.update("""
                    UPDATE payment.saga_steps SET status='EXECUTANDO',started_at=clock_timestamp(),
                        deadline_at=clock_timestamp()+interval '10 seconds'
                    WHERE saga_id=? AND step_number=? AND status='PENDENTE'
                    """, event.saga(), step);
            if (started == 1) {
                store.history(event.saga(), "STEP", step, "PENDENTE", "EXECUTANDO", event.type(), null);
            }
        }
    }
}
