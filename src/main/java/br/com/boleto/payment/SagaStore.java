package br.com.boleto.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@Repository
class SagaStore {
    private static final Logger log = LoggerFactory.getLogger(SagaStore.class);
    private final JdbcTemplate db;

    SagaStore(JdbcTemplate db) {
        this.db = db;
    }

    void step(UUID saga, int number, String name, String event) {
        db.update("""
                INSERT INTO payment.saga_steps(id,saga_id,step_number,step_name,status,attempts)
                VALUES (?,?,?,?,'PENDENTE',1)
                """, UUID.randomUUID(), saga, number, name);
        history(saga, "STEP", number, null, "PENDENTE", event, null);
    }

    void history(UUID saga, String category, int step, String from, String to, String event, String reason) {
        db.update("""
                INSERT INTO payment.saga_transitions
                (saga_id,category,step_number,previous_status,new_status,event_type,reason)
                VALUES (?,?,?,?,?,?,?)
                """, saga, category, step, from, to, event, reason);
        // PaymentService inicia a correlação da operação com o próprio sagaId.
        log.info("sagaId={} correlationId={} step={} category={} previousStatus={} newStatus={} messageType={} reasonCode={}",
                saga, saga, step, category, from, to, event, reason);
    }
}
