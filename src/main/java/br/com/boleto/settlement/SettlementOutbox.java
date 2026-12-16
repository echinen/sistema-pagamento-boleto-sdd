package br.com.boleto.settlement;

import br.com.boleto.infrastructure.messaging.Outbox;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
class SettlementOutbox extends Outbox {
    SettlementOutbox(JdbcTemplate db, ObjectMapper mapper) {
        super(db, mapper, "settlement");
    }
}
