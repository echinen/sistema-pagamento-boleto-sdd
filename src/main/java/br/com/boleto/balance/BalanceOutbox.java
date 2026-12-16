package br.com.boleto.balance;

import br.com.boleto.infrastructure.messaging.Outbox;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
class BalanceOutbox extends Outbox {
    BalanceOutbox(JdbcTemplate db, ObjectMapper mapper) {
        super(db, mapper, "balance");
    }
}
