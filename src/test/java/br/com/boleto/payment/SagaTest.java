package br.com.boleto.payment;

import br.com.boleto.infrastructure.messaging.Envelope;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

class SagaTest {
    @ParameterizedTest
    @ValueSource(strings = {"PENDENTE", "EXECUTANDO"})
    void acceptsResultEvenBeforePublisherRecordsAck(String step) {
        var saga = new Saga(null, null, null, "RECEBIDO", 1, step, 0);
        assertThat(saga.transition("PaymentValidated")).isEqualTo("VALIDADO");
        assertThat(saga.transition("PaymentRejected")).isEqualTo("REJEITADO");
        assertThatThrownBy(() -> saga.transition("PaymentSettled")).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"VALIDADO", "REJEITADO", "COMPENSADO", "CONCLUIDO", "LIQUIDADO"})
    void ignoresLateValidation(String status) {
        var saga = new Saga(null, null, null, status, 1, "EXECUTANDO", 1);
        assertThat(saga.transition("PaymentValidated")).isEqualTo(status);
        assertThat(saga.transition("PaymentRejected")).isEqualTo(status);
    }

    @Test
    void ignoresUnexpectedStep() {
        assertThat(new Saga(null,null,null,"RECEBIDO",2,"PENDENTE",0).awaitingValidation()).isFalse();
        assertThat(new Saga(null,null,null,"RECEBIDO",1,"FALHA",0).awaitingValidation()).isFalse();
    }

    @Test
    void rejectsInvalidEnvelopeWithoutExposingInput() {
        assertThatThrownBy(() -> Envelope.parse(new ObjectMapper(), UUID.randomUUID().toString(),
                "{\"secret\":1}", "payment.commands")).hasMessage("INVALID_MESSAGE").hasNoCause();
    }

    @Test
    void hashesLowercaseUuidAndOriginalDigits() {
        var account = UUID.fromString("12B2D3E4-1234-4567-8901-123456789012");
        assertThat(PaymentService.hash(account, "00191234546789012345767890123457916660000030000"))
                .isEqualTo("ad74787b7fd233d4d0286a5a9f1c61f90fb9742406d72386bfa527dfdf993827");
    }

    @Test
    void balanceDoesNotProveSettlement() {
        var ready = new Saga(null, null, null, "VALIDADO", 2, "PENDENTE", 1);
        assertThat(ready.balanceTarget("BalanceReserved")).isEqualTo("LIQUIDACAO_ENVIADA");
        assertThat(ready.balanceTarget("BalanceRejected")).isEqualTo("REJEITADO");
        var waiting = new Saga(null, null, null, "LIQUIDACAO_ENVIADA", 3, "EXECUTANDO", 2);
        for (String event : new String[]{"BalanceConfirmed","BalanceReleased","BalanceReserved","BalanceRejected"}) {
            assertThat(waiting.balanceTarget(event)).isEqualTo("LIQUIDACAO_ENVIADA");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"PROCESSING", "NOT_FOUND"})
    void inconclusiveReportsPreserveTheCurrentStep(String outcome) {
        var waiting = new Saga(null, null, null, "LIQUIDACAO_ENVIADA", 3, "EXECUTANDO", 2);
        assertThat(waiting.settlementTarget(outcome)).isEqualTo("LIQUIDACAO_ENVIADA");
    }

    @Test
    void settlementRequiresTheCorrespondingBalanceResult() {
        var waiting = new Saga(null, null, null, "LIQUIDACAO_ENVIADA", 3, "EXECUTANDO", 2);
        assertThat(waiting.settlementTarget("SETTLED")).isEqualTo("LIQUIDADO");
        assertThat(waiting.settlementTarget("FAILED")).isEqualTo("COMPENSANDO");
        var paid = new Saga(null, null, null, "LIQUIDADO", 4, "EXECUTANDO", 3);
        var releasing = new Saga(null, null, null, "COMPENSANDO", 5, "EXECUTANDO", 3);
        assertThat(paid.balanceTarget("BalanceReleased")).isEqualTo("LIQUIDADO");
        assertThat(releasing.balanceTarget("BalanceConfirmed")).isEqualTo("COMPENSANDO");
        assertThat(paid.balanceTarget("BalanceConfirmed")).isEqualTo("CONCLUIDO");
        assertThat(releasing.balanceTarget("BalanceReleased")).isEqualTo("COMPENSADO");
    }
}
