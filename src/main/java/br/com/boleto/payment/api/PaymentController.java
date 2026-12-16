package br.com.boleto.payment.api;

import br.com.boleto.boleto.InvalidBoleto;
import br.com.boleto.payment.PaymentService;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping("/pagamentos")
class PaymentController {
    private final PaymentService service;

    PaymentController(PaymentService service) {
        this.service = service;
    }

    @PostMapping(consumes = "application/json")
    ResponseEntity<PaymentService.Summary> submit(
            @RequestHeader(value = "Idempotency-Key", required = false) String key,
            @RequestBody JsonNode body) {
        if (key == null || key.isBlank() || key.length() > 255 || body.size() != 2
                || !body.path("codigo").isTextual()) throw new BadInput();
        var result = service.submit(key, uuid(body.path("contaId").textValue()), body.get("codigo").textValue());
        return ResponseEntity.status(result.created() ? 202 : 200)
                .location(URI.create("/pagamentos/" + result.summary().sagaId())).body(result.summary());
    }

    @GetMapping("/{sagaId}")
    PaymentService.Status find(@PathVariable String sagaId) {
        return service.find(uuid(sagaId));
    }

    private static class BadInput extends RuntimeException {}

    private UUID uuid(String value) {
        if (value == null || !value.matches("[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}")) {
            throw new BadInput();
        }
        return UUID.fromString(value);
    }

    @ExceptionHandler({BadInput.class, InvalidBoleto.class, HttpMessageNotReadableException.class})
    ProblemDetail badInput() {
        return problem(400, "INVALID_FORMAT", "Verifique a chave, o identificador e o formato da requisição.");
    }

    @ExceptionHandler(PaymentService.Conflict.class)
    ProblemDetail conflict() {
        return problem(409, "IDEMPOTENCY_CONFLICT", "Chave já utilizada com outra solicitação.");
    }

    @ExceptionHandler(EmptyResultDataAccessException.class)
    ProblemDetail missing() {
        return problem(404, "SAGA_NOT_FOUND", "Operação não encontrada.");
    }

    @ExceptionHandler(Exception.class)
    ProblemDetail internal() {
        return problem(500, "INTERNAL_ERROR", "Falha interna no processamento.");
    }

    private ProblemDetail problem(int status, String code, String detail) {
        var error = ProblemDetail.forStatus(status);
        error.setDetail(detail);
        error.setProperty("code", code);
        return error;
    }
}
