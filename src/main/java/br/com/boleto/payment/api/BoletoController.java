package br.com.boleto.payment.api;

import br.com.boleto.boleto.Boleto;
import br.com.boleto.boleto.InvalidBoleto;
import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.time.LocalDate;

@RestController
class BoletoController {
    record Origins(Boleto.Origin beneficiario, Boleto.Origin valor, Boleto.Origin vencimento) {}
    record Response(String codigoBarras, Boleto.Type tipo, String beneficiario,
                    BigDecimal valor, LocalDate vencimento, Origins origemDados) {}

    @PostMapping(value = "/boletos/consulta", consumes = MediaType.APPLICATION_JSON_VALUE)
    Response consultarBoleto(@RequestBody JsonNode body) {
        // Evita coerção de números e rejeita propriedades extras apenas nesta rota.
        String code = body.size() == 1 ? body.path("codigo").textValue() : null;
        var result = Boleto.validate(code);
        var origins = new Origins(result.beneficiaryOrigin(), result.amountOrigin(), result.dueDateOrigin());
        return new Response(result.barcode(), result.type(), result.beneficiary(),
                result.amount(), result.dueDate(), origins);
    }

    @ExceptionHandler(InvalidBoleto.class)
    ProblemDetail invalid(InvalidBoleto error) {
        return switch (error.reason()) {
            case INVALID_FORMAT -> badRequest();
            case INVALID_CHECK_DIGIT -> problem(422, "Boleto inválido", "Dígito verificador inválido.", "INVALID_CHECK_DIGIT");
            case INVALID_BOLETO -> problem(422, "Boleto inválido", "Dados do boleto inválidos.", "INVALID_BOLETO");
        };
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    ProblemDetail badRequest() {
        return problem(400, "Requisição inválida", "Informe apenas o código do boleto no formato esperado.", "INVALID_FORMAT");
    }

    @ExceptionHandler(Exception.class)
    ProblemDetail internalError() {
        return problem(500, "Erro interno", "Não foi possível consultar o boleto.", "INTERNAL_ERROR");
    }

    private ProblemDetail problem(int status, String title, String detail, String code) {
        var problem = ProblemDetail.forStatus(status);
        problem.setTitle(title);
        problem.setDetail(detail);
        problem.setProperty("code", code);
        return problem;
    }
}
