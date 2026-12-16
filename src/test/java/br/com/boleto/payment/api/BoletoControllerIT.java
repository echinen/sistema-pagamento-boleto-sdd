package br.com.boleto.payment.api;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.springframework.http.MediaType.*;
import static org.springframework.test.json.JsonCompareMode.STRICT;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(BoletoController.class)
class BoletoControllerIT {
    @Autowired MockMvc mvc;

    private ResultActions request(String json) throws Exception {
        return mvc.perform(post("/boletos/consulta").contentType(APPLICATION_JSON).content(json));
    }

    private ResultActions consult(String code) throws Exception {
        return request("{\"codigo\":\"" + code + "\"}");
    }

    @Test
    void returnsBankData() throws Exception {
        consult("00191.23454 67890123457 67890123457 9-16660000030000")
                .andExpect(status().isOk()).andExpect(content().contentTypeCompatibleWith(APPLICATION_JSON))
                .andExpect(content().json("""
                        {"codigoBarras":"00199166600000300001234567890123456789012345",
                         "tipo":"BANCARIO","beneficiario":"Empresa Simulada","valor":300.00,
                         "vencimento":"2026-12-20","origemDados":{"beneficiario":"SIMULADO",
                         "valor":"EXTRAIDO","vencimento":"EXTRAIDO"}}
                        """, STRICT));
    }

    @ParameterizedTest
    @CsvSource({
        "816100000032000012341236456789012345567890123456,81610000003000012341234567890123456789012345,300,EXTRAIDO",
        "819600000038000012341231456789012341567890123457,81960000003000012341234567890123456789012345,100,SIMULADO"
    })
    void returnsCollectionData(String code, String barcode, int amount, String origin) throws Exception {
        consult(code).andExpect(status().isOk()).andExpect(content().json("""
                {"codigoBarras":"%s","tipo":"ARRECADACAO","beneficiario":"Empresa Simulada",
                 "valor":%d,"vencimento":null,"origemDados":{"beneficiario":"SIMULADO",
                 "valor":"%s","vencimento":"NAO_DISPONIVEL"}}
                """.formatted(barcode, amount, origin), STRICT));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "{", "{}", "null", "[]", "{\"codigo\":null}", "{\"codigo\":\"123\"}",
            "{\"codigo\":81610000003000012341234567890123456789012345}",
            "{\"codigo\":\"00199166600000300001234567890123456789012345\",\"valor\":1}"})
    void rejectsBadRequests(String json) throws Exception {
        request(json).andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.status").value(400)).andExpect(jsonPath("$.code").value("INVALID_FORMAT"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"00191234556789012345767890123457916660000030000",
            "818800000034000012341231456789012341567890123457"})
    void rejectsInvalidOriginalDigits(String code) throws Exception {
        consult(code).andExpect(status().isUnprocessableEntity())
                .andExpect(content().contentTypeCompatibleWith(APPLICATION_PROBLEM_JSON))
                .andExpect(content().json("""
                        {"type":"about:blank","title":"Boleto inválido","status":422,
                         "detail":"Dígito verificador inválido.","instance":"/boletos/consulta",
                         "code":"INVALID_CHECK_DIGIT"}
                        """, STRICT))
                .andExpect(content().string(not(containsString(code))));
    }

    @Test
    void rejectsZeroEffectiveAmount() throws Exception {
        consult("8169" + "0".repeat(40)).andExpect(status().isUnprocessableEntity())
                .andExpect(jsonPath("$.code").value("INVALID_BOLETO"));
    }
}
