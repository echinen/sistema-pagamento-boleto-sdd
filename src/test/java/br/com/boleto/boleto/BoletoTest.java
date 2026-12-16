package br.com.boleto.boleto;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDate;

import static org.assertj.core.api.Assertions.*;

class BoletoTest {
    private static final String BANK = "00199166600000300001234567890123456789012345";
    private static final String LINE = "00191234546789012345767890123457916660000030000";
    private static final String M10 = "816100000032000012341236456789012345567890123456";
    private static final String M11 = "818800000033000012341231456789012341567890123457";

    @Test
    void preservesOriginalRepresentationUntilValidation() {
        String formatted = "00191.23454 67890123457-67890123457 9 16660000030000";
        assertThat(Boleto.normalize(formatted)).isEqualTo(LINE);
        assertThat(Boleto.normalize(" ".repeat(56) + BANK)).isEqualTo(BANK);
        assertThat(Boleto.normalize("."+ M10 + "-")).isEqualTo(M10);
        var bank = Boleto.validate(formatted);
        assertThat(bank).isEqualTo(Boleto.validate(BANK));
        assertThat(bank.barcode()).isEqualTo(BANK);
        assertThat(bank.amount()).isEqualByComparingTo("300.00");
        assertThat(bank.dueDate()).isEqualTo(LocalDate.of(2026, 12, 20));
    }

    @ParameterizedTest
    @CsvSource({
        M10 + ",81610000003000012341234567890123456789012345",
        M11 + ",81880000003000012341234567890123456789012345"
    })
    void collectionRepresentationsAgree(String line, String barcode) {
        var result = Boleto.validate(line);
        assertThat(result).isEqualTo(Boleto.validate(barcode));
        assertThat(result.barcode()).isEqualTo(barcode);
        assertThat(result.amount().toPlainString()).isEqualTo("300.00");
        assertThat(result.amountOrigin()).isEqualTo(Boleto.Origin.EXTRAIDO);
        assertThat(result.dueDate()).isNull();
    }

    @Test
    void verifiesEveryFieldAndGeneralDigit() {
        corrupt(LINE, 9, 20, 31, 32);
        corrupt(BANK, 4);
        corrupt(M10, 11, 23, 35, 47);
        corrupt(M11, 11, 23, 35, 47);
        corrupt(Boleto.validate(M10).barcode(), 3);
        corrupt(Boleto.validate(M11).barcode(), 3);
    }

    private void corrupt(String code, int... positions) {
        for (int position : positions) {
            String changed = code.substring(0, position) + (code.charAt(position) - '0' + 1) % 10
                    + code.substring(position + 1);
            assertThatThrownBy(() -> Boleto.validate(changed))
                    .isInstanceOf(InvalidBoleto.class).hasMessage("INVALID_CHECK_DIGIT");
        }
    }

    @ParameterizedTest
    @CsvSource({"0,1,0", "6,1,0", "5,1,1", "1,9,9"})
    void distinguishesModulo11Exceptions(String digits, int bank, int collection) {
        assertThat(CheckDigit.BANK_MOD11.calculate(digits)).isEqualTo(bank);
        assertThat(CheckDigit.COLLECTION_MOD11.calculate(digits)).isEqualTo(collection);
    }

    @ParameterizedTest
    @ValueSource(strings = {"001950000", "001980999", "8177", "8192"})
    void simulatesOpenAmountsAndReferences(String prefix) {
        var result = Boleto.validate(prefix + "0".repeat(44 - prefix.length()));
        assertThat(result.amount().toPlainString()).isEqualTo("100.00");
        assertThat(result.amountOrigin()).isEqualTo(Boleto.Origin.SIMULADO);
        assertThat(result.dueDate()).isNull();
        assertThat(result.dueDateOrigin()).isEqualTo(Boleto.Origin.NAO_DISPONIVEL);
    }

    @Test
    void usesContemporaryCycleBoundaries() {
        var start = LocalDate.of(2025, 2, 22);
        assertThat(Boleto.validate("001981000" + "0".repeat(35)).dueDate()).isEqualTo(start);
        assertThat(Boleto.validate("001929999" + "0".repeat(35)).dueDate()).isEqualTo(start.plusDays(8999));
    }

    @Test
    void rejectsInvalidRulesAndZeroEffectiveAmounts() {
        for (String code : new String[]{"8169" + "0".repeat(40), "8184" + "0".repeat(40),
                "7" + M10.substring(1), "886" + M10.substring(3), "815" + M10.substring(3),
                "0018" + BANK.substring(4)}) {
            assertThatThrownBy(() -> Boleto.validate(code)).isInstanceOf(InvalidBoleto.class)
                    .hasMessage("INVALID_BOLETO");
        }
    }

    @Test
    void rejectsInvalidLengthAndCharacters() {
        for (String code : new String[]{null, "", " ".repeat(57) + BANK, BANK + "0", BANK + "00",
                BANK + "00000", BANK.substring(1), BANK + "\t", BANK + "\n", BANK + "/",
                "０" + BANK.substring(1), "a" + BANK.substring(1)}) {
            assertThatThrownBy(() -> Boleto.normalize(code)).isInstanceOf(InvalidBoleto.class)
                    .hasMessage("INVALID_FORMAT");
        }
    }
}
