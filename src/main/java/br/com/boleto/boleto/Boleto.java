package br.com.boleto.boleto;

import java.math.BigDecimal;
import java.time.LocalDate;

import static br.com.boleto.boleto.CheckDigit.*;
import static br.com.boleto.boleto.InvalidBoleto.Reason.*;

public final class Boleto {
    public enum Type { BANCARIO, ARRECADACAO }
    public enum Origin { EXTRAIDO, SIMULADO, NAO_DISPONIVEL }

    public record Details(String barcode, Type type, BigDecimal amount, Origin amountOrigin, LocalDate dueDate) {
        public String beneficiary() {
            return "Empresa Simulada";
        }

        public Origin beneficiaryOrigin() {
            return Origin.SIMULADO;
        }

        public Origin dueDateOrigin() {
            return dueDate == null ? Origin.NAO_DISPONIVEL : Origin.EXTRAIDO;
        }
    }

    private static final BigDecimal SIMULATED_AMOUNT = new BigDecimal("100.00");
    private static final LocalDate CYCLE_START = LocalDate.of(2025, 2, 22);

    private Boleto() {}

    public static String normalize(String raw) {
        if (raw == null || raw.length() > 100 || !raw.matches("[0-9 .-]+")) {
            throw new InvalidBoleto(INVALID_FORMAT);
        }
        String code = raw.replace(" ", "").replace(".", "").replace("-", "");
        if (code.length() != 44 && code.length() != 47 && code.length() != 48) {
            throw new InvalidBoleto(INVALID_FORMAT);
        }
        return code;
    }

    public static Details validate(String raw) {
        String code = normalize(raw);
        if (code.length() == 48 || (code.length() == 44 && code.startsWith("8"))) {
            return collection(code);
        }
        return bank(code);
    }

    private static Details bank(String code) {
        if (code.charAt(3) != '9') {
            throw new InvalidBoleto(INVALID_BOLETO);
        }
        String barcode = code;
        if (code.length() == 47) {
            MOD10.verify(code.substring(0, 9), code.charAt(9));
            MOD10.verify(code.substring(10, 20), code.charAt(20));
            MOD10.verify(code.substring(21, 31), code.charAt(31));
            barcode = code.substring(0, 4) + code.substring(32) + code.substring(4, 9)
                    + code.substring(10, 20) + code.substring(21, 31);
        }
        BANK_MOD11.verify(barcode.substring(0, 4) + barcode.substring(5), barcode.charAt(4));
        int factor = Integer.parseInt(barcode.substring(5, 9));
        LocalDate due = factor < 1000 ? null : CYCLE_START.plusDays(factor - 1000);
        BigDecimal amount = new BigDecimal(barcode.substring(9, 19)).movePointLeft(2);
        boolean open = amount.signum() == 0;
        return new Details(barcode, Type.BANCARIO, open ? SIMULATED_AMOUNT : amount,
                open ? Origin.SIMULADO : Origin.EXTRAIDO, due);
    }

    private static Details collection(String code) {
        if (!code.startsWith("8") || "12345679".indexOf(code.charAt(1)) < 0) {
            throw new InvalidBoleto(INVALID_BOLETO);
        }
        char identifier = code.charAt(2);
        CheckDigit algorithm = switch (identifier) {
            case '6', '7' -> MOD10;
            case '8', '9' -> COLLECTION_MOD11;
            default -> throw new InvalidBoleto(INVALID_BOLETO);
        };
        String barcode = code;
        if (code.length() == 48) {
            for (int start = 0; start < 48; start += 12) {
                algorithm.verify(code.substring(start, start + 11), code.charAt(start + 11));
            }
            barcode = code.substring(0, 11) + code.substring(12, 23)
                    + code.substring(24, 35) + code.substring(36, 47);
        }
        algorithm.verify(barcode.substring(0, 3) + barcode.substring(4), barcode.charAt(3));
        if (identifier == '7' || identifier == '9') {
            return new Details(barcode, Type.ARRECADACAO, SIMULATED_AMOUNT, Origin.SIMULADO, null);
        }
        BigDecimal amount = new BigDecimal(barcode.substring(4, 15)).movePointLeft(2);
        if (amount.signum() == 0) {
            throw new InvalidBoleto(INVALID_BOLETO);
        }
        return new Details(barcode, Type.ARRECADACAO, amount, Origin.EXTRAIDO, null);
    }
}
