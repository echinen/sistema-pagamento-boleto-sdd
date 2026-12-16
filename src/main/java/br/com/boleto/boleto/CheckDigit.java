package br.com.boleto.boleto;

enum CheckDigit {
    MOD10, BANK_MOD11, COLLECTION_MOD11;

    int calculate(String digits) {
        int sum = 0;
        int weight = 2;
        for (int i = digits.length() - 1; i >= 0; i--) {
            int product = (digits.charAt(i) - '0') * weight;
            if (this == MOD10) {
                sum += product / 10 + product % 10;
                weight = 3 - weight;
            } else {
                sum += product;
                weight = weight == 9 ? 2 : weight + 1;
            }
        }
        int remainder = sum % 11;
        return switch (this) {
            case MOD10 -> (10 - sum % 10) % 10;
            case BANK_MOD11 -> remainder < 2 ? 1 : 11 - remainder;
            case COLLECTION_MOD11 -> remainder < 2 ? 0 : 11 - remainder;
        };
    }

    void verify(String digits, char expected) {
        if (calculate(digits) != expected - '0') {
            throw new InvalidBoleto(InvalidBoleto.Reason.INVALID_CHECK_DIGIT);
        }
    }
}
