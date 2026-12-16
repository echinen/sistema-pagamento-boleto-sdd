package br.com.boleto.boleto;

public final class InvalidBoleto extends IllegalArgumentException {
    public enum Reason { INVALID_FORMAT, INVALID_CHECK_DIGIT, INVALID_BOLETO }

    private final Reason reason;

    InvalidBoleto(Reason reason) {
        super(reason.name());
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
