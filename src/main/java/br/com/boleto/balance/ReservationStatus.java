package br.com.boleto.balance;

enum ReservationStatus {
    RESERVED, CONFIRMED, RELEASED;

    enum Decision { APPLY, REPLAY, CONFLICT }

    Decision decide(ReservationStatus target) {
        if (target == RESERVED) throw new IllegalArgumentException("INVALID_TARGET");
        if (this == target) return Decision.REPLAY;
        return this == RESERVED ? Decision.APPLY : Decision.CONFLICT;
    }
}
