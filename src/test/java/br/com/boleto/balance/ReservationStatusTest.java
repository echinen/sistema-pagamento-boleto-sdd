package br.com.boleto.balance;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;

class ReservationStatusTest {
    @ParameterizedTest
    @CsvSource({"RESERVED,CONFIRMED,APPLY", "RESERVED,RELEASED,APPLY",
            "CONFIRMED,CONFIRMED,REPLAY", "RELEASED,RELEASED,REPLAY",
            "CONFIRMED,RELEASED,CONFLICT", "RELEASED,CONFIRMED,CONFLICT"})
    void terminalReservationsCannotBeReversed(ReservationStatus from, ReservationStatus target,
                                               ReservationStatus.Decision expected) {
        assertThat(from.decide(target)).isEqualTo(expected);
    }
}
