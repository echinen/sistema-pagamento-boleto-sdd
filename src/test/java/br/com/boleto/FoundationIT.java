package br.com.boleto;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class FoundationIT {
    @Test
    void restartsWithoutRecreatingSchemasOrReapplyingMigration() {
        var firstStart = startAndInspect();
        assertThat(startAndInspect()).isEqualTo(firstStart);
    }

    private List<Long> startAndInspect() {
        try (var context = new SpringApplicationBuilder(BoletoApplication.class).run("--server.port=0")) {
            var jdbc = context.getBean(JdbcTemplate.class);
            var schemas = jdbc.queryForList("""
                    SELECT oid::bigint FROM pg_namespace
                    WHERE nspname IN ('payment', 'balance', 'settlement') ORDER BY nspname
                    """, Long.class);
            assertThat(schemas).hasSize(3);
            assertThat(jdbc.queryForObject("""
                    SELECT count(*) FROM flyway_schema_history WHERE version = '1' AND success
                    """, Integer.class)).isEqualTo(1);
            return schemas;
        }
    }
}
