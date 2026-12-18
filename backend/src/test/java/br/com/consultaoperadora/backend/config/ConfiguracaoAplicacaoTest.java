package br.com.consultaoperadora.backend.config;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;
import org.springframework.core.io.ClassPathResource;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garante que o application.properties do backend e realmente carregado no
 * profile default (regressao: um spring.config.activate.on-profile sem o
 * separador '#---' desativava o arquivo inteiro e o app caia em H2 :mem:).
 */
@SpringBootTest
@ActiveProfiles("test")
class ConfiguracaoAplicacaoTest {

    private static final String APPLICATION_PROPERTIES = "application.properties";

    @Autowired
    private Environment environment;

    @Test
    void propriedadesComunsSaoAplicadasNoProfileDefault() {
        assertThat(environment.getProperty("spring.jpa.open-in-view")).isEqualTo("false");
        assertThat(environment.getProperty("spring.jpa.hibernate.ddl-auto")).isEqualTo("validate");
        assertThat(environment.getProperty("spring.servlet.multipart.max-file-size")).isEqualTo("50MB");
        assertThat(environment.getProperty("spring.servlet.multipart.max-request-size")).isEqualTo("50MB");
        // No profile de teste o datasource e sobrescrito por application-test.properties
        assertThat(environment.getProperty("spring.datasource.url"))
                .startsWith("jdbc:h2:mem:consultaoperadora-test-");
    }

    @Test
    void datasourcePadraoEhArquivoPersistenteENaoMemoria() throws IOException {
        // Carrega SOMENTE o documento default (o 2o documento e o profile postgres,
        // que sobrescreve spring.datasource.url e nao pode ser considerado aqui).
        String documentoDefault = documentos()[0];
        Properties props = new Properties();
        props.load(new StringReader(documentoDefault));
        assertThat(props.getProperty("spring.datasource.url"))
                .contains("jdbc:h2:file:")
                .contains("./data/banco/consultaoperadora")
                .doesNotContain("DB_CLOSE_ON_EXIT=FALSE"); // combinacao invalida com AUTO_SERVER no H2 2.2
        assertThat(props.getProperty("spring.jpa.hibernate.ddl-auto")).isEqualTo("validate");
        assertThat(props.getProperty("spring.jpa.open-in-view")).isEqualTo("false");
        assertThat(props.getProperty("spring.servlet.multipart.max-file-size")).isEqualTo("50MB");
    }

    @Test
    void secaoPostgresEstaEmDocumentoSeparadoParaNaoDesativarOArquivo() throws IOException {
        String[] documentos = documentos();
        assertThat(documentos)
                .as("application.properties deve ter 2 documentos separados por '#---'")
                .hasSize(2);
        assertThat(documentos[0])
                .as("documento default nao pode conter spring.config.activate.on-profile")
                .doesNotContain("spring.config.activate.on-profile");
        assertThat(documentos[1])
                .contains("spring.config.activate.on-profile=postgres")
                .contains("jdbc:postgresql://");
    }

    private static String[] documentos() throws IOException {
        String conteudo;
        try (var in = new ClassPathResource(APPLICATION_PROPERTIES).getInputStream()) {
            conteudo = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        return Pattern.compile("(?m)^#---\\s*$").split(conteudo);
    }
}
