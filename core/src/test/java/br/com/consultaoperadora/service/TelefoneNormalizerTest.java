package br.com.consultaoperadora.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class TelefoneNormalizerTest {
    @ParameterizedTest
    @CsvSource({
            "'82-33111200',        558233111200",
            "'(82) 3311-1200',     558233111200",
            "'82 3311 1200',       558233111200",
            "'82-9111-1234',       5582991111234",
            "'(82) 99111-2345',    5582991112345",

            "'5582991112345',      5555829911123"
    })
    void formatosConhecidosNormalizamComoNoLegado(String entrada, String esperado) {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber(entrada)).isEqualTo(esperado);
    }

    @ParameterizedTest
    @ValueSource(strings = {"82-6111-1234", "82-7111-1234", "82-8111-1234", "82-9111-1234"})
    void oitavaInicialEntreSeisENoveRecebeNonoDigito(String entrada) {
        String saida = TelefoneNormalizer.normalizeFirstPhoneNumber(entrada);
        assertThat(saida).startsWith("55829");
        assertThat(saida).hasSize(13);
    }

    @ParameterizedTest
    @ValueSource(strings = {"82-3111-1234", "82-5111-1234"})
    void oitavaInicialAbaixoDeSeisNaoRecebeNonoDigito(String entrada) {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber(entrada)).hasSize(12);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   ", "( ) 99111-2345", "82-()1234", "sem numero", "1234567",
            "55 82 9 9111 1234"})
    void entradasSemTelefoneValidoViramStringVazia(String entrada) {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber(entrada)).isEmpty();
    }

    @Test
    void nullETratadoComoVazio() {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber(null)).isEmpty();
    }

    @Test
    void pegaApenasOPrimeiroNumeroQuandoHaListaSeparadaPorVirgula() {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber("82-33111200, 82-991112345"))
                .isEqualTo("558233111200");
    }

    @Test
    void gulodiceDoRegexCapturaQuatroECincoDigitosNaOrdemCerta() {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber("82-991112345"))
                .isEqualTo("5582991112345");
    }

    @Test
    void dddInvalidoDoisZeroEDuasLetrasPassaPelaNormalizacaoMasNaoPeloClassifier() {
        assertThat(TelefoneNormalizer.normalizeFirstPhoneNumber("(00) 3311-1200"))
                .isEqualTo("550033111200");
        assertThat(OperadoraClassifier.classifyRaw("(00) 3311-1200"))
                .isEqualTo("SEM_OPERADORA");
    }
}
