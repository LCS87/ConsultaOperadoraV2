package br.com.consultaoperadora.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class CnpjValidatorTest {
    @ParameterizedTest
    @ValueSource(strings = {"12345678000199", "11222333000181", "00000000000000"})
    void aceitaQualquerSequenciaDeExatamente14Digitos(String cnpj) {
        assertThat(CnpjValidator.isFormatoValido(cnpj)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "1234567800019", "123456780001999", "1234567800019a",
            "12345 67890 123", "-1234567800019"})
    void rejeitaTudoQueNaoSao14DigitosPuros(String cnpj) {
        assertThat(CnpjValidator.isFormatoValido(cnpj)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({"12.345.678/0001-95, true", "12.345.678/0001-99, true"})
    void mascaraOficialAceitaAposStripDeSeparadores(String cnpj, boolean esperado) {
        assertThat(CnpjValidator.isFormatoValido(cnpj)).isEqualTo(esperado);
    }

    @ParameterizedTest
    @NullAndEmptySource
    void nullEVAzioSaoInvalidos(String cnpj) {
        assertThat(CnpjValidator.isFormatoValido(cnpj)).isFalse();
    }

    @ParameterizedTest
    @CsvSource({
            "11222333000181,   true",
            "11.222.333/0001-81, true",
            "(11) 222.333/0001-81, true",
            "11222333000180,   false",
            "11222333000182,   false",
            "00000000000000,   false",
            "11111111111111,   false",
            "12345678000199,   false",
            "1234567890123,    false",
            "abc,              false"
    })
    void moduloOnzeComMascaraSemMascaraERepetidos(String entrada, boolean esperado) {
        assertThat(CnpjValidator.digitosVerificadoresValidos(entrada)).isEqualTo(esperado);
    }

    @Test
    void nullNuncaValido() {
        assertThat(CnpjValidator.digitosVerificadoresValidos(null)).isFalse();
    }

    @Test
    void dvRestanteZeroQuandoRestoMenorQueDois() {
        String base = "114447770001";
        int dv1 = digitoEsperado(base);
        String comDv1 = base + dv1;
        int dv2 = digitoEsperado(comDv1);
        String completo = comDv1 + dv2;
        assertThat(CnpjValidator.digitosVerificadoresValidos(completo)).isTrue();
    }

    private static int digitoEsperado(String prefix) {
        int[] pesos1 = {5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};
        int[] pesos2 = {6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};
        int[] pesos = prefix.length() == 12 ? pesos1 : pesos2;
        int soma = 0;
        for (int i = 0; i < pesos.length; i++) {
            soma += (prefix.charAt(i) - '0') * pesos[i];
        }
        int resto = soma % 11;
        return resto < 2 ? 0 : 11 - resto;
    }
}
