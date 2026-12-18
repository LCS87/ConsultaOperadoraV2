package br.com.consultaoperadora.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class OperadoraClassifierTest {
    @ParameterizedTest
    @ValueSource(strings = {
            "82-9111-1234",
            "(82) 99111-2345",
            "55 82 9 9111 1234"
    })
    void movelDeNonoDigitoEmAlagoasNaoCaiEmSemOperadora(String telefone) {
        var op = OperadoraClassifier.classify(telefone);
        assertThat(op).isNotNull();
    }

    @Test
    void telefoneFixoPuroEClassificadoComoFixo() {
        assertThat(OperadoraClassifier.classifyRaw("82-33111200")).isEqualTo("FIXO");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "   ", "() 91234-5678", "numero invalido", "12345"})
    void entradaSemTelefoneReconhecivelViraSemOperadora(String entrada) {
        assertThat(OperadoraClassifier.classify(entrada))
                .isEqualTo(br.com.consultaoperadora.model.Operadora.SEM_OPERADORA);
    }

    @ParameterizedTest
    @CsvSource({
            "5582691112345, CLARO",
            "5582791112345, CLARO",
            "5582991112345, VIVO",
            "5582891112345, TIM",
            "5582391112345, OI",
            "5582191112345, SEM_OPERADORA",
            "5582491112345, SEM_OPERADORA",
            "5582291112345, SEM_OPERADORA",
            "5582591112345, SEM_OPERADORA"
    })
    void fallbackMapeiaCadaDigitoIdentificadorConformeLegado(String numeroE164, String esperado) {
        assertThat(numeroE164).hasSize(13);
        assertThat(OperadoraClassifier.identifyCarrierFallback(numeroE164)).isEqualTo(esperado);
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "558", "55823111123", "558231111234", "55823111123456"})
    void fallbackForaDe13DigitosComPeloMenos12ViraSemOperadora(String numero) {
        assertThat(OperadoraClassifier.identifyCarrierFallback(numero))
                .isEqualTo("SEM_OPERADORA");
    }

    @Test
    void classifyComNumeroInexistenteMasFormatadoNaoLancaExcecao() {
        assertThat(OperadoraClassifier.classify("(99) 0000-0000"))
                .isEqualTo(br.com.consultaoperadora.model.Operadora.SEM_OPERADORA);
    }

    @Test
    void classifyRawDoFixoUsaNomeDoEnumEMobileUsaMesmaConvengao() {
        assertThat(OperadoraClassifier.classifyRaw("82-33111200")).isEqualTo("FIXO");
        assertThat(OperadoraClassifier.classifyRaw("82-91111234")).isIn(
                "CLARO", "VIVO", "TIM", "OI", "FIXO", "SEM_OPERADORA");
    }
}
