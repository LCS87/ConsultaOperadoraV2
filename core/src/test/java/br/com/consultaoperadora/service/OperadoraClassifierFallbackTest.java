package br.com.consultaoperadora.service;

import com.google.i18n.phonenumbers.NumberParseException;
import com.google.i18n.phonenumbers.PhoneNumberToCarrierMapper;
import com.google.i18n.phonenumbers.PhoneNumberUtil;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OperadoraClassifierFallbackTest {
    @Test
    void carrierDesconhecidoEhSanitizadoParaUppercaseSemSimbolos() throws Exception {
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.MOBILE, "SERCOMTEL LTDA.", null)) {
            String raw = OperadoraClassifier.classifyRaw("5582991112345");
            assertThat(raw).isEqualTo("SERCOMTELLTDA");
            assertThat(br.com.consultaoperadora.model.Operadora.fromRaw(raw))
                    .isEqualTo(br.com.consultaoperadora.model.Operadora.SEM_OPERADORA);
        }
    }

    @Test
    void carrierVazioCaiNoFallbackPorDigitoIdentificador() throws Exception {
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.MOBILE, "", null)) {
            assertThat(OperadoraClassifier.classifyRaw("82-99111-2345")).isEqualTo("VIVO");
        }
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.MOBILE, null, null)) {
            assertThat(OperadoraClassifier.classifyRaw("82-89111-2345")).isEqualTo("TIM");
        }
    }

    @Test
    void falhaDoCarrierMapperCaiNoFallback() throws Exception {
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.FIXED_LINE_OR_MOBILE,
                null, new IllegalStateException("base corrompida"))) {
            assertThat(OperadoraClassifier.classifyRaw("82-99111-2345")).isEqualTo("VIVO");
        }
    }

    @Test
    void tipoNaoMovelENaoFixoViraSemOperadora() throws Exception {
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.VOIP, null, null)) {
            assertThat(OperadoraClassifier.classifyRaw("5582991112345")).isEqualTo("SEM_OPERADORA");
        }
    }

    @Test
    void numeroInvalidoViraSemOperadora() throws Exception {
        try (Fixture f = new Fixture(false, PhoneNumberUtil.PhoneNumberType.MOBILE, null, null)) {
            assertThat(OperadoraClassifier.classifyRaw("5582991112345")).isEqualTo("SEM_OPERADORA");
        }
    }

    @Test
    void parseInvalidoLancaNumberParseEHTratadoComoSemOperadora() throws Exception {
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.MOBILE, null, null)) {
            when(f.utilMock.parse(any(), any())).thenThrow(
                    new NumberParseException(NumberParseException.ErrorType.NOT_A_NUMBER, "x"));

            assertThat(OperadoraClassifier.classifyRaw("(82) 3311-1200")).isEqualTo("SEM_OPERADORA");
        }
    }

    @Test
    void excecaoGlobalDoPipelineDeClassificacaoUsaFallbackDePrefixo() throws Exception {
        try (Fixture f = new Fixture(true, PhoneNumberUtil.PhoneNumberType.MOBILE, null, null)) {
            when(f.utilMock.getNumberType(any())).thenThrow(new RuntimeException("falha interna"));

            assertThat(OperadoraClassifier.classifyRaw("82-99111-2345")).isEqualTo("VIVO");
        }
    }

    private static final class Fixture implements AutoCloseable {
        final PhoneNumberUtil utilMock;
        private final MockedStatic<PhoneNumberUtil> utilStatic;
        private final MockedStatic<PhoneNumberToCarrierMapper> mapperStatic;

        Fixture(boolean valid, PhoneNumberUtil.PhoneNumberType type,
                String carrierName, RuntimeException mapperFailure) {
            utilMock = mock(PhoneNumberUtil.class);
            when(utilMock.isValidNumber(any())).thenReturn(valid);
            when(utilMock.getNumberType(any())).thenReturn(type);
            utilStatic = Mockito.mockStatic(PhoneNumberUtil.class);
            utilStatic.when(PhoneNumberUtil::getInstance).thenReturn(utilMock);

            var mapperMock = mock(PhoneNumberToCarrierMapper.class);
            if (mapperFailure != null) {
                when(mapperMock.getNameForNumber(any(), any())).thenThrow(mapperFailure);
            } else {
                when(mapperMock.getNameForNumber(any(), any())).thenReturn(carrierName);
            }
            mapperStatic = Mockito.mockStatic(PhoneNumberToCarrierMapper.class);
            mapperStatic.when(PhoneNumberToCarrierMapper::getInstance).thenReturn(mapperMock);
        }

        @Override
        public void close() {
            mapperStatic.close();
            utilStatic.close();
        }
    }
}
