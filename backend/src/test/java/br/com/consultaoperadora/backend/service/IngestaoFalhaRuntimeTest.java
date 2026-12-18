package br.com.consultaoperadora.backend.service;

import br.com.consultaoperadora.backend.entity.ProcessamentoJobEntity;
import br.com.consultaoperadora.backend.repository.ArquivoOrigemRepository;
import br.com.consultaoperadora.backend.repository.DuplicidadeLogRepository;
import br.com.consultaoperadora.backend.repository.EmpresaRegistroRepository;
import br.com.consultaoperadora.backend.repository.ProcessamentoJobRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.context.ActiveProfiles;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

/**
 * Regressão do rollback: uma RuntimeException no meio da ingestão precisa
 * reverter os registros parciais MAS manter o job com status FALHA (gravado em
 * transação REQUIRES_NEW). Antes, o @Transactional revertia também o FALHA.
 */
@SpringBootTest
@ActiveProfiles("test")
class IngestaoFalhaRuntimeTest {

    private static final String CSV_OK = """
            cnpj_completo;razao_social;endereco_completo;email;ano_abertura;telefones
            12.345.678/0001-95;Alpha Ltda;Rua A;a@a.com;2010;82-3311-1200
            """;

    @Autowired
    private IngestaoService ingestao;

    @Autowired
    private ProcessamentoJobRepository jobs;

    @Autowired
    private ArquivoOrigemRepository arquivos;

    @MockBean
    private EmpresaRegistroRepository registros;

    @MockBean
    private DuplicidadeLogRepository duplicidades;

    @BeforeEach
    void preparar() {
        duplicidades.deleteAll();
        jobs.deleteAll();
        arquivos.deleteAll();
        when(registros.existsByCnpjForUpdate(anyString()))
                .thenThrow(new IllegalStateException("falha simulada no banco"));
    }

    @Test
    void runtimeExceptionReverteRegistrosMasPersisteJobComoFalha() throws Exception {
        Path csv = Files.createTempFile("al_runtime_", ".csv");
        Files.writeString(csv, CSV_OK, StandardCharsets.ISO_8859_1);
        csv.toFile().deleteOnExit();

        assertThatThrownBy(() -> ingestao.processar(csv))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("falha simulada");

        assertThat(jobs.count()).isEqualTo(1);
        ProcessamentoJobEntity job = jobs.findAll().get(0);
        assertThat(job.getStatus().name()).isEqualTo("FALHA");
        assertThat(job.getMensagemErro()).contains("falha simulada");
        assertThat(job.getFinalizadoEm()).isNotNull();
        assertThat(job.getRegistrosInseridos()).isZero();
        // job de falha continua vinculado ao arquivo de origem
        assertThat(job.getArquivo().getId()).isNotNull();
        assertThat(arquivos.findAll().get(0).getNomeArquivo()).isEqualTo(csv.getFileName().toString());
    }
}
