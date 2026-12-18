package br.com.consultaoperadora.backend.service;

import br.com.consultaoperadora.model.EmpresaRegistro;
import br.com.consultaoperadora.model.Operadora;
import br.com.consultaoperadora.backend.entity.ArquivoOrigemEntity;
import br.com.consultaoperadora.backend.entity.DuplicidadeLogEntity;
import br.com.consultaoperadora.backend.entity.ProcessamentoJobEntity;
import br.com.consultaoperadora.backend.entity.StatusProcessamento;
import br.com.consultaoperadora.backend.repository.ArquivoOrigemRepository;
import br.com.consultaoperadora.backend.repository.DuplicidadeLogRepository;
import br.com.consultaoperadora.backend.repository.EmpresaRegistroRepository;
import br.com.consultaoperadora.backend.repository.ProcessamentoJobRepository;
import br.com.consultaoperadora.service.CnpjValidator;
import br.com.consultaoperadora.service.CsvDelimiterDetector;
import br.com.consultaoperadora.service.CsvReaderService;
import br.com.consultaoperadora.service.OperadoraClassifier;
import br.com.consultaoperadora.service.TelefoneNormalizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Serviço de ingestão com persistência (Fase 4).
 *
 * Reaplica as MESMAS regras do core (CNPJ, normalização, classificação), porém
 * grava cada registro classificado no banco. A deduplicação deixa de ser um
 * HashSet em memória e passa a ter DUAS camadas persistentes:
 *   1. dentro do arquivo (Set local, paridade com o legado);
 *   2. entre execuções (consulta + UNIQUE em empresa_registro.cnpj) —
 *      reprocessar o mesmo arquivo não duplica CNPJs.
 * Todo descarte é auditado em {@code duplicidade_log}.
 *
 * Transações (deliberadamente curtas e explícitas):
 *   1. arquivo_origem + processamento_job (EM_EXECUCAO) são commitados antes
 *      da leitura, para que o job exista mesmo se o processamento falhar;
 *   2. registros + auditoria + conclusão do job rodam em uma transação: em
 *      falha, apenas os registros parciais são revertidos;
 *   3. a marcação de FALHA roda em REQUIRES_NEW, sobrevivendo ao rollback da
 *      transação de processamento (antes o status FALHA era perdido).
 */
@Service
public class IngestaoService {

    private static final Logger log = LoggerFactory.getLogger(IngestaoService.class);

    private final ArquivoOrigemRepository arquivos;
    private final ProcessamentoJobRepository jobs;
    private final EmpresaRegistroRepository registros;
    private final DuplicidadeLogRepository duplicidades;
    private final Set<String> ufsPermitidas;
    private final CsvReaderService reader = new CsvReaderService(StandardCharsets.ISO_8859_1);
    private final TransactionTemplate tx;
    private final TransactionTemplate txNovaTransacao;

    public IngestaoService(ArquivoOrigemRepository arquivos,
                           ProcessamentoJobRepository jobs,
                           EmpresaRegistroRepository registros,
                           DuplicidadeLogRepository duplicidades,
                           @org.springframework.beans.factory.annotation.Value(
                                   "${app.ufs-permitidas:AL,BA,CE,MA,PB,PE,PI,RN,SE}") String ufsCsv,
                           PlatformTransactionManager txManager) {
        this.arquivos = arquivos;
        this.jobs = jobs;
        this.registros = registros;
        this.duplicidades = duplicidades;
        this.ufsPermitidas = java.util.Arrays.stream(ufsCsv.split("\\s*,\\s*"))
                .map(s -> s.toUpperCase(Locale.ROOT))
                .collect(java.util.stream.Collectors.toCollection(java.util.LinkedHashSet::new));
        this.tx = new TransactionTemplate(txManager);
        this.txNovaTransacao = new TransactionTemplate(txManager);
        this.txNovaTransacao.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
    }

    /**
     * Processa um CSV já materializado em disco, usando o nome do próprio arquivo
     * como nome de origem.
     *
     * @throws IllegalArgumentException nome do arquivo sem UF permitida
     * @throws IOException              falha de leitura/parse do CSV
     */
    public ProcessamentoJobEntity processar(java.nio.file.Path csvPath) throws IOException {
        return processar(csvPath.toFile(), csvPath.getFileName().toString());
    }

    /**
     * Processa um CSV em disco registrando na auditoria o nome de origem informado
     * (ex.: nome original do upload, que difere do nome do arquivo temporário).
     */
    public ProcessamentoJobEntity processar(java.nio.file.Path csvPath, String nomeArquivoInformado)
            throws IOException {
        return processar(csvPath.toFile(), nomeArquivoInformado);
    }

    public ProcessamentoJobEntity processar(File csvFile) throws IOException {
        return processar(csvFile, csvFile.getName());
    }

    public ProcessamentoJobEntity processar(File csvFile, String nomeArquivoInformado) throws IOException {
        String nomeArquivo = (nomeArquivoInformado == null || nomeArquivoInformado.isBlank())
                ? csvFile.getName() : nomeArquivoInformado;
        String uf = extrairUf(nomeArquivo);
        if (uf == null) {
            throw new IllegalArgumentException(
                    "Nome de arquivo '" + nomeArquivo + "' não corresponde a nenhuma UF permitida "
                            + ufsPermitidas + " (padrões aceitos: uf_*.csv ou *_uf.csv).");
        }

        char delimiter;
        try {
            delimiter = CsvDelimiterDetector.detect(csvFile, StandardCharsets.ISO_8859_1);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        // Transação 1: persiste arquivo + job EM_EXECUCAO (commit imediato).
        ProcessamentoJobEntity job = tx.execute(status -> {
            ArquivoOrigemEntity arquivo = new ArquivoOrigemEntity();
            arquivo.setNomeArquivo(nomeArquivo);
            arquivo.setUf(uf);
            arquivo.setEncoding(StandardCharsets.ISO_8859_1.name());
            arquivo.setDelimitadorDetectado(String.valueOf(delimiter));
            arquivo.setTamanhoBytes(csvFile.length());
            arquivo.setHashSha256(sha256(csvFile));
            arquivo.setCriadoEm(Instant.now());
            arquivos.save(arquivo);

            ProcessamentoJobEntity novo = new ProcessamentoJobEntity();
            novo.setArquivo(arquivo);
            novo.setStatus(StatusProcessamento.EM_EXECUCAO);
            novo.setIniciadoEm(Instant.now());
            return jobs.save(novo); // IDENTITY -> id disponível imediatamente
        });
        if (job == null) {
            throw new IllegalStateException("Falha ao criar o job de processamento para " + nomeArquivo);
        }
        final Long jobId = job.getId();

        Set<String> vistosNoArquivo = new HashSet<>();
        Map<Operadora, Integer> contagem = new LinkedHashMap<>();
        // [0]=lidas, [1]=inseridos, [2]=invalidos, [3]=duplicados
        long[] counters = {0, 0, 0, 0};
        // chaves (jobId,cnpj) já auditadas — evita violar uk_dup_job_cnpj quando o
        // mesmo CNPJ se repete mais de uma vez dentro do arquivo
        Set<String> logsJaGravados = new HashSet<>();

        try {
            // Transação 2: registros + auditoria + conclusão do job.
            ProcessamentoJobEntity concluido = tx.execute(status -> {
                try {
                    reader.forEachLine(csvFile, delimiter, rowData -> {
                        counters[0]++;
                        EmpresaRegistro registro = EmpresaRegistro.fromRow(rowData);
                        if (registro == null) {
                            return; // linha incompleta (paridade com legado)
                        }
                        if (!CnpjValidator.isValidoCompleto(registro.cnpj())) {
                            counters[2]++;
                            return; // API usa critério rígido (formato + DV), como na Fase 3
                        }
                        String cnpjDigitos = CnpjValidator.apenasDigitos(registro.cnpj());
                        String motivoDuplicidade = null;
                        if (vistosNoArquivo.contains(cnpjDigitos)) {
                            motivoDuplicidade = DuplicidadeLogEntity.MOTIVO_REPETIDO_NO_ARQUIVO;
                        } else if (registros.existsByCnpjForUpdate(cnpjDigitos)) {
                            motivoDuplicidade = DuplicidadeLogEntity.MOTIVO_JA_EXISTENTE_BANCO;
                        }
                        vistosNoArquivo.add(cnpjDigitos);
                        if (motivoDuplicidade != null) {
                            counters[3]++;
                            if (logsJaGravados.add(cnpjDigitos)) {
                                duplicidades.save(DuplicidadeLogEntity.de(
                                        jobId, cnpjDigitos, nomeArquivo, motivoDuplicidade));
                            }
                            return; // dedupe PERSISTENTE: CNPJ já conhecido não entra de novo
                        }
                        Operadora operadora = OperadoraClassifier.classify(registro.telefonesRaw());
                        registros.save(EmpresaRegistro.of(registro.asColumns(), cnpjDigitos, operadora, uf,
                                TelefoneNormalizer.normalizeFirstPhoneNumber(registro.telefonesRaw()), jobId));
                        contagem.merge(operadora, 1, Integer::sum);
                        counters[1]++;
                    });
                } catch (IOException e) {
                    // falha de leitura/parse do CSV -> desembalada no catch externo (contrato IOException)
                    throw new UncheckedIOException(e);
                }

                ProcessamentoJobEntity gerenciado = jobs.findById(jobId)
                        .orElseThrow(() -> new IllegalStateException("Job não encontrado: " + jobId));
                gerenciado.setLinhasLidas(counters[0]);
                gerenciado.setRegistrosInseridos((int) counters[1]);
                gerenciado.setCnpjInvalidosDescartados((int) counters[2]);
                gerenciado.setDuplicadosDescartados((int) counters[3]);
                gerenciado.setPorOperadora(formatarContagem(contagem));
                gerenciado.setStatus(StatusProcessamento.CONCLUIDO);
                gerenciado.setFinalizadoEm(Instant.now());
                return jobs.save(gerenciado);
            });

            log.info("Job {}: {} linhas, {} inseridos, {} duplicados, {} CNPJs inválidos ({})",
                    jobId, counters[0], counters[1], counters[3], counters[2], contagem);
            return concluido != null ? concluido : job;
        } catch (RuntimeException e) {
            // Transação 3 (REQUIRES_NEW): o rollback da transação 2 não apaga o status FALHA.
            registrarFalha(jobId, counters[0], nomeArquivo, e);
            if (e instanceof UncheckedIOException uio && uio.getCause() != null) {
                throw uio.getCause(); // mantém o contrato: IOException em falha de leitura/parse
            }
            throw e;
        }
    }

    private void registrarFalha(Long jobId, long linhasLidas, String nomeArquivo, RuntimeException causa) {
        log.error("Job {} falhou ao processar {}", jobId, nomeArquivo, causa);
        String mensagem = truncate(causa.getMessage() != null ? causa.getMessage() : causa.toString(), 500);
        try {
            txNovaTransacao.executeWithoutResult(status -> jobs.findById(jobId).ifPresent(j -> {
                j.setStatus(StatusProcessamento.FALHA);
                j.setMensagemErro(mensagem);
                j.setFinalizadoEm(Instant.now());
                j.setLinhasLidas(linhasLidas);
                jobs.save(j);
            }));
        } catch (RuntimeException falhaAoRegistrar) {
            log.error("Não foi possível registrar FALHA do job {}", jobId, falhaAoRegistrar);
        }
    }

    /** Última visão agregada do banco para o dashboard (contagens reais). */
    public DashboardSnapshot dashboard() {
        List<Object[]> porOperadoraUf = registros.contagemPorOperadoraUf();
        return new DashboardSnapshot(
                registros.count(),
                jobs.count(),
                porOperadoraUf.stream()
                        .map(row -> new OperadoraUf(String.valueOf(row[0]), (String) row[1],
                                ((Number) row[2]).longValue()))
                        .toList());
    }

    public record OperadoraUf(String operadora, String uf, long quantidade) { }
    public record DashboardSnapshot(long totalRegistros, long totalJobs, List<OperadoraUf> itens) { }

    /** Mesma lógica de extração de UF do motor CLI/core (paridade). */
    String extrairUf(String fileName) {
        String lowerCaseName = fileName.toLowerCase(Locale.ROOT);
        for (String uf : ufsPermitidas) {
            String lowerUf = uf.toLowerCase(Locale.ROOT);
            if (lowerCaseName.contains(lowerUf + "_") || lowerCaseName.endsWith("_" + lowerUf + ".csv")) {
                return uf;
            }
        }
        return null;
    }

    private static String formatarContagem(Map<Operadora, Integer> contagem) {
        StringBuilder sb = new StringBuilder();
        contagem.forEach((op, qtd) -> {
            if (!sb.isEmpty()) {
                sb.append("; ");
            }
            sb.append(op.fileNameToken()).append('=').append(qtd);
        });
        return truncate(sb.toString(), 1000);
    }

    private static String truncate(String s, int max) {
        if (s == null) {
            return null;
        }
        return s.length() <= max ? s : s.substring(0, max);
    }

    private static String sha256(File file) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            try (var in = new java.io.FileInputStream(file)) {
                byte[] buf = new byte[8192];
                int read;
                while ((read = in.read(buf)) > 0) {
                    md.update(buf, 0, read);
                }
            }
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException | IOException e) {
            log.warn("Não foi possível calcular hash SHA-256 de {}", file.getName(), e);
            return null;
        }
    }
}
