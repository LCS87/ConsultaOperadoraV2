package br.com.consultaoperadora.batch;

import br.com.consultaoperadora.model.EmpresaRegistro;
import br.com.consultaoperadora.model.Operadora;
import br.com.consultaoperadora.service.CnpjValidator;
import br.com.consultaoperadora.service.CsvDelimiterDetector;
import br.com.consultaoperadora.service.CsvReaderService;
import br.com.consultaoperadora.service.DeduplicationService;
import br.com.consultaoperadora.service.OperadoraClassifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class MotorClassificacaoService {
    private static final Logger log = LoggerFactory.getLogger(MotorClassificacaoService.class);

    public record Resultado(
            String fileName,
            String uf,
            long linhasLidas,
            int registrosUnicos,
            Map<String, Long> contagemPorOperadora,
            Map<String, List<String[]>> detalhePorOperadora) {
    }

    private final List<String> ufsPermitidas;
    private final CsvReaderService readerService = new CsvReaderService(StandardCharsets.ISO_8859_1);

    public MotorClassificacaoService(List<String> ufsPermitidas) {
        this.ufsPermitidas = List.copyOf(ufsPermitidas);
    }

    public Resultado classificarArquivo(Path csvPath) throws IOException {
        return classificarArquivo(csvPath, true);
    }

    public Resultado classificarArquivo(Path csvPath, boolean validarDigitosVerificadores) throws IOException {
        return classificarArquivo(csvPath, csvPath.getFileName().toString(), validarDigitosVerificadores);
    }

    public Resultado classificarArquivo(Path csvPath, String nomeArquivoLogico) throws IOException {
        return classificarArquivo(csvPath, nomeArquivoLogico, true);
    }

    public Resultado classificarArquivo(Path csvPath, String nomeArquivoLogico,
                                        boolean validarDigitosVerificadores) throws IOException {
        String fileName = (nomeArquivoLogico == null || nomeArquivoLogico.isBlank())
                ? csvPath.getFileName().toString() : nomeArquivoLogico;
        String uf = extrairUf(fileName);
        if (uf == null) {
            throw new IllegalArgumentException(
                    "Nome de arquivo '" + fileName + "' não corresponde a nenhuma UF permitida "
                            + ufsPermitidas + " (padrões aceitos: uf_*.csv ou *_uf.csv).");
        }

        char delimiter = CsvDelimiterDetector.detect(csvPath.toFile(), StandardCharsets.ISO_8859_1);

        Map<Operadora, List<EmpresaRegistro>> buckets = new EnumMap<>(Operadora.class);
        for (Operadora o : Operadora.values()) {
            buckets.put(o, new ArrayList<>());
        }
        DeduplicationService dedup = new DeduplicationService();
        long[] counters = {0, 0};

        readerService.forEachLine(csvPath.toFile(), delimiter, rowData -> {
            counters[0]++;
            EmpresaRegistro registro = EmpresaRegistro.fromRow(rowData);
            if (registro == null) {
                return;
            }
            if (validarDigitosVerificadores
                    ? !CnpjValidator.isValidoCompleto(registro.cnpj())
                    : !CnpjValidator.isFormatoValido(registro.cnpj())) {
                return;
            }
            if (!dedup.registerIfNew(registro.cnpj())) {
                return;
            }
            counters[1]++;
            Operadora operadora = OperadoraClassifier.classify(registro.telefonesRaw());
            buckets.get(operadora).add(registro);
        });

        Map<String, Long> contagem = new LinkedHashMap<>();
        Map<String, List<String[]>> detalhe = new LinkedHashMap<>();
        buckets.forEach((operadora, lista) -> {
            if (!lista.isEmpty()) {
                contagem.put(operadora.fileNameToken(), (long) lista.size());
                detalhe.put(operadora.fileNameToken(),
                        lista.stream().map(EmpresaRegistro::asColumns).toList());
            }
        });

        log.info("Motor REST: {} classificou {} linhas, {} únicos ({})",
                fileName, counters[0], counters[1], contagem);

        return new Resultado(fileName, uf, counters[0], (int) counters[1], contagem, detalhe);
    }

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
}
