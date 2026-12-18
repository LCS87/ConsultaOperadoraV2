package br.com.consultaoperadora.backend.service;

import br.com.consultaoperadora.batch.MotorClassificacaoService;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;
import java.util.function.BiFunction;

@Service
public class UploadProcessingService {
    private final MotorClassificacaoService motor;
    private final Path uploadDir;

    public UploadProcessingService(MotorClassificacaoService motor) throws IOException {
        this.motor = motor;
        this.uploadDir = Files.createTempDirectory("consulta-operadora-uploads");
        this.uploadDir.toFile().deleteOnExit();
    }

    public MotorClassificacaoService.Resultado processarUpload(MultipartFile file) throws IOException {
        return comMultipartFileMaterializado(file, (destino, nomeNormalizado) -> {
            try {
                return motor.classificarArquivo(destino, nomeNormalizado);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    public <T> T processarComPersistencia(MultipartFile file,
                                          BiFunction<java.io.File, String, T> consumidor) throws IOException {
        return comMultipartFileMaterializado(file,
                (destino, nomeNormalizado) -> consumidor.apply(destino.toFile(), nomeNormalizado));
    }

    private <T> T comMultipartFileMaterializado(MultipartFile file,
                                                BiFunction<Path, String, T> acao) throws IOException {
        if (file == null || file.isEmpty()) {
            throw new IllegalArgumentException("Arquivo vazio ou ausente no multipart 'file'.");
        }
        String original = sanitizeFileName(file.getOriginalFilename());
        if (!original.toLowerCase().endsWith(".csv")) {
            throw new IllegalArgumentException("Apenas arquivos .csv sao aceitos (recebido: " + original + ").");
        }

        String nomeParaMotor = normalizarNomeParaMotor(original);
        // O nome normalizado (não o temporário "up-...") é o que chega ao motor e à auditoria.
        Path destino = Files.createTempFile(uploadDir, "up-", "-" + nomeParaMotor);
        try (InputStream in = file.getInputStream()) {
            Files.copy(in, destino, StandardCopyOption.REPLACE_EXISTING);
        }
        try {
            return acao.apply(destino, nomeParaMotor);
        } finally {
            Files.deleteIfExists(destino);
        }
    }

    static String sanitizeFileName(String originalFilename) {
        if (originalFilename == null || originalFilename.isBlank()) {
            return "upload.csv";
        }
        String base = Path.of(originalFilename.replace('\\', '/')).getFileName().toString();
        base = base.replaceAll("[^A-Za-z0-9._-]", "_");
        return base.isBlank() ? "upload.csv" : base;
    }

    // al-ativos.csv -> al_ativos.csv: o motor só reconhece o padrão legado uf_*.csv.
    static String normalizarNomeParaMotor(String nomeSanitizado) {
        String lower = nomeSanitizado.toLowerCase(Locale.ROOT);

        return lower.replaceFirst("^([a-z]{2})-", "$1_");
    }

    public MotorClassificacaoService.Resultado classificarArquivoLocal(Path csvPath) throws IOException {
        return motor.classificarArquivo(csvPath);
    }
}
