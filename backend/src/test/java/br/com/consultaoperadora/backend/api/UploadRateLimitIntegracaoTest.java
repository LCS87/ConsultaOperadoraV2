package br.com.consultaoperadora.backend.api;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Fase 5 — Rate limiting basico de uploads por usuario (HTTP 429).
 * Contexto proprio com limite baixo (2/min) para o teste ser rapido e deterministico.
 */
@SpringBootTest(properties = "app.security.upload-rate-limit-per-minute=2")
@AutoConfigureMockMvc
@ActiveProfiles("test")
@WithMockUser(username = "rate-limit-admin", roles = {"ADMIN", "USER"})
class UploadRateLimitIntegracaoTest {

    private static final String CSV_OK = """
            cnpj_completo;razao_social;endereco_completo;email;ano_abertura;telefones
            12.345.678/0001-95;Alpha Ltda;Rua A;a@a.com;2010;82-3311-1200
            """;

    @Autowired
    private MockMvc mockMvc;

    private MockMultipartFile csv(String nome) {
        return new MockMultipartFile("file", nome, "text/csv",
                CSV_OK.getBytes(StandardCharsets.ISO_8859_1));
    }

    @Test
    void terceiroUploadNoMesmoMinutoRetorna429() throws Exception {
        for (int i = 1; i <= 2; i++) {
            mockMvc.perform(multipart("/api/v1/arquivos/upload").file(csv("al_rate_" + i + ".csv")))
                    .andExpect(status().isAccepted());
        }

        mockMvc.perform(multipart("/api/v1/arquivos/upload").file(csv("al_rate_3.csv")))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string("Retry-After", "60"))
                .andExpect(jsonPath("$.status").value(429))
                .andExpect(jsonPath("$.erro").value("Muitas requisicoes"));
    }
}
