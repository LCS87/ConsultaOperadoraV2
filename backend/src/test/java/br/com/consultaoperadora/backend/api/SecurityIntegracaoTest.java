package br.com.consultaoperadora.backend.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Fase 5 — Security: testes de integracao reais (sem @WithMockUser) cobrindo
 * JWT Bearer, login/refresh/logout, papeis ADMIN x USER e endpoints publicos.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class SecurityIntegracaoTest {

    private static final String CSV_OK = """
            cnpj_completo;razao_social;endereco_completo;email;ano_abertura;telefones
            12.345.678/0001-95;Alpha Ltda;Rua A;a@a.com;2010;82-3311-1200
            """;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    private JsonNode login(String username, String password) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "username", username, "password", password))))
                .andExpect(status().isOk())
                .andReturn();
        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

    @Test
    void endpointsProtegidosSemTokenRetornam401Json() throws Exception {
        mockMvc.perform(get("/api/v1/dashboard/resumo"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.erro").value("Nao autenticado"));

        mockMvc.perform(get("/api/cnpj/validar").param("cnpj", "12.345.678/0001-95"))
                .andExpect(status().isUnauthorized());

        MockMultipartFile file = new MockMultipartFile("file", "al_ativos.csv", "text/csv",
                CSV_OK.getBytes(StandardCharsets.ISO_8859_1));
        mockMvc.perform(multipart("/api/v1/arquivos/upload").file(file))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void documentacaoOpenApiEhPublica() throws Exception {
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.info.title").value("Consulta Operadora API"));
    }

    @Test
    void loginValidoRetornaTokensERoles() throws Exception {
        JsonNode body = login("admin", "admin123");
        String accessToken = body.get("accessToken").asText();

        assertThat(accessToken).isNotBlank();
        assertThat(body.get("refreshToken").asText()).isNotBlank();
        assertThat(body.get("tokenType").asText()).isEqualTo("Bearer");
        assertThat(body.get("expiresIn").asLong()).isPositive();
        assertThat(body.get("nome").asText()).isEqualTo("Administrador");
        List<String> roles = objectMapper.convertValue(body.get("roles"),
                objectMapper.getTypeFactory().constructCollectionType(List.class, String.class));
        assertThat(roles).contains("ROLE_ADMIN", "ROLE_USER");

        mockMvc.perform(get("/api/v1/auth/me").header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.username").value("admin"))
                .andExpect(jsonPath("$.roles[0]").isString());

        mockMvc.perform(get("/api/v1/dashboard/resumo").header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalRegistros").isNumber());
    }

    @Test
    void loginComCredenciaisInvalidasRetorna401EValidacaoRetorna400() throws Exception {
        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "username", "admin", "password", "senha-errada"))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.erro").value("Nao autenticado"));

        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "username", "fantasma", "password", "qualquer"))))
                .andExpect(status().isUnauthorized());

        mockMvc.perform(post("/api/v1/auth/login")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"username\":\"admin\",\"password\":\"\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void tokenInvalidoRetorna401() throws Exception {
        mockMvc.perform(get("/api/v1/dashboard/resumo")
                        .header("Authorization", "Bearer token.invalido.aqui"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));
    }

    @Test
    void perfilUserConsultaMasNaoFazUploadNemClassificacao() throws Exception {
        String accessToken = login("user", "user123").get("accessToken").asText();

        mockMvc.perform(get("/api/v1/registros")
                        .header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/v1/dashboard/resumo")
                        .header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isOk());

        MockMultipartFile file = new MockMultipartFile("file", "al_ativos.csv", "text/csv",
                CSV_OK.getBytes(StandardCharsets.ISO_8859_1));
        mockMvc.perform(multipart("/api/v1/arquivos/upload").file(file)
                        .header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403))
                .andExpect(jsonPath("$.erro").value("Acesso negado"));

        mockMvc.perform(multipart("/api/classificacao").file(file)
                        .header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isForbidden());
    }

    @Test
    void perfilAdminFazUpload() throws Exception {
        String accessToken = login("admin", "admin123").get("accessToken").asText();

        MockMultipartFile file = new MockMultipartFile("file", "al_security_admin.csv", "text/csv",
                CSV_OK.getBytes(StandardCharsets.ISO_8859_1));
        mockMvc.perform(multipart("/api/v1/arquivos/upload").file(file)
                        .header("Authorization", "Bearer " + accessToken))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("CONCLUIDO"))
                .andExpect(jsonPath("$.arquivo").value("al_security_admin.csv"));
    }

    @Test
    void refreshRotacionaERevogaTokenAntigoE_logoutRevoga() throws Exception {
        JsonNode inicial = login("user", "user123");
        String refreshAntigo = inicial.get("refreshToken").asText();

        MvcResult renovadoResult = mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "refreshToken", refreshAntigo))))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode renovado = objectMapper.readTree(renovadoResult.getResponse().getContentAsString());
        String refreshNovo = renovado.get("refreshToken").asText();
        assertThat(refreshNovo).isNotBlank().isNotEqualTo(refreshAntigo);
        assertThat(renovado.get("accessToken").asText()).isNotBlank();

        // rotacao: o refresh antigo nao pode ser reutilizado
        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "refreshToken", refreshAntigo))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));

        // logout revoga o refresh atual
        mockMvc.perform(post("/api/v1/auth/logout")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "refreshToken", refreshNovo))))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/v1/auth/refresh")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(Map.of(
                                "refreshToken", refreshNovo))))
                .andExpect(status().isUnauthorized());
    }
}
