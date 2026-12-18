package br.com.consultaoperadora.backend.dto;

import io.swagger.v3.oas.annotations.media.Schema;

@Schema(description = "Registro classificado persistido")
public record RegistroResponse(
        Long id,
        @Schema(example = "12345678000195") String cnpj,
        String razaoSocial,
        String endereco,
        String email,
        String anoAbertura,
        String telefones,
        String telefoneNormalizado,
        @Schema(example = "CLARO") String operadora,
        @Schema(example = "AL") String uf) {
}
