package br.com.consultaoperadora.backend.dto;

import java.util.List;

public record TokenResponse(
        String accessToken,
        String refreshToken,
        String tokenType,
        long expiresIn,
        String username,
        String nome,
        List<String> roles) {
}
