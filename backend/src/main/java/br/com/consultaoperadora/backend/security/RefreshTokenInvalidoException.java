package br.com.consultaoperadora.backend.security;

/** Refresh token inexistente, expirado ou revogado (HTTP 401). */
public class RefreshTokenInvalidoException extends RuntimeException {

    public RefreshTokenInvalidoException(String message) {
        super(message);
    }
}
