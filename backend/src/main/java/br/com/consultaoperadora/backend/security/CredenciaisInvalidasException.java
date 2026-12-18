package br.com.consultaoperadora.backend.security;

/** Login com usuario/senha invalidos ou usuario inativo (HTTP 401). */
public class CredenciaisInvalidasException extends RuntimeException {

    public CredenciaisInvalidasException(String message) {
        super(message);
    }
}
