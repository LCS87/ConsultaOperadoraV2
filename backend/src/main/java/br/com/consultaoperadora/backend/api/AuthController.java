package br.com.consultaoperadora.backend.api;

import br.com.consultaoperadora.backend.dto.LoginRequest;
import br.com.consultaoperadora.backend.dto.RefreshRequest;
import br.com.consultaoperadora.backend.dto.TokenResponse;
import br.com.consultaoperadora.backend.dto.UsuarioResponse;
import br.com.consultaoperadora.backend.service.AuthService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** Endpoints publicos de autenticacao JWT (Fase 5 - Security). */
@RestController
@RequestMapping("/api/v1/auth")
@Tag(name = "Autenticacao", description = "Login, refresh, logout e usuario atual (JWT Bearer)")
public class AuthController {

    private final AuthService authService;

    public AuthController(AuthService authService) {
        this.authService = authService;
    }

    @Operation(summary = "Autentica com usuario/senha e devolve access token JWT + refresh token")
    @PostMapping("/login")
    public TokenResponse login(@Valid @RequestBody LoginRequest request) {
        return authService.login(request.username(), request.password());
    }

    @Operation(summary = "Renova o access token usando um refresh token (o refresh antigo e revogado)")
    @PostMapping("/refresh")
    public TokenResponse refresh(@Valid @RequestBody RefreshRequest request) {
        return authService.refresh(request.refreshToken());
    }

    @Operation(summary = "Revoga o refresh token informado (logout)")
    @PostMapping("/logout")
    public ResponseEntity<Map<String, Object>> logout(@Valid @RequestBody RefreshRequest request) {
        authService.logout(request.refreshToken());
        return ResponseEntity.ok(Map.of("mensagem", "Logout realizado; refresh token revogado."));
    }

    @Operation(summary = "Dados do usuario autenticado no token atual")
    @GetMapping("/me")
    @PreAuthorize("isAuthenticated()")
    public UsuarioResponse me(@AuthenticationPrincipal Jwt jwt) {
        return authService.me(jwt.getSubject());
    }
}
