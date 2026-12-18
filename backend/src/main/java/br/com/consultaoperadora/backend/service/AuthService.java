package br.com.consultaoperadora.backend.service;

import br.com.consultaoperadora.backend.dto.TokenResponse;
import br.com.consultaoperadora.backend.dto.UsuarioResponse;
import br.com.consultaoperadora.backend.entity.AppUserEntity;
import br.com.consultaoperadora.backend.entity.RefreshTokenEntity;
import br.com.consultaoperadora.backend.repository.AppUserRepository;
import br.com.consultaoperadora.backend.repository.RefreshTokenRepository;
import br.com.consultaoperadora.backend.security.CredenciaisInvalidasException;
import br.com.consultaoperadora.backend.security.JwtService;
import br.com.consultaoperadora.backend.security.RefreshTokenInvalidoException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

/**
 * Autenticacao da Fase 5: login com BCrypt + emissao de access token JWT e
 * refresh token opaco persistido (com rotacao e revogacao no logout).
 */
@Service
public class AuthService {

    private static final SecureRandom RANDOM = new SecureRandom();

    private final AuthenticationManager authenticationManager;
    private final AppUserRepository users;
    private final RefreshTokenRepository refreshTokens;
    private final JwtService jwtService;
    private final Duration refreshTtl;

    public AuthService(AuthenticationManager authenticationManager,
                       AppUserRepository users,
                       RefreshTokenRepository refreshTokens,
                       JwtService jwtService,
                       @Value("${app.security.jwt.refresh-ttl:7d}") Duration refreshTtl) {
        this.authenticationManager = authenticationManager;
        this.users = users;
        this.refreshTokens = refreshTokens;
        this.jwtService = jwtService;
        this.refreshTtl = refreshTtl;
    }

    @Transactional
    public TokenResponse login(String username, String password) {
        String login = username == null ? "" : username.trim();
        try {
            Authentication auth = authenticationManager.authenticate(
                    new UsernamePasswordAuthenticationToken(login, password));
            if (!auth.isAuthenticated()) {
                throw new CredenciaisInvalidasException("Usuario ou senha invalidos.");
            }
        } catch (AuthenticationException e) {
            throw new CredenciaisInvalidasException("Usuario ou senha invalidos.");
        }
        AppUserEntity user = users.findByUsernameIgnoreCase(login)
                .orElseThrow(() -> new CredenciaisInvalidasException("Usuario ou senha invalidos."));
        return emitirTokens(user);
    }

    /** Rotaciona o refresh token: o antigo e revogado e um novo par e emitido. */
    @Transactional
    public TokenResponse refresh(String refreshToken) {
        RefreshTokenEntity atual = refreshTokens.findByToken(refreshToken)
                .orElseThrow(() -> new RefreshTokenInvalidoException("Refresh token inexistente ou invalido."));
        if (atual.isRevogado() || atual.getExpiresAt().isBefore(Instant.now())) {
            throw new RefreshTokenInvalidoException("Refresh token expirado ou revogado. Faca login novamente.");
        }
        AppUserEntity user = users.findById(atual.getUserId())
                .filter(AppUserEntity::isAtivo)
                .orElseThrow(() -> new RefreshTokenInvalidoException("Usuario inativo ou inexistente."));
        atual.setRevogado(true);
        refreshTokens.save(atual);
        return emitirTokens(user);
    }

    @Transactional
    public void logout(String refreshToken) {
        refreshTokens.findByToken(refreshToken).ifPresent(token -> {
            if (!token.isRevogado()) {
                token.setRevogado(true);
                refreshTokens.save(token);
            }
        });
    }

    @Transactional(readOnly = true)
    public UsuarioResponse me(String username) {
        AppUserEntity user = users.findByUsernameIgnoreCase(username)
                .orElseThrow(() -> new CredenciaisInvalidasException("Usuario autenticado nao encontrado."));
        return new UsuarioResponse(user.getUsername(), user.getNome(), user.roleList());
    }

    private TokenResponse emitirTokens(AppUserEntity user) {
        String accessToken = jwtService.gerarAccessToken(user);
        RefreshTokenEntity refresh = new RefreshTokenEntity();
        refresh.setUserId(user.getId());
        refresh.setToken(gerarTokenOpaco());
        refresh.setCriadoEm(Instant.now());
        refresh.setExpiresAt(Instant.now().plus(refreshTtl));
        refresh.setRevogado(false);
        refreshTokens.save(refresh);
        return new TokenResponse(accessToken, refresh.getToken(), "Bearer",
                jwtService.accessTtlSeconds(), user.getUsername(), user.getNome(), user.roleList());
    }

    private static String gerarTokenOpaco() {
        byte[] bytes = new byte[48];
        RANDOM.nextBytes(bytes);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }
}
