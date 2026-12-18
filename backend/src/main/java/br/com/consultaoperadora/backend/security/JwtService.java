package br.com.consultaoperadora.backend.security;

import br.com.consultaoperadora.backend.entity.AppUserEntity;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.Instant;

/**
 * Emissao de access tokens JWT (HS256) com claims {@code sub}, {@code roles},
 * {@code nome}, {@code iss}, {@code iat} e {@code exp}.
 */
@Service
public class JwtService {

    public static final String ISSUER = "consulta-operadora-api";

    private final JwtEncoder encoder;
    private final Duration accessTtl;

    public JwtService(JwtEncoder encoder,
                      @Value("${app.security.jwt.access-ttl:15m}") Duration accessTtl) {
        this.encoder = encoder;
        this.accessTtl = accessTtl;
    }

    public String gerarAccessToken(AppUserEntity user) {
        Instant agora = Instant.now();
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer(ISSUER)
                .issuedAt(agora)
                .expiresAt(agora.plus(accessTtl))
                .subject(user.getUsername())
                .claim("roles", user.roleList())
                .claim("nome", user.getNome())
                .build();
        JwsHeader header = JwsHeader.with(MacAlgorithm.HS256).type("JWT").build();
        return encoder.encode(JwtEncoderParameters.from(header, claims)).getTokenValue();
    }

    public long accessTtlSeconds() {
        return accessTtl.toSeconds();
    }
}
