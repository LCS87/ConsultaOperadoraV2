package br.com.consultaoperadora.backend.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.MediaType;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Rate limiting basico em memoria (janela deslizante de 60s) por usuario
 * autenticado para endpoints de upload/processamento. Excedeu -> HTTP 429.
 * Deve ser posicionado DEPOIS do AuthorizationFilter (so usuarios autorizados
 * chegam aqui; sem token continua retornando 401).
 */
public class UploadRateLimitFilter extends OncePerRequestFilter {

    private static final long JANELA_MS = 60_000L;

    private final int limitePorMinuto;
    private final ConcurrentHashMap<String, Deque<Long>> janelas = new ConcurrentHashMap<>();

    public UploadRateLimitFilter(int limitePorMinuto) {
        this.limitePorMinuto = limitePorMinuto;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        if (limitePorMinuto <= 0 || !"POST".equalsIgnoreCase(request.getMethod())) {
            return true;
        }
        String path = request.getRequestURI();
        return !("/api/v1/arquivos/upload".equals(path) || "/api/classificacao".equals(path));
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String usuario = "anonimo";
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth != null && auth.isAuthenticated()) {
            usuario = auth.getName();
        }
        String chave = usuario + "|" + request.getRequestURI();
        Deque<Long> marcos = janelas.computeIfAbsent(chave, k -> new ArrayDeque<>());
        long agora = System.currentTimeMillis();
        synchronized (marcos) {
            while (!marcos.isEmpty() && agora - marcos.peekFirst() >= JANELA_MS) {
                marcos.pollFirst();
            }
            if (marcos.size() >= limitePorMinuto) {
                response.setStatus(429);
                response.setContentType(MediaType.APPLICATION_JSON_VALUE);
                response.setCharacterEncoding(StandardCharsets.UTF_8.name());
                response.setHeader("Retry-After", "60");
                response.getWriter().write(
                        "{\"status\":429,\"erro\":\"Muitas requisicoes\","
                                + "\"mensagem\":\"Limite de uploads por minuto excedido. Tente novamente em instantes.\"}");
                return;
            }
            marcos.addLast(agora);
        }
        filterChain.doFilter(request, response);
    }
}
