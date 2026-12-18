package br.com.consultaoperadora.backend.repository;

import br.com.consultaoperadora.backend.entity.RefreshTokenEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Optional;

public interface RefreshTokenRepository extends JpaRepository<RefreshTokenEntity, Long> {

    Optional<RefreshTokenEntity> findByToken(String token);

    /** Revoga todos os refresh tokens ativos de um usuario (ex.: troca de senha / bloqueio). */
    @Modifying
    @Query("update RefreshTokenEntity r set r.revogado = true where r.userId = :userId and r.revogado = false")
    int revogarTodosDoUsuario(@Param("userId") Long userId);
}
