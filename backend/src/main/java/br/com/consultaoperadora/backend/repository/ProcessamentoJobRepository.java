package br.com.consultaoperadora.backend.repository;

import br.com.consultaoperadora.backend.entity.ProcessamentoJobEntity;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

/**
 * Repositório de jobs de processamento (Fase 4).
 *
 * Os métodos usados pela API carregam o arquivo de origem via EntityGraph:
 * com {@code spring.jpa.open-in-view=false}, acessar a associação LAZY fora da
 * transação lançaria LazyInitializationException ao montar o JobResponse.
 */
public interface ProcessamentoJobRepository extends JpaRepository<ProcessamentoJobEntity, Long> {

    @EntityGraph(attributePaths = "arquivo")
    List<ProcessamentoJobEntity> findTop20ByOrderByIdDesc();

    @Override
    @EntityGraph(attributePaths = "arquivo")
    Optional<ProcessamentoJobEntity> findById(Long id);
}
