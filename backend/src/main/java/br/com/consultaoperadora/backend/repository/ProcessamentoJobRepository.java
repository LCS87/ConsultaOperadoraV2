package br.com.consultaoperadora.backend.repository;

import br.com.consultaoperadora.backend.entity.ProcessamentoJobEntity;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

public interface ProcessamentoJobRepository extends JpaRepository<ProcessamentoJobEntity, Long> {
    // open-in-view=false: carrega o arquivo junto do job para os DTOs.
    @EntityGraph(attributePaths = "arquivo")
    List<ProcessamentoJobEntity> findTop20ByOrderByIdDesc();

    @Override
    @EntityGraph(attributePaths = "arquivo")
    Optional<ProcessamentoJobEntity> findById(Long id);
}
