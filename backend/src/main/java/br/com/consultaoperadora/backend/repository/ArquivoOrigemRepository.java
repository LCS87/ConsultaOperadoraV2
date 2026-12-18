package br.com.consultaoperadora.backend.repository;

import br.com.consultaoperadora.backend.entity.ArquivoOrigemEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ArquivoOrigemRepository extends JpaRepository<ArquivoOrigemEntity, Long> {
}
