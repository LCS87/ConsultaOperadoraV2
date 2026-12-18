package br.com.consultaoperadora.service;

import java.util.HashSet;
import java.util.Set;

public final class DeduplicationService {
    private final Set<String> vistos = new HashSet<>();

    public boolean registerIfNew(String cnpj) {
        return vistos.add(cnpj);
    }

    public int uniqueCount() {
        return vistos.size();
    }

    public void reset() {
        vistos.clear();
    }
}
