package br.com.consultaoperadora.model;

import java.util.Locale;

public enum Operadora {
    CLARO("CLARO"),
    VIVO("VIVO"),
    TIM("TIM"),
    OI("OI"),
    FIXO("FIXO"),

    SEM_OPERADORA("SEM OPERADORA");

    private final String displayName;

    Operadora(String displayName) {
        this.displayName = displayName;
    }

    public String displayName() {
        return displayName;
    }

    // displayName usa "SEM OPERADORA"; o arquivo de saída mantém "SEM_OPERADORA".
    public String fileNameToken() {
        return name();
    }

    public static Operadora fromRaw(String raw) {
        if (raw == null) {
            return SEM_OPERADORA;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        for (Operadora o : values()) {
            if (o.name().equals(normalized) || o.displayName.equals(normalized)) {
                return o;
            }
        }
        return SEM_OPERADORA;
    }
}
