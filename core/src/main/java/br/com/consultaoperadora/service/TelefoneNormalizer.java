package br.com.consultaoperadora.service;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class TelefoneNormalizer {
    private static final Pattern FLEX_NUMBER_PATTERN = Pattern.compile(
            "(\\d{2})[- ]*(\\d{4,5})[- ]*(\\d{4})|\\((\\d{2})\\)\\s*([\\d\\s-]+)");

    private TelefoneNormalizer() {
    }

    public static String normalizeFirstPhoneNumber(String telefonesRaw) {
        if (telefonesRaw == null || telefonesRaw.trim().isEmpty() || telefonesRaw.contains("()")) {
            return "";
        }
        Matcher matcher = FLEX_NUMBER_PATTERN.matcher(telefonesRaw);

        String ddd = null;
        String numero = null;

        if (matcher.find()) {
            if (matcher.group(1) != null) {
                ddd = matcher.group(1);
                numero = matcher.group(2) + matcher.group(3);
            } else if (matcher.group(4) != null) {
                ddd = matcher.group(4);
                numero = matcher.group(5).replaceAll("[^\\d]", "");
            }
        }
        if (ddd == null || numero == null) {
            return "";
        }
        numero = numero.replaceAll("[^\\d]", "");

        // Celulares antigos de 8 dígitos (iniciando em 6-9) recebem o nono dígito.
        if (numero.length() == 8 && numero.matches("^[6-9]\\d{7}$")) {
            numero = "9" + numero;
        }
        return "55" + ddd + numero;
    }
}
