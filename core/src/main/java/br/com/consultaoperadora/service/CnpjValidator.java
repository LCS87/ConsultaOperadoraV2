package br.com.consultaoperadora.service;

import java.util.regex.Pattern;

public final class CnpjValidator {
    private static final Pattern DEZ_QUATRO_DIGITOS = Pattern.compile("^\\d{14}$");

    private CnpjValidator() {
    }

    // Formato legado (14 dígitos) usado pelo CLI; a API usa isValidoCompleto (formato + DV).
    public static boolean isFormatoValido(String cnpj) {
        String digitos = apenasDigitos(cnpj);
        return !digitos.isEmpty() && DEZ_QUATRO_DIGITOS.matcher(digitos).matches();
    }

    public static String apenasDigitos(String cnpj) {
        if (cnpj == null || cnpj.isEmpty()) {
            return "";
        }

        if (!cnpj.matches("[0-9./\\-]+")) {
            return "";
        }
        return cnpj.replaceAll("[^\\d]", "");
    }

    public static boolean isValidoCompleto(String cnpj) {
        return isFormatoValido(cnpj) && digitosVerificadoresValidos(cnpj);
    }

    public static boolean digitosVerificadoresValidos(String cnpj) {
        if (cnpj == null) {
            return false;
        }
        String digits = cnpj.replaceAll("\\D", "");
        if (digits.length() != 14 || digits.matches("^(\\d)\\1{13}$")) {
            return false;
        }
        return digits.charAt(12) == digitoVerificador(digits, DV1_WEIGHTS)
                && digits.charAt(13) == digitoVerificador(digits, DV2_WEIGHTS);
    }

    private static final int[] DV1_WEIGHTS = {5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};
    private static final int[] DV2_WEIGHTS = {6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2};

    private static char digitoVerificador(String digits, int[] weights) {
        int sum = 0;
        for (int i = 0; i < weights.length; i++) {
            sum += (digits.charAt(i) - '0') * weights[i];
        }
        int remainder = sum % 11;
        return (char) ('0' + (remainder < 2 ? 0 : 11 - remainder));
    }
}
