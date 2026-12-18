package br.com.consultaoperadora.batch;

import java.text.NumberFormat;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public final class MetricasProcessamento {
    private static final Locale LOCALE_PT_BR = new Locale("pt", "BR");

    private final AtomicLong totalRecordsProcessed = new AtomicLong(0);
    private final AtomicInteger totalCsvFilesGenerated = new AtomicInteger(0);
    private final AtomicInteger successfulFiles = new AtomicInteger(0);
    private final AtomicInteger failedFiles = new AtomicInteger(0);

    public void addRegistrosUnicos(int count) {
        totalRecordsProcessed.addAndGet(count);
    }

    public void incrementCsvFilesGerados(int count) {
        totalCsvFilesGenerated.addAndGet(count);
    }

    public void markFileSuccess() {
        successfulFiles.incrementAndGet();
    }

    public void markFileFailure() {
        failedFiles.incrementAndGet();
    }

    public long getRegistrosProcessados() {
        return totalRecordsProcessed.get();
    }

    public int getCsvFilesGerados() {
        return totalCsvFilesGenerated.get();
    }

    public int getSuccessfulFiles() {
        return successfulFiles.get();
    }

    public int getFailedFiles() {
        return failedFiles.get();
    }

    public boolean houveFalhas() {
        return failedFiles.get() > 0;
    }

    private final ConcurrentHashMap<String, AtomicLong> porOperadora = new ConcurrentHashMap<>();

    public void addRegistroOperadora(String operadoraToken, long count) {
        if (operadoraToken == null || count <= 0) {
            return;
        }
        porOperadora.computeIfAbsent(operadoraToken, k -> new AtomicLong()).addAndGet(count);
    }

    public Map<String, Long> getContagemPorOperadora() {
        Map<String, Long> snapshot = new LinkedHashMap<>();
        porOperadora.forEach((k, v) -> snapshot.put(k, v.get()));
        return snapshot;
    }

    public static String formatNumber(long value) {
        return NumberFormat.getNumberInstance(LOCALE_PT_BR).format(value);
    }

    public static String formatDuration(long totalSeconds) {
        long h = totalSeconds / 3600;
        long m = (totalSeconds % 3600) / 60;
        long s = totalSeconds % 60;
        return String.format("%02d:%02d:%02d", h, m, s);
    }

    @Override
    public String toString() {
        int found = successfulFiles.get() + failedFiles.get();
        return "Metricas{registros=" + formatNumber(totalRecordsProcessed.get())
                + ", csvGerados=" + totalCsvFilesGenerated.get()
                + ", ok=" + successfulFiles.get() + "/" + found + '}';
    }
}
