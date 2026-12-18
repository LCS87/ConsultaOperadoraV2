package br.com.consultaoperadora.service;

import com.opencsv.CSVParserBuilder;
import com.opencsv.CSVReader;
import com.opencsv.CSVReaderBuilder;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.Charset;
import java.util.function.Consumer;

public final class CsvReaderService {
    private final Charset inputEncoding;

    public CsvReaderService(Charset inputEncoding) {
        this.inputEncoding = inputEncoding;
    }

    public long forEachLine(File csvFile, char delimiter, Consumer<String[]> onRow) throws IOException {
        try {
            return readLines(csvFile, delimiter, onRow);
        } catch (com.opencsv.exceptions.CsvValidationException e) {
            throw new IOException("Falha de validação CSV em " + csvFile.getName() + ": " + e.getMessage(), e);
        }
    }

    private long readLines(File csvFile, char delimiter, Consumer<String[]> onRow)
            throws IOException, com.opencsv.exceptions.CsvValidationException {
        long count = 0;
        try (CSVReader reader = new CSVReaderBuilder(
                new InputStreamReader(new FileInputStream(csvFile), inputEncoding))
                .withCSVParser(new CSVParserBuilder()
                        .withSeparator(delimiter)
                        .withQuoteChar('"')
                        .build())
                .build()) {
            reader.readNext();

            String[] rowData;
            while ((rowData = reader.readNext()) != null) {
                count++;
                onRow.accept(rowData);
            }
        } catch (com.opencsv.exceptions.CsvMalformedLineException e) {
            throw new IOException("Falha de validação CSV em " + csvFile.getName() + ": " + e.getMessage(), e);
        }
        return count;
    }
}
