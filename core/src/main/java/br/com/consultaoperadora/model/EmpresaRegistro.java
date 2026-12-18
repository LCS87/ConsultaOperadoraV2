package br.com.consultaoperadora.model;

import br.com.consultaoperadora.model.converter.StringArrayConverter;
import jakarta.persistence.Column;
import jakarta.persistence.Convert;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.Arrays;

@Entity
@Table(name = "empresa_registro",
        uniqueConstraints = @UniqueConstraint(name = "uk_empresa_cnpj", columnNames = "cnpj_digitos"),
        indexes = {
                @Index(name = "idx_empresa_operadora_uf", columnList = "operadora,uf"),
                @Index(name = "idx_empresa_job", columnList = "job_id")
        })
public class EmpresaRegistro {
    public static final int EXPECTED_MIN_COLUMNS = 6;
    public static final String[] EXPORT_HEADER = {
            "cnpj_completo", "razao_social", "endereco_completo", "email", "ano_abertura", "telefones"};

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "cnpj_digitos", length = 14)
    private String cnpjDigitos;

    @Column(length = 20)
    private String operadora;

    @Column(length = 2)
    private String uf;

    @Column(name = "telefone_normalizado", length = 32)
    private String telefoneNormalizado;

    @Column(name = "job_id")
    private Long jobId;

    @Column(name = "columns", columnDefinition = "TEXT")
    @Convert(converter = StringArrayConverter.class)
    private String[] columns;

    public EmpresaRegistro() {
    }

    public EmpresaRegistro(String[] columns) {
        this.columns = columns;
    }

    public static EmpresaRegistro fromRow(String[] rowData) {
        if (rowData == null || rowData.length < EXPECTED_MIN_COLUMNS) {
            return null;
        }
        return new EmpresaRegistro(Arrays.copyOfRange(rowData, 0, EXPECTED_MIN_COLUMNS));
    }

    public static EmpresaRegistro of(String[] columns, String cnpjDigitos, Operadora operadora,
                                     String uf, String telefoneNormalizado, Long jobId) {
        EmpresaRegistro e = new EmpresaRegistro(columns);
        e.cnpjDigitos = cnpjDigitos;
        e.operadora = operadora.name();
        e.uf = uf;
        e.telefoneNormalizado = telefoneNormalizado;
        e.jobId = jobId;
        return e;
    }

    public String cnpj() {
        return columns[0].trim();
    }

    public String razaoSocial() {
        return columns[1];
    }

    public String enderecoCompleto() {
        return columns[2];
    }

    public String email() {
        return columns[3];
    }

    public String anoAbertura() {
        return columns[4];
    }

    public String telefonesRaw() {
        return columns[5];
    }

    public String[] asColumns() {
        return columns.clone();
    }

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getCnpjDigitos() { return cnpjDigitos; }
    public void setCnpjDigitos(String cnpjDigitos) { this.cnpjDigitos = cnpjDigitos; }

    public String getOperadora() { return operadora; }
    public void setOperadora(String operadora) { this.operadora = operadora; }

    public String getUf() { return uf; }
    public void setUf(String uf) { this.uf = uf; }

    public String getTelefoneNormalizado() { return telefoneNormalizado; }
    public void setTelefoneNormalizado(String telefoneNormalizado) { this.telefoneNormalizado = telefoneNormalizado; }

    public Long getJobId() { return jobId; }
    public void setJobId(Long jobId) { this.jobId = jobId; }

    public String[] getColumns() { return columns; }
    public void setColumns(String[] columns) { this.columns = columns; }
}
