import { HttpErrorResponse, HttpEventType, provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { formatCnpj, mensagemErroHttp } from './format';
import { PipelineService } from './pipeline.service';

describe('PipelineService', () => {
  let service: PipelineService;
  let http: HttpTestingController;

  beforeEach(() => {
    TestBed.configureTestingModule({
      providers: [provideHttpClient(), provideHttpClientTesting()],
    });
    service = TestBed.inject(PipelineService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    http.verify();
  });

  it('requests the dashboard summary', () => {
    service.dashboard().subscribe();
    const req = http.expectOne('/api/v1/dashboard/resumo');
    expect(req.request.method).toBe('GET');
    req.flush({ totalRegistros: 3, totalJobs: 1, itens: [] });
  });

  it('requests paginated registros with uf/operadora/page/size query params', () => {
    service.buscarRegistros({ uf: 'AL', operadora: 'FIXO' }, 2, 50).subscribe();
    const req = http.expectOne(
      (r) =>
        r.url === '/api/v1/registros' &&
        r.params.get('uf') === 'AL' &&
        r.params.get('operadora') === 'FIXO' &&
        r.params.get('page') === '2' &&
        r.params.get('size') === '50',
    );
    expect(req.request.method).toBe('GET');
    req.flush({ conteudo: [], pagina: 2, tamanhoPagina: 50, totalElementos: 0, totalPaginas: 0 });
  });

  it('omits empty filters when querying registros', () => {
    service.buscarRegistros({}, 0, 20).subscribe();
    const req = http.expectOne(
      (r) => r.url === '/api/v1/registros' && !r.params.has('uf') && !r.params.has('operadora'),
    );
    req.flush({ conteudo: [], pagina: 0, tamanhoPagina: 20, totalElementos: 0, totalPaginas: 0 });
  });

  it('exports csv as blob with the active filters', () => {
    service.exportarCsv({ uf: 'BA' }).subscribe();
    const req = http.expectOne(
      (r) => r.url === '/api/v1/registros/export' && r.params.get('uf') === 'BA',
    );
    expect(req.request.responseType).toBe('blob');
    req.flush(new Blob(['cnpj'], { type: 'text/csv' }));
  });

  it('uploads a csv as multipart with progress reporting', () => {
    const arquivo = new File(['cnpj_completo;razao_social'], 'al_ativos.csv', { type: 'text/csv' });
    let viuProgresso = false;
    service.uploadComProgresso(arquivo).subscribe((evento) => {
      if (evento.type === HttpEventType.UploadProgress) {
        viuProgresso = true;
      }
    });

    const req = http.expectOne('/api/v1/arquivos/upload');
    expect(req.request.method).toBe('POST');
    expect(req.request.body instanceof FormData).toBe(true);
    const enviado = req.request.body as FormData;
    expect(enviado.get('file')).toBeInstanceOf(File);
    expect((enviado.get('file') as File).name).toBe('al_ativos.csv');

    req.event({ type: HttpEventType.UploadProgress, loaded: 50, total: 100 });
    req.flush({
      id: 1,
      arquivo: 'al_ativos.csv',
      uf: 'AL',
      status: 'CONCLUIDO',
      linhasLidas: 1,
      registrosInseridos: 1,
      duplicadosDescartados: 0,
      cnpjInvalidosDescartados: 0,
      porOperadora: 'FIXO=1',
      iniciadoEm: null,
      finalizadoEm: null,
      duracaoMs: 10,
      mensagemErro: null,
    });
    expect(viuProgresso).toBe(true);
  });
});

describe('format helpers', () => {
  it('formats a 14-digit CNPJ', () => {
    expect(formatCnpj('12345678000195')).toBe('12.345.678/0001-95');
    expect(formatCnpj('invalido')).toBe('invalido');
  });

  it('extracts the backend error message', () => {
    const httpError = new HttpErrorResponse({
      status: 400,
      error: { mensagem: 'Operadora invalida' },
    });
    expect(mensagemErroHttp(httpError)).toBe('Operadora invalida');
  });

  it('maps common HTTP statuses to friendly messages', () => {
    expect(mensagemErroHttp(new HttpErrorResponse({ status: 0 }))).toContain('backend');
    expect(mensagemErroHttp(new HttpErrorResponse({ status: 403 }))).toContain('permissao');
    expect(mensagemErroHttp(new HttpErrorResponse({ status: 429 }))).toContain('Limite');
  });
});
