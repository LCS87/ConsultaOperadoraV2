import { HttpClient, provideHttpClient, withInterceptors } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { authInterceptor } from './auth.interceptor';
import { AuthService } from './auth.service';
import { TokenResponse } from './models';

const TOKENS: TokenResponse = {
  accessToken: 'token-1',
  refreshToken: 'refresh-1',
  tokenType: 'Bearer',
  expiresIn: 900,
  username: 'user',
  nome: 'Usuario Consulta',
  roles: ['ROLE_USER'],
};

describe('authInterceptor', () => {
  let http: HttpClient;
  let httpMock: HttpTestingController;
  let auth: AuthService;

  beforeEach(() => {
    localStorage.clear();
    TestBed.configureTestingModule({
      providers: [
        provideRouter([{ path: 'login', children: [] }]),
        provideHttpClient(withInterceptors([authInterceptor])),
        provideHttpClientTesting(),
      ],
    });
    http = TestBed.inject(HttpClient);
    httpMock = TestBed.inject(HttpTestingController);
    auth = TestBed.inject(AuthService);
  });

  afterEach(() => {
    httpMock.verify();
    localStorage.clear();
  });

  function autenticar(): void {
    auth.login('user', 'user123').subscribe();
    const req = httpMock.expectOne('/api/v1/auth/login');
    expect(req.request.headers.has('Authorization')).toBe(false);
    req.flush(TOKENS);
  }

  it('attaches the Bearer token to /api requests', () => {
    autenticar();
    http.get('/api/v1/dashboard/resumo').subscribe();
    const req = httpMock.expectOne('/api/v1/dashboard/resumo');
    expect(req.request.headers.get('Authorization')).toBe('Bearer token-1');
    req.flush({ totalRegistros: 0, totalJobs: 0, itens: [] });
  });

  it('does not attach the Authorization header to auth routes', () => {
    auth.login('user', 'user123').subscribe();
    const req = httpMock.expectOne('/api/v1/auth/login');
    expect(req.request.headers.has('Authorization')).toBe(false);
    req.flush(TOKENS);
  });

  it('refreshes once on 401 and retries the original request with the new token', () => {
    autenticar();

    let corpo: unknown;
    http.get('/api/v1/registros').subscribe((r) => (corpo = r));

    const primeira = httpMock.expectOne('/api/v1/registros');
    expect(primeira.request.headers.get('Authorization')).toBe('Bearer token-1');
    primeira.flush({ detalhe: 'expirado' }, { status: 401, statusText: 'Unauthorized' });

    const refreshReq = httpMock.expectOne('/api/v1/auth/refresh');
    expect(refreshReq.request.body).toEqual({ refreshToken: 'refresh-1' });
    refreshReq.flush({
      ...TOKENS,
      accessToken: 'token-2',
      refreshToken: 'refresh-2',
    });

    const retry = httpMock.expectOne('/api/v1/registros');
    expect(retry.request.headers.get('Authorization')).toBe('Bearer token-2');
    retry.flush({ conteudo: [], totalElementos: 0 });

    expect(corpo).toEqual({ conteudo: [], totalElementos: 0 });
    expect(auth.accessToken).toBe('token-2');
  });

  it('clears the session when the refresh fails', () => {
    autenticar();

    let falhou = false;
    http.get('/api/v1/registros').subscribe({ error: () => (falhou = true) });

    httpMock
      .expectOne('/api/v1/registros')
      .flush({}, { status: 401, statusText: 'Unauthorized' });
    httpMock
      .expectOne('/api/v1/auth/refresh')
      .flush({ mensagem: 'Refresh revogado' }, { status: 401, statusText: 'Unauthorized' });

    expect(falhou).toBe(true);
    expect(auth.autenticado()).toBe(false);
    expect(localStorage.getItem('consultaoperadora.auth')).toBeNull();
  });
});
