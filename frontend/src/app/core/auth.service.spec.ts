import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { Router, provideRouter } from '@angular/router';
import { AuthService } from './auth.service';
import { TokenResponse } from './models';

const TOKENS_ADMIN: TokenResponse = {
  accessToken: 'access-admin',
  refreshToken: 'refresh-admin',
  tokenType: 'Bearer',
  expiresIn: 900,
  username: 'admin',
  nome: 'Administrador',
  roles: ['ROLE_ADMIN', 'ROLE_USER'],
};

describe('AuthService', () => {
  let service: AuthService;
  let http: HttpTestingController;

  beforeEach(() => {
    localStorage.clear();
    TestBed.configureTestingModule({
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    });
    service = TestBed.inject(AuthService);
    http = TestBed.inject(HttpTestingController);
  });

  afterEach(() => {
    http.verify();
    localStorage.clear();
  });

  it('starts unauthenticated', () => {
    expect(service.autenticado()).toBe(false);
    expect(service.usuario()).toBeNull();
    expect(service.admin()).toBe(false);
  });

  it('logs in, persists tokens and exposes user/roles', () => {
    let resposta: TokenResponse | undefined;
    service.login('admin', 'admin123').subscribe((r) => (resposta = r));

    const req = http.expectOne('/api/v1/auth/login');
    expect(req.request.method).toBe('POST');
    expect(req.request.body).toEqual({ username: 'admin', password: 'admin123' });
    req.flush(TOKENS_ADMIN);

    expect(resposta?.accessToken).toBe('access-admin');
    expect(service.autenticado()).toBe(true);
    expect(service.admin()).toBe(true);
    expect(service.accessToken).toBe('access-admin');
    expect(service.usuario()).toEqual({
      username: 'admin',
      nome: 'Administrador',
      roles: ['ROLE_ADMIN', 'ROLE_USER'],
    });
    expect(localStorage.getItem('consultaoperadora.auth')).toContain('access-admin');
  });

  it('refreshes tokens using the stored refresh token', () => {
    service.login('admin', 'admin123').subscribe();
    http.expectOne('/api/v1/auth/login').flush(TOKENS_ADMIN);

    const renovado: TokenResponse = {
      ...TOKENS_ADMIN,
      accessToken: 'access-admin-2',
      refreshToken: 'refresh-admin-2',
    };
    service.refresh().subscribe();
    const req = http.expectOne('/api/v1/auth/refresh');
    expect(req.request.body).toEqual({ refreshToken: 'refresh-admin' });
    req.flush(renovado);

    expect(service.accessToken).toBe('access-admin-2');
    expect(service.refreshToken).toBe('refresh-admin-2');
  });

  it('revokes the refresh token on the server and clears the local session on logout', () => {
    const router = TestBed.inject(Router);
    const navigate = vi.spyOn(router, 'navigate').mockResolvedValue(true);

    service.login('admin', 'admin123').subscribe();
    http.expectOne('/api/v1/auth/login').flush(TOKENS_ADMIN);

    service.logout();
    const req = http.expectOne('/api/v1/auth/logout');
    expect(req.request.body).toEqual({ refreshToken: 'refresh-admin' });
    req.flush({});

    expect(service.autenticado()).toBe(false);
    expect(service.usuario()).toBeNull();
    expect(localStorage.getItem('consultaoperadora.auth')).toBeNull();
    expect(navigate).toHaveBeenCalledWith(['/login']);
  });

  it('restores a session saved in localStorage', () => {
    localStorage.setItem('consultaoperadora.auth', JSON.stringify(TOKENS_ADMIN));
    TestBed.resetTestingModule();
    TestBed.configureTestingModule({
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    });
    const restaurado = TestBed.inject(AuthService);
    expect(restaurado.autenticado()).toBe(true);
    expect(restaurado.accessToken).toBe('access-admin');
    http = TestBed.inject(HttpTestingController);
  });

  it('clears the session on sessaoExpirada', () => {
    const router = TestBed.inject(Router);
    const navigate = vi.spyOn(router, 'navigate').mockResolvedValue(true);
    service.login('admin', 'admin123').subscribe();
    http.expectOne('/api/v1/auth/login').flush(TOKENS_ADMIN);

    service.sessaoExpirada();

    expect(service.autenticado()).toBe(false);
    expect(localStorage.getItem('consultaoperadora.auth')).toBeNull();
    expect(navigate).toHaveBeenCalledWith(['/login'], { queryParams: { expirado: 1 } });
  });
});
