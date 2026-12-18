import { provideHttpClient } from '@angular/common/http';
import { provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { App } from './app';

describe('App', () => {
  beforeEach(async () => {
    localStorage.clear();
    await TestBed.configureTestingModule({
      imports: [App],
      providers: [provideRouter([]), provideHttpClient(), provideHttpClientTesting()],
    }).compileComponents();
  });

  afterEach(() => {
    localStorage.clear();
  });

  it('renders only the router outlet when not authenticated', async () => {
    const fixture = TestBed.createComponent(App);
    fixture.detectChanges();
    await fixture.whenStable();
    const el = fixture.nativeElement as HTMLElement;
    expect(el.querySelector('.sidebar')).toBeNull();
    expect(el.querySelector('router-outlet')).not.toBeNull();
  });

  it('renders the authenticated shell with navigation when a session exists', async () => {
    localStorage.setItem(
      'consultaoperadora.auth',
      JSON.stringify({
        accessToken: 'token-admin',
        refreshToken: 'refresh-admin',
        tokenType: 'Bearer',
        expiresIn: 900,
        username: 'admin',
        nome: 'Administrador',
        roles: ['ROLE_ADMIN', 'ROLE_USER'],
      }),
    );
    const fixture = TestBed.createComponent(App);
    fixture.detectChanges();
    await fixture.whenStable();
    const el = fixture.nativeElement as HTMLElement;
    expect(el.querySelector('.sidebar')).not.toBeNull();
    const links = Array.from(el.querySelectorAll('.nav a')).map((a) => a.textContent ?? '');
    expect(links.some((t) => t.includes('Dashboard'))).toBe(true);
    expect(links.some((t) => t.includes('Upload CSV'))).toBe(true);
    expect(links.some((t) => t.includes('Registros'))).toBe(true);
    expect(el.querySelector('.user-info')?.textContent).toContain('Administrador');
  });

  it('hides the Upload CSV link for non-admin users', async () => {
    localStorage.setItem(
      'consultaoperadora.auth',
      JSON.stringify({
        accessToken: 'token-user',
        refreshToken: 'refresh-user',
        tokenType: 'Bearer',
        expiresIn: 900,
        username: 'user',
        nome: 'Usuario Consulta',
        roles: ['ROLE_USER'],
      }),
    );
    const fixture = TestBed.createComponent(App);
    fixture.detectChanges();
    await fixture.whenStable();
    const el = fixture.nativeElement as HTMLElement;
    const links = Array.from(el.querySelectorAll('.nav a')).map((a) => a.textContent ?? '');
    expect(links.some((t) => t.includes('Upload CSV'))).toBe(false);
    expect(links.some((t) => t.includes('Registros'))).toBe(true);
  });
});
