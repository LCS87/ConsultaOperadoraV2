import { Injectable, computed, inject, signal } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Router } from '@angular/router';
import { Observable, catchError, finalize, of, shareReplay, tap, throwError } from 'rxjs';
import { TokenResponse, Usuario } from './models';

interface SessaoSalva extends TokenResponse {}

const STORAGE_KEY = 'consultaoperadora.auth';

@Injectable({ providedIn: 'root' })
export class AuthService {
  private readonly http = inject(HttpClient);
  private readonly router = inject(Router);

  private readonly sessao = signal<SessaoSalva | null>(this.restaurarSessao());
  private refreshEmAndamento$: Observable<TokenResponse> | null = null;

  readonly usuario = computed<Usuario | null>(() => {
    const s = this.sessao();
    return s ? { username: s.username, nome: s.nome, roles: s.roles } : null;
  });

  readonly autenticado = computed(() => this.sessao() !== null);

  readonly admin = computed(() => this.sessao()?.roles.includes('ROLE_ADMIN') ?? false);

  get accessToken(): string | null {
    return this.sessao()?.accessToken ?? null;
  }

  get refreshToken(): string | null {
    return this.sessao()?.refreshToken ?? null;
  }

  temPapel(papel: string): boolean {
    return this.sessao()?.roles.includes(papel) ?? false;
  }

  login(username: string, password: string): Observable<TokenResponse> {
    return this.http
      .post<TokenResponse>('/api/v1/auth/login', { username, password })
      .pipe(tap((resposta) => this.persistir(resposta)));
  }

  /** Renova os tokens; chamadas concorrentes compartilham a mesma requisicao. */
  refresh(): Observable<TokenResponse> {
    if (this.refreshEmAndamento$) {
      return this.refreshEmAndamento$;
    }
    const refreshToken = this.refreshToken;
    if (!refreshToken) {
      return throwError(() => new Error('Sessao sem refresh token.'));
    }
    this.refreshEmAndamento$ = this.http
      .post<TokenResponse>('/api/v1/auth/refresh', { refreshToken })
      .pipe(
        tap((resposta) => this.persistir(resposta)),
        shareReplay({ bufferSize: 1, refCount: true }),
        finalize(() => {
          this.refreshEmAndamento$ = null;
        }),
      );
    return this.refreshEmAndamento$;
  }

  logout(): void {
    const refreshToken = this.refreshToken;
    if (refreshToken) {
      this.http
        .post('/api/v1/auth/logout', { refreshToken })
        .pipe(catchError(() => of(null)))
        .subscribe();
    }
    this.limparSessao();
    void this.router.navigate(['/login']);
  }

  /** Chamado quando o refresh falha ou nao ha como renovar a sessao. */
  sessaoExpirada(): void {
    const estavaAutenticado = this.sessao() !== null;
    this.limparSessao();
    if (estavaAutenticado) {
      void this.router.navigate(['/login'], { queryParams: { expirado: 1 } });
    }
  }

  private persistir(resposta: TokenResponse): void {
    this.sessao.set(resposta);
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(resposta));
    } catch {
      // storage indisponivel (ex.: modo privado) - mantem apenas em memoria
    }
  }

  private limparSessao(): void {
    this.sessao.set(null);
    try {
      localStorage.removeItem(STORAGE_KEY);
    } catch {
      // ignora
    }
  }

  private restaurarSessao(): SessaoSalva | null {
    try {
      const bruto = localStorage.getItem(STORAGE_KEY);
      if (!bruto) {
        return null;
      }
      const dados = JSON.parse(bruto) as Partial<SessaoSalva>;
      if (
        typeof dados.accessToken === 'string' &&
        typeof dados.refreshToken === 'string' &&
        typeof dados.username === 'string' &&
        Array.isArray(dados.roles)
      ) {
        return {
          accessToken: dados.accessToken,
          refreshToken: dados.refreshToken,
          tokenType: dados.tokenType ?? 'Bearer',
          expiresIn: dados.expiresIn ?? 0,
          username: dados.username,
          nome: dados.nome ?? dados.username,
          roles: dados.roles,
        };
      }
    } catch {
      // storage corrompido - ignora
    }
    return null;
  }
}
