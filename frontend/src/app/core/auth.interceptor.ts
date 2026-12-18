import { HttpErrorResponse, HttpInterceptorFn } from '@angular/common/http';
import { inject } from '@angular/core';
import { catchError, switchMap, throwError } from 'rxjs';
import { AuthService } from './auth.service';

const ROTAS_AUTH = ['/api/v1/auth/login', '/api/v1/auth/refresh', '/api/v1/auth/logout'];

/**
 * Anexa o access token JWT nas chamadas /api e, em caso de 401, tenta renovar
 * uma unica vez via refresh token (com rotacao) e repete a requisicao original.
 */
export const authInterceptor: HttpInterceptorFn = (req, next) => {
  const auth = inject(AuthService);
  const ehApi = req.url.startsWith('/api/');
  const ehRotaAuth = ROTAS_AUTH.some((rota) => req.url.startsWith(rota));
  const token = auth.accessToken;

  const requisicao =
    ehApi && token && !ehRotaAuth
      ? req.clone({ setHeaders: { Authorization: `Bearer ${token}` } })
      : req;

  return next(requisicao).pipe(
    catchError((erro: unknown) => {
      if (
        !(erro instanceof HttpErrorResponse) ||
        erro.status !== 401 ||
        !ehApi ||
        ehRotaAuth
      ) {
        return throwError(() => erro);
      }
      if (!auth.refreshToken) {
        auth.sessaoExpirada();
        return throwError(() => erro);
      }
      return auth.refresh().pipe(
        switchMap(() => {
          const novoToken = auth.accessToken;
          return next(
            req.clone({
              setHeaders: novoToken ? { Authorization: `Bearer ${novoToken}` } : {},
            }),
          );
        }),
        catchError((erroRefresh: unknown) => {
          auth.sessaoExpirada();
          return throwError(() => erroRefresh);
        }),
      );
    }),
  );
};
