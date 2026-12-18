import { HttpErrorResponse, HttpInterceptorFn } from '@angular/common/http';
import { inject } from '@angular/core';
import { catchError, throwError } from 'rxjs';
import { mensagemErroHttp } from './format';
import { NotificationService } from './notification.service';

export const errorInterceptor: HttpInterceptorFn = (req, next) => {
  const notificacoes = inject(NotificationService);
  return next(req).pipe(
    catchError((erro: unknown) => {
      if (erro instanceof HttpErrorResponse && erro.status !== 401) {
        notificacoes.erro(mensagemErroHttp(erro));
      }
      return throwError(() => erro);
    }),
  );
};
