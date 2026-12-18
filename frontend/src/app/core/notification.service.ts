import { Injectable, signal } from '@angular/core';

export type TipoNotificacao = 'sucesso' | 'erro' | 'info';

export interface Notificacao {
  id: number;
  tipo: TipoNotificacao;
  texto: string;
}

@Injectable({ providedIn: 'root' })
export class NotificationService {
  private sequencia = 0;
  readonly notificacoes = signal<Notificacao[]>([]);

  sucesso(texto: string): void {
    this.adicionar('sucesso', texto);
  }

  erro(texto: string): void {
    this.adicionar('erro', texto);
  }

  info(texto: string): void {
    this.adicionar('info', texto);
  }

  remover(id: number): void {
    this.notificacoes.update((lista) => lista.filter((n) => n.id !== id));
  }

  private adicionar(tipo: TipoNotificacao, texto: string): void {
    const id = ++this.sequencia;
    this.notificacoes.update((lista) => [...lista, { id, tipo, texto }]);
    setTimeout(() => this.remover(id), 5000);
  }
}
