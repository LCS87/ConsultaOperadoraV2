import { Component, inject } from '@angular/core';
import { NotificationService } from '../core/notification.service';

@Component({
  selector: 'app-toasts',
  template: `
    <div class="toasts" aria-live="polite">
      @for (n of notificacoes.notificacoes(); track n.id) {
        <div class="toast toast-{{ n.tipo }}" role="status">
          <span>{{ n.texto }}</span>
          <button type="button" class="toast-close" (click)="notificacoes.remover(n.id)" aria-label="Fechar">x</button>
        </div>
      }
    </div>
  `,
  styles: `
    .toasts {
      position: fixed;
      right: 1rem;
      bottom: 1rem;
      z-index: 1000;
      display: flex;
      flex-direction: column;
      gap: 0.5rem;
      max-width: min(420px, calc(100vw - 2rem));
    }
    .toast {
      display: flex;
      align-items: flex-start;
      gap: 0.75rem;
      padding: 0.7rem 0.9rem;
      border-radius: var(--radius-sm);
      background: var(--surface-strong);
      color: var(--text);
      border-left: 4px solid var(--primary);
      box-shadow: var(--shadow-lg);
      font-size: 0.9rem;
    }
    .toast-sucesso { border-left-color: var(--success); }
    .toast-erro { border-left-color: var(--danger); }
    .toast-info { border-left-color: var(--info); }
    .toast span { flex: 1; }
    .toast-close {
      border: none;
      background: transparent;
      color: var(--text-muted);
      cursor: pointer;
      font-size: 1rem;
      line-height: 1;
      padding: 0 0.15rem;
    }
    .toast-close:hover { color: var(--text); }
  `,
})
export class Toasts {
  protected readonly notificacoes = inject(NotificationService);
}
