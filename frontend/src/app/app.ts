import { Component, DestroyRef, effect, inject, signal } from '@angular/core';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';
import { NavigationEnd, Router, RouterLink, RouterLinkActive, RouterOutlet } from '@angular/router';
import { filter } from 'rxjs';
import { AuthService } from './core/auth.service';
import { Toasts } from './shared/toasts';

type Tema = 'light' | 'dark';
const TEMA_KEY = 'consultaoperadora.tema';

@Component({
  selector: 'app-root',
  imports: [RouterOutlet, RouterLink, RouterLinkActive, Toasts],
  templateUrl: './app.html',
  styleUrl: './app.css',
})
export class App {
  protected readonly auth = inject(AuthService);
  private readonly router = inject(Router);
  private readonly destroyRef = inject(DestroyRef);

  protected readonly menuAberto = signal(false);
  protected readonly titulo = signal('Dashboard');
  protected readonly tema = signal<Tema>(this.temaInicial());

  constructor() {
    effect(() => {
      const tema = this.tema();
      document.documentElement.setAttribute('data-theme', tema);
      try {
        localStorage.setItem(TEMA_KEY, tema);
      } catch {
        // storage indisponível: o tema segue apenas em memória.
      }
    });

    this.router.events
      .pipe(
        filter((evento): evento is NavigationEnd => evento instanceof NavigationEnd),
        takeUntilDestroyed(this.destroyRef),
      )
      .subscribe((evento) => {
        this.titulo.set(this.tituloDaRota(evento.urlAfterRedirects));
        this.menuAberto.set(false);
      });
  }

  protected alternarTema(): void {
    this.tema.update((t) => (t === 'dark' ? 'light' : 'dark'));
  }

  protected iniciais(nome: string): string {
    const partes = nome.trim().split(/\s+/).filter(Boolean);
    if (partes.length === 0) {
      return '?';
    }
    const primeira = partes[0]?.charAt(0) ?? '';
    const ultima = partes.length > 1 ? (partes[partes.length - 1]?.charAt(0) ?? '') : '';
    return (primeira + ultima).toUpperCase();
  }

  private temaInicial(): Tema {
    try {
      const salvo = localStorage.getItem(TEMA_KEY);
      if (salvo === 'light' || salvo === 'dark') {
        return salvo;
      }
    } catch {
      // storage indisponível
    }
    return 'light';
  }

  private tituloDaRota(url: string): string {
    if (url.startsWith('/upload')) return 'Upload de CSV';
    if (url.startsWith('/processamentos')) return 'Processamentos';
    if (url.startsWith('/registros')) return 'Registros';
    if (url.startsWith('/login')) return 'Login';
    return 'Dashboard';
  }
}
