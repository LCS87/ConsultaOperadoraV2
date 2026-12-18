import { Component, computed, inject, signal } from '@angular/core';
import { RouterLink } from '@angular/router';
import { AuthService } from '../../core/auth.service';
import { mensagemErroHttp } from '../../core/format';
import { DashboardResumo } from '../../core/models';
import { PipelineService } from '../../core/pipeline.service';

interface Contagem {
  rotulo: string;
  quantidade: number;
}

@Component({
  selector: 'app-dashboard',
  imports: [RouterLink],
  templateUrl: './dashboard.html',
  styleUrl: './dashboard.css',
})
export class Dashboard {
  private readonly pipeline = inject(PipelineService);
  protected readonly auth = inject(AuthService);

  protected readonly resumo = signal<DashboardResumo | null>(null);
  protected readonly carregando = signal(true);
  protected readonly erro = signal<string | null>(null);

  protected readonly porOperadora = computed<Contagem[]>(() => {
    const mapa = new Map<string, number>();
    for (const item of this.resumo()?.itens ?? []) {
      mapa.set(item.operadora, (mapa.get(item.operadora) ?? 0) + item.quantidade);
    }
    return [...mapa.entries()]
      .map(([rotulo, quantidade]) => ({ rotulo, quantidade }))
      .sort((a, b) => b.quantidade - a.quantidade);
  });

  protected readonly porUf = computed<Contagem[]>(() => {
    const mapa = new Map<string, number>();
    for (const item of this.resumo()?.itens ?? []) {
      mapa.set(item.uf, (mapa.get(item.uf) ?? 0) + item.quantidade);
    }
    return [...mapa.entries()]
      .map(([rotulo, quantidade]) => ({ rotulo, quantidade }))
      .sort((a, b) => b.quantidade - a.quantidade);
  });

  protected readonly maxOperadora = computed(() =>
    Math.max(1, ...this.porOperadora().map((i) => i.quantidade)),
  );
  protected readonly maxUf = computed(() =>
    Math.max(1, ...this.porUf().map((i) => i.quantidade)),
  );
  protected readonly totalOperadoras = computed(() => this.porOperadora().length);
  protected readonly totalUfs = computed(() => this.porUf().length);

  constructor() {
    this.carregar();
  }

  protected carregar(): void {
    this.carregando.set(true);
    this.erro.set(null);
    this.pipeline.dashboard().subscribe({
      next: (resumo) => {
        this.resumo.set(resumo);
        this.carregando.set(false);
      },
      error: (err: unknown) => {
        this.erro.set(mensagemErroHttp(err));
        this.carregando.set(false);
      },
    });
  }

  protected percentual(quantidade: number, maximo: number): number {
    return Math.max(3, Math.round((quantidade / maximo) * 100));
  }

  protected classeOperadora(operadora: string): string {
    return `badge op-${operadora.toLowerCase()}`;
  }
}
