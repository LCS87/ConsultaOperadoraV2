import { Component, inject, signal } from '@angular/core';
import { formatDataHora, formatDuracao, mensagemErroHttp } from '../../core/format';
import { JobResponse } from '../../core/models';
import { PipelineService } from '../../core/pipeline.service';

@Component({
  selector: 'app-processamentos',
  templateUrl: './processamentos.html',
  styleUrl: './processamentos.css',
})
export class Processamentos {
  private readonly pipeline = inject(PipelineService);

  protected readonly jobs = signal<JobResponse[]>([]);
  protected readonly carregando = signal(true);
  protected readonly erro = signal<string | null>(null);
  protected readonly expandido = signal<number | null>(null);

  constructor() {
    this.carregar();
  }

  protected carregar(): void {
    this.carregando.set(true);
    this.erro.set(null);
    this.pipeline.listarJobs().subscribe({
      next: (jobs) => {
        this.jobs.set(jobs);
        this.carregando.set(false);
      },
      error: (err: unknown) => {
        this.erro.set(mensagemErroHttp(err));
        this.carregando.set(false);
      },
    });
  }

  protected alternarDetalhes(id: number): void {
    this.expandido.update((atual) => (atual === id ? null : id));
  }

  protected classeStatus(status: string): string {
    if (status === 'CONCLUIDO') return 'badge badge-sucesso';
    if (status === 'FALHA') return 'badge badge-erro';
    return 'badge badge-andamento';
  }

  protected dataHora = formatDataHora;
  protected duracao = formatDuracao;
}
