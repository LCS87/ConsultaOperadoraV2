import { HttpEventType, HttpResponse } from '@angular/common/http';
import { Component, computed, inject, signal } from '@angular/core';
import { RouterLink } from '@angular/router';
import { firstValueFrom, filter, map, tap } from 'rxjs';
import { mensagemErroHttp } from '../../core/format';
import { JobResponse } from '../../core/models';
import { NotificationService } from '../../core/notification.service';
import { PipelineService } from '../../core/pipeline.service';

type StatusArquivo = 'pendente' | 'enviando' | 'concluido' | 'erro';

interface ArquivoFila {
  id: number;
  file: File;
  status: StatusArquivo;
  progresso: number;
  job?: JobResponse;
  erro?: string;
}

const LIMITE_BYTES = 50 * 1024 * 1024;

@Component({
  selector: 'app-upload',
  imports: [RouterLink],
  templateUrl: './upload.html',
  styleUrl: './upload.css',
})
export class Upload {
  private readonly pipeline = inject(PipelineService);
  private readonly notificacoes = inject(NotificationService);

  private sequencia = 0;
  protected readonly fila = signal<ArquivoFila[]>([]);
  protected readonly enviando = signal(false);
  protected readonly arrastando = signal(false);
  protected readonly ultimoJob = signal<JobResponse | null>(null);

  protected readonly aEnviar = computed(
    () => this.fila().filter((item) => item.status === 'pendente' || item.status === 'erro').length,
  );

  protected abrirSeletor(input: HTMLInputElement): void {
    if (!this.enviando()) {
      input.click();
    }
  }

  protected aoTeclar(evento: KeyboardEvent, input: HTMLInputElement): void {
    if (evento.key === 'Enter' || evento.key === ' ') {
      evento.preventDefault();
      this.abrirSeletor(input);
    }
  }

  protected aoSelecionar(evento: Event, input: HTMLInputElement): void {
    evento.stopPropagation();
    this.adicionar(input.files);
    input.value = '';
  }

  protected aoArrastar(evento: DragEvent): void {
    evento.preventDefault();
    evento.stopPropagation();
    if (!this.enviando()) {
      this.arrastando.set(true);
    }
  }

  protected aoSair(evento: DragEvent): void {
    evento.preventDefault();
    evento.stopPropagation();
    this.arrastando.set(false);
  }

  protected aoSoltar(evento: DragEvent): void {
    evento.preventDefault();
    evento.stopPropagation();
    this.arrastando.set(false);
    if (!this.enviando()) {
      this.adicionar(evento.dataTransfer?.files ?? null);
    }
  }

  protected remover(id: number): void {
    if (this.enviando()) {
      return;
    }
    this.fila.update((lista) => lista.filter((item) => item.id !== id));
  }

  protected limpar(): void {
    if (this.enviando()) {
      return;
    }
    this.fila.set([]);
  }

  protected async enviar(): Promise<void> {
    if (this.enviando()) {
      return;
    }
    const paraEnviar = this.fila().filter((item) => item.status !== 'concluido');
    if (paraEnviar.length === 0) {
      return;
    }
    this.enviando.set(true);
    let sucessos = 0;

    for (const item of this.fila()) {
      if (item.status === 'concluido') {
        continue;
      }
      this.atualizar(item.id, { status: 'enviando', progresso: 0, erro: undefined });
      try {
        const job = await firstValueFrom(
          this.pipeline.uploadComProgresso(item.file).pipe(
            tap((evento) => {
              if (evento.type === HttpEventType.UploadProgress) {
                const total = evento.total ?? 0;
                const progresso = total > 0 ? Math.round((100 * evento.loaded) / total) : 0;
                this.atualizar(item.id, { progresso });
              }
            }),
            filter((evento): evento is HttpResponse<JobResponse> =>
              evento.type === HttpEventType.Response,
            ),
            map((resposta) => resposta.body as JobResponse),
          ),
        );
        this.atualizar(item.id, { status: 'concluido', progresso: 100, job });
        this.ultimoJob.set(job);
        sucessos++;
        this.notificacoes.sucesso(
          `"${item.file.name}" processado: ${job.registrosInseridos} inserido(s), ` +
            `${job.duplicadosDescartados} duplicado(s), ${job.cnpjInvalidosDescartados} invalido(s).`,
        );
      } catch (erro: unknown) {
        this.atualizar(item.id, {
          status: 'erro',
          erro: mensagemErroHttp(erro),
        });
      }
    }

    this.enviando.set(false);
    if (sucessos > 0) {
      this.notificacoes.info('Consulte o dashboard e os registros para ver os dados importados.');
    }
  }

  protected tamanhoLegivel(bytes: number): string {
    if (bytes < 1024) {
      return `${bytes} B`;
    }
    if (bytes < 1024 * 1024) {
      return `${(bytes / 1024).toFixed(1).replace('.', ',')} KB`;
    }
    return `${(bytes / (1024 * 1024)).toFixed(2).replace('.', ',')} MB`;
  }

  protected rotuloStatus(status: StatusArquivo): string {
    switch (status) {
      case 'pendente':
        return 'Aguardando';
      case 'enviando':
        return 'Enviando';
      case 'concluido':
        return 'Concluido';
      case 'erro':
        return 'Erro';
    }
  }

  private adicionar(files: FileList | null): void {
    if (!files || files.length === 0) {
      return;
    }
    const novos: ArquivoFila[] = [];
    for (const file of Array.from(files)) {
      if (!file.name.toLowerCase().endsWith('.csv')) {
        this.notificacoes.erro(`"${file.name}" ignorado: envie apenas arquivos .csv.`);
        continue;
      }
      if (file.size > LIMITE_BYTES) {
        this.notificacoes.erro(`"${file.name}" ignorado: excede o limite de 50 MB.`);
        continue;
      }
      if (file.size === 0) {
        this.notificacoes.erro(`"${file.name}" ignorado: arquivo vazio.`);
        continue;
      }
      novos.push({
        id: ++this.sequencia,
        file,
        status: 'pendente',
        progresso: 0,
      });
    }
    if (novos.length > 0) {
      this.fila.update((lista) => [...lista, ...novos]);
    }
  }

  private atualizar(id: number, alteracao: Partial<ArquivoFila>): void {
    this.fila.update((lista) =>
      lista.map((item) => (item.id === id ? { ...item, ...alteracao } : item)),
    );
  }
}
