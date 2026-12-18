import { Component, computed, inject, signal } from '@angular/core';
import { mensagemErroHttp } from '../../core/format';
import {
  FiltroRegistros,
  OPERADORAS,
  PaginaRegistros,
  RegistroResponse,
  UFS_NORDESTE,
} from '../../core/models';
import { NotificationService } from '../../core/notification.service';
import { PipelineService } from '../../core/pipeline.service';
import { CnpjPipe } from '../../shared/cnpj.pipe';

@Component({
  selector: 'app-registros',
  imports: [CnpjPipe],
  templateUrl: './registros.html',
  styleUrl: './registros.css',
})
export class Registros {
  private readonly pipeline = inject(PipelineService);
  private readonly notificacoes = inject(NotificationService);

  protected readonly ufs = UFS_NORDESTE;
  protected readonly operadoras = OPERADORAS;
  protected readonly tamanhos = [10, 20, 50, 100];

  protected readonly uf = signal('');
  protected readonly operadora = signal('');
  protected readonly tamanho = signal(20);
  protected readonly pagina = signal(0);
  protected readonly totalPaginas = signal(0);
  protected readonly totalElementos = signal(0);
  protected readonly registros = signal<RegistroResponse[]>([]);
  protected readonly carregando = signal(true);
  protected readonly exportando = signal(false);
  protected readonly erro = signal<string | null>(null);

  protected readonly temFiltro = computed(() => this.uf() !== '' || this.operadora() !== '');
  protected readonly intervalo = computed(() => {
    if (this.totalElementos() === 0) {
      return '0';
    }
    const inicio = this.pagina() * this.tamanho() + 1;
    const fim = Math.min((this.pagina() + 1) * this.tamanho(), this.totalElementos());
    return `${inicio}-${fim}`;
  });

  constructor() {
    this.carregar();
  }

  protected aoMudarFiltro(campo: 'uf' | 'operadora' | 'tamanho', valor: string): void {
    if (campo === 'uf') {
      this.uf.set(valor);
    } else if (campo === 'operadora') {
      this.operadora.set(valor);
    } else {
      this.tamanho.set(Number(valor) || 20);
    }
    this.pagina.set(0);
    this.carregar();
  }

  protected limparFiltros(): void {
    this.uf.set('');
    this.operadora.set('');
    this.pagina.set(0);
    this.carregar();
  }

  protected carregar(): void {
    this.carregando.set(true);
    this.erro.set(null);
    this.pipeline.buscarRegistros(this.filtros(), this.pagina(), this.tamanho()).subscribe({
      next: (resposta: PaginaRegistros) => {
        this.registros.set(resposta.conteudo);
        this.pagina.set(resposta.pagina);
        this.totalPaginas.set(resposta.totalPaginas);
        this.totalElementos.set(resposta.totalElementos);
        this.carregando.set(false);
      },
      error: (err: unknown) => {
        this.erro.set(mensagemErroHttp(err));
        this.registros.set([]);
        this.totalElementos.set(0);
        this.totalPaginas.set(0);
        this.carregando.set(false);
      },
    });
  }

  protected irParaPagina(pagina: number): void {
    if (pagina < 0 || pagina >= this.totalPaginas() || pagina === this.pagina()) {
      return;
    }
    this.pagina.set(pagina);
    this.carregar();
  }

  protected exportar(): void {
    if (this.exportando()) {
      return;
    }
    this.exportando.set(true);
    const filtro = this.filtros();
    this.pipeline.exportarCsv(filtro).subscribe({
      next: (blob) => {
        const partes = ['registros'];
        if (filtro.uf) partes.push(filtro.uf);
        if (filtro.operadora) partes.push(filtro.operadora);
        this.baixarBlob(blob, `${partes.join('_')}.csv`);
        this.notificacoes.sucesso('Exportacao CSV iniciada.');
        this.exportando.set(false);
      },
      error: () => {
        this.exportando.set(false);
      },
    });
  }

  protected classeOperadora(operadora: string): string {
    return `badge op-${operadora.toLowerCase()}`;
  }

  private filtros(): FiltroRegistros {
    const filtro: FiltroRegistros = {};
    if (this.uf()) {
      filtro.uf = this.uf();
    }
    if (this.operadora()) {
      filtro.operadora = this.operadora();
    }
    return filtro;
  }

  private baixarBlob(blob: Blob, nomeArquivo: string): void {
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = nomeArquivo;
    document.body.appendChild(link);
    link.click();
    link.remove();
    URL.revokeObjectURL(url);
  }
}
