import { HttpErrorResponse } from '@angular/common/http';

/** Extrai a mensagem amigavel dos erros JSON padronizados do backend. */
export function mensagemErroHttp(erro: unknown): string {
  if (erro instanceof HttpErrorResponse) {
    if (erro.status === 0) {
      return 'Nao foi possivel conectar ao servidor. Verifique se o backend esta rodando em http://localhost:8080.';
    }
    const corpo = erro.error;
    if (corpo && typeof corpo === 'object' && !(corpo instanceof Blob)) {
      const obj = corpo as Record<string, unknown>;
      const mensagem = obj['mensagem'] ?? obj['erro'] ?? obj['message'];
      if (typeof mensagem === 'string' && mensagem.trim()) {
        return mensagem;
      }
    }
    if (erro.status === 401) {
      return 'Sessao expirada ou credenciais invalidas.';
    }
    if (erro.status === 403) {
      return 'Seu perfil nao tem permissao para esta operacao.';
    }
    if (erro.status === 429) {
      return 'Limite de uploads por minuto excedido. Aguarde um instante e tente novamente.';
    }
    if (erro.status === 413) {
      return 'Arquivo maior que o limite permitido (50 MB).';
    }
    return `Erro ${erro.status}: ${erro.statusText || 'falha na requisicao'}`;
  }
  if (erro instanceof Error) {
    return erro.message;
  }
  return 'Erro inesperado.';
}

export function formatCnpj(cnpj: string): string {
  const digitos = (cnpj ?? '').replace(/\D/g, '');
  if (digitos.length !== 14) {
    return cnpj;
  }
  return digitos.replace(/^(\d{2})(\d{3})(\d{3})(\d{4})(\d{2})$/, '$1.$2.$3/$4-$5');
}

export function formatDuracao(ms: number | null): string {
  if (ms == null) {
    return '-';
  }
  if (ms < 1000) {
    return `${ms} ms`;
  }
  return `${(ms / 1000).toFixed(2).replace('.', ',')} s`;
}

export function formatDataHora(iso: string | null): string {
  if (!iso) {
    return '-';
  }
  const data = new Date(iso);
  if (Number.isNaN(data.getTime())) {
    return iso;
  }
  return data.toLocaleString('pt-BR');
}
