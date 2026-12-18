export interface TokenResponse {
  accessToken: string;
  refreshToken: string;
  tokenType: string;
  expiresIn: number;
  username: string;
  nome: string;
  roles: string[];
}

export interface Usuario {
  username: string;
  nome: string;
  roles: string[];
}

export interface JobResponse {
  id: number;
  arquivo: string;
  uf: string | null;
  status: 'EM_EXECUCAO' | 'CONCLUIDO' | 'FALHA' | string;
  linhasLidas: number;
  registrosInseridos: number;
  duplicadosDescartados: number;
  cnpjInvalidosDescartados: number;
  porOperadora: string | null;
  iniciadoEm: string | null;
  finalizadoEm: string | null;
  duracaoMs: number | null;
  mensagemErro: string | null;
}

export interface RegistroResponse {
  id: number;
  cnpj: string;
  razaoSocial: string;
  endereco: string;
  email: string;
  anoAbertura: string;
  telefones: string;
  telefoneNormalizado: string;
  operadora: string;
  uf: string;
}

export interface PaginaRegistros {
  conteudo: RegistroResponse[];
  pagina: number;
  tamanhoPagina: number;
  totalElementos: number;
  totalPaginas: number;
}

export interface OperadoraUfItem {
  operadora: string;
  uf: string;
  quantidade: number;
}

export interface DashboardResumo {
  totalRegistros: number;
  totalJobs: number;
  itens: OperadoraUfItem[];
}

export interface FiltroRegistros {
  uf?: string;
  operadora?: string;
}

export const UFS_NORDESTE = ['AL', 'BA', 'CE', 'MA', 'PB', 'PE', 'PI', 'RN', 'SE'] as const;

export const OPERADORAS = ['CLARO', 'VIVO', 'TIM', 'OI', 'FIXO', 'SEM_OPERADORA'] as const;
