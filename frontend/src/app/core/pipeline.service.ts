import { HttpClient, HttpEvent, HttpParams } from '@angular/common/http';
import { Injectable, inject } from '@angular/core';
import { Observable } from 'rxjs';
import {
  DashboardResumo,
  FiltroRegistros,
  JobResponse,
  PaginaRegistros,
} from './models';

@Injectable({ providedIn: 'root' })
export class PipelineService {
  private readonly http = inject(HttpClient);

  /** Upload com eventos de progresso (HttpEventType.UploadProgress / Response). */
  uploadComProgresso(file: File): Observable<HttpEvent<JobResponse>> {
    const form = new FormData();
    form.append('file', file);
    return this.http.post<JobResponse>('/api/v1/arquivos/upload', form, {
      reportProgress: true,
      observe: 'events',
    });
  }

  listarJobs(): Observable<JobResponse[]> {
    return this.http.get<JobResponse[]>('/api/v1/processamentos');
  }

  obterJob(id: number): Observable<JobResponse> {
    return this.http.get<JobResponse>(`/api/v1/processamentos/${id}`);
  }

  buscarRegistros(filtro: FiltroRegistros, page: number, size: number): Observable<PaginaRegistros> {
    let params = new HttpParams().set('page', page).set('size', size);
    if (filtro.uf) {
      params = params.set('uf', filtro.uf);
    }
    if (filtro.operadora) {
      params = params.set('operadora', filtro.operadora);
    }
    return this.http.get<PaginaRegistros>('/api/v1/registros', { params });
  }

  exportarCsv(filtro: FiltroRegistros): Observable<Blob> {
    let params = new HttpParams();
    if (filtro.uf) {
      params = params.set('uf', filtro.uf);
    }
    if (filtro.operadora) {
      params = params.set('operadora', filtro.operadora);
    }
    return this.http.get('/api/v1/registros/export', { params, responseType: 'blob' });
  }

  dashboard(): Observable<DashboardResumo> {
    return this.http.get<DashboardResumo>('/api/v1/dashboard/resumo');
  }
}
