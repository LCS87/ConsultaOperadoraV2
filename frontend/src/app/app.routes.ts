import { Routes } from '@angular/router';
import { authGuard, papelGuard } from './core/auth.guard';

export const routes: Routes = [
  {
    path: 'login',
    title: 'Login | ConsultaOperadora',
    loadComponent: () => import('./features/login/login').then((m) => m.Login),
  },
  {
    path: 'dashboard',
    title: 'Dashboard | ConsultaOperadora',
    canActivate: [authGuard],
    loadComponent: () => import('./features/dashboard/dashboard').then((m) => m.Dashboard),
  },
  {
    path: 'upload',
    title: 'Upload CSV | ConsultaOperadora',
    canActivate: [papelGuard('ROLE_ADMIN')],
    loadComponent: () => import('./features/upload/upload').then((m) => m.Upload),
  },
  {
    path: 'processamentos',
    title: 'Processamentos | ConsultaOperadora',
    canActivate: [authGuard],
    loadComponent: () =>
      import('./features/processamentos/processamentos').then((m) => m.Processamentos),
  },
  {
    path: 'registros',
    title: 'Registros | ConsultaOperadora',
    canActivate: [authGuard],
    loadComponent: () => import('./features/registros/registros').then((m) => m.Registros),
  },
  { path: '', pathMatch: 'full', redirectTo: 'dashboard' },
  { path: '**', redirectTo: 'dashboard' },
];
