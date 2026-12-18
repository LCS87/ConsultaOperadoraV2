# ConsultaOperadoraV2 — Frontend

Painel web em **Angular 22** (standalone components, signals, sem zone.js) que consome a API `/api/v1` do backend Spring Boot.

## Como rodar (desenvolvimento)

1. Suba o backend na porta `8080` (na raiz do repositório):

   ```bash
   mvn -B package
   java -jar backend/target/consulta-operadora-backend.jar
   ```

2. Suba o frontend na porta `4200`:

   ```bash
   cd frontend
   npm install
   npm start
   ```

3. Acesse `http://localhost:4200` e entre com um usuário seed de desenvolvimento:

   | Usuário | Senha | Papel |
   |---|---|---|
   | `admin` | `admin123` | `ROLE_ADMIN` + `ROLE_USER` (vê e usa Upload) |
   | `user` | `user123` | `ROLE_USER` (dashboard, processamentos e registros) |

O `ng serve` usa `proxy.conf.json` para encaminhar `/api` a `http://localhost:8080`, evitando CORS em desenvolvimento. Se mudar a porta do backend, ajuste o `target` em `proxy.conf.json`.

## Scripts

```bash
npm start                     # dev server em http://localhost:4200 com proxy
npm test -- --watch=false     # testes unitários (Vitest + HttpTestingController)
npm run build                 # build de produção em dist/frontend/browser
npm run watch                 # build em modo desenvolvimento com watch
```

## Estrutura

```
src/app/
├── core/
│   ├── models.ts               # DTOs e constantes (UFs, operadoras)
│   ├── auth.service.ts         # login, refresh (compartilhado), logout, sessão em localStorage
│   ├── auth.interceptor.ts     # Bearer token + renovação automática em 401
│   ├── error.interceptor.ts    # toasts com mensagens padronizadas do backend
│   ├── auth.guard.ts           # authGuard e papelGuard('ROLE_ADMIN')
│   ├── pipeline.service.ts     # /api/v1 (dashboard, upload, jobs, registros, export)
│   ├── notification.service.ts # toasts
│   └── format.ts               # mensagens de erro, CNPJ, datas, duração
├── shared/
│   ├── cnpj.pipe.ts            # formatação de CNPJ
│   └── toasts.ts               # container de notificações
├── features/
│   ├── login/                  # formulário reativo de login
│   ├── dashboard/              # cards + barras por operadora/UF + detalhamento
│   ├── upload/                 # drag-and-drop, fila, progresso e resultado do job (ADMIN)
│   ├── processamentos/         # jobs com métricas e detalhes expansíveis
│   └── registros/              # filtros, paginação e export CSV
├── app.ts / app.html / app.css # shell autenticado, tema claro/escuro e rotas
├── app.routes.ts               # rotas lazy com guardas
└── app.config.ts               # providers (router, HttpClient + interceptors)
```

## Produção

`npm run build` gera arquivos estáticos em `dist/frontend/browser`. Publique-os atrás de um servidor web (ex.: nginx) que sirva o `index.html` para rotas do Angular (fallback SPA) e encaminhe `/api` ao backend. O CORS do backend é configurável por `CORS_ALLOWED_ORIGINS` caso o frontend chame a API diretamente.
