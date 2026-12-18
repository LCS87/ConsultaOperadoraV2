<p align="center">
  <video src="assets/demo.mp4" controls poster="assets/tela-inicial.png" width="100%" style="max-width: 980px; border-radius: 12px;"></video>
</p>

<p align="center">
  <a href="assets/demo.mp4"><strong>▶ Assistir à demonstração em vídeo (MP4)</strong></a>
</p>

<table align="center">
  <tr>
    <td align="center"><img src="assets/tela-login.png" alt="Tela de login" width="300"><br><sub>Login</sub></td>
    <td align="center"><img src="assets/tela-inicial.png" alt="Dashboard inicial" width="300"><br><sub>Dashboard inicial</sub></td>
    <td align="center"><img src="assets/tela-dashboard.png" alt="Dashboard com dados" width="300"><br><sub>Dashboard com dados</sub></td>
  </tr>
</table>

# ConsultaOperadoraV2

Sistema para processar arquivos CSV de CNPJs e classificar cada empresa por **operadora de telefonia** (CLARO, VIVO, TIM, OI, FIXO ou SEM_OPERADORA), com foco nas UFs do Nordeste (AL, BA, CE, MA, PB, PE, PI, RN, SE).

O projeto evoluiu de um CLI único para uma aplicação completa:

| Módulo | Descrição | Artefato |
|---|---|---|
| `core/` | Regras de negócio (CNPJ, telefone, operadora, CSV, deduplicação) + CLI de processamento em lote | `core/target/consulta-operadora.jar` |
| `backend/` | API REST Spring Boot 3.3 + JPA/Flyway + Spring Security JWT + OpenAPI/Swagger | `backend/target/consulta-operadora-backend.jar` |
| `frontend/` | Painel Angular 22 (standalone + signals + CSS próprio) | `frontend/dist/frontend/browser/` |

## Funcionalidades

- **CLI em lote**: processa CSVs por UF e gera `{UF} - {OPERADORA}.csv`, preservando a paridade com o legado.
- **API REST** (`/api/v1`): upload/ingestão de CSV, jobs de processamento, consulta paginada, exportação CSV e dashboard com contagens reais do banco.
- **Deduplicação persistente**: reprocessar o mesmo arquivo não duplica CNPJs; cada descarte é auditado em `duplicidade_log`.
- **Transações consistentes**: job criado como `EM_EXECUCAO`, registros e conclusão na mesma transação e falha marcada em `REQUIRES_NEW` (sobrevive ao rollback dos registros parciais).
- **Segurança**: JWT HS256 (access + refresh com rotação/revogação), BCrypt, papéis `ROLE_ADMIN`/`ROLE_USER`, `@PreAuthorize`, CORS configurável e rate limit de uploads.
- **Painel web**: login, tema claro/escuro, dashboard com gráficos por operadora/UF, upload com arrastar-e-soltar e progresso, processamentos com detalhes e registros paginados com filtros e export CSV.
- **Qualidade de dados**: detecção automática de delimitador (`,` `;` tab), validação de CNPJ (formato e dígitos verificadores na API) e normalização/classificação de telefones com libphonenumber + fallback por prefixo.

## Stack

| Camada | Tecnologia |
|---|---|
| Linguagem | Java 17+ (validado com Java 21) e TypeScript |
| Build | Maven 3.9+ e npm |
| Backend | Spring Boot 3.3, Spring Web, Spring Data JPA, Flyway, Spring Security (OAuth2 Resource Server/Jose), springdoc OpenAPI |
| Banco | H2 em arquivo (dev/teste) ou PostgreSQL 13+ (produção) |
| Frontend | Angular 22 standalone, signals, RxJS, Vitest |
| Testes | JUnit 5, MockMvc, AssertJ, JaCoCo e Vitest |

## Estrutura

```
ConsultaOperadoraV2/
├── assets/                         # vídeo e capturas de tela usados no README
├── core/                           # regras de negócio + CLI
│   └── src/main/java/br/com/consultaoperadora/
│       ├── Main.java               # bootstrap do CLI
│       ├── batch/                  # pipeline, motor sob demanda e métricas
│       ├── config/                 # AppConfig (env > -D > properties)
│       ├── model/                  # EmpresaRegistro, Operadora
│       └── service/                # CNPJ, telefone, operadora, CSV, deduplicação
├── backend/                        # API REST Spring Boot
│   └── src/main/
│       ├── java/br/com/consultaoperadora/backend/
│       │   ├── api/                # Auth, PipelineV1, Consulta, tratamento de erros
│       │   ├── config/             # motor do core + OpenAPI
│       │   ├── dto/                # contratos JSON
│       │   ├── entity/             # JPA (arquivo, job, registro, duplicidade, usuário, refresh)
│       │   ├── repository/         # Spring Data
│       │   ├── security/           # JWT, filtros, 401/403, rate limit
│       │   └── service/            # ingestão, upload, autenticação
│       └── resources/
│           ├── application.properties
│           └── db/migration/       # V1__init.sql, V2__security.sql
├── frontend/                       # painel Angular
│   ├── proxy.conf.json             # /api -> http://localhost:8080
│   └── src/app/
│       ├── core/                   # serviços, interceptors, guards, modelos
│       ├── shared/                 # toasts e pipe de CNPJ
│       └── features/               # login, dashboard, upload, processamentos, registros
├── pom.xml                         # parent Maven (core + backend)
└── README.md
```

## Como rodar

### Requisitos

- JDK 17+ (recomendado 21)
- Maven 3.9+
- Node.js 20+ e npm (para o frontend)
- PostgreSQL 13+ apenas para produção

### 1. Build e testes

```bash
# raiz do repositório
mvn -B clean verify      # compila core + backend e roda os testes
mvn -B package           # gera os JARs executáveis

# frontend
cd frontend
npm install
npm test -- --watch=false
npm run build
```

No PowerShell, propriedades `-D` devem ir entre aspas (ex.: `mvn -B test "-Dtest=ApiIntegracaoTest"`).

### 2. CLI

```bash
java -jar core/target/consulta-operadora.jar
java -jar core/target/consulta-operadora.jar --help
```

Configuração do CLI (precedência: `-Dpropriedade` > variável de ambiente > `consulta-operadora.properties` > default):

| Propriedade | Default | Descrição |
|---|---|---|
| `app.input-folder` | `./data/export` | Pasta com os CSVs de entrada |
| `app.output-folder` | `./data/arquivos_finalizados` | Pasta de saída dos CSVs e do log |
| `app.thread-pool-size` | `6` | Threads do processamento paralelo |
| `app.ufs-permitidas` | `AL,BA,CE,MA,PB,PE,PI,RN,SE` | UFs aceitas |

O CSV de entrada deve ter no mínimo 6 colunas com cabeçalho: `cnpj_completo`, `razao_social`, `endereco_completo`, `email`, `ano_abertura`, `telefones`. O encoding lido é ISO-8859-1 (BOM opcional) e o nome do arquivo deve conter a UF (`al_ativos.csv` ou `ativos_al.csv`).

### 3. Backend

```bash
java -jar backend/target/consulta-operadora-backend.jar
```

- API: `http://localhost:8080`
- Swagger UI: `http://localhost:8080/swagger-ui.html`
- OpenAPI: `http://localhost:8080/v3/api-docs` (público)

Perfis e configuração principal:

| Item | Default (dev/teste) | Produção |
|---|---|---|
| `spring.datasource.url` | `jdbc:h2:file:./data/banco/consultaoperadora;AUTO_SERVER=TRUE` | profile `postgres` ou env `DB_URL` |
| `spring.datasource.username` / `password` | `sa` / vazio | env `DB_USER` / `DB_PASSWORD` |
| `spring.datasource.driver-class-name` | `org.h2.Driver` | env `DB_DRIVER=org.postgresql.Driver` |
| `spring.jpa.hibernate.ddl-auto` | `validate` (schema via Flyway) | `validate` |
| `app.security.jwt.secret` | segredo de desenvolvimento | env `JWT_SECRET` (mín. 32 bytes) |
| `app.security.jwt.access-ttl` / `refresh-ttl` | `15m` / `7d` | idem |
| `app.cors.allowed-origins` | `http://localhost:4200` | env `CORS_ALLOWED_ORIGINS` |
| `app.security.upload-rate-limit-per-minute` | `10` | `0` desativa |

```bash
# PostgreSQL via profile
java -jar backend/target/consulta-operadora-backend.jar --spring.profiles.active=postgres

# ou apenas variáveis de ambiente
DB_URL=jdbc:postgresql://localhost:5432/consultaoperadora DB_USER=consulta DB_PASSWORD=consulta DB_DRIVER=org.postgresql.Driver java -jar backend/target/consulta-operadora-backend.jar
```

### 4. Frontend

```bash
cd frontend
npm install
npm start
```

Acesse `http://localhost:4200`. O `ng serve` usa `frontend/proxy.conf.json` para encaminhar `/api` ao backend em `http://localhost:8080`, sem CORS em desenvolvimento.

**Usuários seed de desenvolvimento** (Flyway `V2__security.sql`):

| Usuário | Senha | Papéis |
|---|---|---|
| `admin` | `admin123` | `ROLE_ADMIN`, `ROLE_USER` |
| `user` | `user123` | `ROLE_USER` |

> Em produção, altere/remova esses usuários, defina um `JWT_SECRET` forte e sirva o build do frontend atrás de um proxy reverso com HTTPS.

## Autenticação e API

Fluxo JWT stateless:

1. `POST /api/v1/auth/login` com `{"username":"...","password":"..."}` → `accessToken`, `refreshToken`, `tokenType`, `expiresIn`, `username`, `nome`, `roles`.
2. Envie `Authorization: Bearer <accessToken>` nas chamadas protegidas.
3. `POST /api/v1/auth/refresh` renova e **rotaciona** o refresh token (o anterior é revogado).
4. `POST /api/v1/auth/logout` revoga o refresh token.
5. `GET /api/v1/auth/me` retorna o usuário autenticado.

| Método | Rota | Papel | Descrição |
|---|---|---|---|
| POST | `/api/v1/auth/login` | público | Login e emissão de tokens |
| POST | `/api/v1/auth/refresh` | público | Renovação com rotação |
| POST | `/api/v1/auth/logout` | público | Revogação do refresh token |
| GET | `/api/v1/auth/me` | autenticado | Usuário do token |
| POST | `/api/v1/arquivos/upload` | ADMIN | Upload + ingestão (multipart `file`) |
| GET | `/api/v1/processamentos` | USER/ADMIN | Últimos 20 jobs |
| GET | `/api/v1/processamentos/{id}` | USER/ADMIN | Detalhe de um job |
| GET | `/api/v1/registros` | USER/ADMIN | Consulta paginada (`uf`, `operadora`, `page`, `size`) |
| GET | `/api/v1/registros/export` | USER/ADMIN | Export CSV (UTF-8 com BOM, streaming) |
| GET | `/api/v1/dashboard/resumo` | USER/ADMIN | Contagens por operadora/UF e totais |

Endpoints legados da Fase 3 continuam disponíveis e protegidos: `POST /api/classificacao` (ADMIN), `GET /api/cnpj/validar`, `GET /api/telefone/classificar` e `GET /api/dashboard/resumo` (USER/ADMIN).

Erros são padronizados em JSON:

```json
{ "status": 401, "erro": "Nao autenticado", "mensagem": "Token ausente, invalido ou expirado." }
```

- `401` sem token/token inválido; `403` sem permissão; `400` validação/JSON inválido; `413` arquivo grande; `429` rate limit com header `Retry-After`.

Exemplo com `curl`:

```bash
curl -s -X POST http://localhost:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin123"}'

curl -s -X POST http://localhost:8080/api/v1/arquivos/upload \
  -H "Authorization: Bearer $TOKEN" \
  -F "file=@core/src/test/resources/exemplo_ne/al_ativos.csv"
```

## Regras de negócio (resumo)

- **CNPJ**: no CLI mantém a paridade legada (14 dígitos); na API usa formato + dígitos verificadores (módulo 11). Inválidos são contabilizados nos descartes.
- **Telefones**: normalização de formatos, regra do nono dígito para móveis, libphonenumber e fallback por prefixo.
- **Operadora**: `CLARO`, `VIVO`, `TIM`, `OI`, `FIXO`, `SEM_OPERADORA`.
- **Deduplicação**: por CNPJ, com auditoria de `DUPLICADO_INTERNO` (repetido no arquivo) e `CNPJ_JA_PERSISTIDO` (já existia no banco).
- **Falhas**: arquivo inválido/ilegível reverte os registros parciais e mantém o job como `FALHA` com mensagem; UF não permitida é rejeitada antes da gravação.

## Testes

- **Core**: 139 testes (regras de negócio, paridade e pipeline).
- **Backend**: 25 testes de integração (MockMvc, JPA/Flyway em H2, segurança JWT e rate limit).
- **Frontend**: 21 testes Vitest (`AuthService`, interceptor JWT com refresh/retry, `PipelineService`, helpers e shell autenticado).
- **E2E manual validado**: login → dashboard → upload → registros → export → logout no Edge headless, com backend JAR real e `ng serve`.

## Planos futuros

- [ ] **Observabilidade**: Actuator/Micrometer (health, métricas de jobs/erros), logs estruturados e correlação por requisição.
- [ ] **Entrega com Docker**: Dockerfiles do backend e frontend + `docker-compose` com PostgreSQL, backend e frontend/nginx.
- [ ] **CI/CD**: GitHub Actions executando `mvn verify`, testes/build do Angular, análise de cobertura e publicação de artefatos.
- [ ] **Deploy do frontend**: nginx com fallback SPA para rotas do Angular, proxy `/api`, HTTPS e cache dos assets.
- [ ] **Hardening de produção**: `JWT_SECRET` forte, remoção dos usuários seed, rotação de chaves, rate limit distribuído (Redis), limpeza de refresh tokens expirados e auditoria de acessos.
- [ ] **Processamento assíncrono**: fila/worker para jobs longos, progresso em tempo real (SSE/WebSocket) e reprocessamento pela interface.
- [ ] **Testes E2E automatizados**: Playwright/Cypress no CI cobrindo login, upload, filtros, export e permissões ADMIN/USER.
- [ ] **Gestão de usuários**: criar/editar/desativar contas, trocar senha, administrar papéis e sessões ativas.
- [ ] **Evoluções de produto**: agendamento de importações, notificações, export XLSX/PDF, filtros adicionais (período, texto) e histórico completo de jobs.
- [ ] **Performance e banco**: testes de carga, tuning de batch inserts, índices adicionais e rotina de backup/restore do PostgreSQL.
- [ ] **Frontend**: design system/componentes reutilizáveis, acessibilidade (WCAG), i18n e testes de componentes visuais.
