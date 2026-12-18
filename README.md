# ConsultaOperadoraV2

Sistema para processar arquivos CSV de CNPJs e classificar cada empresa por **operadora de telefonia** (CLARO, VIVO, TIM, OI, FIXO ou SEM_OPERADORA), com foco nas UFs do Nordeste (AL, BA, CE, MA, PB, PE, PI, RN, SE).

O projeto evoluiu de um CLI único para um **reator Maven multi-módulo**:

| Módulo | Descrição | Artefato |
|---|---|---|
| `core/` | Regras de negócio puras (CNPJ, telefone, operadora, CSV, deduplicação) + CLI de processamento em lote | `core/target/consulta-operadora.jar` (JAR executável) |
| `backend/` | API REST Spring Boot 3.3 + persistência JPA/Flyway + Spring Security JWT + OpenAPI/Swagger | `backend/target/consulta-operadora-backend.jar` |
| `frontend/` | Painel Angular 22 (standalone + signals + CSS próprio) para login, upload, processamentos, registros/export e dashboard | `frontend/dist/frontend/browser/` |
| `backend/src/main/resources/db/migration/` | Migrações Flyway (`V1__init.sql`, `V2__security.sql`) | — |

## Funcionalidades

- **CLI em lote**: processa CSVs por UF e gera `{UF} - {OPERADORA}.csv` (paridade preservada com o legado).
- **API REST** (`/api/v1`): upload/ingestão de CSV, jobs de processamento, consulta paginada de registros, exportação CSV e dashboard com contagens reais do banco.
- **Deduplicação persistente**: reprocessar o mesmo arquivo não duplica CNPJs (garantia pelo banco, com auditoria em `duplicidade_log`).
- **Transações**: o job é criado como `EM_EXECUCAO` e concluído junto com os registros; falhas fazem rollback dos registros parciais e marcam o job como `FALHA` (transação `REQUIRES_NEW`).
- **Segurança (Fase 5)**: login JWT (access + refresh com rotação/revogação), papéis `ROLE_ADMIN` e `ROLE_USER`, `@PreAuthorize`, CORS restrito e rate limiting básico de uploads.
- **Painel web (Fase 6)**: Angular com tela de login, shell responsivo (tema claro/escuro), dashboard com gráficos por operadora/UF, upload com arrastar-e-soltar/progresso/fila, lista de processamentos com detalhes e registros paginados com filtros e export CSV.
- **Detecção de delimitador**: vírgula, ponto e vírgula ou tabulação.
- **Validação de CNPJ (formato + dígitos verificadores)** e normalização/classificação de telefones (libphonenumber + fallback por prefixo).

## Requisitos

- **JDK 17+** (validado com Java 21)
- **Maven 3.9+**
- Para o CLI: apenas o JAR `core/target/consulta-operadora.jar`
- Para o backend: H2 embutido (padrão dev/teste) ou PostgreSQL 13+ (produção)

## Build e testes

Na raiz do repositório:

```bash
mvn -B clean verify      # compila core + backend, roda todos os testes e o gate JaCoCo
mvn -B package           # gera os JARs executáveis em core/target e backend/target

cd frontend
npm install
npm test -- --watch=false   # testes unitários (Vitest + HttpTestingController)
npm run build               # build de produção em frontend/dist/frontend/browser
```

No PowerShell, propriedades `-D` devem ir entre aspas (ex.: `mvn -B test "-Dtest=ApiIntegracaoTest"`).

Estrutura de testes: `core` tem suíte unitária/regressão (regras de negócio e paridade do pipeline), `backend` tem testes de integração Spring Boot (MockMvc, JPA/Flyway em H2 em memória via profile `test`, segurança JWT e rate limit) e `frontend` tem testes de `AuthService`, interceptor JWT (header Bearer, refresh no 401, falha do refresh), `PipelineService`, pipes/helpers e shell autenticado.

## CLI (processamento em lote)

```bash
java -jar core/target/consulta-operadora.jar
java -jar core/target/consulta-operadora.jar --help
```

### Configuração do CLI

Precedência: **`-Dpropriedade` > variável de ambiente > `consulta-operadora.properties` > default**.

O arquivo `core/src/main/resources/consulta-operadora.properties` fica empacotado no JAR (nome diferente de `application.properties` de propósito, para não colidir com a configuração do backend). Principais chaves:

| Propriedade | Default | Descrição |
|---|---|---|
| `app.input-folder` | `./data/export` | Pasta com os CSVs de entrada |
| `app.output-folder` | `./data/arquivos_finalizados` | Pasta de saída dos CSVs `{UF} - {OPERADORA}.csv` e do log |
| `app.thread-pool-size` | `6` | Threads do processamento paralelo |
| `app.ufs-permitidas` | `AL,BA,CE,MA,PB,PE,PI,RN,SE` | UFs aceitas |

Exemplo:

```bash
java -Dapp.input-folder=./data/export -Dapp.output-folder=./data/out -jar core/target/consulta-operadora.jar
```

Log do CLI: `logback-cli.xml` (console + arquivo rolante `${app.output-folder}/processamento.log`), configurado apenas pelo `Main` do CLI para não interferir no log do Spring Boot.

### Formato do CSV de entrada

Mínimo de 6 colunas, com cabeçalho:

`cnpj_completo`, `razao_social`, `endereco_completo`, `email`, `ano_abertura`, `telefones`

- Encoding lido: `ISO-8859-1` (com BOM opcional).
- Nome do arquivo deve conter a UF: `{UF}_*.csv` ou `*_{UF}.csv` (ex.: `al_ativos.csv`, `ativos_al.csv`).
- Saída do CLI: `{UF} - CLARO.csv`, `{UF} - VIVO.csv`, `{UF} - TIM.csv`, `{UF} - OI.csv`, `{UF} - FIXO.csv`, `{UF} - SEM_OPERADORA.csv` (separador `;`).

## Backend (API REST)

```bash
java -jar backend/target/consulta-operadora-backend.jar
```

- API: `http://localhost:8080`
- Swagger UI: `http://localhost:8080/swagger-ui.html`
- OpenAPI JSON: `http://localhost:8080/v3/api-docs` (público)

### Perfis e configuração (`backend/src/main/resources/application.properties`)

| Item | Default (dev/teste) | Produção |
|---|---|---|
| `spring.datasource.url` | `jdbc:h2:file:./data/banco/consultaoperadora;AUTO_SERVER=TRUE` | profile `postgres` ou env `DB_URL` |
| `spring.datasource.username` / `password` | `sa` / vazio | env `DB_USER` / `DB_PASSWORD` |
| `spring.datasource.driver-class-name` | `org.h2.Driver` | env `DB_DRIVER=org.postgresql.Driver` |
| `spring.jpa.hibernate.ddl-auto` | `validate` (schema só via Flyway) | `validate` |
| `app.security.jwt.secret` | segredo de desenvolvimento | **env `JWT_SECRET`** (mín. 32 bytes, HS256) |
| `app.security.jwt.access-ttl` / `refresh-ttl` | `15m` / `7d` | idem |
| `app.cors.allowed-origins` | `http://localhost:4200` | env `CORS_ALLOWED_ORIGINS` (lista separada por vírgula) |
| `app.security.upload-rate-limit-per-minute` | `10` | idem (`0` desativa) |

Ativando o profile PostgreSQL:

```bash
java -jar backend/target/consulta-operadora-backend.jar --spring.profiles.active=postgres
# ou somente via variáveis de ambiente:
DB_URL=jdbc:postgresql://localhost:5432/consultaoperadora DB_USER=consulta DB_PASSWORD=consulta DB_DRIVER=org.postgresql.Driver java -jar backend/target/consulta-operadora-backend.jar
```

**Observações importantes sobre `application.properties`:**
- O profile `postgres` começa em um documento separado por `#---` seguido imediatamente de `spring.config.activate.on-profile=postgres` (sem linhas de comentário entre o separador e a chave de ativação — o parser do Spring Boot pode ignorar o documento inteiro caso contrário).
- O profile de teste `backend/src/test/resources/application-test.properties` sobrescreve apenas o datasource para H2 em memória (`jdbc:h2:mem:consultaoperadora-test-${random.uuid}`), sem tocar em `./data/banco`.

### Autenticação e autorização (Fase 5)

A API é stateless com **JWT Bearer (HS256)**. Rotas públicas: `/api/v1/auth/**`, `/v3/api-docs/**`, `/swagger-ui/**`, `/swagger-ui.html`.

Fluxo:

1. `POST /api/v1/auth/login` com `{"username": "...", "password": "..."}` → retorna `accessToken`, `refreshToken`, `tokenType` (`Bearer`), `expiresIn`, `username`, `nome`, `roles`.
2. Envie `Authorization: Bearer <accessToken>` nas demais chamadas.
3. `POST /api/v1/auth/refresh` com `{"refreshToken": "..."}` → emite novo par e **revoga/rotaciona** o refresh token anterior.
4. `POST /api/v1/auth/logout` com `{"refreshToken": "..."}` → revoga o refresh token.
5. `GET /api/v1/auth/me` → dados do usuário autenticado.

**Usuários seed (Flyway `V2__security.sql`, apenas desenvolvimento):**

| Usuário | Senha | Papéis |
|---|---|---|
| `admin` | `admin123` | `ROLE_ADMIN`, `ROLE_USER` |
| `user` | `user123` | `ROLE_USER` |

> Em produção, troque as senhas/desative esses usuários e defina `JWT_SECRET` forte. As senhas são armazenadas como hash BCrypt (`BCryptPasswordEncoder`).

**Permissões por método (`@PreAuthorize`):**

| Papel | Pode |
|---|---|
| `ROLE_ADMIN` | Tudo que `ROLE_USER` pode + upload/ingestão (`POST /api/v1/arquivos/upload`) e classificação legada (`POST /api/classificacao`) |
| `ROLE_USER` | Consultas, registros paginados, export CSV, dashboard, validação de CNPJ/telefone |

- Sem token/inválido → `401` JSON `{ "status": 401, "erro": "Nao autenticado", "mensagem": "..." }`
- Sem permissão → `403` JSON `{ "status": 403, "erro": "Acesso negado", "mensagem": "..." }`
- Uploads acima do limite por minuto → `429` com header `Retry-After: 60`
- CORS liberado apenas para as origens configuradas, com métodos `GET, POST, PUT, PATCH, DELETE, OPTIONS` e header exposto `Content-Disposition` (download).

Exemplo com `curl`:

```bash
# login (guardar o accessToken)
curl -s -X POST http://localhost:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin123"}'

# upload (ADMIN)
curl -s -X POST http://localhost:8080/api/v1/arquivos/upload \
  -H "Authorization: Bearer $TOKEN" \
  -F "file=@core/src/test/resources/exemplo_ne/al_ativos.csv"

# dashboard (USER ou ADMIN)
curl -s http://localhost:8080/api/v1/dashboard/resumo -H "Authorization: Bearer $TOKEN"
```

### Endpoints `/api/v1`

| Método | Rota | Papel | Descrição |
|---|---|---|---|
| POST | `/api/v1/auth/login` | público | Login e emissão de tokens |
| POST | `/api/v1/auth/refresh` | público | Renova tokens (rotaciona refresh) |
| POST | `/api/v1/auth/logout` | público | Revoga refresh token |
| GET | `/api/v1/auth/me` | autenticado | Usuário do token |
| POST | `/api/v1/arquivos/upload` | ADMIN | Upload + ingestão no banco (multipart `file`); nome do arquivo no job é o nome original do upload |
| GET | `/api/v1/processamentos` | USER/ADMIN | Últimos 20 jobs com métricas e nome do arquivo |
| GET | `/api/v1/processamentos/{id}` | USER/ADMIN | Detalhe de um job |
| GET | `/api/v1/registros` | USER/ADMIN | Consulta paginada (`uf`, `operadora`, `page`, `size`; resposta com `conteudo`, `pagina`, `tamanhoPagina`, `totalElementos`, `totalPaginas`) |
| GET | `/api/v1/registros/export` | USER/ADMIN | Export CSV do banco (UTF-8 com BOM, streaming; aceita filtros `uf` e `operadora`) |
| GET | `/api/v1/dashboard/resumo` | USER/ADMIN | Contagens reais por operadora/UF e total de jobs/registros |

Endpoints legados da Fase 3 (mantidos por compatibilidade, também protegidos): `POST /api/classificacao` (ADMIN), `GET /api/cnpj/validar`, `GET /api/telefone/classificar`, `GET /api/dashboard/resumo` (USER/ADMIN).

## Frontend (painel Angular — Fase 6)

```bash
# em um terminal: backend na porta 8080
java -jar backend/target/consulta-operadora-backend.jar

# em outro terminal: frontend na porta 4200
cd frontend
npm install
npm start
```

Acesse `http://localhost:4200` e entre com `admin/admin123` (ADMIN: vê e usa tudo, inclusive Upload) ou `user/user123` (USER: dashboard, processamentos e registros; sem Upload). Os botões de credenciais de demonstração na tela de login preenchem o formulário.

Funcionalidades do painel:

- **Login** (`/login`): formulário reativo, mensagem de sessão expirada e preenchimento rápido com os usuários seed.
- **Shell autenticado**: sidebar (Dashboard, Upload CSV somente para ADMIN, Processamentos, Registros), nome/papel do usuário, logout e alternância de tema claro/escuro (persistido em `localStorage`).
- **Dashboard** (`/dashboard`): cards de totais, barras por operadora e por UF e tabela de detalhamento (`/api/v1/dashboard/resumo`).
- **Upload** (`/upload`, apenas `ROLE_ADMIN`): arrastar-e-soltar ou seleção múltipla, validação de `.csv`/tamanho (50 MB), fila com progresso por arquivo enviado sequencialmente, resultado do job e atalhos para processamentos/registros. Exibe erro amigável para 403/413/429/400.
- **Processamentos** (`/processamentos`): últimos 20 jobs, status com badges, métricas, duração, data de início e linha expansível com `porOperadora`, finalização e `mensagemErro`.
- **Registros** (`/registros`): filtros por UF e operadora, tamanho de página (10/20/50/100), tabela paginada com CNPJ formatado e badge de operadora, e botão **Exportar CSV** (Blob autenticado com os filtros atuais).

Detalhes técnicos:

- Angular 22 standalone components, **signals** e control flow (`@if`/`@for`), sem `zone.js`.
- `AuthService` guarda a sessão em `localStorage`; `authInterceptor` funcional anexa `Authorization: Bearer <token>` nas chamadas `/api/**` e, em `401`, chama uma única vez `/api/v1/auth/refresh` (chamadas concorrentes compartilham a mesma renovação) e repete a requisição original; se o refresh falhar, limpa a sessão e redireciona para `/login?expirado=1`.
- `errorInterceptor` exibe toasts com as mensagens JSON padronizadas do backend (exceto 401, tratado pelo fluxo de sessão).
- Guardas funcionais: `authGuard` (rotas autenticadas) e `papelGuard('ROLE_ADMIN')` em `/upload`; o link de Upload também só aparece para ADMIN.
- Desenvolvimento: `frontend/proxy.conf.json` encaminha `/api` para `http://localhost:8080` (configurado no `angular.json` em `serve.options.proxyConfig`), então não há CORS no `ng serve`. Para apontar diretamente para o backend em outro host/porta, ajuste o proxy ou publique o `dist/frontend/browser` atrás de um proxy reverso (ex.: nginx) que encaminhe `/api` ao backend; o CORS do backend já libera `http://localhost:4200` por padrão via `CORS_ALLOWED_ORIGINS`.
- O painel usa CSS próprio com variáveis (tema claro/escuro) em vez do Angular Material previsto no plano original, para manter o bundle pequeno (~290 kB iniciais) e sem dependências extras de animação.

## Estrutura do projeto

```
ConsultaOperadoraV2/
├── pom.xml                         # Parent Maven (core + backend)
├── core/
│   ├── pom.xml
│   └── src/
│       ├── main/java/br/com/consultaoperadora/
│       │   ├── Main.java           # bootstrap do CLI
│       │   ├── batch/              # pipeline em lote, motor sob demanda, métricas
│       │   ├── config/             # AppConfig (env > -D > consulta-operadora.properties)
│       │   ├── model/              # EmpresaRegistro, Operadora
│       │   └── service/            # CnpjValidator, TelefoneNormalizer, OperadoraClassifier, CSV...
│       ├── main/resources/         # consulta-operadora.properties, logback-cli.xml
│       └── test/
├── backend/
│   ├── pom.xml
│   └── src/
│       ├── main/java/br/com/consultaoperadora/backend/
│       │   ├── api/                # AuthController, PipelineV1Controller, ConsultaController, ApiErrorHandler...
│       │   ├── config/             # CoreConfig (motor + OpenAPI)
│       │   ├── dto/                # TokenResponse, JobResponse, RegistroResponse, DashboardV2Response...
│       │   ├── entity/             # ArquivoOrigem, ProcessamentoJob, EmpresaRegistro, DuplicidadeLog, AppUser, RefreshToken
│       │   ├── repository/         # Spring Data JPA
│       │   ├── security/           # SecurityConfig, JwtService, filtros, entry point/access denied JSON
│       │   └── service/            # IngestaoService (TX explícitas), UploadProcessingService, AuthService
│       ├── main/resources/
│       │   ├── application.properties
│       │   └── db/migration/       # V1__init.sql, V2__security.sql
│       └── test/                   # testes de integração (profile test, H2 memória)
├── frontend/                       # painel Angular 22 (standalone + signals)
│   ├── proxy.conf.json             # /api -> http://localhost:8080 no ng serve
│   ├── angular.json
│   └── src/app/
│       ├── core/                   # models, AuthService, PipelineService, interceptors, guards, format, notifications
│       ├── shared/                 # Toasts, CnpjPipe
│       ├── features/               # login, dashboard, upload, processamentos, registros
│       └── app.ts/html/css         # shell autenticado + tema + rotas
├── PLANO_DE_MELHORIA.md
└── README.md
```

## Regras de negócio (resumo)

- **CNPJ**: 14 dígitos; validação de formato e dígitos verificadores (módulo 11). No CLI, inválidos são descartados; na API, entram nas métricas de descarte (`cnpjInvalidosDescartados`).
- **Telefones**: normalização de diversos formatos, regra do nono dígito para móveis, libphonenumber e fallback por prefixo.
- **Operadora**: `CLARO`, `VIVO`, `TIM`, `OI`, `FIXO`, `SEM_OPERADORA` (quando há telefone mas não é possível identificar a operadora).
- **Deduplicação**: por CNPJ (formato + DV), com auditoria: `DUPLICADO_INTERNO` (repetido no mesmo arquivo) e `CNPJ_JA_PERSISTIDO` (já existe no banco).
- **Falhas**: arquivo inválido/ilegível faz rollback dos registros parciais e marca o job como `FALHA` com mensagem; UF não permitida no nome do arquivo é rejeitada antes de gravar.

## Limitações e roadmap

Fases 0–6 do `PLANO_DE_MELHORIA.md` concluídas. Próxima etapa:

- **Fase 7 — Documentação, observabilidade e entrega**: Actuator/Micrometer (health/metrics), Docker Compose (Postgres + backend + frontend), CI (Maven + npm) e ajustes de deploy do `dist/frontend/browser`.

## Licença

Este projeto está licenciado sob a Licença MIT — veja o arquivo [LICENSE](LICENSE) para detalhes.
