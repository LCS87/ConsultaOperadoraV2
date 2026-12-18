# 📋 Plano de Melhoria — ConsultaOperadoraV2

**Data:** 04/11/2026
**Escopo:** Evolução do processador CLI de CSVs (CNPJ × Operadora) para uma plataforma **Backend Spring Boot + Frontend Angular**, com API REST documentada via OpenAPI/Swagger.

---

## 1. Diagnóstico Atual (o que existe hoje)

| Item | Situação | Risco / Problema |
|---|---|---|
| `src/main/java/Main.java` | Arquivo único com **517 linhas**, todas as classes estáticas, sem pacotes | Baixa manutenibilidade, difícil testar e evoluir |
| `pom.xml` | ⚠️ **Contém o conteúdo do `.gitignore`, não é um POM válido** | O projeto **não compila com Maven** (`mvn clean package` falha) |
| Configuração | Caminhos hardcoded em Windows (`E:\Projetos JAVA\...`) | Não portável; impossível rodar em servidor/Docker |
| Logs | `PrintWriter` próprio + `showProgress()` manual | Sem níveis, sem estrutura, thread-unsafe |
| Paralelismo | `ExecutorService` fixo (6 threads), estado global em `AtomicLong/AtomicInteger` | Métricas acopladas à lógica; difícil monitorar |
| Testes | **Zero** testes automatizados | Regressões silenciosas em regras de negócio (CNPJ, nono dígito, operadora) |
| Interface | Nenhuma (CLI puro) | Usuário final depende de programador para operar |
| Persistência | Arquivos CSV soltos no disco | Sem histórico, sem consulta, sem deduplicação persistente entre execuções |

---

## 2. Objetivo do Plano

Transformar o sistema em uma aplicação **client–server**:

- **Backend**: API REST Spring Boot que executa o pipeline de classificação (CSV → CNPJ válido → operadora), persiste resultados e expõe métricas/histórico.
- **Frontend**: Painel Angular para upload de arquivos, acompanhamento do processamento em tempo real, consulta/filtro de registros por operadora/UF e download dos resultados.
- **Qualidade**: código modular em camadas, coberto por testes, com documentação OpenAPI/Swagger automática.

### Stack alvo (conforme tabela aprovada)

| Camada | Tecnologia | Finalidade |
|---|---|---|
| Backend | Java 17 (LTS) | Linguagem principal |
| Backend | Spring Boot 3.x | Construção de APIs e aplicações |
| Backend | Spring Framework | Injeção de dependências e infraestrutura |
| Backend | Spring Security | Autenticação e autorização |
| Backend | Spring Data JPA | Persistência de dados |
| Backend | Hibernate | ORM |
| Frontend | Angular 17+ | Framework frontend |
| Frontend | TypeScript | Linguagem do frontend |
| Frontend | RxJS | Programação reativa e assincronicidade |
| Frontend | Angular Material | Componentes visuais |
| Comunicação | REST API | Comunicação frontend/backend |
| Comunicação | OpenAPI / Swagger (springdoc) | Documentação de APIs |

> As bibliotecas atuais (**OpenCSV** e **libphonenumber**) são mantidas — elas contêm a regra de negócio central e serão encapsuladas em serviços dedicados.

---

## 3. Estratégia: Fases Incrementais

Princípio: **nunca quebrar o que já funciona**. Cada fase termina com algo utilizável e testado.

```
FASE 0 ──► FASE 1 ──► FASE 2 ──► FASE 3 ──► FASE 4 ──► FASE 5 ──► FASE 6 ──► FASE 7
 Fundac.   Refator.   Testes    Spring      Persist.  Segurança  Frontend    Docs/Obs.
 (urgente) (core)    (unit.)   Boot/API    (JPA)     (Security) (Angular)   (Swagger)
```

---

### 🟥 FASE 0 — Fundação (urgente, ~1 dia)

**Meta:** fazer o projeto compilar e ser configurável novamente.

1. Recriar o `pom.xml` válido (Java 17, OpenCSV, libphonenumber, JUnit 5).
2. Extrair configuração para `application.properties` / variáveis de ambiente:
   - `app.input-folder`, `app.output-folder`, `app.thread-pool-size`, `app.ufs-permitidas`.
3. Substituir log manual por **SLF4J + Logback** (níveis, arquivo rolante).
4. Adicionar `.editorconfig` e convenção de pacotes: `br.com.consultaoperadora.*`.

**Critério de aceite:** `mvn clean package` gera JAR executável; caminhos vêm de config, não de código.

---

### 🟧 FASE 1 — Refatoração do Núcleo (~3 dias)

**Meta:** dividir o `Main.java` monolítico em classes coesas, com responsabilidade única.

| Nova classe | Responsabilidade (extraída do Main.java) |
|---|---|
| `model/EmpresaRegistro` | DTO do registro de CNPJ |
| `model/Operadora` | Enum CLARO, VIVO, TIM, OI, FIXO, SEM_OPERADORA |
| `service/CnpjValidator` | Validação de 14 dígitos + dígitos verificadores |
| `service/TelefoneNormalizer` | Normalização, regra do nono dígito |
| `service/OperadoraClassifier` | libphonenumber + fallback por prefixo |
| `service/CsvDelimiterDetector` | Detecção de `,`, `;`, `\t` |
| `service/CsvReaderService` / `CsvWriterService` | Leitura/escrita OpenCSV (ISO-8859-1 entrada, `;` saída) |
| `service/DeduplicationService` | Deduplicação (hoje HashSet global) |
| `batch/ProcessamentoBatchService` | Orquestração + ExecutorService |
| `batch/MetricasProcessamento` | Contadores atômicos isolados |
| `Main` → `CommandLineRunner` | Apenas bootstrap |

**Regra:** comportamento **idêntico** ao atual (mesmos arquivos de saída `{UF} - {OPERADORA}.csv`). Validado por teste de regressão com dataset de exemplo na Fase 2.

---

### 🟨 FASE 2 — Testes Automatizados (~2 dias)

**Meta:** proteger as regras de negócio antes de mexer na arquitetura web.

- Unitários: `CnpjValidator` (casos válidos/inválidos/dígitos), `TelefoneNormalizer` (todos os formatos suportados + nono dígito), `OperadoraClassifier` (por operadora e UF), `CsvDelimiterDetector`.
- Integração: pipeline completo sobre CSV de exemplo (`src/test/resources/exemplo_ne/`), comparando saída esperada.
- Ferramentas: JUnit 5, AssertJ, Mockito. Meta mínima: **80% de cobertura nas classes de serviço**.

**Critério de aceite:** `mvn verify` verde e relatório JaCoCo publicado em `target/site/jacoco`.

---

### 🟩 FASE 3 — Backend Spring Boot + API REST (~4 dias)

**Meta:** expor o motor como serviço HTTP.

Estrutura do módulo `backend/`:

```
backend/
└── src/main/java/br/com/consultaoperadora/
    ├── config/          (OpenApiConfig, AsyncConfig, SecurityConfig)
    ├── controller/      (UploadController, ProcessamentoController, RegistroController, DashboardController)
    ├── service/         (camadas da Fase 1 promovidas a @Service)
    ├── repository/      (Spring Data JPA — Fase 4)
    ├── model/ entity/ dto/
    └── exception/       (GlobalExceptionHandler @RestControllerAdvice)
```

Endpoints principais:

| Método | Rota | Descrição |
|---|---|---|
| POST | `/api/v1/arquivos/upload` | Upload de um ou vários CSVs (multipart) |
| POST | `/api/v1/processamentos` | Dispara job de processamento (assíncrono, retorna `jobId`) |
| GET | `/api/v1/processamentos/{id}` | Status/métricas do job |
| GET | `/api/v1/processamentos/{id}/sse` | Progresso em tempo real (Server-Sent Events) |
| GET | `/api/v1/registros?operadora=&uf=&page=` | Busca paginada/filterável (Pageable) |
| GET | `/api/v1/registros/export?operadora=&uf=` | Download CSV do filtro |
| GET | `/api/v1/dashboard/resumo` | Contagens por operadora/UF para gráficos |

Padrões: respostas `ResponseEntity<DTO>`, erros RFC-7807 (ProblemDetail), versionamento de URL `/api/v1`, validação `jakarta.validation`.

**Critério de aceite:** ciclo completo upload → processar → consultar via `curl`/Swagger UI funcionando localmente.

---

### 🟩 FASE 4 — Persistência (Spring Data JPA + Hibernate) (~3 dias)

**Meta:** substituir saída apenas-arquivo por banco consultável (PostgreSQL em dev/prod, H2 em testes).

Entidades:
- `ArquivoOrigem` (nome, UF, encoding, delimitador detectado, status)
- `ProcessamentoJob` (status NOVO/EM_EXECUCAO/CONCLUIDO/FALHA, métricas, timestamps)
- `EmpresaRegistro` (cnpj 14 dígitos UNIQUE, razão social, endereço, e-mail, ano abertura, telefones, `operadora` @Enumerated, uf, FK job)
- `DuplicidadeLog` (auditoria de descartes — substitui o HashSet volátil por deduplicação **persistente** entre execuções)

Itens técnicos: Flyway para migrações (`V1__init.sql`), índices em `(operadora, uf)` e `cnpj`, paginação Spring Data, batch insert (`hibernate.jdbc.batch_size=50`), exportação CSV lida do banco.

**Critério de aceite:** reprocessar o mesmo arquivo não duplica CNPJs (dedupe vem do banco, não da memória).

---

### 🟦 FASE 5 — Spring Security (~2 dias)

**Meta:** proteger a API.

- Autenticação **JWT** (access + refresh token), endpoints `/api/v1/auth/**` liberados.
- Perfis: `ROLE_ADMIN` (upload, processar, excluir) e `ROLE_USER` (consultar, exportar).
- Autorização por método (`@PreAuthorize`), CORS restrito ao frontend, headers de segurança, rate limiting básico no upload.
- Usuários iniciais via seed do Flyway com `BCryptPasswordEncoder`.

**Critério de aceite:** chamadas sem token retornam 401; usuário comum não consegue disparar processamento (403).

---

### 🟦 FASE 6 — Frontend Angular (~5 dias)

**Meta:** painel operacional completo.

Estrutura do módulo `frontend/`:

```
frontend/src/app/
├── core/        (interceptors JWT+erro, guards, services: AuthService, ApiClient)
├── shared/      (pipes CNPJ/telefone, componentes reutilizáveis)
├── features/
│   ├── login/
│   ├── upload/        (drag-and-drop multi-arquivo, barra de progresso RxJS)
│   ├── processamento/ (mat-table + SSE/EventSource p/ progresso em tempo real)
│   ├── registros/     (filtro por operadora/UF, paginação servidor, export)
│   └── dashboard/     (gráficos de distribuição por operadora)
└── app.routes.ts      (lazy loading + canActivate authGuard)
```

Decisões técnicas:
- **TypeScript strict**, tipagem gerada a partir do contrato OpenAPI.
- **RxJS**: `HttpClient` observables, `switchMap`/`catchError` em pipelines, `EventSource` wrapped em Observable para progresso; `async pipe` nos templates; `takeUntilDestroyed` contra vazamentos.
- **Angular Material**: `mat-table` (com `MatPaginator`/`MatSort` server-side), `mat-dialog`, `mat-snack-bar`, `stepper` do wizard de upload, tema claro/escuro.
- Estado: Services + `BehaviorSignal`/Signals (sem NgRx nesta versão; fica como melhoria futura opcional).

**Critério de aceite:** operador não-técnico consegue subir CSVs, acompanhar o job e baixar resultados sem tocar em linha de comando.

---

### 🟪 FASE 7 — Documentação, Observabilidade e Entrega (~2 dias)

- **springdoc-openapi** → Swagger UI em `/swagger-ui.html`; schema versionado e compartilhado com o time de front.
- **Actuator** (`/actuator/health`, `/metrics`) + métricas Micrometer do batch (tempo de processamento, registros/s).
- **Docker Compose**: `postgres` + `backend` + `frontend (nginx)` para subir tudo com um comando.
- CI simples (GitHub Actions): build + testes + análise estática a cada PR.
- Atualização do README com arquitetura (diagrama), passos de execução e contrato de API resumido.

---

## 4. Estrutura Final do Repositório

```
ConsultaOperadoraV2/
├── PLANO_DE_MELHORIA.md        ← este documento
├── backend/                    ← projeto Spring Boot (Maven)
│   ├── pom.xml                 ← POM corrigido e completo
│   └── src/main/java/br/com/consultaoperadora/...
├── frontend/                   ← projeto Angular (npm)
│   └── src/app/...
├── legacy/                     ← Main.java original preservado até a Fase 3 validar paridade
├── docker-compose.yml
└── .github/workflows/ci.yml
```

---

## 5. Cronograma Resumido

| Fase | Entregável | Estimativa | Dependência |
|---|---|---|---|
| 0 | Build saudável + config externa | 1 dia | — |
| 1 | Núcleo refatorado em camadas | 3 dias | F0 |
| 2 | Suíte de testes ≥80% nos serviços | 2 dias | F1 |
| 3 | API REST funcional (motor via HTTP) | 4 dias | F2 |
| 4 | Persistência JPA/Hibernate + Flyway | 3 dias | F3 |
| 5 | Auth JWT + autorização | 2 dias | F3 |
| 6 | Painel Angular completo | 5 dias | F3–F5 |
| 7 | Swagger, Docker, CI, docs | 2 dias | Todas |
| **Total** | | **~20 dias úteis** | |

---

## 6. Riscos e Mitigações

| Risco | Impacto | Mitigação |
|---|---|---|
| Mudança de comportamento na refatoração (regras de operadora/CNPJ) | Alto | Testes de regressão com dataset real **antes** de mover código (Fase 2 primeiro em parte) |
| Volume grande de CSVs sobrecarrega request HTTP | Médio | Processamento 100% assíncrono (job + SSE); upload em chunk se necessário |
| libphonenumber nem sempre retorna operadora (portabilidade numérica) | Médio | Manter fallback por prefixo atual + marcar `SEM_OPERADORA` explicitamente |
| Encoding ISO-8859-1 vs UTF-8 no banco | Médio | Normalizar para UTF-8 na ingestão; teste dedicado |
| Escopo crescer (auth, Docker, CI…) | Médio | Fases independentes com aceite claro; cada fase entrega valor isolado |

---

## 7. Métricas de Sucesso

- ✅ `mvn clean verify` verde com cobertura ≥80% dos serviços de regra de negócio
- ✅ Tempo de processamento equivalente ou melhor que o CLI atual (benchmark na Fase 3)
- ✅ Zero CNPJs duplicados entre execuções (garantia pelo banco)
- ✅ Operação 100% via navegador (nenhum acesso a terminal necessário)
- ✅ API 100% navegável via Swagger UI
- ✅ Deploy local com `docker compose up`

---

## 8. Status de Execução

| Fase | Status | Commit/Evidência |
|---|---|---|
| 0 — Fundação | ✅ **CONCLUÍDA (04/11/2026)** | `mvn clean verify` verde, 13 testes passando, JAR executável validado com CSV de exemplo; legado preservado em `legacy/Main.java` |
| 1 — Refatoração do núcleo | ✅ **CONCLUÍDA** | commit `6f6bb1d`: serviços de responsabilidade única, 28 testes, paridade byte-idêntica |
| 2 — Suíte de testes | ✅ **CONCLUÍDA** | commit `cdb9d89`: 133 testes verdes, JaCoCo gate LINE ≥80% (real: 83,1%) |
| 3 — API REST Spring Boot | ✅ **CONCLUÍDA** | multi-módulo Maven (`core` + `backend`), motor sob demanda, OpenAPI/Swagger, testes de integração MockMvc |
| 4 — Persistência JPA/Hibernate | ✅ **CONCLUÍDA (18/12/2026)** | entities + Flyway + dedupe persistente + endpoints `/api/v1` + transações/rollback/lock corrigidos (ver §8.4 e §8.5) |
| 5 — Spring Security | ✅ **CONCLUÍDA (18/12/2026)** | JWT HS256 + refresh com rotação/revogação, BCrypt, `@PreAuthorize` ADMIN/USER, CORS, rate limit no upload, seed Flyway (ver §8.6) |
| 6 — Frontend Angular | ✅ **CONCLUÍDA (18/12/2026)** | painel Angular 22 (standalone + signals + CSS próprio), login/JWT/refresh, dashboard, upload, processamentos e registros/export (ver §8.7) |
| 7 — Docs, observabilidade e entrega | 📅 Próxima | Actuator/Micrometer, Docker Compose, CI e deploy do `dist/frontend/browser` |

**Entregas da Fase 0:**
- `pom.xml` válido recriado (Java 17, OpenCSV 5.9, libphonenumber + carrier, SLF4J/Logback, JUnit 5, shade p/ JAR executável);
- `br.com.consultaoperadora.config.AppConfig`: caminhos, pool de threads e UFs vêm de env var > `-Dpropriedade` > `application.properties` (sem mais hardcoded de Windows);
- Logs estruturados via Logback (console + arquivo rolante `processamento.log.gz`);
- Smoke tests de paridade com o legado (nono dígito, fallback de operadora, filtro de UF configurável);
- `.editorconfig` adicionado.

## 8.1 Conclusão da Fase 1 (refatoração do núcleo)

- `Main` virou bootstrap mínimo; pipeline em `batch/ProcessamentoBatchService` + `batch/MetricasProcessamento`;
- Serviços de responsabilidade única em `service/`: `CnpjValidator`, `TelefoneNormalizer`, `OperadoraClassifier`, `CsvDelimiterDetector`, `CsvReaderService`, `CsvWriterService`, `DeduplicationService`; DTOs em `model/` (`EmpresaRegistro` record, `Operadora` enum com `fromRaw`/`fileNameToken`);
- Paridade com a baseline da Fase 0 comprovada: saída byte-idêntica (md5) para o dataset `al_ativos.csv`;
- Suíte ampliada para **28 testes** (unidades dos serviços, paridade de regras de telefone, seleção de UF, regressão de pipeline e config);
- Correções encontradas pelos testes: pesos do módulo 11 do CNPJ (algoritmo oficial da Receita) e precedência `-D` > env var no `AppConfig.resolve`.

## 8.2 Conclusão da Fase 2 (suíte de testes e cobertura)

- Infraestrutura: AssertJ + Mockito (mock-inline para estáticos da libphonenumber) + **JaCoCo** com gate `check` no `mvn verify`;
- Suíte ampliada de 28 para **133 testes, todos verdes** (`mvn clean verify`);
- Cobertura de linhas global: **83,1%** (meta ≥80% atingida; instruções 85,0%, métodos 88,8%, classes 92,3%);
- Ramos antes inalcançáveis cobertos com mocks do *ambiente externo* apenas (nunca da regra de negócio): carrier vazio/nulo, falha do mapper, tipos não-móveis, parse inválido e exceção global do pipeline de classificação (`OperadoraClassifierFallbackTest`);
- Testes de regressão/integração com dataset maior e casos-limite: encoding ISO-8859-1, detecção de delimitador (`,`/`;`/TAB), arquivo vazio, diretório de saída bloqueado, duplicados, CNPJ inválido, ramos de falha do batch e seleção de UF configurável;
- Bug de paridade encontrado e corrigido: token `SEM OPERADORA` unificado para `SEM_OPERADORA` no enum;
- Paridade byte-idêntica revalidada nesta fase: `java -jar` sobre `data/export/al_ativos.csv` produz os mesmos 3 CSVs da baseline da Fase 0/1 (`cmp` sem diferenças).

## 8.5 Conclusão da Fase 4 (Persistência JPA/Hibernate + Flyway)

- Entidades/repositórios Spring Data: `ArquivoOrigem`, `ProcessamentoJob`, `EmpresaRegistro` (CNPJ UNIQUE), `DuplicidadeLog`; migração `V1__init.sql`; H2 em arquivo (dev) e PostgreSQL (profile `postgres`); Hibernate apenas valida o schema (`ddl-auto=validate`).
- Endpoints `/api/v1`: upload/ingestão (`POST /api/v1/arquivos/upload`), processamentos, registros paginados, export CSV (streaming, UTF-8 com BOM) e dashboard com contagens reais do banco.
- Correções entregues na revisão da fase:
  - `IngestaoService` com transações explícitas (`TransactionTemplate`): TX1 commita arquivo + job `EM_EXECUCAO`; TX2 insere registros e conclui o job; falha marca `FALHA` em `REQUIRES_NEW` (sobrevive ao rollback dos registros parciais);
  - lock pessimista corrigido (`select e.id ... for update` em vez de `select count(...) > 0 ... for update`);
  - nome do arquivo no job/auditoria usa o nome normalizado do upload (nunca o temporário `up-<random>-...`);
  - `@EntityGraph(attributePaths = "arquivo")` nos repositórios de job (evita `LazyInitializationException` com `open-in-view=false`);
  - `application.properties` com o profile `postgres` em documento separado (`#---` seguido imediatamente de `spring.config.activate.on-profile=postgres`), URL H2 `AUTO_SERVER=TRUE` sem flag incompatível;
  - profile `test` (`application-test.properties`) com H2 em memória `${random.uuid}` e limpeza por teste;
  - recursos do `core` renomeados (`consulta-operadora.properties` e `logback-cli.xml`) para não colidirem com `application.properties`/logback do backend no classpath do fat JAR; Logback alinhado em 1.5.8 (Spring Boot 3.3.4).
- Suíte: 139 testes no core + 16 no backend verdes; smoke test no JAR real confirmou H2 em `./data/banco/consultaoperadora`, upload com nome original, dashboard e export.

## 8.6 Conclusão da Fase 5 (Spring Security)

- Dependências: `spring-boot-starter-security`, `spring-boot-starter-validation`, `spring-security-oauth2-jose`, `spring-security-oauth2-resource-server` e `spring-security-test`.
- Migração `V2__security.sql`: tabelas `app_user` (hash BCrypt) e `refresh_token` (token opaco, expiração, revogação) + seed `admin/admin123` (ADMIN+USER) e `user/user123` (USER).
- `SecurityConfig`: API stateless, JWT HS256 com segredo configurável (`JWT_SECRET`, mínimo 32 bytes), validação de issuer, `@EnableMethodSecurity`, respostas 401/403 uniformes em JSON, CORS restrito (`app.cors.allowed-origins`, default `http://localhost:4200`) e headers padrão do Spring Security.
- `AuthController`/`AuthService`: `POST /api/v1/auth/login`, `/refresh` (rotaciona e revoga o refresh anterior), `/logout` (revoga) e `GET /api/v1/auth/me`; access token 15 min, refresh 7 dias (configuráveis).
- Autorização fina: `ROLE_ADMIN` para upload/processamento (`/api/v1/arquivos/upload`, `/api/classificacao`); `ROLE_USER`/`ROLE_ADMIN` para consultas, registros, export e dashboard; docs OpenAPI/Swagger públicos.
- Rate limiting básico em memória no upload (janela deslizante de 60s por usuário; `app.security.upload-rate-limit-per-minute`, default 10; excedeu → 429 com `Retry-After`).
- OpenAPI com esquema de segurança `bearerAuth` para testar via Swagger UI.
- Testes: `SecurityIntegracaoTest` (401 sem token, login válido/inválido, token inválido, USER 403 em upload, ADMIN 202, refresh/rotação/logout, docs público) e `UploadRateLimitIntegracaoTest` (429 no 3º upload com limite 2); testes existentes autenticados com `@WithMockUser`.
- Critério de aceite validado: chamadas sem token → 401; usuário comum não consegue disparar processamento → 403; smoke test no JAR real confirmou login, upload ADMIN, dashboard, 401/403 e preflight CORS.

## 8.7 Conclusão da Fase 6 (Frontend Angular)

- Projeto criado em `frontend/` com Angular CLI 22 (`npm`), standalone components, **signals** e control flow (`@if`/`@for`), sem `zone.js`; build de produção com code-splitting por rota (~290 kB iniciais; chunks lazy para login/upload/registros/dashboard/processamentos).
- Serviços/utilitários: `AuthService` (login, refresh com compartilhamento de requisições concorrentes, logout, sessão em `localStorage`, `sessaoExpirada`), `PipelineService` (dashboard, upload com `HttpEventType.UploadProgress`, listar jobs, registros paginados, export Blob) e `NotificationService` (toasts).
- Interceptors funcionais: `authInterceptor` anexa `Authorization: Bearer` em `/api/**`, ignora rotas de auth, renova via `/api/v1/auth/refresh` em 401 e repete a requisição original uma vez (limpa sessão e redireciona para `/login?expirado=1` se o refresh falhar); `errorInterceptor` mostra toasts com a mensagem JSON do backend (exceto 401).
- Guardas funcionais: `authGuard` nas rotas autenticadas e `papelGuard('ROLE_ADMIN')` em `/upload`; sidebar/atalho de upload condicionados a `ROLE_ADMIN`.
- Telas: login (reativo, com preenchimento rápido das contas seed e aviso de sessão expirada), shell responsivo com tema claro/escuro, dashboard (cards + barras por operadora/UF + detalhamento), upload (drag-and-drop/seleção múltipla, validação `.csv`/50 MB, fila sequencial com progresso e resultado do job), processamentos (tabela com badges, métricas e detalhes expansíveis) e registros (filtros UF/operadora, paginação, CNPJ formatado, export CSV autenticado).
- Desvio consciente do plano: o frontend usa **CSS próprio com variáveis de tema** em vez de Angular Material, reduzindo dependências/risco de versão e mantendo bundle enxuto; a funcionalidade e o critério de aceite foram atendidos.
- Desenvolvimento: `proxy.conf.json` (`/api` → `http://localhost:8080`) habilitado em `serve.options.proxyConfig`; CORS do backend default já permite `http://localhost:4200`.
- Testes: **21 testes Vitest verdes** (`AuthService`, `authInterceptor`, `PipelineService`, helpers de formatação, `App` com/sem sessão e perfil ADMIN/USER); `ng build` sem erros.
- E2E real (Edge headless via CDP, backend JAR + `ng serve`): login `admin/admin123`, dashboard renderizado, upload de `al_ativos.csv` (6 linhas → 1 inserido, 1 duplicado, 3 inválidos), registros exibindo “Alpha Telecom Ltda”, dashboard com 1 registro/1 job e logout voltando para `/login`; também validado acesso via proxy para login/upload/dashboard/registros e 401 sem token. Critério de aceite atendido: operador não técnico consegue enviar CSV, acompanhar e baixar resultados pelo navegador.

## 9. Próximos Passos Imediatos

1. **[Feito]** Registrar este plano no repositório.
2. **[Feito — Fase 0]** Restaurar o `pom.xml` válido, config externa e Logback; legado copiado para `legacy/Main.java`.
3. **[Feito — Fase 1]** Quebrar o `Main` em serviços dedicados (`CnpjValidator`, `TelefoneNormalizer`, `OperadoraClassifier`, `CsvDelimiterDetector`, `CsvReaderService`/`CsvWriterService`, `DeduplicationService`, `ProcessamentoBatchService`, `MetricasProcessamento`) mantendo comportamento idêntico.
4. **[Feito — Fase 2]** Cobertura ≥80% via JaCoCo (83,1%), 133 testes verdes, regressão com dataset maior e casos-limite de encoding/delimitador.
5. **[Feito — Fase 3]** Núcleo extraído para módulo Maven reutilizável (`core/`) e aplicação **Spring Boot** criada (`backend/`): motor sob demanda + OpenAPI/Swagger + testes de integração MockMvc.
6. **[Feito — Fase 4]** Persistência com Spring Data JPA + Hibernate: entidades `ArquivoOrigem`, `ProcessamentoJob`, `EmpresaRegistro`, `DuplicidadeLog`; migrações Flyway (`V1__init.sql`); deduplicação persistente entre execuções; endpoints `/api/v1` de upload/processamento/consulta/export/dashboard; transações explícitas e rollback corrigidos (ver §8.5).
7. **[Feito — Fase 5]** Spring Security: JWT HS256 (access + refresh com rotação/revogação), BCrypt, seed de usuários via Flyway, `@PreAuthorize` ADMIN/USER, CORS e rate limiting no upload (ver §8.6).
8. **[Feito — Fase 6]** Frontend Angular 22 (`frontend/`): login, upload, processamentos, registros com paginação/filtro/export e dashboard usando `/api/v1`, JWT Bearer com refresh automático e guardas de rota (ver §8.7).
9. **[PRÓXIMO — Fase 7]** Documentação/observabilidade/entrega: Actuator/Micrometer, Docker Compose (PostgreSQL + backend + frontend), pipeline CI (Maven + Vitest/build) e configuração de deploy do build Angular.

## 8.3 Conclusão da Fase 3 (API REST Spring Boot)

- Reator Maven multi-módulo: raiz (`pom.xml` parent) → `core` (regras puras, CLI inalterado) + `backend` (Spring Boot 3.3 consumindo o core sem duplicação);
- `MotorClassificacaoService`: pipeline sob demanda (upload → classificação em memória), validação rígida de CNPJ (formato + DV) na API vs. paridade do CLI;
- Endpoints: `POST /api/classificacao` (multipart), `GET /api/cnpj/validar`, `GET /api/telefone/classificar`, `GET /api/dashboard/resumo`;
- Erros uniformes em JSON (`ApiErrorHandler` @RestControllerAdvice: 400/413/422), sanitização de nome de arquivo (anti path-traversal), limites de multipart 50MB;
- springdoc-openapi: spec em `/v3/api-docs`, Swagger UI em `/swagger-ui.html`;
- Testes de integração MockMvc cobrindo ciclo upload→classificação, UF inválida, não-CSV, validação de CNPJ e disponibilidade do OpenAPI; build verde (`mvn clean verify`).

## 8.4 Fase 4 em andamento (Persistência JPA/Hibernate + Flyway)

Plano técnico desta fase:
- `spring-boot-starter-data-jpa` + H2 (dev/test, arquivo persistente `./data/banco`) e driver PostgreSQL (prod, via profile/env);
- Flyway `V1__init.sql`: tabelas `arquivo_origem`, `processamento_job`, `empresa_registro` (cnpj UNIQUE), `duplicidade_log`; índices em `(operadora, uf)` e `cnpj`;
- Entities + repositories Spring Data (paginação nativa), batch insert (`hibernate.jdbc.batch_size=50`);
- Deduplicação **persistente**: antes de inserir, consulta `empresa_registro` por CNPJ — reprocessar o mesmo arquivo não duplica (critério de aceite da fase);
- Endpoints versionados `/api/v1` conforme tabela do §FASE 3: upload, processamentos (job assíncrono + status/métricas), registros (filtro paginado + export CSV do banco), dashboard (contagens reais do banco);
- Compat: endpoints legados da Fase 3 permanecem funcionando até a Fase 6 (frontend consumir só `/api/v1`).
