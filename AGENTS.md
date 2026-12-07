# AGENTS.md — MediCitas API

ASP.NET Core 8 REST service with PostgreSQL, Redis and Keycloak, orchestrated by Docker Compose. Docs are in Spanish (`README.md`, `docs/DISENO.md`, `docs/INFORME_PRUEBAS.md`, `docs/OLAP.md`) and are the primary design reference.

## Commands

- Run `cp .env.example .env` before any compose command: `${VAR:?}` placeholders (`APP_DB_PASSWORD`, `K6_WRITER/READER_PASSWORD`, `MED_ADMIN_CLIENT_SECRET`, etc.) make compose fail without it. `.env` and `k8s/overlays/local/secrets.env` are gitignored.
- Start the stack: `docker compose up -d --build`. Verify with `docker compose ps`, `curl localhost:8080/health` (liveness, no DB) and `/ready` (DB + Redis; 503 if unavailable).
- Run **all tests**: `./scripts/test.sh` or `powershell -File scripts/test.ps1`. It starts the base services first, runs the initial OLAP DAG load, then waits for Superset and runs `docker compose -f docker-compose.yml -f docker-compose.tests.yml --profile tests run --build --rm tests` and `olap-tests`. The `tests` and `olap-tests` services are profile-gated and defined in the second compose file; the bare `docker compose run --rm tests` is incomplete.
- With .NET 8 locally: `dotnet test Project_MediCitas_API.Tests/Project_MediCitas_API.Tests.csproj` (integration tests need the stack up). Unit-only: `--filter "FullyQualifiedName~Unit"`. Single test: `--filter "FullyQualifiedName~RF17_RolInadecuado..."`. Integration tests share the xUnit collection `Medical` with `DisableParallelization = true` — do not assume they can run in parallel.
- No CI workflows, linter, formatter or `opencode.json` exist here; don't invent ones. `docs/INFORME_PRUEBAS.md` maps tests to RF1–RF21 / I1–I8 and E2-1–E2-12 / CA1–CA8 / R7; update it when adding tests.

## Structure and non-obvious wiring

- The solution is `Project_MediCitas_API/Project_MediCitas_API.sln`, inside the app project folder, not at the repo root.
- `Project_MediCitas_API/MediCitas/Sql/001-schema.sql` and `002-seed.sql` are **embedded resources** (see `.csproj`), not EF migrations. SQL changes require rebuilding the image.
- `scripts/api-entrypoint.sh` runs `dotnet Project_MediCitas_API.dll --initialize-only`, which applies the embedded SQL **only if `public.clinica` is missing**, then creates/grants the `medicitas_app` role. Existing volumes get no schema migration; reset with `docker compose down -v` (which also deletes data). `INITIALIZE_DATABASE=false` skips init; the app DB user must differ from the bootstrap user.
- Business operations go through PostgreSQL stored procedures `SP_*` (`In`/`Out` params, `OutCursor` for reads). Each request sets `SET LOCAL ROLE` and `set_config('app.id_clinica', ..., true)` inside the transaction; RLS hides all rows without that context. Tenant tables use composite PKs `(id_clinica, id)` and deliberately repeat `id_clinica` to avoid joins.
- `Program.cs` middleware maps PostgreSQL SQLSTATEs to HTTP (`23P01`/`23505` → 409, `42501` → 403, `P0001` → 409, `40P01`/`40001`/`55P03` → 409, `23503`/`P0002` → 400). Add mappings there when introducing new constraint/error types.
- Auth is validation-only: JWTs are checked against Keycloak realm `medicitas` (`keycloak/realm-export.json`, imported via `--import-realm`); `Auth/KeycloakClaimsTransformation.cs` maps `realm_access.roles`, and `SP_ResolverIdentidad` resolves the user/clinic from `sub`. There is no local login.

## Operational notes

- Integration tests hit the running API/Keycloak/DB and assume seeded IDs (clinics 1/2, professional 1, patient 1, service 1) and the `MED_TEST_PASSWORD` users — don't run them against a database you care about.
- Compose host ports: API 8080, Keycloak 8081, PostgreSQL 5432; services reach each other by name (`bd`, `redis`, `auth`). `docker compose down` preserves `postgres_data`; `-v` deletes it.
- Kubernetes is a separate path: `scripts/k8s-up.sh` (kind cluster `medicitas-api`, `kubectl apply -k k8s/overlays/local`, API at `localhost:8081` via NodePort, auto-creates `secrets.env` from the example) and `scripts/k8s-test.sh` (builds/loads the tests image and runs a Job). PowerShell equivalents exist; both require kind/kubectl and Docker.
