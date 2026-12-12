# Calango Agro — Monitoramento Climático e Seguro Paramétrico (Prefect 3.7.6)

**Autor:** André Luís da Silva Lazarini  
**Disciplina:** Orquestração de Workflows — Atividade 03 (Prefect)

Pipeline distribuído no **Prefect 3.7.6** em Docker para coleta climática diária em municípios de Minas Gerais, validação cruzada entre duas fontes independentes (Open-Meteo e OpenWeatherMap) e cálculo automatizado de indenizações, alertas de estiagem e encaminhamentos para conferência manual.

---

## 1. Arquitetura da Solução

```
                      ┌─────────────────────────────────────┐
                      │         Prefect Server 3.7.6        │
                      │  UI :4200 · Scheduler · Automations │
                      └──────────────┬──────────────┬───────┘
                                     │              │
                     metadados /     │              │  dispara runs no
                     Secret Block    ▼              ▼  work pool process
                      ┌──────────────────┐   ┌───────────────────────────────┐
                      │   PostgreSQL 16  │   │  Work Pool: calango-agro-pool │
                      │ - db: prefect    │◄──┤  - prefect-worker-1 (Docker)  │
                      │ - db: calango_agro   │  - prefect-worker-2 (Docker)  │
                      └──────────────────┘   │  (código dos flows na imagem) │
                               ▲             └───────────┬───────────────────┘
                               │                         │
            ┌──────────────────┴─────────────────┐       │ HTTPS (Open-Meteo +
            │  Auditoria (schema auditoria)      │       │        OpenWeatherMap)
            │  - execucoes_coleta                │       ▼
            │  - coletas_historico               │   APIs Climáticas
            │  - coletas_municipios              │
            │  - decisoes_apolices               │
            └────────────────────────────────────┘
```

### Componentes
- **`postgres` (`postgres:16`)**: armazena os metadados do Prefect (banco `prefect`) e o banco de auditoria `calango_agro` (inicializado por [sql/init-db.sql](sql/init-db.sql)).
- **`prefect-server` (`prefecthq/prefect:3.7.6-python3.12`)**: API, UI (`http://localhost:4200`), Scheduler, Secret Blocks, Variables e motor de Automations.
- **`prefect-worker` ([Dockerfile](Dockerfile))**: containers baseados em `prefecthq/prefect:3.7.6-python3.12` contendo o código dos flows, `carteira.csv` e dependências em `/opt/prefect/app`. Conectam-se ao work pool `calango-agro-pool` (tipo `process`). Por padrão sobem **2 réplicas**, garantindo que `coleta` e `indenizacao` possam executar em containers distintos compartilhando apenas o PostgreSQL e metadados no Prefect Server.
- **Pipeline de Coleta (`flows/coleta.py:coleta_clima`)**:
  - Agendado diariamente às **06:00** com fuso **`America/Sao_Paulo`** (`Cron("0 6 * * *", timezone="America/Sao_Paulo")`).
  - Deduplica os municípios de `carteira.csv` (40 apólices → 20 municípios únicos).
  - Executa a captura de todos os municípios em paralelo via `.map(..., return_state=True)` com `retries=2`.
  - Consulta Open-Meteo (chuva acumulada nos 30 dias anteriores a hoje, previsão dos próximos 7 dias e temperatura atual) e OpenWeatherMap (`units=metric`, com chave obtida do Secret Block `openweathermap-api-key` dentro da task, sem expor URL ou credencial em parâmetros, logs ou tracebacks).
  - Marca como `suspeito` qualquer município com divergência térmica absoluta `> 3,0 °C`.
  - Se um município falha (≤ 20%), registra a falha e continua; se **> 20%** falharem, grava a tentativa em `auditoria.execucoes_coleta` / `auditoria.coletas_historico` e encerra o flow em estado `Failed`.
  - Quando bem-sucedida (`≤ 20%` falhas), grava o snapshot diário em `auditoria.coletas_municipios` e atualiza a Variable `calango_ultima_data_referencia` (10 caracteres, muito abaixo do limite de 5.000).
- **Pipeline de Indenização (`flows/indenizacao.py:calculo_indenizacao`)**:
  - Não possui agendamento próprio e não importa nem chama `flows/coleta.py`.
  - É disparado pela **Automation** `calango-disparar-indenizacao-apos-coleta` somente no evento `prefect.flow-run.Completed` do deployment `coleta-diaria`, recebendo apenas a `data_referencia`.
  - Lê `auditoria.coletas_municipios` no PostgreSQL e aplica as regras em `carteira.csv`:
    1. **Conferência manual** (sem indenização nem alerta): municípios `suspeito` ou `falha`.
    2. **Indenização**: `acumulado < limite` → `valor_segurado * fator`.
    3. **Alerta**: `limite <= acumulado <= 1,2 * limite` e `previsão_7d < 5 mm`.
    4. **Normal**: demais casos.
  - Grava todas as decisões por apólice e data em `auditoria.decisoes_apolices` e publica logs detalhados e Markdown Artifact.

---

## 2. Decisões Arquiteturais por Problema

| Problema da Situação Atual | Decisão Tomada | Porquê |
| :--- | :--- | :--- |
| **1. Não termina a tempo** (sequencial, meta de 400 municípios) | Deduplicação de municípios antes da coleta + paralelismo nativo do Prefect via `.map()` + réplicas escaláveis de workers no `work pool` (`docker-compose.workers.yml`). | Cada município é consultado uma única vez mesmo com múltiplas apólices, e as requisições ocorrem em paralelo sem threads manuais, reduzindo o tempo total de $O(N)$ para próximo de $O(1)$ lote e suportando crescimento da carteira. |
| **2. Um erro para tudo** (falha pontual interrompe o dia inteiro) | `@task(retries=2, retry_delay_seconds=5)` + `.map(..., return_state=True)` isolando falhas individuais + corte sistêmico apenas quando `falhas / total > 20%`. | Oscilações temporárias de rede são recuperadas automaticamente pelos retries; falhas pontuais não bloqueiam os demais municípios (suas apólices vão para conferência manual), mas falhas generalizadas (>20%, ex. chave inválida ou API fora) abortam o flow para não disparar indenizações inválidas. |
| **3. Dados perdidos** (notebook desligado) | Infraestrutura containerizada em Docker (`postgres`, `prefect-server`, `prefect-worker`) com `restart: unless-stopped` e `Cron("0 6 * * *", timezone="America/Sao_Paulo")`. | Remove dependência de máquina pessoal e garante execução diária pontual ancorada no horário oficial de Brasília/São Paulo, independentemente do fuso do servidor. |
| **4. Pagamento indevido** (estação defeituosa pagou 0 mm sem conferência) | Validação cruzada de temperatura atual entre Open-Meteo e OpenWeatherMap (`|T_OM - T_OWM| > 3,0 °C` → `suspeito`) + recusa explícita de `precipitation_sum` nulo + regra prioritária de `conferencia_manual`. | Divergência térmica relevante ou falha de coleta bloqueia automaticamente o pagamento e o alerta, evitando desembolsos indevidos por sensor defeituoso. |
| **5. Sem prova** (contestação sem registro histórico) | Persistência relacional diária no PostgreSQL (`auditoria.execucoes_coleta`, `auditoria.coletas_historico`, `auditoria.coletas_municipios` e `auditoria.decisoes_apolices`) indexada por `data_referencia`, além de `flow_run_id` e `worker_hostname`. | Permite auditar a qualquer momento exatamente quais medições climáticas de cada fonte embasaram a decisão de cada apólice em qualquer data, acessível a qualquer container worker e livre do limite de 5.000 caracteres das Variables do Prefect. |
| **6. Chave exposta** (API key hardcoded no código e e-mail) | Chave armazenada criptografada no **Secret Block** (`openweathermap-api-key`), lida apenas dentro da task (sem passar como argumento/retorno de task), e tratamento manual de erro HTTP/rede com `raise ... from None` e sanitização de `appid=`. | Impede exposição no repositório Git, nas abas de parâmetros/logs da UI do Prefect e nas mensagens de erro padrão do `requests.raise_for_status()` (que incluem a URL completa com a chave). |

---

## 3. Como Subir o Ambiente e Executar

### Pré-requisitos
- Docker e Docker Compose
- Uma API key válida do [OpenWeatherMap](https://openweathermap.org/current) (nunca salve a chave em arquivos versionados).

### Passo 1 — Subir servidor, PostgreSQL e workers
```bash
# Sobe Postgres, Prefect Server (porta 4200) e 2 workers com o código na imagem
docker compose up -d --build
```

Para escalar para 4 workers (preparado para crescimento da carteira até 400 municípios):
```bash
docker compose -f docker-compose.yml -f docker-compose.workers.yml up -d --build
```

Verifique os containers em execução:
```bash
docker compose ps
```

### Passo 2 — Criar Secret Block, Deployments e Automation
Informe a API key somente via variável de ambiente na hora do deploy (ou cadastre diretamente na UI do Prefect em **Blocks → Secret → `openweathermap-api-key`**):
```bash
OPENWEATHERMAP_API_KEY="sua-chave-aqui" ./scripts/deploy.sh
```

Esse script realiza de forma idempotente:
1. Criação do work pool `calango-agro-pool` (tipo `process`).
2. Gravação do Secret Block `openweathermap-api-key` (mascarado na UI e criptografado no Postgres).
3. Deploy de `coleta-clima/coleta-diaria` com agendamento `0 6 * * *` em `America/Sao_Paulo`.
4. Deploy de `calculo-indenizacao/calculo-indenizacao` sem agendamento próprio.
5. Criação da Automation `calango-disparar-indenizacao-apos-coleta` ligada ao evento `prefect.flow-run.Completed` de `coleta-diaria`.

### Passo 3 — Acompanhar e Executar
- **UI do Prefect:** [http://localhost:4200](http://localhost:4200)
- **Disparo manual da coleta** (via UI em *Deployments → coleta-diaria → Run*, ou CLI):
```bash
docker compose exec -T --index 1 prefect-worker prefect deployment run "coleta-clima/coleta-diaria"
```
- **Inspecionar auditoria no PostgreSQL:**
```bash
docker compose exec postgres psql -U prefect -d calango_agro -c "SELECT * FROM auditoria.vw_resumo_diario;"
docker compose exec postgres psql -U prefect -d calango_agro -c "SELECT data_referencia, apolice, municipio, decisao, valor_indenizacao, status_coleta FROM auditoria.decisoes_apolices ORDER BY apolice LIMIT 20;"
```

### Passo 4 — Rodar Testes Unitários
```bash
docker compose exec -T --index 1 prefect-worker pytest -v
```
