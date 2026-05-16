# Credit Risk Orchestration — Kestra, PostgreSQL & BigQuery

**Module 02 of the [DataTalksClub Data Engineering Zoomcamp](https://github.com/DataTalksClub/data-engineering-zoomcamp).**
A scheduled, idempotent, cloud-aware data pipeline that fills the BigQuery dataset [Module 01](../../01-docker-terraform/credit-pipeline/) left empty. 855,502 Lending Club loans land in BigQuery automatically, on schedule, across 24 monthly partitions — orchestrated with Kestra and grounded with an AI assistant that actually reads the docs.

📝 **Carry-forward story:** Module 01 ended at *infrastructure provisioned*. Module 02 picks up exactly there — turning a single ad-hoc load into a production-grade monthly pipeline with backfill, secrets management, and observability.

---

## The Business Problem

A credit risk team needs new loan data **monthly**, not "whenever the analyst remembers." Manual loads break the moment someone is on holiday; ad-hoc scripts don't survive a laptop reboot. Production credit work needs:

1. A **scheduled** monthly load that fires whether anyone is watching or not
2. **Idempotent** writes — re-running the same month never doubles a row
3. **Backfill** — when the orchestrator was down, the loader catches up automatically
4. **Secrets out of source control** — no service-account JSON in Git, ever
5. **A clear audit trail** — every load, every row count, every error visible in one UI

This module builds exactly that, on top of the GCP infrastructure Module 01 provisioned.

---

## Architecture

![System architecture — local Postgres ETL and cloud BigQuery ELT, orchestrated by Kestra](docs/images/architecture.png)

Two pipelines, one orchestrator: a **local ETL** path (Steps 6–7) that lands monthly loan files into Postgres for development, and a **cloud ELT** path (Steps 8–10) that uploads to GCS, registers a BigQuery external table, and MERGEs into the native `loan_applications` warehouse table. Both are driven by `{{ trigger.date }}` so the same flow handles the live monthly cron *and* a 24-month historical backfill. Kestra's UI sits across the top — Flows, Executions, KV Store, Secrets, and the Gemini-powered AI Copilot.

---

## Tech Stack

| Tool | Why |
|---|---|
| **Kestra v1.1** | Workflow orchestrator — flows in YAML, schedules + backfill out of the box, declarative secrets |
| **Docker Compose** | Four containers (loan Postgres, pgAdmin, Kestra Postgres, Kestra server) come up with one command |
| **PostgreSQL 18** | Local staging + production-like MERGE pattern before going to the cloud |
| **pgAdmin 4** | Browse the loan database without touching the CLI |
| **DuckDB (in-flow)** | Zero-install, in-process SQL for the "getting started" demo of Step 4 |
| **Google Cloud Storage** | Cloud landing zone — partitioned `loans/YYYY/MM/loans_YYYY-MM.csv.gz` keys |
| **BigQuery** | Warehouse — `credit_risk_data.loan_applications`, 24 monthly partitions, 855k rows |
| **Kestra KV Store + Secrets** | Project ID / bucket name in KV, service-account JSON as a base64 `SECRET_*` env var |
| **Gemini 2.5 Flash** | Kestra's AI Copilot for flow drafting, plus two demo flows comparing RAG vs no-RAG answers |
| **uv** | Reproducible Python env for the monthly-file splitter script |

---

## Dataset

Same [Lending Club Loan Dataset](https://www.kaggle.com/datasets/wordsforthewise/lending-club) as Module 01, but pre-split into **24 gzipped monthly CSVs** so the orchestrator has something to schedule against:

```
data/loans_2015-01.csv.gz   (~36k loans)
data/loans_2015-02.csv.gz   (~32k loans)
...
data/loans_2016-12.csv.gz   (~34k loans)
                            ─────────────
                            855,502 total
```

The splitter (`scripts/split_lending_club_monthly.py`) groups the Module 01 CSV by `issue_d` and writes one file per month. Each file lands in the same `data/` directory, mounted into the Kestra container.

---

## How to Run It

### Prerequisites
- Docker Desktop
- The 24 monthly CSVs in `data/` (run `scripts/split_lending_club_monthly.py` once with `uv` to produce them from the Module 01 CSV)
- A GCP project with a service account JSON key (Storage Admin + BigQuery Admin)
- A [Gemini API key](https://aistudio.google.com/app/apikey) (free tier is enough for Step 11)

### 1. Configure environment variables

```bash
cp .env.example .env
# edit .env — passwords, base64-encoded SECRET_GCP_CREDS, GEMINI_API_KEY, SECRET_GEMINI_API_KEY
```

The `SECRET_*` values must be **base64-encoded** — Kestra decodes them on use. To encode a plain string:

```bash
printf '%s' 'AIzaSy...your-key...' | base64
```

`.env` stays gitignored. Only `.env.example` (with placeholders) is committed.

### 2. Start the four containers

```bash
docker compose up -d
docker compose ps   # confirm postgres, pgadmin, kestra_postgres, kestra are Up
```

![docker compose ps](docs/images/01-docker-compose-running.png)

### 3. Open the UIs

| URL | What it is |
|---|---|
| http://localhost:8080 | Kestra — the orchestrator |
| http://localhost:8081 | pgAdmin — browse the loan database |

First-time visit to Kestra asks for an admin signup. Save those credentials in your password manager.

### 4. Load the 11 flows

In Kestra UI → **Flows** → **Create**, paste each YAML from `flows/`. They register under the `zoomcamp.credit` namespace:

| Flow | Step | What it does |
|---|---|---|
| `01_hello_world.yaml` | 2 | Demonstrates all 9 Kestra concepts (inputs, vars, plugin defaults, concurrency, retries, etc.) |
| `02_python.yaml` | 3 | Runs Python inside a flow, surfaces values via `Kestra.outputs()` |
| `03_getting_started.yaml` | 4 | DuckDB summary of the Module 01 CSV — credit-risk-by-grade for Jan 2015 |
| `04_postgres_loans.yaml` | 6 | Full ETL: stage → COPY → MERGE one month into local Postgres |
| `05_postgres_loans_scheduled.yaml` | 7 | Same ETL, but driven by `{{ trigger.date }}` for schedule + backfill |
| `06_gcp_kv.yaml` | 8 | Persist project ID, bucket name, dataset, location into Kestra's KV store |
| `07_gcp_setup.yaml` | 8 | Self-provision the GCS bucket + BigQuery dataset from a flow |
| `08_gcp_loans.yaml` | 9 | Cloud ELT: GCS upload → external table → MERGE into native `loan_applications` |
| `09_gcp_loans_scheduled.yaml` | 10 | Schedule + 24-month backfill against BigQuery |
| `10_chat_without_rag.yaml` | 11 | Ask Gemini about Kestra 1.1 *without* doc context — vague answer |
| `11_chat_with_rag.yaml` | 11 | Same question *with* live changelog grounding — specific, accurate answer |

### 5. The headline run — backfill 24 months into BigQuery

After loading `09_gcp_loans_scheduled.yaml`:

1. Flow → **Triggers** tab → click **Backfill executions** on `monthly_1st_9am_cloud`
2. Start `2015-01-01`, End `2017-01-01`, Execute
3. 24 executions queue up and run; each MERGEs ~35k loans

![Kestra backfill executions](docs/images/02-kestra-backfill-executions.png)

### 6. Verify in BigQuery

```sql
SELECT COUNT(*) AS total_loans,
       COUNT(DISTINCT CONCAT(load_year, '-', load_month)) AS months_loaded
FROM `<your-gcp-project-id>.credit_risk_data.loan_applications`;
-- 855502  |  24
```

![BigQuery row count](docs/images/03-bigquery-row-count.png)

### 7. Try the AI flows

Run `chat_without_rag` and `chat_with_rag` from the Flows list. Compare the `log_response` outputs — the RAG one cites real v1.1.0 PR numbers and component names; the no-RAG one hallucinates.

![RAG vs no-RAG comparison](docs/images/04-rag-comparison.png)

### 8. Clean up

```bash
docker compose down       # stop containers, keep data
docker compose down -v    # ⚠ stop and wipe all data
```

---

## Project Structure

```
credit-orchestration/
├── docker-compose.yml                     # 4 services: pgdatabase, pgadmin, kestra_postgres, kestra
├── .env.example                           # copy to .env and edit
├── pyproject.toml                         # uv project for the splitter script
├── uv.lock                                # pinned versions
├── data/                                  # 24 monthly gzipped CSVs (gitignored)
├── scripts/
│   └── split_lending_club_monthly.py      # one-time: split Module 01 CSV into 24 files
├── flows/
│   ├── 01_hello_world.yaml                # Step 2 — Kestra concepts
│   ├── 02_python.yaml                     # Step 3 — Python inside a flow
│   ├── 03_getting_started.yaml            # Step 4 — DuckDB ETL preview
│   ├── 04_postgres_loans.yaml             # Step 6 — local ETL (manual input month)
│   ├── 05_postgres_loans_scheduled.yaml   # Step 7 — local ETL (scheduled + backfill)
│   ├── 06_gcp_kv.yaml                     # Step 8 — KV store setup
│   ├── 07_gcp_setup.yaml                  # Step 8 — self-provision GCS + BQ
│   ├── 08_gcp_loans.yaml                  # Step 9 — cloud ELT (manual input month)
│   ├── 09_gcp_loans_scheduled.yaml        # Step 10 — cloud ELT (scheduled + backfill)
│   ├── 10_chat_without_rag.yaml           # Step 11 — Gemini, no grounding
│   └── 11_chat_with_rag.yaml              # Step 11 — Gemini, grounded on v1.1.0 release notes
├── docs/images/                           # portfolio screenshots
├── LICENSE
└── README.md
```

---

## How This Maps to Real Credit Risk Work

| In this project | In a real risk team |
|---|---|
| Monthly Lending Club CSVs | Monthly partner data drops from lending platforms |
| Kestra schedule (1st of month, 9am UTC) | Production orchestrator (Kestra / Airflow / Prefect) firing the monthly batch |
| Staging table + MERGE on `id` | Idempotent ETL — re-runs and backfills never duplicate loans |
| Backfill 24 months from the UI | Catching up after orchestrator downtime or onboarding a new lending partner |
| Two separate Postgres databases | Production isolation between *data* and *orchestrator state* |
| GCS bucket as the data lake | Raw landing zone — required for compliance, replay, and audit |
| BigQuery `credit_risk_data.loan_applications` | The warehouse table risk models, governance, and regulators query against |
| Kestra Secrets for GCP creds | Vault / Secrets Manager / KMS in production |
| AI Copilot for flow drafting | Real teams use Copilot / Cursor for first-draft pipeline code |
| RAG over Kestra changelog | Internal docs RAG — grounding an LLM in your team's actual runbooks |

---

## Deploying to GCP — The Production Path

> This module runs locally on Docker. For the portfolio I've documented the **deploy plan** rather than running it long-term, since a live VM has ongoing cost and the maintenance value isn't worth it for a single project. The plan below is what I'd execute if this were a real production handover.

### Why move off the laptop

| Concern | On my laptop | On a public VM |
|---|---|---|
| **Access** | only me, on `localhost` | anyone with the IP — basic auth becomes mandatory |
| **Schedules** | only fire while my laptop is on | fire 24/7 — real cron, real cost implications |
| **Flows source** | local files via bind mount | Git is the source of truth; the VM syncs from it |
| **Secrets** | `.env` on disk | VM env vars or Secret Manager — **never** committed |
| **Cost** | free | ~$25/month if always-on, ~$0 if stopped between demos |

### Phase 1 — Harden the local config first

Before any cloud move:

1. **Enable basic auth** — flip `kestra.server.basicAuth.enabled` to `true` in `KESTRA_CONFIGURATION`, add `username` and `password` properties. Otherwise the moment the VM has a public IP, anyone can run my flows.
2. **Audit `.gitignore`** — `.env`, `*.json` service-account keys, `data/*.csv.gz` all stay out of Git.
3. **Verify every secret reference** — no hardcoded keys in any flow YAML; everything goes through `secret('NAME')` or `kv('NAME')`.

### Phase 2 — Provision the VM

```bash
# One-off VM, cheap-and-cheerful
gcloud compute instances create kestra-prod \
  --project=<your-gcp-project-id> \
  --zone=europe-west2-a \
  --machine-type=e2-medium \
  --image-family=debian-12 --image-project=debian-cloud \
  --boot-disk-size=30GB \
  --tags=kestra-http

# Open port 8080 to my IP only (replace 1.2.3.4 with the real one)
gcloud compute firewall-rules create kestra-allow-8080 \
  --network=default \
  --action=ALLOW --rules=tcp:8080 \
  --source-ranges=1.2.3.4/32 \
  --target-tags=kestra-http
```

`e2-medium` = 2 vCPU / 4 GB RAM. Plenty for one Kestra instance running this workload.

### Phase 3 — Install Docker + bring up the stack

```bash
gcloud compute ssh kestra-prod --zone=europe-west2-a

# On the VM:
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker $USER && newgrp docker

git clone https://github.com/dajuctech/<repo>.git
cd <repo>/DataTalksClub/02-workflow-orchestration/credit-orchestration

# Create .env *fresh* on the VM — never copy from the laptop.
# Generate new passwords; paste the SECRET_GCP_CREDS / SECRET_GEMINI_API_KEY base64 values.
nano .env

docker compose up -d
```

Kestra is now reachable at `http://<VM-IP>:8080`.

### Phase 4 — Git sync for flows (so I don't SSH in to edit YAMLs)

Two patterns:

**4a. Pull-based — Kestra's `SyncNamespaceFromGit`** *(recommended for learning)*

A flow inside Kestra runs every 5 minutes, pulls the repo, and re-imports flows into `zoomcamp.credit`. One YAML file commits once and the system is self-healing — every push to `main` is live within 5 minutes.

```yaml
id: sync_flows_from_git
namespace: zoomcamp.credit.system
tasks:
  - id: sync
    type: io.kestra.plugin.git.SyncNamespaceFromGit
    url: https://github.com/dajuctech/<repo>
    branch: main
    gitDirectory: DataTalksClub/02-workflow-orchestration/credit-orchestration/flows
    namespace: zoomcamp.credit
    dryRun: false
triggers:
  - id: every_5_min
    type: io.kestra.plugin.core.trigger.Schedule
    cron: "*/5 * * * *"
```

**4b. Push-based — GitHub Actions**

A workflow on every push to `main` calls Kestra's REST API (`POST /api/v1/flows`) with each YAML. Faster feedback than 4a, but adds CI complexity and a Kestra API token to manage in GHA Secrets.

For one developer, **4a wins**.

### Phase 5 — Cost guardrails

- **Stop the VM between demos:** `gcloud compute instances stop kestra-prod` — disk-only cost (~$1.50/month).
- **Disable live cron triggers** in the Kestra UI before stepping away, so the monthly BigQuery loads don't fire unattended.
- **Set a $10/month budget alert** on the GCP project (Billing → Budgets & alerts → Create budget).
- **Restrict the firewall rule to my home IP** — never `0.0.0.0/0`. Static IPs from a coffee-shop laptop are a footgun.

### What I'd add if this were a real production deploy

- **HTTPS via Caddy or nginx + Let's Encrypt** instead of plain HTTP on :8080
- **Postgres on Cloud SQL**, not the in-VM container — managed backups + HA
- **Kestra storage on GCS**, not local disk — survives VM rebuilds
- **Workload Identity** for the service account instead of a JSON key on disk
- **Monitoring** — Cloud Monitoring uptime check on `/health`, alerting policy on schedule failures

---

## What I Learned

By the end of this module I could:

- Distinguish a **flow / task / trigger** and explain when each one matters
- Write **idempotent** pipelines using staging + MERGE on a natural key (`id`)
- Pick **ETL vs ELT** based on where the compute should live — local Postgres pays per row processed, BigQuery scales horizontally and rewards "load first, transform later"
- Use `{{ trigger.date }}` correctly — it's the single line of magic that makes backfill work, and it crashes the scheduler if put in `inputs.defaults` (the "unify two flows" anti-pattern I burned an hour on)
- Keep secrets out of source control via Kestra's `SECRET_*` + base64 convention, plus `kv()` for non-sensitive config
- Build a working **RAG flow** end-to-end — fetch live docs, trim to a context window, inject as a system message, watch the LLM stop hallucinating
- Think in terms of **filling the empty dataset Module 01 provisioned** — pipelines as the connective tissue, not as the destination

### The 13 gotchas this build surfaced

These aren't in the docs. Captured in detail in the PRD (`PRD.md`, "Lessons Learned the Hard Way"):

1. Postgres 18 changed its volume path — mount `/var/lib/postgresql`, not `/var/lib/postgresql/data`
2. Kestra v1.1 shows a first-launch signup even with basicAuth disabled
3. `from kestra import Kestra` needs `pip install kestra` in `beforeCommands`
4. Task-level Docker volume mounts need `volume-enabled: true` + the env var
5. Spawned task containers aren't on Compose's network by default — set `networkMode`
6. Symlinks pointing outside the container don't resolve — copy the file
7. Secrets need both `SECRET_` prefix **and** base64 encoding
8. `Query` (singular) vs `Queries` (plural) have different output shapes and plugin-default inheritance
9. Module 01 already cleaned `int_rate` — don't strip `%` a second time
10. `uv init` silently hijacks projects into a parent workspace if a stray `pyproject.toml` exists in `~`
11. **Backfill End date is exclusive** — `2016-12-01` skips December 2016
12. Conditional `{% if %}` blocks in `variables:` don't re-render inside Log tasks
13. **plugin-ai 1.5.x changed the ChatCompletion schema** — the task lives at `completion.ChatCompletion` (not `chat.ChatCompletion`), `provider` is an object with `apiKey` / `modelName` (not a bare string), messages use `type: USER` (not `role: user`), and the output field is `textOutput` (not `output`). The course slides and most blog posts haven't caught up yet.

---

## Next Steps (Modules 3+)

This module fills the BigQuery dataset Module 01 provisioned. From here:

- **Module 3 — Data Warehouse:** model `loan_applications` with **dbt** on BigQuery — partition by `issue_d`, build risk-grade staging models, materialise marts
- **Module 4 — Analytics Engineering:** build credit-risk KPIs (DPD buckets, roll rates, vintage analysis) on top of the dbt models
- **Module 5+ — Streaming & Batch:** real-time loan-application ingestion, batch enrichment jobs against the warehouse

---

## Author

**Name:** Daniel Jude
**Programme:** DataTalksClub — Data Engineering Zoomcamp
**Module:** 02 — Workflow Orchestration
**Dataset:** Lending Club Loans 2015–2016 (continued from Module 01)
**GitHub:** https://github.com/dajuctech

---

## License

[MIT](LICENSE). Lending Club data is publicly available under [Kaggle's terms](https://www.kaggle.com/datasets/wordsforthewise/lending-club).
