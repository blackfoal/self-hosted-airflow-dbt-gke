# Self-Hosted Airflow + dbt on GKE — Reference Architecture

A production-grade, self-hosted data platform that replaces a managed dbt/orchestration runtime with infrastructure a small data team can own end to end: **Apache Airflow on Google Kubernetes Engine (GKE)**, **dbt running as ephemeral Kubernetes pods against BigQuery**, **Terraform** for all infrastructure, and **GitHub Actions** for CI/CD — for roughly **$58–160/month**.

This repository is a **sanitized reference architecture** based on a platform I designed and ran in production. All organization-specific identifiers (project IDs, service accounts, domains, IPs, emails, dataset names) have been replaced with placeholders. It documents *how* the system is built and *why* each decision was made — not any single company's deployment.

> **Placeholders used throughout**
> `<DATA_PROJECT>` — GCP project for infrastructure (GKE, Cloud SQL, Artifact Registry)
> `<ANALYTICS_PROJECT>` — GCP project for BigQuery datasets
> `<REGION>` — GCP region (examples use `europe-west3`)
> `<DOMAIN>` — public hostname for the Airflow UI (e.g. `airflow.example.com`)
> `<ORG>` — GitHub organization (repos: `<ORG>/dbt-bigquery`, `<ORG>/data-airflow`)
> `<STATIC_IP>` — reserved global IP for the load balancer

---

## What this demonstrates

- Running **Airflow 3** on GKE without a managed service, at a fraction of managed-runtime cost.
- A **two-repository split** (models vs. infrastructure) so a dbt change and a pipeline change deploy independently.
- A **zero-key-file security model** using Workload Identity and Workload Identity Federation (OIDC).
- A **config-driven pipeline framework** where a new pipeline is a single JSON file, not custom DAG code.
- End-to-end **CI/CD** with path-filtered deploys, automatic rollback, and least-privilege service accounts per workflow.

---

## Architecture overview

```txt
┌─────────────────────────────────────────────────────────────────────┐
│                     GCP Project: <DATA_PROJECT>                      │
│                                                                      │
│  ┌───────────────────────────────────────────────────────────────┐  │
│  │                 GKE Cluster: airflow-cluster                  │  │
│  │                 Zone: <REGION>-a                              │  │
│  │                 Nodes: 1–3x e2-standard-2 (autoscaling)       │  │
│  │                                                               │  │
│  │  Namespace: airflow                                           │  │
│  │  ┌───────────┐ ┌───────────┐ ┌───────────┐ ┌───────────┐      │  │
│  │  │ Scheduler │ │ API Server│ │    DAG    │ │ Triggerer │      │  │
│  │  │ + git-sync│ │ (Web UI)  │ │ Processor │ │           │      │  │
│  │  └─────┬─────┘ └─────┬─────┘ └─────┬─────┘ └─────┬─────┘      │  │
│  │        └─────────────┴──────┬──────┴─────────────┘            │  │
│  │  ┌──────────────────────┐   │   Workload Identity             │  │
│  │  │  dbt Runner Pods     │   │   (K8s SA → GCP SA)             │  │
│  │  │  (KubernetesPodOp)   │   │                                 │  │
│  │  │  Pre-built image     │   │                                 │  │
│  │  └──────────────────────┘   │                                 │  │
│  └──────────────────────────┬──┴──────────────────────────────── ┘  │
│  ┌────────────────┐ ┌───────┴────────┐ ┌──────────────────┐         │
│  │   Cloud SQL    │ │  GCP Service   │ │   GCS Bucket     │         │
│  │   PostgreSQL   │ │  Account       │ │   (task logs)    │         │
│  │   (private IP) │ │  airflow-sa    │ │                  │         │
│  └────────────────┘ └───────┬────────┘ └──────────────────┘         │
│  ┌────────────────┐         │          ┌──────────────────────────┐ │
│  │ Artifact Reg.  │         │          │  Fivetran / Datastream   │ │
│  │ (airflow+dbt)  │         │          │  (landing data)          │ │
│  └────────────────┘         │          └──────────────────────────┘ │
└─────────────────────────────┼────────────────────────────────────── ┘
                              │ Cross-project IAM
                              ▼
┌─────────────────────────────────────────────────────────────────────┐
│                   GCP Project: <ANALYTICS_PROJECT>                   │
│   BigQuery datasets: staging, refinement, core, mart, ...            │
└─────────────────────────────────────────────────────────────────────┘
```

**The core idea:** Airflow schedules work; dbt and containerized script jobs do the work. dbt does **not** run inside the scheduler — each dbt task launches a dedicated Kubernetes pod from a pre-built image, so a model change never requires an Airflow rollout.

---

## Infrastructure

| Resource | Choice | Notes |
| --- | --- | --- |
| GKE cluster | Zonal Standard, `<REGION>-a` | Free cluster management fee |
| Node pool | `e2-standard-2` (2 vCPU, 8 GB), autoscaling 1–3 | Scales up only when pods are pending |
| Metadata DB | Cloud SQL PostgreSQL, `db-f1-micro`, private IP | No public IP |
| Logs | GCS bucket | Remote Airflow task logs |
| Images | Artifact Registry | Airflow image + dbt runner image |
| Executor | `LocalExecutor` | Celery/Redis/Flower disabled — not needed at this scale |

All infrastructure is defined in Terraform (GKE, networking, IAM, load balancer, managed SSL).

---

## Security model (zero key files)

Credentials-free by design. **No JSON service-account keys exist anywhere in the system.**

- **In-cluster → GCP:** each Kubernetes Service Account (KSA) impersonates a GCP Service Account (GSA) via **Workload Identity**. Pods get GCP tokens transparently.
- **CI → GCP:** GitHub Actions authenticates via **Workload Identity Federation (OIDC)** to a shared pool, then assumes the least-privilege account that matches its blast radius (`dbt-ci`, `dbt-cd`, `airflow-cd`, `airflow-tf-plan`, `airflow-tf-apply`, …).
- **Git → cluster:** the DAG git-sync sidecar uses a read-only Ed25519 deploy key stored as a Kubernetes Secret.
- **Secrets & connections:** read from Secret Manager at runtime; nothing sensitive is baked into images or committed to git.

### UI access: Cloudflare + Load Balancer + IAP

```txt
User → Cloudflare (DDoS + proxy) → Google HTTPS LB → Identity-Aware Proxy → Airflow
```

- IAP is enforced at Google's infrastructure level, before any request reaches Airflow.
- The OAuth consent screen is org-internal, so only approved accounts can even attempt login.
- Cloud SQL has private IP only; the UI is the sole public surface, and it sits behind IAP.
- No VPN required.

---

## The two-repository split

The platform is split because the artifacts have different lifetimes.

| | `<ORG>/dbt-bigquery` | `<ORG>/data-airflow` |
| --- | --- | --- |
| Owns | dbt models & tests, dbt runner image, script images, Metabase docs/permissions | DAG code, pipeline specs, Airflow image, Grafana, Terraform, Cloud Run jobs |
| Production trigger | Push to `main` | Push to `main` (Terraform waits for a human approval) |
| Merging models | Selective `dbt build`, then a new `dbt-project:latest` image | Nothing — the next dbt task pulls the new image |
| Merging DAGs | Nothing | git-sync reads `dags/` from `main` within ~60s; no image rebuild |

A change stays in the repo that owns the artifact; the other repo changes only when the **contract** between them changes (a new job, a new schedule, a pinned image).

---

## CI/CD

**Design principles**

- **Path filters, so a merge deploys only what it touched.** A pipeline-spec edit must not rebuild the Airflow image; a dashboard edit must not `helm upgrade` Airflow; a model edit must not apply Terraform.
- **git-sync for DAGs, immutable images for everything that runs.** Code that only changes the task graph is read from `main`; code that changes a runtime is an immutable build in Artifact Registry.
- **Cheap checks on every push, paid checks on purpose.** Compiling dbt and parsing DAGs runs continuously; `dbt build` (which scans BigQuery) runs on demand, once a PR is ready.
- **Automatic rollback.** A failed Helm upgrade records the previous revision and rolls back after a smoke test.
- **Least privilege.** Each workflow assumes its own service account; PR plans are read-only and cannot take the Terraform state lock.

**dbt flow:** PR compile (free) → manual `dbt build` into a throwaway per-PR dataset → merge → production build with `--defer` to previous state → push `dbt-project:<sha>` and `:latest`. State (`manifest.json`) lives in GCS, and selection uses `state:modified` so only changed models and their downstream rebuild.

**Airflow flow:** PR lints Python, validates pipeline specs, parses every DAG, and build-tests the Dockerfile → merge → DAGs appear via git-sync; images, Grafana, and Terraform deploy only when their own path filters match.

---

## Config-driven pipelines

A new pipeline is **one JSON file** in `dags/pipeline_specs/`, not custom DAG code. A factory reads each spec and builds a DAG.

```json
{
  "dag_id": "customers_daily",
  "schedule": "0 4 * * *",
  "steps": [
    { "task_id": "sync_source", "type": "fivetran_sync", "connector_id": "<CONNECTOR_ID>" },
    { "task_id": "run_models", "type": "dbt", "dbt_commands": ["build --select tag:customers"] },
    { "task_id": "activate", "type": "hightouch_sync", "sync_id": 12345 }
  ]
}
```

Supported step types include `fivetran_sync`, `dbt` (Kubernetes pod or bash), `hightouch_sync`, `cloud_run_job`, `http_request` (authenticated with an ID token), `appcues_sync`, and DAG-to-DAG triggers. Steps run in order by default, with an optional `depends_on` for explicit dependencies, and support `${ ds }` / `${ yesterday }`-style template expressions.

dbt tasks post **structured Slack notifications** parsed from `run_results.json`, and a separate Airflow callback reports infrastructure failures (image pull, OOM, etc.) without duplicating messages.

---

## Cost

Estimated **~$100–150/month**, dominated by compute and scaling with actual usage:

| Resource | Spec | Est. monthly |
| --- | --- | --- |
| GKE management | Zonal Standard | Free |
| Compute nodes | 1–3× `e2-standard-2`, autoscaling | ~$49–147 |
| Cloud SQL | `db-f1-micro`, 10 GB SSD | ~$9 |
| GCS / Artifact Registry / egress | minimal | < $3 |
| Static IP / Load Balancer / IAP / managed SSL | — | Free in use |

BigQuery is billed separately on query volume. At steady state the cluster sits at one node (~$49/mo) and only adds nodes when dbt runs queue work.

---

## Stack

`Apache Airflow` · `dbt` · `BigQuery` · `Kubernetes (GKE)` · `Terraform` · `Docker` · `GitHub Actions` · `Google Cloud` · `Fivetran` · `Metabase` · `Python` · `SQL`

