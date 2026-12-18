# Team split and day plan

Everyone is scored individually, both at the design presentation and at the final demo. So each member owns **one visible slice**:
- their own code files,
- their own tests,
- their own commits, and
- their own part of the presentation and demo.

On top of that, everyone must be able to explain the whole flow in 60 seconds (see "Shared knowledge" below).

## Ownership (5 members)

| Member | Area | Owns (code) | Owns (tests) | User stories | Presents |
|---|---|---|---|---|---|
| **M1** | **Ingestion and events** | `scripts/make_batches.py`, `src/chronos/dispatch.py`, `lambda_fn/handler.py`, `infra/terraform/messaging.tf` | `tests/test_dispatch.py` | US-01, 02, 03 | Architecture slide; demo of Batch 1 upload and the DLQ |
| **M2** | **Data quality** | `src/chronos/validate.py`, `src/chronos/config.py` (rules), the quarantine part of `pipeline.py` | `tests/test_validate.py` | US-04 | Data-quality rules slide; quarantine demo |
| **M3** | **Silver layer and idempotency** | `src/chronos/silver.py`, `src/chronos/storage.py` | `tests/test_silver.py` | US-05, 06, 14 | Idempotency slide; replay demo |
| **M4** | **Gold reconciliation and KPIs** | `src/chronos/gold.py`, `sql/athena/*.sql`, `sql/common/*` | `tests/test_gold.py` | US-07, 08, 09, 10 | Reconciliation logic slide; Batch 1 → 2 transition demo |
| **M5** | **Platform: IaC, security, cost, observability** | `infra/terraform/{main,variables,s3,lambda,iam,catalog,outputs}.tf`, `src/chronos/obs.py`, `scripts/aws_demo.py` | `tests/test_lambda_aws.py` | US-11, 12, 13, 15 | Trade-offs and cost slide; pruning demo and IaC/IAM walkthrough |

**With 4 members:** M5's work is split between the others:
- **M1** takes `obs.py` and the CloudWatch alarms.
- **M4** takes `catalog.tf` and the pruning demo.
- **M3** takes `iam.tf`, `s3.tf` and the lifecycle rule. Storage and access stay together.

Record the names in `.github/CODEOWNERS` and in the README "Team" table.

## Shared knowledge (everyone must be able to answer these)
1. Draw the flow: S3 `bronze/` → EventBridge → SQS FIFO (with a DLQ) → Lambda → `quarantine/` / `silver/` / `gold/` → Glue → Athena.
2. Why the payment and item sums are pre-aggregated *before* the join: to avoid double-counting when an order has several items and several payments.
3. Why a replay is safe: rows are deduplicated by key, and each partition is rewritten as one deterministic file.
4. What happens to a bad row (quarantine) and to a bad file (DLQ).
5. How an UNPAID order becomes MATCHED: the late payment lands in silver, its month is recomputed, and the old status is kept in `previous_reconciliation_status`.

## Git workflow
- One public repo. `main` is always demo-able.
- One branch per member: `feat/m1-ingestion`, `feat/m2-quality`, `feat/m3-silver`, `feat/m4-gold`, `feat/m5-platform`.
- Merge through small PRs. Each PR is reviewed by one other member, which is visible collaboration.
- Commit messages follow Conventional Commits with the story ID, for example `feat(silver): idempotent partition upsert [US-05]`.
- **Each member commits their own work from their own GitHub account.** The panel looks at the history to judge individual ownership.

## Hour-by-hour plan

| Time | Phase | What happens | Git checkpoint |
|---|---|---|---|
| 09:00–09:45 | Check-in, squads | Agree roles using the table above. Everyone confirms that Python, Terraform and the AWS CLI work. | **M5:** create the public repo and add the members |
| 09:45–10:00 | Briefing | Listen for anything that differs from the practice PS: cloud provider, dataset, rules. Write down the questions to ask the panel. | – |
| 10:00–10:20 | Design | Whiteboard the architecture, agree the user stories, and pick the cloud (see the provider mapping in PANEL_QA.md). | – |
| 10:20–10:50 | Plan + scaffold | Each owner writes their slide (one slide each, see DESIGN_PRESENTATION.md). **M5** pushes the repo skeleton: folders, README outline, `requirements.txt`, CODEOWNERS. | **C0 (10:45):** `chore: scaffold repo, user stories, ownership` |
| 10:50–11:00 | Rehearse | Run through the design presentation once at 12 minutes. | – |
| 11:00–12:00 | **Design presentation** (in your slot) + build starts | Present, then note the feedback in `docs/FEEDBACK.md`. Members who are not presenting start building. | **C1 (12:00):** `make_batches.py` + `validate.py` + their tests pass locally |
| 12:00–13:00 | Build: local pipeline (working lunch) | M3 builds silver, M4 builds gold, M1 builds dispatch, M5 writes Terraform. Run `make local-demo` on the full Olist data as soon as M3 and M4 merge. | **C2 (13:00):** local end-to-end run gives the Batch 1 → 2 numbers; `pytest` is green |
| 13:00–14:00 | Build: cloud | M5 runs `terraform apply`. M1 checks that the events → SQS → Lambda path works with one small file, then Batch 1. | **C3 (14:00):** Batch 1 processed in AWS; Athena status counts work |
| 14:00–15:00 | Build: proofs | Batch 2 → transition (M4), replay (M3), quarantine (M2), DLQ (M1), pruning and the CloudWatch metrics (M5). Take a screenshot of every proof, as a backup. | **C4 (15:00):** all 5 demo proofs work in the cloud; screenshots in `docs/evidence/` |
| 15:00–15:30 | Harden | Edge cases from the panel's feedback. README final pass. Each member re-reads their own code so they can explain every line. | **C5 (15:30):** `docs: final README, demo script` — **feature freeze** |
| 15:30–16:00 | Rehearse | Two full timed run-throughs of DEMO_SCRIPT.md. Reset the cloud state to the beginning of the demo (see the demo script). | **C6 (16:00):** tag `v1.0-demo` |
| 16:00–~18:00 | **Demo and review** (20 min) | Follow DEMO_SCRIPT.md. | – |

### Fallback rules (decide these now, not at 15:45)
- If the cloud deploy is not working by **14:15**, demo with the **local simulator** (`scripts/local_lake.py`). It runs the same code with the same results. Show the Terraform and IAM as code, and say honestly what blocked the deploy.
- If one member's part is late, the pipeline still has to run end to end. Merge a simpler version first, then improve it. Never leave `main` broken.
- Feature priority if time runs short: US-02, 04, 05, 07, 08 → US-03, 11 → US-12, 13 → US-09, 10 → the Should stories.
