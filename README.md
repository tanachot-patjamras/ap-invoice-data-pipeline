# Automated Invoice & AP Document Data Pipeline

[![CI](https://github.com/tanachot-patjamras/ap-invoice-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/tanachot-patjamras/ap-invoice-data-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat&logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat&logo=postgresql&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?style=flat&logo=pydantic&logoColor=white)
![pdfplumber](https://img.shields.io/badge/pdfplumber-PDF%20Parser-1E3A8A?style=flat)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=flat&logo=streamlit&logoColor=white)
![Plotly](https://img.shields.io/badge/Plotly-3F4F75?style=flat&logo=plotly&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?style=flat&logo=docker&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-12%20Passed-0A9EDC?style=flat&logo=pytest&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-Linted-D7FF64?style=flat&logo=ruff&logoColor=black)

An end-to-end **Accounts Payable (AP) Document Ingestion, Financial Data Quality, 2-Layer Deduplication, and Operational Observability Pipeline** built with **Python 3.12, PostgreSQL 16, Pydantic v2, `pdfplumber`, Streamlit, and Docker Compose** (100% local-first, zero cloud credentials required). Engineered to combine **Data Engineering reliability** (crash-safe per-file ACID transactions, `Decimal` precision, batch-scoped `ANY(%s)` deduplication, Dead-Letter Queue lineage) with **Finance / FinOps operational visibility** (SLA breach detection, deduplicated THB exposure prevented, and cycle-time benchmarking).

> **Key Verified Batch Outcomes (80 Docs, Seed 42):** **62 Clean Invoices Posted (฿6,816,231.52)** · **15 Quarantined (฿680,909.25 Blocked Exposure)** · **3 Exact Duplicates Skipped** · **43.6 ms Avg Latency (`3.49s` Total)** · **10/10 Error Codes Caught · 0 Duplicate Rows on Replay**

---

## 1. Observability Console & Verified Results

### Ingestion & Data Quality Tab
![Ingestion and Data Quality Dashboard](docs/1.png)

### Financial Impact & FinOps Tab
![Financial Impact and FinOps Dashboard](docs/2.png)

### Verified Batch & Idempotency Results (Run #1 vs. Run #2 Replay)

| Metric | Run #1 (Initial 80-Doc Batch) | Run #2 (Re-Drop Same 80 Docs) | Status |
| :--- | :---: | :---: | :---: |
| **Documents Scanned** | `80` (PDF, JSON, CSV) | `80` (Identical replay) | ✅ |
| **Clean Invoices Posted (`clean_invoices`)** | **`62`** (`77.50%` · `฿6,816,231.52`) | **`0` new rows added** | ✅ |
| **Quarantined (`quarantine_errors`)** | **`15`** (`18.75%` · all 10 error codes) | **`2`** (`2.50%` unhashed File Guard rejects) | ✅ |
| **Exact Duplicates Skipped (`DUPLICATE_FILE`)** | **`3`** (`3.75%`) | **`78`** (previously hashed files skipped) | ✅ |
| **Blocked Financial Exposure (Deduplicated)** | **`฿680,909.25`** (`10` quantifiable docs) | **`฿0.00`** (already blocked) | ✅ |
| **Batch Latency & SLA Status** | `3,492 ms` (`43.6 ms/file`) · **SLA Breach (`>15%`)** | **SLA Healthy (`2.50% <= 15%`)** | ✅ |

**Operational & Engineering Takeaways:**
- **Zero-Drift Financial Precision:** Strict `Decimal` arithmetic end-to-end (`json.loads(..., parse_float=Decimal)` + `ROUND_HALF_UP`) backed by PostgreSQL `NUMERIC(14, 2)` and configurable rounding tolerance (`±0.02 THB`).
- **No Multi-Error Exposure Double-Counting:** `validator.py` logs every violated rule per document into `quarantine_errors` for complete auditability, while the FinOps query uses `SELECT DISTINCT ON (run_id, file_name) ABS(reported_total)` so a 4-error invoice is counted once (`฿680,909.25` across `10` risky documents).
- **2-Layer Deduplication & True Idempotency:** Binary `SHA-256` hashing blocks physical resubmissions (`data/duplicates/`), while `UNIQUE(vendor_id, invoice_number)` catches cross-format PDF → JSON double-billing. Re-dropping the entire 80-file batch adds **0 duplicate rows** to `clean_invoices`.
- **Interactive FinOps Controls:** Use the collapsible sidebar to switch **Batch Scope** (individual runs vs. aggregated history), adjust the **Manual Benchmark** slider (`1–15 min/doc`), and inspect active **Validation Policy** thresholds. *(Est. Time Saved `399.9 min` and Cycle Reduction `99.99%` are simulated estimates comparing the sidebar baseline against measured `pipeline_runs.duration_ms`; all THB totals are queried live from PostgreSQL.)*

---

## 2. System Architecture & Data Quality Policy

```mermaid
flowchart LR
    subgraph SRC["1. Source Documents"]
        G["generate_docs.py<br/>(Seed 42 · 80 Docs)"] --> IN["data/incoming/<br/>(PDF, JSON)"]
    end

    subgraph PIPE["2. Python Ingestion & DQ Engine (Per-File ACID)"]
        GUARD{"Gate 1: File Guard<br/>(.pdf/.json, 0 < size <= 10MB)"}
        HASH["Gate 2: Binary SHA-256<br/>+ Batch ANY(%s) Lookup"]
        PARSE["Gate 3: src/parser.py<br/>(pdfplumber / JSON Decimal)"]
        VAL{"Gate 4–5: Pure Multi-Error<br/>Business Validator"}
    end

    subgraph DB["3. PostgreSQL 16"]
        RUNS[("pipeline_runs")]
        VM[("vendor_master")]
        RAW[("raw_documents")]
        CLEAN[("clean_invoices")]
        QUAR[("quarantine_errors")]
    end

    subgraph OUT["4. Archive & Monitoring"]
        PDIR["data/processed/"]
        DDIR["data/duplicates/"]
        QDIR["data/quarantine/"]
        UI["Streamlit Console<br/>(localhost:8501)"]
    end

    IN --> GUARD
    GUARD -- "Fail (UNSUPPORTED_FILE)" --> QUAR
    GUARD -- "Fail" --> QDIR
    GUARD -- "Pass" --> HASH
    HASH -- "Match (DUPLICATE_FILE)" --> QUAR
    HASH -- "Match" --> DDIR
    HASH -- "New" --> PARSE --> VAL
    VM -.-> VAL
    CLEAN -.-> VAL
    VAL -- "Pass (Commit First)" --> RAW
    VAL -- "Pass" --> CLEAN --> PDIR
    VAL -- "Fail (Multi-Error Commit)" --> RAW
    VAL -- "Fail" --> QUAR --> QDIR
    PIPE --> RUNS
    RUNS --> UI
    CLEAN --> UI
    QUAR --> UI
```

The pipeline is organized into four decoupled stages to guarantee **crash safety, idempotency, and audit lineage**:

1. **Deterministic Document Intake (`src/generate_docs.py` & Gate 1 File Guard):** Scans `data/incoming/` deterministically (ignoring dotfiles like `.gitkeep`) and rejects unsupported extensions, empty `0-byte` files, or files `> 10 MB` before hashing.
2. **Batch-Scoped 2-Layer Deduplication (`src/repository.py` & Gate 2):** Instead of loading full historical tables into RAM, `repository.py` queries only candidate `SHA-256` hashes (`WHERE file_hash = ANY(%s)`) and candidate invoice numbers (`WHERE invoice_number = ANY(%s)`) for the active batch, updating in-memory sets immediately after each commit to prevent within-batch collisions.
3. **Pure Multi-Error Validation Engine (`src/parser.py` & `src/validator.py`, Gates 3–5):** Extracts digital PDF text layers via `pdfplumber` and parses JSON with `Decimal`, then evaluates all completeness, referential, chronology, logical-duplicate, and VAT/total math rules in a single zero-I/O pass.
4. **Crash-Safe Commit-Before-Move & Observability (`src/pipeline.py`, `app/dashboard.py`):** Each document commits inside an explicit per-file `psycopg` transaction (`with conn.transaction():`) **before** `shutil.move` archives the file with a collision-safe `<run_id[:8]>_` prefix. Structured JSON logs and SLA evaluations (`error_rate > 15%` or `avg_ms > 500 ms/file`) are persisted to `pipeline_runs` and rendered live in Streamlit.

### Data Quality Rules Matrix (10 Error Codes)

| Gate | `error_code` | Category | Validation Condition |
| :---: | :--- | :--- | :--- |
| **1** | `UNSUPPORTED_FILE` | File Guard | Extension not in `{.pdf, .json}`, `0 bytes`, or `> 10 MB` |
| **2** | `DUPLICATE_FILE` | Physical Dedup | Binary `SHA-256` already exists in `raw_documents` → archived to `data/duplicates/` |
| **3** | `PARSE_ERROR` | Syntax / Extraction | Malformed JSON, corrupted PDF stream, unparseable numbers, or numeric overflow |
| **4** | `MISSING_REQUIRED_FIELD` | Completeness | Missing/blank `vendor_id`, `invoice_number`, `invoice_date`, `due_date`, `subtotal`, `vat_amount`, or `total_amount` |
| **4–5** | `INVALID_DATE_LOGIC` | Date Integrity | Invalid ISO calendar date (e.g. `2026-02-30`) or `due_date < invoice_date` |
| **5** | `UNKNOWN_VENDOR` | Referential | `vendor_id` missing from `vendor_master` or `is_active = FALSE` (`V006`) |
| **5** | `DUPLICATE_INVOICE_ID` | Logical Dedup | `(vendor_id, invoice_number)` already exists in `clean_invoices` (catches PDF ↔ JSON double-billing) |
| **5** | `NEGATIVE_AMOUNT` | Range Check | `subtotal <= 0`, `total_amount <= 0`, `vat_amount < 0`, or `vat_rate < 0` |
| **5** | `VAT_CALC_MISMATCH` | Financial Math | `abs(round_half_up(subtotal * vat_rate) - vat_amount) > 0.02 THB` |
| **5** | `TOTAL_MISMATCH` | Financial Math | `abs((subtotal + vat_amount) - total_amount) > 0.02 THB` |

### Architecture Trade-Offs (Local V1 vs. Production V2 Roadmap)

| Dimension | Local V1 (This Repo) | Production Target (V2 Roadmap) |
| :--- | :--- | :--- |
| **PDF Extraction** | Native digital PDF regex via `pdfplumber` | Pluggable OCR / Document AI adapter registered in `src/parser.py` (`PARSERS`) for scanned images |
| **Trigger & Scale** | Local drop-folder polling (`data/incoming/`) | S3/GCS Object-Created Events → SQS/PubSub → Stateless Worker Containers |
| **Quarantine Replay** | Immutable `raw_documents` hash (strictly idempotent skips) | `--replay-quarantine` CLI to re-validate after `vendor_master` fixes and flip `is_resolved = TRUE` |
| **Line-Item Audit** | Header-level invoice totals (`clean_invoices`) | Normalized `invoice_line_items` table enabling automated 3-Way PO Matching |
| **CI Database Tests** | Fast zero-DB unit & dry-run tests in GitHub Actions | Add PostgreSQL service container in `.github/workflows/ci.yml` for automated constraint/concurrency tests |

---

## 3. Tech Stack

| Layer | Technologies | Role |
| :--- | :--- | :--- |
| **Document Generation & Parsing** | `fpdf2`, `pdfplumber`, Python `json` (`parse_float=Decimal`), `hashlib` | Deterministic B2B Tax Invoice PDF/JSON generation, text-layer extraction, and `SHA-256` hashing |
| **Validation & Core Engine** | `Python 3.12`, `Pydantic v2`, `decimal.Decimal` | Pure multi-error validation engine (`ROUND_HALF_UP`), strict domain schemas, structured JSON logs |
| **Database & Integrity** | `PostgreSQL 16`, `psycopg` v3 | Per-file ACID transactions, `NUMERIC(14,2)`, `JSONB` raw payloads, `CHECK` & `UNIQUE` guardrails |
| **Observability & Infra** | `Streamlit`, `Plotly`, `pandas`, `Docker Compose` | 2-tab Operations & FinOps console (`@st.cache_data`) and one-command local container stack |
| **Testing & CI** | `pytest`, `ruff`, `GitHub Actions` | 12 automated parser/validator/dry-run tests, linting + format checks, automated CI workflow |

---

## 4. Quickstart & Testing

### Prerequisites
- **Docker Desktop** (recommended for one-command full stack), **or** **Python 3.11+** (`3.12` recommended) for local development and offline dry-runs

### Option A: One-Command Docker Compose (Recommended)
1. Clone the repository and launch **PostgreSQL 16 + Batch Pipeline + Streamlit Console**:
   ```bash
   git clone https://github.com/tanachot-patjamras/ap-invoice-data-pipeline.git
   cd ap-invoice-data-pipeline

   docker compose up --build -d
   ```
   - `postgres` starts on `127.0.0.1:5433`, executes `db/init.sql`, and passes `pg_isready`.
   - `pipeline` runs `python -m src.pipeline --bootstrap`, generating and processing the deterministic 80-document batch (`seed=42`).
   - `dashboard` starts after `pipeline` completes and serves the console at **`http://localhost:8501`**.

2. **Prove True Idempotency (Run #2 Verification):** Re-drop the exact same 80 files and re-run:
   ```bash
   docker compose run --rm pipeline python -m src.generate_docs
   docker compose run --rm pipeline python -m src.pipeline
   ```
   Use the sidebar **Batch Scope** selector in Streamlit to compare Run #1 (`62` posted, `15` quarantined) vs. Run #2 (`0` new clean rows, `78` duplicate skips).

3. **Useful Docker Operations:**
   ```bash
   # Generate and process a healthy batch (< 15% quarantine rate -> Green SLA)
   docker compose run --rm pipeline python -m src.generate_docs --healthy
   docker compose run --rm pipeline python -m src.pipeline

   # Inspect PostgreSQL tables directly via psql
   docker exec -it ap_invoice_postgres psql -U ap_user -d ap_invoices

   # Clean reset (wipes Postgres volume and restarts fresh)
   docker compose down -v
   ```

### Option B: Local Development & Offline Dry-Run
```bash
# 1. Create virtual environment & install dependencies
python -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Offline validation dry-run (zero DB writes, zero file moves)
python -m src.pipeline --dry-run
```

### Testing & Data Quality
```bash
# 1. Lint & formatting checks
ruff check .
ruff format --check .

# 2. Run full test suite (12 unit & dry-run integration tests)
pytest -v
```
- **Automated CI (`.github/workflows/ci.yml`):** Runs `ruff check .`, `ruff format --check .`, and `pytest -v` on Python 3.12 on every push and pull request.

---

## 5. Project Structure

```text
├── .github/workflows/
│   └── ci.yml                   # Ruff lint/format + Pytest CI quality gate
├── app/
│   └── dashboard.py             # Streamlit & Plotly console (Ingestion/DQ + Financial Impact tabs)
├── data/
│   ├── incoming/                # Source drop-folder for incoming PDF/JSON invoices
│   ├── processed/               # Archived valid invoices (moved only after DB commit)
│   ├── quarantine/              # Archived rejected/corrupted invoices with run_id prefix
│   └── duplicates/              # Archived exact SHA-256 duplicate files
├── db/
│   └── init.sql                 # PostgreSQL 16 schema, vendor_master seeds & CHECK/UNIQUE constraints
├── docs/
│   ├── 1.png                    # Ingestion & Data Quality dashboard preview
│   └── 2.png                    # Financial Impact & FinOps dashboard preview
├── src/
│   ├── config.py                # Typed env settings (DB, VAT rate, tolerance, SLA thresholds)
│   ├── generate_docs.py         # Deterministic B2B Tax Invoice PDF & JSON generator (seed=42)
│   ├── logger.py                # Structured JSON logger for run & document audit events
│   ├── parser.py                # pdfplumber PDF extractor, JSON Decimal parser & SHA-256 hasher
│   ├── pipeline.py              # Orchestrator (Gates 1–5, per-file ACID commits, SLA evaluation)
│   ├── repository.py            # psycopg v3 persistence & batch-scoped ANY(%s) dedup lookups
│   ├── schemas.py               # Pydantic v2 CleanInvoice, ValidationOutcome & 10 ErrorCodes
│   └── validator.py             # Pure Python multi-error business & financial validation engine
├── tests/
│   ├── test_parser.py           # PDF/JSON parsing & Decimal precision unit tests
│   ├── test_validator.py        # Business rules, VAT/total tolerance & compound-error tests
│   └── test_integration.py      # End-to-end offline pipeline dry-run tests
├── .env.example                 # Environment & policy configuration template
├── Dockerfile                   # Python 3.12 container image for pipeline & dashboard
├── docker-compose.yml           # Local stack (PostgreSQL 16 + Pipeline + Streamlit Dashboard)
├── pyproject.toml               # Project metadata, ruff & pytest configuration
└── requirements.txt             # Pinned Python dependencies
```
