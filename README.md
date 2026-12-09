# Model Ledger

Two release jobs can both read staging revision zero, but only one should publish revision one. Model Ledger makes that decision with a compare-and-swap transaction and records the winning release in a hash-chained audit log.

```python
from model_ledger import LedgerError, Registry

with Registry("artifacts/registry") as ledger:
    blob = ledger.put(b"example-weight-bytes")
    model = ledger.create_manifest("classifier", "model", [blob.sha256], expected_version=0)
    release = ledger.promote("staging", model["id"], expected_revision=0)
    print(release["revision"])

    try:
        ledger.promote("staging", model["id"], expected_revision=0)
    except LedgerError as error:
        print(error.code)  # stale_revision
```

Use a fresh registry directory for this example, because both expected-zero arguments only succeed on a new name or environment. For an existing registry, read its current head or revision before you request a change. You can pass dataset and configuration manifests as parents of a model manifest, so the release keeps its lineage.

## What a release protects

A manifest names immutable bytes by SHA256. Promotion walks its transitive lineage and verifies the reachable bytes before changing an environment reference. Rollback creates another release revision pointing to an earlier target; it does not rewrite old records. If retention has already collected those bytes, rollback fails until the same content is uploaded again.

```mermaid
flowchart LR
    S[Binary stream] --> D[Bounded staging and SHA256]
    D --> P[Atomic content-addressed publication]
    P --> T[SQLite metadata and ingest lease]
    T --> M[Immutable manifest and lineage]
    M --> R[Expected-revision promotion or rollback]
    R --> A[Hash-chained audit]
    R --> G[Mark protected objects]
    M --> G
    G --> Q[Quarantine and commit collection]
    Q --> X[Delete committed garbage]
    Q --> C[Crash reconciliation]
```

The ingest lease closes the gap between uploading bytes and attaching them to a manifest. Collection uses the same writer lock as promotion and lease renewal, so a successful active release cannot become a dangling reference through that race. Collection quarantines files before it commits, so recovery can tell an interrupted transaction from a completed deletion.

This is a local filesystem/SQLite registry. It verifies byte identity and release metadata, but it does not authenticate tenants or prove that a model's training data is truthful. The application owns the registry directory and its database.

## Run the demo, evaluation and tests

Model Ledger needs Python 3.11 or later and has no runtime dependencies.

```bash
python -m pip install -e .
python -m model_ledger demo --output artifacts/demo.json
python -m model_ledger evaluate --output artifacts/evaluation.json
PYTHONPATH=src python -m unittest discover -s checks -v
```

The CLI runs the operations in temporary registries and exports JSON. The [recorded evaluation](release_records/evaluation.json) contains eight local integrity/lifecycle checks and a four-promoter race with one winner. The 17-test suite also exits subprocesses at publication and collection boundaries, checks quarantine restoration, and races promotion against collection. Its weight fixtures are ordinary bytes rather than trained checkpoints.

Promotion rehashes all reachable lineage bytes while holding the writer lock. That cost is by design, and it limits concurrency for large artifacts. Uploads are capped at 256 MiB, and lineage traversal has a 10,000-manifest bound. The registry uses file fsync and SQLite FULL synchronization, but the process-exit experiments do not show how it behaves under every power or storage failure.

## Find the relevant code

| Path | Read it for |
| --- | --- |
| `src/model_ledger/registry.py` | Publication, manifests, leases, release CAS and collection |
| `checks/test_registry.py` | Integrity failures, crash recovery and concurrent writers |
| `settings/contracts.json` | Supported artifact contracts |
| `release_records/` | Executed lifecycle records |
| [Registry transactions](decisions/registry-transactions.md) | Invariants and failure boundaries |
| [Promotion runs](decisions/promotion-runs.md) | Workloads, measurements and their limits |

[Artifact paths](decisions/artifact-paths.md) maps the components. For a full local build check, run `python tools/check_registry.py --require-lint --wheel`. [Sharing the ledger](decisions/sharing-ledger.md) explains which release files to keep.
