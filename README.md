# Enterprise Data Hub on Azure

A small incremental sales ingestion reference project: land batch files with Azure Data Factory and maintain a transactional, replay-safe curated orders table.

![Azure data hub design](docs/architecture.svg)

## Project components
- Parameterized ADF Copy Activity with reusable ADLS Gen2 dataset and retry policy
- Python/SQLite reference for watermark tracking, upserts, audit logs and atomic rollback
- Two synthetic input batches that demonstrate a new order, updated order and replay

## Run the local reference
```bash
python -m src.incremental sample_data/orders_initial.csv
python -m src.incremental sample_data/orders_incremental.csv
python -m src.incremental sample_data/orders_incremental.csv
python -m unittest discover -s tests -v
```

Expected target rows: 2 → 3 → 3; the replay applies zero changes. Query the `orders`, `watermark` and `run_log` tables in `output/hub.db`.

## Azure setup
Import the templates under `dataFactory/` using an ADF Git integration or deployment tooling. Create source and Bronze ADLS containers, grant the factory managed identity the necessary data-plane roles, supply storage URL/container/file/date parameters, and upload an input to `incoming/`. Run **LandSalesBatch** to land the file. Use ADF's activity monitoring for copy results.

The ADF templates are deployment starting points, not verified cloud infrastructure. The local reference assumes source timestamps advance monotonically across batches; late records at or below the watermark need a lookback or CDC strategy. No live Azure resources or credentials are included.

*Portfolio project; implementation refined with AI assistance.*

