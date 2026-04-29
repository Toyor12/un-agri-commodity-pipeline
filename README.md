# Commodity Supply Chain Pipeline — Coffee, Cocoa & Bananas

An end-to-end PySpark data engineering pipeline processing global trade,
production, and pricing data for key agricultural commodities (coffee, cocoa,
bananas) across major producer countries in Africa and Latin America.

> Built to explore supply chain transparency and producer price trends for
> commodities commonly associated with ethical sourcing and agricultural supply chain transparency.
>
> ![Pipeline CI](https://github.com/Toyor12/un-agri-commodity-pipeline/actions/workflows/ci.yml/badge.svg)

## Architecture

```
Raw CSV (FAOSTAT)
│
▼
┌─────────────┐
│  
...
 Bronze    │  Raw ingestion + filtering
│   Layer     │  Parquet, schema validation
└──────┬──────┘
│
▼
┌─────────────┐
│   Silver    │  Cleaning, type casting,
│   Layer     │  standardisation, joins
└──────┬──────┘
│
▼
┌─────────────┐
│    Gold     │  KPI aggregations:
│    Layer    │  price trends, export volumes,
│             │  production summary, scorecard
└──────┬──────┘
│
▼
┌─────────────┐
│   Quality   │  12 automated checks:
│   Checks    │  nulls, ranges, duplicates,
│             │  commodity coverage
└─────────────┘
```

## Tech Stack

- PySpark 4.x
- Python 3.11
- Apache Spark (local mode)
- Parquet (columnar storage)
- FAOSTAT open data

## Datasets

Data sourced from [FAOSTAT](https://www.fao.org/faostat/) — the UN Food and
Agriculture Organization's open statistics platform.

| Dataset | Source rows | Filtered rows |
|---|---|---|
| Trade (crops & livestock) | 17,270,631 | 4,798 |
| Production (crops & livestock) | 4,209,110 | 3,879 |
| Producer prices | 1,319,563 | 2,972 |

Commodities: Coffee, Cocoa, Bananas
Countries: Ghana, Colombia, Ethiopia, Kenya, Côte d'Ivoire, Uganda,
Tanzania, Honduras, Peru, Ecuador

## Gold Layer KPIs

| Table | Description | Rows |
|---|---|---|
| `price_trends` | Avg/min/max producer price by country, commodity, year | 468 |
| `export_volumes` | Export quantity and value by country, commodity, year | 1,113 |
| `production_summary` | Total production in tonnes by country, commodity, year | 515 |
| `commodity_scorecard` | Price + production joined master KPI table | 468 |

## Data Quality

12/12 automated checks passing:
- Zero null values across all key columns
- Zero duplicate records in gold layer
- All values within expected ranges
- Full commodity coverage (Coffee, Cocoa, Bananas) confirmed

## Project Structure

```
supply-chain-pipeline/
├── data/
...
│   ├── raw/          # FAOSTAT source CSVs (not tracked in git)
│   ├── bronze/       # Raw ingested parquet
│   ├── silver/       # Cleaned and typed parquet
│   └── gold/         # KPI aggregations parquet
├── src/
│   ├── ingestion/
│   │   └── ingest_bronze.py
│   ├── transforms/
│   │   ├── transform_silver.py
│   │   └── transform_gold.py
│   └── quality/
│       └── quality_checks.py
├── tests/
├── requirements.txt
└── README.md
```
## How to Run

```bash
# 1. Clone the repo
git clone https://github.com/Toyor12/un-agri-commodity-pipeline
cd un-agri-commodity-pipeline

# 2. Create virtual environment
python -m venv venv
source venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Download FAOSTAT data into data/raw/
# Trade: https://bulks-faostat.fao.org/production/Trade_CropsLivestock_E_All_Data_(Normalized).zip
# Production: https://bulks-faostat.fao.org/production/Production_Crops_Livestock_E_All_Data_(Normalized).zip
# Prices: https://bulks-faostat.fao.org/production/Prices_E_All_Data_(Normalized).zip

# 5. Run the pipeline
python src/ingestion/ingest_bronze.py
python src/transforms/transform_silver.py
python src/transforms/transform_gold.py
python src/quality/quality_checks.py
```

## Key Engineering Decisions

- **Medallion architecture**: Bronze/silver/gold separation ensures raw data
  is always preserved and transformations are reproducible at each stage.
- **Parquet storage**: Columnar format chosen for efficient analytical queries
  and reduced storage footprint vs CSV.
- **Encoding handling**: FAOSTAT CSVs use ISO-8859-1 encoding, handled
  explicitly at ingestion to prevent silent data corruption.
- **Quality-first**: Data quality checks run as a separate pipeline stage,
  not embedded in transforms, making them independently auditable.
