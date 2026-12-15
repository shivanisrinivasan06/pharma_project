# Pharmaceutical Wholesale Catalog Extraction (Task 5)

## Overview
An automated Python ETL pipeline that scrapes unstructured DOM representations of pharmaceutical wholesale catalogs (catalog_page.html), cleanses currency strings into numeric fields, and loads structured product records into a relational staging table (stg_scraped_catalog).

## Project Structure
```text
pharma_project/
├── .gitignore
├── README.md
├── config/
│   ├── settings.ini            # Local credentials (ignored by Git)
│   └── settings.example.ini    # Configuration template
├── data/
│   └── catalog_page.html       # Wholesale catalog HTML source
├── logs/
│   └── assessment.log          # Pipeline execution & audit logs (ignored by Git)
└── src/
    └── scrape_catalog.py       # Main scraping & database ingestion script
```

## Setup & Execution

1. **Install Dependencies**
   ```bash
   pip install beautifulsoup4 requests mysql-connector-python
   ```

2. **Configure Environment**
   Copy config/settings.example.ini to config/settings.ini and update your database credentials and catalog source path.

3. **Run the Pipeline**
   ```bash
   py src/scrape_catalog.py
   ```

## Verification
- **Database Table:** Populates stg_scraped_catalog with catalog_id, drug_title, 	herapeutic_area, unit_price, stock_status, and extracted_at.
- **Audit Logging:** Streams execution steps, row counts, and summary metrics to logs/assessment.log.
