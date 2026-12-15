###############################################################################
# Script Name    : scrape_catalog.py
# Objective      : Scrape unstructured DOM representations of pharmaceutical
#                  wholesale catalogs, cleanse currency strings into numeric
#                  fields, and load structured records into MySQL staging.
# Created By     : Shivani
# Created Date   : 15/12/2026
# Modified Date  : 15/12/2026
# Modified By    : Shivani
# Comments       : Formatted logs/assessment.log to match standard ETL audit
#                  log layout with step tracking and execution summary.
###############################################################################

# PSEUDOCODE:
# 1. START pipeline and configure logging to console and logs/assessment.log.
# 2. READ catalog source path/URL and database credentials from config/settings.ini.
# 3. FETCH HTML content via HTTP GET request or local catalog_page.html file read.
# 4. PARSE HTML DOM using BeautifulSoup and locate all <div class="product-card"> nodes.
# 5. LOOP through product cards to extract title, area, status, and float-casted price.
# 6. CONNECT to MySQL and create stg_scraped_catalog table if it does not exist.
# 7. TRUNCATE staging table and bulk-insert all extracted catalog records.
# 8. QUERY table row count, verify all 4 items are loaded, and log results to assessment.log.
# 9. CLOSE database connection and print final execution summary block.

import configparser
from datetime import datetime
import logging
import os
import mysql.connector
import requests
from bs4 import BeautifulSoup

# Define base paths relative to the project root
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONFIG_PATH = os.path.join(BASE_DIR, "config", "settings.ini")
LOG_PATH = os.path.join(BASE_DIR, "logs", "assessment.log")

def setup_logging():
    """Configure logging to match exact ETL audit log format."""
    log_dir = os.path.dirname(LOG_PATH)
    if not os.path.exists(log_dir):
        os.makedirs(log_dir)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-5s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[
            logging.FileHandler(LOG_PATH, mode="a", encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )

def load_config():
    """Read configuration settings from config/settings.ini."""
    if not os.path.exists(CONFIG_PATH):
        raise FileNotFoundError("Configuration file not found at {}".format(CONFIG_PATH))

    config = configparser.ConfigParser()
    config.read(CONFIG_PATH, encoding="utf-8")
    return config

def fetch_catalog_html(source):
    """Retrieve HTML content from either an HTTP URL or a local file path."""
    if source.startswith(("http://", "https://")):
        response = requests.get(source, timeout=15)
        response.raise_for_status()
        return response.text
    else:
        file_path = source if os.path.isabs(source) else os.path.join(BASE_DIR, source)
        if not os.path.exists(file_path):
            raise FileNotFoundError("Local catalog HTML not found at: {}".format(file_path))

        with open(file_path, "r", encoding="utf-8") as file:
            return file.read()

def parse_catalog(html_content):
    """Parse HTML DOM and extract cleaned pharmaceutical product records."""
    soup = BeautifulSoup(html_content, "html.parser")
    product_cards = soup.find_all("div", class_="product-card")

    extracted_records = []
    for card in product_cards:
        title_el = card.find("h3", class_="drug-title")
        area_el = card.find("span", class_="therapeutic-area")
        price_el = card.find("span", class_="price")
        status_el = card.find("span", class_="stock-status")

        drug_title = title_el.get_text(strip=True) if title_el else ""
        therapeutic_area = area_el.get_text(strip=True) if area_el else ""
        stock_status = status_el.get_text(strip=True) if status_el else ""

        raw_price = price_el.get_text(strip=True) if price_el else "0"
        cleaned_price_str = raw_price.replace("$", "").replace(",", "").strip()
        unit_price = float(cleaned_price_str)

        extracted_records.append((drug_title, therapeutic_area, unit_price, stock_status))

    return extracted_records

def main():
    setup_logging()
    start_time = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
    logging.info("scrape_catalog.py started at {}".format(start_time))

    conn = None
    try:
        # Step 1: Sourcing and DOM Parsing
        logging.info("step_1: Sourcing catalog HTML and parsing DOM started")
        config = load_config()
        scraping_section = config["scraping"]
        catalog_source = (
            scraping_section.get("catalog_source")
            or scraping_section.get("url")
            or scraping_section.get("path")
            or scraping_section.get("target_url")
        )
        if not catalog_source:
            raise KeyError("Could not find catalog path/URL key under [scraping] in settings.ini")

        html_content = fetch_catalog_html(catalog_source)
        records = parse_catalog(html_content)
        extracted_count = len(records)
        logging.info("HTML DOM parsed. Records extracted: {}".format(extracted_count))
        logging.info("step_1 successfully completed.")

        # Step 2: Connecting to MySQL and creating staging table
        logging.info("step_2: Connecting to MySQL and creating staging table started")
        db_config = config["database"]
        conn = mysql.connector.connect(
            host=db_config.get("host", "localhost"),
            port=int(db_config.get("port", 3306)),
            database=db_config.get("dbname"),
            user=db_config.get("user"),
            password=db_config.get("password"),
        )
        cur = conn.cursor()

        create_table_sql = """
        CREATE TABLE IF NOT EXISTS stg_scraped_catalog (
            catalog_id INT AUTO_INCREMENT PRIMARY KEY,
            drug_title VARCHAR(150),
            therapeutic_area VARCHAR(50),
            unit_price NUMERIC(10,2),
            stock_status VARCHAR(30),
            extracted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        cur.execute(create_table_sql)
        cur.execute("TRUNCATE TABLE stg_scraped_catalog;")
        logging.info("step_2 successfully completed.")

        # Step 3: Loading extracted records into staging table
        logging.info("step_3: Loading scraped catalog records into stg_scraped_catalog started")
        insert_sql = """
        INSERT INTO stg_scraped_catalog (
            drug_title, therapeutic_area, unit_price, stock_status
        ) VALUES (%s, %s, %s, %s);
        """
        if records:
            cur.executemany(insert_sql, records)
        conn.commit()
        logging.info("stg_scraped_catalog loaded. Records processed: {}".format(extracted_count))
        logging.info("step_3 successfully completed.")

        # Step 4: Running verification queries
        logging.info("step_4: Running verification queries started")
        cur.execute("SELECT COUNT(*) FROM stg_scraped_catalog;")
        db_count = cur.fetchone()[0]
        logging.info("Verification - stg_scraped_catalog total rows in DB: {}".format(db_count))

        logging.info("Verification - Scraped Catalog Summary:")
        cur.execute("""
            SELECT catalog_id, drug_title, therapeutic_area, unit_price, stock_status
            FROM stg_scraped_catalog
            ORDER BY catalog_id;
        """)
        for row in cur.fetchall():
            logging.info("  id={} | {} | {} | price={:.2f} | status={}".format(
                row[0], row[1], row[2], float(row[3]), row[4]
            ))
        logging.info("step_4 successfully completed.")

        # Step 5: Closing database connection
        logging.info("step_5: Closing database connection started")
        cur.close()
        conn.close()
        conn = None
        logging.info("Database connection closed.")
        logging.info("step_5 successfully completed.")

        # Final Execution Summary Block
        status = "SUCCESS" if db_count == 4 else "WARNING (Expected 4 rows)"
        logging.info("=" * 50)
        logging.info("SCRAPED CATALOG ETL EXECUTION SUMMARY")
        logging.info("=" * 50)
        logging.info("Catalog Records Extracted       : {}".format(extracted_count))
        logging.info("stg_scraped_catalog DB Count    : {}".format(db_count))
        logging.info("=" * 50)
        logging.info("Status                          : {}".format(status))
        logging.info("=" * 50)

        end_time = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
        logging.info("scrape_catalog.py completed at {}".format(end_time))

    except Exception as e:
        logging.error("Pipeline execution failed: {}".format(e), exc_info=True)
        if conn and conn.is_connected():
            conn.close()
        raise

if __name__ == "__main__":
    main()
