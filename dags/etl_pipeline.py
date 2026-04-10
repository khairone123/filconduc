"""
Orchestrateur ETL - remplace Airflow pour Windows
Simule un DAG avec retry automatique et logging structure
"""
import os
import sys
import time
import logging
import traceback
from datetime import datetime

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - [%(name)s] - %(message)s",
    handlers=[
        logging.FileHandler(f"logs/pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("ETL_Orchestrator")

def run_task(task_name, func, retries=3, retry_delay=5):
    """Execute une tache avec retry automatique  comme Airflow"""
    for attempt in range(1, retries + 1):
        try:
            logger.info(f"[{task_name}] Tentative {attempt}/{retries}...")
            start = time.time()
            result = func()
            duration = round(time.time() - start, 2)
            logger.info(f"[{task_name}] SUCCES en {duration}s")
            return {"status": "success", "duration": duration, "result": result}
        except Exception as e:
            logger.error(f"[{task_name}] ECHEC tentative {attempt}: {e}")
            if attempt < retries:
                logger.info(f"[{task_name}] Retry dans {retry_delay}s...")
                time.sleep(retry_delay)
            else:
                logger.error(f"[{task_name}] ABANDON apres {retries} tentatives")
                return {"status": "failed", "error": str(e)}

def task_scrape_books():
    from scripts.extract.scraper_books import scrape_books, save_to_minio
    books = scrape_books(max_pages=5)
    return save_to_minio(books)

def task_extract_csv():
    from scripts.extract.extract_csv import download_csv, save_to_minio
    df = download_csv()
    return save_to_minio(df)

def task_extract_sql():
    from scripts.extract.extract_sql import create_database, extract_from_sqlite, save_to_minio
    create_database()
    df = extract_from_sqlite()
    return save_to_minio(df)

def task_transform():
    from scripts.transform.transform import get_spark, transform_books_scraper, transform_goodbooks, transform_sqlite
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    r1 = transform_books_scraper(spark)
    r2 = transform_goodbooks(spark)
    r3 = transform_sqlite(spark)
    spark.stop()
    return {"books": r1, "goodbooks": r2, "sqlite": r3}

def run_pipeline():
    logger.info("=" * 60)
    logger.info("DEMARRAGE DU PIPELINE ETL")
    logger.info(f"Date: {datetime.now().isoformat()}")
    logger.info("=" * 60)

    results = {}

    # Phase 1 : Extraction (3 sources en parallele simulee)
    logger.info("\n--- PHASE 1 : EXTRACTION ---")
    results["scrape_books"] = run_task("scrape_books", task_scrape_books)
    results["extract_csv"]  = run_task("extract_csv",  task_extract_csv)
    results["extract_sql"]  = run_task("extract_sql",  task_extract_sql)

    # Verifie que toutes les extractions ont reussi
    failed = [k for k, v in results.items() if v["status"] == "failed"]
    if failed:
        logger.error(f"Extractions echouees : {failed}. Arret du pipeline.")
        return False

    # Phase 2 : Transformation
    logger.info("\n--- PHASE 2 : TRANSFORMATION ---")
    results["transform"] = run_task("transform", task_transform)

    if results["transform"]["status"] == "failed":
        logger.error("Transformation echouee. Arret du pipeline.")
        return False

    # Rapport final
    logger.info("\n" + "=" * 60)
    logger.info("PIPELINE TERMINE AVEC SUCCES")
    logger.info("=" * 60)
    for task, res in results.items():
        status_icon = "" if res["status"] == "success" else ""
        duration = res.get("duration", "N/A")
        logger.info(f"  {status_icon} {task:<20} : {res['status']} ({duration}s)")
    logger.info("=" * 60)
    return True

if __name__ == "__main__":
    success = run_pipeline()
    sys.exit(0 if success else 1)
