import requests
import pandas as pd
import io
import logging
from datetime import datetime
from minio import Minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

DOWNLOAD_URL = "https://raw.githubusercontent.com/zygmuntz/goodbooks-10k/master/books.csv"

def download_csv():
    try:
        logger.info("Telechargement du CSV depuis GitHub (goodbooks dataset)...")
        response = requests.get(DOWNLOAD_URL, timeout=30)
        response.raise_for_status()
        df = pd.read_csv(io.StringIO(response.text))
        logger.info(f"CSV charge : {len(df)} lignes, colonnes : {list(df.columns)}")
        return df
    except Exception as e:
        logger.error(f"Erreur telechargement CSV : {e}")
        raise

def save_to_minio(df):
    client = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
    df["extracted_at"] = datetime.now().isoformat()
    df["source"] = "goodbooks_csv"
    csv_data = df.to_csv(index=False).encode("utf-8")
    filename = f"csv/data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    client.put_object("bronze", filename, io.BytesIO(csv_data), len(csv_data), content_type="text/csv")
    logger.info(f"Sauvegarde dans MinIO : bronze/{filename}")
    return filename

if __name__ == "__main__":
    df = download_csv()
    filename = save_to_minio(df)
    print(f"Succes ! {len(df)} lignes sauvegardees dans bronze/{filename}")
