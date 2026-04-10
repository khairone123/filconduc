import requests
from bs4 import BeautifulSoup
import pandas as pd
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

BASE_URL = "https://books.toscrape.com/catalogue/"

def scrape_books(max_pages=5):
    books = []
    page = 1
    
    while page <= max_pages:
        try:
            url = f"{BASE_URL}page-{page}.html"
            logger.info(f"Scraping page {page}...")
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            soup = BeautifulSoup(response.text, "lxml")
            articles = soup.find_all("article", class_="product_pod")
            
            if not articles:
                logger.info("Plus de pages disponibles.")
                break
                
            for article in articles:
                try:
                    title = article.h3.a["title"]
                    price = article.find("p", class_="price_color").text.strip()
                    rating_word = article.p["class"][1]
                    availability = article.find("p", class_="instock").text.strip()
                    
                    books.append({
                        "title": title,
                        "price": price,
                        "rating": rating_word,
                        "availability": availability,
                        "scraped_at": datetime.now().isoformat(),
                        "source": "books.toscrape.com"
                    })
                except Exception as e:
                    logger.warning(f"Erreur sur un livre : {e}")
                    continue
                    
            page += 1
            
        except Exception as e:
            logger.error(f"Erreur page {page} : {e}")
            break
    
    logger.info(f"Total livres scrapes : {len(books)}")
    return books

def save_to_minio(books):
    from minio import Minio
    import io
    
    client = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
    df = pd.DataFrame(books)
    csv_data = df.to_csv(index=False).encode("utf-8")
    
    filename = f"books/books_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    client.put_object("bronze", filename, io.BytesIO(csv_data), len(csv_data), content_type="text/csv")
    logger.info(f"Fichier sauvegarde dans MinIO : bronze/{filename}")
    return filename

if __name__ == "__main__":
    books = scrape_books(max_pages=5)
    if books:
        filename = save_to_minio(books)
        print(f"Succes ! {len(books)} livres extraits et sauvegardes dans bronze/{filename}")
    else:
        print("Aucun livre extrait.")
