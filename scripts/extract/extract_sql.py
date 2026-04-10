import sqlite3
import pandas as pd
import io
import logging
from datetime import datetime
from minio import Minio

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

DB_PATH = "data/library.db"

def create_database():
    logger.info("Creation de la base SQLite...")
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    
    cursor.executescript("""
        CREATE TABLE IF NOT EXISTS authors (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            nationality TEXT,
            birth_year INTEGER
        );
        CREATE TABLE IF NOT EXISTS categories (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            description TEXT
        );
        CREATE TABLE IF NOT EXISTS books (
            id INTEGER PRIMARY KEY,
            title TEXT NOT NULL,
            author_id INTEGER,
            category_id INTEGER,
            published_year INTEGER,
            pages INTEGER,
            language TEXT,
            FOREIGN KEY (author_id) REFERENCES authors(id),
            FOREIGN KEY (category_id) REFERENCES categories(id)
        );
        INSERT OR IGNORE INTO authors VALUES
            (1, 'Victor Hugo', 'Francaise', 1802),
            (2, 'George Orwell', 'Britannique', 1903),
            (3, 'Gabriel Garcia Marquez', 'Colombienne', 1927),
            (4, 'Toni Morrison', 'Americaine', 1931),
            (5, 'Haruki Murakami', 'Japonaise', 1949),
            (6, 'Chimamanda Ngozi Adichie', 'Nigeriane', 1977),
            (7, 'Albert Camus', 'Francaise', 1913),
            (8, 'Jane Austen', 'Britannique', 1775);
        INSERT OR IGNORE INTO categories VALUES
            (1, 'Roman', 'Fiction litteraire'),
            (2, 'Dystopie', 'Fiction futuriste'),
            (3, 'Realisme magique', 'Fiction latinoamericaine'),
            (4, 'Philosophie', 'Essais et reflexions');
        INSERT OR IGNORE INTO books VALUES
            (1, 'Les Miserables', 1, 1, 1862, 1488, 'fr'),
            (2, '1984', 2, 2, 1949, 328, 'en'),
            (3, 'Cent ans de solitude', 3, 3, 1967, 422, 'es'),
            (4, 'Beloved', 4, 1, 1987, 321, 'en'),
            (5, 'Norwegian Wood', 5, 1, 1987, 296, 'ja'),
            (6, 'Americanah', 6, 1, 2013, 477, 'en'),
            (7, "L'Etranger", 7, 4, 1942, 186, 'fr'),
            (8, 'Pride and Prejudice', 8, 1, 1813, 432, 'en'),
            (9, 'Notre-Dame de Paris', 1, 1, 1831, 940, 'fr'),
            (10, 'La Ferme des animaux', 2, 2, 1945, 112, 'en');
    """)
    conn.commit()
    conn.close()
    logger.info("Base SQLite creee avec succes.")

def extract_from_sqlite():
    logger.info("Extraction depuis SQLite...")
    conn = sqlite3.connect(DB_PATH)
    
    query = """
        SELECT 
            b.id, b.title, b.published_year, b.pages, b.language,
            a.name as author, a.nationality, a.birth_year,
            c.name as category
        FROM books b
        JOIN authors a ON b.author_id = a.id
        JOIN categories c ON b.category_id = c.id
    """
    df = pd.read_sql_query(query, conn)
    conn.close()
    logger.info(f"Extrait {len(df)} livres depuis SQLite")
    return df

def save_to_minio(df):
    client = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
    df["extracted_at"] = datetime.now().isoformat()
    df["source"] = "sqlite_database"
    csv_data = df.to_csv(index=False).encode("utf-8")
    filename = f"sql/data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    client.put_object("bronze", filename, io.BytesIO(csv_data), len(csv_data), content_type="text/csv")
    logger.info(f"Sauvegarde dans MinIO : bronze/{filename}")
    return filename

if __name__ == "__main__":
    create_database()
    df = extract_from_sqlite()
    filename = save_to_minio(df)
    print(f"Succes ! {len(df)} lignes sauvegardees dans bronze/{filename}")
