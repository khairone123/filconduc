content = """import sys
sys.path.insert(0, r"C:\\etl_project")
import pytest
import pandas as pd
import re
import sqlite3
import os
import io
from minio import Minio

class TestScraper:
    def test_scrape_returns_list(self):
        from scripts.extract.scraper_books import scrape_books
        result = scrape_books(max_pages=1)
        assert isinstance(result, list)
        assert len(result) > 0

    def test_scrape_has_keys(self):
        from scripts.extract.scraper_books import scrape_books
        result = scrape_books(max_pages=1)
        assert "title" in result[0]
        assert "price" in result[0]

    def test_scrape_price_not_empty(self):
        from scripts.extract.scraper_books import scrape_books
        for book in scrape_books(max_pages=1):
            assert book["price"] != ""

    def test_scrape_has_source(self):
        from scripts.extract.scraper_books import scrape_books
        result = scrape_books(max_pages=1)
        assert result[0]["source"] == "books.toscrape.com"

    def test_scrape_has_rating(self):
        from scripts.extract.scraper_books import scrape_books
        result = scrape_books(max_pages=1)
        assert result[0]["rating"] in ["One","Two","Three","Four","Five"]

    def test_save_to_minio(self):
        from scripts.extract.scraper_books import scrape_books, save_to_minio
        books = scrape_books(max_pages=1)
        filename = save_to_minio(books)
        assert "books/" in filename
        assert filename.endswith(".csv")

class TestCSV:
    def test_download_csv(self):
        from scripts.extract.extract_csv import download_csv
        df = download_csv()
        assert len(df) > 0
        assert "title" in df.columns

    def test_csv_has_rating(self):
        from scripts.extract.extract_csv import download_csv
        df = download_csv()
        assert "average_rating" in df.columns

    def test_csv_save_to_minio(self):
        from scripts.extract.extract_csv import download_csv, save_to_minio
        df = download_csv()
        filename = save_to_minio(df)
        assert "csv/" in filename

class TestTransform:
    def test_price_cleaning(self):
        assert float(re.sub("[^0-9.]", "", "23.11")) == 23.11

    def test_rating_mapping(self):
        m = {"One": 1, "Two": 2, "Three": 3, "Four": 4, "Five": 5}
        assert m["Three"] == 3
        assert m["Five"] == 5

    def test_dedup(self):
        df = pd.DataFrame({"title": ["A", "A", "B"], "price": [1, 1, 2]})
        assert len(df.drop_duplicates(subset=["title"])) == 2

    def test_null_filter(self):
        df = pd.DataFrame({"rating": [4.5, None, 3.2, None]})
        assert len(df.dropna(subset=["rating"])) == 2

    def test_string_trim(self):
        df = pd.DataFrame({"title": ["  Book A  "]})
        assert df["title"].str.strip()[0] == "Book A"

    def test_df_not_empty(self):
        assert len(pd.DataFrame({"title": ["A"]})) > 0

    def test_upper(self):
        df = pd.DataFrame({"lang": ["fr", "en"]})
        assert df["lang"].str.upper()[0] == "FR"

    def test_cast_float(self):
        df = pd.DataFrame({"rating": ["4.5", "3.2"]})
        df["rating"] = df["rating"].astype(float)
        assert df["rating"][0] == 4.5

class TestMinIO:
    def test_connection(self):
        c = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        assert c.bucket_exists("bronze")
        assert c.bucket_exists("silver")

    def test_bronze_has_data(self):
        c = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        assert len(list(c.list_objects("bronze", recursive=True))) > 0

    def test_silver_has_data(self):
        c = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        assert len(list(c.list_objects("silver", recursive=True))) > 0

    def test_bronze_books_exists(self):
        c = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        objects = [o.object_name for o in c.list_objects("bronze", prefix="books/", recursive=True)]
        assert len(objects) > 0

    def test_silver_books_exists(self):
        c = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        objects = [o.object_name for o in c.list_objects("silver", prefix="books/", recursive=True)]
        assert len(objects) > 0

    def test_minio_read_data(self):
        c = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin", secure=False)
        objects = list(c.list_objects("bronze", prefix="books/", recursive=True))
        response = c.get_object("bronze", objects[0].object_name)
        content = response.read().decode("utf-8")
        assert len(content) > 0

class TestSQLite:
    def test_db_exists(self):
        assert os.path.exists("data/library.db")

    def test_db_has_books(self):
        conn = sqlite3.connect("data/library.db")
        count = conn.execute("SELECT COUNT(1) FROM books").fetchone()[0]
        conn.close()
        assert count > 0

    def test_db_has_authors(self):
        conn = sqlite3.connect("data/library.db")
        count = conn.execute("SELECT COUNT(1) FROM authors").fetchone()[0]
        conn.close()
        assert count > 0

    def test_db_has_categories(self):
        conn = sqlite3.connect("data/library.db")
        count = conn.execute("SELECT COUNT(1) FROM categories").fetchone()[0]
        conn.close()
        assert count > 0

    def test_extract_returns_df(self):
        from scripts.extract.extract_sql import extract_from_sqlite
        df = extract_from_sqlite()
        assert len(df) > 0
        assert "title" in df.columns

    def test_extract_has_author(self):
        from scripts.extract.extract_sql import extract_from_sqlite
        df = extract_from_sqlite()
        assert "author" in df.columns

    def test_extract_has_category(self):
        from scripts.extract.extract_sql import extract_from_sqlite
        df = extract_from_sqlite()
        assert "category" in df.columns

    def test_create_database(self):
        from scripts.extract.extract_sql import create_database
        create_database()
        assert os.path.exists("data/library.db")

    def test_save_to_minio(self):
        from scripts.extract.extract_sql import extract_from_sqlite, save_to_minio
        df = extract_from_sqlite()
        filename = save_to_minio(df)
        assert "sql/" in filename
"""

with open("tests/test_pipeline.py", "w", encoding="utf-8") as f:
    f.write(content)
print("tests/test_pipeline.py cree avec succes !")
