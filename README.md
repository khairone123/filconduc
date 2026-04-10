# Pipeline ETL Industrialisé

## Présentation

Pipeline ETL complet permettant la collecte automatisée de données depuis 3 sources distinctes, leur transformation via des traitements distribués PySpark, et leur stockage dans une architecture data lakehouse (Bronze/Silver) sur MinIO.

## Architecture

```
Sources de données
├── books.toscrape.com    (Web scraping)
├── GoodBooks CSV         (Fichier CSV - 10 000 livres)
└── SQLite local          (Base de données SQL)
         │
         ▼
    Bronze Layer (MinIO)
    données brutes partitionnées par source
         │
         ▼
    PySpark Transformations
    nettoyage, typage, dédoublonnage
         │
         ▼
    Silver Layer (MinIO)
    données propres et structurées
         │
         ▼
    Orchestrateur ETL
    retry automatique, logging structuré
```

## Technologies

| Composant | Technologie |
|-----------|-------------|
| Extraction | Python, BeautifulSoup, Requests, Pandas |
| Transformation | PySpark 3.4.1 |
| Stockage | MinIO (S3-compatible) |
| Orchestration | Orchestrateur Python custom (retry, logging) |
| Tests | pytest + pytest-cov |
| Base de données | SQLite |

## Structure du Projet

```
etl_project/
├── dags/
│   └── etl_pipeline.py       # Orchestrateur principal
├── scripts/
│   ├── extract/
│   │   ├── scraper_books.py  # Scraping books.toscrape.com
│   │   ├── extract_csv.py    # Extraction CSV GoodBooks
│   │   └── extract_sql.py    # Extraction SQLite
│   └── transform/
│       └── transform.py      # Transformations PySpark
├── tests/
│   └── test_pipeline.py      # Tests unitaires (32 tests)
├── data/
│   └── library.db            # Base SQLite locale
├── logs/                     # Logs structurés du pipeline
├── requirements.txt
└── README.md
```

## Installation

### Prérequis

- Python 3.11+
- Java 11+ (requis par PySpark)
- MinIO Server

### Installation des dépendances

```bash
pip install requests beautifulsoup4 lxml pandas boto3 pytest pytest-cov python-dotenv minio pyspark==3.4.1
```

### Démarrage de MinIO

```bash
# Windows
.\minio.exe server .\data --console-address ":9001"
```

Interface disponible sur http://localhost:9001 (minioadmin/minioadmin)

### Initialisation des buckets

```python
from minio import Minio
client = Minio('localhost:9000', access_key='minioadmin', secret_key='minioadmin', secure=False)
for bucket in ['bronze', 'silver']:
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
```

## Utilisation

### Lancer le pipeline complet

```bash
python -c "
import sys
sys.path.insert(0, r'C:\etl_project')
import os
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

from scripts.extract.scraper_books import scrape_books, save_to_minio as s1
from scripts.extract.extract_csv import download_csv, save_to_minio as s2
from scripts.extract.extract_sql import create_database, extract_from_sqlite, save_to_minio as s3
from scripts.transform.transform import get_spark, transform_books_scraper, transform_goodbooks, transform_sqlite

s1(scrape_books(max_pages=5))
s2(download_csv())
create_database(); s3(extract_from_sqlite())

spark = get_spark()
spark.sparkContext.setLogLevel('ERROR')
transform_books_scraper(spark)
transform_goodbooks(spark)
transform_sqlite(spark)
spark.stop()
"
```

Ou via l'orchestrateur :

```bash
python dags/etl_pipeline.py
```

### Lancer les tests

```bash
python -m pytest tests/ -v --cov=scripts --cov-report=term-missing
```

## Sources de Données

### Source 1 — Web Scraping (books.toscrape.com)
- Extraction des titres, prix, notes et disponibilités
- 100 livres sur 5 pages
- Stocké dans `bronze/books/`

### Source 2 — CSV GoodBooks
- Dataset de 10 000 livres (GoodReads)
- Colonnes : titre, auteur, note moyenne, nombre de ratings
- Stocké dans `bronze/csv/`

### Source 3 — Base SQLite
- 10 livres avec auteurs, catégories et métadonnées
- Jointure SQL entre 3 tables (books, authors, categories)
- Stocké dans `bronze/sql/`

## Transformations PySpark

Pour chaque source :
- Nettoyage des chaînes (trim, upper/lower)
- Conversion des types (float, integer, boolean)
- Suppression des doublons
- Filtrage des valeurs nulles
- Ajout des métadonnées (transformed_at, source)

## Critères de Validation

### Fonctionnels ✅
- [x] Extraction depuis 3 sources différentes
- [x] Transformation avec gestion des erreurs
- [x] Chargement dans MinIO avec partitionnement
- [x] Orchestration automatisée avec retry
- [x] Gestion des reprises sur échec

### Techniques ✅
- [x] Code versionné sur Git
- [x] Tests avec coverage > 80% (extract)
- [x] Configuration externalisée (.env)
- [x] Logging structuré
- [x] 32 tests unitaires — 32 passants

## Monitoring

Les logs sont sauvegardés dans `logs/pipeline_YYYYMMDD_HHMMSS.log` à chaque exécution.

Format : `%(asctime)s - %(levelname)s - [%(name)s] - %(message)s`

## Auteur

Projet de synthèse — Pipeline ETL Industrialisé
"# filconduc" 
