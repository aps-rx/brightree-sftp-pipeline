import os
from pathlib import Path
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# Base project directory path
BASE_DIR = Path(__file__).resolve().parent

# Brightree SFTP Credentials
BRIGHTREE_USER = os.getenv("BRIGHTREE_USERNAME")
BRIGHTREE_PASS = os.getenv("BRIGHTREE_PASSWORD")

# Pipeline Working Directories (Absolute Paths)
STAGING_DIR = BASE_DIR / "staging_files"
EXTRACTED_DIR = BASE_DIR / "extracted_csvs"

# Ensure directories exist upon import
STAGING_DIR.mkdir(parents=True, exist_ok=True)
EXTRACTED_DIR.mkdir(parents=True, exist_ok=True)

# PostgreSQL Database Connection Parameters
DB_CONN = {
    "dbname": os.getenv("DB_NAME", "brightree_db"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
    "host": os.getenv("DB_HOST", "127.0.0.1"),
    "port": int(os.getenv("DB_PORT", 5432))
}