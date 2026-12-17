import os
import glob
import zipfile
import shutil
import sys
from datetime import datetime
from config import STAGING_DIR, EXTRACTED_DIR

STAGING_DIR = os.path.abspath(STAGING_DIR)
EXTRACTED_DIR = os.path.abspath(EXTRACTED_DIR)

os.makedirs(EXTRACTED_DIR, exist_ok=True)


def unzip_and_stage_files() -> bool:
    print("=== STEP 2: Extracting Archives and Staging CSVs ===")
    zip_files = glob.glob(os.path.join(STAGING_DIR, "*.zip"))
    raw_csv_files = glob.glob(os.path.join(STAGING_DIR, "*.csv"))
    archive_dir = os.path.join(STAGING_DIR, "archived_zips")
    os.makedirs(archive_dir, exist_ok=True)

    if not zip_files and not raw_csv_files:
        print("No new .zip or .csv files found in staging_files directory.")
        return True

    # 1. Process ZIP files
    if zip_files:
        print(f"Found {len(zip_files)} zip file(s) to process.")
        for zip_path in zip_files:
            filename = os.path.basename(zip_path)
            zip_basename = os.path.splitext(filename)[0] # Gets name without .zip
            
            # --- GUARD 1: Check for 0 KB empty files ---
            if os.path.getsize(zip_path) == 0:
                print(f"   ⚠️ Skipping empty 0 KB zip file: {filename}")
                shutil.move(zip_path, os.path.join(archive_dir, filename))
                continue

            # --- GUARD 2: Check for valid ZIP structure ---
            if not zipfile.is_zipfile(zip_path):
                print(f"   ✖ Skipping invalid/corrupted zip archive: {filename}")
                shutil.move(zip_path, os.path.join(archive_dir, filename))
                continue

            print(f" Extracting: {filename}...")
            
            try:
                new_csv_name = None
                with zipfile.ZipFile(zip_path, 'r') as zip_ref:
                    for inner_file in zip_ref.namelist():
                        if inner_file.endswith('.csv'):
                            # Extract the raw generic CSV
                            zip_ref.extract(inner_file, EXTRACTED_DIR)
                            
                            # Generate a 100% unique filename using the zip's date + current time
                            unique_time = datetime.now().strftime("%H%M%S")
                            new_csv_name = f"{zip_basename}_{unique_time}.csv"
                            
                            old_path = os.path.join(EXTRACTED_DIR, inner_file)
                            new_path = os.path.join(EXTRACTED_DIR, new_csv_name)
                            
                            # Rename it safely
                            if os.path.exists(new_path):
                                os.remove(new_path)
                            os.rename(old_path, new_path)
                            
                if new_csv_name:
                    print(f"   ✔ Extracted and renamed to {new_csv_name}")
                shutil.move(zip_path, os.path.join(archive_dir, filename))
            except Exception as e:
                print(f"   ✖ Failed to extract {filename}: {e}")
                # Move to archived_zips anyway so it won't crash future loop runs repeatedly
                shutil.move(zip_path, os.path.join(archive_dir, filename))
                continue

    # 2. Process standalone CSV files
    if raw_csv_files:
        print(f"Found {len(raw_csv_files)} uncompressed csv file(s) to move.")
        for csv_path in raw_csv_files:
            filename = os.path.basename(csv_path)
            csv_basename = os.path.splitext(filename)[0]

            # --- GUARD 3: Skip uncompressed 0 KB CSV files ---
            if os.path.getsize(csv_path) == 0:
                print(f"   ⚠️ Skipping empty 0 KB uncompressed CSV: {filename}")
                os.remove(csv_path)
                continue

            print(f" Moving CSV: {filename}...")
            
            try:
                # Give raw CSVs a unique time stamp too just to be safe
                unique_time = datetime.now().strftime("%H%M%S")
                new_csv_name = f"{csv_basename}_{unique_time}.csv"
                new_path = os.path.join(EXTRACTED_DIR, new_csv_name)
                
                shutil.move(csv_path, new_path)
                print(f"   ✔ Moved and renamed to {new_csv_name}")
            except Exception as e:
                print(f"   ✖ Failed to move {filename}: {e}")
                continue

    return True


if __name__ == "__main__":
    success = unzip_and_stage_files()
    sys.exit(0 if success else 1)