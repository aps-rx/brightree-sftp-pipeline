import os
import sys
import time
import stat
import hashlib
import json
import subprocess
import argparse
from pathlib import Path
from datetime import datetime
import paramiko

# Import configuration from config.py
from config import BRIGHTREE_USER, BRIGHTREE_PASS, STAGING_DIR

# ==========================================
# SFTP WATCHER CONFIGURATION (READ-ONLY MODE)
# ==========================================
SFTP_HOST = "sftp.brightree.net"
SFTP_PORT = 22
SFTP_USER = BRIGHTREE_USER
SFTP_PASSWORD = BRIGHTREE_PASS

REMOTE_DIR = "/"
POLL_INTERVAL_SECONDS = 15  # 15-second polling interval

LOCAL_STAGING_DIR = Path(STAGING_DIR)
STATE_FILE = Path(__file__).parent / ".file_tracker_state.json"

# Explicit folder ignore list based on SFTP root inspection
IGNORED_DIRS = {".", "..", "full", "processed", "reviewfiles"}


def load_state() -> dict:
    """Loads local state ledger containing processed file fingerprints."""
    if STATE_FILE.exists():
        try:
            with open(STATE_FILE, "r") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_state(state: dict):
    """Saves updated file fingerprints to local disk."""
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def compute_sha256(filepath: Path) -> str:
    """Calculates SHA-256 hash of a local file."""
    hasher = hashlib.sha256()
    with open(filepath, "rb") as f:
        while chunk := f.read(8192):
            hasher.update(chunk)
    return hasher.hexdigest()


def run_pipeline_stages(filepath: Path) -> bool:
    """Executes Stage 2 (extraction) and Stage 3 (PostgreSQL load)."""
    start_time = datetime.now()
    print("\n" + "=" * 65)
    print(f" 🚀 INGESTION EVENT STARTED | {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f" Target File: {filepath.name}")
    print("=" * 65)
    
    python_exec = sys.executable

    # Execute Stage 2: Extract ZIPs
    res2 = subprocess.run([python_exec, "2_extract_and_ingest.py"])
    if res2.returncode != 0:
        print(f" ❌ Stage 2 (Extraction) failed with exit code {res2.returncode}")
        print("=" * 65 + "\n")
        return False

    # Execute Stage 3: Transform & Database Load
    res3 = subprocess.run([python_exec, "3_transform_and_load.py"])
    if res3.returncode != 0:
        print(f" ❌ Stage 3 (DB Load) failed with exit code {res3.returncode}")
        print("=" * 65 + "\n")
        return False

    elapsed = (datetime.now() - start_time).total_seconds()
    print(f" ✔ Ingestion Complete for {filepath.name} (Duration: {elapsed:.2f}s)")
    print("=" * 65 + "\n")
    return True


def poll_sftp_for_changes(dry_run: bool = False):
    """Polls SFTP metadata, downloads new files, and tracks state locally (STRICTLY READ-ONLY)."""
    LOCAL_STAGING_DIR.mkdir(parents=True, exist_ok=True)
    state = load_state()
    
    prefix = "[TEST MODE] " if dry_run else ""
    transport = None

    try:
        transport = paramiko.Transport((SFTP_HOST, SFTP_PORT))
        transport.connect(username=SFTP_USER, password=SFTP_PASSWORD)
        sftp = paramiko.SFTPClient.from_transport(transport)
        
        sftp.chdir(REMOTE_DIR)
            
        # Read remote metadata ONLY
        remote_attr_list = sftp.listdir_attr()
        current_time = time.time()
        
        new_or_updated_files = []
        
        for attr in remote_attr_list:
            filename = attr.filename
            
            # Skip subdirectories and pointer entries
            if stat.S_ISDIR(attr.st_mode) or filename.lower() in IGNORED_DIRS:
                continue
            
            # Filter target extensions
            if not filename.lower().endswith(('.zip', '.csv')):
                continue
                
            remote_size = attr.st_size
            remote_mtime = attr.st_mtime
            
            # Guard against files actively being written (modified in last 3s)
            if (current_time - remote_mtime) < 3:
                continue
            
            previous_record = state.get(filename)
            
            if (previous_record is None or 
                previous_record.get("mtime") != remote_mtime or 
                previous_record.get("size") != remote_size):
                
                new_or_updated_files.append((filename, remote_mtime, remote_size))
            else:
                if dry_run:
                    print(f"   ℹ️  [UNCHANGED] {filename} ({remote_size / 1024:.1f} KB) matches state ledger.")

        if not new_or_updated_files:
            if dry_run:
                print(f"[{datetime.now().strftime('%H:%M:%S')}] {prefix}No new or updated root files detected.")
            return

        print(f"\n[{datetime.now().strftime('%H:%M:%S')}] 🚨 Found {len(new_or_updated_files)} new/updated file(s) in SFTP root:")

        for filename, mtime, size in new_or_updated_files:
            remote_path = f"{REMOTE_DIR.rstrip('/')}/{filename}"
            local_path = LOCAL_STAGING_DIR / filename
            
            if dry_run:
                print(f"  [DRY RUN] Target file detected: {filename} ({size / 1024:.1f} KB)")
                print(f"  [DRY RUN] Would download to: {local_path}")
                continue

            print(f"  --> Downloading {filename} ({size / 1024:.1f} KB)...")
            
            try:
                sftp.get(remote_path, str(local_path))
            except (IOError, OSError, FileNotFoundError):
                print(f"  ⚠️ [SKIPPED] File moved or deleted externally prior to completion: {filename}")
                continue
            
            content_hash = compute_sha256(local_path)
            prev_hash = state.get(filename, {}).get("sha256")
            
            if prev_hash == content_hash:
                print(f"  ℹ️ Content hash unchanged for {filename}. Skipping database load.")
                pipeline_success = True
            else:
                print(f"  ✓ Saved to local staging: {local_path} (Hash: {content_hash[:8]}...)")
                pipeline_success = run_pipeline_stages(local_path)

            # Update LOCAL state ledger only (NO REMOTE SFTP CALLS)
            if pipeline_success:
                state[filename] = {
                    "size": size,
                    "mtime": mtime,
                    "sha256": content_hash,
                    "last_processed": datetime.now().isoformat()
                }
                save_state(state)
                print(f"  🔒 [READ-ONLY] Local state ledger updated for {filename}. Remote file left untouched.")
            else:
                print(f"  ⚠️ Pipeline failed for {filename}. State ledger not updated; will retry next cycle.")

    except Exception as e:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] ⚠️ Polling error: {e}")
    finally:
        if transport and transport.is_active():
            transport.close()


def run_standalone_test():
    """Executes a single diagnostic dry-run test."""
    print("==================================================")
    print(" RUNNING WATCHER STANDALONE TEST MODE (READ-ONLY)")
    print("==================================================")
    print(f" Target Host : {SFTP_HOST}:{SFTP_PORT}")
    print(f" Username    : {SFTP_USER}")
    print(f" Staging Dir : {LOCAL_STAGING_DIR.resolve()}")
    print(f" State Ledger: {STATE_FILE.resolve()}")
    print("--------------------------------------------------")
    
    poll_sftp_for_changes(dry_run=True)
    
    print("\n==================================================")
    print(" TEST COMPLETED (Zero state or remote changes made)")
    print("==================================================")


def main():
    parser = argparse.ArgumentParser(description="Smart SFTP Read-Only Continuous Watcher")
    parser.add_argument(
        "--test", 
        action="store_true", 
        help="Run a single audit test without downloading files or running ETL."
    )
    args = parser.parse_args()

    if args.test:
        run_standalone_test()
        sys.exit(0)

    print(f"==================================================")
    print(f" Smart SFTP Continuous Watcher Active (READ-ONLY)")
    print(f" User: {SFTP_USER}")
    print(f" Staging: {LOCAL_STAGING_DIR}")
    print(f" Polling Frequency: Every {POLL_INTERVAL_SECONDS} seconds")
    print(f" Ignored Subfolders: {', '.join(IGNORED_DIRS)}")
    print(f" Mode: 100% Read-Only (No remote file moves/deletes)")
    print(f"==================================================")
    
    while True:
        print(f"[{datetime.now().strftime('%H:%M:%S')}] 🔍 Polling SFTP root...", end="\r")
        poll_sftp_for_changes(dry_run=False)
        time.sleep(POLL_INTERVAL_SECONDS)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n👋 SFTP Watcher process stopped cleanly by user.")
        sys.exit(0)