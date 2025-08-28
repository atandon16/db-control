import sqlite3
import os
import time
import logging
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SQLiteBackup")

SOURCE_DB = "main.sqlite"
BACKUP_DIR = "backups"

os.makedirs(BACKUP_DIR, exist_ok=True)

def create_backup():
    try:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        backup_filename = os.path.join(BACKUP_DIR, f"main_backup_{timestamp}.sqlite")

        source_conn = sqlite3.connect(SOURCE_DB)
        backup_conn = sqlite3.connect(backup_filename)

        with backup_conn:
            source_conn.backup(backup_conn, pages=0, progress=progress_callback)

        logger.info(f"Backup created at {backup_filename}")

        source_conn.close()
        backup_conn.close()
    except sqlite3.Error as e:
        logger.error(f"SQLite error occurred: {e}")

def progress_callback(status, remaining, total):
    logger.info(f"Copied {total - remaining} of {total} pages...")

def cleanup_old_backups(days=14):
    try:
        cutoff_date = datetime.now() - timedelta(days=days)
        for filename in os.listdir(BACKUP_DIR):
            file_path = os.path.join(BACKUP_DIR, filename)
            if os.path.isfile(file_path):
                file_modified_time = datetime.fromtimestamp(os.path.getmtime(file_path))
                if file_modified_time < cutoff_date:
                    os.remove(file_path)
                    logger.info(f"Deleted old backup: {file_path}")
    except Exception as e:
        logger.error(f"Error while cleaning up old backups: {e}")

def run_backup_service(interval=3600):
    logger.info("Starting backup service.")
    while True:
        create_backup()
        cleanup_old_backups()
        logger.info(f"Next backup will run in {interval} seconds.")
        time.sleep(interval)

if __name__ == "__main__":
    run_backup_service(interval=(3600*12))