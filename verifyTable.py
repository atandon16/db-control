import asyncio
import logging
import sqlite3

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

db = sqlite3.connect('main.sqlite')
cursor = db.cursor()

CONCURRENCY_LIMIT = 5
semaphore = asyncio.Semaphore(CONCURRENCY_LIMIT)
BATCH_SIZE = 10 
REQUEST_DELAY = 1 
BATCH_DELAY = 10 

async def verify_table():
    logger.info("Verifying tables")
    tables = ['s1', 's2', 's3', 'ins']
    removed_users_count = 0

    for table in tables:
        cursor.execute(f'SELECT id FROM {table}')
        rows = cursor.fetchall()
        for i in range(0, len(rows), BATCH_SIZE):
            batch = rows[i:i + BATCH_SIZE]
            tasks = [process_user(row[0], table) for row in batch]

            results = await asyncio.gather(*tasks, return_exceptions=True)

            failed_users = [
                batch[idx][0] for idx, res in enumerate(results)
                if isinstance(res, Exception) or res == 0
            ]

            while failed_users:
                logger.info(f"Retrying {len(failed_users)} failed users.")
                await asyncio.sleep(20)
                retry_tasks = [process_user(user_id, table) for user_id in failed_users]
                retry_results = await asyncio.gather(*retry_tasks, return_exceptions=True)

                failed_users = [
                    failed_users[idx] for idx, res in enumerate(retry_results)
                    if isinstance(res, Exception) or res == 0
                ]

            removed_users_count += sum(res for res in results if not isinstance(res, Exception))

            await asyncio.sleep(BATCH_DELAY)

async def process_user(user_id, table):
    await semaphore.acquire()
    try:
        process = await asyncio.create_subprocess_exec(
            'node', 'verifyTable.js', str(user_id),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        stdout, stderr = await process.communicate()

        if stderr:
            stderr_str = stderr.decode().strip()
            logger.error(f"Error from Node.js script for user {user_id}: {stderr_str}")
            return 0

        stdout_str = stdout.decode().strip()
        if "remove" in stdout_str:
            remove_user_data(user_id)
            logger.info(f"Removed user {user_id} from table {table}")
            return 1
        else:
            logger.info(f"Did not remove user {user_id} from table {table}")
            return 2
    except Exception as e:
        logger.error(f"Error processing user {user_id}: {e}")
        return 0
    finally:
        semaphore.release()

def remove_user_data(user_id):
    try:
        tables = ["s1", "s2", "s3", "ins"]
        for table in tables:
            cursor.execute(f'DELETE FROM {table} WHERE id = ?', (user_id,))
        db.commit()
        logger.info(f"Removed {user_id} from the db")
    except sqlite3.Error as e:
        logger.error(f"An error occurred removing {user_id} from the db: {e}")
        return None

async def main():
    logger.info("verifyTable is running!")
    while True:
        await verify_table()
        await asyncio.sleep(86400)

if __name__ == "__main__":
    loop = asyncio.get_event_loop()
    loop.run_until_complete(main())