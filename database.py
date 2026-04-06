import aiosqlite
import logging
from typing import Optional, List, Dict, Any

# START_MODULE_CONTRACT
# PURPOSE: SQLite хранение состояния: сотрудники, поздравления, модерация, пинги, лог
# SCOPE: Async CRUD для таблиц employees, congratulations, admin_pings, processing_log
# DEPENDS: M-CONFIG
# LINKS: M-DB (knowledge-graph.xml)
# END_MODULE_CONTRACT

logger = logging.getLogger(__name__)


class Database:
    def __init__(self, db_path: str):
        self.db_path = db_path

    async def _connect(self) -> aiosqlite.Connection:
        """Create connection with PRAGMA settings applied."""
        db = await aiosqlite.connect(self.db_path)
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute("PRAGMA busy_timeout=5000")
        await db.execute("PRAGMA foreign_keys=ON")
        return db

    # START_BLOCK_INIT_DB
    async def init_db(self):
        db = await self._connect()
        try:
            await db.execute('''
                CREATE TABLE IF NOT EXISTS employees (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    full_name TEXT NOT NULL UNIQUE,
                    telegram_id INTEGER UNIQUE,
                    department TEXT,
                    is_active BOOLEAN DEFAULT 1
                )
            ''')
            await db.execute('''
                CREATE TABLE IF NOT EXISTS congratulations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    employee_id INTEGER NOT NULL,
                    congrats_date TEXT NOT NULL,
                    status TEXT DEFAULT 'pending' CHECK(status IN ('pending','approved','sending','rejected','sent','failed')),
                    moderation_message_id INTEGER,
                    text TEXT,
                    llm_history TEXT,
                    sent_at TEXT,
                    display_name TEXT DEFAULT NULL,
                    FOREIGN KEY(employee_id) REFERENCES employees(id) ON DELETE CASCADE
                )
            ''')
            await db.execute('''
                CREATE TABLE IF NOT EXISTS admin_pings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    congratulation_id INTEGER NOT NULL,
                    ping_date TEXT NOT NULL,
                    admin_id INTEGER,
                    FOREIGN KEY(congratulation_id) REFERENCES congratulations(id) ON DELETE CASCADE
                )
            ''')
            await db.execute('''
                CREATE TABLE IF NOT EXISTS processing_log (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    employee_id INTEGER NOT NULL,
                    process_date TEXT NOT NULL,
                    status TEXT DEFAULT 'started',
                    error_text TEXT,
                    FOREIGN KEY(employee_id) REFERENCES employees(id) ON DELETE CASCADE
                )
            ''')

            # Migrate: drop old unique index that prevents multiple variants
            try:
                await db.execute('DROP INDEX IF EXISTS idx_congrats_unique')
            except Exception:
                pass

            await db.execute('CREATE UNIQUE INDEX IF NOT EXISTS idx_processed_today ON processing_log(employee_id, process_date)')
            await db.execute('CREATE INDEX IF NOT EXISTS idx_congrats_status ON congratulations(status)')
            await db.execute('CREATE INDEX IF NOT EXISTS idx_congrats_date ON congratulations(congrats_date)')
            await db.execute('CREATE INDEX IF NOT EXISTS idx_congrats_emp ON congratulations(employee_id)')
            await db.execute('CREATE INDEX IF NOT EXISTS idx_pings_congrats ON admin_pings(congratulation_id)')

            # Migrate: add display_name column if missing
            try:
                cols = await db.execute("PRAGMA table_info(congratulations)")
                col_rows = await cols.fetchall()
                col_names = [row[1] for row in col_rows]
                if 'display_name' not in col_names:
                    await db.execute("ALTER TABLE congratulations ADD COLUMN display_name TEXT DEFAULT NULL")
                    logger.info("Migration: added display_name column to congratulations")
            except Exception as e:
                logger.warning(f"Migration display_name skipped: {e}")

            # Migrate: recreate congratulations table if 'sending' status missing
            try:
                existing = await db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='congratulations'")
                row = await existing.fetchone()
                if row and row[0] and 'sending' not in row[0]:
                    logger.info("Migrating congratulations table to add 'sending' status...")
                    await db.execute("ALTER TABLE congratulations RENAME TO congratulations_old")
                    await db.execute('''
                        CREATE TABLE congratulations (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            employee_id INTEGER NOT NULL,
                            congrats_date TEXT NOT NULL,
                            status TEXT DEFAULT 'pending' CHECK(status IN ('pending','approved','sending','rejected','sent','failed')),
                            moderation_message_id INTEGER,
                            text TEXT,
                            llm_history TEXT,
                            sent_at TEXT,
                            display_name TEXT DEFAULT NULL,
                            FOREIGN KEY(employee_id) REFERENCES employees(id) ON DELETE CASCADE
                        )
                    ''')
                    await db.execute('''
                        INSERT INTO congratulations (id, employee_id, congrats_date, status, moderation_message_id, text, llm_history, sent_at)
                        SELECT id, employee_id, congrats_date, status, moderation_message_id, text, llm_history, sent_at FROM congratulations_old
                    ''')
                    await db.execute("DROP TABLE IF EXISTS congratulations_old")
                    logger.info("Migration complete")
            except Exception as e:
                logger.warning(f"Migration sending skipped: {e}")

            await db.commit()
        finally:
            await db.close()
    # END_BLOCK_INIT_DB

    # START_BLOCK_EMPLOYEE_CRUD
    async def upsert_employee(self, full_name: str, telegram_id: Optional[int], department: str, is_active: bool = True) -> int:
        db = await self._connect()
        try:
            cursor = await db.execute('SELECT id, telegram_id FROM employees WHERE full_name = ?', (full_name,))
            row = await cursor.fetchone()
            if row:
                emp_id = row[0]
                # Only update telegram_id if new value is not None
                if telegram_id is not None:
                    await db.execute('UPDATE employees SET department = ?, is_active = ?, telegram_id = ? WHERE id = ?', (department, is_active, telegram_id, emp_id))
                else:
                    await db.execute('UPDATE employees SET department = ?, is_active = ? WHERE id = ?', (department, is_active, emp_id))
                await db.commit()
                return emp_id
            else:
                cursor = await db.execute(
                    'INSERT OR IGNORE INTO employees (full_name, telegram_id, department, is_active) VALUES (?, ?, ?, ?)',
                    (full_name, telegram_id, department, is_active)
                )
                await db.commit()
                if cursor.rowcount == 0:
                    # Race condition: another coroutine inserted, fetch existing
                    cursor = await db.execute('SELECT id FROM employees WHERE full_name = ?', (full_name,))
                    row = await cursor.fetchone()
                    return row[0] if row else -1
                return cursor.lastrowid
        finally:
            await db.close()
    # END_BLOCK_EMPLOYEE_CRUD

    # START_BLOCK_CONGRATULATION_CRUD
    async def create_congratulation(self, employee_id: int, congrats_date: str) -> int:
        db = await self._connect()
        try:
            cursor = await db.execute('''
                INSERT INTO congratulations (employee_id, congrats_date)
                VALUES (?, ?)
            ''', (employee_id, congrats_date))
            await db.commit()
            return cursor.lastrowid if cursor.lastrowid else -1
        finally:
            await db.close()

    async def update_congratulation_status(self, congrats_id: int, status: str):
        db = await self._connect()
        try:
            await db.execute('UPDATE congratulations SET status = ? WHERE id = ?', (status, congrats_id))
            await db.commit()
        finally:
            await db.close()

    async def update_congratulation_moderation_message(self, congrats_id: int, message_id: int):
        db = await self._connect()
        try:
            await db.execute('UPDATE congratulations SET moderation_message_id = ? WHERE id = ?', (message_id, congrats_id))
            await db.commit()
        finally:
            await db.close()

    async def update_congratulation_sent_at(self, congrats_id: int, sent_at: str):
        db = await self._connect()
        try:
            await db.execute('UPDATE congratulations SET sent_at = ? WHERE id = ?', (sent_at, congrats_id))
            await db.commit()
        finally:
            await db.close()

    async def claim_congratulation(self, congrats_id: int) -> bool:
        """Atomically claim a congratulation for sending. Returns True if claimed."""
        db = await self._connect()
        try:
            cursor = await db.execute('''
                UPDATE congratulations SET status = 'sending'
                WHERE id = ? AND status = 'approved'
            ''', (congrats_id,))
            await db.commit()
            return cursor.rowcount > 0
        finally:
            await db.close()

    async def get_approved_unsent(self) -> List[Dict[str, Any]]:
        db = await self._connect()
        try:
            db.row_factory = aiosqlite.Row
            cursor = await db.execute('''
                SELECT c.id, c.employee_id, c.congrats_date, c.status, c.moderation_message_id,
                       c.text, c.llm_history, c.sent_at, c.display_name,
                       e.full_name, e.department,
                       COALESCE(c.display_name, e.full_name) as resolved_display_name
                FROM congratulations c
                JOIN employees e ON c.employee_id = e.id
                WHERE c.status = 'approved' AND c.sent_at IS NULL
                ORDER BY c.id ASC
            ''')
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]
        finally:
            await db.close()

    async def get_last_sent_time(self) -> Optional[str]:
        db = await self._connect()
        try:
            cursor = await db.execute('SELECT MAX(sent_at) FROM congratulations WHERE status = ?', ('sent',))
            row = await cursor.fetchone()
            return row[0] if row else None
        finally:
            await db.close()

    async def get_sent_today_count(self, today_date_str: str) -> int:
        db = await self._connect()
        try:
            cursor = await db.execute('''
                SELECT COUNT(*) FROM congratulations
                WHERE status = 'sent' AND congrats_date = ?
            ''', (today_date_str,))
            row = await cursor.fetchone()
            return row[0] if row else 0
        finally:
            await db.close()

    async def get_other_pending_for_employee(self, employee_id: int, congrats_date: str, exclude_id: int) -> List[Dict[str, Any]]:
        db = await self._connect()
        try:
            db.row_factory = aiosqlite.Row
            cursor = await db.execute('''
                SELECT id, moderation_message_id FROM congratulations
                WHERE employee_id = ? AND congrats_date = ? AND status = 'pending' AND id != ?
            ''', (employee_id, congrats_date, exclude_id))
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]
        finally:
            await db.close()

    async def get_congratulation(self, congrats_id: int) -> Optional[Dict[str, Any]]:
        db = await self._connect()
        try:
            db.row_factory = aiosqlite.Row
            cursor = await db.execute('''
                SELECT c.id, c.employee_id, c.congrats_date, c.status, c.moderation_message_id,
                       c.text, c.llm_history, c.sent_at, c.display_name,
                       e.full_name, e.department
                FROM congratulations c
                JOIN employees e ON c.employee_id = e.id
                WHERE c.id = ?
            ''', (congrats_id,))
            row = await cursor.fetchone()
            return dict(row) if row else None
        finally:
            await db.close()

    async def get_variant_number(self, employee_id: int, congrats_date: str) -> int:
        db = await self._connect()
        try:
            cursor = await db.execute('''
                SELECT COUNT(*) FROM congratulations
                WHERE employee_id = ? AND congrats_date = ?
            ''', (employee_id, congrats_date))
            row = await cursor.fetchone()
            return row[0] if row else 0
        finally:
            await db.close()

    async def set_display_name(self, congrats_id: int, display_name: str):
        db = await self._connect()
        try:
            await db.execute('UPDATE congratulations SET display_name = ? WHERE id = ?', (display_name, congrats_id))
            await db.commit()
        finally:
            await db.close()

    async def update_congratulation_text(self, congrats_id: int, text: str, llm_history: str):
        db = await self._connect()
        try:
            await db.execute('''
                UPDATE congratulations
                SET text = ?, llm_history = ?
                WHERE id = ?
            ''', (text, llm_history, congrats_id))
            await db.commit()
        finally:
            await db.close()

    async def has_sent_for_employee_today(self, employee_id: int, today_date_str: str) -> bool:
        """Check if employee already has a sent congratulation today."""
        db = await self._connect()
        try:
            cursor = await db.execute('''
                SELECT 1 FROM congratulations
                WHERE employee_id = ? AND congrats_date = ? AND status = 'sent'
                LIMIT 1
            ''', (employee_id, today_date_str))
            row = await cursor.fetchone()
            return row is not None
        finally:
            await db.close()

    async def get_unsent_for_employee_names(self, today_date_str: str) -> List[Dict[str, Any]]:
        """Get all pending/approved congrats for today with employee names."""
        db = await self._connect()
        try:
            db.row_factory = aiosqlite.Row
            cursor = await db.execute('''
                SELECT c.id, c.status, e.full_name
                FROM congratulations c
                JOIN employees e ON c.employee_id = e.id
                WHERE c.congrats_date = ? AND c.status IN ('pending', 'approved')
            ''', (today_date_str,))
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]
        finally:
            await db.close()
    # END_BLOCK_CONGRATULATION_CRUD

    # START_BLOCK_ADMIN_PINGS
    async def create_ping(self, congratulation_id: int, ping_date: str, admin_id: Optional[int] = None):
        db = await self._connect()
        try:
            await db.execute('''
                INSERT INTO admin_pings (congratulation_id, ping_date, admin_id)
                VALUES (?, ?, ?)
            ''', (congratulation_id, ping_date, admin_id))
            await db.commit()
        finally:
            await db.close()

    async def get_last_ping_time(self, congratulation_id: int) -> Optional[str]:
        db = await self._connect()
        try:
            cursor = await db.execute('''
                SELECT MAX(ping_date) FROM admin_pings WHERE congratulation_id = ?
            ''', (congratulation_id,))
            row = await cursor.fetchone()
            return row[0] if row else None
        finally:
            await db.close()
    # END_BLOCK_ADMIN_PINGS

    # START_BLOCK_PROCESSING_LOG
    async def log_processing(self, employee_id: int, process_date: str, status: str = 'started', error_text: Optional[str] = None):
        db = await self._connect()
        try:
            await db.execute('''
                INSERT INTO processing_log (employee_id, process_date, status, error_text)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(employee_id, process_date) DO UPDATE SET
                    status = excluded.status,
                    error_text = excluded.error_text
            ''', (employee_id, process_date, status, error_text))
            await db.commit()
        finally:
            await db.close()

    async def is_processed_today(self, employee_id: int, process_date: str) -> bool:
        db = await self._connect()
        try:
            cursor = await db.execute('''
                SELECT 1 FROM processing_log
                WHERE employee_id = ? AND process_date = ? AND status IN ('started', 'completed')
            ''', (employee_id, process_date))
            row = await cursor.fetchone()
            return row is not None
        finally:
            await db.close()

    async def get_congratulation_history(self, congrats_id: int) -> str:
        db = await self._connect()
        try:
            cursor = await db.execute('SELECT llm_history FROM congratulations WHERE id = ?', (congrats_id,))
            row = await cursor.fetchone()
            return row[0] if row and row[0] else "[]"
        finally:
            await db.close()
    # END_BLOCK_PROCESSING_LOG

    async def get_pending_congrats(self) -> List[Dict[str, Any]]:
        """Get all pending congratulations with employee info for admin ping reminders."""
        db = await self._connect()
        try:
            db.row_factory = aiosqlite.Row
            cursor = await db.execute('''
                SELECT c.id, c.moderation_message_id, c.text, c.employee_id,
                       e.full_name, e.department
                FROM congratulations c
                JOIN employees e ON c.employee_id = e.id
                WHERE c.status = 'pending'
                ORDER BY c.id ASC
            ''')
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]
        finally:
            await db.close()
