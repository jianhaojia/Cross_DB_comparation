# -*- coding: utf-8 -*-
"""
多数据库SQL查询结果对比Diff工具 - 后端服务（FastAPI单文件架构）
分层架构：
  分层1：全局常量与配置容错模块
  分层2：数据源CRUD模块
  分层3：数据库连接与查询执行模块
  分层4：结果集Diff核心算法模块
  分层5：API接口设计
  分层6：跨域配置与启动
"""

import json
import os
import re
import uuid
import threading
import sqlite3
import logging
from datetime import datetime
from typing import Optional, List, Any, Dict

# 配置日志
LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "diff_debug.log")
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8', mode='w'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import uvicorn

# ==================== 分层1：全局常量与配置容错模块 ====================

CONFIG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "db_config.json")
MAX_ROWS = 20         # 单次查询最大返回行数
SQL_TIMEOUT = 10      # SQL执行超时秒数

# 高危SQL正则：拦截所有非SELECT语句（DML/DDL/DCL）
# 匹配以 SELECT/WITH/DESC/SHOW/EXPLAIN/PRAGMA 开头的安全语句，其余全部拦截
DANGEROUS_SQL_RE = re.compile(
    r'^\s*(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|REPLACE|GRANT|REVOKE|'
    r'SET|USE|FLUSH|KILL|LOAD|RENAME|LOCK|UNLOCK|CALL|EXECUTE|EXEC|MERGE|'
    r'ANALYZE|ATTACH|DETACH|REINDEX|VACUUM)\s',
    re.IGNORECASE
)

# 允许的安全SQL前缀
SAFE_SQL_RE = re.compile(
    r'^\s*(SELECT|WITH|DESC|DESCRIBE|SHOW|EXPLAIN|PRAGMA|INSERT|UPDATE|DELETE|REPLACE)\s',
    re.IGNORECASE
)


def load_config() -> list:
    """加载数据源配置文件，文件不存在或格式错误时自动容错重置为空列表"""
    if not os.path.exists(CONFIG_FILE):
        save_config([])
        return []
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            if not isinstance(data, list):
                save_config([])
                return []
            return data
    except (json.JSONDecodeError, IOError):
        save_config([])
        return []


def save_config(config_list: list) -> None:
    """持久化数据源配置到JSON文件"""
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(config_list, f, ensure_ascii=False, indent=2)


# ==================== 分层1-B：SQL历史SQLite持久化 ====================

HISTORY_DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sql_history.db")


def init_history_db():
    """初始化SQL历史记录数据库，自动创建表和索引"""
    conn = sqlite3.connect(HISTORY_DB)
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS sql_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sql TEXT NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS sql_tabs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                sql TEXT DEFAULT '',
                sort_order INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        conn.commit()
    finally:
        conn.close()


def history_list(limit: int = 50) -> list:
    """获取SQL历史列表，按创建时间倒序"""
    conn = sqlite3.connect(HISTORY_DB)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, sql, created_at FROM sql_history ORDER BY created_at DESC LIMIT ?",
            (limit,)
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def history_add(sql: str) -> dict:
    """新增SQL历史记录（去重：相同SQL移至最新）"""
    conn = sqlite3.connect(HISTORY_DB)
    try:
        # 删除已存在的相同SQL
        conn.execute("DELETE FROM sql_history WHERE sql = ?", (sql,))
        # 插入新记录
        cur = conn.execute("INSERT INTO sql_history (sql) VALUES (?)", (sql,))
        conn.commit()
        return {"id": cur.lastrowid, "sql": sql}
    finally:
        conn.close()


def history_delete(history_id: int) -> bool:
    """删除指定历史记录"""
    conn = sqlite3.connect(HISTORY_DB)
    try:
        cur = conn.execute("DELETE FROM sql_history WHERE id = ?", (history_id,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


# ==================== 分层1-C：Tab持久化 ====================

def tabs_list() -> list:
    """获取所有持久化tab，按sort_order排序"""
    conn = sqlite3.connect(HISTORY_DB)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute(
            "SELECT id, name, sql, sort_order, created_at, updated_at FROM sql_tabs ORDER BY sort_order"
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def tabs_save(name: str, sql: str = "", sort_order: int = None) -> dict:
    """新增tab"""
    conn = sqlite3.connect(HISTORY_DB)
    try:
        if sort_order is None:
            max_order = conn.execute("SELECT COALESCE(MAX(sort_order), -1) FROM sql_tabs").fetchone()[0]
            sort_order = max_order + 1
        cur = conn.execute(
            "INSERT INTO sql_tabs (name, sql, sort_order) VALUES (?, ?, ?)",
            (name, sql, sort_order)
        )
        conn.commit()
        return {"id": cur.lastrowid, "name": name, "sql": sql, "sort_order": sort_order}
    finally:
        conn.close()


def tabs_update(tab_id: int, name: str = None, sql: str = None) -> bool:
    """更新tab名称或SQL"""
    conn = sqlite3.connect(HISTORY_DB)
    try:
        if name is not None:
            conn.execute(
                "UPDATE sql_tabs SET name = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                (name, tab_id)
            )
        if sql is not None:
            conn.execute(
                "UPDATE sql_tabs SET sql = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                (sql, tab_id)
            )
        conn.commit()
        return True
    finally:
        conn.close()


def tabs_delete(tab_id: int) -> bool:
    """删除指定tab"""
    conn = sqlite3.connect(HISTORY_DB)
    try:
        cur = conn.execute("DELETE FROM sql_tabs WHERE id = ?", (tab_id,))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


# ==================== 分层2：数据源CRUD模块 ====================

def validate_config(item: dict, is_mysql: bool) -> tuple:
    """校验数据源配置必填字段，返回 (is_valid, error_message)"""
    if not item.get("alias", "").strip():
        return False, "连接别名不能为空"
    if is_mysql:
        if not item.get("host", "").strip():
            return False, "MySQL主机地址不能为空"
        if not item.get("database", "").strip():
            return False, "数据库名不能为空"
        # 端口默认3306
    else:
        if not item.get("filepath", "").strip():
            return False, "SQLite文件路径不能为空"
    return True, ""


def list_configs() -> list:
    """获取全部数据源列表"""
    return load_config()


def save_one_config(item: dict) -> dict:
    """新增或更新数据源配置，返回保存后的配置项"""
    configs = load_config()
    cfg_id = item.get("id", "").strip()
    item["type"] = item.get("type", "mysql").lower()
    is_mysql = item["type"] == "mysql"

    valid, err = validate_config(item, is_mysql)
    if not valid:
        raise ValueError(err)

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    if cfg_id:
        # 编辑模式：查找并更新
        found = False
        for i, c in enumerate(configs):
            if c.get("id") == cfg_id:
                item["updated_at"] = now
                item["created_at"] = c.get("created_at", now)
                configs[i] = item
                found = True
                break
        if not found:
            # ID不存在则作为新增
            item["id"] = uuid.uuid4().hex[:12]
            item["created_at"] = now
            item["updated_at"] = now
            configs.append(item)
    else:
        # 新增模式
        item["id"] = uuid.uuid4().hex[:12]
        item["created_at"] = now
        item["updated_at"] = now
        configs.append(item)

    save_config(configs)
    return item


def delete_config(cfg_id: str) -> bool:
    """删除指定数据源，返回是否成功"""
    configs = load_config()
    new_list = [c for c in configs if c.get("id") != cfg_id]
    if len(new_list) == len(configs):
        return False
    save_config(new_list)
    return True


# ==================== 分层3：数据库连接与查询执行模块 ====================

def _create_mysql_connection(cfg: dict) -> Any:
    """创建MySQL临时连接"""
    import pymysql
    conn = pymysql.connect(
        host=cfg["host"],
        port=int(cfg.get("port", 3306)),
        user=cfg.get("user", ""),
        password=cfg.get("password", ""),
        database=cfg["database"],
        charset="utf8mb4",
        connect_timeout=SQL_TIMEOUT,
        read_timeout=SQL_TIMEOUT,
        write_timeout=SQL_TIMEOUT,
        cursorclass=pymysql.cursors.Cursor,
    )
    return conn


def _create_sqlite_connection(cfg: dict, readonly: bool = True) -> Any:
    """创建SQLite临时连接"""
    filepath = cfg.get("filepath", "")
    if not os.path.exists(filepath):
        raise FileNotFoundError(f"SQLite数据库文件不存在: {filepath}")
    mode = "ro" if readonly else "rw"
    conn = sqlite3.connect(f"file:{filepath}?mode={mode}", uri=True, timeout=SQL_TIMEOUT)
    return conn


def create_connection(cfg: dict, readonly: bool = True) -> Any:
    """根据数据源类型创建数据库连接"""
    db_type = cfg.get("type", "mysql").lower()
    if db_type == "mysql":
        return _create_mysql_connection(cfg)
    elif db_type == "sqlite":
        return _create_sqlite_connection(cfg, readonly=readonly)
    else:
        raise ValueError(f"不支持的数据源类型: {db_type}")


def test_connection(cfg: dict) -> str:
    """测试数据源连通性，成功返回ok，失败返回错误信息"""
    conn = None
    try:
        conn = create_connection(cfg)
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.fetchone()
        cursor.close()
        return "ok"
    except Exception as e:
        return f"连接失败: {str(e)}"
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


# ==================== 分层3-B：树形结构数据库/表探索 ====================

def explore_databases(cfg: dict) -> list:
    """获取数据源下所有数据库列表"""
    conn = None
    try:
        db_type = cfg.get("type", "mysql").lower()
        conn = create_connection(cfg)
        cursor = conn.cursor()
        if db_type == "mysql":
            cursor.execute("SHOW DATABASES")
            databases = [row[0] for row in cursor.fetchall()
                         if row[0] not in ("information_schema", "performance_schema", "mysql", "sys")]
        else:
            # SQLite 只有一个"数据库"即文件本身
            import os as _os
            db_name = _os.path.splitext(_os.path.basename(cfg.get("filepath", "sqlite")))[0]
            databases = [db_name]
        cursor.close()
        return databases
    except Exception as e:
        return []
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def explore_tables(cfg: dict, database: str) -> list:
    """获取指定数据库下的所有表"""
    conn = None
    try:
        db_type = cfg.get("type", "mysql").lower()
        if db_type == "mysql":
            # 创建到指定数据库的连接
            mysql_cfg = dict(cfg)
            mysql_cfg["database"] = database
            conn = create_connection(mysql_cfg)
            cursor = conn.cursor()
            cursor.execute("SHOW TABLES")
            tables = [row[0] for row in cursor.fetchall()]
        else:
            conn = create_connection(cfg)
            cursor = conn.cursor()
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
            tables = [row[0] for row in cursor.fetchall()]
        cursor.close()
        return tables
    except Exception as e:
        return []
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def explore_table_schema(cfg: dict, database: str, table_name: str) -> list:
    """获取表结构（列名、类型、是否主键）"""
    conn = None
    try:
        db_type = cfg.get("type", "mysql").lower()
        if db_type == "mysql":
            mysql_cfg = dict(cfg)
            mysql_cfg["database"] = database
            conn = create_connection(mysql_cfg)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLUMN_KEY, COLUMN_DEFAULT, EXTRA "
                "FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s "
                "ORDER BY ORDINAL_POSITION",
                (database, table_name)
            )
            columns = [
                {"name": row[0], "type": row[1], "nullable": row[2], "key": row[3], "default": row[4], "extra": row[5]}
                for row in cursor.fetchall()
            ]
        else:
            conn = create_connection(cfg)
            cursor = conn.cursor()
            cursor.execute(f"PRAGMA table_info('{table_name}')")
            columns = [
                {"name": row[1], "type": row[2], "nullable": "YES" if not row[3] else "NO",
                 "key": "PRI" if row[5] > 0 else "", "default": row[4], "extra": ""}
                for row in cursor.fetchall()
            ]
        cursor.close()
        return columns
    except Exception:
        return []
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def _execute_query_in_thread(cfg: dict, sql: str, result_container: list, conn_holder: list) -> None:
    """在线程中创建连接并执行SQL查询（连接在线程内创建，避免SQLite跨线程限制）"""
    is_write = bool(re.match(r'^\s*(INSERT|UPDATE|DELETE|REPLACE)\s', sql, re.IGNORECASE))
    conn = None
    cursor = None
    try:
        conn = create_connection(cfg, readonly=not is_write)
        conn_holder.append(conn)  # 共享给主线程用于超时强制关闭
        cursor = conn.cursor()
        cursor.execute(sql)
        if cursor.description:
            columns = [desc[0] for desc in cursor.description]
            rows = cursor.fetchmany(MAX_ROWS + 1)
            has_more = len(rows) > MAX_ROWS
            display_rows = rows[:MAX_ROWS]
            result_container.append({
                "columns": columns,
                "rows": [list(row) for row in display_rows],
                "total_rows": len(rows),  # 实际获取到的行数（含截断）
                "has_more": has_more,
            })
        else:
            result_container.append({
                "columns": [],
                "rows": [],
                "total_rows": 0,
                "has_more": False,
            })
    except Exception as e:
        result_container.append({"error": str(e)})
    finally:
        if cursor:
            try:
                cursor.close()
            except Exception:
                pass
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def execute_single_sql(cfg: dict, sql: str) -> dict:
    """
    执行单条SQL语句，带10秒超时保护。
    在线程内创建连接以确保兼容SQLite的线程约束。
    返回格式: {"columns": [...], "rows": [[...], ...], "total_rows": n, "has_more": bool}
    """
    result_container: list = []
    conn_holder: list = []  # 用于从主线程获取连接引用以在超时时关闭
    thread = threading.Thread(target=_execute_query_in_thread, args=(cfg, sql, result_container, conn_holder))
    thread.daemon = True
    thread.start()
    thread.join(timeout=SQL_TIMEOUT)

    if thread.is_alive():
        # 超时：通过关闭连接强制中断查询线程
        if conn_holder:
            try:
                conn_holder[0].close()
            except Exception:
                pass
        thread.join(timeout=2)
        raise TimeoutError(f"SQL执行超时（{SQL_TIMEOUT}秒），查询已被强制终止")

    if not result_container:
        raise RuntimeError("SQL执行异常：未获取到结果")

    result = result_container[0]
    if "error" in result:
        raise RuntimeError(result["error"])

    return result


def execute_sql_on_config(cfg: dict, sql_statement: str) -> dict:
    """校验SQL安全性后执行查询"""
    stripped = sql_statement.strip()
    if not stripped:
        raise ValueError("SQL语句不能为空")

    # 检测是否以安全SQL开头
    if not SAFE_SQL_RE.match(stripped):
        if DANGEROUS_SQL_RE.match(stripped):
            raise ValueError(f"高危SQL拦截：仅允许SELECT/DML/DESC/SHOW/EXPLAIN/PRAGMA等语句，禁止执行 {stripped.split()[0].upper()} 操作")
        else:
            raise ValueError(f"SQL语句格式异常或不被允许: {stripped[:50]}")

    return execute_single_sql(cfg, stripped)


def split_sql_statements(raw_sql: str) -> list:
    """按分号分割多条SQL语句，过滤空语句"""
    parts = raw_sql.split(";")
    result = []
    for part in parts:
        stripped = part.strip()
        if stripped:
            result.append(stripped)
    return result


# ==================== 分层4：结果集Diff核心算法模块 ====================

def _extract_first_table_name(sql: str) -> Optional[str]:
    """
    从SQL语句中提取第一个表名（FROM子句后的表名）
    支持格式: FROM table / FROM db.table / FROM `table` / FROM [table] / FROM "table"
    """
    # 匹配 FROM 后面的表名，支持各种引号
    pattern = re.compile(
        r'\bFROM\s+'
        r'(?:`([^`]+)`|'
        r'\[([^\]]+)\]|'
        r'"([^"]+)"|'
        r'(\w[\w.]*\w))',
        re.IGNORECASE
    )
    match = pattern.search(sql)
    if match:
        for group in match.groups():
            if group:
                return group
    return None


def _get_primary_keys(conn, table_name: str, db_type: str, database: str = "") -> list:
    """
    查询指定数据表的真实主键字段列表。
    MySQL: 通过 information_schema 查询
    SQLite: 通过 PRAGMA table_info 查询
    返回主键字段名列表，查询失败返回空列表
    """
    try:
        if db_type == "mysql":
            return _get_mysql_primary_keys(conn, table_name, database)
        elif db_type == "sqlite":
            return _get_sqlite_primary_keys(conn, table_name)
    except Exception:
        pass
    return []


def _get_mysql_primary_keys(conn, table_name: str, database: str) -> list:
    """MySQL主键查询"""
    import pymysql
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND COLUMN_KEY = 'PRI' "
            "ORDER BY ORDINAL_POSITION",
            (database, table_name)
        )
        return [row[0] for row in cursor.fetchall()]
    finally:
        cursor.close()


def _get_sqlite_primary_keys(conn, table_name: str) -> list:
    """SQLite主键查询"""
    cursor = conn.cursor()
    try:
        cursor.execute(f"PRAGMA table_info('{table_name}')")
        return [row[1] for row in cursor.fetchall() if row[5] > 0]  # pk column index > 0
    finally:
        cursor.close()


def _norm_for_compare(val) -> str:
    """值归一化：与 _serialize_cell 保持完全一致的转换逻辑，确保 diff 结果和前端显示匹配"""
    if val is None:
        return None
    if isinstance(val, bool):
        return str(val).lower()
    if isinstance(val, (int, float)):
        return str(val)
    if isinstance(val, bytes):
        try:
            return val.decode("utf-8")
        except Exception:
            return val.hex()
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    return str(val)


def _cells_differ(val1, val2) -> bool:
    """通过序列化归一化后对比，保证和后端序列化/前端渲染结果一致"""
    if val1 is None and val2 is None:
        return False
    if val1 is None or val2 is None:
        return True
    # 纯数值类型（排除 bool）：用数值比较，避免 int 42 vs float 42.0 误判
    if (isinstance(val1, (int, float)) and isinstance(val2, (int, float))
            and not isinstance(val1, bool) and not isinstance(val2, bool)):
        return val1 != val2
    return _norm_for_compare(val1) != _norm_for_compare(val2)


def _serialize_cell(val) -> str:
    """将单元格值序列化为JSON友好的格式，用于前端渲染和比较"""
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return val
    if isinstance(val, bytes):
        try:
            return val.decode("utf-8")
        except Exception:
            return val.hex()
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    return str(val)


def _serialize_row(row: list) -> list:
    """序列化整行数据"""
    return [_serialize_cell(cell) for cell in row]


def compute_diff(db1_result: dict, db2_result: dict, manual_pk: str,
                 db1_cfg: dict, db2_cfg: dict, sql: str) -> dict:
    """
    核心Diff算法：对两次查询结果进行逐行逐列差异比对。

    参数:
        db1_result: 数据库1查询结果 {"columns": [...], "rows": [[...]], ...}
        db2_result: 数据库2查询结果
        manual_pk: 用户手动输入的主键字段名（可为空）
        db1_cfg/db2_cfg: 数据源配置
        sql: 原始SQL语句

    返回:
        {
            "pairs": [{"db1_idx": 0, "db2_idx": 1, "diff_cols": [2, 3]}, ...],
            "db1_only": [3, 4],
            "db2_only": [5],
            "db1_columns": [...],
            "db2_columns": [...],
        }
    """
    db1_rows = db1_result["rows"]
    db2_rows = db2_result["rows"]
    db1_cols = db1_result["columns"]
    db2_cols = db2_result["columns"]

    logger.info("=" * 60)
    logger.info("compute_diff 开始")
    logger.info("DB1 cols: %s", db1_cols)
    logger.info("DB2 cols: %s", db2_cols)
    logger.info("DB1 rows count: %d, DB2 rows count: %d", len(db1_rows), len(db2_rows))
    for i in range(min(3, len(db1_rows))):
        logger.info("  [入口] db1_rows[%d] id=%s = %s", i, id(db1_rows[i]), db1_rows[i])
    for i in range(min(3, len(db2_rows))):
        logger.info("  [入口] db2_rows[%d] id=%s = %s", i, id(db2_rows[i]), db2_rows[i])

    table_name = ""
    # 步骤1：确定主键字段
    pk_columns = []
    if manual_pk and manual_pk.strip():
        pk_name = manual_pk.strip()
        if pk_name in db1_cols and pk_name in db2_cols:
            pk_columns = [pk_name]
            logger.info("使用手动主键: %s", pk_columns)

    if not pk_columns:
        # 步骤2：自动检测主键
        table_name = _extract_first_table_name(sql)
        logger.info("从SQL提取表名: '%s', SQL: %s", table_name, sql)
        if table_name:
            conn1 = None
            try:
                conn1 = create_connection(db1_cfg)
                raw_pks = _get_primary_keys(conn1, table_name, db1_cfg.get("type", "mysql"),
                                            db1_cfg.get("database", ""))
                logger.info("DB1原始主键列表: %s (type=%s, database=%s)", raw_pks,
                           db1_cfg.get("type", "mysql"), db1_cfg.get("database", ""))
                pk_columns = raw_pks
            except Exception as e:
                logger.warning("获取主键异常: %s", e)
            finally:
                if conn1:
                    try:
                        conn1.close()
                    except Exception:
                        pass
            # 验证自动检测的主键在结果集中都存在
            before_filter = list(pk_columns)
            pk_columns = [pk for pk in pk_columns if pk in db1_cols and pk in db2_cols]
            if before_filter != pk_columns:
                logger.info("主键过滤: %s → %s (不在结果集列中)", before_filter, pk_columns)
            logger.info("最终主键: %s", pk_columns)

    pairs = []
    db1_only = []
    db2_only = []
    db2_matched = set()

    if pk_columns:
        logger.info("使用 PK 匹配模式, pk=%s", pk_columns)
        logger.info("[匹配前] db2_rows id=%s", id(db2_rows))
        for i in range(min(3, len(db2_rows))):
            logger.info("  [匹配前] db2_rows[%d] id=%s = %s", i, id(db2_rows[i]), db2_rows[i])
        # 基于主键的行匹配
        db2_pk_index = {}
        for idx2, row2 in enumerate(db2_rows):
            pk_values = tuple(row2[db2_cols.index(pk)] if pk in db2_cols else None for pk in pk_columns)
            raw_types = tuple(type(v).__name__ for v in pk_values)
            key = tuple("__NULL__" if v is None else _norm_for_compare(v) for v in pk_values)
            db2_pk_index.setdefault(key, []).append(idx2)
            if idx2 < 3:
                logger.info("DB2 row[%d] PK值=%s 类型=%s key=%s", idx2, pk_values, raw_types, key)

        logger.info("[PK索引] db2_pk_index = %s", {k: list(v) for k, v in db2_pk_index.items()})

        for idx1, row1 in enumerate(db1_rows):
            pk_values = tuple(row1[db1_cols.index(pk)] if pk in db1_cols else None for pk in pk_columns)
            raw_types = tuple(type(v).__name__ for v in pk_values)
            key = tuple("__NULL__" if v is None else _norm_for_compare(v) for v in pk_values)
            if idx1 < 3:
                logger.info("DB1 row[%d] PK值=%s 类型=%s key=%s", idx1, pk_values, raw_types, key)
            if key in db2_pk_index and db2_pk_index[key]:
                idx2 = db2_pk_index[key].pop(0)
                db2_matched.add(idx2)
                diff_cols = []
                common_cols = [c for c in db1_cols if c in db2_cols]
                if idx1 < 5:
                    logger.info("--- 比较 DB1[%d] vs DB2[%d] ---", idx1, idx2)
                for col in common_cols:
                    col1_idx = db1_cols.index(col)
                    col2_idx = db2_cols.index(col)
                    v1, v2 = row1[col1_idx], db2_rows[idx2][col2_idx]
                    differs = _cells_differ(v1, v2)
                    if idx1 < 5:
                        logger.info("  col='%s' v1=%r(type=%s) v2=%r(type=%s) _norm_for_compare(v1)=%r _norm_for_compare(v2)=%r differs=%s",
                                   col, v1, type(v1).__name__, v2, type(v2).__name__,
                                   _norm_for_compare(v1), _norm_for_compare(v2), differs)
                    if differs:
                        diff_cols.append(col)
                pairs.append({"db1_idx": idx1, "db2_idx": idx2, "diff_cols": diff_cols})
            else:
                logger.info("DB1 row[%d] key=%s 在DB2中未匹配 → db1_only", idx1, key)
                db1_only.append(idx1)

        for idx2 in range(len(db2_rows)):
            if idx2 not in db2_matched:
                logger.info("DB2 row[%d] 未被匹配 → db2_only", idx2)
                db2_only.append(idx2)
    else:
        logger.info("无主键，使用下标顺序匹配")
        # 步骤3：降级为行下标顺序匹配
        min_rows = min(len(db1_rows), len(db2_rows))
        common_cols = [c for c in db1_cols if c in db2_cols]
        for i in range(min_rows):
            row1 = db1_rows[i]
            row2 = db2_rows[i]
            diff_cols = []
            for col in common_cols:
                col1_idx = db1_cols.index(col)
                col2_idx = db2_cols.index(col)
                if _cells_differ(row1[col1_idx], row2[col2_idx]):
                    diff_cols.append(col)
            pairs.append({"db1_idx": i, "db2_idx": i, "diff_cols": diff_cols})
        for i in range(min_rows, len(db1_rows)):
            db1_only.append(i)
        for i in range(min_rows, len(db2_rows)):
            db2_only.append(i)

    logger.info("结果: pairs=%d, db1_only=%s, db2_only=%s", len(pairs), db1_only, db2_only)
    if pairs:
        for p in pairs[:5]:
            logger.info("  pair db1[%d]↔db2[%d] diff_cols=%s", p["db1_idx"], p["db2_idx"], p["diff_cols"])

    return {
        "pairs": pairs,
        "db1_only": db1_only,
        "db2_only": db2_only,
        "pk_columns": pk_columns,
        "table_name": table_name,
    }


def compute_diff_3way(db1_result: dict, db2_result: dict, db3_result: dict,
                       manual_pk: str, cfg1: dict, cfg2: dict, cfg3: dict, sql: str) -> dict:
    """
    三路Diff算法：对三次查询结果进行逐行逐列差异比对。
    返回包含三路配对信息和差异列索引的字典。
    """
    results = [db1_result, db2_result, db3_result]
    configs = [cfg1, cfg2, cfg3]
    all_cols = [r["columns"] for r in results]
    all_rows = [r["rows"] for r in results]
    common_cols = [c for c in all_cols[0] if all(c in cols for cols in all_cols[1:])]

    # 确定主键
    pk_columns = []
    if manual_pk and manual_pk.strip():
        pk_name = manual_pk.strip()
        if all(pk_name in cols for cols in all_cols):
            pk_columns = [pk_name]

    if not pk_columns:
        table_name = _extract_first_table_name(sql)
        if table_name:
            conn = None
            try:
                conn = create_connection(cfg1)
                raw_pks = _get_primary_keys(conn, table_name, cfg1.get("type", "mysql"),
                                            cfg1.get("database", ""))
                pk_columns = [pk for pk in raw_pks if all(pk in cols for cols in all_cols)]
            except Exception:
                pass
            finally:
                if conn:
                    try: conn.close()
                    except Exception: pass

    pairs = []
    only_rows = [[], [], []]
    matched = [set(), set(), set()]

    if pk_columns:
        # 基于主键匹配：以db1为基准，在db2和db3中查找
        db2_pk_index = {}
        for idx, row in enumerate(all_rows[1]):
            key = tuple("__NULL__" if row[all_cols[1].index(pk)] is None
                        else _norm_for_compare(row[all_cols[1].index(pk)]) for pk in pk_columns)
            db2_pk_index.setdefault(key, []).append(idx)

        db3_pk_index = {}
        for idx, row in enumerate(all_rows[2]):
            key = tuple("__NULL__" if row[all_cols[2].index(pk)] is None
                        else _norm_for_compare(row[all_cols[2].index(pk)]) for pk in pk_columns)
            db3_pk_index.setdefault(key, []).append(idx)

        for idx1, row1 in enumerate(all_rows[0]):
            key = tuple("__NULL__" if row1[all_cols[0].index(pk)] is None
                        else _norm_for_compare(row1[all_cols[0].index(pk)]) for pk in pk_columns)
            idx2 = db2_pk_index[key].pop(0) if key in db2_pk_index and db2_pk_index[key] else -1
            idx3 = db3_pk_index[key].pop(0) if key in db3_pk_index and db3_pk_index[key] else -1
            if idx2 >= 0: matched[1].add(idx2)
            if idx3 >= 0: matched[2].add(idx3)

            diff_cols = {1: [], 2: [], 3: []}
            for col in common_cols:
                vals = []
                for db_idx in range(3):
                    col_idx = all_cols[db_idx].index(col)
                    row_ref = [row1, all_rows[1][idx2] if idx2 >= 0 else None,
                               all_rows[2][idx3] if idx3 >= 0 else None][db_idx]
                    vals.append(row_ref[col_idx] if row_ref else None)
                if _cells_differ(vals[0], vals[1]): diff_cols[1].append(col); diff_cols[2].append(col)
                if _cells_differ(vals[0], vals[2]): diff_cols[1].append(col); diff_cols[3].append(col)
                if _cells_differ(vals[1], vals[2]): diff_cols[2].append(col); diff_cols[3].append(col)

            for db_idx in (1, 2, 3):
                diff_cols[db_idx] = list(set(diff_cols[db_idx]))

            pairs.append({"idx1": idx1, "idx2": idx2, "idx3": idx3, "diff_cols": diff_cols})

        for idx2 in range(len(all_rows[1])):
            if idx2 not in matched[1]: only_rows[1].append(idx2)
        for idx3 in range(len(all_rows[2])):
            if idx3 not in matched[2]: only_rows[2].append(idx3)
        for p in pairs:
            if p["idx2"] < 0 and p["idx3"] < 0:
                only_rows[0].append(p["idx1"])
    else:
        max_rows = max(len(r) for r in all_rows)
        for i in range(max_rows):
            idx1 = i if i < len(all_rows[0]) else -1
            idx2 = i if i < len(all_rows[1]) else -1
            idx3 = i if i < len(all_rows[2]) else -1
            diff_cols = {1: [], 2: [], 3: []}
            for col in common_cols:
                vals = []
                for db_idx, idx in enumerate([idx1, idx2, idx3]):
                    if idx >= 0:
                        c = all_cols[db_idx].index(col)
                        vals.append(all_rows[db_idx][idx][c])
                    else:
                        vals.append(None)
                if vals[0] is not None and vals[1] is not None and _cells_differ(vals[0], vals[1]):
                    diff_cols[1].append(col); diff_cols[2].append(col)
                if vals[0] is not None and vals[2] is not None and _cells_differ(vals[0], vals[2]):
                    diff_cols[1].append(col); diff_cols[3].append(col)
                if vals[1] is not None and vals[2] is not None and _cells_differ(vals[1], vals[2]):
                    diff_cols[2].append(col); diff_cols[3].append(col)
            for d in (1, 2, 3):
                diff_cols[d] = list(set(diff_cols[d]))
            pairs.append({"idx1": idx1, "idx2": idx2, "idx3": idx3, "diff_cols": diff_cols})

    return {
        "pairs": pairs,
        "only_rows": only_rows,
        "pk_columns": pk_columns,
        "table_name": _extract_first_table_name(sql) or "",
        "three_way": True,
    }


# ==================== 分层5：API接口设计 ====================

app = FastAPI(title="SQL Diff Compare", version="1.0.0")

# ==================== 分层6：跨域配置 ====================

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/", response_class=HTMLResponse)
async def serve_index():
    """服务前端页面"""
    html_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "index.html")
    with open(html_path, "r", encoding="utf-8") as f:
        return f.read()


# ---------- 请求体模型 ----------

class ConfigSaveRequest(BaseModel):
    id: Optional[str] = ""
    alias: str = ""
    type: str = "mysql"
    host: Optional[str] = ""
    port: Optional[int] = 3306
    database: Optional[str] = ""
    user: Optional[str] = ""
    password: Optional[str] = ""
    filepath: Optional[str] = ""


class ConfigDeleteRequest(BaseModel):
    id: str = ""


class ConfigTestRequest(BaseModel):
    id: Optional[str] = ""
    alias: Optional[str] = ""
    type: str = "mysql"
    host: Optional[str] = ""
    port: Optional[int] = 3306
    database: Optional[str] = ""
    user: Optional[str] = ""
    password: Optional[str] = ""
    filepath: Optional[str] = ""


class SqlQueryRequest(BaseModel):
    sql: str = ""
    db1_id: str = ""
    db2_id: Optional[str] = ""
    db3_id: Optional[str] = ""
    pk_column: Optional[str] = ""


# ---------- API: 数据源列表 ----------

@app.post("/api/config/list")
async def api_config_list(request: Request):
    """获取全部数据源列表"""
    try:
        configs = list_configs()
        # 返回时隐藏密码（前端展示用掩码，实际编辑时可回填）
        safe_list = []
        for c in configs:
            item = dict(c)
            # 密码脱敏展示
            if item.get("password"):
                item["password_masked"] = "****" if item["password"] else ""
            safe_list.append(item)
        return {"code": 0, "data": safe_list}
    except Exception as e:
        return {"code": 1, "message": str(e)}


# ---------- API: 新增/修改数据源 ----------

@app.post("/api/config/save")
async def api_config_save(req: ConfigSaveRequest):
    """新增或修改数据源配置"""
    try:
        item = req.model_dump()
        # 如果密码是掩码且已有配置，保留原密码
        if item.get("password") == "****":
            configs = load_config()
            existing = next((c for c in configs if c.get("id") == item.get("id")), None)
            if existing:
                item["password"] = existing.get("password", "")
            else:
                item["password"] = ""
        result = save_one_config(item)
        return {"code": 0, "message": "保存成功", "data": result}
    except ValueError as e:
        return {"code": 1, "message": str(e)}
    except Exception as e:
        return {"code": 1, "message": f"保存失败: {str(e)}"}


# ---------- API: 删除数据源 ----------

@app.post("/api/config/del")
async def api_config_del(req: ConfigDeleteRequest):
    """删除指定数据源"""
    try:
        ok = delete_config(req.id)
        if ok:
            return {"code": 0, "message": "删除成功"}
        else:
            return {"code": 1, "message": "数据源不存在"}
    except Exception as e:
        return {"code": 1, "message": str(e)}


# ---------- API: 测试连接 ----------

@app.post("/api/config/test_conn")
async def api_config_test_conn(req: ConfigTestRequest):
    """测试单个数据源连通性"""
    try:
        item = req.model_dump()
        # 如果传入的是数据源ID，从配置中加载完整信息
        if item.get("id") and not item.get("host") and not item.get("filepath"):
            configs = load_config()
            found = next((c for c in configs if c.get("id") == item["id"]), None)
            if not found:
                return {"code": 1, "message": "数据源不存在"}
            item = found
        result = test_connection(item)
        if result == "ok":
            return {"code": 0, "message": "连接成功"}
        else:
            return {"code": 1, "message": result}
    except Exception as e:
        return {"code": 1, "message": f"测试连接异常: {str(e)}"}


# ---------- API: SQL查询与Diff对比 ----------

@app.post("/api/sql/query")
async def api_sql_query(req: SqlQueryRequest):
    """
    执行SQL查询并返回Diff对比结果。
    支持单库查询（无Diff）和双库对比（有Diff）。
    接收SQL语句+数据源ID，逐条执行并对比。
    """
    raw_sql = req.sql.strip()
    if not raw_sql:
        return {"code": 1, "message": "SQL语句不能为空"}

    db1_id = req.db1_id.strip()
    db2_id = req.db2_id.strip() if req.db2_id else ""
    db3_id = req.db3_id.strip() if req.db3_id else ""

    if not db1_id:
        return {"code": 1, "message": "请至少选择一个数据源"}

    # 加载数据源配置
    configs = load_config()
    config_map = {c["id"]: c for c in configs}

    db1_cfg = config_map.get(db1_id)
    if not db1_cfg:
        return {"code": 1, "message": "数据源1不存在"}

    db2_cfg = None
    if db2_id:
        db2_cfg = config_map.get(db2_id)
        if not db2_cfg:
            return {"code": 1, "message": "数据源2不存在"}

    db3_cfg = None
    if db3_id:
        db3_cfg = config_map.get(db3_id)
        if not db3_cfg:
            return {"code": 1, "message": "数据源3不存在"}

    # 分割多条SQL语句
    sql_list = split_sql_statements(raw_sql)
    if not sql_list:
        return {"code": 1, "message": "未检测到有效SQL语句"}

    results = []

    for sql_item in sql_list:
        sql_result = {"sql": sql_item, "db1": None, "db2": None, "diff": None, "error": None}

        try:
            # 执行数据库1查询（连接在线程内创建，兼容SQLite线程约束）
            r1 = execute_sql_on_config(db1_cfg, sql_item)
            raw_rows1 = r1["rows"]  # 保留原始数据用于diff
            r1["rows"] = [_serialize_row(row) for row in raw_rows1]
            sql_result["db1"] = r1
        except Exception as e:
            sql_result["error"] = f"数据库1 [{db1_cfg.get('alias', '')}] 查询失败: {str(e)}"
            results.append(sql_result)
            continue

        sql_result["db3"] = None

        if db2_cfg:
            try:
                r2 = execute_sql_on_config(db2_cfg, sql_item)
                raw_rows2 = r2["rows"]
                r2["rows"] = [_serialize_row(row) for row in raw_rows2]
                sql_result["db2"] = r2
            except Exception as e:
                sql_result["error"] = f"数据库2 [{db2_cfg.get('alias', '')}] 查询失败: {str(e)}"
                results.append(sql_result)
                continue

        if db3_cfg:
            try:
                r3 = execute_sql_on_config(db3_cfg, sql_item)
                raw_rows3 = r3["rows"]
                r3["rows"] = [_serialize_row(row) for row in raw_rows3]
                sql_result["db3"] = r3
            except Exception as e:
                sql_result["error"] = f"数据库3 [{db3_cfg.get('alias', '')}] 查询失败: {str(e)}"
                results.append(sql_result)
                continue

        # 计算Diff
        try:
            if db3_cfg and db2_cfg:
                # 三路Diff
                raw1 = dict(r1, rows=raw_rows1)
                raw2 = dict(r2, rows=raw_rows2)
                raw3 = dict(r3, rows=raw_rows3)
                diff_result = compute_diff_3way(
                    raw1, raw2, raw3,
                    req.pk_column or "", db1_cfg, db2_cfg, db3_cfg, sql_item
                )
                sql_result["diff"] = diff_result
            elif db2_cfg:
                # 双路Diff
                raw1 = dict(r1, rows=raw_rows1)
                raw2 = dict(r2, rows=raw_rows2)
                diff_result = compute_diff(
                    raw1, raw2,
                    req.pk_column or "", db1_cfg, db2_cfg, sql_item
                )
                sql_result["diff"] = diff_result
            else:
                sql_result["diff"] = {"pairs": [], "db1_only": [], "db2_only": [], "three_way": False}
        except Exception as e:
            sql_result["diff"] = {"error": str(e)}

        results.append(sql_result)

    return {"code": 0, "data": {"results": results, "db1_alias": db1_cfg.get("alias", ""),
                                 "db2_alias": db2_cfg.get("alias", "") if db2_cfg else "",
                                 "db3_alias": db3_cfg.get("alias", "") if db3_cfg else "",
                                 "single_mode": db2_cfg is None and db3_cfg is None}}


# ---------- API: SQL历史记录 ----------

class HistoryAddRequest(BaseModel):
    sql: str = ""


class HistoryDeleteRequest(BaseModel):
    id: int = 0


@app.post("/api/history/list")
async def api_history_list(request: Request):
    """获取SQL历史列表"""
    try:
        data = history_list(50)
        return {"code": 0, "data": data}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/history/add")
async def api_history_add(req: HistoryAddRequest):
    """新增SQL历史记录"""
    try:
        if not req.sql.strip():
            return {"code": 1, "message": "SQL不能为空"}
        result = history_add(req.sql.strip())
        return {"code": 0, "data": result}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/history/del")
async def api_history_del(req: HistoryDeleteRequest):
    """删除指定历史记录"""
    try:
        ok = history_delete(req.id)
        if ok:
            return {"code": 0, "message": "删除成功"}
        return {"code": 1, "message": "记录不存在"}
    except Exception as e:
        return {"code": 1, "message": str(e)}


# ---------- API: Tab持久化 ----------

class TabSaveRequest(BaseModel):
    name: str = "Query"
    sql: str = ""


class TabUpdateRequest(BaseModel):
    id: int = 0
    name: Optional[str] = None
    sql: Optional[str] = None


class TabDeleteRequest(BaseModel):
    id: int = 0


@app.post("/api/tabs/list")
async def api_tabs_list(request: Request):
    """获取所有持久化tab"""
    try:
        data = tabs_list()
        return {"code": 0, "data": data}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/tabs/save")
async def api_tabs_save(req: TabSaveRequest):
    """新增tab"""
    try:
        result = tabs_save(req.name, req.sql)
        return {"code": 0, "data": result}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/tabs/update")
async def api_tabs_update(req: TabUpdateRequest):
    """更新tab名称或SQL"""
    try:
        tabs_update(req.id, req.name, req.sql)
        return {"code": 0, "message": "ok"}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/tabs/del")
async def api_tabs_del(req: TabDeleteRequest):
    """删除tab"""
    try:
        ok = tabs_delete(req.id)
        if ok:
            return {"code": 0, "message": "删除成功"}
        return {"code": 1, "message": "tab不存在"}
    except Exception as e:
        return {"code": 1, "message": str(e)}


# ---------- API: 树形结构数据库/表探索 ----------

class TreeExploreRequest(BaseModel):
    id: str = ""          # 数据源ID
    database: str = ""    # 数据库名（查表时必填）


@app.post("/api/tree/databases")
async def api_tree_databases(req: TreeExploreRequest):
    """获取数据源下的数据库列表"""
    try:
        if not req.id:
            return {"code": 1, "message": "数据源ID不能为空"}
        configs = load_config()
        cfg = next((c for c in configs if c.get("id") == req.id), None)
        if not cfg:
            return {"code": 1, "message": "数据源不存在"}
        databases = explore_databases(cfg)
        return {"code": 0, "data": databases}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/tree/tables")
async def api_tree_tables(req: TreeExploreRequest):
    """获取指定数据库下的表列表"""
    try:
        if not req.id:
            return {"code": 1, "message": "数据源ID不能为空"}
        if not req.database:
            return {"code": 1, "message": "数据库名不能为空"}
        configs = load_config()
        cfg = next((c for c in configs if c.get("id") == req.id), None)
        if not cfg:
            return {"code": 1, "message": "数据源不存在"}
        tables = explore_tables(cfg, req.database)
        return {"code": 0, "data": tables}
    except Exception as e:
        return {"code": 1, "message": str(e)}


@app.post("/api/tree/schema")
async def api_tree_schema(req: TreeExploreRequest):
    """获取表结构"""
    try:
        if not req.id or not req.database:
            return {"code": 1, "message": "数据源ID和数据库名不能为空"}
        configs = load_config()
        cfg = next((c for c in configs if c.get("id") == req.id), None)
        if not cfg:
            return {"code": 1, "message": "数据源不存在"}
        # table名通过额外字段传递
        return {"code": 1, "message": "请使用 /api/tree/tables 获取表名后再调用 schema"}
    except Exception as e:
        return {"code": 1, "message": str(e)}


class TableSchemaRequest(BaseModel):
    id: str = ""
    database: str = ""
    table_name: str = ""


@app.post("/api/tree/table_schema")
async def api_tree_table_schema(req: TableSchemaRequest):
    """获取指定表的列结构"""
    try:
        if not req.id or not req.table_name:
            return {"code": 1, "message": "参数不完整"}
        configs = load_config()
        cfg = next((c for c in configs if c.get("id") == req.id), None)
        if not cfg:
            return {"code": 1, "message": "数据源不存在"}
        columns = explore_table_schema(cfg, req.database, req.table_name)
        return {"code": 0, "data": columns}
    except Exception as e:
        return {"code": 1, "message": str(e)}


# ---------- API: 数据修改 ----------

def _escape_sql_value(val) -> str:
    """将Python值转为SQL字面量，正确处理NULL、字符串引号转义、数字"""
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "TRUE" if val else "FALSE"
    if isinstance(val, (int, float)):
        return str(val)
    # 字符串：单引号转义为两个单引号
    s = str(val)
    s = s.replace("\\", "\\\\")
    s = s.replace("'", "''")
    return f"'{s}'"


def _quote_identifier(name: str, db_type: str) -> str:
    """根据方言给标识符加引号"""
    if db_type == "mysql":
        return f"`{name}`"
    else:
        return f'"{name}"'


def _extract_where_clause(sql: str) -> Optional[str]:
    """从SELECT语句中提取WHERE子句（在ORDER BY/GROUP BY/HAVING/LIMIT之前截断）"""
    pattern = re.compile(
        r'\bWHERE\b\s+(.+?)(?=\b(?:ORDER\s+BY|GROUP\s+BY|HAVING|LIMIT|OFFSET|UNION|FOR\s+UPDATE)\b|;?\s*$)',
        re.IGNORECASE | re.DOTALL
    )
    match = pattern.search(sql)
    if match:
        return match.group(1).strip()
    return None


def generate_row_sql(db_type: str, table_name: str, columns: list, row_data: list,
                      pk_columns: list, where_clause: str = "") -> dict:
    """生成 DELETE 和 INSERT 语句，sqlparse 格式化输出"""
    import sqlparse

    qt = _quote_identifier(table_name, db_type)

    # 构建列名到值的映射
    col_map = {}
    for i, col_name in enumerate(columns):
        val = row_data[i] if i < len(row_data) else None
        col_map[col_name] = val

    # DELETE: 优先使用原始SQL的WHERE条件，其次用主键
    if where_clause:
        delete_sql = f"DELETE FROM {qt} WHERE {where_clause}"
    elif pk_columns:
        where_parts = []
        for pk in pk_columns:
            pk_val = col_map.get(pk)
            qc = _quote_identifier(pk, db_type)
            if pk_val is None:
                where_parts.append(f"{qc} IS NULL")
            else:
                where_parts.append(f"{qc} = {_escape_sql_value(pk_val)}")
        delete_sql = f"DELETE FROM {qt} WHERE {' AND '.join(where_parts)}"
    else:
        delete_sql = f"DELETE FROM {qt} /* WARNING: 未提供WHERE条件，将删除全部数据！ */"

    # INSERT: INSERT INTO `table` (`col1`, `col2`) VALUES ('val1', 2)
    non_null_cols = {c: v for c, v in col_map.items() if v is not None}
    col_names = ", ".join(_quote_identifier(c, db_type) for c in non_null_cols.keys())
    col_values = ", ".join(_escape_sql_value(v) for v in non_null_cols.values())
    insert_sql = f"INSERT INTO {qt} ({col_names}) VALUES ({col_values})"

    # sqlparse 格式化
    delete_sql = sqlparse.format(delete_sql, reindent=True, keyword_case="upper")
    insert_sql = sqlparse.format(insert_sql, reindent=True, keyword_case="upper")

    return {"delete": delete_sql, "insert": insert_sql}


class SqlGenerateRequest(BaseModel):
    db_type: str = "mysql"
    table_name: str = ""
    columns: list = []
    rows: list = []  # list of row data lists
    pk_columns: list = []
    source_sql: Optional[str] = ""  # 原始SQL，用于提取WHERE条件


class DataUpdateRequest(BaseModel):
    cfg_id: str = ""           # 数据源ID
    table_name: str = ""       # 表名
    pk_columns: list = []      # 主键列名列表
    pk_values: list = []       # 对应主键值列表
    column: str = ""           # 要更新的列名
    new_value: Optional[str] = ""  # 新值（空字符串或NULL）
    set_null: bool = False     # 是否显式设为NULL


def execute_update(cfg: dict, table_name: str, pk_columns: list, pk_values: list,
                   column: str, new_value: Any, set_null: bool) -> dict:
    """安全构造并执行UPDATE语句"""
    if not table_name:
        raise ValueError("无法确定表名，不能执行更新")
    if not pk_columns or not pk_values or len(pk_columns) != len(pk_values):
        raise ValueError("主键信息不完整，不能精确定位行")
    if not column:
        raise ValueError("未指定要更新的列")

    db_type = cfg.get("type", "mysql").lower()
    import pymysql

    conn = None
    try:
        conn = create_connection(cfg, readonly=False)
        cursor = conn.cursor()

        # 构建 WHERE 子句
        where_parts = []
        where_values = []
        for pk_col, pk_val in zip(pk_columns, pk_values):
            if pk_val is None:
                where_parts.append(f"`{pk_col}` IS NULL")
            else:
                where_parts.append(f"`{pk_col}` = %s" if db_type == "mysql" else f"`{pk_col}` = ?")
                where_values.append(pk_val)

        where_clause = " AND ".join(where_parts)

        # 构建 SET 子句
        if db_type == "mysql":
            placeholder = "%s"
        else:
            placeholder = "?"

        if set_null:
            set_clause = f"`{column}` = NULL"
            sql = f"UPDATE `{table_name}` SET {set_clause} WHERE {where_clause}"
            cursor.execute(sql, where_values)
        else:
            set_clause = f"`{column}` = {placeholder}"
            sql = f"UPDATE `{table_name}` SET {set_clause} WHERE {where_clause}"
            # MySQL: SET值插入到where参数前面
            if db_type == "mysql":
                all_values = [new_value] + where_values
            else:
                all_values = [new_value] + where_values
            cursor.execute(sql, all_values)

        conn.commit()
        affected = cursor.rowcount
        cursor.close()
        return {"sql": sql, "affected_rows": affected}
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


@app.post("/api/sql/generate")
async def api_sql_generate(req: SqlGenerateRequest):
    """生成 DELETE 和 INSERT SQL 语句"""
    try:
        if not req.table_name:
            return {"code": 1, "message": "表名不能为空"}
        if not req.columns:
            return {"code": 1, "message": "列信息不能为空"}
        if not req.rows:
            return {"code": 1, "message": "行数据不能为空"}

        # 提取原始SQL的WHERE条件
        where_clause = ""
        if req.source_sql:
            where_clause = _extract_where_clause(req.source_sql) or ""

        # 无WHERE也无主键时给出提示
        if not where_clause and not req.pk_columns:
            return {"code": 1, "message": "无法生成DELETE：原始SQL无WHERE条件且未指定主键，请填写主键字段"}

        delete_sqls = []
        insert_sqls = []
        for row_data in req.rows:
            r = generate_row_sql(req.db_type, req.table_name, req.columns,
                                 row_data, req.pk_columns, where_clause)
            delete_sqls.append(r["delete"])
            insert_sqls.append(r["insert"])
        result = {
            "delete": ";\n".join(delete_sqls) + ";",
            "insert": ";\n".join(insert_sqls) + ";"
        }
        return {"code": 0, "data": result}
    except Exception as e:
        return {"code": 1, "message": f"生成SQL失败: {str(e)}"}


@app.post("/api/data/update")
async def api_data_update(req: DataUpdateRequest):
    """执行安全的数据修改UPDATE操作"""
    try:
        if not req.cfg_id:
            return {"code": 1, "message": "数据源ID不能为空"}
        if not req.table_name:
            return {"code": 1, "message": "表名不能为空"}
        if not req.pk_columns or not req.pk_values:
            return {"code": 1, "message": "主键信息不能为空"}
        if not req.column:
            return {"code": 1, "message": "列名不能为空"}

        configs = load_config()
        cfg = next((c for c in configs if c.get("id") == req.cfg_id), None)
        if not cfg:
            return {"code": 1, "message": "数据源不存在"}

        # 校验列名合法性（只允许字母数字下划线）
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', req.column):
            return {"code": 1, "message": f"列名不合法: {req.column}"}
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', req.table_name):
            return {"code": 1, "message": f"表名不合法: {req.table_name}"}

        # 转换new_value
        new_val = req.new_value
        if new_val is not None and new_val.strip() == "" and not req.set_null:
            # 空字符串 → 转为空字符串写入（不是NULL）
            new_val = ""

        result = execute_update(cfg, req.table_name, req.pk_columns, req.pk_values,
                                req.column, new_val, req.set_null)

        return {"code": 0, "message": f"更新成功，影响 {result['affected_rows']} 行",
                "data": {"sql": result["sql"], "affected_rows": result["affected_rows"]}}
    except ValueError as e:
        return {"code": 1, "message": str(e)}
    except Exception as e:
        return {"code": 1, "message": f"更新失败: {str(e)}"}


# ==================== 启动入口 ====================

if __name__ == "__main__":
    # 首次启动时自动初始化配置文件 + 历史记录数据库
    load_config()
    init_history_db()
    print(f"配置文件路径: {CONFIG_FILE}")
    print(f"历史数据库路径: {HISTORY_DB}")
    print(f"服务启动地址: http://127.0.0.1:8765")
    print(f"API文档地址: http://127.0.0.1:8765/docs")
    uvicorn.run(app, host="0.0.0.0", port=8765, log_level="info")
