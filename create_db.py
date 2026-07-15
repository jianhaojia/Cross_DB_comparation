import sqlite3

conn = sqlite3.connect("sample.db")
cur = conn.cursor()

cur.execute("""
    CREATE TABLE IF NOT EXISTS users (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT NOT NULL,
        age INTEGER,
        email TEXT UNIQUE
    )
""")

users = [
    ("Alice", 28, "alice@example.com"),
    ("Bob", 35, "bob@example.com"),
    ("Charlie", 22, "charlie@example.com"),
]
cur.executemany("INSERT OR IGNORE INTO users (name, age, email) VALUES (?, ?, ?)", users)

conn.commit()
conn.close()
print("Database 'sample.db' created with table 'users' and sample data.")
