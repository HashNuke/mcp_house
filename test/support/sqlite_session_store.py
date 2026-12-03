"""Independent transactional adapter fixture with a database-owned test clock."""
import base64
import secrets
import sqlite3
import sys


def transact(db, operation, args):
    if operation == "create":
        db.execute("CREATE TABLE clock (now INTEGER)")
        db.execute("INSERT INTO clock VALUES (0)")
        db.execute("""CREATE TABLE sessions (namespace TEXT, id TEXT, owner TEXT,
            revision TEXT, idle INTEGER, lifetime_end INTEGER, expiry INTEGER,
            initialized INTEGER, PRIMARY KEY(namespace,id))""")
        return "ok"

    if operation == "advance":
        db.execute("UPDATE clock SET now=now+?", args)
        return "ok"

    now, = db.execute("SELECT now FROM clock").fetchone()
    if operation == "open":
        ns, owner, rev, idle, lifetime = args
        sid = base64.b85encode(secrets.token_bytes(16)).decode("ascii")
        db.execute("INSERT INTO sessions VALUES (?,?,?,?,?,?,?,0)",
                   (ns, base64.b64encode(sid.encode()).decode(), owner, rev, int(idle), now+int(lifetime),
                    now+min(int(idle), int(lifetime))))
        return "id " + sid

    ns, sid, owner, revision = args
    row = db.execute("""SELECT revision,idle,lifetime_end FROM sessions
                        WHERE namespace=? AND id=? AND owner=? AND expiry>?""",
                     (ns, sid, owner, now)).fetchone()
    if row is None:
        return "not_found"
    stored_revision, idle, lifetime_end = row
    if stored_revision != revision:
        return "wrong_revision"
    if operation == "close":
        db.execute("DELETE FROM sessions WHERE namespace=? AND id=?", (ns,sid))
    else:
        db.execute("""UPDATE sessions SET expiry=?, initialized=MAX(initialized,?)
                      WHERE namespace=? AND id=?""",
                   (min(now+idle,lifetime_end),operation == "initialized",ns,sid))
    return "ok"


with sqlite3.connect(sys.argv[1]) as connection:
    connection.execute("BEGIN IMMEDIATE")
    result = transact(connection, sys.argv[2], sys.argv[3:])
print(result)
