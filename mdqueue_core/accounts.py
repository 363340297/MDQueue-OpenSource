"""Persistent application identities for the isolated candidate.

This is an application authorization boundary, not an OS execution
boundary. Never give a shared web-process account permission to execute
untrusted multi-user scripts. The service must be served over an explicitly
secured transport; browser cookie/CSRF and network-wide rate limits are
separate deployment gates.
"""
from contextlib import contextmanager
from dataclasses import dataclass, field
import hashlib
import hmac
import os
from pathlib import Path
import re
import secrets
import sqlite3
import time
import uuid
from .ledger import Journal

ITERATIONS = 600_000
SESSION_SECONDS = 3600
LOGIN_WINDOW = 300
LOGIN_LIMIT = 5


class AccessDenied(PermissionError):
    pass


@dataclass(frozen=True)
class Principal:
    user_id: str
    name: str
    role: str


@dataclass(frozen=True)
class Session:
    bearer: str = field(repr=False)
    expires: int


class Accounts:
    def __init__(self,directory: Path,now=time.time):
        self.now = now
        directory = Path(directory)
        directory.mkdir(mode=0o700,exist_ok=True)
        Journal._check_private(directory,is_dir=True)
        self.path=directory/"accounts.sqlite3"
        try:
            fd=os.open(self.path,os.O_CREAT|os.O_EXCL|os.O_WRONLY|os.O_NOFOLLOW,0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
        Journal._check_private(self.path,is_dir=False)
        Journal._check_sidecars(self.path)
        with self.transaction() as db:
            # Use individual statements so initialization stays in the transaction.
            db.execute("""CREATE TABLE IF NOT EXISTS users(
                user_id TEXT PRIMARY KEY, name TEXT NOT NULL UNIQUE,
                role TEXT NOT NULL CHECK(role IN ('admin','member')),
                salt BLOB NOT NULL, verifier BLOB NOT NULL,
                enabled INTEGER NOT NULL DEFAULT 1 CHECK(enabled IN (0,1)),
                failed INTEGER NOT NULL DEFAULT 0, failed_since INTEGER NOT NULL DEFAULT 0
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS sessions(
                digest BLOB PRIMARY KEY,
                user_id TEXT NOT NULL REFERENCES users(user_id),
                expires INTEGER NOT NULL
            )""")

    @contextmanager
    def transaction(self):
        db=sqlite3.connect(self.path,timeout=10,isolation_level=None)
        db.row_factory=sqlite3.Row
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _name(value):
        if not isinstance(value,str) or not re.fullmatch(r"[a-z][a-z0-9_-]{2,31}",value):
            raise ValueError("Account name must be 3–32 lowercase ASCII characters")
        return value

    @staticmethod
    def _password_bytes(value,creation=False):
        if not isinstance(value,str):
            raise ValueError("Invalid passphrase")
        raw=value.encode("utf-8")
        if len(raw)>512 or (creation and len(value)<15):
            raise ValueError("Passphrase length not allowed")
        return raw

    @staticmethod
    def _derive(raw,salt):
        return hashlib.pbkdf2_hmac("sha256",raw,salt,ITERATIONS,dklen=32)

    def _create(self,db,name,passphrase,role):
        name=self._name(name)
        raw=self._password_bytes(passphrase,creation=True)
        salt=secrets.token_bytes(16)
        ident=uuid.uuid4().hex
        try:
            db.execute("INSERT INTO users(user_id,name,role,salt,verifier) VALUES(?,?,?,?,?)",
                       (ident,name,role,salt,self._derive(raw,salt)))
        except sqlite3.IntegrityError:
            raise ValueError("Account name unavailable") from None
        return Principal(ident,name,role)

    def bootstrap(self,name,passphrase):
        """Local deployment-only action; never expose over HTTP."""
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM users LIMIT 1").fetchone():
                raise AccessDenied("Already initialized")
            return self._create(db,name,passphrase,"admin")

    @staticmethod
    def _session_digest(bearer):
        if not isinstance(bearer,str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}",bearer):
            raise AccessDenied("Authentication required")
        return hashlib.sha256(bearer.encode("ascii")).digest()

    def _principal(self,db,bearer):
        if not isinstance(bearer,str):
            from .ai_gateway import Capability
            if type(bearer) is not Capability:
                raise AccessDenied()
            return bearer.principal(db,int(self.now()))
        digest=self._session_digest(bearer)
        row=db.execute("""SELECT u.user_id,u.name,u.role
              FROM sessions s JOIN users u ON u.user_id=s.user_id
              WHERE s.digest=? AND s.expires>? AND u.enabled=1""",
              (digest,int(self.now()))).fetchone()
        if row is None:
            raise AccessDenied("Authentication required")
        return Principal(*row)

    def principal(self,bearer):
        with self.transaction() as db:
            return self._principal(db,bearer)

    def create_member(self,bearer,name,passphrase):
        with self.transaction() as db:
            if self._principal(db,bearer).role!="admin":
                raise AccessDenied("Administrator required")
            return self._create(db,name,passphrase,"member")

    def disable_member(self,bearer,user_id):
        with self.transaction() as db:
            if self._principal(db,bearer).role!="admin":
                raise AccessDenied("Administrator required")
            # An administrator cannot disable the sole bootstrap admin.
            changed=db.execute("UPDATE users SET enabled=0 WHERE user_id=? AND role='member'",
                               (user_id,)).rowcount
            if changed!=1:
                raise AccessDenied("Member unavailable")
            db.execute("DELETE FROM sessions WHERE user_id=?",(user_id,))

    def login(self,name,passphrase):
        # A dummy salted derivation prevents obvious timing differences for
        # unknown names. Do not persist arbitrary attacker-supplied user names.
        try:
            name=self._name(name)
            raw=self._password_bytes(passphrase)
        except (ValueError,UnicodeError):
            raise AccessDenied("Invalid sign-in or temporarily limited") from None
        instant=int(self.now())
        result=None
        with self.transaction() as db:
            row=db.execute("SELECT * FROM users WHERE name=?",(name,)).fetchone()
            salt=bytes(16) if row is None else row["salt"]
            expected=bytes(32) if row is None else row["verifier"]
            matches=hmac.compare_digest(self._derive(raw,salt),expected)
            if row is not None and row["enabled"]:
                recent=instant-row["failed_since"] < LOGIN_WINDOW
                failed=row["failed"] if recent else 0
                if failed<LOGIN_LIMIT and matches:
                    bearer=secrets.token_urlsafe(32)
                    expires=instant+SESSION_SECONDS
                    db.execute("DELETE FROM sessions WHERE expires<=?",(instant,))
                    db.execute("INSERT INTO sessions VALUES(?,?,?)",
                               (self._session_digest(bearer),row["user_id"],expires))
                    db.execute("UPDATE users SET failed=0,failed_since=0 WHERE user_id=?",
                               (row["user_id"],))
                    result=Session(bearer,expires)
                elif failed<LOGIN_LIMIT:
                    db.execute("UPDATE users SET failed=?,failed_since=? WHERE user_id=?",
                               (failed+1,row["failed_since"] if recent else instant,row["user_id"]))
        if result is None:
            raise AccessDenied("Invalid sign-in or temporarily limited")
        return result

    def logout(self,bearer):
        digest=self._session_digest(bearer)
        with self.transaction() as db:
            db.execute("DELETE FROM sessions WHERE digest=?",(digest,))

    def members(self, bearer):
        with self.transaction() as db:
            if self._principal(db, bearer).role != "admin":
                raise AccessDenied()
            return [dict(r) for r in db.execute(
                "SELECT user_id,name,enabled FROM users WHERE role='member' ORDER BY name")]

    def enable_member(self, bearer, user_id):
        with self.transaction() as db:
            if self._principal(db, bearer).role != "admin":
                raise AccessDenied()
            if not isinstance(user_id, str) or not re.fullmatch("[0-9a-f]{32}", user_id):
                raise ValueError()
            if db.execute("UPDATE users SET enabled=1 WHERE role='member' AND user_id=?",
                          (user_id,)).rowcount != 1:
                raise AccessDenied()
