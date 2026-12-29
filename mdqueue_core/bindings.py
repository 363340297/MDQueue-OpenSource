"""Pre-release worker identity authorization (no live worker endpoint).

Use OS-owned, independently provisioned workers and standard mutual TLS,
not an application-supplied username or UID. The trusted deployment
administrator must verify each certificate's intended cluster and
unprivileged OS identity before registering its fingerprint. This module
does not provision accounts, certificates, SSH access or execute jobs.
"""
from dataclasses import dataclass,field
import hashlib
import re
import secrets
import sqlite3
import ssl
import uuid

from .accounts import Accounts,AccessDenied
from .ledger import Journal,RequestConflict

ACTIONS=("observe","preflight","submit")
GRANT_SECONDS=120


def _hex(value,n):
    return type(value) is str and re.fullmatch("[0-9a-f]{"+str(n)+"}",value) is not None


@dataclass(frozen=True)
class AuthenticatedPeer:
    # Construct only on the trusted receiving side of a verified TLS channel.
    fingerprint: str

    @classmethod
    def from_verified_socket(cls,connection):
        if (not isinstance(connection,ssl.SSLSocket) or not connection.server_side
                or connection.context.verify_mode!=ssl.CERT_REQUIRED):
            raise AccessDenied("Mutual TLS required")
        try:
            if not connection.getpeercert():
                raise ValueError()
            certificate=connection.getpeercert(binary_form=True)
            if not certificate:
                raise ValueError()
            return cls(hashlib.sha256(certificate).hexdigest())
        except (ssl.SSLError,OSError,ValueError):
            raise AccessDenied("Verified worker certificate required") from None


@dataclass(frozen=True)
class Binding:
    binding_id: str
    owner: str
    cluster: str
    uid: int
    version: int
    active: bool


@dataclass(frozen=True)
class Grant:
    action_id: str
    proof: str=field(repr=False)
    expires: int


@dataclass(frozen=True)
class Claim:
    action_id: str
    binding: Binding
    request_id: str
    action: str
    payload_sha256: str


class BindingAuthority:
    """Server-side registry only; never expose these functions directly to clients."""
    def __init__(self,accounts: Accounts):
        self.accounts=accounts
        with accounts.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS worker_bindings(
              binding_id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES users(user_id),
              cluster TEXT NOT NULL, uid INTEGER NOT NULL, fingerprint TEXT NOT NULL UNIQUE,
              version INTEGER NOT NULL, active INTEGER NOT NULL CHECK(active IN (0,1)),
              UNIQUE(cluster,uid)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS retired_fingerprints(
              fingerprint TEXT PRIMARY KEY
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS worker_grants(
              action_id TEXT PRIMARY KEY, binding_id TEXT NOT NULL REFERENCES worker_bindings(binding_id),
              version INTEGER NOT NULL, request_id TEXT NOT NULL, action TEXT NOT NULL,
              payload_sha256 TEXT NOT NULL, proof_digest BLOB NOT NULL UNIQUE,
              expires INTEGER NOT NULL, state TEXT NOT NULL
                CHECK(state IN ('ISSUED','CLAIMED','RESOLVED','REVOKED')),
              receipt_digest TEXT,
              UNIQUE(binding_id,request_id)
            )""")

    @staticmethod
    def _view(row):
        return Binding(row["binding_id"],row["owner"],row["cluster"],row["uid"],
                       row["version"],bool(row["active"]))

    def _admin(self,db,bearer):
        if self.accounts._principal(db,bearer).role!="admin":
            raise AccessDenied("Deployment administrator required")

    @staticmethod
    def _row(db,binding_id):
        if not _hex(binding_id,32):
            raise AccessDenied("Binding unavailable")
        row=db.execute("SELECT * FROM worker_bindings WHERE binding_id=?",(binding_id,)).fetchone()
        if row is None:
            raise AccessDenied("Binding unavailable")
        return row

    @staticmethod
    def _validate_worker(cluster,uid,peer):
        if (type(cluster) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}",cluster)
                or type(uid) is not int or not 0<uid<=2**32-1
                or type(peer) is not AuthenticatedPeer or not _hex(peer.fingerprint,64)):
            raise AccessDenied("Verified unprivileged worker identity required")

    def register(self,admin_bearer,owner,cluster,uid,peer):
        """Trusted deployment ceremony; verify OS identity independently first."""
        self._validate_worker(cluster,uid,peer)
        if not _hex(owner,32):
            raise AccessDenied("Owner unavailable")
        with self.accounts.transaction() as db:
            self._admin(db,admin_bearer)
            return self._register(db,owner,cluster,uid,peer)

    def _register(self,db,owner,cluster,uid,peer):
        """Only inside a transaction with an authenticated deployment admin."""
        self._validate_worker(cluster,uid,peer)
        if not _hex(owner,32):
            raise AccessDenied("Owner unavailable")
        if not db.execute("SELECT 1 FROM users WHERE user_id=? AND enabled=1",(owner,)).fetchone():
            raise AccessDenied("Owner unavailable")
        if db.execute("SELECT 1 FROM retired_fingerprints WHERE fingerprint=?",(peer.fingerprint,)).fetchone():
            raise AccessDenied("Retired certificate")
        ident=uuid.uuid4().hex
        try:
            db.execute("INSERT INTO worker_bindings VALUES(?,?,?,?,?,1,1)",
                       (ident,owner,cluster,uid,peer.fingerprint))
        except sqlite3.IntegrityError:
            raise RequestConflict("Worker/UID is already assigned") from None
        return self._view(self._row(db,ident))

    def revoke(self,admin_bearer,binding_id):
        # No implicit cancellation or reissue. An unresolved claim blocks
        # revocation; actual task/control gates must also be integrated.
        with self.accounts.transaction() as db:
            self._admin(db,admin_bearer)
            row=self._row(db,binding_id)
            if not row["active"]:
                return self._view(row)
            if db.execute("SELECT 1 FROM worker_grants WHERE binding_id=? AND state='CLAIMED'",(binding_id,)).fetchone():
                raise RequestConflict("Unresolved worker action; manual reconciliation required")
            db.execute("UPDATE worker_bindings SET active=0,version=version+1 WHERE binding_id=?",(binding_id,))
            db.execute("UPDATE worker_grants SET state='REVOKED' WHERE binding_id=? AND state='ISSUED'",(binding_id,))
            db.execute("INSERT OR IGNORE INTO retired_fingerprints VALUES(?)",(row["fingerprint"],))
            return self._view(self._row(db,binding_id))

    def reauthorize(self,admin_bearer,binding_id,peer):
        with self.accounts.transaction() as db:
            self._admin(db,admin_bearer)
            row=self._row(db,binding_id)
            self._validate_worker(row["cluster"],row["uid"],peer)
            if row["active"]:
                raise RequestConflict("Revoke the old binding first")
            if not db.execute("SELECT 1 FROM users WHERE user_id=? AND enabled=1",(row["owner"],)).fetchone():
                raise AccessDenied("Owner unavailable")
            if db.execute("SELECT 1 FROM retired_fingerprints WHERE fingerprint=?",(peer.fingerprint,)).fetchone():
                raise AccessDenied("Retired certificate")
            try:
                db.execute("UPDATE worker_bindings SET fingerprint=?,active=1,version=version+1 WHERE binding_id=?",
                           (peer.fingerprint,binding_id))
            except sqlite3.IntegrityError:
                raise RequestConflict("Worker certificate already assigned") from None
            return self._view(self._row(db,binding_id))

    def issue(self,bearer,binding_id,request_id,action,payload_sha256):
        """Authenticated application owner authorizes one bounded action."""
        request_id=Journal._request_id(request_id)
        if action not in ACTIONS or not _hex(payload_sha256,64):
            raise ValueError("Unsupported worker action")
        with self.accounts.transaction() as db:
            owner=self.accounts._principal(db,bearer).user_id
            return self._issue(db,owner,binding_id,request_id,action,payload_sha256)

    def _issue(self,db,owner,binding_id,request_id,action,payload_sha256):
        """Trusted transaction only. Verify a durable owner consent before use."""
        Journal._request_id(request_id)
        if action not in ACTIONS or not _hex(payload_sha256,64):
            raise ValueError("Unsupported action")
        b=self._row(db,binding_id)
        if b["owner"]!=owner or not b["active"]:
            raise AccessDenied("Binding unavailable")
        if db.execute("SELECT 1 FROM worker_grants WHERE binding_id=? AND request_id=?",
                      (binding_id,request_id)).fetchone():
            # Lost proof is not replaced; no repeated action dispatch.
            raise RequestConflict("Request already reserved; reconcile instead")
        action_id=uuid.uuid4().hex
        proof=secrets.token_urlsafe(32)
        expires=int(self.accounts.now())+GRANT_SECONDS
        db.execute("INSERT INTO worker_grants VALUES(?,?,?,?,?,?,?,?,'ISSUED',NULL)",
                   (action_id,binding_id,b["version"],request_id,action,payload_sha256,
                    hashlib.sha256(proof.encode()).digest(),expires))
        return Grant(action_id,proof,expires)

    @staticmethod
    def _peer_matches(b,peer):
        return type(peer) is AuthenticatedPeer and b["fingerprint"]==peer.fingerprint

    def claim(self,peer,proof):
        """One-time claim after mTLS verification on the trusted worker channel."""
        if type(proof) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{43}",proof):
            raise AccessDenied("Grant unavailable")
        digest=hashlib.sha256(proof.encode()).digest()
        with self.accounts.transaction() as db:
            g=db.execute("SELECT * FROM worker_grants WHERE proof_digest=?",(digest,)).fetchone()
            if g is None or g["state"]!="ISSUED" or g["expires"]<=int(self.accounts.now()):
                raise AccessDenied("Grant unavailable")
            b=self._row(db,g["binding_id"])
            if (not b["active"] or b["version"]!=g["version"] or not self._peer_matches(b,peer)
                    or not db.execute("SELECT 1 FROM users WHERE user_id=? AND enabled=1",(b["owner"],)).fetchone()):
                raise AccessDenied("Grant unavailable")
            db.execute("UPDATE worker_grants SET state='CLAIMED' WHERE action_id=?",(g["action_id"],))
            return Claim(g["action_id"],self._view(b),g["request_id"],g["action"],g["payload_sha256"])

    def resolve(self,peer,action_id,payload_sha256,receipt_sha256):
        """Record a verified worker receipt only; no external action or retry."""
        if not _hex(action_id,32) or not _hex(payload_sha256,64) or not _hex(receipt_sha256,64):
            raise AccessDenied("Receipt unavailable")
        with self.accounts.transaction() as db:
            g=db.execute("SELECT * FROM worker_grants WHERE action_id=?",(action_id,)).fetchone()
            if g is None or g["state"]!="CLAIMED" or g["payload_sha256"]!=payload_sha256:
                raise AccessDenied("Receipt unavailable")
            b=self._row(db,g["binding_id"])
            if not b["active"] or b["version"]!=g["version"] or not self._peer_matches(b,peer):
                raise AccessDenied("Receipt unavailable")
            db.execute("UPDATE worker_grants SET state='RESOLVED',receipt_digest=? WHERE action_id=?",
                       (receipt_sha256,action_id))

    def status(self,bearer,binding_id):
        with self.accounts.transaction() as db:
            owner=self.accounts._principal(db,bearer).user_id
            b=self._row(db,binding_id)
            if b["owner"]!=owner:
                raise AccessDenied("Binding unavailable")
            return self._view(b)
