from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
import secrets
import shutil
import socket
import ssl
import subprocess
import uuid

from mdqueue_core.accounts import Accounts,AccessDenied
from mdqueue_core.bindings import BindingAuthority,AuthenticatedPeer,GRANT_SECONDS
from mdqueue_core.ledger import RequestConflict

def digest(s):return sha256(s.encode()).hexdigest()


class BindingsTests(TestCase):
    def setUp(self):
        self.temp=TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.clock=[1_800_000_000]
        self.accounts=Accounts(self.root,now=lambda:self.clock[0])
        phrase=secrets.token_urlsafe(24)
        self.accounts.bootstrap("demo_admin",phrase)
        self.admin=self.accounts.login("demo_admin",phrase).bearer
        self.one=self.accounts.create_member(self.admin,"demo_one",phrase)
        self.two=self.accounts.create_member(self.admin,"demo_two",phrase)
        self.first=self.accounts.login("demo_one",phrase).bearer
        self.second=self.accounts.login("demo_two",phrase).bearer
        self.auth=BindingAuthority(self.accounts)
        self.peer=AuthenticatedPeer(digest("synthetic peer"))
        self.other=AuthenticatedPeer(digest("other synthetic peer"))
        self.binding=self.auth.register(self.admin,self.one.user_id,"demo_cluster",1001,self.peer)
        self.payload=digest("synthetic workload")

    def grant(self,request=None):
        return self.auth.issue(self.first,self.binding.binding_id,request or str(uuid.uuid4()),"submit",self.payload)

    def test_unique_worker_identity_and_no_privileged_uid(self):
        with self.assertRaises(RequestConflict):
            self.auth.register(self.admin,self.two.user_id,"demo_cluster",1001,self.other)
        with self.assertRaises(RequestConflict):
            self.auth.register(self.admin,self.two.user_id,"another",1002,self.peer)
        with self.assertRaises(AccessDenied):
            self.auth.register(self.admin,self.two.user_id,"another",0,self.other)
        with self.assertRaises(AccessDenied):
            self.auth.register(self.first,self.two.user_id,"another",1002,self.other)

    def test_cross_owner_even_admin_cannot_issue_or_read(self):
        for bearer in (self.second,self.admin):
            with self.assertRaises(AccessDenied):self.auth.status(bearer,self.binding.binding_id)
            with self.assertRaises(AccessDenied):
                self.auth.issue(bearer,self.binding.binding_id,str(uuid.uuid4()),"submit",self.payload)

    def test_exact_mtls_identity_one_time_claim_and_receipt(self):
        grant=self.grant()
        with self.assertRaises(AccessDenied):self.auth.claim(self.other,grant.proof)
        claim=self.auth.claim(self.peer,grant.proof)
        self.assertEqual((claim.binding.owner,claim.binding.uid,claim.payload_sha256),
                         (self.one.user_id,1001,self.payload))
        with self.assertRaises(AccessDenied):self.auth.claim(self.peer,grant.proof)
        with self.assertRaises(AccessDenied):
            self.auth.resolve(self.other,claim.action_id,self.payload,digest("receipt"))
        with self.assertRaises(AccessDenied):
            self.auth.resolve(self.peer,claim.action_id,digest("wrong"),digest("receipt"))
        self.auth.resolve(self.peer,claim.action_id,self.payload,digest("receipt"))
        with self.assertRaises(AccessDenied):
            self.auth.resolve(self.peer,claim.action_id,self.payload,digest("receipt"))

    def test_replay_and_expiry(self):
        rid=str(uuid.uuid4())
        grant=self.grant(rid)
        self.clock[0]+=GRANT_SECONDS
        with self.assertRaises(AccessDenied):self.auth.claim(self.peer,grant.proof)
        with self.assertRaises(RequestConflict):self.grant(rid)
        with self.accounts.transaction() as db:
            self.assertNotIn(grant.proof.encode(),[r[0] for r in db.execute("SELECT proof_digest FROM worker_grants")])
        self.assertNotIn(grant.proof,repr(grant))

    def test_revocation_rotation_and_claimed_blocks(self):
        grant=self.grant()
        claim=self.auth.claim(self.peer,grant.proof)
        with self.assertRaises(RequestConflict):self.auth.revoke(self.admin,self.binding.binding_id)
        self.auth.resolve(self.peer,claim.action_id,self.payload,digest("receipt"))
        old_rid=str(uuid.uuid4())
        old=self.grant(old_rid)
        revoked=self.auth.revoke(self.admin,self.binding.binding_id)
        self.assertFalse(revoked.active)
        with self.assertRaises(AccessDenied):self.auth.claim(self.peer,old.proof)
        with self.assertRaises(AccessDenied):self.auth.reauthorize(self.admin,self.binding.binding_id,self.peer)
        rotated=self.auth.reauthorize(self.admin,self.binding.binding_id,self.other)
        self.assertEqual(rotated.version,self.binding.version+2)
        with self.assertRaises(RequestConflict):self.grant(old_rid)
        new=self.grant()
        with self.assertRaises(AccessDenied):self.auth.claim(self.peer,new.proof)
        self.assertEqual(self.auth.claim(self.other,new.proof).binding.version,rotated.version)

    def test_disabled_owner_cannot_claim(self):
        grant=self.grant()
        self.accounts.disable_member(self.admin,self.one.user_id)
        with self.assertRaises(AccessDenied):self.auth.claim(self.peer,grant.proof)

    def test_concurrent_claim_and_restart(self):
        grant=self.grant()
        reopened=BindingAuthority(Accounts(self.root,now=lambda:self.clock[0]))
        def attempt(_):
            try:reopened.claim(self.peer,grant.proof);return True
            except AccessDenied:return False
        with ThreadPoolExecutor(max_workers=6) as pool:
            self.assertEqual(sum(pool.map(attempt,range(12))),1)

    def test_plain_socket_not_identity(self):
        left,right=socket.socketpair()
        with left,right:
            with self.assertRaises(AccessDenied):AuthenticatedPeer.from_verified_socket(left)


class MutualTLSTests(TestCase):
    def test_verified_tls_peer_fingerprint(self):
        executable=shutil.which("openssl")
        if not executable:self.skipTest("Local OpenSSL fixture generator unavailable")
        with TemporaryDirectory() as tmp:
            root=Path(tmp)
            def run(*args):
                subprocess.run([executable,*args],cwd=root,check=True,timeout=15,
                               stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
            # Ephemeral, self-contained fixture CA, server and client certs.
            run("req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=fixture-ca",
                "-keyout","ca.key","-out","ca.pem",
                "-addext","basicConstraints=critical,CA:TRUE",
                "-addext","keyUsage=critical,keyCertSign,cRLSign",
                "-addext","subjectKeyIdentifier=hash")
            for name in ("server","client"):
                run("req","-newkey","rsa:2048","-nodes","-subj","/CN="+name,
                    "-keyout",name+".key","-out",name+".csr")
                usage="serverAuth" if name=="server" else "clientAuth"
                (root/(name+".ext")).write_text(
                    "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
                    "subjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid,issuer\n"
                    "extendedKeyUsage="+usage+"\nsubjectAltName=DNS:"+name+"\n")
                run("x509","-req","-in",name+".csr","-CA","ca.pem","-CAkey","ca.key",
                    "-CAcreateserial","-days","1","-out",name+".pem","-extfile",name+".ext")
            server=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            server.verify_mode=ssl.CERT_REQUIRED
            server.load_verify_locations(root/"ca.pem")
            server.load_cert_chain(root/"server.pem",root/"server.key")
            client=ssl.create_default_context(cafile=str(root/"ca.pem"))
            client.load_cert_chain(root/"client.pem",root/"client.key")
            left,right=socket.socketpair()
            left.settimeout(5);right.settimeout(5)
            def receive():
                with server.wrap_socket(left,server_side=True) as conn:
                    return AuthenticatedPeer.from_verified_socket(conn)
            with ThreadPoolExecutor(max_workers=1) as pool:
                result=pool.submit(receive)
                with client.wrap_socket(right,server_hostname="server"):
                    peer=result.result(timeout=5)
            expected=sha256(ssl.PEM_cert_to_DER_cert((root/"client.pem").read_text())).hexdigest()
            self.assertEqual(peer.fingerprint,expected)
            # A client without a certificate cannot create a worker peer.
            anonymous=ssl.create_default_context(cafile=str(root/"ca.pem"))
            left,right=socket.socketpair()
            left.settimeout(5);right.settimeout(5)
            with ThreadPoolExecutor(max_workers=1) as pool:
                result=pool.submit(receive)
                try:
                    with anonymous.wrap_socket(right,server_hostname="server") as connection:
                        connection.recv(1)
                except (ssl.SSLError,ConnectionError,TimeoutError):
                    pass
                with self.assertRaises((ssl.SSLError,AccessDenied)):
                    result.result(timeout=5)
