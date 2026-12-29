"""Loopback-only dashboard. No program execution or forwarding."""
from http.server import HTTPServer, BaseHTTPRequestHandler
from importlib.resources import files
from pathlib import Path
import json
import re
import os
import errno

from .accounts import AccessDenied
from .ledger import RequestConflict
from .service import DemoService, DemoTask

MAX_BODY=8192
STATIC={"/":("index.html","text/html; charset=utf-8"),
        "/app.js":("app.js","text/javascript; charset=utf-8"),
        "/style.css":("style.css","text/css; charset=utf-8")}


class LocalServer(HTTPServer):
    # On POSIX a closed loopback endpoint may still have TIME_WAIT sockets.
    # Never enable SO_REUSEPORT (including on Python versions that default to it).
    allow_reuse_address = os.name == "posix"
    allow_reuse_port = False
    def __init__(self,service: DemoService,port=8765,*,ai=False):
        self.ai=ai is True and getattr(service,"tpr_intake",False) is True
        if type(port) is not int or not 0<=port<=65535:
            raise ValueError("Invalid local port")
        self.synthetic=isinstance(service,DemoService)
        self.bridge=getattr(service,"guest_dashboard",False) is True
        self.service=service
        self.intake = getattr(service, "tpr_intake", False) is True
        try:
            super().__init__(("127.0.0.1",port),Handler)
        except OSError as exc:
            if exc.errno == errno.EADDRINUSE:
                raise OSError(exc.errno, "Loopback port busy. Keep the active server or wait for old connections to drain.") from exc
            raise
        self.authority="127.0.0.1:"+str(self.server_port)
        self.origin="http://"+self.authority

    def get_request(self):
        conn,address=super().get_request()
        conn.settimeout(5)
        return conn,address


class WebError(Exception):
    def __init__(self,status,message):
        self.status,self.message=status,message


class Handler(BaseHTTPRequestHandler):
    # No credentials, user IDs or request data in default access logs.
    def log_message(self,*args):
        pass

    def version_string(self):
        return "MDQueue-local-demo"

    def _reply(self,status,body,content_type):
        self.send_response(status)
        self.send_header("Content-Type",content_type)
        self.send_header("Content-Length",str(len(body)))
        self.send_header("Cache-Control","no-store")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; form-action 'none'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header("X-Content-Type-Options","nosniff")
        self.send_header("Referrer-Policy","no-referrer")
        self.send_header("Cross-Origin-Resource-Policy","same-origin")
        self.send_header("Connection","close")
        self.end_headers()
        self.close_connection=True
        if self.command!="HEAD":
            self.wfile.write(body)

    def _json(self,status,value):
        self._reply(status,json.dumps(value,ensure_ascii=False).encode(),
                    "application/json; charset=utf-8")

    def _single(self,name,required=False):
        values=self.headers.get_all(name,[])
        if len(values)>1 or required and len(values)!=1:
            raise WebError(400,"Invalid request header")
        return values[0] if values else None

    def _boundary(self,post):
        if self._single("Host",True)!=self.server.authority:
            raise WebError(403,"Host not allowed")
        origin=self._single("Origin")
        if (post or origin is not None) and origin!=self.server.origin:
            raise WebError(403,"Origin not allowed")
        site=self._single("Sec-Fetch-Site")
        if site not in (None,"none","same-origin"):
            raise WebError(403,"Cross-origin request refused")
        if self._single("Transfer-Encoding") is not None:
            raise WebError(400,"Transfer encoding not supported")
        length=self._single("Content-Length")
        if not post and length not in (None,"0"):
            raise WebError(400,"Unexpected request body")
        if self._single("Expect") is not None:
            raise WebError(400,"Expectation not supported")

    def _body(self):
        mime=self._single("Content-Type",True)
        if mime.lower()!="application/json":
            raise WebError(415,"JSON required")
        rawlen=self._single("Content-Length",True)
        if not re.fullmatch(r"[0-9]{1,5}",rawlen):
            raise WebError(400,"Invalid body length")
        length=int(rawlen)
        if not 1<=length<=MAX_BODY:
            raise WebError(413,"Body outside size limit")
        raw=self.rfile.read(length)
        if len(raw)!=length:
            raise WebError(400,"Incomplete body")
        def unique(pairs):
            result={}
            for key,val in pairs:
                if key in result:
                    raise ValueError("Duplicate key")
                result[key]=val
            return result
        try:
            data=json.loads(raw.decode("utf-8"),object_pairs_hook=unique)
        except (ValueError,UnicodeError,RecursionError):
            raise WebError(400,"Invalid JSON") from None
        if type(data) is not dict:
            raise WebError(400,"Object required")
        return data

    @staticmethod
    def _fields(data,*fields):
        if set(data)!=set(fields):
            raise WebError(400,"Unexpected or missing fields")

    def _bearer(self):
        auth=self._single("Authorization")
        if not isinstance(auth,str) or not auth.startswith("Bearer "):
            raise AccessDenied("Authentication required")
        return auth[7:]

    def _get(self):
        if self.path in STATIC:
            filename,mime=STATIC[self.path]
            self._reply(200,files("mdqueue_core").joinpath("ui",filename).read_bytes(),mime)
            return
        svc=self.server.service
        flags = dict(synthetic=self.server.synthetic, bridge=self.server.bridge)
        if self.server.intake:
            flags["intake"] = True
        if getattr(svc,"recurring",False):
            flags.update(recurring=True,minutes=svc.c["minutes"])
            if "ordinary_threads" in svc.c:
                flags.update(ordinary_threads=svc.c["ordinary_threads"])
        if self.path=="/api/mode":
            self._json(200,flags)
        elif self.server.intake and self.path=="/api/inputs":
            token=self._bearer()
            result={"inputs":svc.inputs(token)}
            if self.server.bridge:
                result["window"]=svc.window(token)
            self._json(200,result)
        elif self.server.intake and not self.server.bridge and self.path=="/api/members":
            raise WebError(403,"Local operator only")
        elif self.path=="/api/members":
            self._json(200,{"members":svc.accounts.members(self._bearer())})
        elif self.path=="/api/me":
            principal=svc.accounts.principal(self._bearer())
            profile={"name":principal.name,"role":principal.role}
            if self.server.bridge:
                profile["template"]=svc.template(self._bearer())
            self._json(200,profile)
        elif self.path=="/api/tasks":
            self._json(200,{"tasks":svc.list_tasks(self._bearer()),**flags})
        else:
            raise WebError(404,"Not found")

    def _post(self):
        svc=self.server.service
        data=self._body()
        if self.server.ai and self.path=="/api/ai/v1":
            from .ai_gateway import invoke
            self._fields(data,"tool","arguments")
            self._json(200,invoke(svc,self._bearer(),data["tool"],data["arguments"]))
            return
        if self.path=="/api/login":
            self._fields(data,"name","passphrase")
            session=svc.accounts.login(data["name"],data["passphrase"])
            self._json(200,{"bearer":session.bearer,"expires":session.expires})
            return
        bearer=self._bearer()
        # Route-independent authentication before any object-specific operation.
        svc.accounts.principal(bearer)
        if self.path=="/api/logout":
            self._fields(data)
            svc.accounts.logout(bearer)
            self._json(200,{"signed_out":True})
        elif not self.server.synthetic and self.path=="/api/result":
            self._fields(data,"request_id")
            self._reply(200,svc.result(bearer,data["request_id"]),"application/octet-stream")
        elif self.server.intake and self.path in ("/api/preflight","/api/tasks"):
            fields = ("label","input_id","priority")
            if self.path=="/api/preflight":
                self._fields(data,*fields)
                self._json(200,svc.preflight(bearer,**data))
            else:
                self._fields(data,*fields,"request_id")
                self._json(200,svc.submit(bearer,**data))
        elif not self.server.synthetic and self.path=="/api/preflight":
            self._fields(data,"label","sample")
            self._json(200,svc.preflight(bearer,data["label"],data["sample"]))
        elif not self.server.synthetic and self.path=="/api/tasks":
            self._fields(data,"request_id","label","sample")
            self._json(200,svc.submit(bearer,data["request_id"],data["label"],data["sample"]))
        elif self.path=="/api/tasks":
            self._fields(data,"request_id","label","steps","priority")
            task=DemoTask(data["label"],data["steps"],data["priority"])
            result=svc.submit(bearer,data["request_id"],task)
            self._json(200,result)
        elif self.path=="/api/reconcile":
            self._fields(data,"request_id")
            self._json(200,svc.reconcile(bearer,data["request_id"]))
        elif self.server.intake and not self.server.bridge and self.path.startswith("/api/members"):
            raise WebError(403,"Local operator only")
        elif self.path=="/api/members":
            self._fields(data,"name","passphrase")
            member=svc.accounts.create_member(bearer,data["name"],data["passphrase"])
            self._json(201,{"name":member.name,"user_id":member.user_id})
        elif self.path=="/api/members/enable":
            self._fields(data,"user_id")
            svc.accounts.enable_member(bearer,data["user_id"])
            self._json(200,{"enabled":True})
        elif self.path=="/api/members/disable":
            self._fields(data,"user_id")
            if not isinstance(data["user_id"],str) or not re.fullmatch(r"[0-9a-f]{32}",data["user_id"]):
                raise WebError(400,"Invalid member identifier")
            svc.accounts.disable_member(bearer,data["user_id"])
            self._json(200,{"disabled":True})
        else:
            raise WebError(404,"Not found")

    def _run(self,post):
        try:
            self._boundary(post)
            self._post() if post else self._get()
        except WebError as exc:
            self._json(exc.status,{"error":exc.message})
        except AccessDenied:
            self._json(401,{"error":"Authentication or authorization denied"})
        except RequestConflict:
            self._json(409,{"error":"Request conflicts with an existing task"})
        except (ValueError,TypeError,UnicodeError):
            self._json(400,{"error":"Invalid request"})
        except (OSError,RuntimeError):
            self._json(503,{"error":"Local service unavailable"})
        except Exception:
            self._json(500,{"error":"Local service error"})

    def do_GET(self):
        self._run(False)

    def do_POST(self):
        self._run(True)

    def _unsupported(self):
        self._json(405,{"error":"Method not allowed"})

    do_HEAD=do_OPTIONS=do_PUT=do_DELETE=do_PATCH=_unsupported
