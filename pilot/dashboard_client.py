"""Offline test fixture. No standalone entry."""
"""Optional offline console client when the guest has no graphical browser."""
from getpass import getpass
from hashlib import sha256
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import sys
import time
import uuid

sys.path.insert(0,str(Path(__file__).resolve().parent))
import pilot as p


def api(route, fields=None, token=None):
    conn = HTTPConnection("127.0.0.1", 8767, timeout=15)
    headers = {"Origin":"http://127.0.0.1:8767","Content-Type":"application/json"}
    if token:
        headers["Authorization"] = "Bearer "+token
    try:
        body = None if fields is None else json.dumps(fields).encode()
        conn.request("GET" if fields is None else "POST","/api/"+route,body,headers)
        r = conn.getresponse()
        data = r.read(131073)
        p.require(len(data)<=131072 and r.status in (200,201))
        return data if route=="result" else json.loads(data)
    finally:
        conn.close()


def main(args):
    p.require(sys.stdin.isatty() and args[:1]==[p.FLAG])
    c = p.guard()
    p.require(c.get("dashboard") and os.getuid()==c["users"]["ctl"])
    dynamic = c.get("dynamic") is True
    flags = dict(synthetic=False,bridge=True)
    if dynamic:
        flags["intake"] = True
    p.require(api("mode")==flags)
    mode, name, *rest = args[1:]
    p.require(mode in ("members","inspect") or
              (mode in ("inputs","enqueue","await-normal") if dynamic else mode=="register"))
    session = api("login",{"name":name,"passphrase":getpass("Test passphrase ")})["bearer"]
    try:
        profile = api("me",token=session)
        if mode=="members":
            p.require(profile["role"]=="admin" and len(rest)==2 and len(set(rest))==2)
            p.require(not api("members",token=session)["members"])
            for member in rest:
                secret=getpass("New test passphrase for "+member+" ")
                p.require(secret==getpass("Repeat passphrase "))
                api("members",dict(name=member,passphrase=secret),session)
            return
        p.require(profile["role"]=="member")
        if mode=="inputs":
            p.require(not rest)
            catalog=api("inputs",token=session)
            print(catalog["window"])
            for item in catalog["inputs"]:
                print(item["name"],item["steps"],item["atoms"],item["digest"])
            return
        if mode in ("enqueue","await-normal"):
            p.require(len(rest)==4)
            filename,priority,label,request=rest
            p.Journal._request_id(request)
            catalog=api("inputs",token=session)
            if mode=="await-normal":
                # Poll read-only until the controller has witnessed batch startup.
                # There is exactly one POST to tasks, with a caller-retained UUID.
                p.require(priority=="normal")
                deadline=time.monotonic()+120
                while catalog["window"]!="ACCEPTING":
                    p.require(catalog["window"]=="ARMED" and time.monotonic()<deadline)
                    time.sleep(.25)
                    catalog=api("inputs",token=session)
            item,=(x for x in catalog["inputs"] if x["name"]==filename)
            body=dict(input_id=item["id"],label=label,priority=priority)
            api("preflight",body,session)
            task=api("tasks",dict(body,request_id=request),session)
            p.require(task["request_id"]==request)
            print(task["receipt"],request)
            return
        if mode=="register":
            p.require(rest==["--confirm-fixed-batch"])
            kind=profile["template"]
            p.require(kind in ("explore","ordinary") and not api("tasks",token=session)["tasks"])
            for i in range(1 if kind=="explore" else 2):
                body=dict(label="氩气试验 "+str(i+1),sample=kind)
                api("preflight",body,session)
                task=api("tasks",dict(body,request_id=str(uuid.uuid4())),session)
                p.require(task["receipt"]=="LOCAL")
        else:
            p.require(not rest)
        for row in api("tasks",token=session)["tasks"]:
            verified=False
            if row["result_sha256"]:
                data=api("result",{"request_id":row["request_id"]},session)
                p.require(sha256(data).hexdigest()==row["result_sha256"])
                verified=True
            print(row["receipt"],row["execution_state"],row["steps"],row["saved"],
                  row["resumed"],len(row["attempts"]),verified)
    finally:
        api("logout",{},session)
