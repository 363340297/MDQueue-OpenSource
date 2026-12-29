"""Optional official SDK adapter. No login, scheduler, subprocess or file tools."""
import argparse
import asyncio
from http.client import HTTPConnection
import json
import logging
from pathlib import Path
import sys
import os
from .ai_cli import load
from .ai_contract import TOOLS,tools,validate
from .ai_gateway import _hash


class LocalAPI:
    def __init__(self,path):
        record=load(path)
        self.secret=record["secret"]
        _hash(self.secret)
        self.port=record["port"]
        if type(self.port) is not int or not 1024<=self.port<=65535 or record["scope"] not in ("read","submit"):
            raise ValueError()
        self.names=set(TOOLS)
        if record["scope"]=="read":
            self.names.remove("submit_task")

    def call(self,name,args):
        raw=json.dumps(dict(tool=name,arguments=args),allow_nan=False).encode()
        if len(raw)>8192:
            raise ValueError()
        c=HTTPConnection("127.0.0.1",self.port,timeout=8)
        try:
            c.request("POST","/api/ai/v1",raw,{"Content-Type":"application/json",
                "Origin":f"http://127.0.0.1:{self.port}","Authorization":"Bearer "+self.secret})
            reply=c.getresponse()
            if reply.status!=200:
                if reply.status in (400,401,409):
                    raise PermissionError()
                raise OSError()
            data=reply.read(262145)
            if len(data)>262144:
                raise ValueError()
            result=json.loads(data)
            if result["version"]!=1 or type(result["data"]) is not dict:
                raise ValueError()
            return result
        finally:
            c.close()


async def serve(api):
    if os.getuid()==0 or os.getuid()!=os.geteuid():
        raise PermissionError()
    from mcp import types
    from mcp.server import Server
    from mcp.server.stdio import stdio_server
    logging.disable(logging.CRITICAL)
    server=Server("mdqueue-v1")

    @server.list_tools()
    async def discover():
        return [types.Tool(**item,annotations=types.ToolAnnotations(
                    readOnlyHint=item["name"]!="submit_task",destructiveHint=False,
                    idempotentHint=True,openWorldHint=False)) for item in tools(api.names)]

    @server.call_tool(validate_input=False)
    async def call(name,arguments):
        # Reject unknown tools locally. Backend independently enforces scopes and schema.
        try:
            if name not in api.names:
                raise PermissionError()
            validate(name,arguments)
            result=api.call(name,arguments)
            return types.CallToolResult(structuredContent=result,
                content=[types.TextContent(type="text",text=json.dumps(result,ensure_ascii=False))])
        except PermissionError:
            code="DENIED_OR_CONFLICT"
        except Exception:
            code="UNCONFIRMED"
        return types.CallToolResult(isError=True,content=[types.TextContent(type="text",
            text=code+". Check original request only. Do not resubmit.")])

    async with stdio_server() as (rx,tx):
        await server.run(rx,tx,server.create_initialization_options())


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--grant-file",required=True,type=Path)
    try:
        asyncio.run(serve(LocalAPI(parser.parse_args().grant_file)))
    except Exception:
        sys.exit("MDQueue unavailable. Verify the private grant and optional SDK.")


if __name__=="__main__":
    main()
