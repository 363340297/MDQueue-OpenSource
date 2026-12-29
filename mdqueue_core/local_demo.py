"""Explicit local deployment and trusted synthetic controller."""
import argparse
from getpass import getpass
from hashlib import sha256
import json
from pathlib import Path

from .coordination import Event,SlotObservation
from .service import DemoService
from .web import LocalServer


def step(service):
    # Only the trusted local simulation operator can use this entrypoint.
    # This function manufactures evidence for synthetic state transitions;
    # NEVER use it against a real execution backend.
    controller=service.coordinator
    with service.accounts.transaction() as db:
        row=controller._active(db)
        row=dict(row) if row is not None else None
    obs=(SlotObservation.idle() if row is None else
         SlotObservation.occupied(str(row["native_id"]),row["epoch"]))
    decision=controller.observe_and_plan(obs)
    if decision.action in ("continue","waiting_for_checkpoint_and_exit"):
        if row is None or row["version"]!=decision.version:
            return {"action":"retry_observation","synthetic":True}
        if decision.action=="waiting_for_checkpoint_and_exit":
            marker=sha256(("demo-checkpoint:"+decision.native_id+":"+str(decision.epoch)).encode()).hexdigest()
            event=Event(decision.native_id,decision.epoch,decision.version,
                        "yield",row["steps"],True,marker)
        else:
            steps=min(row["total_steps"],row["steps"]+max(1,row["total_steps"]//10))
            finished=steps==row["total_steps"]
            event=Event(decision.native_id,decision.epoch,decision.version,
                        "complete" if finished else "progress",steps,finished)
        applied=controller.apply(event)
        return {"action":event.kind if applied else "retry_observation","synthetic":True}
    return {"action":decision.action,"synthetic":True}


def main(argv=None):
    parser=argparse.ArgumentParser(description="MDQueue local synthetic demo only")
    parser.add_argument("--state",type=Path,required=True,help="Private data directory outside the source tree")
    sub=parser.add_subparsers(dest="action",required=True)
    setup=sub.add_parser("init",help="Explicit first administrator setup")
    setup.add_argument("--name",required=True)
    serve=sub.add_parser("serve",help="Start loopback-only demo")
    serve.add_argument("--port",type=int,default=8765)
    sub.add_parser("step",help="Advance synthetic simulation; trusted local operator only")
    args=parser.parse_args(argv)
    try:
        service=DemoService(args.state)
        if args.action=="init":
            first=getpass("New administrator passphrase: ")
            second=getpass("Repeat passphrase: ")
            if first!=second:
                parser.exit(1,"Passphrases do not match.\n")
            service.accounts.bootstrap(args.name,first)
            print("Local synthetic account store initialized.")
        elif args.action=="serve":
            with LocalServer(service,args.port) as server:
                print("Synthetic dashboard: "+server.origin,flush=True)
                try:
                    server.serve_forever()
                except KeyboardInterrupt:
                    pass
        else:
            print(json.dumps(step(service)))
        return 0
    except (OSError,ValueError,RuntimeError):
        parser.exit(1,"Local demo operation refused or unavailable.\n")

if __name__=="__main__":
    raise SystemExit(main())
