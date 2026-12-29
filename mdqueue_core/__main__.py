"""Command-line entry point (no listener, no credentials, no network setup)."""
import argparse
import json
from pathlib import Path
from .progress import parse_progress, read_progress
from .slurm import list_jobs, parse_squeue

def main(argv=None):
    parser = argparse.ArgumentParser(description="MDQueue core observation tools")
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("demo", help="Use synthetic local data; no Slurm required")
    sub.add_parser("jobs", help="Read jobs belonging to this account from local Slurm")
    progress = sub.add_parser("progress", help="Read one local GROMACS log")
    progress.add_argument("log", type=Path)
    args = parser.parse_args(argv)
    try:
        if args.action == "demo":
            demo = "nsteps = 100000\ninit-step = 0\ndt = 0.002\ntinit = 0\nStep Time\n25000 50.0\n"
            output = {"mode": "synthetic", "jobs": [j.to_dict() for j in parse_squeue("12|RUNNING|02:10\n13|PENDING|0:00")],
                      "progress": parse_progress(demo, demo).to_dict()}
        elif args.action == "jobs":
            output = {"mode": "local-slurm", "jobs": [j.to_dict() for j in list_jobs()]}
        else:
            output = {"mode": "log-observation", "progress": read_progress(args.log).to_dict()}
        print(json.dumps(output, indent=2))
        return 0
    except (OSError, ValueError, RuntimeError) as exc:
        # Do not emit full paths or arbitrary command output.
        parser.exit(1, "MDQueue could not complete the requested observation.\n")

if __name__ == "__main__":
    raise SystemExit(main())
