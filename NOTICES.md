# MDQueue CPU 0.0.1 — notices

MDQueue is licensed under the MIT License. See the included LICENSE file. The checkpoint, observation and progress modules adapt earlier MDQueue managed-runner and runtime-monitoring code. The small synthetic argon example is part of MDQueue.

## Separately installed components

The core wheel uses the Python standard library. A node runs separately installed Slurm and GROMACS commands. The optional local MCP server imports the SDK when run. This distribution includes no third-party wheels, engine, scheduler, MCP SDK, operating system image, force field or water box.

| Component | Role and upstream terms |
|---|---|
| Python 3.12 | Interpreter and standard library. [PSF license and component notices](https://docs.python.org/3.12/license.html) |
| SQLite | Accessed through Python sqlite3. [SQLite core public domain statement](https://www.sqlite.org/copyright.html) |
| Slurm 23.11.4 | Scheduler and accounting commands. [GPL-2.0-or-later, exceptions and file-specific terms](https://github.com/SchedMD/slurm/blob/slurm-23-11-4-1/COPYING) |
| GROMACS 2026.3 | External MD engine and native file readers. [LGPL-2.1-or-later and upstream credits](https://manual.gromacs.org/2026.3/reference-manual/preface.html) |
| MCP Python SDK 1.30.0 | Optional local stdio support. [MIT](https://github.com/modelcontextprotocol/python-sdk/blob/v1.30.0/LICENSE) |

The node operator provisions the operating system, MUNGE and accounting database separately. The source and node archives include DEPENDENCIES.md with reference versions and package sources. Consult the license files and notices of the exact packages you install or redistribute, including transitive dependencies and any separately obtained simulation inputs.
