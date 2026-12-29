# MDQueue CPU

MDQueue gives two members a private view of their GROMACS jobs on one dedicated Linux node. A member selects a prechecked TPR in the local web console, reviews its digest and resource budget, and registers it once. The controller submits a fixed CPU job to Slurm. The console distinguishes local registration, a scheduler receipt, measured progress and verified completion.

**0.0.1 · CPU preview** · [中文上手](QUICKSTART.md) · [管理员手册](NODE.md) · [较大水盒](RESEARCH.md) · [AI](AI.md) · [验收与限制](RELEASE.md)

## Pick a package

For a first look, use the wheel and the synthetic demo. For real jobs on a dedicated offline node, start with the node archive. Dispatch and AI access are disabled by default.

| File | Purpose |
|---|---|
| `mdqueue-node-0.0.1.tar.gz` | Offline installer, node runtime, configuration template and manuals |
| `mdqueue-source-0.0.1.tar.gz` | Same node plus build metadata and tests |
| `mdqueue_core-0.0.1-py3-none-any.whl` | Python 3.12 tools, synthetic demo and optional MCP adapter. The node controller is distributed separately |

Check the artifact digest against a trusted copy of SHA256SUMS before extracting. The archives contain no system provisioning tools, default credentials, simulation engine or third-party wheels.

## Try the interface without Slurm

In a private working directory on a trusted local machine with Python 3.12, put the wheel beside your terminal and use a fresh environment.

```sh
umask 077
python3.12 -m venv .venv
.venv/bin/python -m pip install --no-index --no-deps ./mdqueue_core-0.0.1-py3-none-any.whl
state=$(mktemp -d)
state=$(cd "$state" && pwd -P)
printf '%s\n' "$state"
.venv/bin/mdqueue-demo --state "$state" init --name manager
.venv/bin/mdqueue-demo --state "$state" serve
```

Open [the synthetic demo](http://127.0.0.1:8765/) on that machine. Create a member, sign in as that member and register a sample. In a second terminal in the same directory set `state` to the printed directory and run `.venv/bin/mdqueue-demo --state "$state" step` for each simulated observation. This demo never starts Slurm or GROMACS. Keep demo data separate from all other modes.

## Set up a CPU queue

1. Use an empty, loopback-only Linux node with trusted local users. The reference environment uses Ubuntu 24.04, Python 3.12, SQLite, GROMACS 2026.3 mixed CPU thread-MPI, Slurm 23.11.4 with local controller, compute and accounting services, MUNGE, MariaDB and cgroup v2. The node must have no GPU or shared filesystems. Use UTC and one exclusive partition.
2. Choose one profile below. As a non-root staging user in the extracted node or source directory run the commands below. Keep the printed image digest.

```sh
umask 077
stage=$(mktemp -d)
stage=$(cd "$stage" && pwd -P)
/usr/bin/python3 -I -B install_node.py "$stage/node"
```

3. Follow [NODE.md](NODE.md) for exact ownership and configuration. Install only the 39 staged files into a fresh root-owned /opt/mdqueue tree. Keep the template disabled. Create three distinct locked, unprivileged service identities, private workspaces and a fresh UUID4. Pin the image and trusted GROMACS executable. Confirm the Slurm partition time limit, CPU topology, memory limits and accounting before enabling the instance. Do not run this on a shared cluster.
4. In these steps NODE represents `/usr/bin/python3 -I -B /opt/mdqueue/pilot/node.py`. Run `NODE image` as ctl, then `NODE check` separately as ctl, a and b. Enable the approved new instance and repeat checks. Run `NODE init manager` interactively and `NODE serve` as ctl. Create two members on [the node console](http://127.0.0.1:8767/). Bind them once with `NODE bind manager memberone membertwo`. Use the actual application names. Transfer only reviewed initial MD TPRs to the corresponding private inboxes.
5. Run `NODE catalog` as ctl. When PILOT_READY appears run `NODE agent` separately as a and b within 60 seconds. After cataloging, a member may select a verified input, check the digest, atom count, steps and limits and register it once. To dispatch, run `NODE run --dispatch` as ctl and start both agents again on PILOT_READY. Keep them supervised. No user scripts or arbitrary paths are accepted by the console.
6. Save the request ID. Download the verified final GRO as its owner. Original outputs stay in the execution workspace. For UNKNOWN or HALT stop new dispatch, preserve all records and reconcile the original ID. Never submit under a new ID to bypass an uncertain receipt. See [operations and rollback](NODE.md).

## Measured scope

| Mode | Earlier isolated Linux evidence |
|---|---|
| Ordinary, 2 or 4 logical CPUs | 8,805-atom SPC/E water, respectively 5,000 and 20,000 steps. Each profile used its own cold boot and ledger |
| Larger ordinary, 4 logical CPUs | 32,802 atoms, 100,000 steps, 200 ps. Direct and managed GRO, XTC and EDR matched within the profile. A separate timeout halted dispatch |
| Single CPU preview | Two cycles each yielded once and resumed from a verified nonzero step. An earlier startup failure remains unexplained |

These are software regression results from predecessor images. This build has separate offline installation and regression checks. Input ceilings are admission limits. No claim of equilibrium, protein compatibility, million-step completion, multi-node support or GPU dispatch. The optional local MCP interface is off by default. Keep the console on loopback and never share the controller identity with a client.

## License and external software

MDQueue is distributed under the [MIT License](LICENSE). Keep the license and [notices](NOTICES.md) with your copy. Install external tools separately. See [project origins](RIGHTS.md) and the [reference environment](DEPENDENCIES.md).
