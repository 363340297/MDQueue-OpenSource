# 独立单节点 CPU 队列（预览）

本版仅限 CPU。安装器只生成暂存树，不配置操作系统或调度服务。请先阅读[本版功能和限制](RELEASE.md)。

请在全新离线节点上安装。将发行包中的 LICENSE 和 NOTICES.md 随部署资料保留在 39 个运行文件的目录之外。普通任务可以单独登记。探索任务可连续登记多条，每条最多让行并续跑一次。单线程基线在隔离 Slurm 客机通过了一次双周期验证，另一次启动缺失证明的原因仍待确认。普通任务扩展档已完成同一宿主的隔离 Linux 环境分两档冷启动后的短程水盒对照。禁止接入现网或导入未受信文件。

较大普通任务的独立验收档见 [RESEARCH](RESEARCH.md)。该档默认关闭，要求额外的独立工作卷。

## 选择节点档位

默认单线程预览允许普通与探索任务。下文的 1 核、每段 10 分钟硬上限和 4096 原子限制均为默认档。需要测试更大的普通任务时，可在独立新节点初始化之前，为 node.json.example 的根对象添加 ordinary_threads 并替换 minutes 和 limits。其余字段仍须配置，enabled 保持 false。两个档位不得共用账本。

```json
{
  "ordinary_threads": 2,
  "minutes": 20,
  "limits": {"atoms": 10240, "steps": 200000, "atom_steps": 2048000000, "jobs": 16}
}
```

- 普通任务扩展档仅供隔离验收。线程只能为 2 或 4，必须与整机可见逻辑 CPU 数相同。固定一个独占槽、一个 thread-MPI rank。两个成员均只可登记普通任务。lead 字段为兼容配置保留，不能启用探索。缺少普通任务档字段时沿用默认预览，超出默认上限的配置会被拒绝。
- 配置时长 2–60 分钟，示例中的四项限额只能下调。每项仍限 8 MiB 输入、400 万压缩坐标原子帧、每类最多 5000 次输出。以 10240 原子和 20 万步为例，每 1000 步写一次压缩坐标在限额内。原生 dump 仍限 128 MiB，主断点限 16 MiB，末帧限 800000 字节。程序不会调整用户参数。
- 专用 Slurm 节点需按真实拓扑配置 CPUs、RealMemory、分区时长、独占分配、cgroup v2 核心及内存控制。作业固定申请 2048 MiB。执行前检查 Slurm 单任务分配、时间、允许核心集合、批处理 cgroup 及祖先的有效 memory.max 为 2 GiB，工作盘还需至少 4 GiB 可用。设置每个输出文件上限 256 MiB。管理员仍须配置总配额并为历史保留空间。先在全新环境核对控制器、记账字段及有效限制。约束不符时保留失败记录，不自动重发。不要为校验通过去掉 cgroup 约束。
- 短程验收使用 Ubuntu 24.04、Slurm 23.11.4、GROMACS 2026.3 mixed CPU 和 8805 原子的 SPC/E 纯水。使用 PME、SETTLE、V-rescale 和 C-rescale，步长 2 fs。2 核 5000 步、4 核 20000 步各使用一个独立账本和一个普通任务，每档都用同输入同线程直接运行对照。两档的轨迹、能量文件和末帧分别与各自对照的 SHA-256 相同。没有跨线程对比轨迹或测量加速比。
- 2 核负例申请 2 GiB，实际硬上限 1.5 GiB，批处理在启动计算前拒绝。等待启动证明超时后，控制器进入 HALT，成员看到 UNKNOWN，原始申请仍有调度编号。只读审计未重发。此状态需管理员核查。
- 10240 原子、20 万步仅通过输入预检。本地 10240 原子短测另用合成氩。小档没有验证十万步水盒、蛋白质体系、超时恢复或长时间负载。较大四核档证据另见 [RESEARCH](RESEARCH.md)。上限是拒绝超额请求的边界。更大输入需重新评估读取器输出、文件预算、持久化和运行时长。不要直接上调常量。

## 准备专用节点

- 一台独立 Linux 环境，参考 Ubuntu 24.04，默认档 1 个逻辑 CPU，普通扩展档 2 或 4 个，建议至少 4 GiB RAM。只允许回环网卡，主机名可以在本地解析，Slurm 各组件能在本机互访。无 GPU、共享目录、其他队列、用户 shell 和第三方作业。调度和数据库使用 UTC。本机管理员负责依赖、容量监控、文件系统限额及备份。用本地文件系统，留够全部输入、轨迹和历史的空间。
- 系统 Python 3.12 在 /usr/bin/python3，支持 SQLite、pidfd、Unix 对端凭据和 cgroup v2。独立的 Slurm 23.11.4 控制、计算及记账服务，MUNGE、slurmdbd、MariaDB 已配置。/usr/bin 下的 scontrol、squeue、sacct 和 sbatch 为标准独立文件。控制 UID 需要只读观察所有作业，两执行 UID 有提交关联。要求单集群、单一默认独占分区、无 GRES、可观测 batch 步骤和退出码。关键配置示例仅供核对，不能直接覆盖 slurm.conf。
- 原版 GROMACS 2026.3 mixed CPU thread-MPI，单 rank，OpenMP 线程数与所选档位一致。管理员从受信构建记录取得程序 SHA-256 并独立比对。程序、动态库、命令和代码由 root 管理，使用规范绝对路径。不得从用户目录加载插件或环境脚本。
- 预置三个锁定的本地无登录身份 ctl、a、b，分别配置不同的 UID 和独立主组，无附加组、sudo 或 SSH 密钥。这里的 ctl、a、b 是目录角色，配置中填实际数字 UID。用户使用应用账号，接触不到 Linux 账号。控制器和网页共享可信 ctl 身份。此模型信任操作系统、控制程序、执行器及管理员，不提供恶意二进制文件沙箱。

```ini
PrivateData=none
JobRequeue=0
ProctrackType=proctrack/cgroup
TaskPlugin=task/cgroup
JobAcctGatherType=jobacct_gather/linux
AccountingStorageType=accounting_storage/slurmdbd
AccountingStorageEnforce=associations
SelectType=select/linear
NodeName=cpuone CPUs=1 RealMemory=2048 State=UNKNOWN
PartitionName=single Nodes=cpuone Default=YES MaxTime=00:10:00 State=UP OverSubscribe=EXCLUSIVE
```

以上是默认单线程档。另核对 cgroup.conf 的 CgroupPlugin=cgroup/v2、ConstrainCores=yes。检查 Slurm 的实际主机名、集群、可用内存和记账保留期。安装工具不修改系统、不建账号、不申请权限。

### 普通扩展档的配置差异

下面是专用 4 核验收环境替换默认档最后三项的示例。2 核时将 CPUs 和 CoresPerSocket 同时设为 2。先用 slurmd -C 核对真实拓扑。RealMemory 必须适合实际节点及系统预留。分区上限须覆盖应用配置的 minutes，实测值为 20 分钟。较大普通档须相应调整分区时限。

```ini
SelectType=select/cons_tres
SelectTypeParameters=CR_Core_Memory
NodeName=cpuone CPUs=4 Sockets=1 CoresPerSocket=4 ThreadsPerCore=1 RealMemory=3200 State=UNKNOWN
PartitionName=single Nodes=cpuone Default=YES MaxTime=00:30:00 State=UP OverSubscribe=EXCLUSIVE
```

相应的 cgroup.conf 要检查以下项目。

```ini
CgroupPlugin=cgroup/v2
ConstrainCores=yes
ConstrainRAMSpace=yes
AllowedRAMSpace=100
```

管理员应核对计费记录以及实际进程的 cpuset 和各层 memory.max。仅有调度申请值不能证明实际限制。若资源不匹配，应保留原始回执、确认是否启动过计算并核对 UNKNOWN 状态。只读审计不会解锁。

## 安装与初始化

1. 先在受信源码根目录独立核对版本清单和安装器，使用普通身份生成全新的暂存树。清单校验只能发现字节差异，发布者身份由操作者另行核实。核心 wheel 只安装 Python 包，节点入口随独立源码提供。

   ```sh
   umask 077
   staging=$(mktemp -d)
   staging=$(cd "$staging" && pwd -P)
   python3 -I -B install_node.py "$staging/node"
   ```

2. 记录输出的 image 摘要。管理员将暂存树按原层级安装到全新 /opt/mdqueue，下属目录 0755、文件 0644、全部 root 所有，禁止叠加覆盖或混装。只安装 node-files.json 指定的文件。配置放在 /etc/mdqueue/node.json，root 所有、0644，目录 root 所有、0755。以 node.json.example 为模板，先保持 enabled 为 false。将 run 替换为本节点新生成的规范 UUID4（可用 python3 -I -m uuid），image 和 pin 分别填代码摘要和 GROMACS 程序摘要。替换示例身份和节点名。配置无密码。
3. 管理员在本机预建下表目录。均为本地真实目录，初始化前为空，禁止链接。运行下列命令时由受信本机服务管理器以指定非特权 UID 启动，环境仅保留系统路径与 UTC，umask 077。交互命令需独立终端。无需给无登录账号开 shell。

| /var/lib/mdqueue-node 下的位置 | 所有者 | 模式 |
|---|---|---|
| 根目录 | root | 0711 |
| ctl | 控制 UID | 0711 |
| ctl/state | 控制 UID | 0700 |
| a、b 以及各自的 inbox、work、scratch | 各自执行 UID | 0700 |

4. 下文的 NODE 表示完整前缀 `/usr/bin/python3 -I -B /opt/mdqueue/pilot/node.py`。以 ctl 运行 `NODE image`，与安装器结果独立比对。空闲时三个身份分别运行 `NODE check`，ctl 还检查调度器空闲，执行身份验证读入器。核对通过后，隔离验收管理员才可显式打开 enabled 并再次检查。此时尚未派发。初始化后整份配置和程序摘要固定，不能就地修改。
5. ctl 执行 `NODE init manager` 交互创建管理员。另开 ctl 终端运行 `NODE serve`，只访问 [本机控制台](http://127.0.0.1:8767/)。应用名称匹配 `[a-z][a-z0-9_-]{2,31}`，新口令至少 15 个字符且 UTF-8 不超过 512 字节。管理员建立两个普通成员，再在 ctl 终端执行 `NODE bind manager memberone membertwo`，按顺序一次性绑定 a 和 b。用实际应用名替换示例名。lead 可为 a 或 b，仅默认单线程档的该成员能选择探索，两人均可登记普通任务。管理员没有代提交或跨账户下载权限。
6. 通过受控本机交接，将每人已确认可信的独立 TPR 放入其 inbox，文件所有者对应执行 UID，0600，无链接。名字限 1 至 40 个英文字母、数字、下划线或短横，首位必须是字母或数字，后接 .tpr。每人最多 8 份，允许一人为空。核对文件摘要和授权来源。网页不接收文件路径、命令、UID 或上传。
7. ctl 启动 `NODE catalog`，看到 PILOT_READY 后 60 秒内分别以 a、b 运行 `NODE agent`。两名执行器各自扫描本人的目录，清单更新后进程退出。成员在网页选择输入，确认原子数、步数、摘要、优先级和时间上限，点预检并登记。登记成功只代表本地排队。
8. ctl 单独启动 `NODE run --dispatch`，等 PILOT_READY 出现再以 a、b 分别运行 `NODE agent`。三个进程保持前台运行。无需为每个任务重启，成员可在开放期继续登记。有明确 Slurm 回执后才显示原生编号，步数只取已观察证据。结果页可下载本人经校验的 GRO，原始输出留在对应执行身份的 work/逻辑请求号 下。
9. AI 工具默认关闭。隔离验收可选择 `NODE serve --enable-ai`，通过 ctl 终端的 `NODE ai grant 成员名 私有新文件` 交互签发短期只读许可，`NODE ai revoke 成员名 许可编号` 撤销。凭据文件不能进入模型、参数或日志，须由受信本机管理员按 [AI 说明](AI.md) 交接。客户端单独安装可选依赖 mcp==1.30.0。此模式的 AI 只做了本地业务接口回归。没有给客户端控制 UID 或生产权限。

## 范围与维护

- 限单段 2–10 分钟、1 CPU、0 GPU，固定 mdrun 模板。示例为 8 分钟。时间包含启动和收尾，探索段预留 20 秒，首次运行请选明显短于限额的输入。每期账本保留所有记录，最多 128 个逻辑请求，示例为 64。每项不超过 8 MiB、4096 原子、200 万步、2 亿原子步，四项同时生效。配置只能降低硬上限。约束不保证耗时或磁盘用量。
- 仅支持从零开始、自包含、原生版本匹配的短 MD。要求初始时间为零、步长不超过 0.005 ps、Verlet、xyz 周期边界、截断范德华作用、截断静电或 PME。能量、日志和压缩坐标输出间隔必须为正且不超过总步数，各不超过 5000 个周期，压缩坐标最多 400 万原子帧。禁止全精度坐标、速度或力轨迹，排除外部交互、拉伸、自由能等。完整限制见 mdqueue_core/intake.py 和 native.py。不会改写输入参数。未覆盖的产物格式会触发核对。
- 普通任务优先，同级按登记顺序。探索启动核验、关闭接收并续跑时窗口暂时关闭。普通任务在探索运行期登记后持久记录让行意图。仅当直接子进程、作业及 batch 终态、资源释放、日志、主 CPT、原输出和绑定全部可信时，才执行后续步骤。续跑最多一次，保留同一逻辑号并使用独立新请求。只在原输出追加和非零起点得到核验后确认续跑。缺失断点或结果不明确会阻断，不自动从零启动。
- ctl 用 `NODE status` 查看阶段、窗口和各状态数量。若窗口为 `HALT`，先按停派处理，即使阶段仍是 `RUN`。此时 `jobs` 将已有派发尝试的未终结任务列为 `UNKNOWN`，仅本地登记的列为 `BLOCKED`。已确认的终态保持原值。`stale=true` 时 `last_recorded_nonfinal` 只表示账本中最后记录的未终结状态，不能用它判断当前进程是否仍在运行。`last_heartbeat_unix` 为控制器最后心跳的 Unix 秒数，缺少时间时为 null。`RECONCILE_ONLY` 表示只核对原请求和 Slurm 记录，不重投。`NODE close-intake` 仅关闭新登记，已登记任务保留。等任务都完成且阶段为 OPEN，向控制器单独发送 SIGINT 或 SIGTERM，让其自然退出，确认两个执行器已退出。网页可独立停止和重开。停机刷新输入时先关闭登记、排空、停止控制器，再调整 inbox 并重跑 catalog 和两个 agent。未变化的输入编号保持稳定，撤下的输入不再接受新请求。重新启动 run 和两个 agent 后，ctl 运行 `NODE open-intake`。该命令不能解除异常锁定。成员停用会撤销绑定，重新启用账号不会恢复原绑定。
- 出现 HALT、UNKNOWN、异常退出或活动阶段重启，保留全部目录，禁止重投。停派后使用 `NODE audit` 和两个新 agent 核对已记入 lookup 的原始请求。只查询本机账本和调度记录，匹配范围为最近 7 天，MATCH_ONLY 也不代表已完成。没有回执、查不到或不一致均须独立检查原始事件、Slurm 记账、进程及产物。没有强制清锁、自动重派或故障续跑入口。未完成归档即使最后一步已执行也要复核。
- 回滚先关闭登记，排空并完整停机。同步备份配置、安装树、ctl/state 和两个工作区，校验可读性与摘要。只可恢复与账本匹配的完整代码和配置，先确认调度器没有未结作业。禁止用旧快照覆盖新回执。容量满或需改配置时在独立新节点建立新账本，旧记录只读保留，不复用旧请求或工作区。无在线升级或自动迁移。
