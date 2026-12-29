# 可选的本地 AI 接口

默认关闭，使用网页无需 AI。仅限受信离线环境。禁止向模型提供登录口令、令牌文件内容、系统账号、执行目录或命令行权限。没有端口身份认证，同机不可信进程可构成风险。不要转发回环端口，不要授权能任意读文件或执行程序的代理。

1. 管理员核对核心 wheel 与适配器所需的独立 Python 3.12 依赖。若本机没有已校验的离线包，保持关闭。SDK 为 mcp 1.30.0，与节点服务分开安装。例如在客户端专用环境中使用下列命令，WHEELS 指向已审离线目录，CORE 指向本版核心 wheel。

   ```sh
   python -m pip install --no-index --find-links "$WHEELS" "$CORE" "mcp==1.30.0"
   ```
2. 由控制身份以节点手册的命令前缀执行 `NODE serve --enable-ai`，端口为 8767。仅由本人在受信终端交互输入成员口令。执行 `NODE ai grant 成员名 授权文件绝对路径`，默认只读 10 分钟，最多 30 分钟。保留授权编号。文件应在空私有目录中，目录模式 0700、文件 0600，不覆盖、不使用链接。若客户端需交接，由管理员受控交至独立客户端身份，绝不给客户端控制身份。
3. 客户端以 stdio 启动该环境的 mdqueue-mcp，参数为 --grant-file 和该私有文件的绝对路径。先查询本人的输入和任务。使用后执行 `NODE ai revoke 成员名 授权编号` 并清理授权文件副本。删除文件本身不能撤销已有凭据。
4. 登记须另获明确授权。仅当操作者认可任务范围和风险，才可在签发时显式追加 --allow-submit。每份最多登记 8 个新请求，不提供逐项确认弹窗。建议默认只读。控制器及执行器由管理员另行启动。执行线程由节点配置决定。接口不支持暂停、取消或恢复。

- 用 list_inputs、inspect_input 核验 input_id、SHA-256、原子数和目标步数。文件名和工作路径不返回。操作者应按导入记录核对输入标识。
- preflight_task 接受 input_id、label、priority。优先级为 normal 或 exploration。预检不保留名额。普通任务优先，已运行的本机 CPU 作业先完成。受控让行仅限单核预览。
- 写授权增加 submit_task。客户端须先持久保存规范小写 UUID4 作为 request_id，连同预检的原参数发送一次。相同编号及相同载荷复用原任务，载荷不同拒绝。不要为一次意图生成多个编号。每份授权每分钟最多 60 次有效身份请求。单独的工作进程遵守原配额。固定节点 CPU 档，不允许上传、程序路径、任意命令、身份切换、暂停、取消、恢复或删除。
- list_tasks、get_task、get_queue_status 只展示本人台账。get_task 与 reconcile_request 按原 request_id 查询。CPU 为本机登记，LOCAL 表示等待派发，SLURM 表示存在原生接收记录，UNCERTAIN 表示回执未确认。查询只读已记录的证据，不直接访问调度器。状态 UNKNOWN、调用断线或响应不确定时只核对原编号，禁止换号补交。首次核对未查到也不能证明可以重发。
- observed 为最后有据步数对应的 Unix 秒。md_log 表示日志观测，verified_checkpoint 表示保存位置，verified_final 表示终点已核验。saved 和 resumed 分别表示断点与已经证实的续跑起点。缺证据保留空值，不推算 ETA。
- list_results、get_result 仅返回已校验末帧摘要、大小及下载标识。下载仍需本人登录原网页。任务参数、原始日志和轨迹不进入模型。合法调用的审计保留授权编号、成员内部 ID、动作、原请求号、时间和结果。适配器本地驳回的无效调用及认证前失败不写业务审计。


使用 [官方 Python SDK](https://github.com/modelcontextprotocol/python-sdk) 的 mcp 1.30.0，可选安装。已验证 [2025-11-25 生命周期](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) 的 initialize、tools/list、tools/call 及 stdio。未验证 [2026-07-28 工具规范](https://modelcontextprotocol.io/specification/2026-07-28/server/tools) 的逐请求元数据与新生命周期。不要对外宣称通用兼容。
此前客户端证据来自隔离动态试验和本地回归，未验证本版普通节点完整 MCP 联动。
