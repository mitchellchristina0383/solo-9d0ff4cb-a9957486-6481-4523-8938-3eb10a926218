# Build Cancellation Service

单实例 FastAPI 服务：以**进程组**方式运行样例“构建”，提供启动、取消、
状态查询和日志（stdout/stderr 分开留尾，每路最多 32 KiB）接口。

## 设计要点

- **单实例**：构建状态保存在进程内存中，每个构建是一个独立进程组
  （`start_new_session=True`，组 ID 等于主进程 PID）。因此 uvicorn 固定
  单 worker，不能横向扩容（多实例间看不到彼此的子进程）。
- **统一回收**：服务启动时通过 `PR_SET_CHILD_SUBREAPER` 把自己设为 subreaper，
  主进程先退出的同组子进程会被 reparent 到本服务；一个全局 reaper 线程轮询
  回收所有僵尸。它先用 `waitid(P_ALL, WNOHANG|WNOWAIT)` **窥视**已退出子进程，
  趁其仍是僵尸时从 `/proc/<pid>/stat` 读出所属进程组，再消费退出状态，并按
  **PID + 进程组**两份索引记录。这样即使某成员在监管器第一次 `/proc` 扫描前
  就已退出并被回收，它的退出码仍能归到正确的构建，避免各构建互相
  “偷走”对方子进程的退出码。
- **结束判定（按整组结算）**：
  1. 监管器以**进程组**而非主进程 PID 判断存活；主进程先退后继续跟踪其余成员，
    观察到的每个成员 PID 都记入 `members`；
  2. 组内已无进程后，先 `reaper.flush()` 强制一轮回收，再等 **stdout 和 stderr
     两个管道都 EOF**（日志泵线程结束）；未取消的构建此等待不设上限，确保给
     出终态前所有输出（含报错）都已读完；
  3. **未取消**的构建：组内每个成员的退出状态都必须是退出码 0 才 `succeeded`；
     任一成员非零退出或被信号终止即 `failed`，`failed_members` 给出该成员
     的 PID、原因（如 `exit code 7` / `terminated by signal 9 (SIGKILL)`）和原始
     退出描述，`error` 汇总成一句可读信息；主进程先以 0 退出、子进程随后报错
     的样例因此不会再被判成成功；
  4. **已取消**的构建沿用原规则：终态一律 `cancelled`，`failed_members` 为空，
     成员在 SIGTERM 下退 1 属正常收尾，不参与成败结算（各成员的退出码仍可在
     `members` 中查看）。
- **取消流程（每个构建只执行一次，重复取消共享同一条收尾记录）**：
  1. 取消前等待整组 `READY` 握手：每个进程在装好 SIGTERM handler 后才打印
     `READY`，服务端按当前组成员数核对 READY 计数，消除“信号早于 handler
     安装、被默认处置直接打死”的启动竞态（主进程先退时也覆盖孤儿子进程）；
  2. `killpg(SIGTERM)` 通知**整组**收尾；
  3. 轮询 `/proc` 检查组内是否还有 PID（僵尸也算存活，直到被回收）；
  4. 宽限期到期仍有存活进程 → `killpg(SIGKILL)` 强制终止整组，并在状态里
     标记 `forced=true`；
  5. 整组退出 **且** stdout/stderr 两个管道都 EOF（日志泵线程结束）后，
     才把状态置为 `cancelled`，确保收尾输出（含报错）全部读入。
     取消路径的 EOF 等待有上限（`READER_JOIN_TIMEOUT`），结果记在
     `cancellation.log_streams_closed`，避免异常组拖住监管器。
- **日志读取方式**：管道 fd 设为非阻塞，用 `select` + 原始 `os.read` 排空。
  不能用 Python 的 `BufferedReader.read()`——它对管道做内部预读，会请求比
  当前可用字节更多的数据并阻塞在 `pipe_read` 直到 EOF，表现为进程存活期间
  读线程一直拿不到数据。两个独立 `TailBuffer` 分别只保留各自最新 32 KiB，
  返回 `retained_bytes / total_bytes / truncated`，两路内容绝不串流；等待
  退出期间泵持续读取，“收尾时大量输出”也能完整留尾。
- **主进程先退**：监管器按进程组而非主进程 PID 判断存活，主进程退出后
  继续跟踪同组其余进程，取消信号仍发给整组。
- **其他构建不受影响**：信号按进程组隔离；全局 reaper 统一回收，互不干扰。
- **日志**：两个独立 `TailBuffer`，分别只保留各自最新 32 KiB，
  返回 `retained_bytes / total_bytes / truncated`，两路内容绝不串流。
  等待退出期间日志泵持续读取，因此“收尾时大量输出”也能完整留尾。

## API（交互文档见 `/docs`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查、构建计数 |
| POST | `/builds` | 启动样例构建 |
| GET | `/builds` | 列出全部构建 |
| GET | `/builds/{id}` | 查询单个构建状态 |
| POST | `/builds/{id}/cancel` | 取消（幂等，可带 `grace_seconds`） |
| GET | `/builds/{id}/logs?stream=all|stdout|stderr` | 日志留尾 |
| POST | `/builds/{id}/wait?timeout=` | 等待构建结束 |

### 启动请求示例

```json
{
  "scenarios": ["main-exits-early", "ignore-term", "noisy-teardown"],
  "duration": 60.0,
  "grace_seconds": 5.0,
  "child_exit_code": 0,
  "build_id": "demo-1"
}
```

`scenarios` 可任意组合（见下）。`child_exit_code` 仅用于 `main-exits-early`：
子进程自然结束时的退出码，默认 0；给非零值即可复现“主进程先退 0、子进程随后
报错”的结算场景（未带 `main-exits-early` 时返回 422）。状态字段：
`cancellation.forced` 标明本次取消是否动用了 SIGKILL；
`cancellation.log_streams_closed` 标明收尾时两路管道是否都在期限内 EOF；
`leader_exit` 给出主进程退出码或致死信号；`members` 列出观察到的每个组内
进程及其退出描述；`failed_members` 列出导致 `failed` 的异常成员
（`pid` / `reason` / `exit`），`error` 汇总失败原因。

## 样例构建（`samples/worker.py`，仅用标准库）

- `--main-exits-early`：主进程派生同组长生命周期子进程后立即退出；
- `--child-exit-code N`：配合 `--main-exits-early`，子进程做完工作后以 N
  （默认 0）退出；N 非零时构建必须判 `failed`，并指出该子进程 PID 与原因；
- `--ignore-term`：收到 SIGTERM 只记录不退出，逼服务在宽限后 SIGKILL；
- `--noisy-teardown`：收到 SIGTERM 后在 stdout、stderr 各打印约 250 KiB
  （远超 32 KiB），并在 stderr 输出收尾错误
  `teardown error: cleanup step reported failure code 7`。

## 运行

### Docker Compose（要求的交付方式）

```bash
docker compose up --build
# 打开 http://localhost:8000/docs
```

### 本地直接运行

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1
```

## 测试

```bash
pip install -r requirements.txt httpx pytest
pytest -q
```

测试用 TestClient 在进程内启动真实样例子进程树，覆盖：正常成功、宽限内
优雅取消、宽限后强制 SIGKILL、主进程先退、主进程先退叠加拒绝收尾、
主进程先退后子进程正常退出仍 `succeeded`、主进程先退 0 而子进程非零退出
判 `failed` 并给出 PID/原因、组内成员被外部信号杀死判 `failed`、
并行构建各自独立结算、带失败子进程的取消仍是 `cancelled`、
大量输出下双路 32 KiB 留尾、重复取消沿用首次进度、并行构建隔离、
404/409/422 错误路径、结束后再取消；另有留尾缓冲、`/proc` 组检测和
reaper 按组记录退出状态的单元测试。

## 实现与自测记录

### 实际实现要点

- 单 FastAPI 进程、uvicorn 单 worker；每个构建一个独立进程组 + 一个监管线程
  和两个日志泵线程，状态全部在内存。
- `PR_SET_CHILD_SUBREAPER` + 全局 reaper 线程：`waitid(WNOWAIT)` 先读僵尸的
  pgrp 再 `waitpid` 消费状态，按 PID 与进程组记录，解决多构建间退出码归属与
  主进程先退后的孤儿回收。
- 结束判定按整组：未取消构建要求所有成员退出码为 0 才 `succeeded`，否则
  `failed` 并在 `failed_members` 给出成员 PID 与退出原因；取消构建一律
  `cancelled`（沿用原规则）。
- 存活判定走 `/proc/<pid>/stat` 的 pgrp 字段，按组而非主进程 PID 判断。
- 非阻塞 `select`/`os.read` 日志泵 + 32 KiB 环形留尾（按字节保留最新内容）。
- 整组 `READY` 握手保证取消信号不会落在未装好 handler 的进程上。

### 自测结果（2026-11-26，本机 Linux 6.8 / Python 3.11）

- `pytest`：24 项全部通过（其中新增 7 项），连续多轮稳定，单轮约 13 秒；
  每次结束后 `ps` 确认无残留 worker 进程。
- 真实 uvicorn + curl 端到端（端口 8000，与 compose 暴露端口一致，`/docs`
  与 `/openapi.json` 返回 200）：
  - `main-exits-early` 子进程退 0：`succeeded`，`members` 两个进程都是 0，
    子进程在 leader 退出后的输出仍被采集；
  - `main-exits-early` + `child_exit_code=7`：`failed`，
    `failed_members=[{pid:子进程, reason:"exit code 7"}]`，
    `leader_exit.code=0`；
  - 组内子进程被外部 `kill -9`：`failed`，
    `reason="terminated by signal 9 (SIGKILL)"`；
  - 并行两构建（一好一坏）：同时结算，好 `succeeded`、坏 `failed` 且失败
    成员正确，互不串扰；
  - 带 `child_exit_code=7` 的构建取消：终态 `cancelled`、`forced=false`、
    `failed_members=[]`，stderr 留尾含收尾报错；
  - `ignore-term` 取消：`forced=true`、主进程退出原因为 SIGKILL；
  - 重复取消：第二次返回 `reused_existing_cancellation=true` 并沿用首次宽限
    与时间戳；
  - 30 连发快速退出（15 次子进程 7、15 次子进程 0）全部判定正确，无竞态漏判；
  - `child_exit_code` 不带 `main-exits-early` 时返回 422。
- 服务 SIGTERM 关停：lifespan 对在途构建执行收尾，ignore-term 构建在宽限后
  被强制终止，进程与服务均干净退出，无残留。

### 余项 / 边界

- **本环境无法运行 Docker**：可执行文件与容器运行时都不可用（无 `docker`，
  非 root，`unshare`/用户命名空间被 seccomp 拒绝，`dockerd` 拒绝启动；
  已尝试下载静态 Docker/Compose 二进制，仍无法起引擎）。因此
  `docker compose up --build` 未在此环境实跑；`docker-compose.yml` 仅做
  YAML 解析校验，`Dockerfile` 未构建。端到端验证改用与镜像内相同的
  启动参数（`uvicorn app.main:app --host 0.0.0.0 --port 8000 --workers 1`）。
  在装有 Docker 的机器上执行 `docker compose up --build` 后访问
  `http://localhost:8000/docs` 即可复现。
- 镜像基于 `python:3.11-slim`，依赖固定在 `requirements.txt`，逻辑依赖 Linux
  的 subreaper/`/proc`/进程组。
- 状态在内存，服务重启后历史构建记录不保留（符合单实例定位；如需持久化要
  另加存储）。
- 就绪握手超时（默认 15s）后若进程仍存活，会带 note 继续执行取消，避免卡死。
- 若某成员的父进程在服务之外把它自行回收了，服务拿不到其退出码；这类
  成员在 `members` 中显示 `exit: null`，不参与失败判定。样例构建的成员都由
  服务 subreaper 接管，不会出现此情况。

