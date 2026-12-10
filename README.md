# ranked-multiset-pages

本地持久整数多重集。键和增量是有符号 64 位整数，重数及全树总重数上限为 `2^63-1`。计数 B+ 树支持固定视图上的精确序位。运行使用 Python 3.11 标准库，无安装步骤。

## 启动、写入和读旧视图

在仓库根目录执行下面的 Bash 命令。客户端各自维持一条连接，脚本从第一个客户端的 `pin` 回复抽出句柄。

```bash
work=$(mktemp -d)
start() {
  python3 -B -m ranked_multiset_pages serve --dir "$work/data" --port 0 >"$work/ready" 2>"$work/service.stderr" &
  server=$!
  while [ ! -s "$work/ready" ]; do kill -0 "$server" || return 1; sleep .1; done
  port=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$work/ready")
}
start
python3 -B -m ranked_multiset_pages client --port "$port" <<'JSON'
{"op":"apply","expected":0,"changes":[[-3,2],[7,4],[9,1]]}
JSON

coproc READER { python3 -B -m ranked_multiset_pages client --port "$port"; }
printf '%s\n' '{"op":"pin"}' >&"${READER[1]}"
IFS= read -r view <&"${READER[0]}"
handle=$(python3 -B -c 'import json,sys; print(json.loads(sys.argv[1])["handle"])' "$view")
printf '{"op":"select","handle":"%s","i":2}\n' "$handle" >&"${READER[1]}"
IFS= read -r answer <&"${READER[0]}"; printf '%s\n' "$answer"

python3 -B -m ranked_multiset_pages client --port "$port" <<'JSON'
{"op":"apply","expected":1,"changes":[[-3,-2],[5,3]]}
{"op":"compact"}
{"op":"status"}
JSON
printf '{"op":"scan","handle":"%s","limit":2}\n' "$handle" >&"${READER[1]}"
IFS= read -r answer <&"${READER[0]}"; printf '%s\n' "$answer"
printf '{"op":"release","handle":"%s"}\n' "$handle" >&"${READER[1]}"
IFS= read -r answer <&"${READER[0]}"; printf '%s\n' "$answer"
kill -TERM "$server"; wait "$server"
start
python3 -B -m ranked_multiset_pages client --port "$port" <<'JSON'
{"op":"status"}
{"op":"apply","expected":2,"changes":[[9,1]]}
JSON
kill -TERM "$server"; wait "$server"
```

固定视图仍返回 `[-3,2]` 和 `[7,4]`。重启后 `status` 中的版本为 2，物理代为 2，接下来的增量将版本推进到 3。

## 接口

服务只在 `127.0.0.1` 监听。网络消息以 4 字节大端无符号长度标记 UTF-8 JSON 对象，CLI 则逐行读写 JSON。回复包含 `ok`，错误回复含 `error`。`result_unknown` 表示需通过 `status` 和固定视图核对提交，CLI 不会自动重投。使用 `Engine` 可在同一进程直接调用 `apply(expected, changes)`、`compact()`、`status()`、`pin(owner)`、`read(owner, op, request)`、`release(owner, handle)`、`disconnect(owner)`、`close()`，以及批次操作 `claim(expected, start, count)`、`batch_view()`（别名 `pending()`）、`settle_batch(bid)`（别名 `settle(bid)`）和 `return_batch(bid)`。`owner` 使用对象身份区分调用方，推荐用上下文管理器关闭引擎。

| 操作 | 参数与结果 |
| --- | --- |
| `apply` | `expected` 和 1–32 项 `changes`。按顺序应用非零增量，任一步越界、版本冲突或配额不足时整批拒绝。合法抵消批也递增版本。 |
| `pin` / `release` | `pin` 返回 `handle`、`version`、`total`。`release` 传 `handle`。句柄限当前连接，超时及断连会释放。 |
| `rank` | `handle`、`x`。返回严格小于 `x` 的总重数 `rank`。 |
| `select` | `handle`、`i`。返回零基序号所在的 `key`、`count`、该键的起点 `first`。 |
| `neighbors` | `handle`、`x`。返回严格相邻的 `predecessor`、`successor`，每侧为 `[key,count]` 或 `null`。 |
| `scan` | `handle`、可选 `lo` 和 `hi` 闭区间、可选排他 `after`、可选 `limit`（默认 128）。返回 `items`、`has_more` 及末键 `after`。同一视图与区间续页时使用该键，无需加一。 |
| `compact` | 复制当前可达页并切换物理代，返回原逻辑版本及新代号。 |
| `claim` | `expected`、`start`（零基序号）、`count`（正元素数，int64 范围内）。按重数展开的升序序位领取连续区间 `[start, start+count)`，端点可落在同一键的重数内部。返回 `version`（扣减后的新版本）、`batch`（批次标识）和升序 `items=[[key,taken],...]`；一次最多涉及 32 个不同键。成功推进一个逻辑版本，扣减与待处理批次在同一条权威 `ROOT` 记录中原子发布。 |
| `batch` | 无参数。返回目录当前待处理批次 `{id, version, items}`；没有批次时 `batch` 为 `null`。批次是目录级状态，任意新连接都能查看，其标识、领取版本和键重数不受之后普通写入或重整影响。 |
| `settle` | `batch`（批次标识）。按标识结清：只清除待处理批次，集合与逻辑版本保持原样。标识不存在或已失效时返回 `unknown_batch`。 |
| `return` | `batch`（批次标识）。按标识把当初领走的重数加到**当前**集合（可已被普通写入推进过版本/重整过代），成功时推进一个逻辑版本并同时清除批次。重数溢出、键数上限或容量预检失败时整批仍待处理，可用同一标识在调整集合或完成维护后重试；标识不存在返回 `unknown_batch`。 |
| `status` | 报告当前 `version`、`generation`、`height`、`total`、`keys`、`bytes`、`pinned`、`pending_bytes`、`reclaimed_bytes`、提交的 `page_end` 和 `wal_end`，以及 `splits`、`borrows`、`merges`、`root_shrinks`。调整及回收计数自本次打开开始累计。 |

`claim`/`settle`/`return` 与 `apply`/`compact` 一样经唯一写者队列串行化并持有目录写锁；同一目录任何时刻最多一个待处理批次，两条连接竞争时输家得到 `batch_pending`（若其预期版本也已过期，批次存在性优先判定）。拒绝码包括：`version_conflict`、`version_exhausted`、`claim_bounds`（区间超出展开总重数或参数非法）、`claim_keys_limit`（涉及超过 32 个不同键）、`batch_pending`（目录已有待处理批次）、`unknown_batch`（标识不存在或属于已结清/退回的旧批次）、`multiplicity_overflow`、`key_limit`、`quota`。任何拒绝都不改变集合、逻辑版本和原批次。

所有查询另带 `version`、`page_reads` 和 `cache_hits`。`page_reads` 计引擎实际的 `pread` 调用，操作系统的缓存命中仍计一次读取。物理字节以受管文件逻辑长度统计，短时并发发布期间可能采样到过渡大小。

## 领取、交接、结清与退回

工作进程按序位领取一批后可以断线；接班进程用一条新连接调用 `batch` 即可取回同一批次，处理完成用 `settle` 结清，决定放弃用 `return` 退回。下面是可直接执行的 CLI 会话（服务仍用上面的 `start` 启动并取得 `port`）：

```bash
python3 -B -m ranked_multiset_pages client --port "$port" <<'JSON'
{"op":"apply","expected":0,"changes":[[-4000,7],[1,3],[2,5]]}
{"op":"claim","expected":1,"start":0,"count":10}
JSON
# 其中 claim（第二行请求）的回复形如：
# {"ok": true, "version": 2, "batch": "<32 位标识>",
#  "items": [[-4000, 7], [1, 3]]}
bid=<claim 回复中的 batch 标识>

# 任意新连接查看待处理批次（CLI 每次调用都是新进程/新连接；也可在同一进程内多行）
python3 -B -m ranked_multiset_pages client --port "$port" <<JSON
{"op":"batch"}
JSON

# 处理完成：结清（扣减保持，版本不变）
python3 -B -m ranked_multiset_pages client --port "$port" <<JSON
{"op":"settle","batch":"$bid"}
JSON

# 或者决定放弃：退回原重数并推进版本、清除批次
python3 -B -m ranked_multiset_pages client --port "$port" <<JSON
{"op":"return","batch":"$bid"}
JSON
```

批次记录追加在权威 `ROOT` 文件的固定 76 字节 v1 根记录之后（`RMB1` 帧，自带长度与 SHA-256），与新逻辑版本的根在同一次原子替换中发布；旧版本目录（无尾缀）照常直接打开。SIGKILL 回归覆盖领取与退回各自“耐久生效前”（根尚未替换，重启截断未提交区并删除候选）和“已耐久生效但回复未送达”（重启后批次或退回结果按权威根恢复）四个分支，见 `tests/test_claim_batch.py` 与 `tools/verify_claim_batch.py`。

## 资源上限和退出

每目录最多 8192 个不同键、48 个受管文件和 128 MiB 受管字节。普通写入按 64 MiB 水位预检，重整可使用 128 MiB 总预算。字节计入待回收旧代、新候选和临时根。引擎最多缓存 512 页，单批最多暂存 2048 候选页。启动逐帧读取最多 2048 张新增页的解析结果，并使用最多 1024 个活动树页号做结构验证；重整最多复制 1024 张活动页。验证不把整库载入内存。目录使用独占文件锁，整个打开期间持有。应用应避免外部进程绕过目录锁修改受管文件。

服务最多接纳 8 个连接、6 个显式视图、一个执行中变更及一个候补变更。视图和空闲连接在 120 秒到期，单帧双向最多 64 KiB、收发各 5 秒。候补变更等候最多 5 秒，读请求处理最多 5 秒，变更响应最多 15 秒。进程有 45 秒启动监督及 10 秒关闭监督。关闭取消候补任务，唤醒连接，让在途持久提交在限期内完成。遇到底层系统调用长时间阻塞，进程监督器在截止附近退出，下一次正式启动依据权威根恢复。遇到进程本身被内核挂起等情况，部署方可在同一截止时间向整个服务 PID 发终止信号。进程退出前客户端没收到变更回复时应按结果未知处理。

## 验证

```bash
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_claim_batch.py
```

`tests/test_claim_batch.py` 随 `unittest discover` 一起运行：种子 20831 的精确领取几何（版本 66、26 个不同键、键 -4000 只领 1 份且剩 6 份）、拒绝矩阵、竞争连接、结清/退回/旧标识、溢出与键数上限后同一标识重试、真实 TCP 协议，以及一轮完整三连接时序（含 2 MiB 峰值门限）和四个 SIGKILL 恢复分支。

`tools/verify_claim_batch.py` 是任务级正式回归：用独立新目录跑一轮预热和三轮正式测量（固定种子 20831、按原顺序每批至多 32 项预置 2,050 键到版本 65；三连接时序与屏障同步；独立重数表核对 v65 旧视图、v66 领取后、v68 退回后及 v69 结清后的完整有序结果和全部块边界），后台采样数据目录全部文件的逻辑长度峰值（计入在途、`ROOT.tmp` 临时文件和新旧代共存高点），三个正式轮次均要求 ≤ 2,097,152 字节；随后在独立目录对实际服务进程做领取/退回 × 生效前/生效后未送达四个 SIGKILL 分支，每分支重启核对并继续一笔普通写入、再次重启核对。脚本在当前 cgroup 配额（2 CPU、2,048 MiB、128 PID）下记录配额、钉住两个 CPU、对服务进程树施加 2 GiB 虚拟内存上限并监测 PID/内存峰值；最后一行输出完整 JSON 报告，`--workdir` 可指定保留目录，`--formal`/`--warmup` 可调轮数，`--skip-kill` 可跳过杀进程分支。

基线最后一行包含完整 JSON，内嵌测试与子进程 stdout/stderr，可以重定向保存。正式测量需要 IPv4 回环、可同步的本地文件系统和 `wait4`。隔离执行的基准配额为 2 CPU、2048 MiB、128 PID，关闭外网但保留回环。脚本使用新的临时目录完成编译、测试和每轮测量。运行环境阻止回环时正式基线失败，报告另列经测试专用文件邮箱测得的存储路径数据。该数据包含文件邮箱开销。目标 Mac 的吞吐与 RSS 需在目标环境实测。

磁盘布局及恢复依据见 [FORMAT.md](FORMAT.md)。
