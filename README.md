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

## 撤销最近一段连续写入

采样程序确认某段采样受干扰后，维护端用同一个行式 JSON 协议提交 `undo`：请求同时给出预期当前版本 `expected` 和目标版本 `target`。下面的例子把版本 81 的内容撤销到版本 73（恰好反转最近八个普通提交），成功后逻辑版本为 82：

```bash
python3 -B -m ranked_multiset_pages client --port "$port" <<'JSON'
{"op":"undo","expected":81,"target":72}
{"op":"undo","expected":81,"target":73}
{"op":"status"}
JSON
```

第一笔目标 72 比窗口起点 73 还早一个普通提交，返回 `{"ok":false,"error":"undo_expired"}`，集合、版本和窗口不变；第二笔成功，回复形如（版本 73 的全树总重数为 8211，本次有 126 个不同键的重数发生变化）：

```json
{"ok":true,"version":82,"total":8211,"target":73,"commits":8,"changed":126}
```

撤销通过与普通提交相同的耐久发布序列生效：按窗口内各批记录的增量求逆并聚合为每键一行，经路径复制重建目标多重集，再以新一代完整快照和检查点 WAL 帧发布 `ROOT`（`before==after==新逻辑版本`）。新 `pin` 读到恢复后的内容；撤销前固定的视图仍引用旧代页与旧根，继续读到原版本。`undo` 与 `apply` 走同一个写者锁和预期版本检查：同一 `expected` 的竞争中至多一笔成功，另一笔得到 `version_conflict`。

撤销窗口由数据目录内独立的 `UNDO` 检查点日志保存（最多八条普通提交的原始 `(key,delta)` 记录与重置标记），重整切换物理代、连接断开或进程重启都不会缩短它；用新版本服务直接打开旧目录时，窗口从打开时的逻辑版本起算。成功撤销后窗口清空，`status` 的 `undo_commits=0`、`undo_oldest=新当前版本`；之后的普通写入重新积累，例如版本 82 上给最小 int64 键 `-(1<<63)` 加一份得到 83，随后即可 `{"op":"undo","expected":83,"target":82}`。撤销提交本身不计入可撤销的八个普通提交。崩溃在 `ROOT` 切换前：重启仍为旧版本且窗口完整；崩溃在 `ROOT` 切换后、回复送达前：重启得到新版本、目标内容和已重置窗口。

最小可运行例子（全新目录，两个普通提交后撤销到版本 0）：

```bash
work=$(mktemp -d)
python3 -B -m ranked_multiset_pages serve --dir "$work/data" --port 0 >"$work/ready" 2>"$work/err" &
server=$!
while [ ! -s "$work/ready" ]; do kill -0 "$server" || { cat "$work/err"; exit 1; }; sleep .1; done
port=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$work/ready")
python3 -B -m ranked_multiset_pages client --port "$port" <<'JSON'
{"op":"apply","expected":0,"changes":[[10,2],[20,3]]}
{"op":"apply","expected":1,"changes":[[10,-1],[30,5]]}
{"op":"undo","expected":2,"target":0}
JSON
kill -TERM "$server"; wait "$server" 2>/dev/null || true
```

三行回复依次为版本 1、版本 2，以及 `{"ok":true,"version":3,"total":0,"target":0,"commits":2,"changed":3}`——集合回到空树，逻辑版本变为 3；撤销后 `status` 的 `undo_commits` 为 0，再做一次预期版本 3 的普通写入即重新积累一个可撤销位置。

`Engine` 同进程 API 对应 `engine.undo(expected, target, deadline=...)`，与 `apply` 一样在 `Engine` 的写者锁内完成。

## 接口

服务只在 `127.0.0.1` 监听。网络消息以 4 字节大端无符号长度标记 UTF-8 JSON 对象，CLI 则逐行读写 JSON。回复包含 `ok`，错误回复含 `error`。`result_unknown` 表示需通过 `status` 和固定视图核对提交，CLI 不会自动重投。使用 `Engine` 可在同一进程直接调用 `apply(expected, changes)`、`compact()`、`status()`、`pin(owner)`、`read(owner, op, request)`、`release(owner, handle)`、`disconnect(owner)` 和 `close()`。`owner` 使用对象身份区分调用方，推荐用上下文管理器关闭引擎。

| 操作 | 参数与结果 |
| --- | --- |
| `apply` | `expected` 和 1–32 项 `changes`。按顺序应用非零增量，任一步越界、版本冲突或配额不足时整批拒绝。合法抵消批也递增版本。 |
| `undo` | `expected`（必须等于当前版本）和 `target`（更早的目标版本）。把当前集合的全部键与重数恢复成 `target` 版本的内容，返回 `version=expected+1` 及 `target`、`commits`（反转的普通提交数）、`changed`（重数发生变化的不同键数）。目标必须落在最近八个普通提交的撤销窗口内；窗口按普通提交个数计，合法抵消批占一个位置，重整与重启不缩短窗口。成功后窗口重置，后续 `apply` 重新积累。错误码：`version_conflict`、`invalid_target`（目标不早于当前版本）、`invalid_version`（目标不是合法版本号）、`undo_expired`（目标早于窗口起点或窗口已重置）、`quota`。 |
| `pin` / `release` | `pin` 返回 `handle`、`version`、`total`。`release` 传 `handle`。句柄限当前连接，超时及断连会释放。 |
| `rank` | `handle`、`x`。返回严格小于 `x` 的总重数 `rank`。 |
| `select` | `handle`、`i`。返回零基序号所在的 `key`、`count`、该键的起点 `first`。 |
| `neighbors` | `handle`、`x`。返回严格相邻的 `predecessor`、`successor`，每侧为 `[key,count]` 或 `null`。 |
| `scan` | `handle`、可选 `lo` 和 `hi` 闭区间、可选排他 `after`、可选 `limit`（默认 128）。返回 `items`、`has_more` 及末键 `after`。同一视图与区间续页时使用该键，无需加一。 |
| `compact` | 复制当前可达页并切换物理代，返回原逻辑版本及新代号。 |
| `status` | 报告当前 `version`、`generation`、`height`、`total`、`keys`、`bytes`、`pinned`、`pending_bytes`、`reclaimed_bytes`、提交的 `page_end` 和 `wal_end`、`undo_commits`（当前窗口内普通提交数，0–8）、`undo_oldest`（最早可撤销目标版本；窗口为空时等于当前版本）、`undo_limit=8`，以及 `splits`、`borrows`、`merges`、`root_shrinks`。调整及回收计数自本次打开开始累计。 |

所有查询另带 `version`、`page_reads` 和 `cache_hits`。`page_reads` 计引擎实际的 `pread` 调用，操作系统的缓存命中仍计一次读取。物理字节以受管文件逻辑长度统计，短时并发发布期间可能采样到过渡大小。

## 资源上限和退出

每目录最多 8192 个不同键、48 个受管文件和 128 MiB 受管字节。普通写入按 64 MiB 水位预检，重整可使用 128 MiB 总预算。字节计入待回收旧代、新候选和临时根。引擎最多缓存 512 页，单批最多暂存 2048 候选页。启动逐帧读取最多 2048 张新增页的解析结果，并使用最多 1024 个活动树页号做结构验证；重整最多复制 1024 张活动页。验证不把整库载入内存。目录使用独占文件锁，整个打开期间持有。应用应避免外部进程绕过目录锁修改受管文件。

服务最多接纳 8 个连接、6 个显式视图、一个执行中变更及一个候补变更。视图和空闲连接在 120 秒到期，单帧双向最多 64 KiB、收发各 5 秒。候补变更等候最多 5 秒，读请求处理最多 5 秒，变更响应最多 15 秒。进程有 45 秒启动监督及 10 秒关闭监督。关闭取消候补任务，唤醒连接，让在途持久提交在限期内完成。遇到底层系统调用长时间阻塞，进程监督器在截止附近退出，下一次正式启动依据权威根恢复。遇到进程本身被内核挂起等情况，部署方可在同一截止时间向整个服务 PID 发终止信号。进程退出前客户端没收到变更回复时应按结果未知处理。

## 验证

```bash
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_undo.py [独立根目录]
```

`tools/verify_undo.py` 是版本撤销的端到端验收：用种子 20831 按原顺序预置 2,050 个键至版本 65，保留 writer/old/fresh 三客户端分工执行前四波的 16 个普通批次与 32 条查询，第 4 波重整后同目录正式重启；读者固定版本 81，先拒绝撤销到 72、再撤销到 73 得到 82（改变 126 个键的重数），并用独立重数表完成版本 81/82 的完整分页扫描与全部边界序位比对、撤销生效前的 `rank`/`select` 屏障、82→73 拒绝、最小 int64 键 +1 到 83、再重整重启与 83→82。它在独立目录做一轮预热和三轮正式测量，逐轮采样数据目录全部文件逻辑长度之和的峰值（上限 4,194,304 字节，含换代共存、临时文件与待回收数据），并在独立目录对实际服务进程做撤销两个耐久点的 `SIGKILL` 回归（生效前中断恢复版本 81 且仍可撤销 73；生效后回复前中断恢复版本 82、目标 73 数据与重置窗口；每分支再做一次普通写入、读回、重启并核对窗口）。最后一行 stdout 是完整 JSON 报告，全部通过时退出码为 0。`tools/verify_baseline.py` 会在单元测试与混合负载之后以子进程运行该验收并把结果计入检查项。

基线最后一行包含完整 JSON，内嵌测试与子进程 stdout/stderr，可以重定向保存。正式测量需要 IPv4 回环、可同步的本地文件系统和 `wait4`。隔离执行的基准配额为 2 CPU、2048 MiB、128 PID，关闭外网但保留回环（当前工作台 cgroup 即 `cpu.max=200000/100000`、`memory.max=2147483648`、`pids.max=128`）。脚本使用新的临时目录完成编译、测试和每轮测量。运行环境阻止回环时正式基线失败，报告另列经测试专用文件邮箱测得的存储路径数据。该数据包含文件邮箱开销。目标 Mac 的吞吐与 RSS 需在目标环境实测。

磁盘布局及恢复依据见 [FORMAT.md](FORMAT.md)。
