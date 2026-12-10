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

## 在线备份与从备份启动

源库保持在线时，用 `backup` 在同一文件系统上选一个尚不存在的目录。回复中的 `version` 是备份内容对应的完整已发布版本；备份在独立暂存目录内成型后再原子替换到目标，因此目标要么不存在、要么是一份完整可打开的库，备份期间源库的写入、查询和重整照常进行。

```bash
work=$(mktemp -d)
python3 -B -m ranked_multiset_pages serve --dir "$work/data" --port 0 >"$work/ready" 2>&1 &
server=$!
while [ ! -s "$work/ready" ]; do sleep .1; done
port=$(python3 -B -c 'import json,sys; print(json.load(open(sys.argv[1]))["port"])' "$work/ready")
python3 -B -m ranked_multiset_pages client --port "$port" <<JSON
{"op":"apply","expected":0,"changes":[[3,2],[7,4]]}
{"op":"backup","target":"$work/backup"}
JSON
# 目标已存在时明确拒绝，目录内容保持不变
python3 -B -m ranked_multiset_pages client --port "$port" <<JSON
{"op":"backup","target":"$work/backup"}
JSON
kill -TERM "$server"; wait "$server"
# 源目录不可用时，用同一个 serve 入口直接打开备份目录继续服务
python3 -B -m ranked_multiset_pages serve --dir "$work/backup" --port 0
```

错误码包括 `invalid_target`（参数不是非空字符串、父目录缺失）、`target_exists`（目标或其符号链接已存在）、`target_inside_source`（目标落在源目录内）和 `cross_device_target`（与源库不在同一文件系统）。

## 接口

服务只在 `127.0.0.1` 监听。网络消息以 4 字节大端无符号长度标记 UTF-8 JSON 对象，CLI 则逐行读写 JSON。回复包含 `ok`，错误回复含 `error`。`result_unknown` 表示需通过 `status` 和固定视图核对提交，CLI 不会自动重投。使用 `Engine` 可在同一进程直接调用 `apply(expected, changes)`、`compact()`、`backup(target)`、`status()`、`pin(owner)`、`read(owner, op, request)`、`release(owner, handle)`、`disconnect(owner)` 和 `close()`。`owner` 使用对象身份区分调用方，推荐用上下文管理器关闭引擎。

| 操作 | 参数与结果 |
| --- | --- |
| `apply` | `expected` 和 1–32 项 `changes`。按顺序应用非零增量，任一步越界、版本冲突或配额不足时整批拒绝。合法抵消批也递增版本。 |
| `backup` | `target` 为同一文件系统上尚不存在的目标目录。在连接线程内联执行，不占写入槽、不受五秒读期限约束；抓取请求开始后某个完整已发布版本，经独立暂存目录原子发布，成功返回该逻辑 `version`。目标已存在（含悬空符号链接）、位于源目录内或跨文件系统时明确拒绝并保留现场。 |
| `pin` / `release` | `pin` 返回 `handle`、`version`、`total`。`release` 传 `handle`。句柄限当前连接，超时及断连会释放。 |
| `rank` | `handle`、`x`。返回严格小于 `x` 的总重数 `rank`。 |
| `select` | `handle`、`i`。返回零基序号所在的 `key`、`count`、该键的起点 `first`。 |
| `neighbors` | `handle`、`x`。返回严格相邻的 `predecessor`、`successor`，每侧为 `[key,count]` 或 `null`。 |
| `scan` | `handle`、可选 `lo` 和 `hi` 闭区间、可选排他 `after`、可选 `limit`（默认 128）。返回 `items`、`has_more` 及末键 `after`。同一视图与区间续页时使用该键，无需加一。 |
| `compact` | 复制当前可达页并切换物理代，返回原逻辑版本及新代号。 |
| `status` | 报告当前 `version`、`generation`、`height`、`total`、`keys`、`bytes`、`pinned`、`pending_bytes`、`reclaimed_bytes`、提交的 `page_end` 和 `wal_end`，以及 `splits`、`borrows`、`merges`、`root_shrinks`。调整及回收计数自本次打开开始累计。 |

所有查询另带 `version`、`page_reads` 和 `cache_hits`。`page_reads` 计引擎实际的 `pread` 调用，操作系统的缓存命中仍计一次读取。物理字节以受管文件逻辑长度统计，短时并发发布期间可能采样到过渡大小。

## 资源上限和退出

每目录最多 8192 个不同键、48 个受管文件和 128 MiB 受管字节。普通写入按 64 MiB 水位预检，重整可使用 128 MiB 总预算。字节计入待回收旧代、新候选和临时根。引擎最多缓存 512 页，单批最多暂存 2048 候选页。启动逐帧读取最多 2048 张新增页的解析结果，并使用最多 1024 个活动树页号做结构验证；重整最多复制 1024 张活动页。验证不把整库载入内存。目录使用独占文件锁，整个打开期间持有。应用应避免外部进程绕过目录锁修改受管文件。

服务最多接纳 8 个连接、6 个显式视图、一个执行中变更及一个候补变更。视图和空闲连接在 120 秒到期，单帧双向最多 64 KiB、收发各 5 秒。候补变更等候最多 5 秒，读请求处理最多 5 秒，变更响应最多 15 秒。进程有 45 秒启动监督及 10 秒关闭监督。关闭取消候补任务，唤醒连接，让在途持久提交在限期内完成。遇到底层系统调用长时间阻塞，进程监督器在截止附近退出，下一次正式启动依据权威根恢复。遇到进程本身被内核挂起等情况，部署方可在同一截止时间向整个服务 PID 发终止信号。进程退出前客户端没收到变更回复时应按结果未知处理。

## 验证

```bash
python3 -B -m unittest discover -v
python3 -B tools/verify_baseline.py
```

基线最后一行包含完整 JSON，内嵌测试与子进程 stdout/stderr，可以重定向保存。正式测量需要 IPv4 回环、可同步的本地文件系统和 `wait4`。隔离执行的基准配额为 2 CPU、2048 MiB、128 PID，关闭外网但保留回环。脚本使用新的临时目录完成编译、测试和每轮测量。运行环境阻止回环时正式基线失败，报告另列经测试专用文件邮箱测得的存储路径数据。该数据包含文件邮箱开销。目标 Mac 的吞吐与 RSS 需在目标环境实测。

磁盘布局及恢复依据见 [FORMAT.md](FORMAT.md)。
