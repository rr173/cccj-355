# 展会寄物柜后端 + 独立柜机模拟器

两个**独立持久化**的 HTTP 服务，各自拥有独立的 SQLite 数据库，仅通过 HTTP 通信：

| 服务 | 模块 | 默认端口 | 数据库 |
|------|------|----------|--------|
| 柜机模拟器（虚拟硬件） | `locker/machine.py` | 8001 | `machine.db` |
| 管理后端 | `locker/backend.py` | 8000 | `backend.db` |

只管理虚拟柜，不驱动任何真实硬件。模拟器负责模拟隔板调整、开门/关门、单调递增的硬件
事件序号，以及延迟执行、响应丢失、指令失败、门未关（报 CLOSED 但物理门仍开着）等故障注入。

## 运行

依赖安装到项目本地目录（无需系统权限）：

```bash
python3 -m pip install --target ./.pydeps -r requirements.txt
export PYTHONPATH=./.pydeps:.
```

启动两个服务（各自独立进程、独立数据库）：

```bash
python -m locker.run_machine  --db ./data/machine.db  --port 8001
python -m locker.run_backend  --db ./data/backend.db  --hardware-url http://127.0.0.1:8001 --port 8000
```

## 核心模型

一排由连续编号的物理单元 `1..N` 组成。当前格口是这些单元的一个**无重叠分区**，每个格口是
一段连续单元 `[start, end]`。

隔板调整只有两种合法形态：

* **合并**相邻空格（拆除它们之间的隔板）；
* 把一个空格**拆分**为连续小格（加回隔板）。

任何被占用、门未确认关闭、或存在未决开门指令的单元都不能改形。后端在规划阶段
（`planning.py`）与模拟器执行阶段都会校验这一约束（双重防护）。

### 选格与隔板成本（`locker/planning.py`）

工作人员给出所需连续单元数 `size`，后端：

1. 在连续的「可改形空格」段内枚举所有可行目标；
2. 成本 = 当前分区与目标分区之间**隔板状态不同的边界数**（拆墙、加墙都计入）；
3. 成本最低者胜，平手选起始单元最小者；
4. 目标若已是现存整格则直接占用，否则先下发 reshape 再开门。

## 存入状态机

```
RESHAPE_PENDING ──(reshape 成功)──> WAIT_OPEN ──(OPENED 事实)──> OPEN
                                                                  │
                          工作人员 place（确认放入）               │
                                                                  ▼
                              OPEN ──(CLOSED 事实)──> ACTIVE（签发取物凭证）
```

* 若门在放入前关闭（没放东西）：进入 `CLOSED_NO_ITEM`，不会签发凭证。
* 取件开门后未确认取空就关门：回到 `ACTIVE`，凭证仍归原物品，可再次开门。
* 取件确认取空 + 收到关门事实：`COMPLETED`，释放物理单元。
* 工作人员取消未放入的存入：进入 `CANCEL_PENDING`，**必须等到 CLOSED 事实**才释放；
  若已是 `CLOSED_NO_ITEM` 则立即释放。

## 取物与凭证

* 凭证只对应本次存入占用的**原单元组**，重复使用已终结凭证返回 410。
* 迟到的回报、重复取物都无法操作下一位使用者的物品——事件按物理单元组 + 单调序号隔离。

## 硬件指令与事件的可靠性

* 每条指令带客户端生成的唯一 `request_id`，重发幂等。
* 「执行成功但响应丢失」建模为提交返回 503：后端**不盲目重发**，而是通过
  `GET /requests/{id}` 持久化对账。
* 门状态回报带物理单元组与全局单调递增 `seq`。后端维护两层防护：
  * 全局事件水位线 `event_watermark`：已处理的事件崩溃后重拉会按 `seq` 去重；
  * 每格组游标 `group_cursor`：旧序号回报不能覆盖该组的新状态。
* 引用已被重组消除的旧单元组的回报，记录为 `reshaped-away` 异常，绝不触碰新占用者。
* **超时永不等于完成**：PENDING 指令无论同步多少次都保持 PENDING，不会被当成门已关或物品已取。
* 后端重启时在 lifespan 中先对账持久化的未决指令与事件水位，再对外服务；硬件未就绪时容错等待。

## 整排迁移（停用一排检修）

一排可以整体迁移到其他排后停用检修。**机器状态与物品记录分开**：迁移状态保存在后端
（`migrations` / `migration_items` 及 `rows.status`），模拟器不感知「这一排在检修」，只提供
开门、关门、隔板调整与只读的物理门状态。

### 行生命周期

```
ACTIVE ──(受理迁移)──> MIGRATING ──(最后一件搬完 + 源排确认空且门关)──> MAINTENANCE
```

* `MIGRATING` 的排拒绝新存入；`MAINTENANCE` 的排既拒绝新存入，也拒绝作为迁入目标。
* 仍有迁入保留（`target_reserved`）未完成的柜排不能作为源排被停用。

### 受理条件（不满足则原状不动）

在服务锁内一次性校验，因此并发请求的结果等价于某个有效先后顺序：

1. 源排 `ACTIVE` 且没有未完成的迁移；目标排均为 `ACTIVE`。
2. 源排门均已确认关闭（后端布局 `CLOSED` + 模拟器 `GET /rows/{id}/health` 双重确认）。
3. 源排没有未决开门指令；整批范围内没有 `WAIT_OPEN` / `OPEN` / `RESHAPE_PENDING` 的存入。
4. 源排所有存入都已结束存入（全部 `ACTIVE`）。
5. 每件物品都能找到一个**现存**的、大小相同、空闲、门已确认关闭、无未决指令且未被保留的
   格口；**迁移选位不调整隔板**（只接受整格，不合并/拆分）。整批放得下才受理。

受理是原子写事务：

* 源排 `status=MIGRATING`（立即停止新存入）；
* 每件物品的凭证从 `deposits` 移除（本批顾客取件立即停止，取件返回 404，凭证不外泄）；
* 每个目标格口写入 `reserved_for`（其他存入既不能占用也不能改形，见 `layout` 的
  `reserved_for_migration`）；目标排其余空间照常使用；
* 为第一件物品下发源开门指令（自动开始第一件，其余保持 `RESERVED` 由工作人员逐个开始）。

### 逐件搬运（每件独立）

| 动作 | 端点 | 前置条件 |
|------|------|----------|
| 开始 | `POST /migrations/{id}/items/{dep}/start` | 物品为 `RESERVED` |
| 接管 | `POST /migrations/{id}/items/{dep}/take` | 源门已确认开（`SOURCE_OPEN`） |
| 开目标 | `POST /migrations/{id}/items/{dep}/open_target` | 物品在工作人员手中，且源排所有门已确认关 |
| 放入 | `POST /migrations/{id}/items/{dep}/place` | 目标门已确认开（`TARGET_OPEN`） |
| 重开源 | `POST /migrations/{id}/items/{dep}/reopen_source` | `SOURCE_CLOSED_UNCONFIRMED` / `SOURCE_OPEN_FAILED` |
| 重开目标 | `POST /migrations/{id}/items/{dep}/reopen_target` | `TARGET_CLOSED_UNCONFIRMED` / `TARGET_OPEN_FAILED` |

物品阶段（`migration_items.stage`）与保管位置（`custody`）：

```
RESERVED ──start──> SOURCE_OPEN_PENDING ──OPENED──> SOURCE_OPEN
SOURCE_OPEN ──take（工作人员接管）──> IN_HAND        custody=STAFF
SOURCE_OPEN ──CLOSED 但未接管──> SOURCE_CLOSED_UNCONFIRMED ──reopen_source──> SOURCE_OPEN_PENDING
IN_HAND ──open_target（源门全关）──> TARGET_OPEN_PENDING ──OPENED──> TARGET_OPEN
TARGET_OPEN ──CLOSED 但未放置──> TARGET_CLOSED_UNCONFIRMED ──reopen_target──> TARGET_OPEN_PENDING
TARGET_OPEN ──place（确认真放入）──> （等目标 CLOSED）──> DONE
```

* **两次交接之间物品在工作人员手中**，`custody=STAFF` 且 `GET /credential-status?credential=…`
  与 `GET /migrations/{id}` 都能查到当前阶段。
* **任一侧在确认前关门都不会推进**：只允许工作人员重开该侧完成确认，绝不释放或改形。
* **同批其他物品已搬完**时，仍在搬运中的物品继续暂停顾客取件（原凭证只在该物品自己的
  `DONE` 后恢复）。
* 目标 `place` 之后仍需**关门确认**才 `DONE`；`DONE` 时凭证恢复可用、且只指向目标格
  （存入记录被移到目标排/单元，后续取件即开目标格）。

### 完成与停用

* 最后一件 `DONE` 后，后端在同步循环中自动完成收尾：源排所有门已确认关、源排无本批物品，
  才把批次标 `COMPLETED`、源排标 `MAINTENANCE`。条件未满足时保留 `ACCEPTED` 并记录
  `MIGRATION_FINALIZE_PENDING` 异常，之后自动重试；也可用
  `POST /migrations/{id}/finalize` 手动触发。
* `MAINTENANCE` 的排继续拒绝新存入（返回 409），也拒绝作为任何迁移的源或目标：已停用的
  柜排不能接收迁入。

### 可靠性

* 开门指令沿用唯一 `request_id` 幂等重发；「执行成功但响应丢失」仍走持久化对账。
* **已确认失败**的开门可由工作人员重试：后端把同一 `command_id` 重新置为 PENDING 并重发，
  模拟器允许对**已失败且载荷相同**的 `open` 用同一 ID 重新执行（并采用本次重试的 `sim`）。
* 超时、旧回报、一次未完成的交接都**不会**推进阶段或释放格口；重复请求幂等（404/409 明确拒绝）。
* 后端重启后：持久化的迁移阶段、保留、未决指令都会在 lifespan 对账后继续；工作人员在原阶段
  继续操作即可。

### 演示（两件物品分阶段搬完，其中一件在接管后经历服务重启）

```bash
# 终端 1/2：启动两个服务（见上）
# 终端 3：
python -m locker.demo_migration \
  --backend http://127.0.0.1:8000 --machine http://127.0.0.1:8001 \
  --restart-backend 'your-restart-command'   # 可省略：省略则只演示逻辑重启后的阶段查询
```

脚本会：准备目标格口 → 两件物品逐个存入源排 → 受理整排迁移 → 完整搬完第一件并演示其凭证在
目标格可用 → 第二件接管后执行（可选的真实进程）重启 → 重启后继续开目标、放入、关门 →
批次完成、源排转检修 → 分别用两个原凭证在各自目标格取件。`--restart-backend` 传入的是一条
shell 命令，所以重启的是真实进程，恢复的是同一 SQLite 文件。

## 主要 HTTP 接口

管理后端（8000）：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/admin/rows` | 初始化一排 |
| GET  | `/layout` | 当前格形、门态、占用、行状态、迁移保留 |
| POST | `/deposits` | 存入（body 含 `row_id`、`size`，可选 `sim` 故障注入） |
| POST | `/deposits/{id}/place` | 工作人员确认放入 |
| POST | `/deposits/{id}/cancel` | 取消未放入的存入 |
| POST | `/pickups` | 凭证取物开门 |
| POST | `/pickups/empty` | 确认已取空 |
| GET  | `/exceptions` | 异常、陈旧事件、未决指令、故障存入 |
| POST | `/admin/sync` | 手动触发一轮对账 |
| POST | `/migrations` | 发起整排迁移（`source_row_id`、`target_row_ids`） |
| GET  | `/migrations` | 迁移列表（含阶段计数） |
| GET  | `/migrations/{id}` | 批次进度：每件物品阶段、保管位置、剩余件数 |
| GET  | `/migrations/{id}/items/{deposit_id}` | 单件物品阶段 |
| POST | `/migrations/{id}/items/{deposit_id}/start` | 开始搬运该件 |
| POST | `/migrations/{id}/items/{deposit_id}/{action}` | `take` / `open_target` / `place` / `reopen_source` / `reopen_target` |
| POST | `/migrations/{id}/finalize` | 手动确认源排空、转检修 |
| GET  | `/credential-status` | 用原凭证查询物品所处阶段（不泄露可用性） |

柜机模拟器（8001）：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/requests` | 提交 open / reshape 指令（唯一 ID，幂等；已失败的 open 可用同 ID 重试） |
| GET  | `/requests/{id}` | 查询指令结果（响应丢失后的对账入口） |
| GET  | `/rows/{row_id}/health` | 只读物理门状态 / 未决开门指令（迁移前置校验用） |
| GET  | `/events` | 拉取单调事件流 |
| POST | `/events/ack` | 确认事件已处理 |
| POST | `/admin/requests/{id}/execute` | 手动放行被 hold 的指令 |
| POST | `/admin/events/raw` | 测试用：注入任意单元组/序号的硬件回报 |
| POST | `/admin/doors/close` | 物理关门（可 `leave_open` 注入门未关） |

故障注入通过指令 body 的 `sim` 字段：`delay_seconds`、`hold`、`lose_response`、
`fail`、`auto_close`、`close_delay_seconds`、`inject_closed_open_door`。

## 测试

```bash
PYTHONPATH=./.pydeps:. python -m pytest tests/ -q
```

测试用真实 uvicorn 在守护线程内启动两个 HTTP 服务，各自独立 SQLite；「重启」即用同一数据库
文件重建 ASGI app，真实复现持久化恢复。46 个测试覆盖：

* 纯算法：隔板成本、最少调整优先、平手最小起始单元、分区构建；
* 端到端存取/取件握手、凭证隔离、未取空重开；
* **头牌竞态**：大格拆分后小格被下一件占用，再收到旧大格的 CLOSED/OPENED 回报，
  不能误释放/误开启新占用（`test_stale_events_after_reshape...`）；
* 响应丢失、指令 hold、双进程重启后的未决对账；
* 取消必须等关门、门未关注入、硬件失败回滚布局、单调序号游标拦截；
* **整排迁移**：受理前置校验与「拒绝即原样」、目标格口保留隔离、源/目标在确认前关门时
  只能重开、确认失败的开重用同一指令 ID 重试、同批已搬完时剩余物品继续暂停取件、
  接管后后端重启继续、以及两个原凭证各自在新格取件的端到端演示。
