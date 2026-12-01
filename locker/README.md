# 展会寄物柜后端 + 独立柜机模拟器

三个**独立持久化**的 HTTP 服务，各自拥有独立的 SQLite 数据库，仅通过 HTTP 通信：

| 服务 | 模块 | 默认端口 | 数据库 |
|------|------|----------|--------|
| 柜机模拟器（虚拟硬件） | `locker/machine.py` | 8001 | `machine.db` |
| 管理后端 | `locker/backend.py` | 8000 | `backend.db` |
| 模拟结算端（收付款） | `locker/settlement.py` | 8002 | `settlement.db` |

只管理虚拟柜，不驱动任何真实硬件。模拟器负责模拟隔板调整、开门/关门、单调递增的硬件
事件序号，以及延迟执行、响应丢失、指令失败、门未关（报 CLOSED 但物理门仍开着）等故障注入。
结算端为代取订单提供收付款，转账同样带唯一 ID、幂等重发，可模拟「资金已变动但应答丢失」。

## 运行

依赖安装到项目本地目录（无需系统权限）：

```bash
python3 -m pip install --target ./.pydeps -r requirements.txt
export PYTHONPATH=./.pydeps:.
```

启动三个服务（各自独立进程、独立数据库）：

```bash
python -m locker.run_machine    --db ./data/machine.db    --port 8001
python -m locker.run_settlement --db ./data/settlement.db --port 8002
python -m locker.run_backend    --db ./data/backend.db \
  --hardware-url http://127.0.0.1:8001 --settlement-url http://127.0.0.1:8002 --port 8000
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

## 团体寄物额度（展会主办方）

主办方在团体到场前提交「可用柜排、领取截止时间、每件行李所需格口大小」，后端要么为**全部**
行李同时保证可用，要么整体拒绝。受理只登记承诺、**不开门、不下发任何柜机指令**，并返回
预约号（`reservation_id`）与逐件领取编号（`claim_code`）。

### 承诺的定义

* 承诺的只是**大小**与**可用柜排**，不钉死具体格口：领取（开始存入）时才选定格口，因此
  「领取前可以换格」是天然成立的。
* 每件行李只占用一个**大小恰好相符的现成空格**；不合并、不拆分、不改隔板。
* 该格口必须满足：门已确认关闭、无未决开门指令、未被占用、未被迁移保留、且不在尚未确认的
  隔板调整影响范围内（隔板调整只有硬件确认成功后才可信；未变形的邻格不受影响，仍可计入）。
* 受理时做一次跨排的**精确尺寸二部图匹配**：全部有效预约的所有未领取行李都能同时分到彼此
  不同的格口才受理。这保证任一时刻，只要不开始领取，全部有效额度都仍然同时可分。
* 预约只冻结它真正消耗掉的格口（领取时），未领取的行李不占空间——所以额度与散客、检修
  迁移之间用同一套「可兑现容量」判定，彼此不会悄悄挤占。

### 每件行李的状态

| 状态 | 含义 |
|------|------|
| `UNCLAIMED` | 尚未领取，不占空间 |
| `STARTING` | 已开始存入，该件独占选中的格口，走原有存入确认流程 |
| `STORED` | 已存入并签发普通取物凭证（此后是普通行李，预约结束也不影响） |
| `INVALID` | 预约结束（取消/过期）时仍未开始，额度作废 |

### 领取（工作人员开始存入）

`POST /group-reservations/{id}/items/{claim_code}/start`，body 带 `request_id`（可选 `sim`）：

* 在所选排内按**原有选位顺序**挑一个合规整格，为这件行李独占，沿用原有「开门→放入→关门→
  签发凭证」流程。
* **幂等**：同一 `request_id` 重发返回原存入记录（200），不会再下发第二条开门指令；同一件
  行李在存入进行中时用新 `request_id` 再次开始返回 409，不能同时开始两次。
* 若确认未放物且格口已**安全释放**（收到 CLOSED 事实、进入 `CLOSED_NO_ITEM`），且预约仍有
  效，则可用**新的 `request_id`** 再次领取；否则该格口归回公共容量。

### 结束（取消 / 到期）

* `POST /group-reservations/{id}/cancel` 或到达 `deadline_at`：只释放**尚未开始**的额度，
  把它们标记 `INVALID`，此后不再接受新的领取。
* **已经开始**的存入不受影响，照原流程完成或取消；预约结束绝不会提前释放其格口。

### 与散客、检修迁移的关系

* **散客存入**照常受理，但若该排有有效额度，选位时会在**保得住全部额度**的候选里按原有
  顺序（隔板成本最低、平手最小起始单元）挑第一个安全方案；一个都不剩时返回 409，不会挤掉
  承诺。没有额度时，选位与旧行为完全一致。
* **检修迁移**受理前先按「源排退出服务后的可兑现容量」判定：源排原承诺的额度须由其它排补上，
  物品的目标格口也会占用容量。只要存在能同时满足迁移与额度的落位（对目标组合做回溯搜索），
  就允许迁移；否则整体拒绝、不下发指令，原预约与寄物继续有效。

### 可靠性

预约、逐件状态、`request_id`→存入记录映射、正在存入的行李全部持久化。后端重启后额度与
「正在存入」的行李保持同样约束；重发同一 `request_id` 仍命中原存入记录。所有受理、领取、
取消与普通业务都在服务锁内一次性校验/写入，并发结果等价于某个有效先后顺序。

### 演示（两个选位重叠的预约 + 一次领取在后端重启后重发）

```bash
python -m locker.demo_group_reservation \
  --backend http://127.0.0.1:8000 --machine http://127.0.0.1:8001 \
  --restart-backend 'your-restart-command'
```

脚本会：准备若干精确尺寸格口 → 受理两个「可用排重叠」的预约（证明受理不开门）→ 第三个会
超额度的预约被整体拒绝 → 各开始一件（落到互不相同的格口）→（可选真实进程）重启后端 →
用原 `request_id` 重发领取，返回原存入记录 → 两件各按原流程存入、取得凭证。

## 代取订单（闭场代取）

展会闭场时，顾客提交**原取物凭证列表**和**预付金额（整数分）**，请服务台从多排柜子代取
若干件已寄存的行李。每件代取费 = 寄物格单元数 × 100 分；预付可以少于所有件的费用，
费用不够的物品只是暂时不能开始。付款与退款只经过**独立持久化的模拟结算端**
（`locker/settlement.py`，自己的 SQLite 与端口），后端只保存转账单号并对账。

### 订单与每件的状态

```
订单:  ACTIVE ──(顾客结束)──> ENDING ──(全部物品了结且退款结清)──> SETTLED
每件:  QUEUED ──(逐件发起)──> OPEN_PENDING ──(OPENED 事实)──> OPEN
       OPEN ──(确认取空 且 CLOSED 事实)──> TAKEN        ← 唯一收费点
       OPEN/OPEN_PENDING ──(未取空关门 / 开门失败)──> QUEUED(订单有效) 或 RELEASED(订单结束中)
       QUEUED ──(订单结束)──> RELEASED                  ← 立即恢复普通取件
```

* 受理后同一件**不能加入另一张代取订单**（部分唯一索引兜底），也**不能同时走普通取件**
  （取件返回 409）。
* **尚未开始代取的物品仍可随原流程迁移**；迁移期间（凭证被收走/排在迁移中）不能替顾客
  开柜（返回 409），搬完后到新格代取——逐件发起时按存入记录的**当前位置**开门。
* 服务台逐件发起、逐件确认取空。**只有确认收到预付款、且余额足以承担这一次代取**才下发
  开门指令；不同件可同时办理，但余额还要覆盖**所有结果未定的开柜**（在途开门冻结各自费用）。
* **只有确认取空且关门后才收取该件费用**。开门确认失败、或关门时未确认取空，都不收费；
  仍在受理的订单可用新的请求号重试。**响应丢失或超时期间，该件按可能被取走处理**：费用
  保持冻结，订单不能结清，物品不能恢复普通取件，直到柜机回报给出定论。

### 钱的规定（全部由物品/转账事实推导）

| 字段 | 含义 |
|------|------|
| `received_amount` | 已收：结算端确认收到的预付款 |
| `consumed_amount` | 已耗用：确认取走各件的代取费 |
| `reserved_amount` | 结果未定开柜冻结的费用 |
| `pending_refund_amount` | 待确认退款：已提交结算端、尚未确认的退款 |
| `refunded_amount` | 实退：结算端确认退回的总额 |
| `available_amount` | 还可动用余额（已收 − 已耗 − 冻结 − 在途退款 − 实退） |

* 顾客可随时结束订单：此后不受理新开柜与新付款；已获准的代取继续确认结果。
* 结束时**先退还已确定用不到的预付款**（在途开柜的冻结部分不退），再随未决代取结果
  **补退**；结清时 `实退 = 实收 − 实际取走各件的费用`。
* **结束时付款在途**：之后确认收到的钱同样进入退款，订单只有全部转账落定才 `SETTLED`。

### 幂等与可靠性

* 开单与逐件发起都带 `request_id`：同一请求重发命中原记录（200），不重复付款、不重复
  开柜；不同请求号对同一件的重复发起返回 409。
* 结算端转账与柜机指令一样：唯一 ID、幂等重发、`GET /transfers/{id}` 持久化对账；
  `lose_response` 模拟「资金已变动但应答丢失」，后端经对账恢复。
* 订单、物品、转账全部持久化；后端重启后在 lifespan 对账未决指令、未决转账与事件水位，
  在途开柜与在途退款继续推进。

### 演示（验收场景）

```bash
python -m locker.demo_proxy_pickup \
  --restart-backend 'your-restart-command'   # 可选：在开门结果未定时真实重启后端
```

两件物品争用只够一件的余额（150 分对两件各 100 分）→ 获准的一件开门指令被柜机 hold
（结果未定）→ 顾客结束订单 → 未开始的一件立即退出并恢复普通取件 → 先退确定用不到的
50 分 →（可选重启后端）→ 柜机放行开门、服务台确认取空、关门 → 收取 100 分 → 订单结清
（实退 50 = 实收 150 − 实耗 100）→ 被取走件凭证作废（410），退出件用原凭证走普通取件。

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
| POST | `/group-reservations` | 主办方提交额度（`row_ids`、`items:[{item_ref,size}]`、`deadline_seconds`）；全部可分才受理，返回预约号与逐件 `claim_code`，不开门 |
| GET  | `/group-reservations` | 预约列表（含未领取/正在存入/已存入/已失效计数） |
| GET  | `/group-reservations/{id}` | 预约详情：逐件状态、格口、凭证 |
| GET  | `/group-reservations/{id}/items/{claim_code}` | 单件查询 |
| POST | `/group-reservations/{id}/items/{claim_code}/start` | 工作人员凭领取编号开始存入（body 含 `request_id`，幂等） |
| POST | `/group-reservations/{id}/cancel` | 取消预约（只释放未开始的额度） |
| POST | `/proxy-orders` | 开代取订单（`request_id`、`credentials`、`prepaid_amount`，幂等） |
| GET  | `/proxy-orders` / `/proxy-orders/{id}` | 订单查询：每件进度与已收/已耗/冻结/待确认退款/实退 |
| POST | `/proxy-orders/{id}/payments` | 追加预付（`request_id`、`amount`，幂等） |
| POST | `/proxy-orders/{id}/items/{deposit_id}/start` | 逐件发起代取（`request_id`，幂等；余额不足/迁移中/订单结束返回 409） |
| POST | `/proxy-orders/{id}/items/{deposit_id}/confirm-empty` | 服务台确认该件已取空 |
| POST | `/proxy-orders/{id}/end` | 顾客结束订单（先退确定用不到的，再随未决结果补退） |

模拟结算端（8002）：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/transfers` | 提交收/退款转账（唯一 ID，幂等；`lose_response` 资金已动但应答 503） |
| GET  | `/transfers/{id}` | 查询转账结果（应答丢失后的对账入口） |
| GET  | `/accounts/{order_id}` | 该订单的已确认收/退款与台账 |
| POST | `/admin/transfers/{id}/execute` | 手动放行被 hold 的转账 |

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

测试用真实 uvicorn 在守护线程内启动三个 HTTP 服务，各自独立 SQLite；「重启」即用同一数据库
文件重建 ASGI app，真实复现持久化恢复。76 个测试覆盖：

* 纯算法：隔板成本、最少调整优先、平手最小起始单元、分区构建；
* 端到端存取/取件握手、凭证隔离、未取空重开；
* **头牌竞态**：大格拆分后小格被下一件占用，再收到旧大格的 CLOSED/OPENED 回报，
  不能误释放/误开启新占用（`test_stale_events_after_reshape...`）；
* 响应丢失、指令 hold、双进程重启后的未决对账；
* 取消必须等关门、门未关注入、硬件失败回滚布局、单调序号游标拦截；
* **整排迁移**：受理前置校验与「拒绝即原样」、目标格口保留隔离、源/目标在确认前关门时
  只能重开、确认失败的开重用同一指令 ID 重试、同批已搬完时剩余物品继续暂停取件、
  接管后后端重启继续、以及两个原凭证各自在新格取件的端到端演示；
* **团体寄物额度**（`tests/test_group_reservation.py`）：全部行李同时可分才受理且不开门、
  查询区分未领取/正在存入/已存入/已失效、`request_id` 幂等与同一件不能开始两次、
  确认未放物后可再次领取、到期只释放未开始额度、两个选位重叠的预约 + 后端重启后重发领取、
  散客存入在保额度方案中沿用原选位顺序、未确认隔板调整的格口不计入而原样保留的格口计入、
  检修迁移「能同时满足则允许/否则拒绝即原样」、以及并发受理与散客存入的可串行化；
* **代取订单**（`tests/test_proxy_pickup.py`）：验收场景——两件争用只够一件的余额、获准的一件
  开门结果未定时结束订单、柜机回报与后端重启验证开柜/退钱/原凭证最终结果；逐件收费只在
  确认取空且关门后、开门失败与未取空关门不收费可重试、在途件按可能被取走处理直到定论、
  结束时付款在途之后确认也退回、收付款应答丢失经结算端对账恢复、开单与逐件发起的
  `request_id` 幂等、未开始件随原流程迁移后到新格代取、以及同单两件同时办理。
