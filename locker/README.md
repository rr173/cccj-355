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

## 主要 HTTP 接口

管理后端（8000）：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/admin/rows` | 初始化一排 |
| GET  | `/layout` | 当前格形、门态、占用 |
| POST | `/deposits` | 存入（body 含 `row_id`、`size`，可选 `sim` 故障注入） |
| POST | `/deposits/{id}/place` | 工作人员确认放入 |
| POST | `/deposits/{id}/cancel` | 取消未放入的存入 |
| POST | `/pickups` | 凭证取物开门 |
| POST | `/pickups/empty` | 确认已取空 |
| GET  | `/exceptions` | 异常、陈旧事件、未决指令、故障存入 |
| POST | `/admin/sync` | 手动触发一轮对账 |

柜机模拟器（8001）：

| 方法 | 路径 | 说明 |
|------|------|------|
| POST | `/requests` | 提交 open / reshape 指令（唯一 ID，幂等） |
| GET  | `/requests/{id}` | 查询指令结果（响应丢失后的对账入口） |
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
文件重建 ASGI app，真实复现持久化恢复。30 个测试覆盖：

* 纯算法：隔板成本、最少调整优先、平手最小起始单元、分区构建；
* 端到端存取/取件握手、凭证隔离、未取空重开；
* **头牌竞态**：大格拆分后小格被下一件占用，再收到旧大格的 CLOSED/OPENED 回报，
  不能误释放/误开启新占用（`test_stale_events_after_reshape...`）；
* 响应丢失、指令 hold、双进程重启后的未决对账；
* 取消必须等关门、门未关注入、硬件失败回滚布局、单调序号游标拦截。
