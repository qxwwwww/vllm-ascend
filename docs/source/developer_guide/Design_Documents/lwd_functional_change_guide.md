# LWD 故障恢复改动代码导读

> 对照基线：vllm `cce2c008ec93fb0c82eb19639aa61bce42f5ff9a`，vllm-ascend `9ec3a40643d940400870719871f420e13ce4442e`。
> 对照最终提交：vllm `010788bdb555f03fa804ad873bf86988fcacb330`（含代码精简提交 `2af11a2072`），vllm-ascend `a62c718c6cb5a80a8719924f5504d2aaff0d0366`；本导读按当前已提交代码描述。
> 阅读方法：先看“主流程速读”掌握关键入口，再按表定位每一块改动；每个表的一行对应“一块功能修改”，通常是同一方法或同一机制下相邻的若干 hunk，不是逐行 diff。`所属功能`说明它服务的主题，`此修改的作用`用一句话说明行为及目的。纯文档改动不在代码导读中重复。
> 后续资源策略调整：故障恢复新增的快照与 host staging 固定配额已全部移除。本文相关配额描述仅用于追溯改造历史；当前代码只保留 epoch、使用量记账与生命周期结算，不再执行这些配额拒绝。

## 主流程速读：关键函数加粗

- **Cloud 准入、协商与请求建立**：**`add_request`** → **`_lwd_start_negotiation_waiter`** / **`_lwd_handle_request_notify`**，记录请求归属、prefix 协商、prompt 连续水位和执行 deadline。
- **Edge 发送与恢复入口**：**`lwd_edge_notify_range`** → **`_lwd_notify_request`** → **`_lwd_send_to_cloud`**，发送失败进入 **`_lwd_control_send_failed`**，由 **`_lwd_contain_transfer_failure`** 生成失败终态。
- **双向 seqno 恢复主循环**：**`accept`** → **`_watchdog`** → **`_force_discard`** / **`discard_range`**；Cloud 的 **`_lwd_discard_seqnos`** 与 Edge 的 **`_lwd_discard_seqnos`** 消费结果并推进水位。
- **Range/UP 连续性**：**`_lwd_handle_range_notify`** 校验 prompt offset，异常只中止对应请求；**`_lwd_check_up_progress`** 巡检 UP 无进展，**`_lwd_check_request_progress`** 巡检 Edge 阶段期限。
- **DOWN/完成与错误归属**：**`_lwd_queue_down_notify`** → **`_lwd_handle_op_error`** → **`post_step`**；Edge 由 **`_reap_lwd_down_sends`** 回收发送结果，**`sample_tokens`** 在步进前处理上一轮错误。
- **心跳与裁决**：**`_lwd_control_io_tick`** 发送心跳，Edge **`sweep`** / **`note_activity`** 维护 suspect/silent 状态，**`_lwd_enqueue_heartbeat_verdict`** / **`_lwd_apply_heartbeat_verdict`** 在引擎线程有序应用。
- **UCX 发送主链**：**`reserve_snapshot`** → **`submit`** → **`_sender_loop`** → **`_do_send`** → **`_send_done`**；链路替换/失败由 **`_fail_all_pending`** 统一结算，**`_Link.am_zcopy_send`** / **`_Link.put_zcopy_send`** 处理 UCT 完成状态。
- **UCX 接收与取消主链**：**`submit_recv`** → **`_arm_recv_timeout`** → **`_recv_watchdog_loop`** → **`discard_recv`** → **`_do_discard_recv`**；**`_recv_cb`** / **`_deliver`** 检查 tombstone 并完成或丢弃帧，**`add_skipped`** / **`discard_send`** 维护发送墓碑。
- **sidecar 控制主链**：**`_exec`** 分发 **`CMD_SEND`** / **`CMD_RECV_DISCARD`** / **`CMD_RETIRE_TOMBSTONE`**，**`_discard_recv`** 裁决 pending/posted 取消，**`_shutdown`** 收口故障和租约。
- **Ascend 主链**：**`lwd_set_connection_owner_epoch`** → **`start_early_irecv`** → **`_early_recv_pump`** → **`_report_irecv_completions`** → **`_lwd_queue_reports`** → **`_lwd_flush_pending_reports`**；下行由 **`_lwd_submit_down_send`** → **`_reap_lwd_down_sends`**，资源由 **`plan_recv_segments`** 规划并在 **`release_request`** 结算。

## 一、vllm

### 功能一：Host UCX 传输与快照资源层（提交 `7404cde688`）

### vllm/config/lwd/topology.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LWD_PEER_PROGRESS_TIMEOUT_S` | 对端进度超时 | 把原心跳静默阈值提升为共享的 10 秒进度期限，同时供心跳静默判定和已提交数据接收 watchdog 复用，删除独立的 `recv_timeout_s` 配置。 |
| `LwdHostDataPlane.snapshot_channel_max_batches`、`snapshot_channel_max_bytes` | 主机通道快照积压限额 | 以明确的 channel 作用域命名每 Host 通道排队及 sender 本地 NPU 快照的批数与真实字节上限（默认 16 批、1 GiB），与 rank 共享预算区分。 |
| `LwdHostDataPlane.snapshot_rank_max_batches`、`snapshot_rank_max_bytes` | 进程级主机快照共享限额 | 新增同 rank/worker 所有 send channel 共享的批数与字节上限（默认 16 批、1 GiB），要求通道与本级预算同时通过才接纳批次。 |
| `LwdHostDataPlane.host_stage_max_bytes`、`host_stage_max_request_bytes` | 主机暂存内存配额 | 新增每个云侧 host stager 的实例总预算 4 GiB 与单请求预算 1 GiB（含 tail），用于限制完整 prompt pinned 内存。 |
| `LwdHostDataPlane.seqno_gap_timeout_s`、`control_query_timeout_s` | 控制序号缺口恢复超时 | 新增默认 5 秒缺口等待与 2 秒元数据查询期限，分别驱动区间查询和查询超时后的强制丢弃。 |
| `LwdHostDataPlane.request_progress_idle_timeout_s` | 请求进度与发送 slot 看门狗 | 默认 120 秒，统一驱动 UP/DOWN 无进展请求恢复和 deferred 发送 slot 最终超时。 |
| `LwdCoordination.prefix_negotiation_timeout_s` | 前缀协商超时 | 新增默认 90 秒的 Cloud 协商超时，用于释放已建立但长期没有首个有效 Range 的 reservation/pin。 |

### vllm/distributed/lwd/lwd_types.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdLinkError` 说明收紧 | 链路故障分类 | 将 `LwdLinkError` 明确为已确认且需要连接级恢复的传输中断，使其与单序号或应用失败区分。 |
| `LwdSeqnoError` | 序号级故障分类 | 新增只表示单个传输序号失败、不代表整条连接失效的异常基类，供上层按请求或批次收容。 |
| `LwdSeqnoDiscarded` | 看门狗主动丢弃标识 | 新增表示发送或接收操作被主动丢弃的 `LwdSeqnoError` 子类，以区别取消操作与真实链路错误。 |
| `LwdTransferRequest.snapshot_epoch`、`snapshot_bytes`、`snapshot_reserved` | 主机快照预留记账 | 为传输请求追加纪元、占用字节和预留标志，使 Host 发送在克隆前记账、按代识别旧快照并只释放一次额度。 |

### vllm/distributed/lwd/lwd_transfer_future.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdTransferFuture._finalize` | 传输完成与错误终态收敛 | 只在 future 仍为 PENDING 时一次性写入 OK/ERROR 并唤醒等待者，防止后到错误覆盖已确定终态或因检查完成事件而把取消误认成功。 |


### vllm/distributed/lwd/host/ucx_io.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| 导入 `LwdSeqnoDiscarded`、`LwdSeqnoError` | 错误分类基础 | 引入序号级错误类型，使本层能区分主动丢弃、仅影响单 seqno 的失败与需要重建链路的 `LwdLinkError`。 |
| `_RECV_RETRY_MIN_S`、`_RECV_RETRY_MAX_S` | 接收 watchdog 重试参数 | 定义取消失败重试的 10ms 起始退避与 0.5s 上限，并为 watchdog 执行取消预留尝试窗口。 |
| `LwdSnapshotBudget` | rank 级共享快照预算 | 实现带独立锁的批次数/字节数双限额账本，使同 rank 多通道可原子预占、无超卖地共享预算并按非负计数释放。 |
| `LwdBaseUcxChannelIoConfig` 快照预算字段 | 快照预算配置 | 新增 `snapshot_channel_max_batches/bytes`（默认 16 批/1 GiB）和可注入的 rank 共享预算，使多通道装配统一受通道与进程两层约束。 |
| `LwdBaseUcxChannelIo.__init__` 快照与发送状态 | 快照、墓碑与纪元账本初始化 | 初始化预算锁、快照 epoch/批数/字节数、发送墓碑与活跃 seqno 映射，为预占、换代作废和丢弃收敛提供状态。 |
| `LwdBaseUcxChannelIo.__init__` 接收状态 | 接收配对超时状态初始化 | 建立条件变量、按 `op_id` 的 deadline 表、watchdog 线程和断链回调表，为并发接收按共享的 `LWD_PEER_PROGRESS_TIMEOUT_S` 定时取消提供状态。 |
| `LwdBaseUcxChannelIo.__init__` 后台线程与断链钩子 | watchdog 与断链通知 | 为接收方向启动独立守护 watchdog，并向支持 `on_broken` 的端口注册传输断链回调，使超时处理和异步断链不占用业务线程。 |
| `reserve_snapshot` | 快照记账 | 在克隆主辅张量前记录真实字节和当前 epoch；停机时拒绝提交，不再检查固定 channel/rank 配额。 |
| `release_snapshot` | 快照结算 | 在锁内以非负方式结算批数与字节记账，并以空账保护避免重复结算或计数下溢。 |
| `_discard_queued_snapshots` | 旧代排队快照回收 | 在 epoch 推进或断链时非阻塞排空发送队列，对停机哨兵停止，对旧任务归还两层额度并以 `LwdSeqnoDiscarded` 终结 future。 |
| `advance_snapshot_epoch` | 快照 epoch 推进 | 锁内递增快照 epoch 并清空发送墓碑，锁外丢弃旧 epoch 排队快照，使旧代等待立即失败回收且新 epoch 可复用序号。 |
| `on_broken` | 断链回调注册 | 将关注传输生命周期的上层回调登记到链路断开通知列表。 |
| `_on_transport_broken` | 传输断链收口 | 收到异步断链时推进 epoch 回收旧排队快照、清空接收截止表唤醒 watchdog，并逐个回调上层且隔离回调自身异常。 |
| `_recv_watchdog_loop` 截止调度 | 接收超时扫描 | 使用条件变量等待最早 deadline，到期后递增尝试数并把记录改为预留令牌，避免慢取消阻塞其他接收或被并发完成覆盖。 |
| `_recv_watchdog_loop` 取消与退避 | 超时定向取消与重试 | 到期时按当时快照 epoch 以 `tag/op_id` 调 `discard_recv`，不支持定向取消才失败通道，异常时按有界指数退避保留项重试而不终止 watchdog。 |
| `_arm_recv_timeout` | 接收超时武装 | 直接按共享的 `LWD_PEER_PROGRESS_TIMEOUT_S` 为 `op.op_id` 登记绝对截止时间、tag 与尝试数并唤醒 watchdog。 |
| `_disarm_recv_timeout` | 接收超时解除 | 正常完成、报错或取消进入回调时按 op id 删除截止项，防止 watchdog 再取消已完成接收。 |
| `submit_send` 捕获 transport epoch | 快照/传输代次隔离 | 提交时捕获底层通道 epoch（无该属性时回退快照 epoch）并随任务传给 `ch.send`，以便真正 UCX 提交前拒绝旧链路往返的迟到发送。 |
| `submit_send` 准入与任务元数据入队 | 发送准入与记账 | 在 shutdown 使用的同一预算锁内复查停机、请求快照 epoch 与发送墓碑，登记活跃 seqno 的 epoch 并把 future、字节数和 transport epoch 纳入队列任务。 |
| `submit_recv` | 接收超时跟踪 | 保存底层 `recv` 返回的操作并按 `op_id` 武装超时，使已提交接收能被有界等待和定向取消。 |
| `add_skipped` | 接收侧跳过墓碑 | 首次跳过 seqno 时优先向支持墓碑的底层登记带 epoch 的接收丢弃标记，否则兼容回退到 daemon `recv_discard` 或普通接收占位。 |
| `discard_send` | 发送侧跳过墓碑 | 将跳过 seqno 记入发送墓碑并取当前 epoch，未在途的立即通知对端退休，在途发送等完成或失败回调再退休以防过早放行迟到帧。 |
| `_retire_send_tombstone` | 发送墓碑退休通知 | 仅当活跃映射仍属于同一 epoch 时删除并通知对端退休，通知异常只记录而由对端保留墓碑到重置，避免旧完成误删新代或通知失败阻断本地清理。 |
| `reset_epoch` | 主动 epoch 重置 | 先推进快照 epoch 作废旧排队任务并回收额度，再失败当前通道终结在途操作，为 abort/强制拆链提供显式换代入口。 |
| `force_teardown` | 强制拆链路径统一 | 清空跳过标记后改走 `reset_epoch` 而不是直接 `fail`，使强制拆链同样先推进 epoch 丢弃旧快照。 |
| `shutdown` | 幂等停机与线程协调 | 在同一预算锁下仅一次设置停止标志并入队发送哨兵，唤醒接收 watchdog，再 join 发送线程并关闭通道，防止停机后仍有未结算任务或无界等待。 |
| `_sender_loop` | 发送线程过期过滤与额度回收 | 解包带 epoch/字节数/transport epoch 的任务，取任务后复查 epoch 与墓碑并失败过期发送，finally 对未投递任务先退休墓碑再归还快照额度，成功投递的释放留给完成回调。 |
| `_do_send` | 提交前复核与投递 | 获取 staging 后在预算锁下再次检查快照 epoch 与发送墓碑，过期则取消并释放 staging，正常则把 transport epoch 传给通道真正提交并把快照 epoch 带入完成回调。 |
| `_send_done` | 发送完成终态与释放顺序 | 先归还 staging、按 epoch 退休墓碑，再按 cancelled/link_broken 将 future 结算为丢弃、链路或序号错误，最后才置完成事件，确保终态不可被等待者抢先改成成功。 |
| `_recv_cb` 取消与解除超时 | 接收取消路径 | 回调进入先解除 watchdog deadline，若操作已取消则以 `LwdSeqnoDiscarded` 终结并立即返回，不执行设备拷贝或绑定。 |
| `_recv_cb` 错误分类 | 接收错误归因 | 非取消失败按 `op.link_broken` 映射为 `LwdLinkError` 或 `LwdSeqnoError`，使真断链进入链路恢复而普通操作失败只影响单序号。 |


### vllm/distributed/lwd/host/lwd_host_channels.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdHostLinkPlan` 的通道快照上限与共享预算 | Host 链路资源配置 | 在链路计划中以 `snapshot_channel_max_*` 固化每通道限额并保存 rank 共享 `LwdSnapshotBudget`，供各连接 IO 使用同一份配置。 |
| `lwd_init_host_channels` | 通道级与 rank 级配额装配 | 从 Host 配置读取通道限额与 rank 共享限额并构造一个 rank 共享预算，写入本次链路的计划。 |
| `_build_connection_ios` | 发送预算注入 | 把通道限额注入每个 IO 且只向发送方向注入 rank 共享预算，使同 rank 所有 send channel 同时受两层约束；接收超时不再经链路计划传递，改由 IO 直接复用共享进度常量。 |
| `_register_peer_restart` | 断链即时恢复 | 除原有 peer restart 回调外把 `on_broken` 也绑定到同一重置处理函数，使传输断链立即重置该连接序号基线与早收状态。 |
| `lwd_destroy_host_channels` | 关闭顺序与快照释放 | 在逐个关闭 UCX IO 前先关闭数据面服务，让队列仍持有的快照先结算或释放额度后再停发送方。 |

### vllm/distributed/lwd/host/lwd_host_transfer_queue.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `__init__`：`_lifecycle_lock`、`_shutdown` | 宿主队列生命周期 | 增加生命周期互斥锁和关停标志，使提交与关停能串行检查队列状态。 |
| `submit` | 快照预占与提交门禁 | 在锁内拒绝已关停提交，并对可解析 UCX IO 的发送先 `reserve_snapshot` 预占两层预算并把 epoch、字节和预留标记写入请求副本。 |
| `_release_snapshot` | 快照预算幂等释放 | 对标记为已预留的请求先清标记再调用 IO release，归还通道与 rank 配额，使丢弃、失败和关停路径不会重复扣减。 |
| `skip_seqno` | 发送/接收跳过墓碑 | 在基类跳过 held 请求后解析 IO，对接收 seqno 加 skipped tombstone，对发送 seqno 调 `discard_send` 登记墓碑。 |
| `reset_peer_baseline` | 重置队列与推进 epoch | 基类清理 held、跳过集合和序号基线后，若绑定 IO 就推进快照 epoch，使旧代排队发送和发送墓碑失效并归还预算。 |
| `abort` | 连接中止与代际隔离 | 基类标记中止并结算 held 后，对绑定 IO 调 `reset_epoch` 推进 epoch、丢弃旧排队快照并失败通道，阻断旧请求继续发送。 |
| `shutdown` | 关停串行化与幂等 | 在生命周期锁内先关停基类以释放 held、等待在途 future，再关闭并清空 UCX IO 引用，重复关停直接返回空列表。 |
| `_execute_send` | 快照所有权移交 | 底层 `submit_send` 接收任务后清除 `snapshot_reserved`，把额度释放责任交给发送线程，避免队列后续清理重复释放。 |

### vllm/distributed/lwd/lwd_transfer_queue.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `skip_seqno` | 跳过 held 请求的预算清理 | 从 `_held` 移除被跳过请求时先释放其快照预占再中止结算该 future。 |
| `reset_peer_baseline` | 基线重置时清理 held 预算 | 淘汰每项 held 前先归还快照额度，再按原语义清空跳过集、重设序号基线并清除中止错误。 |
| `submit` | 提交全程失败回滚 | 用 `try/except BaseException` 包住提交，任何 op 不匹配、通道中止、克隆或入队失败都先释放当前请求预占再重抛。 |
| `_release_snapshot` | 快照释放扩展点 | 新增默认无操作的钩子，让宿主队列能在基类统一的跳过、回滚、中止、关停路径释放已预占快照。 |
| `_submit_sequenced` | 跳过/过期重复提交的预算回收 | 对直接丢弃的跳过、过期序号以及已停留在 held 的重复请求先归还本次快照额度。 |
| `_execute_next` | 同步执行异常回滚 | `_execute` 抛错时先释放当前请求预占，再以同异常结算 deferred future 并重抛，避免等待者悬挂和额度泄漏。 |
| `abort` | 连接中止清理 held 预算 | 对每个 held future 结算前先归还其请求快照预占。 |
| `shutdown` | 关停清理 held 预算 | 关停时对每个 held future 先释放请求预占再以关停错误结算。 |

### vllm/v1/lwd_comm/data_comm/ucx_shm.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `PROTOCOL_VERSION` | sidecar 协议升级 | 将共享内存协议版本从 3 升为 6，使引擎和 daemon 按新的 epoch 命令和完成语义协商并拒绝旧版对端。 |
| `_CMD_ENTRY`、`LwdUcxShmSegment.cmd_put` | 命令槽 epoch 传递 | 把原本恒为零的保留命令槽字段改为由 `cmd_put` 的 `epoch` 参数写入，使发送、取消和墓碑退休操作均可携带代次。 |
| `CMD_RECV_DISCARD` | 接收丢弃语义扩展 | 将该命令从单纯丢弃预投递扩展为按 `tag/op_id` 区分，op_id 为零安装带 epoch 的跳过墓碑，非零定向取消一个已登记接收。 |
| `CMD_RETIRE_TOMBSTONE = 7` | 接收墓碑退休 | 新增以 tag 指定墓碑、以 op_id 承载 transport epoch 的命令，使发送侧收敛后只退休对应代际的单个墓碑。 |
| `CPL_RECV_DISCARDED = 6` | 未投递接收的取消完成 | 新增无接收块回收的取消完成类型，告知引擎目标接收在提交 UCX 前已取消并按丢弃完成结算。 |
| `CPL_ERR_FAILED`、`CPL_ERR_CANCELLED`、`CPL_ERR_BROKEN` | 完成错误分类 | 新增普通失败、定向取消、断链三种完成错误码，并允许已提交且携带接收块的取消沿标准错误回收路径归还块。 |


### vllm/v1/lwd_comm/data_comm/ucx_channel_ucp.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_TAG_RETIRE`、`_CTL_BITS`、`_RETIRE` | RETIRE 控制帧定义 | 新增最高位 RETIRE 标记及 `(tag, epoch)` 定长载荷并纳入控制位集合，为被跳过 send 的收敛提供独立控制消息。 |
| `LwdUcxOp.__slots__/__init__`：`op_id`、`cancelled`、`link_broken` | 操作身份与结算归因 | 为操作增加稳定对象身份并默认未取消、未断链，使定向取消可匹配等待项且上层能区分取消、断链和普通失败。 |
| `LwdUcxChannel.__init__`：`_recv_tombstones`、`_recv_retired`、`_epoch` | 接收墓碑与链接代际状态 | 初始化接收墓碑表、提前退休账本和链路 epoch，为按序号和代际去重丢弃迟到帧提供通道状态。 |
| `LwdUcxChannel.__init__/_adopt_link/_post_retire`：`_retire_pool` | RETIRE 接收池 | 为 RETIRE 控制消息维护专用接收块并在每次非 staging 链路重建时清空重投，使接收端持续接收对端收敛通知。 |
| `send`、`send_bytes`：epoch 参数与发送队列项 | 发送代际标记 | 两个发送入口可带 epoch 并把带 epoch 的发送任务入队，供 IO 线程在真正投递前校验快照所属链路代次。 |
| `close`：排队任务结算 | 关闭排空 | 关闭排空软件队列时先识别过期 send 并按 cancelled 的 stale epoch 错误结算，避免误报为链路关闭故障。 |
| `_adopt_link`：换代清理入口 | 重连清理与代际推进 | 只要已建过链路就在换链前无条件 `_fail_all_pending`，即使没有在途请求也清理旧状态并推进 epoch，防止新链路继承旧会话。 |
| `_adopt_link/_discard_queued_sends` | 清理旧会话排队发送 | 换链前移除并取消软件队列中全部旧 send（包括无 epoch 的遗留发送）而保留其他控制任务，避免旧快照跨代重放。 |
| `_adopt_link`：`_data_mask` | 数据接收掩码 | 把 ACK、DOORBELL、RETIRE 三种控制位从普通数据预投递屏蔽，避免 RETIRE 帧被当应用数据交付。 |
| `_run`：链路不可用期任务处理 | 断链/重连队列结算 | 链路未就绪或断开时只对 send/recv 操作失败或过期取消，跳过 discard_recv/tombstone/retire_tombstone 等无操作数控制命令。 |
| `_run`：dispatch 异常收尾 | 控制命令异常隔离 | 分发任务异常时仍把通道标记 broken，但只对带操作对象的 send/recv 结算异常，避免新增无 `_finish` 控制命令二次报错。 |
| `_send_is_stale/_finish_stale_send` | epoch 过期判定与取消结算 | 将非空且不等于当前 epoch 的发送判为过期，标 cancelled 并以 stale epoch 丢弃错误完成，使其既不投递也不归为链路失败。 |
| `_dispatch/_do_send`：send 任务与 epoch 透传 | send 代际校验入口 | 解包带 epoch 的发送任务并传入发送路径，同时把 recv 改为显式分支，使提交点能执行过期检查。 |
| `_do_send`：提交点过期检查 | 防止旧代发送投递 | 取得链路后、大小检查及 UCX/put 投递前再次比对 epoch，过期则取消完成且不向链路发任何数据。 |
| `_do_send/_on_send_done`：link_broken 标记 | eager send 失败归因 | UCX send 投递返回错误或完成非成功时先标 `link_broken`，使失败被识别为链路错误并继续触发全挂起清理。 |
| `_put_send/_on_put_done`：link_broken 标记 | put send 失败归因 | RMA put 投递错误或完成非成功时先标 `link_broken`，使大帧发送失败进入断链清理。 |
| `_send_retire` | RETIRE 发送 | 将 `(tag, epoch)` 打包并以 `tag` 与 `_TAG_RETIRE` 按位或后的标记发送控制消息，用来通知对端对应 send 已完成或收敛。 |
| `_on_recv_done`：retire 分支 | RETIRE 接收处理 | 收到 RETIRE 完成事件后重新预投递接收块、解包 `(tag, epoch)` 并调用 `_retire_recv_tombstone`。 |
| `_dispatch`：discard_recv/retire_tombstone 分支 | 定向取消与收敛命令路由 | 在 IO 线程把 `discard_recv` 交定向取消并按 tag、epoch 发送 RETIRE，使取消和收敛通知与链路进度串行。 |
| `_dispatch`：tombstone 分支 | 接收墓碑登记 | 登记墓碑后同步清除该 tag 已缓存的 early 帧并扣减计数，防止墓碑建立前到达的缓存继续占额或被后续配对交付。 |
| `epoch` 属性 | 链路代际暴露 | 以只读属性暴露当前通道 epoch，使 daemon/Host 在完成事件中发布并携带代际供发送快照校验。 |
| `discard_recv` | 定向取消入口 | 校验开放和 tag 后将 `(tag, op_id, epoch)` 作为取消命令入 IO 队列，以取消指定软件接收并拦截迟到帧。 |
| `add_recv_tombstone` | 接收墓碑入口 | 校验后将 `(tag, epoch)` 作为 tombstone 命令入 IO 队列，以登记静默丢弃对应接收帧的标记。 |
| `retire_recv_tombstone` | 接收墓碑退休入口 | 校验后将 `(tag, epoch)` 作为 retire_tombstone 命令入队，以向对端发送已收敛的 RETIRE 通知。 |
| `_remember_retire` | 提前到达 RETIRE 账本 | 同 tag 仅保留更高 epoch 的已收敛记录，达到 early 上限时淘汰最早插入项而不失败健康链路。 |
| `_retire_recv_tombstone` | 收敛墓碑处理 | 仅在活跃墓碑 epoch 与 RETIRE 相等时删除它，同时记录已收敛通知以阻止同代重复 add 重建墓碑且不误删其他代际。 |
| `_mark_recv_tombstone`：代际合并 | 接收墓碑代际一致性 | 忽略旧代 add，已有不低于本次代际的提前 RETIRE 时不再建墓碑，较新 add 则清除旧收敛记录并写入新代墓碑。 |
| `_mark_recv_tombstone`：容量上限 | 墓碑资源有界 | 活跃接收墓碑超过 early 上限时以 recv tombstone limit exceeded 失败通道并要求 reset，而不是无界增长。 |
| `_do_discard_recv` | 已排队接收的定向取消 | 只有按 op_id 在 `_expects[tag]` 命中等待项时才登记代际墓碑、移除该操作并以 cancelled 丢弃错误完成，同时清理空队列与起始时间。 |
| `_deliver`：墓碑过滤 | 迟到帧丢弃 | 在交付等待项或写 early 之前检查接收墓碑，命中则直接释放到达帧而不交付或缓存。 |
| `_deliver`：early store 满 | early-store 溢出保护 | 无等待项的帧使 early 超限时不再淘汰最旧帧，而是以 early store full 失败通道并避免制造新的不可恢复序号空洞。 |
| `_fail_all_pending`：epoch 与墓碑清理 | 断链代际推进与状态复位 | 每次全局失败清理都递增 `_epoch` 并清空接收墓碑和退休账本，使旧代发送过期且断链前丢弃状态不进入新链路。 |
| `_fail_all_pending`：link_broken 标记 | 在途收发失败归因 | 失败全部已提交 send 与等待配对 recv 前先逐个标 `link_broken`，使断链完成被归因为链路故障而非普通错误或丢弃。 |


### vllm/v1/lwd_comm/data_comm/ucx_channel_uct.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_TAG_RETIRE`、`_RETIRE` | RETIRE 线协议 | 定义最高位 `_TAG_RETIRE` 与携带 `(tag, epoch)` 的 `_RETIRE` 格式，用于发送接收 tombstone 的退休通告。 |
| `LwdUcxOp.__slots__/__init__`：`op_id`、`cancelled`、`link_broken` | 操作取消与失败分类 | 为操作增加对象身份及默认取消/断链标志，用于定向取消匹配和区分取消、断链与普通失败。 |
| `LwdUcxChannel.__init__`：`_recv_tombstones`、`_recv_retired` | 接收 tombstone 状态 | 新增按 tag 保存活跃代际的墓碑表与保存提前到达退休 epoch 的有界账本，以丢弃迟到帧并处理乱序 RETIRE。 |
| `__init__`：`_epoch` | 通道代际 | 新增初始为 0 的通道传输 epoch，供带 epoch 的发送校验及上层读取并在失败清理时递增。 |
| `__init__`：`_send_ops` | 在途发送跟踪 | 新增在途发送集合登记 put 与 AM 发送操作，使断链或链路替换能统一失败已提交发送。 |
| `send`、`send_bytes` | 带 epoch 的发送 API | 为两入口加可选 epoch 并放入发送任务元组，供 IO 线程在提交点检查调用方快照所属代次。 |
| `close` | 关闭排空 | 关闭排空只对 send/recv 任务结算，过期的发送优先标 cancelled 并以 stale epoch 错误完成，其余以通道关闭完成。 |
| `_run` 不可用分支 | 未就绪与断链任务处理 | 未就绪/断链时只结算 send 与 recv，过期 epoch 的发送标 cancelled 失败，其余以通道不可用错误完成。 |
| `_run` 分发异常分支 | 分发异常归因 | `_dispatch` 抛错时把当前 send/recv 操作标 `link_broken`，从 `_send_ops` 移除当前发送并以该异常完成，同时把通道置 broken。 |
| `_send_is_stale` | epoch 新鲜度判断 | 仅在调用方传入非空 epoch 且不等于当前 `_epoch` 时判过期，缺省 None 的旧调用不受影响。 |
| `_finish_stale_send` | 过期发送归类 | 将过期发送标 cancelled 而非 link_broken 并以 stale epoch 错误完成，使上层归为取消丢弃而非链路失败。 |
| `_discard_queued_sends` | 旧会话排队发送清理 | 排空软件队列中全部发送任务（含 epoch 为 None 的遗留调用）按过期取消完成，并把非 send 任务放回队列。 |
| `_dispatch` | 新任务种类分发 | 从 send 任务解包并向 `_do_send` 传 epoch，同时分派 discard_recv、retire_tombstone 与 tombstone；tombstone 分支登记标记、弹出该 tag 的 early 队列并扣减计数。 |
| `_adopt_link` | 链路替换清理 | 对首次之后的每次链路替换无条件 `_fail_all_pending` 并递增 epoch，再用 `_discard_queued_sends` 清除旧会话发送。 |
| `_do_send`：epoch 提交检查 | 发送提交校验 | 取得 link 后、尺寸检查和实际投递前再次验证 epoch，过期发送按 stale 失败并返回而不进入路由或发送。 |
| `_do_send`：`_send_ops.add` | 在途发送登记 | 在 put 与 eager AM 路径提交前把 op 加入 `_send_ops`，使在途发送可被统一失败，同步完成的 bcopy 则随即移除。 |
| `_on_am` | RETIRE 接收路由 | 在普通数据分派前识别 `_TAG_RETIRE`，解包 `(retire_tag, epoch)` 并调用 `_retire_recv_tombstone`，避免退休通告被当数据交付。 |
| `_settle_targeted` | targeted 迟到帧过滤 | 在查 `_expects` 前对命中接收 tombstone 的 tag 直接返回，从而丢弃迟到 targeted doorbell 且不完成接收。 |
| `_on_doorbell` | 槽位迟到帧过滤与 ACK | 非 targeted 路径读槽位前命中 tombstone 就返回，同时依靠 finally 仍发送 ACK 释放发送端槽位而不交付该帧。 |
| `_send_retire` | RETIRE 发送 | 有链路时把 `(tag, epoch)` 编入 `_RETIRE` 并以带 `_TAG_RETIRE` 位标记通过 AM 发送退休通告，无链路直接返回。 |
| `epoch` 属性 | 代际读取 | 暴露只读当前 `_epoch`，供上层提交时捕获通道代际并观察链路状态变化。 |
| `discard_recv` | 定向取消接收入口 | 校验后将 `(tag, op_id, epoch)` 取消任务入队，命中挂起接收时登记该代际 tombstone 并把指定操作按超时丢弃完成。 |
| `add_recv_tombstone` | 接收 tombstone 预置入口 | 校验后将 `(tag, epoch)` 入队，由 IO 线程登记丢弃标记并清除该 tag 已缓存的 early 数据。 |
| `retire_recv_tombstone` | tombstone 退休入口 | 校验后将 `(tag, epoch)` 退休任务入队，用于通知对端对应发送已完成或已失败并可退休其接收墓碑。 |
| `_remember_retire` | 提前退休账本 | 将收到 `(tag, epoch)` 记入 `_recv_retired`，同 tag 仅保留更大 epoch，达到 early 上限时淘汰最早项而不判坏正常链路。 |
| `_retire_recv_tombstone` | RETIRE 收敛处理 | 仅移除 epoch 完全相等的活跃墓碑，并记录该退休，使同 epoch 重复/迟到 add 不再建墓碑且不会误删其他 epoch。 |
| `_mark_recv_tombstone`：epoch 合并 | tombstone 代际一致性 | 按 epoch 单调合并退休账本和墓碑：旧代 add 不覆盖新代，已有不低于本次的退休 epoch 就不登记，更高代 add 清除旧退休记录。 |
| `_mark_recv_tombstone`：容量上限 | tombstone 溢出保护 | 登记后活跃墓碑超过 early 上限时以 tombstone limit exceeded 调 `_fail_all_pending` 将通道置坏并要求 reset。 |
| `_do_discard_recv` | 挂起接收定向取消 | 按 op_id 命中 `_expects[tag]` 后先登记该 epoch tombstone，再移除操作、标 cancelled 并以超时丢弃错误完成，按需清理空队列和起始时间。 |
| `_deliver`：tombstone 过滤 | 普通数据迟到帧过滤 | 匹配等待项或写 early 前检查 tag 墓碑，命中则静默返回、不交付不缓存。 |
| `_deliver`：early-store 满 | early-store 溢出处理 | 无等待接收且 early 计数达到上限时不再淘汰旧帧，而是以 early store full 失败整个通道并拒绝新帧，避免制造序号空洞。 |
| `_deliver`：memoryview 转换 | early-store 所有权 | data 可为 bytes 或 memoryview，追加到 early 前将 memoryview 物化为 bytes，避免缓存长期持有池块视图。 |
| `_fail_all_pending`：epoch 与墓碑 | 失败代际重置 | 失败清理时递增 `_epoch` 并清空接收墓碑和退休账本，使旧代发送失效并随重建重置接收代际状态。 |
| `_fail_all_pending`：`_send_ops` | 在途发送断链失败 | 遍历在途发送副本，逐个标 `link_broken` 后以本次清理错误完成并清空集合，使上层把断链发送失败与定向取消区分。 |
| `_fail_all_pending`：`_expects` | 接收断链失败分类 | 为每个等待接收标 `link_broken` 后完成，使断链接收失败被识别为链路故障。 |
| `_Link.am_bcopy_send` | 同步发送登记移除 | 同步 `am_bcopy` 返回后先从 `_send_ops` 移除 op，再按发送长度成功完成，避免已完成发送残留在途集合。 |
| `_Link.am_zcopy_send` | AM zcopy 完成状态处理 | 完成回调接收 UCT status，成功时移除在途 op 后完成，非 `_UCS_OK` 时以带状态错误失败整个通道。 |
| `_Link.put_zcopy_send` | put zcopy 完成与 doorbell | 仅成功时移除 op、发送 doorbell 并成功完成，非成功时以状态错误失败整个通道且不发送 doorbell。 |

### vllm/v1/lwd_comm/data_comm/uct_link.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `UctLink._make_comp`：`_cb` | zcopy 完成状态传播 | 把内部完成回调改为调用 `on_done(holder.comp.status)`，将 UCT 状态传给 AM/put zcopy 上层用于判断成功或失败。 |


### vllm/v1/lwd_comm/data_comm/ucx_port.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| 模块协议说明 | 协议语义 | 将协议说明更新为 `recv_discard` 跳过与 `discard_recv` 定向取消并存，使本地序号恢复不再需要升级成整条通道拆除。 |
| `LwdLinkError` 导入 | 错误传播 | 引入链路错误类型，使端口锁存的关闭、EOF 和分发错误能够明确传给等待方。 |
| `LwdUcxTransportPort.send`、`LwdUcxDaemonPort.send` 签名 | 发送 epoch 透传 | 为发送接口添加可选 `epoch=None`，使上层可在发送命令携带传输代次并保持旧调用兼容。 |
| `_PortOp`：`op_id`、`cancelled`、`link_broken` | 操作状态 | 为完成句柄补充操作编号、取消和断链标志，使完成回调可区分定向取消、链路故障与普通失败。 |
| `LwdUcxDaemonPort.__init__`：`_link_error` | 链路错误锁存 | 保存首个链路级异常供后续提交、租约获取和关闭检查复用，使异常链路停止接受新操作。 |
| `LwdUcxDaemonPort.__init__`：`_epoch` | 传输代次状态 | 初始化由 READY/BROKEN 状态完成回传的通道代次，使端口能对外报告当前传输纪元。 |
| `_check_open` | 提交前检查 | 统一先抛已锁存 `LwdLinkError`、再在停止时抛关闭异常，使发送和接收入口按链路故障优先顺序快速失败。 |
| `acquire_staging` | staging 租约获取 | 取出空闲块前检查链路错误与停止状态并唤醒等待者，使故障或关闭时即使有空闲块也立即报错而不阻塞出租。 |
| `send`：加锁入队并赋 `op.op_id` | 提交与关闭互斥 | 在 `_staging_cond` 内复查开放状态并把发送操作连同租约和递增 op_id 登记到 `_ops`，防止 shutdown 与提交交错漏项。 |
| `send`：`CMD_SEND` 的 `epoch` 参数 | 发送代次传递 | 把缺省 epoch 编码为 `0xFFFFFFFF`、其余原样写入命令，使 daemon 区分未指定代次与显式 epoch。 |
| `recv` | 预投递与关闭互斥 | 在入口和 `_staging_cond` 内检查开放状态，并在同一临界区分配、赋值、登记 op_id，使关闭与接收提交串行且不丢待完成操作。 |
| `recv_discard`、`add_recv_tombstone` | 跳过接收墓碑 | 仅在未停止时发送带 tag、epoch 的丢弃命令，从而安装墓碑而不占 recv 块、不产生完成回调。 |
| `discard_recv` | 定向取消 | 在未停止时发送带 tag、目标 op_id、epoch 的命令，使上层可只取消指定接收而不影响其他在途操作。 |
| `retire_recv_tombstone` | 墓碑收敛 | 未停止时发送墓碑退休命令，以 op_id 槽承载 epoch，使发送端可通知 daemon 回收对应接收墓碑。 |
| `epoch` 属性 | 传输代次读取 | 只读暴露由状态完成更新的 `_epoch`，供上层捕获发送代次并观察断链和重建。 |
| `close` | 正常关闭 | 用 `_shutdown` 设置停止并结清本地等待者，再发送关闭命令和停止分发线程，使主动关闭也以关闭异常完成在途并释放租约。 |
| `_shutdown`：锁内状态收口 | 统一停机 | 幂等设置停止、仅在链路故障时锁存 `_link_error`，并在同一临界区快照后清空 ops、回收重试和 ready 状态再唤醒条件变量。 |
| `_shutdown`：锁外结算 | 在途操作与租约释放 | 在条件锁外上报链路异常、仅对链路故障标 link_broken、释放非空 staging 租约并以传入异常完成各操作，避免重入死锁和租约泄漏。 |
| `_dispatch_loop` | 异常 EOF 收口 | 把 select、读取和 EOF/OSError 统一转成携带原因的 `LwdLinkError` 交给 `_shutdown`，使 daemon 消失或管道断开会立即结算在途操作而非静默停转。 |
| `_on_cpl`：SEND_DONE、RECV_DONE 错误标志 | 完成错误映射 | 按错误码设置发送/接收操作的 cancelled 与 link_broken，再完成操作，使上层区分取消、断链和普通失败。 |
| `_on_cpl`：`CPL_RECV_DISCARDED` | 未投递取消 | 取出对应 op，标 cancelled 并以带 recv seqno 标签的取消异常完成，使未投递接收取消后可恢复本地序号。 |
| `_on_cpl`：`CPL_READY`、`CPL_BROKEN` | 传输代次更新 | 用状态完成的 size 字段更新 `_epoch`，再分别置位或清除 ready，使端口状态与 daemon 通道代次同步。 |
| `_on_cpl`：`CPL_CLOSED` | 异常关闭收口 | 未主动 close 时的 daemon 拆除统一调用 `_shutdown(LwdLinkError)`，同时不覆盖已经正常关闭的状态。 |

### vllm/v1/lwd_comm/data_comm/ucx_daemon.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_Session.__init__`：`_recv_ops`、`_recv_ops_lock` | 已投递接收登记 | 新增引擎 op_id 到通道操作的映射及互斥锁，使定向取消能找到通道 op_id 并消除 recv 立即完成早于登记的竞态。 |
| `on_send_done` | 发送完成状态映射 | 按 cancelled、link_broken、普通错误优先级写入取消、断链、失败或成功完成码，使引擎明确归因。 |
| `on_recv_done` | 接收完成登记与块回收 | 锁内移除已完成 op_id，按取消/断链/普通失败/成功写完成码，并让成功、失败、定向取消的已投递接收都把块交还引擎按正常释放路径回收。 |
| `_pump_loop` 状态上报 | 代次随状态回传 | 发送 READY/BROKEN 完成时把通道 `epoch` 写入 size 字段，使引擎取得每次链路状态变化的当前代次。 |
| `_exec` 参数 `_r2` 改为 `epoch` | 命令参数解析 | 把第五个保留字段明确命名为 epoch，使发送、墓碑和取消命令都能按代次解释该槽位。 |
| `_exec`：`CMD_SEND` | 发送代次还原 | 非哨兵 epoch 作为 epoch 参数传给通道 `send`，哨兵还原为 None，使上层指定代次或缺省语义都能保留。 |
| `_exec`：`CMD_RECV_DISCARD`、`CMD_RETIRE_TOMBSTONE` | 命令分发 | op_id 非零的取消进入定向 `_discard_recv`，零值进入带 epoch 的墓碑安装，退休命令以 op_id 槽作为 epoch 交通道处理。 |
| `_discard_recv`：pending 分支 | 未投递接收取消 | 从 `_pending_recvs` 精确移除 `(tag, op_id)` 后安装带 epoch 的墓碑并回 `CPL_RECV_DISCARDED`，使未取块请求无需 UCX 取消仍能完成等待。 |
| `_discard_recv`：posted 分支 | 已投递接收定向取消 | pending 未命中时锁内找到引擎 op_id 对应通道操作，用通道自身 op_id 调 discard，使已投递接收由 IO 线程裁决取消或正常完成并走标准回调。 |
| `_serve_pending_recvs` | 投递登记竞态 | 在锁内调用 `recv_into` 并立即登记返回 op，确保同步完成也要等映射写入后才能删除，避免残留映射或取消失败。 |
| `_teardown`：关闭容错与 EOF | 运行时异常清理 | 通道关闭和完成上报分别抑制异常，使 CPL 环满或上报失败不会跳过关闭唤醒管道，保留引擎侧 EOF 快速失败信号。 |
| `_teardown`：资源释放与 `_closed` | 运行时生命周期 | 对唤醒管道端及共享内存段逐个抑制关闭异常，并在 finally 设置 `_closed`，使任一清理失败仍关闭其余资源且必标记会话关闭。 |


### 功能二：控制面、请求生命周期与恢复逻辑（提交 `ebe440d85d`）

### vllm/v1/lwd_control/control_cloud_scheduler/lwd_cloud_engine.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_LwdNegotiationWaiter` | prefix 协商超时 | 新增不可变等待记录，将请求的 prefix nonce、连接、owner epoch 与 Timer 绑定，供超时按代际校验和取消。 |
| `__init__`：连接 epoch、DOWN 恢复与延迟错误字段 | epoch 隔离与序号恢复 | 初始化连接 epoch、DOWN 元数据及时间、丢弃历史与延迟错误表，使各连接的代际和恢复查询从启动起统一归属。 |
| `__init__`：协商超时与 waiter 表 | prefix 协商超时 | 从 coordination 读取协商超时并以 90 秒兜底，同时建立按请求索引的定时等待表。 |
| `__init__`：prompt 偏移、UP 进度、deadline、扫描节流 | 请求进度与执行期限 | 初始化每请求连续 prompt 水位、UP 无进展时间、执行截止时间及扫描节流时间，供后续超时收容使用。 |
| UP 超时与 DOWN 丢弃历史上限初始化 | 超时与有界配置 | 直接采用 `request_progress_idle_timeout_s`（无 host 配置时回退 120 秒）并把 DOWN 丢弃历史限制为 256 条，不再保留统一 idle 回退或实例级执行预算变量。 |
| `__init__`：`_lwd_up_recovery` | Range 控制序号恢复 | 创建 UP 方向的 `LwdSeqnoRecovery` 并注入查询、强制丢弃、重置回调，以及 gap 5 秒、query 2 秒默认期限。 |
| `__init__`：控制面 liveness 接线 | 心跳与探活 | 初始化 boot_id、心跳间隔、上次心跳时间，并把 `_lwd_control_io_tick` 注册到控制面 IO 线程，使心跳不依赖独立线程或引擎唤醒。 |
| `_lwd_sync_connection_owner_epoch` | epoch 发布 | 在请求准入前通过 `collective_rpc` 把当前连接 epoch 同步给执行 worker，异常时记录并返回失败。 |
| `_lwd_handle_peer_registered`：重启分支 | 对端重启 epoch 隔离 | 对已见连接的重新注册先按旧 epoch 退休请求并递增 epoch，再重置 UP 恢复流并清除该连接的 DOWN 元数据、丢弃历史和延迟错误。 |
| `_lwd_handle_peer_registered`：reset 与 epoch 同步围栏 | 准入保护 | 对重新注册连接调用 sidecar reset 并始终同步 epoch，任一显式失败就把连接加入失败集合拒绝新准入，全部成功才清除失败标记。 |
| `_lwd_handle_peer_registered`：`ledger.reset_connection` | 序号状态重建 | 用账本 reset 统一结清待处理序号并释放可退休墓碑，使新对端从零开始的 Range 不被旧水位阻挡。 |
| `_lwd_send_until_queued` | 非阻塞控制面发送 | 只尝试入队一次并捕获未注册异常，以布尔值报告队列不可用，不再满队睡眠重试阻塞引擎线程。 |
| `_lwd_start_negotiation_waiter` | prefix 协商超时 | 取消同请求旧等待器并按路由和 owner epoch 检查是否已协商，仅为未协商代际启动 Timer，到期投递引擎 WAKEUP。 |
| `_lwd_cancel_negotiation_waiter`、`_lwd_cancel_connection_negotiations` | prefix 协商等待器取消 | 按请求和可选 nonce 取消单个 Timer，或按连接和可选 owner epoch 批量取消匹配等待器，避免旧代 Range 完成或退役误删新等待器。 |
| `_lwd_handle_negotiation_timeout` | prefix 协商超时收口 | 校验 waiter 仍属同一请求、nonce、epoch 且未退休后，只在本地中止请求并向原路由尝试发 ERROR C2E。 |
| `add_request` | prefix 协商超时 | 在 prefill 请求原生准入后登记协商 waiter，使长期等不到匹配非 refill Range 的请求能按时单独收容。 |
| `_lwd_dispatch_message`：`LwdPing`、`LwdPong` | 双侧探活 | 在 IO 线程以 liveness 方式异步回复同 probe_id 的 Pong 并吞掉 Pong，使探针不占引擎线程且不受业务消息过滤影响。 |
| `_handle_client_request`：三类控制 WAKEUP | 引擎线程归属 | 将 discard_seqnos、prefix_negotiation_timeout、retire_connection 的元组分派给对应恢复、超时或退休方法，使状态只由引擎线程修改。 |
| `_handle_client_request`：Edge 消息异常分支 | 单消息故障收容 | 捕获 Edge 消息处理异常并交 `_lwd_contain_edge_message`，避免单条坏消息终止整个 EngineCore。 |
| `_lwd_contain_edge_message` | 消息级失败收容 | 对失败 Range 先跳过其 UP seqno 并逐个中止所点名的规范请求，对失败 RequestNotify/AbortNotify 中止对应请求，坏恢复响应则丢弃交由恢复 watchdog 超时兜底。 |
| `_lwd_abort_request_safely` | 请求中止容错 | 捕获本地清理异常并在 UP 进度表留下重试点，再独立尝试向源端发送 ERROR C2E，使清理或通知失败不逃逸到引擎循环。 |
| `_lwd_abort_c2e_safely` | C2E 失败收容 | 按对齐 nonce 逐项取出 C2E 请求并统一走安全中止路径，使一条 C2E 的归属或发送失败只影响其自身请求。 |
| `_lwd_send_seqno_query` | UP 序号查询发送 | 按连接找 peer，构造带 epoch 和 `[start,end)` 的 UP 查询并异步发送，peer 缺失或队列满则抛错交恢复 watchdog 转强制丢弃。 |
| `_lwd_schedule_seqno_discard` | 强制丢弃调度 | 将连接、epoch、待丢弃区间与原因封装为 WAKEUP 元组投递引擎线程，使 watchdog 能请求提交恢复区间而不直接修改调度状态。 |
| `_lwd_reset_connection` | Cloud 连接级恢复 | 先用 `ConnectionError` 中止该连接数据面，再递增连接 epoch 并把旧 epoch 的退休动作排入 `retire_connection`，使恢复期间迟到完成失效。 |
| `_lwd_handle_seqno_query` | DOWN 序号恢复应答 | 只接受当前 epoch、DOWN 通道、起止有效且跨度不超最大控制间隔的查询，逐序号只读返回 discarded/metadata/not_found，metadata 附完整请求、nonce 和隐藏布局。 |
| `_lwd_handle_seqno_response` | UP 响应接入 | 仅当响应属于 UP 且通过恢复器 epoch、区间和状态校验时才提交丢弃，防止过期或错配响应改动恢复流。 |
| `_lwd_discard_seqnos`：原子提交与 ready 取出 | UP 序号恢复 | 用 `discard_range` 原子提交仍缺失区间并取出随后已就绪的 Range，没有进展则直接返回。 |
| `_lwd_discard_seqnos`：跳过、属主中止与异常升级 | UP 恢复提交 | 逐个 UP skip，重放 ready Range 以推进后续墓碑，对 metadata 条目去重中止对应请求并尝试发 ERROR，任一步异常则记录并在 epoch 仍当前时调度连接重置。 |
| `_lwd_retire_connection` | 旧 epoch 全量清理 | 按指定 epoch 退休请求，重置账本序号、UP 恢复流及该连接的 DOWN 元数据、时间、丢弃历史和延迟错误，防止旧代污染新流。 |
| `_lwd_forget_dynamic_connection`：恢复流与连接映射 | 动态连接遗忘 | 对移除连接调用 `forget` 丢弃恢复流而不递增 epoch，并删除连接 epoch、DOWN 元数据与延迟错误，让同键新会话从全新 epoch0/seqno0 开始。 |
| `_lwd_forget_dynamic_connection`：归属请求状态 | 动态连接遗忘 | 清理归属请求的 deadline、prompt 偏移、UP 进度、已协商代际、退休 prompt 长度、prefix hit 和接收水位，避免新会话继承旧请求残留。 |
| `_lwd_handle_edge_message`：恢复消息绕过分流 | draining 下恢复 | 在处理动态成员 draining 过滤前先分派 seqno 查询请求/响应，保证 draining 期间恢复查询与退休仍被服务。 |
| `_lwd_handle_edge_message`：Range owner epoch 门禁 | 旧代 Range 隔离 | 在计数和接收前比较 Range 的 owner_epoch 与连接当前 epoch，不匹配的旧代 Range 只记录并丢弃。 |
| `_lwd_handle_edge_message`：Range 接收与逐条收容 | Range 重排与故障隔离 | 先把 Range 内请求 id 规范化，再交 `_lwd_up_recovery.accept` 只执行连续就绪 Range，并对每个已接收 Range 单独捕获异常、按规范 id 收容。 |
| `_lwd_handle_edge_message`：RequestNotify 路由登记 | 请求 epoch 归属 | 登记请求路由时一并把当前连接 epoch 写入 `request_epochs`，供后续超时、完成、Range 和错误按准入代际过滤。 |
| `_lwd_handle_range_notify`：prompt 长度回退 | 兼容与账本查询 | 逐项优先从在职或已退休账本取 prompt 长度，缺失时回退 RangeItem 自带 `prompt_len`，避免旧格式边消息被误判为缺少 RequestNotify。 |
| `_lwd_handle_range_notify`：协商完成与取消 waiter | prefix 协商完成 | 仅处理 nonce 与 owner epoch 和账本一致的条目，非 refill 条目记录 `(nonce,epoch)` 已协商并取消 Timer，refill 不宣告协商完成。 |
| `_lwd_handle_range_notify`：prompt 连续性与 UP 进度 | prompt 连续性校验 | 以 prefix hit 或起始偏移为初始预期，验证 offset、token 数和 prompt_len 范围，并以 `max(expected, offset + num_tokens)` 推进连续水位；达到 prompt_len 清除 UP 进度，否则刷新进度时间。 |
| `_lwd_handle_range_notify`：坏几何条目隔离 | 单请求 Range 收容 | 对越界、倒退越过预期或零长度条目按该请求 nonce 中止并尽力发 ERROR C2E，同时把它们从有效条目的连续水位推进中剔除。 |
| `_lwd_handle_range_notify`：`hint_fields["owner_epoch"]` | 完成回报代际标记 | 将 Range owner epoch 写入预接收 hint，使 worker 后续预接收结果带 epoch 可供过滤旧代。 |
| `_lwd_handle_request_notify`：请求级状态重置 | 新代际初始化 | 新 RequestNotify 到达时清除旧协商标记和 UP 进度，并从 `prefix_hit_tokens` 初始化 prompt 连续水位。 |
| `_lwd_handle_request_notify`：执行 deadline 登记 | 请求执行超时 | 读取准入时记录的 owner epoch，以基础超时加 `max_tokens × 每 token 超时` 计算截止时间并登记 deadline、nonce 和 epoch。 |
| `_lwd_handle_abort_notify`：超时资源清理 | 请求中止清理 | 接受中止时删除该请求 deadline、prompt 偏移与 UP 进度并取消协商 Timer，避免残留触发超时。 |
| `shutdown` | 关闭清理 | 取消全部协商 Timer 并清空等待表，关闭 UP 恢复 watchdog 并清空执行 deadline。 |
| `_lwd_check_up_progress`：扫描节流与 deadline 联动 | 超时巡检 | 至多每秒巡检一次，在通过节流后检查 UP 无进展项再执行 deadline 检查，使空闲轮询和 step 路径都能推进超时。 |
| `_lwd_check_up_progress`：UP 空闲超时 | UP 传输恢复 | 对超过配置空闲时间仍无进展的请求记录、清除进度与 prompt 偏移，并按账本当前 nonce（缺省0）只安全中止该请求。 |
| `_lwd_check_execution_deadlines` | 云端绝对执行期限 | 弹出到期 deadline 后跳过已退休、nonce 或请求/连接 epoch 已变更的陈旧项，只对仍匹配的活跃请求按登记 nonce 安全中止。 |
| `has_work`、`step_with_batch_queue`、`step` | 空闲与执行路径巡检 | 在空闲可运行判断及异步、同步 step 入口统一调用 `_lwd_check_up_progress`，使无新流量时也能触发 UP 与执行超时收容。 |
| `_lwd_control_io_tick` | 非 step 依赖心跳 | 控制面 IO 线程按 hello 间隔节流，编码心跳并用 `send_async(..., liveness=True)` 发给所有注册 peer，队列满只记录不阻塞或移除 peer。 |
| `_lwd_retire_finished_outputs` | 完成请求资源清理 | 完成请求无论来自 finished_requests 还是带 finish_reason 的输出，都先取消协商 Timer、清 deadline、prompt 偏移和 UP 进度，再退休账本。 |
| `_lwd_drain_irecv_completions`：`refill_done` | refill 完成回报 | 按新的五元组解析连接、请求、nonce、epoch，丢弃跨连接和旧 epoch 回报，并安全转交调度器 `lwd_refill_done`。 |
| `_lwd_drain_irecv_completions`：`op_error` | 数据面操作错误分派 | 识别新的六元组 op_error，丢弃跨连接和非法通道项，再把连接、通道、seqno、owner epoch 与错误交 `_lwd_handle_op_error`。 |
| `_lwd_drain_irecv_completions`：link_error、error 与畸形项 | 异步回报故障隔离 | 对 link_error 校验连接和 owner epoch 后只退休该 epoch 请求而不永久标坏连接，对当前连接有效 error 仍走 `_lwd_fail_connection`，其他跨连接、旧 epoch 或未知项记录后丢弃。 |
| `_lwd_drain_irecv_completions`：早收完成项 | 到达水位代际校验 | 按三元组取得完成 key、到达行数和 owner epoch，验证 key 长度、连接归属和当前 epoch 后才调用 `_lwd_note_arrived` 并把 key 纳入水位推进。 |
| `_lwd_c2e_connection` | C2E 连接归属 | 从 C2E 请求在职或已退休路由解析唯一连接，缺失或不唯一时返回 None，供 DOWN 错误匹配同连接 pending C2E。 |
| `_lwd_handle_op_error`：epoch 与 UP 通道 | 操作错误代际隔离 | 忽略非当前 epoch 错误，对当前 UP 错误仅筛选同 epoch 的 pending 请求逐个安全中止，随后完成该序号释放占位。 |
| `_lwd_handle_op_error`：DOWN 记录与定位 | DOWN 错误收容 | 将出错 DOWN seqno 记入有界历史，优先用已存元数据、否则用同连接 pending C2E 还原通知和查找 peer，以确定目标。 |
| `_lwd_handle_op_error`：DOWN 即时收容 | DOWN 错误收容 | 通知与 peer 可用时清除该 DOWN 元数据及时间，按 owner epoch 安全中止通知请求，并从 pending_c2e 移除对应批次。 |
| `_lwd_handle_op_error`：DOWN 延迟错误 | DOWN 延迟错误收容 | 通知或 peer 暂不可用时以 `(connection,seqno,epoch)` 保存错误并限 256 条，待 `post_step` 登记该 DOWN 元数据后再兑现，避免丢失或错发失败 C2E。 |
| `_lwd_abort_down_notify` | DOWN 错误请求中止 | 将通知中的边侧请求 id 规范化，只处理请求 epoch 与 owner epoch 匹配的请求并按对齐 nonce（缺省0）安全中止。 |
| `_lwd_retire_connection_requests`：epoch 过滤与取消 waiter | 按代际退休请求 | 接收可选 epoch 并默认当前 epoch，先取消该连接该代际协商等待器，再只选连接匹配且 request_epochs 等于该 epoch 的未退休请求。 |
| `_lwd_retire_connection_requests`：逐请求清理 | 退休容错与迟到 ADD 防护 | 对选中请求清 deadline、prompt 偏移和 UP 进度，独立尝试发 ERROR 且失败仍继续，为未入调度器请求登记迟到 ADD 墓碑，再保留 prompt 退休账本并排队中止。 |
| `_lwd_note_arrived`：UP 进度刷新 | UP 传输进度 | 仅在实际提高接收水位后比较已到行数与 prompt 长度，未收完就刷新 UP 进度时间，收完则移除进度标记。 |
| `post_step`：C2E 元数据缓存与淘汰 | DOWN 元数据追踪 | 对带非负 down_seqno 且归属唯一 peer 的批次按连接和 seqno 保存还原后的边侧请求 id、C2E 元数据及时间，并淘汰超过 300 秒或每连接超过 4096 条的旧记录。 |
| `post_step`：延迟 DOWN 错误兑现 | DOWN 延迟错误收容 | 发送 C2E 前消费匹配连接与 seqno 的延迟错误，旧 epoch 项只删除记录，当前 epoch 项清元数据和时间、按该 epoch 中止请求、计入收容并跳过原 C2E。 |
| `post_step`：C2E 发送、异常隔离与退休清理 | C2E 发送收容 | 在逐 C2E 的 try 中完成归属解析、元数据登记和单次入队，任一失败只对当前批安全中止并计入收容，仅入队成功才收集完成请求 id，finally 必清空 pending_c2e，最后为完成和已收容请求清墓碑。 |


### vllm/v1/lwd_control/control_edge_scheduler/lwd_edge_engine.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| 导入、常量与 `_LwdEdgeRequestProgress` | 进度跟踪与恢复接线 | 引入数据面、PING/PONG、seqno 消息、恢复器及共享执行/对端进度常量，新增默认 30 秒 DOWN 流期限及记录更新时刻、首 DOWN 绝对期限、是否已开始 DOWN 的进度数据类，并移除旧固定重试常量。 |
| `__init__`：连接所有权与进度字段 | epoch、UP 元数据与请求进度 | 初始化 PING 序号、每连接 epoch、按连接和 UP seqno 保存的 RangeNotify 元数据、请求进度和最近扫描时间，为 DOWN 恢复、归属校验和超时提供状态。 |
| `__init__`：DOWN 流超时 | 请求期限配置 | 只在实例上保存 `down_stream_idle_timeout_s`（无 host 配置时回退 120 秒），执行预算直接使用网关共享常量而不再复制为实例字段。 |
| `__init__`：`_lwd_down_recovery` | DOWN seqno 缺口恢复 | 用 lwd_down 通道创建恢复器，注入 DOWN 查询、强制丢弃、重置回调和 gap/query 超时，驱动缺失 C2E 的区间恢复。 |
| `__init__`：`lwd_on_tokens`、`lwd_has_pending` | DOWN 进度与可唤醒性 | 把每输出 token 回调接到下行进度刷新，并把恢复器 pending 纳入 has_pending，使恢复等待期间引擎保持可唤醒。 |
| `__init__`：心跳接线与待应用裁决字段 | 心跳线程安全交付 | 给心跳监视器注入 PING 探测回调，并改为保存锁保护的待应用裁决、待回收路由、已应用 generation 等，而非在订阅中直接写调度器。 |
| `shutdown` | 组件收尾 | 关闭 DOWN 恢复器和心跳监视器，停止 watchdog/心跳扫描线程并清理恢复状态。 |
| `_lwd_enqueue_heartbeat_verdict` | 心跳裁决入队 | 锁内丢弃不高于已应用或待应用 generation 的旧裁决，把新裁决的 failed_routes 累积进待回收集合并覆盖待应用槽，再投递 WAKEUP，队列满时靠后续 step 拉取不丢状态。 |
| `_lwd_apply_heartbeat_verdict` | 裁决在引擎线程应用 | 只在引擎线程按单调 generation 消费最新裁决与累计待回收路由，依次更新静默路由、silent_clouds、回收新失败连接，并逐项隔离异常。 |
| `_lwd_retire_failed_routes` | 失败路由一次性回收 | 对已回收集合中本轮新增的 failed_routes 调用连接重置，并更新已回收集合，避免同一失败裁决重复重置。 |
| `_lwd_send_ping` | 心跳主动探测 | 递增全局 PING 编号，通过控制面 liveness 队列向目标对端发送 LwdPing，对端未采纳或控制面未就绪时直接返回。 |
| `_lwd_send_seqno_query` | DOWN 缺口查询发送 | 为连接构造带 epoch 和 `[start,end)` 的 DOWN 查询并非阻塞送入 send_async，peer 缺失或队列满抛错交恢复器转强制丢弃。 |
| `_lwd_schedule_seqno_discard` | 强制丢弃调度 | 把连接、discard_seqnos、epoch、区间、原因作为 WAKEUP 投入引擎输入队列，让恢复器不直接修改调度器状态。 |
| `_lwd_reset_connection` | 连接 epoch 退役触发 | 记录错误并调用云端重启钩子，递增连接 epoch，再把携带旧 epoch 的 retire_connection WAKEUP 入队，以隔离旧在途与新请求。 |
| `_lwd_handle_seqno_query` | UP 缺口查询应答 | 校验查询属于本连接 UP、当前 epoch、起止合法且跨度不超上限，从已发送 RangeNotify 账本逐 seqno 给出 metadata/not_found 并携带原 range_items 异步回送，作为 Cloud 检查 prompt 连续性的依据。 |
| `_lwd_handle_seqno_response` | DOWN 元数据响应接收 | 仅接受 DOWN 方向且 epoch、phase、区间和 next_seqno 与当前查询完全一致的响应，然后在引擎线程执行区间提交。 |
| `_lwd_discard_seqnos`：原子提交与 owner 安全门 | DOWN 区间提交/完整性保护 | `discard_range` 原子提交取得真正缺失项与 ready 通知；若任一被丢弃 seqno 非 metadata 则判 owner 未知，记录后退役当前 epoch 连接（重置调度失败则直接退休请求），且不跳过数据面以防产生无法归属的部分输出。 |
| `_lwd_discard_seqnos`：跳过与按 nonce 终止 | DOWN 缺口清理 | 对 owner 已知的丢弃 seqno 调数据面 skip_seqno，再按响应对齐的请求 id 与 nonce 仅选择仍存活且 nonce 一致的请求 `_lwd_abort_with_outputs`，并记录区间丢弃、重新排队恢复器交还的 ready C2eNotify、投递无参 WAKEUP。 |
| `_lwd_discard_seqnos`：异常兜底 | 清理失败隔离 | 跳过、终止或排队通知异常时记录堆栈，并在 epoch 仍当前时尝试退役连接，防止半完成恢复状态继续被使用。 |
| `_lwd_first_down_deadline` | 首 DOWN 绝对期限 | 按当前时刻、请求 max_tokens、基础执行预算和每 token 预算计算首 DOWN 绝对期限，max_tokens 缺失或为零时只保留基础预算。 |
| `_lwd_note_down_progress` | DOWN 活跃刷新 | 每投递 token 时更新 updated_at 并标 down_started，已有首 DOWN 期限则保留，新记录才现场计算，避免健康 decode 被误判。 |
| `_lwd_queue_down_notify` | DOWN 通知入队与进度初值 | 对仍存在且 nonce（如提供）匹配的请求刷新更新时间和首 DOWN 期限并标 DOWN 已开始，再把通知追加到 unembed_notify_queue。 |
| `_lwd_abort_with_outputs` | 请求终止与客户端收尾 | 先调用 abort_requests 本地终止并发送 AbortNotify 路由，再按 client_index 分组 `_send_abort_outputs_to_client` 显式终结受影响客户端请求。 |
| `_lwd_retire_connection` | 按 epoch 清理连接状态 | 找连接匹配且 link_epoch 等于退休 epoch 的请求做 `_lwd_abort_with_outputs`，清除队列中该连接通知和 UP Range 账本，并 reset 恢复器使流换 epoch、seqno 归零且清缓存。 |
| `_lwd_dispatch_message`：LwdPong | PING 应答处理 | 收到 Pong 即调用心跳 note_activity 刷新该连接活性，使其作为恢复的有效新帧证据。 |
| `_lwd_dispatch_message`：seqno 查询/响应 | 恢复消息路由 | 对两类 seqno 恢复消息先记心跳活动，再携带 connection_id 投递 WAKEUP，交引擎线程分别执行 UP 查询应答或 DOWN 响应提交，避免 IO 线程改调度状态。 |
| `_lwd_dispatch_message`：C2eNotify.down_seqno | DOWN 控制消息保序 | 对非负 down_seqno 先交 DOWN 恢复器 accept，只将连续可执行的 C2eNotify 交 `_lwd_queue_down_notify`，负 seqno 保持直接入队，最后投递 WAKEUP。 |
| `_lwd_send_to_cloud`：单次非阻塞发送与异常隔离 | 控制发送失败隔离 | 移除固定次数/退避睡眠重试，改为单次 `_lwd_send`，未采纳、满队、未注册及一般发送异常都记录并转 `_lwd_control_send_failed` 返回失败，不再阻塞共享引擎。 |
| `_lwd_send_to_cloud`：Range 成功后的账本与进度 | UP 元数据留存与进度 | 仅在 RangeNotify 发送成功后记录含时间的原通知，用 items 初始化/刷新请求 updated_at、保留既有首 DOWN 期限与 down_started，并累计 RANGE_SENT。 |
| `_lwd_send_to_cloud`：UP 元数据淘汰 | 恢复账本上界 | 发送成功后清超过 300 秒的 RangeNotify 元数据，账本超 4096 项时淘汰最早 seqno 并记录容量错误，避免长期运行无界占用。 |
| `_lwd_control_send_failed` | 未公告 Range 的失败收口 | 对失败的 LwdRangeNotify 构造带连接、seqno、请求列表的 `LwdTransferFailedError` 交任务级收容中止对应请求并阻止登记/发送其 EMBED，其他控制消息返回 False 由调用方处理。 |
| `_lwd_admit_and_notify` | 公告失败的准入撤销 | `_lwd_notify_request` 失败时先撤销探针状态和调度器准入记录再返回 False，使调用方可本地终结且不误发 AbortNotify，成功则返回 True 继续原生入队。 |
| `_handle_client_request`：heartbeat_verdict 与恢复命令 | 引擎线程串行执行 | 在 WAKEUP 分支识别 heartbeat_verdict 及 discard_seqnos、retire_connection、seqno request/response 元组并分派到引擎方法，保证心跳、丢弃、退役与调度共享单写者。 |
| `_lwd_add_request_after_probe` | RequestNotify 失败后的本地终结 | 公告失败时仅在 speculative、无前缀控制或请求不再 waiting 时把请求加入原生调度器一次，再 `_lwd_abort_internally`，使已撤销路由的未接纳请求不残留也不误通知云端。 |
| `_lwd_check_request_progress`、`step`、`step_with_batch_queue` | 请求进度看门狗 | 两个 step 前应用待处理心跳裁决并至多每秒巡检：清掉已不存在的请求，已开始 DOWN 按 updated_at 超流空闲、尚未 DOWN 超首 DOWN 绝对期限时只 `_lwd_abort_with_outputs` 该请求并记录阶段。 |
| `_lwd_contain_transfer_failure` | 失败批次的客户端终态 | abort_requests 前快照受影响请求对象，abort 后逐个按 client_index 发 abort 输出，使 Range/数据面失败后引擎继续服务且客户端不悬挂。 |
| `_lwd_notify_request` | RequestNotify 结果与 epoch 归属 | 发送前把请求 lwd_link_epoch 记为目标连接当前 epoch，并向上返回 `_lwd_send_to_cloud` 的布尔结果，供准入回滚且防止旧 epoch 回收命中新路由同 id 请求。 |
| `_lwd_finish_request` | 完成请求进度清理 | 请求结束回调中移除其进度记录并继续清探针链，避免完成请求在进度表积累或被 watchdog 误判。 |


### vllm/v1/lwd_control/control_edge_scheduler/lwd_heartbeat.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdHeartbeatVerdict`：`failed_routes`、`generation` | 裁决快照语义 | 在 silent_routes、silent_clouds 外新增 failed_routes 与 generation，使阻断集与确认失败集分离，并携带单调版本供引擎去重。 |
| `LwdHeartbeatMonitor.__init__`：状态字段、probe 与后台线程 | 心跳状态机 | 新增可选 probe、suspect、misses、last_ping、恢复首次时间/计数、generation、停止事件及守护线程，使巡检脱离引擎线程。 |
| `close` | 后台线程收尾 | 设置停止事件结束等待中的扫描线程，不阻塞调用方或等待 join。 |
| `_blocked_locked`、`_silent_clouds_locked` | 阻断语义统一 | 以 suspect 与 silent 并集作为当前阻断路由，且仅当云端全部已采纳 DP 路由均阻断时才进入 silent_clouds。 |
| `_emit` | 版本化裁决发布 | 发布前递增 generation，构造阻断集、确认 silent 集及按阻断集汇总的 silent_clouds 不可变裁决，锁外逐个回调并隔离订阅者异常。 |
| `note_activity`：活动与 boot_id 记账 | 活动证据记录 | 心跳刷新 hello_last 并保存 boot_id，业务帧刷新 business_last，共同构成最后活动时间，仅已有旧 boot_id 且不同才算重启。 |
| `note_activity`：suspect/silent 的双帧保持 | 恢复迟滞 | 对 suspect 或 silent 连接累计恢复帧数和首帧时间，至少两帧且相隔不短于 2 秒才清除阻断并发布恢复裁决和日志。 |
| `note_activity`：boot_id 变化 | 对端重启裁决 | 已有旧 boot_id 且与本次不同即清 suspect/恢复计数、直接入 silent、发布裁决并记录、通知云端重启，最终不会被同帧恢复条件抵消。 |
| `_run`、`sweep`：进入 suspect 与 PING | 超时检测与主动探测 | 后台按周期将静默超时且未 silent 的连接入 suspect 并重置计数，按 last_ping 限速递增 misses，在前两次未响应时收集 PING 并在锁外调用 probe 且隔离异常。 |
| `sweep`：第三次转 silent 与 teardown | 失败升级 | 同一连接 misses 达 3 时从 suspect 移入 silent 并记录 teardown，先发布裁决，再按 teardown_on_silent 通知云端重启并传入空闲秒数和 PING 原因。 |
| `forget` | 连接移除后的状态清理 | 删除已采纳标记、心跳/业务时间、boot_id、silent 及新增 suspect、misses、last_ping、恢复计数后发布新裁决，避免重连继承旧探测进度。 |
| `frozen_silent_routes`、`silent_routes`、`is_alive` | 阻断查询接口 | 冻结与实时视图都返回 suspect 或 silent 的阻断集，实时视图仍并入新鲜超时集合，使 is_alive、准入与 AbortNotify 跳过使用同一口径。 |

### vllm/v1/lwd_control/lwd_comm/lwd_control_plane.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| 导入及 `LwdControlPlane.__init__` 新状态 | 有界异步队列与优先发送状态 | 新增最大长度 send_queue_max 的线程安全异步待发队列、每 peer 独立活性优先 FIFO、溢出计数和 liveness tick，为业务与保活流量分流。 |
| `send_async` | 跨线程有界投递 | 用 put_nowait 将 peer、payload、liveness 标志放入共享有界队列并立即返回是否成功，满队返回 False 不阻塞不抛异常，ZMQ 仍只由 IO 线程操作。 |
| `set_liveness_tick`、`_io_loop` | IO 线程活性钩子 | 保存可选 liveness 回调并在每轮 poll 后按异步队列、原出站、入站、pending、on_tick 的顺序处理，最后调用 tick 维护活性。 |
| `_io_loop`：优先排空异步队列 | 异步队列优先 | 每轮 poll 后先排空跨线程异步队列，再排原有 inproc 出站，使引擎刚提交的控制消息本轮即可进入发送路径。 |
| `_drain_async_outbound` | 异步队列分发到 peer FIFO | 逐项取出并按 liveness 选入优先或普通 FIFO，目标 FIFO 已达上限就记录溢出丢弃并跳过，否则追加到对应队列。 |
| `_drain_outbound`：接收共享 inproc 队列 | 消除跨 peer 队头阻塞 | 不再因任一 peer FIFO 满停止读取共享 outbound，而是持续取到空，对满目标只丢弃新项并继续，使其他 peer 与入站不被慢 peer 堵住。 |
| `_drain_outbound`：冲刷顺序与独立重试 | 活性优先与公平性 | 每轮先排空所有 peer 的优先 FIFO 再处理普通 FIFO，两者只失败当前 peer 时保留其剩余项并继续其他 peer，成功逐项左移并清空后释放状态。 |
| `_note_overflow_drop` | 有界丢弃可观测性 | 按 peer 累计溢出次数，仅首次及之后每 1024 次记录 warning 并区分 liveness/business，只丢新项不停止 IO 线程。 |
| `_unregister_peer` | 对端移除清理 | 额外清理该 peer 的 `_priority_held`、溢出计数及既有 held/held_since，避免重连复用身份时残留队列和计数。 |

### vllm/v1/lwd_control/lwd_comm/lwd_seqno_recovery.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| 模块常量与 `_LwdRecoveryPhase` | 状态机界限 | 定义最大控制缺口 256、强制丢弃调度最多失败 5 次与 0.5～4 秒指数退避，并定义 GAP_WAIT、QUERYING、DISCARD_RETRY 三阶段。 |
| `_LwdControlStream` | 每连接恢复状态 | 定义每连接 epoch、next_seqno、按 seqno 的 pending、查询起止/deadline、阶段和失败计数，使重排、查询与丢弃状态集中且可 reset。 |
| `LwdDiscardResult` | 区间提交结果 | 用 frozen 数据类返回本次原子提交真正缺失而丢弃的 seqno 列表和可立即交付的已缓冲通知，使引擎区分数据面 skip 与后续控制放行。 |
| `LwdSeqnoRecovery.__init__` | 后台恢复器接线 | 保存 channel、查询/丢弃/重置回调和超时/容量参数，初始化每连接流表与条件变量并启动守护看门狗线程。 |
| `pending` | 待恢复状态查询 | 在条件变量保护下只要任一连接流 pending 非空就返回 True，供引擎 has_pending 保持事件循环活跃直至乱序控制处理完。 |
| `accept`：重复旧序号与连续交付 | 控制帧重排交付 | 忽略小于水位的旧帧，等于水位时交付并递增，同时把 pending 中连续后续帧按序弹出返回，绝不提前执行仍含缺口的未来批次。 |
| `accept`：未来序号缓存与缺口范围 | 乱序缓存和查询区间 | 对超过水位且缺口不超 256 的未来帧按 setdefault 缓存；首次乱序把 query_start/end 设为当前水位到该序号并进入 GAP_WAIT，此后只把终点收缩到更小 pending 序号。 |
| `accept`：间隙与 pending 上限 | 恢复流过载重置 | 序号跳变超过 256 时拒绝缓存，或 pending 超过 max_pending 时通过 `_reset_async` 调连接重置回调，使失控序号空间进入连接级恢复而不是无界占用。 |
| `valid_response` | 迟到响应校验 | 仅当流存在、响应 epoch 当前、处于 QUERYING、区间完全匹配且 next_seqno 仍等于 query_start 时返回 True，拒绝旧 epoch、超时或已被进展替代的响应。 |
| `discard_range`：原子提交 | 区间强制丢弃 | 仅接受存在流、epoch 匹配、start 等于当前水位且 end 大于 start 的请求，锁内把缺失序号记 discarded、已缓存帧放 ready、连续弹出 end 后 pending 推进水位，并重新布防后返回结果。 |
| `discard_range`：跨度与无效请求 | 区间提交防护 | 区间长度超 256 时通过重置回调触发连接恢复，epoch 不符、start 不当前、end 不大于 start 或无流时直接返回空结果且不改状态。 |
| `next_expected`、`response_epoch`、`reset` | 查询与连接内重置 | 查询方法锁内返回或按需创建 next_seqno/epoch，reset 递增 epoch、水位归零、清 pending/查询字段、回 GAP_WAIT 并清失败计数，使旧 epoch 响应和缓存失效。 |
| `forget` | 连接生命周期移除 | 锁内直接弹出整个流并唤醒等待者，且不像 reset 一样递增 epoch，使移除后重建的连接从 epoch0/seqno0 全新启动。 |
| `_rearm_locked` | 进展后重新布防 | 连续交付或区间提交后清查询/deadline/失败计数并回 GAP_WAIT，若仍有 pending 则以当前水位与最小 pending 为新区间重新按 gap 超时定时，并唤醒看门狗。 |
| `_reset_async` | 重置回调隔离 | 锁外调用注入的重置回调并记录异常而不向 accept/discard/watchdog 传播，避免恢复回调失败杀死控制线程。 |
| `_force_discard` | 强制丢弃调度与退避 | 锁外调用丢弃回调，成功匹配时进入无 deadline 的 DISCARD_RETRY 等引擎提交；异常时累计失败，达 5 次异步 reset，否则按指数退避（封顶4s）重试。 |
| `_watchdog`：阶段推进与超时动作 | 看门狗状态转移 | 条件变量最多等 0.5 秒并按最近 deadline 唤醒，GAP_WAIT 到期转 QUERYING 并查询、QUERYING 到期转强制丢弃、DISCARD_RETRY 到期重发，所有动作收集后锁外执行。 |
| `_watchdog`：查询发送失败与强制丢弃 | 查询失败降级 | 查询发送异常时记录并立即以发送失败原因强制丢弃，丢弃动作记录 epoch、区间、原因并调用 `_force_discard`，使对端不可达/队列满无需等查询超时。 |
| `close` | 恢复器线程收尾 | 条件变量下设置停止、清空全部流并 notify_all 唤醒看门狗退出，使引擎关闭后不保留恢复状态。 |


### vllm/v1/lwd_control/lwd_comm/lwd_messages.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdRangeNotify.owner_epoch` | Range 宣告的连接代际 | 为 Range 新增默认 0 的 owner_epoch，携带拥有该宣告及 UP 接收的引擎连接 epoch，使云端能过滤旧代 Range 并校验请求归属。 |
| `LwdSeqnoDiscardRequest` | 控制序号缺口元数据查询 | 新增可双向发送的查询消息，携带通道、缺失区间 `[start,end)` 和恢复 epoch，用于向对端请求区间内缺失批次的元数据。 |
| `LwdSeqnoDiscardItem` | 单个序号的恢复元数据 | 新增单序号恢复项，携带 seqno、状态、请求/代际列表、DOWN 隐藏元素数或 UP Range 项，使接收端区分 discarded、metadata、not_found。 |
| `LwdSeqnoDiscardResponse` | 缺口元数据应答 | 新增可双向发送的响应，以匹配请求的通道、区间、恢复 epoch 和逐序号项回答查询，约定省略序号为未知供恢复器校验是否属当前未决查询。 |
| `LwdPing`、`LwdPong` | 控制面双向探活 | 新增携带 probe_id 的 Ping/Pong，边端发起探活、云端回显同编号 Pong、边端把 Pong 记为活动，以确认控制通道仍服务。 |
| `LwdEdgeToCloudMessage`、`LwdCloudToEdgeMessage` | 新报文联合类型注册 | 将查询请求/响应及相应 Ping/Pong 加入双向联合消息类型，使两端 msgspec 解码器识别这些新报文。 |
| `lwd_encode_message` | 响应内嵌 Range 扩展编码 | 为查询响应增加嵌套编码分支，把内嵌 Range 项的类型化扩展按允许字段筛成线格式映射，使恢复响应能回传 `has_mrope` 等扩展而不触发布局不匹配。 |
| `_lwd_decode_range_item_extras`、两个解码入口 | Range 扩展统一解码 | 抽出扩展解码助手并在两个方向解码入口调用，使 RangeNotify 和查询响应中每个 Range 项的原始扩展映射都还原为 `LwdExtra` 或清空，不保留原始载荷引用。 |

### vllm/v1/lwd_control/control_cloud_scheduler/lwd_cloud_ledger.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `__init__`：`request_epochs` | 请求连接代际归属 | 新增按请求保存 RequestNotify 入账时的连接 epoch，供 Range、DOWN、操作错误校验及重置/清退限定受影响请求。 |
| `__init__`：`negotiated_generations` | prefix 协商完成记录 | 新增按请求保存首个有效 Range 的 `(prefix_nonce,owner_epoch)`（包括 ADD 前已接受 Range），用于识别协商已完成并校验后续状态同代。 |
| `reset_connection` | 连接序号状态重置 | 在新对端化身接纳前按完成路径结清该连接仍挂起的序号并清空 pending/latest 序号，使相关请求的序号引用释放且旧连接索引不被继承。 |
| `clear_retired` | 退休请求状态清理 | 退休请求墓碑最终清除时同步删除其连接 epoch 与协商完成记录，避免已退休 ID 的旧归属或协商状态残留。 |

### vllm/v1/lwd_control/control_edge_scheduler/lwd_edge_scheduler.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `lwd_edge_notify_range` | 普通 Range 的代际标注 | 发普通预填 RangeNotify 时取该批首个请求的 `lwd_link_epoch`（缺省0）填入 owner_epoch，使 Cloud 能把整批宣告和 UP 接收校验到请求记录的连接代际。 |
| `_lwd_dispatch_refill` | 补算 Range 的代际标注 | 派发排队 refill 通知时把请求 lwd_link_epoch（缺省0）写入 owner_epoch，使补算宣告也按同一请求 epoch 校验。 |

### vllm/v1/lwd_control/control_scheduler/lwd_base_engine.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_LwdEngineListener.on_message` | 控制消息异常隔离 | 把 `_lwd_on_payload` 异常改为记录并丢弃该无效或不支持载荷，不再 `_lwd_fail`，从而保持共享引擎/控制 IO 线程存活并把请求级失败留给业务处理器隔离。 |

### vllm/v1/lwd_control/lwd_dynamic_membership/lwd_cloud_adapter.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdCloudEngineAdapter.remove_connection` 调用遗忘钩子 | 动态连接移除的引擎状态清理 | 删除运行时连接、队列和路由后调用引擎遗忘钩子，并传入连接 ID 与仅匹配该 edge 请求的归属判断，清除旧会话恢复流、代际、DOWN 元数据、错误与归属请求相关进度，防止同 key 新会话继承。 |

### vllm/v1/lwd_control/lwd_dynamic_membership/lwd_edge_runtime.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdEdgeRuntimeAdapter.finish_release` | 动态连接释放后的状态清除 | 在释放收尾删除该连接 epoch 与 Range 元数据并遗忘 DOWN 恢复流，使同名连接重接入时从空状态重新开始。 |

### vllm/v1/lwd_control/lwd_dynamic_membership/lwd_discovery.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdCloudScanner.scan_once` | 空目标发现短路 | 计算结果为空时直接返回空元组，避免以零工作线程构造线程池失败，同时不发起扫描探测。 |


### 附：本轮精简重构涉及的原有文件（提交 `2af11a2072`）

### vllm/v1/lwd_control/lwd_comm/lwd_prefix.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LWD_REQUEST_EXECUTION_TIMEOUT_S`、`LWD_REQUEST_EXECUTION_PER_TOKEN_S` | 请求执行预算统一定义 | 把原有仅以 gateway usage 命名的 600 秒预算改为通用请求执行常量并补上每输出 token 1 秒常量，使 gateway、Cloud deadline 与 Edge 回退共用同一套定义。 |

### vllm/v1/lwd_control/control_cloud_scheduler/lwd_cloud_control.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| 执行超时常量导入及 `execution_timeout` 默认值 | 请求执行预算复用 | 改为引用通用的 `LWD_REQUEST_EXECUTION_TIMEOUT_S`，使 admission/usage 等待与执行期限仍使用同一 600 秒预算而不保留按 gateway 用途命名的别名。 |

### vllm/v1/lwd_control/control_cloud_scheduler/lwd_gateway_control.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_parse_usage_execution_timeout` 的默认值与导入 | 请求执行预算复用 | 缺省 header 时返回通用的 `LWD_REQUEST_EXECUTION_TIMEOUT_S`，避免 gateway 和引擎各自维护一份 600 秒默认值。 |

### vllm/v1/lwd_control/control_edge_scheduler/lwd_gateway_client.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_usage_execution_timeout_ms` 的预算计算与导入 | 请求执行预算复用 | 用通用基础常量加 `max_tokens × LWD_REQUEST_EXECUTION_PER_TOKEN_S` 计算并上报毫秒预算，使 gateway 的 header 与 Cloud/Edge 执行时限来自同一公式。 |

## 二、vllm-ascend

Ascend 的功能修改集中在三个 worker/host-staging 文件，最终历史按“owner epoch 与发送收容”“报告与 staging 资源有界”拆成两个功能提交，跨会话复位包含在前者中；下表按文件列出全部净功能块，`所属功能`列给出其归属。

### vllm_ascend/worker/lwd_cloud_model/lwd_cloud_worker.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_LWD_EARLY_RECV_MAX_PENDING_HINTS`、`_LWD_EARLY_RECV_MAX_PENDING_REPORTS`、`_early_recv_report_flushing` | 队列容量与背压 | 将单连接待提交 hint 上限定为 256、全局待发及刷写中报告上限定为 1024，并新增 flushing 列表使锁外正在写 MQ 的报告仍占用额度。 |
| `_lwd_down_send_futures`、`_lwd_down_send_retiring` | DOWN 异步发送跟踪 | 新增按连接/序号保存活跃 DOWN future 的映射和携带旧 owner epoch 的 retiring 列表，用于异步收割结果并在序号重置后保留旧发送至完成。 |
| `_early_recv_terminal_reported`、`_early_recv_terminal_io_errors`、`_early_recv_reset_failure_locked` | 终态去重与会话复位 | 新增已上报终态和终态写异常集合，并在会话重置、owner epoch 切换或连接移除时统一清除失败隔离及这两个集合以重新开放上报。 |
| `_early_recv_retire_seqnos`、`_early_recv_discarded`、`_lwd_owner_epochs`、`_lwd_op_owner_epochs` | owner epoch 与废弃序号状态 | 新增连接级/单操作级 owner epoch 记录及按操作键保存废弃 epoch 的墓碑、待排空序号，用来区分复用 seqno 并驱动延迟回收。 |
| `lwd_set_connection_owner_epoch`、`_lwd_op_owner_epoch` | owner epoch 切换入口 | 提供新 owner 流入口并在 epoch 未变化时直接返回，切换时保存当前 epoch、DOWN 序号归零，并新增按操作键查询 epoch 且回退连接当前值或 0 的助手。 |
| `lwd_set_connection_owner_epoch`：DOWN 在途迁移 | 旧 epoch DOWN 收容 | 把该连接活跃 DOWN future 从当前映射移入 retiring 并保存各自操作 epoch，避免新 epoch 从零重编号后旧完成结果与新序号冲突。 |
| `lwd_set_connection_owner_epoch`：丢弃、失败复位与水位 | 新会话隔离与水位复位 | 已接入 early recv 时逻辑丢弃旧账本、复位该连接失败与终态状态，锁外只清该连接 UP 水位，并把复位失败向上传播以拒绝水位未复位的新会话。 |
| `_early_recv_drop_locked` | 会话失效清理 | 清空待提示和待报告之外同步清 `flushing` 中属于该连接的报告，防止旧报告继续占额或写入替换会话的 done MQ。 |
| `lwd_remove_runtime_connection`：epoch、终态与水位清理 | 动态连接移除清理 | 删除连接级及全部操作级 epoch、复位失败与终态标记，并在锁外调 `reset_irecv_watermark` 清该连接 UP 水位，避免旧归属泄漏。 |
| `lwd_reset_peer_connection` | 对端 reset 恢复上报 | 在已接受对端会话重置边界改用统一 failure reset 助手，一并清终态去重和写异常标记，使新会话能独立上报。 |
| `_early_recv_drain_retiring`、`_early_recv_drain_seqno_retiring`：屏障与轮询 | 操作级延迟回收 | 连接级 retiring 排空末尾调用按序号排空，跳过仍被预留的提交，把活跃目标 future 移入 retiring 并对 future 在锁内以 `staged_done(fail_closed=True)` 轮询直到事件完成，无 future 视为可废弃，异常保留重试。 |
| `_early_recv_drain_seqno_retiring`：释放与废弃 | 废弃批次资源释放 | 对设备事件已完成 future 释放张量并调用 `stager.abandon` 回滚该序号主机计划/分配，只在成功后清 retiring 项和待排空标记，失败留待下次重试。 |
| `_lwd_route_early_recv_error` | UP 错误分级路由 | 错误路由增加可选 owner epoch 透传，把链路异常交带 epoch 的链路处理，把 seqno 非负的非链路异常交单序号 UP 收容，只有无有效序号时才永久隔离连接。 |
| `_early_recv_overflow_victim_locked` | 报告溢出驱逐选择 | 统计未永久失败连接在待发与刷写中的报告积压，选积压最多者并优先非当前上报方作为驱逐对象，同时返回其首个排队报告序号。 |
| `_lwd_queue_reports`：整组原子准入 | 有界报告队列准入 | 持锁时把已失败/正在丢弃作为短路，按待发加刷写总量检查整组报告能否容纳，只有全部可容纳才原子移出对应 future、更新交付序号并入队并返回旧积压量。 |
| `_lwd_queue_reports`：溢出驱逐与重试 | 报告溢出隔离 | 无法整组入队时构造 BufferError 并选积压最多的其他未失败连接永久隔离以腾额后重试，无对象或当前方自身最大则直接隔离当前方并返回失败。 |
| `_lwd_link_error_early_recv` | 链路故障 epoch 归属 | 链路异常依次从参数、UP 操作记录、DOWN 操作记录和连接当前值解析 epoch，只在与当前 epoch 相同时丢账本，并在直接入队 link_error 载荷追加 epoch 供接收端过滤旧会话。 |
| `_lwd_contain_seqno_early_recv`：状态与墓碑清理 | UP 单序号收容 | 解析并清理该 UP 操作 epoch，写按 epoch 区分的废弃墓碑，移除同 epoch 待提交 hint 和待发报告，把序号加入待排空集合并把非预留活跃 future 移入 retiring。 |
| `_lwd_contain_seqno_early_recv`：op_error、跳过与排空 | UP 单序号封口 | 生成带连接、op_error、UP、seqno、epoch、异常的报告，仅在共享队列接收后调数据面 `skip_seqno(..., op="recv")` 封口，记录收容并触发 retiring 排空。 |
| `_lwd_contain_down_send` | DOWN 单序号收容 | 连接未永久失败时解析该发送 epoch，生成仅针对该 DOWN seqno 的 op_error 并在成功入共享队列后记录错误，不触碰 UP 接收账本。 |
| `_lwd_fail_connection_state` | 永久隔离状态抽取 | 从旧失败流程抽离连接状态切换：请求故障快照、锁内去重加入失败集合并逻辑丢弃账本、捕获记录 `abort_connection` 异常、打印失败日志，终态报告编排留给上层。 |
| `_lwd_fail_early_recv_connection`：显式栈、去重与隔离 | 终态上报编排 | 用显式 failures 栈替代递归处理连接永久失败，处理前查已上报集合跳过重复项，再调状态隔离助手并对无 done MQ 的连接直接结束。 |
| `_lwd_fail_early_recv_connection`：容量、驱逐与重试 | 终态报告有界编排 | 有 done MQ 时锁内再次去重并按待发+刷写检查共享队列，有空位则入队 `(connection,"error",seqno,repr(exc))` 并标记已报，否则驱逐积压最多的其他连接、把当前连接压栈稍后补报，无可驱逐则记录耗尽，最后排空 retiring。 |
| `start_early_irecv`：hint epoch 校验与墓碑 | UP hint 归属校验 | hint_fields 校验后比较 owner_epoch 与连接当前 epoch，不等则静默忽略；若该操作墓碑 epoch 等于 hint epoch 则忽略同代已废弃序号重复提示。 |
| `start_early_irecv`：待提交上限与 epoch 登记 | UP hint 队列背压 | 统计该连接已有待提交提示，达到 256 时以队列已满永久隔离连接并返回，未满则记录操作 epoch、加入待发字典并继续泵送。 |
| `_early_recv_pump`：提交异常路由 | UP 提交异常收容 | 预留提交阶段异常改为携带 hint 的 owner epoch 进入统一错误路由，使非链路且有序号的失败只废弃当批而不立即永久隔离整个连接。 |
| `_early_recv_pump`：提交竞态废弃 | UP 迟到 future 隔离 | 无锁提交返回后重新检查连接失败/丢弃状态和该序号 epoch 墓碑，命中则把 future 移入 retiring 并视墓碑匹配加入待排空，防止旧会话迟到 future 回到活跃账本。 |
| `_report_irecv_completions`：epoch 快照、异常与载荷 | 完成报告代际标记 | 收割前为每个 future 快照操作 epoch（缺失回退当前/0），异常按该 epoch 路由，给 refill_done 报告加连接和 epoch、给到达报告加 epoch，并在生成后清仍匹配的 op 映射。 |
| `_report_irecv_completions`：通过有界队列确认完成 | 完成报告原子提交 | 删除收割后独立改 future/水位的临界区，改由 `_lwd_queue_reports` 在整组报告获准入队的同一锁内移除 future、更新最后交付序号并返回旧积压量，拒绝则阻塞该连接且跳过日志和心跳。 |
| `_lwd_flush_pending_reports`：flushing 快照与 finally | 报告刷写配额 | 刷写前把待发列表移到 flushing，并在 finally 清空视图/归并剩余，使锁外 MQ 写期间报告继续计入全局 1024 配额，避免并发入队绕过上限。 |
| `_lwd_flush_pending_reports`：失效与失败过滤 | 报告刷写会话隔离 | 对正在丢弃但非永久失败的连接跳过其全部报告，防重置/移除后的旧终态写入新会话；继续跳过永久失败连接的非终态报告但保留其 error 终态。 |
| `_lwd_flush_pending_reports`：非阻塞入队与失败分类 | done MQ 写入失败处理 | 以 timeout=0 按连接 FIFO 探测写入，队满只暂停该连接并留在 remaining；终态入队成功清写异常标记，非超时异常对终态保留原报告、标记阻塞且仅首次记录日志后重试，对普通报告则走永久失败流程。 |
| `_lwd_flush_pending_reports`：finally 清理与 FIFO 归并 | 报告刷写顺序与清理 | 在 finally 锁内清 flushing，只保留未失败未丢弃连接的报告或永久失败仍需重试的 error 终态，再把较早未完成报告拼到并发新报告之前保持全局 FIFO。 |
| `_reap_lwd_down_sends` | DOWN future 收割 | 持锁扫描活跃 DOWN future 和带旧 epoch 的 retiring，取出已完成项连同保存/回退的操作 epoch 收集，锁外 `result()` 把链路异常送原 epoch 链路处理、其余异常送 DOWN 单序号收容。 |
| `_lwd_submit_down_send` | DOWN 发送原子登记 | 持锁分配下一 DOWN seqno 并读 owner epoch，仅对 early recv 连接登记操作 epoch、提交发送并保存 future，提交异常回滚操作映射并返回序号、epoch、异常给调用方分流。 |
| `sample_tokens`：入口收割 | 步进前 DOWN 收割 | 调 `super().sample_tokens` 前先 `_reap_lwd_down_sends`，使上一轮及更早旧 epoch 的 DOWN 完成/失败在生成新载荷前被处理。 |
| `sample_tokens`：DOWN 提交与同步异常分级 | DOWN 同步错误收容 | 改走 `_lwd_submit_down_send` 原子提交，并按返回 owner epoch 把同步异常即时区分为链路错误或普通操作错误分别处理，不再直接内联提交或让异常逃逸。 |

### vllm_ascend/worker/lwd_cloud_model/lwd_host_stage.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `_DEFAULT_HOST_STAGE_MAX_BYTES`、`_DEFAULT_HOST_STAGE_MAX_REQUEST_BYTES`、`_configured_host_stage_limits` | 主机暂存容量配置 | 新增默认实例 4 GiB、单请求 1 GiB 上限，并在构造时从 vLLM 的 host data-plane 配置读取 `host_stage_max_bytes` 与 `host_stage_max_request_bytes`，无配置时回退默认。 |
| `LwdHostStageCapacityError` | 容量超限异常 | 新增专用异常用于区分主机暂存实例/单请求容量超限与几何错误或槽位忙。 |
| `LwdHostStager.__init__` | 暂存器容量初始化 | 新增 `max_host_bytes`、`max_request_host_bytes` 参数，缺省采用配置读取值并校验正数后保存为实例上限。 |
| `_retired_hosts`、`_retire_host` | 退休缓冲延迟记账 | 新增按对象 id 保存已移除主机缓冲及剩余引用数的退休表，release 时统计仍被批次的 request_hosts 和到达计划持有的引用，零引用立即扣 `_host_bytes`，否则延后。 |
| `abandon` | 废弃接收释放引用 | 对未投递接收弹出的 arrival_plan 与 StagedBatch 分别调 `_release_plan_refs`/`_release_batch_refs`，使退休缓冲引用递减并在归零时还容量。 |
| `plan_recv_segments`：锁内容量预检 | 批次规划准入 | 持 `_lock` 在任何主机缓冲分配前调用容量预检，使整批新请求一次检查，避免部分分配后失败并用同一把锁串行化并发批次判断。 |
| `_precheck_host_capacity` | 主机暂存预算计算 | 对新请求按 `prompt_len × (hidden_size + tail 总和) × 2` 计算字节，先拒绝超单请求上限者，再累计同批去重新增字节并加现有 `_host_bytes` 拒绝超实例上限的整批，抛容量异常。 |
| `publish_received`：释放计划引用 | 发布到达时递减引用 | 弹出某 seqno 的 arrival_plan 后调用 `_release_plan_refs` 递减主机缓冲引用，使此前已 release 的请求可在最后计划元数据移除时完成延迟扣账。 |
| `release_request` | 请求释放延迟扣账 | 移除活跃路由和 refill 记录并保留逻辑释放字节数，但实际扣 `_host_bytes` 委托 `_retire_host`，使旧批次/未发布计划仍引用时容量继续计入。 |
| `release_if_drained` | 批次排空递减引用 | 确认已发布批次不再被活跃请求按对象身份持有后，移除批次元数据并调 `_release_batch_refs`，使退休缓冲最后批次引用消失时归还实例容量。 |
| `_release_batch_refs`、`_release_plan_refs`、`_release_host_ref` | 退休缓冲引用扣减 | 按批次 request_hosts 和到达计划 host 逐项 `_release_host_ref`，按对象身份核对退休记录后递减计数，只在最后引用释放时删记录并扣 hidden+tail 字节。 |

### vllm_ascend/worker/lwd_cloud_model/lwd_pre_recv.py

| 修改块（类/函数/字段） | 所属功能 | 此修改的作用 |
| --- | --- | --- |
| `LwdRecvHintFields.owner_epoch` | Hint 归属字段 | 为已校验 hint 字段命名元组新增默认 0 的 owner_epoch，兼容不带该字段的旧 hint 并在线路结构中表达归属会话。 |
| `make_recv_hint` | Hint 构造 | 新增默认 0 的 owner_epoch 关键字参数，并把整数 epoch 写入返回 hint，使发送方构造 UP 提示时附带当前归属代际。 |
| `hint_fields` | Hint 字段校验 | 在既有异常捕获范围内用 `int(hint.get("owner_epoch",0))` 解析可选字段，转换失败判无效，并新增拒绝负数 epoch。 |
| `reset_irecv_watermark` | UP 接收水位重置 | 在 `_lock` 下仅弹出指定连接的 UP 水位记录，清旧 UP 水位同时保留其 DOWN 水位和其他连接水位。 |


---

> 说明：本次纯文档提交（vllm `efe0b1c8cd`、vllm-ascend `1a1371963`）不包含运行时代码，未列入上表；usage 对账/ACK 实现及其回退提交也已从最终功能代码中移除，不在导读范围内。
