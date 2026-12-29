## Problem Statement

在 Java 应用里编排一组相互依赖的步骤（调用外部服务、执行脚本、本地计算等）时，开发者常常手写线程、`CompletableFuture` 或回调把依赖拼起来。这样做有几类痛点：

- 依赖关系散落在代码里，无法在开始执行前说明「这张图是否合法」；
- 前驱输出与后继输入的类型是否匹配只能等到运行时才发现；
- 超时、失败兜底、取消、并发控制等横切逻辑要反复手写且行为各不相同；
- 想让互不依赖的步骤并发执行、又让有依赖的步骤按序执行，需要手工管理线程与同步。

## Solution

提供一个嵌入式 Java 17 库（内存态内核），以两层模型编排并执行 DAG：

- **逻辑层（算子）**：用户实现空的 `Operator` 接口，在一个 public 方法上标 `@OpExecute` 封装节点逻辑（参数是节点输入，返回值是节点输出），在可选同签名方法上标 `@OpFallback` 提供回退。算子方法内可通过 `Contexts.current()` 获取调用方传入的 `Context`。
- **图编排层（节点 / 边 / 工作流定义）**：用户用 `Node`（唯一 ID + Operator 实例 + 可选超时）和 `Edge`（有向数据边）组成 `Dag`。`Dag` 在构建时完成全部加载期校验（结构、注解签名、参数个数、类型）并冻结，之后可被重复、并发执行。
- **执行**：调用方通过 `DagEngine` 异步执行 `Dag`（`execute` 返回 `ExecutionHandle`），获得 `ExecutionResult` 与生命周期事件；引擎负责完成驱动调度、状态机、回退、超时、快速失败、取消、监听器与上下文透传。

## User Stories

1. 作为算子作者，我希望实现一个空的 `Operator` 接口并在 public 方法上标注 `@OpExecute` 来定义节点逻辑，以便不用继承沉重的抽象基类也能接入引擎。
2. 作为算子作者，我希望 `@OpExecute` 方法的参数就是节点的输入、返回值就是节点的输出，以便用普通 Java 类型自然表达数据流。
3. 作为算子作者，我希望 `@OpFallback` 方法的参数类型列表与返回类型必须与 `@OpExecute` 完全一致（加载期校验），以便回退与主逻辑契约统一。
4. 作为算子作者，我希望一个算子类恰好有一个 `@OpExecute` 方法、至多一个 `@OpFallback` 方法，数量不对时在加载期报错，以便每个算子对应唯一入口。
5. 作为算子作者，我希望算子类中不带这两个注解的方法只是普通辅助方法、不参与 DAG，以便自由组织内部代码。
6. 作为算子作者，我希望回退方法不被当做一个节点参与调度，也不产生独立的节点开始/成功事件，以便调度语义保持简单。
7. 作为算子作者，我希望返回 `void` 的 `@OpExecute` 方法所在节点不能有出边（加载期报错），以便把「无输出」的约束尽早明确下来。
8. 作为算子作者，我希望同一个算子类可以被多个节点各自绑定 Operator 实例，以便复用逻辑。
9. 作为算子作者，我希望在算子方法体内通过 `Contexts.current()` 或 `Contexts.current(SomeContext.class)` 获取本次执行的 Context，以便不经过参数就能拿到外部入参或少量共享数据。
10. 作为图编排者，我希望用 `Node` 把唯一非空 ID 与 Operator 实例绑定起来构建节点，并可选配置节点级 `timeout`，以便控制单个节点的耗时上限。
11. 作为图编排者，我希望用 `Edge.from(a).to(b)` 表达从节点 a 到节点 b 的有向数据边，以便直观地描述 DAG 的依赖与数据流。
12. 作为图编排者，我希望边按加入 Dag 的顺序排列，并依次绑定到后继 `@OpExecute` 的第 0、1、2… 个参数，以便不需要显式端口名就能完成参数绑定。
13. 作为图编排者，我希望同一对节点之间允许重复边（只要逐位类型匹配），以便同一输出可以填多个参数位。
14. 作为图编排者，我希望用 `Dag` builder 组装节点、有序边列表和可选 `maxParallelism`，并在 `build()` 时完成全部加载校验并冻结定义，以便不合法的定义根本无法被执行。
15. 作为图编排者，我希望节点 ID 重复或为空、边引用不存在的节点、自环或成环时在加载期抛出 `DagValidationException`，以便尽早暴露结构错误。
16. 作为图编排者，我希望某个节点的入边条数与其 `@OpExecute` 参数个数不一致时在加载期报错（例如 2 个参数只配了 1 条入边），以便不用等执行时才发现。
17. 作为图编排者，我希望每条入边的前驱返回类型与后继对应参数类型不匹配时在加载期报错，以便保证边上的数据流类型安全。
18. 作为图编排者，我希望类型校验对原始类型用 `isAssignableFrom` 允许子类型、对泛型实参要求一致（如 `List<Order>` 不能接 `List<String>`），以便类型约束精确又实用。
19. 作为图编排者，我希望入度为 0 的源节点必须是零参 `@OpExecute`，以便源节点的输入边界清晰（外部入参只来自 Context）。
20. 作为图编排者，我希望 `Dag` 至少包含一个节点且每个节点绑定非空 Operator 实例，以便构建不出空图或空节点。
21. 作为图编排者，我希望校验遇到第一个违规就立即抛出 `DagValidationException`，且异常信息能定位到节点 ID / 边 / 方法，以便快速修复。
22. 作为图编排者，我希望通过校验的 `Dag` 不可变、可被并发重复执行，且各次执行状态互相隔离，以便同一份定义安全复用。
23. 作为图编排者，我希望不提供工作流输入类型或 `@WorkflowInput`，外部入参统一通过 Context 传入，以便定义模型保持简单。
24. 作为调用方，我希望通过 `DagEngine` 的 builder 配置可插拔的 `ExecutorService`（默认自建有界线程池，默认大小 = CPU 核数）与一个或多个 `ExecutionListener`，以便把引擎嵌入不同运行环境。
25. 作为调用方，我希望 `execute(dag, context)` 异步返回 `ExecutionHandle`，并且 `execute(dag)` 等价于传入 `context = null`，以便不阻塞调用线程。
26. 作为调用方，我希望通过 `ExecutionHandle` 的 `status()`、`await()`、`future()`、`cancel()` 查询状态、等待结果、接异步结果或取消执行，以便适配不同调用方式。
27. 作为调用方，我希望调度是完成驱动的：节点在所有前驱 SUCCEEDED 后立即就绪并提交执行，以便无依赖的节点并行、有依赖的节点按序。
28. 作为调用方，我希望同一次执行内同时处于 RUNNING 的节点数不超过 `Dag.maxParallelism`（未设置则不限，仍受执行器上限约束），以便控制资源占用。
29. 作为调用方，我希望每次执行由引擎生成一个执行 ID，以便日志与事件关联。
30. 作为调用方，我希望 `DagEngine` 关闭时只关闭它自建的线程池、不关闭外部传入的执行器，以便资源归属清晰。
31. 作为调用方，我希望主逻辑抛异常或超时时自动以相同实参调用一次 `@OpFallback`，以便提高执行成功率。
32. 作为调用方，我希望回退成功时节点的输出就是回退返回值并供下游继续使用、节点状态为 SUCCEEDED，以便下游对回退无感知。
33. 作为调用方，我希望主逻辑与回退各自拥有独立的 `timeout` 预算，超时则 interrupt 执行线程并把该次尝试视为失败，以便单个节点不会挂死整个执行。
34. 作为调用方，我希望未配置回退或回退也失败（异常或超时）时节点 FAILED 并触发快速失败，以便失败语义可预测。
35. 作为调用方，我希望 v1 不做自动重试（主逻辑一次 → 回退一次），以便失败行为保持简单可预测。
36. 作为调用方，我希望发生快速失败时：不再派发新节点，PENDING 节点标为 CANCELLED，RUNNING 节点收到 interrupt，执行立即变为 FAILED 且不等待运行中线程退出，迟到结果与异常被丢弃，以便不被不响应中断的节点拖死。
37. 作为调用方，我希望调用 `cancel()` 时行为与快速失败一致但终态为 CANCELLED，以便主动终止执行。
38. 作为调用方，我希望工作流状态为 `PENDING → RUNNING → SUCCEEDED | FAILED | CANCELLED`，节点状态为 `PENDING → RUNNING → SUCCEEDED | FAILED` 以及 `PENDING | RUNNING → CANCELLED`，不设 SKIPPED，以便清晰了解生命周期。
39. 作为调用方，我希望 `ExecutionResult` 提供最终状态、每个节点的状态、按节点 ID 的类型安全输出读取、首个失败节点及异常、每个节点是否使用了回退，以便检查执行细节。
40. 作为调用方，我希望 FAILED / CANCELLED 的执行仍可读取已完成节点的输出，以便保留现场排查问题。
41. 作为调用方，我希望注册的 `ExecutionListener` 按序同步收到 `workflowStarted`、`nodeStarted`、`nodeSucceeded`、`nodeFailed`、`nodeCancelled`、`nodeFallbackStarted`、`workflowFinished` 事件，以便打日志、告警、跟踪进度。
42. 作为调用方，我希望监听器抛出的异常被隔离，不影响执行本身与其他监听器，以便监听器故障不影响主流程。
43. 作为调用方，我希望实现引擎定义的空接口 `Context` 并在 `execute` 时传入，以便向算子注入外部入参或少量跨节点数据。
44. 作为调用方，我希望同一次执行内所有节点（含回退）共享同一个 Context 实例，不同执行互不共享，以便跨节点共享少量数据且各次执行隔离。
45. 作为算子作者，我希望 Context 借助 TransmittableThreadLocal 在引擎线程池的工作线程中同样可用，以便池化线程执行时 `Contexts.current()` 仍能取到。
46. 作为算子作者，我希望只在算子方法（含回退）执行期间及其同步调用的代码中能通过 `Contexts.current*()` 获取 Context，监听器回调不保证可见，以便可见范围清晰可预期。
47. 作为算子作者，我希望不在执行线程内时 `Contexts.current()` 返回 `null`，而 `Contexts.current(SomeContext.class)` 在缺失或类型不符时抛 `IllegalStateException`，以便错误明确。
48. 作为调用方，我希望 `context` 允许为 `null` 且执行启动前不做 Context 类型校验，以便不需要上下文的图可以简单调用。
49. 作为调用方，我希望 Context 的并发访问由我自己负责（引擎不加锁，建议只读或使用线程安全结构），以便按需选择而不付出无谓的同步开销。

## Implementation Decisions

### 定位与工程

- 嵌入式 Java 库（单 JVM 进程内执行），通用 DAG 编排，内存态内核；基线 Java 17、Maven 构建、JUnit 5 测试。
- Maven 坐标 `com.example:dag-engine`，根包 `dag`。
- 唯一第三方运行时依赖：`com.alibaba:transmittable-thread-local`（TTL），用于 Context 跨线程池传播；其余零运行时依赖。
- 术语以 `GLOSSARY.md` 为准：工作流定义、节点、算子、边、回退、快速失败、执行、上下文。

### 逻辑层（Operator + 注解）

- `Operator` 是空接口，由用户实现。
- `@OpExecute`、`@OpFallback` 为运行期保留的方法注解（`@Target(METHOD)`、`@Retention(RUNTIME)`）。
- 每个 Operator 实现类必须有且仅有一个 public 的 `@OpExecute` 方法；可至多有一个 public 的 `@OpFallback` 方法；其他方法为普通辅助方法，不参与 DAG。
- `@OpExecute` 的参数即节点的输入，按位置与入边绑定（从 0 起）；返回值即节点输出；返回 `void` 的节点不能有出边。
- `@OpFallback` 的参数类型列表与返回类型必须与 `@OpExecute` 完全一致，执行时收到与主逻辑相同的实参；回退不是节点，不参与调度。
- 算子方法不声明 Context 参数（所有参数都是数据入参）；需要时在方法体内调用 `Contexts.current()` 或 `Contexts.current(Class<T>)`。
- 同一个 Operator 类可绑定到多个节点（由用户提供 Operator 实例）；复用实例时的线程安全由用户负责。

### 图编排层（Node / Edge / Dag）

- `Node`：唯一且非空的字符串 ID + 非空 Operator 实例 + 可选节点级 `timeout`（`Duration`）；通过 builder 创建。
- `Edge`：有向数据边 `from → to`，只引用节点，不携带端口索引。
- 全部边按加入 Dag 的先后构成**有序 List**；某节点的入边 = 列表中 `to` 指向该节点的边；第 k 条入边绑定到该节点 `@OpExecute` 的第 k 个参数。同一对节点之间允许重复边。
- `Dag`：ID/名称 + 节点集合 + 有序边列表 + 可选 `maxParallelism`；通过 builder 创建，`build()` 即加载：解析注解、执行全部校验并冻结；不可变、可重复执行、可并发执行且各次执行状态隔离；至少 1 个节点。
- 没有工作流输入类型，也没有 `@WorkflowInput`；外部入参一概通过 Context 传递。入度为 0 的源节点必须是零参 `@OpExecute`。

### 加载期校验（`Dag.build()` 时；遇第一个违规立即抛 `DagValidationException`）

1. Operator 实现类恰好一个 public `@OpExecute`；至多一个 public `@OpFallback`，且参数类型列表与返回类型与 `@OpExecute` 完全一致。
2. 节点 ID 唯一且非空；边两端节点属于同一 Dag；无自环、无环。
3. 每个节点的入边条数必须等于其 `@OpExecute` 参数个数（按边列表顺序）；逐位校验前驱 `@OpExecute` 返回类型可赋值给对应参数类型：原始类型用 `isAssignableFrom`（允许子类型），泛型实参须一致（如 `List<Order>` 不匹配 `List<String>`）。
4. 返回 `void` 的节点不能有出边。
5. 至少一个节点；节点必须绑定非空 Operator 实例。
- 校验只在加载（`build`）时做一次；`execute` 不重复校验，也不做 Context 类型校验。
- 异常信息需能定位到违规的节点 ID / 边 / 方法。

### 执行层（DagEngine / ExecutionHandle / ExecutionResult）

- `DagEngine` 通过 builder 构建：执行器可插拔（`ExecutorService`），默认使用自建有界线程池（默认大小 = CPU 核数）；可注册一个或多个引擎级 `ExecutionListener`。
- `execute(dag, context)` 异步返回 `ExecutionHandle`；`execute(dag)` 等价于 `context = null`。每次执行由引擎生成执行 ID。
- `ExecutionHandle`：`status()`、`await()`、`future()`、`cancel()`。
- 调度为完成驱动：节点在所有前驱都 SUCCEEDED 后就绪并提交执行器；同一执行内同时处于 RUNNING 的节点数不超过 `Dag.maxParallelism`（未设置则不限，仍受执行器上限约束）。
- 工作流状态：`PENDING → RUNNING → SUCCEEDED | FAILED | CANCELLED`；节点状态：`PENDING → RUNNING → SUCCEEDED | FAILED`，以及 `PENDING | RUNNING → CANCELLED`；不设 SKIPPED。
- 超时：节点级 `timeout` 可选；主逻辑与回退**各自独立**计时；到点 interrupt 执行线程并按该次尝试失败处理。
- 回退：主逻辑抛异常或超时 → 以相同实参调用 `@OpFallback` 一次；成功则节点 SUCCEEDED，回退返回值作为节点输出供下游使用；未配置回退或回退也失败（异常/超时）→ 节点 FAILED。v1 不做自动重试。
- 快速失败：节点 FAILED → 不再派发新节点，PENDING 节点标为 CANCELLED，RUNNING 节点收到 interrupt，执行立即转 FAILED、不等待运行中线程退出，迟到结果与异常丢弃；结果保留已完成节点输出与首个失败节点及异常。`cancel()` 行为相同，终态为 CANCELLED。
- `ExecutionResult`：最终状态、各节点状态、按节点 ID 的类型安全输出读取、首个失败节点及异常、各节点是否使用了回退；FAILED / CANCELLED 的执行同样可读取已完成节点输出。
- `ExecutionListener` 同步回调：`workflowStarted`、`nodeStarted`、`nodeSucceeded`、`nodeFailed`、`nodeCancelled`、`nodeFallbackStarted`、`workflowFinished`；支持多个监听器；监听器抛出的异常被隔离，不影响执行与其他监听器。
- `DagEngine` 支持关闭：关闭自建线程池；不关闭调用方传入的执行器。

### 上下文（Context）

- 引擎定义空接口 `Context`，由用户实现；`execute(dag, context)` 传入；同一执行内所有节点（含回退）共享同一实例，不同执行互不共享；`context` 可为 `null`。
- 引擎不对 Context 的访问加同步，并发安全由用户负责（建议只读或使用线程安全结构）。
- 通过 TTL 跨引擎线程池传播；仅在算子方法（含回退）执行期间及其同步调用的代码中可见；监听器回调不保证可见。
- 静态入口 `Contexts.current()` 返回 `Context`（不在执行线程内返回 `null`）；`Contexts.current(Class<T>)` 做类型化获取，缺失或类型不符抛 `IllegalStateException`。

## Testing Decisions

- **好测试的标准**：只断言外部可观察行为，不引用引擎内部类（调度器、状态机、校验器的内部实现），内部结构可自由重构而测试不变。
- **唯一测试接缝——库的公共 API 表面**（黑盒、以库使用者身份）：
  - 入口：Operator 实现（`@OpExecute` / `@OpFallback`）、`Node` / `Edge` / `Dag` 装配（触发加载期校验）、`DagEngine`（配真实 `ExecutorService`）、`execute(dag, context)`、`cancel()`、`Context` 实现与 `Contexts.current*()`、`ExecutionListener` 注册。
  - 可观测输出：`Dag.build()` 抛出的 `DagValidationException`、`ExecutionHandle` 状态与 `ExecutionResult`（状态、按节点 ID 取输出、首个失败节点/异常、是否使用回退）、监听器事件序列、算子侧副作用（调用次数、并发峰值、`Contexts.current()` 值、中断标志）。
- **覆盖范围**（均通过同一接缝）：加载期校验（每条规则的合法/违规情形、遇首个违规即抛、类型匹配含泛型实参、重复边、入边数/参数数不匹配）、完成驱动调度与位置绑定、`maxParallelism` 并发上限、回退（主逻辑失败/超时进入回退、回退输出供下游、回退失败触发快速失败、主逻辑与回退独立超时）、快速失败与取消（PENDING→CANCELLED、RUNNING 收到 interrupt、立即终态不等线程退出、迟到结果丢弃、保留已完成输出与首个失败）、状态模型与 `ExecutionResult`、监听器事件与异常隔离、Context 在线程池中的可见性/类型化读取/空值处理、引擎关闭（仅关自建线程池）、同一 Dag 并发多次执行状态隔离。
- **并发确定性**：用 `CountDownLatch` / `CyclicBarrier` / `Phaser`（放在 Context 或算子实例中）协调线程，不靠任意 `sleep`；超时测试让算子阻塞在可中断的等待上并配短超时；Context 传播测试使用真实线程池（非同线程执行器）。
- **测试框架**：JUnit 5。本仓库为全新代码库，无既有测试先例。

## Out of Scope

- JSON / YAML 等配置加载器（后续迭代；定义模型与校验规则需与加载来源解耦以便将来复用）
- 条件分支 / SKIPPED 状态 / 嵌套子图 / 动态运行时展开
- 控制边（纯顺序依赖、不传数据的边）
- 自动重试；补偿 / 回滚（SAGA）
- 暂停 / 恢复
- 持久化、执行历史、指标、Tracing、Web UI、定时调度
- 虚拟线程（基线 Java 17）
- Context 内置引擎元信息（如 executionId）；`@WorkflowInput` / 工作流输入类型
- 算子内部自建线程池的 Context 自动传播（用户自行按 TTL 方式包装）
- Spring Boot Starter 等外部框架集成

## Further Notes

- 所有术语需与 `GLOSSARY.md` 保持一致（工作流定义、节点、算子、边、回退、快速失败、执行、上下文）。
- 设计讨论中确认、值得记入 `docs/adr/` 的候选 ADR（尚未创建）：两层模型（Node/Edge 图编排 + Operator 空接口与注解方法）、回退一次 → 快速失败语义、边列表顺序位置绑定参数、Context 经 TTL 隐式传播。
- 本 spec 面向 v1 内核；Out of Scope 中的条目留待后续迭代。

