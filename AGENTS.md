# AGENTS.md

This file provides guidance to Lingma (lingma.aliyun.com) when working with code in this repository.

本仓库是一个 AstrBot 插件（`astrbot_plugin_bilibili_cj`）：监控 B 站 UP 主直播开播/下播、动态更新、合集更新，自动推送到多平台会话。深度审查指南见 `REVIEW.md`（架构、不变量、风险点清单），配置字段文档见 `README.md`。

## 常用命令

全部检查**离线可跑**：无需 AstrBot 运行时、无需 `bilibili-api-python`，仅依赖 `pytest` + `aiosqlite`。

```bash
cd astrbot_plugin_bilibili_cj

python -m pytest -q                                  # 全量测试（期望：274 passed, 1 skipped）
python -m pytest tests/test_smoke.py -q              # 单文件
python -m pytest tests/test_push.py::测试名 -q        # 单个用例（:: 后接测试函数名）
python -m pytest -q -k "reload"                      # 按名字过滤

python -m ruff check .                               # lint（期望：All checks passed!）
python -m ruff format --check .                      # 格式检查
node --check webui/app.js                            # WebUI 前端语法检查
```

`tests/conftest.py` 会把插件根目录插入 `sys.path` 首位，因此在插件根目录直接运行即可。测试中产生的 `tests/tmp_*.json` 是运行期临时产物（已入 .gitignore），不要当作数据文件提交。

本插件**不是独立应用**，不能直接运行；生产形态是被 AstrBot 加载（`data/plugins/` 下），入口类为 `main.py` 的 `BilibiliMonitor(Star)`。

## 架构大图

```
main.py                     Star 入口 + /bili 指令（仅 AstrBot 运行时接线）
└─ lifecycle.py             组件装配 / 启停顺序 / 登录状态监控（无 AstrBot 依赖）
   ├─ config.py             配置校验规范化（normalize → Subscription 列表）
   ├─ config_file.py        配置路径解析 / 安装兜底初始化 / 批量配置合并
   ├─ config_reloader.py    热重载：200ms 防抖 + 5s watcher + 身份变更清状态
   ├─ scheduler.py          每订阅一个独立 asyncio.Task + 令牌桶限速 + 指数退避
   │                        + 10 连败自动禁用 + 下播 15s 快速复查
   │   ├─ poller/live.py               开播/下播/改标题状态机
   │   ├─ poller/dynamic.py            动态轮询（去重/重试/seed）
   │   │   └─ poller/dynamic_parser.py 纯函数解析层（双代 API 兼容）
   │   └─ poller/collection.py         合集全量翻页扫描（上限 50 页）
   ├─ push.py               模板渲染 / MessageChain 组装 / 逐会话投递
   ├─ db.py                 aiosqlite 数据层（全部表按 sub_id 隔离，WAL）
   ├─ repository/bili.py    bilibili_api SDK 封装 + 类型化异常
   └─ webui/                独立 aiohttp WebUI：server.py（JSON API + Bearer）+ 原生 JS 前端
```

### 两条贯穿全局的原则（改代码前先对照）

1. **离线可测**：所有 `astrbot.api` / `bilibili_api` 导入都在 `try/except ImportError` 守卫下（离线退化为占位）；时钟、睡眠、随机、repository、数据库全部依赖注入 → 无 AstrBot、无 SDK 也能跑全量单测。新增组件请延续这一模式，不要引入无法离线注入的硬依赖。
2. **错误绝不杀死任务**：轮询器吞掉业务异常并写 `status[sub_id].last_error` + 递增 `error_count`（调度器据此退避/禁用）；只有 `asyncio.CancelledError` 透传（正常 shutdown 语义）。

### 模块边界约定

- `repository/bili.py` 是**唯一允许 `import bilibili_api` 的层**；其余模块一律通过注入的 repo 接口访问。凭据只允许白名单字段（`_CREDENTIAL_FIELDS`）进入 SDK。
- `main.py` 为兼容既有测试仍**重导出**历史公开名字（`ConfigReloader`、`PluginLifecycle`、`ensure_config_file` 等），拆分模块时保持重导出，不要破坏 `from main import ...` 的调用方。
- 所有模块采用「相对导入失败则退回顶层导入」的双形态，保证既能作为包被 AstrBot 加载、也能裸模块导入做离线测试。
- 配置中的布尔值必须经 `config.coerce_bool`（字符串 `"false"` ≠ True）；数值配置须防 NaN/inf（config.normalize 与 scheduler 两道钳制）。

### 三条关键数据流

1. **配置热重载**：`ensure_config_file`（缺失按 `_conf_schema.json` 兜底）→ `normalize` → `Scheduler` → `reloader.seed_active_config`。运行期由 WebUI 保存或 5s watcher 比对 `(size, mtime_ns)` 触发 `request_rebuild`（唯一重建入口）→ 防抖合并 → 与快照比对（no-op 跳过）→ 身份变更先 `delete_sub_state` 清库 → `scheduler.rebuild`。**双锁约定**：WebUI 配置写锁与 reloader 重建锁是同一把 `asyncio.Lock`，写路径在锁内 normalize+落盘、释放后才调 `request_rebuild`；绝不跨 `request_rebuild` 持锁（非重入，会死锁）。
2. **轮询调度**：每订阅独立任务，间隔 = `max(订阅间隔, global_min) + rand(0, jitter)`；每轮取一枚令牌（桶速率 = 各启用订阅聚合需求，不拖慢配置间隔）；出错指数退避 2^n（上限 300s），连续 10 次自动禁用。时钟**双基准**：令牌桶用 `time.monotonic`，直播轮询器用 `time.time`（epoch 语义）——混用曾造成事故，勿改。
3. **推送链路**：poller 组装 payload（事件时间已格式化为 UTC+8）→ `push.build_chain`（500 字截断但「链接：」行必回补；图片只取 `images` **首图**追加在消息链尾部，失败降级纯文本）→ `push.send` 逐会话投递（飞书会话拆成「文字、首图」两条消息）。mark-after-send：先持久化去重标记再推送，全失败按轮重试（≤3 轮）。

### 必须守住的核心不变量

- **首轮静默 seed 防洪水**：动态/合集首轮只记去重不推送；seed 标志用 v2 表（`dynamic_state_v2` / `collection_state_v2`），升级后强制静默重 seed。
- **推送恒带完整链接**：`text_for` 截断后「链接：{url}」行必回补到末尾；无论图片成败，消息文字必须含完整网页链接。
- **推送只携带首图**：`build_chain` 对 `payload["images"]` 只取第一张（防消息长度爆炸）；解析层（`dynamic_parser`）payload 仍保留全部图片 URL，勿在构造层恢复多图。
- **订阅身份 = `(type, uid[, list_id, series_type])`**：身份变更时 reloader 先清对应 `sub_state`，防止旧去重记录误判。
- 所有后台任务（轮询 / watcher / 登录监控 / 维护）在 `terminate` 中可取消且幂等；`lifecycle.py` 的启停顺序（启动：db → 登录监控 → WebUI(失败降级) → scheduler → watcher；关停逆序）不要随意调整。
- 批量配置（插件目录 `config.json`）**只在现有配置无有效订阅时**深度合并一次，避免每次重启覆盖用户在面板中的修改。
- 未知平台一律放行（平台能力检查只拦已知不支持主动消息的平台，如 `qq_official`）。

### 已知取舍（不要当作缺陷"修复"）

- 下播时间 = 检测时间（B 站接口不返回真实下播时刻），靠 2 连确认 + 15s 快速复查缩小误差。
- WebUI token 会打印到日志且 `/api/settings` 返回 token —— 历史评审中用户明确保留，勿改。
- 合集翻页上限 `_MAX_PAGES=50`、动态翻页上限 10，防请求风暴触发 -412 风控。
- `push.py` 模块文档为英文，其余模块中文 —— 风格遗留。

## 开发注意事项

- 修改配置面板字段时同步改 `_conf_schema.json`（AstrBot 面板由它驱动）与 `config.example.json`；`config.py:normalize` 的校验规则是第三处。
- 动态消息构造参照 DDBOT-WSa 的 `notify.group.bilibili.news.tmpl` 句式（见 `poller/dynamic_parser.py`）；转发动态解析 `orig` 而非转发语；图文（opus）动态解析层需保留正文标题与全部图片 URL（进 payload），但推送构造层（`push.build_chain`）只取首图。
- 数据库动态列名只能来自 `db.py` 中的白名单常量（`_LIVE_STATE_COLUMNS` / `_SEED_TABLES` / `_ALL_TABLES`），防 SQL 注入。
- 发布新版本时更新 `metadata.yaml` 的 `version` 并在 `REVIEW.md` 第 9 节追加版本记录。
