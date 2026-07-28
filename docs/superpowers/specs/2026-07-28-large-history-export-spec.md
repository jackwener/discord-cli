# Discord 大历史记录导出规格

## 1. 目标与非目标

`discord export` 默认最多导出 200,000 条本地消息，并通过 SQLite cursor 逐条读取、逐条序列化，避免同时构造完整消息列表和完整输出字符串。`discord dc history` 增加 `--before <message-id>`，允许从已保存的最早消息之前继续抓取。

本次不修改 Discord 认证、消息表结构、附件保存、Forum 读取、自动循环到频道开头或用户 token 风险提示。

## 2. 当前系统

`discord dc history` 已使用 Discord 的 `before` 游标向历史方向分页，但 CLI 没有暴露初始 `before` 参数。`discord export` 调用 `MessageDB.get_recent(..., limit=100000)`，把全部行转成 `list[dict]`，随后再生成完整 JSON、YAML 或文本字符串。100,000 条真实消息导出约 44 MB，实测峰值内存约 590 MB。

## 3. 目标文件

| 文件 | 职责 |
|---|---|
| `src/discord_cli/db.py` | 提供按时间顺序、有限数量的消息迭代器 |
| `src/discord_cli/cli/data.py` | 以 200,000 为默认上限流式导出 JSON、YAML 和 text |
| `src/discord_cli/cli/discord_cmds.py` | 暴露并传递 `history --before` |
| `tests/test_db.py` | 验证迭代器的最近消息选择、时间顺序和数量限制 |
| `tests/test_query_cli.py` | 验证三种导出格式、空结果和 200,000 上限入口 |
| `tests/test_discord_cmds.py` | 验证 `--before` 传入历史抓取 |
| `README.md`、`README_CN.md` | 记录新增参数和 200,000 条默认上限 |

## 4. 数据流与接口

`MessageDB.iter_recent(channel_id, hours, limit)` 在 SQLite 中先选择最近 `limit` 条，再按时间升序返回 cursor 行。该接口不改变数据库 schema，也不缓存完整结果。

`discord export CHANNEL` 保持现有参数，默认最多输出 200,000 条。JSON 输出保持数组结构，YAML 输出保持列表结构，text 输出保持一行一条。文件和标准输出都走同一流式序列化路径；空结果保持现有错误语义。

`discord dc history CHANNEL --before MESSAGE_ID -n N` 把 `MESSAGE_ID` 传给现有 `fetch_messages(..., before=...)`。未提供 `--before` 时行为不变。

## 5. 实施切片

- [ ] 切片 1：流式导出
  - 结果：三种格式最多导出 200,000 条，内存不随完整输出字符串增长。
  - 依赖：无。
  - 系统范围：SQLite 查询、export 命令、README。
  - 数据决策：复用现有 message 行，不新增 DTO 或持久化字段。
  - 文件：`db.py`、`data.py`、`test_db.py`、`test_query_cli.py`、两份 README。
  - 验收标准：最近消息选择正确、顺序稳定、输出可被 JSON/YAML 解析、text 内容不变、空结果语义不变。
  - 验证：`uv run pytest tests/test_db.py tests/test_query_cli.py`，然后运行全量测试和 Ruff。
  - 审查门：无。

- [ ] 切片 2：历史边界续抓
  - 结果：CLI 能从指定 message ID 之前继续抓取。
  - 依赖：无。
  - 系统范围：history CLI 参数到现有 Discord client 的透传。
  - 数据决策：不改变消息解析、SQLite 去重或分页算法。
  - 文件：`discord_cmds.py`、`test_discord_cmds.py`、两份 README。
  - 验收标准：有参数时准确传递 `before`，无参数时保持 `None`。
  - 验证：`uv run pytest tests/test_discord_cmds.py`，然后运行全量测试和 Ruff。
  - 审查门：无。

## 6. 验收与测试映射

| 验收项 | 测试 |
|---|---|
| SQLite 只选择最近 N 条并按升序迭代 | `tests/test_db.py` |
| JSON/YAML/text 流式输出保持现有格式语义 | `tests/test_query_cli.py` |
| 默认导出上限为 200,000 | `tests/test_query_cli.py` 的 CLI 行为测试 |
| `history --before` 传入 Discord client | `tests/test_discord_cmds.py` |
| 现有命令不回归 | `uv run pytest` 与 `uv run ruff check .` |

## 7. 迁移与兼容性

不需要数据库迁移。默认最大导出数量从 100,000 增加到 200,000；输出结构、频道解析和已有参数保持兼容。回滚只需恢复旧版本包，不涉及数据迁移。
