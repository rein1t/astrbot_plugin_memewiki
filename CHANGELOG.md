# CHANGELOG

## 1.4.6 — 2026-10-25

审核反馈的默认值不一致（不影响上架）。

- `initialize()` 里 `auto_sync_enable` 的默认值从 `True` 改为 `False`，
  与 `_maybe_sync()`、`_conf_schema.json` 和 README 的「默认关闭」保持一致
- 已配置过该项的用户不受影响（读取的是配置文件里的值，不是默认值）

## 1.4.5 — 2026-10-25

**修复：新加的黑话要等 10 分钟才生效。**

- 根因：预查有 10 分钟「未命中缓存」。某个词查过一次没结果后会被缓存，
  期间用户再 `/黑话` 加它，预查仍然直接跳过 → Bot 像没听见一样。
- 现在 `/黑话` 新增/更新/删除、以及面板编辑，都会清掉该词的未命中缓存，
  **加完立刻生效**。
- 实测：`wxhn` 之前三次都没识别，修复后 `lookup("wxhn")` 直接返回「我喜欢你」。

## 1.4.4 — 2026-10-25

**修复 `/梗` 指令报 `name 'self' is not defined`。**

- 根因：`_detail_file` 修成实例方法后，打包用的副本没有同步，v1.4.3 的包与部署仍是 `@staticmethod` 版本
- 现已确保源码与打包副本一致，并加了发布前静态检查（扫描「用了 `self` 却没有 `self` 参数」的方法）
- `/梗`、预查、`search_meme_wiki` 三条路径均恢复正常

## 1.4.3 — 2026-10-25

（此版本包内仍带静态方法 bug，已由 1.4.4 取代）

修复审核反馈的非安全问题。

- **修复 `_detail_file` 的 `NameError`**：该方法被标了 `@staticmethod` 却引用 `self._detail_dir`，
  在没有内置 db / 同步 db 时（走 `index.json + details/` 回退路径）会抛异常。已改为实例方法。
- 回退路径已实测通过：无 db 时能正常从 `plugin_data/details/` 读取词条

## 1.4.2 — 2026-10-25

内容与 1.4.1 相同（插件市场版本号 1.4.1 已被占用，无法复用，故递增）。

- **用户数据改存 `data/plugin_data/astrbot_plugin_memewiki/`**（AstrBot 规范位置）：
  自定义黑话 `user_terms.json`（含 `.bak` 备份）、同步产物 `memes.db` / `index.json` / `details/`
- 升级/重装插件不再影响这些数据；首次启动会自动把旧版写在插件目录里的数据迁移过去
- 移除 `data_dir` 配置项（原来允许任意绝对路径，会把数据写到 `plugin_data` 之外）
- 插件包内的 `data/memes.db` 改为**只读快照**：运行时用 `mode=ro` 打开；用户同步后的库优先从 `plugin_data` 读取
- README 补充「数据存放位置」一节

## 1.4.1 — 2026-10-25

按插件市场审核意见修复数据持久化位置（版本号被占用，实际以 1.4.2 发布）。

- **用户数据改存 `data/plugin_data/astrbot_plugin_memewiki/`**（AstrBot 规范位置）：
  自定义黑话 `user_terms.json`（含 `.bak` 备份）、同步产物 `memes.db` / `index.json` / `details/`
- 升级/重装插件不再影响这些数据；首次启动会自动把旧版写在插件目录里的数据迁移过去
- 移除 `data_dir` 配置项（原来允许任意绝对路径，会把数据写到 `plugin_data` 之外）
- 插件包内的 `data/memes.db` 改为**只读快照**：运行时用 `mode=ro` 打开；用户同步后的库优先从 `plugin_data` 读取
- README 补充「数据存放位置」一节

## 1.4.0 — 2026-10-25

**开箱即用**：内置词库随插件分发，不用先抓数据。

- 新增 `data/memes.db`（SQLite）：**6660 条**词条，含标题、标签、用法、出处，约 16MB
- 查词改走 SQLite：完整梗名精确匹配 → 包含匹配（取最长标题），单次 **0.1–3ms**
- 没有 db 时自动回退到 `index.json + details/`，再没有就回落在线 API
- 新增 `scripts/pack_data.py`：把抓取结果打包成 SQLite（「用法 / 出处」在打包时就拆好，运行时不解析 HTML）
- `scripts/sync_memes.py` 抓完自动重建 `memes.db`
- 同步/更新只补新增词条；内置库是发布时的快照

## 1.3.0 — 2026-10-25

首个公开版本。

- 本地全量字典：`index.json`（标题→slug）+ `details/*.json`，命中约 2ms
- 自动预查：裸词 / 「XX 是什么梗」等问法在 LLM 请求前注入词条内容
- 只认完整梗名（`你是什么` 不再误命中 `你是什么冠军`）
- 注入内容以「怎么用 / 怎么接」为先，要求先接梗再解释
- `/梗` 指令：图片卡片（PIL 渲染）/ 纯文字可配置
- `/黑话` 指令：新增、列表、删除（删除仅管理员），存储独立于 wiki 字典
- WebUI 扩展页面「自定义黑话」：可视化增删改
- 可选每周自动同步（内置 `scripts/sync_memes.py`，增量抓取 + 重建索引）
- 黑话文件每次保存前自动备份为 `user_terms.json.bak`
