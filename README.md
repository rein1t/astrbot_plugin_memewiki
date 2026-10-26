# 梗百科 · astrbot_plugin_memewiki

<p align="center"><img src="logo.png" width="180" alt="梗百科"></p>

> 让 Bot 认得群里的梗和黑话：先查内置词库（毫秒级），查不到再回落 [cnmeme.wiki](https://cnmeme.wiki) 公开接口；
> 支持 `/梗` 图片卡片、`/黑话` 自建词条，以及面板里的可视化编辑页。

**装完即用**：插件自带 **6660 条**词条数据库（`data/memes.db`，约 16MB），不需要先抓数据、不需要联网。

## 为什么需要它

大模型对**新梗、群内黑话、缩写**经常硬猜，或者干脆答"我不知道"。
直接联网搜索又慢又不准（1–2 秒，还常搜到无关内容）。

这个插件做三件事：

1. **内置词库优先**：6660 条词条随插件分发，查词 **1–3ms**（SQLite 精确匹配），比走在线 API 快约 1000 倍。
2. **自动查梗**：消息像梗查询时（裸词、「XX 是什么梗」等），在请求发给模型前先查好并注入上下文，不依赖模型自觉。
3. **先接梗再解释**：注入内容把「怎么用 / 怎么接」放在最前面，模型优先照着用法回一句，而不是上来讲典故。

## 功能

| 功能 | 说明 |
|---|---|
| `/梗 <词>` | 查梗，默认返回**图片卡片**（可在配置里切成纯文字） |
| `/黑话 <名称> <含义>` | 记一条群内自造黑话，独立于内置词库保存 |
| `/黑话 列表` / `/黑话 删除 <名称>` | 查看 / 删除（删除仅管理员） |
| LLM 工具 `search_meme_wiki` | 模型可主动调用查梗 |
| 自动预查 | 命中规则时提前查好并注入，模型不必"想起"要查 |
| 面板编辑页 | 插件页「自定义黑话」，可视化增删改 |
| 可选自动更新 | 每周定时抓取新增词条并重建词库（默认关闭） |

## 安装

**方式一：插件市场**（推荐）
AstrBot WebUI → 插件市场 → 搜索「梗百科」→ 安装。

**方式二：手动**
把本仓库放进 `data/plugins/astrbot_plugin_memewiki/`，重载插件或重启 AstrBot。

依赖：`aiohttp`、`Pillow`（AstrBot 自带），无需额外安装。

## ✅ 装完就能用：内置用法说明

**不需要改人设。** 插件每次请求都会附带一小段内置规则（约 150 token）：

```text
1. 看到没有十足把握的网络新词、梗、缩写、黑话，先调 search_meme_wiki 查，别硬猜别编
2. 查到之后先接梗、别科普：照着词条里的【怎么用/怎么接】用一句，像本来就会
3. 只有对方明确问「这是什么梗」才解释出处，一两句就够
4. 查不到就说不知道，不要把两个不相干的梗拼一起
5. 说话用短句，别用「首先/其次/希望对你有帮助」这类客服腔
```

这段规则由插件注入，不写进你的历史、不占用人设。想关掉或换成自己的，改配置项：

| 配置 | 默认 | 说明 |
|---|---|---|
| `inject_guidance` | `true` | 关掉后完全靠你自己的提示词 |
| `guidance_text` | 空 | 填了就整段替换内置文案 |

> 只想要「/梗 词条查询」功能的，把 `inject_guidance` 关掉即可，指令照常可用。

## 🔍 词库没收录时：自动联网兜底

内置词库是快照，新梗总会漏。查不到时不再装懂，按下面顺序兜底：

1. **先用 AstrBot 已配置的搜索**（`provider_settings.websearch_provider`，deepseek / baidu / tavily / serpapi / brave / exa / bocha / firecrawl / anysearch 都支持）
2. AstrBot 没配或调用失败 → **用插件自己的搜索源**（可选 tavily / serpapi / baidu，填 key 即可）
3. 两条都失败 → 让模型说「不知道」或反问「这什么梗」，**绝不硬解释**

| 配置 | 默认 | 说明 |
|---|---|---|
| `search_fallback_enabled` | `true` | 词库没收录时自动联网 |
| `search_provider` | `none` | 自建搜索源：`none` / `tavily` / `serpapi` / `baidu` |
| `search_api_key` | 空 | 对应平台的 API Key |
| `search_timeout` | `6.0` | 搜索超时（秒），超时按"没查到"处理 |
| `miss_hint_enabled` | `true` | 搜索也失败时，提示模型别装懂 |

> 如果你已经在 AstrBot 里配好了搜索，**不用填 `search_api_key`**，插件会直接复用。

### 想效果更好（可选）

内置规则管的是行为，语气仍然来自你的人格。如果 bot 本来就很"客服腔"，
在人格里补一句会更自然：

```text
遇到不确定的梗先查 search_meme_wiki，查到就用它接一句，别解释。
```

## 词库更新（可选）

内置词库是**发布时的快照**。想跟进新梗，两种方式：

| 方式 | 说明 |
|---|---|
| 面板开「每周自动同步」 | 到点自动增量抓取 + 重建词库（默认关闭） |
| 手动跑一次 | 在插件目录执行 `python scripts/sync_memes.py` |

```bash
cd data/plugins/astrbot_plugin_memewiki
python scripts/sync_memes.py
```

- **只补新增**：已收录的跳过，通常几分钟搞定
- 中途 Ctrl-C 不会损坏数据，重跑继续
- 产物写到 `data/plugin_data/astrbot_plugin_memewiki/`：`memes.db` + `index.json` + `details/`
- 从零全量抓约 6600 条、限速 0.35 秒/次，需要 2 小时左右（一般用不到，内置库已包含）

## 配置

| 配置项 | 默认 | 说明 |
|---|---|---|
| `reply_mode` | `image` | `/梗` 的回复形式：`image` 图片卡片 / `text` 纯文字 |
| `auto_sync_enable` | `false` | 每周自动同步词库 |
| `auto_sync_weekday` | `6` | 同步日，0=周一 … 6=周日 |
| `auto_sync_hour` | `4` | 同步时刻（0–23 点） |

## 数据存放位置

所有**用户数据与运行时缓存**都写在 AstrBot 规范位置，不写插件目录：

```
data/plugin_data/astrbot_plugin_memewiki/
├── user_terms.json      你加的自定义黑话（含 .bak 备份）
├── memes.db             同步后的词库（可选，同步过才有）
├── index.json           抓取产生的标题索引
└── details/             抓取产生的词条详情缓存
```

插件包内自带的 `data/memes.db` 是**只读快照**，运行时以只读方式打开，不会被改写。
升级插件不会影响上面这些数据；**卸载插件**才会连同 `plugin_data` 目录一起删除，重装前备份 `user_terms.json` 即可。

## 效果示例

`/梗 大水理论`（图片卡片）：

![卡片示例](docs/preview.png)

卡片结构：标题 → 标签 → **来源** → **用法** → 出处链接。
（喂给模型的版本顺序相反：「怎么用 / 怎么接」在前，方便它直接接梗。）

## 数据来源

词条内容来自 [cnmeme.wiki](https://cnmeme.wiki) 的公开只读 API：

- `GET /api/v1/public/memes?q=&limit=&offset=` 搜索 / 列表
- `GET /api/v1/public/memes/{slug}` 详情

本插件只做本地缓存与检索：词条版权归 cnmeme.wiki 及原作者，界面上保留了来源链接。
自行更新词库时请遵守站点规则：限速（脚本默认 0.35 秒/次）、429 退避。

## 常见问题

**Q：`/梗` 提示"词库里没有收录"？**
A：内置词库没有、wiki 也没收录。群内自造词用 `/黑话` 加；想补 wiki 新词就跑一次 `scripts/sync_memes.py`。

**Q：升级插件会丢我的黑话吗？**
A：不会。黑话在 `data/plugin_data/astrbot_plugin_memewiki/user_terms.json`，升级不碰这个目录。
但**卸载插件会删掉 `plugin_data` 下对应目录**，重装前备份 `user_terms.json` 即可。

**Q：`memes.db` 会被同步覆盖吗？**
A：同步只写 `plugin_data` 里的副本，插件包内的只读快照不会被改动。

**Q：卡片中文显示成方框？**
A：系统缺中文字体。插件会依次找 Noto CJK / 文泉驿 / 微软雅黑 / 苹方，都没有就退回 PIL 默认字体（中文变方框）。装任一中文字体即可。

## 许可

MIT
