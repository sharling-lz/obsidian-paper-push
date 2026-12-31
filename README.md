# 前沿学术论文推送 · Obsidian 插件

本目录是完整的自包含插件目录（通过软链接被 Obsidian 加载，代码与数据都在外置盘同一处，不依赖原网页版项目目录）。

## 目录结构

```
paper-push/
├── manifest.json      # Obsidian 插件声明
├── main.js            # 插件主逻辑（工作台标签页、后端启停与回收、设置页）
├── styles.css         # 插件外层容器样式
├── requirements.txt   # Python 后端依赖（reportlab）
├── LICENSE            # MIT 开源协议
├── data.json          # （本机运行后生成，不入库）插件配置（dataDir、port）
├── app/               # 独立的 Python 后端与网页界面代码
│   ├── server.py      #   本地后端（仅监听 127.0.0.1，默认端口 8792，含 --parent-pid 看门狗）
│   ├── core/          #   抓取、缓存、AI 筛选、去重库、有价值库、PDF 导出、存储清理、精读下载
│   └── web/           #   工作台界面（与网页版同源，Obsidian 模式下多「精读这篇」按钮）
├── runtime/.venv/     # （首次启动自动创建）独立 Python 虚拟环境，不入库
├── data/              # ★ 默认数据目录（所有数据库与缓存都在这）
│   ├── pushed_history.db  # 核心数据库：已推送去重库 + 有价值论文库
│   ├── settings.json      # 模型 API Key、来源/会议/年份、推送篇数（权限 0600）
│   ├── topics.json        # 追踪主题（最多 3 个）
│   ├── conf_cache/        # 会议目录与摘要缓存
│   ├── jobs/              # 推送任务快照
│   ├── reports/           # 手动点「生成 PDF」后保存的报告 PDF
│   ├── deliveries/        # PDF 交付记录
│   ├── backups/           # 导入数据库前的自动安全备份
│   └── server.log         # 后端运行日志
└── README.md          # 本说明
```

与库中其它目录的关系：
- 插件**完全不读写** `每日论文推送/`，不往其中存 PDF 或导出 Markdown。
- 只有当你在推送卡片上手动点 **「精读这篇」** 时，才会把该论文开放 PDF 下载到库的 `_staging/` 并在 Obsidian 新标签页打开。**不会自动 ingest**；若之后把读过的 PDF 移入 `_staging/archived/`，仍视为已入库，不会重复下载。按钮状态记录在本插件数据目录下的 `staged_papers.json` 索引中。


## 从源码安装（GitHub Clone）

1. 本机需安装 **Python 3.10+**（macOS 自带或 `brew install python` 均可；一般无需手动装 pip 依赖）。
2. 将本仓库克隆到任意一个库（Vault）的插件目录下（目录名需为 `paper-push`，与 `manifest.json` 的 `id` 一致）：
   ```bash
   cd "<你的Vault路径>/.obsidian/plugins"
   git clone https://github.com/sharling-lz/obsidian-paper-push.git paper-push
   ```
   如果你已经有别的 Vault 在用它，注意一个插件目录只对应一个库加载；数据库默认放在该插件目录下的 `data/`（可在插件设置里改到任意位置）。
3. 重启 Obsidian 或在「设置 → 第三方插件」中启用 **前沿学术论文推送**（纯桌面端插件，仅支持 macOS/Linux 桌面环境，Windows 未测试）。
4. 首次点击左侧报纸图标打开工作台时，插件会自动在 `runtime/.venv` 创建虚拟环境并安装 `requirements.txt`（界面弹出进度提示，约 1–2 分钟），完成后自动拉起本地后端（仅监听 `127.0.0.1:8792`）。
5. 进入工作台右上角 **设置** 填入 OpenAI 或 DeepSeek 的 API Key 并保存，添加最多 3 个首页追踪主题即可手动推送。

## 如何手动修改数据存放位置

1. Obsidian 左侧底部齿轮进入 **设置 → 第三方插件 → 前沿学术论文推送**（或设置搜索「前沿学术论文推送」）。
2. 修改 **数据存放目录**（填绝对路径，支持 `~`），可同时修改 **本地服务端口**（默认 `8792`）。
3. 点击 **保存并应用**：本插件管理的后端会重启到新目录，插件工作台自动重连；旧目录文件不会被移动或删除。
4. 切到空的新目录后会自动建空库；若需继承去重记录和有价值论文库，可在页面的「已推送库 → 导出备份」先导出一个 `.db`，再到新目录下导入。

> 建议数据目录放在 Obsidian Vault 文件夹之外（默认就在库外的 `paper-push/data`），避免 API Key 配置被索引或云同步带走。

## 进程与资源管理

- 点击左侧丝带图标（报纸图标）或命令面板「打开前沿学术论文推送工作台」打开标签页时启动后端；若已有同数据目录服务在运行则直接复用。
- 关闭最后一个工作台标签页约 1 秒后，自动停止本插件拉起的后端（释放内存，零后台占用）。
- 退出或重启 Obsidian 时，除插件停用回调外，后端还带 `--parent-pid` 父进程看门狗：父进程消失后 2–10 秒内自动退出，不残留孤儿 Python 进程。
- 存储空间清理（缓存、PDF、历史快照、备份与日志）在工作台 **设置 → 存储与清理** 里按类勾选执行；去重库、有价值库、API Key 与主题配置始终受保护。
