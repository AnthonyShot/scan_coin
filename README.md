# Coinalyze 山寨 4H 持仓暴涨自动监控（云端运行 + TG 频道推送）

自动扫描全市场山寨合约，复刻你在 Coinalyze 上的手工筛选流程，并通过 **GitHub Actions** 每小时在云端自动执行（**本机电脑关机照常 24 小时运行**），结果自动推送到你的 Telegram 频道 **`榜单` (`-1003878866306`)**。

---

## 核心筛选与排序逻辑

1. **市值过滤（剔除 `n/a` 与小微盘）**：
   - 自动拉取 CoinGecko 全市场实时市值，严格剔除 `Mkt Cap = n/a`（包括美股衍生品如 TMO/NVDA/MSTR 等）以及 `Mkt Cap < $5.00m` 的标的。
   - 自动剔除稳定币、封装资产（WBTC/stETH 等）及 `BTC`、`ETH`。
   - 对命中合约与现货价格做交叉校验（自动识别 `1000PEPE` / `1MBABYDOGE` / `kBONK` 等乘数合约，拦截同名美股/土狗撞名误报）。
2. **全所合约持仓聚合（Coinalyze 官方 API）**：
   - 聚合币种在各大交易所（Binance、Bybit、OKX、Bitget、Gate、Hyperliquid 等）的 USD 永续持仓量（自动剔除超过 12 小时未更新的下架僵尸合约）。
   - 计算滚动 **`OI CHG 4H %`**、**`OI CHG 24H %`**、**`Multiple 1D`（当前 OI / 24h 前 OI）** 与 **`Multiple 2D`（当前 OI / 48h 前 OI）**。
3. **5 倍异动触发 + `OI CHG 4H` 降序 + 防刷屏去重**：
   - 仅保留 **`Multiple 1D >= 5.0x` 或 `Multiple 2D >= 5.0x`** 的币种。
   - 严格按 **`OI CHG 4H` 降序排序**。
   - 默认同一币种推送后进入 **12 小时冷却期**（通过 GitHub Actions Cache 自动跨小时保存状态），避免每小时重复刷屏；若冷却期内持仓倍数再度暴增 `+3.0x` 以上则会再次提醒。

---

## 三步上线云端运行（5 分钟搞定）

### 第一步：准备两个免费密钥

1. **获取 Coinalyze 免费 API Key**：
   - 登录 [Coinalyze 官网](https://coinalyze.net/) -> 右上角账号菜单进入 API Key 页面（`https://coinalyze.net/account/api-key/`）生成并复制一串免费 Key。
   - *(注：Coinalyze 网页端开启了 Cloudflare 机房拦截，云端服务器直接爬网页会报 403，使用官方免费 API 在云端最稳定且覆盖全网交易所)*
2. **准备 Telegram Bot Token 并授权频道**：
   - 在 Telegram 私聊 [@BotFather](https://t.me/BotFather)，发送 `/newbot` 创建机器人（如果已有机器人可直接复用），复制形如 `123456789:AAH...` 的 **Bot Token**。
   - 打开你的 **`榜单`** 频道 -> 频道设置 -> **管理员 (Administrators)** -> **添加管理员** -> 搜索把你的机器人拉进去，确保勾选 **发布消息 (Post Messages)** 权限。
   - 频道 ID 已在工作流中默认配置为 `-1003878866306`，无需额外填写。

---

### 第二步：上传代码到 GitHub 仓库

1. 在 [GitHub](https://github.com/new) 新建一个仓库（例如命名为 `scan-shanzhai`）：
   - **推荐选 `Public`（公开仓库）**：GitHub Actions 提供 **无限免费运行分钟数**（所有密钥均存放在加密 Secrets 中，公开代码不会泄露任何密钥或频道 Token）。
   - 若选 `Private`（私有仓库）：GitHub 免费版每月赠送 2,000 分钟额度。
2. 在本文件夹打开终端，推送代码到你的 GitHub 仓库：
   ```powershell
   git init
   git add .
   git commit -m "Initial Coinalyze OI scanner"
   git branch -M main
   git remote add origin https://github.com/<你的用户名>/<你的仓库名>.git
   git push -u origin main
   ```

---

### 第三步：在 GitHub 填入 Secrets 并点击测试

1. 打开你的 GitHub 仓库页面 -> 点击顶部 **Settings** -> 左侧菜单 **Secrets and variables** -> **Actions**。
2. 点击 **New repository secret**，依次添加以下 **2 个必填 Secret**：
   - Name: `COINALYZE_API_KEY`  /  Secret: 粘贴你的 Coinalyze API Key
   - Name: `TG_BOT_TOKEN`  /  Secret: 粘贴你的 Telegram Bot Token
3. **立即测试 TG 推送连通性**：
   - 点击仓库顶部 **Actions** 标签页 -> 左侧选择 **Coinalyze Altcoin OI Scanner**。
   - 点击右侧 **Run workflow** 按钮 -> 勾选 **`测试模式：若当前无 ≥5x 币种，是否推送 OI CHG 4H 前 5 名测试 TG 频道？`** -> 点击绿色 **Run workflow**。
   - 约 1~2 分钟运行完成后，你的 **`榜单`** 频道就会收到首条格式对齐的测试榜单！此后每小时第 `05` 分云端会自动静默扫描，一旦出现 `1D/2D >= 5x` 的山寨币即刻自动推送到频道。

---

## 可选自定义参数（GitHub Variables 或本地环境变量）

如果想调整阈值，可在 GitHub 仓库 `Settings -> Secrets and variables -> Actions -> Variables` 标签页添加同名变量（不填则使用默认值）：

| 变量名 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `TG_CHAT_ID` | `-1003878866306` | 目标推送频道 / 群组 ID |
| `MIN_MARKET_CAP_USD` | `5000000` | 最小市值门槛（默认 `$5.00m`） |
| `MIN_OI_MULTIPLE` | `5.0` | 触发推送的最小 `1D` 或 `2D` 持仓倍数 |
| `COOLDOWN_HOURS` | `12` | 同一币种防重复刷屏冷却时长（小时） |

---

## 本地调试命令（可选）

```powershell
pip install -r requirements.txt

# 无需 API Key 本地快速预览筛选与消息排版格式
python scanner.py --demo-public --dry-run --test-push-top

# 配置密钥后本地干跑（只打印不发 TG）
$env:COINALYZE_API_KEY="你的Key"
python scanner.py --dry-run --test-push-top
```
