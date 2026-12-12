# 私人 AI 数字服务价格雷达 V1.0 — 云端长期运行部署指南（0元 · 零本地环境）

本仓库为完整的 **云端网站前端 + 云端定时抓取后端 + 10表 SQLite 数据库** 架构，上传至 GitHub 后无需任何电脑本地环境，关闭浏览器后依然每 6 小时在云端自动联网刷新并累积历史价格。

## 3 分钟上线步骤（全程浏览器操作）

1. **新建 GitHub 仓库**
   - 登录 GitHub，新建仓库（如 `ai-price-radar`）。
   - 若希望免费启用 GitHub Pages 长期访问网址，请设为 **Public**（本系统仅存储公开商品价格，不含任何账号密码、Cookie 或私人凭据）；或使用 GitHub Pro / Cloudflare Pages 绑定 **Private** 私有仓库。
2. **上传压缩包内全部文件**
   - 解压 `ai_service_price_radar_v1_cloud.zip`，将根目录内全部文件（务必包含 `.github/workflows/radar_refresh.yml`、`backend/`、`data/`、`docs/`、`requirements.txt`）上传到仓库 `main` 分支。
3. **开启云端定时任务权限（GitHub Actions）**
   - 进入仓库 `Settings → Actions → General → Workflow permissions`；
   - 勾选 **Read and write permissions** 并保存（允许云端定时任务把最新 `data/radar.db` 与 `docs/data/radar_snapshot.json` 自动写回仓库）；
   - 进入仓库 `Actions` 标签页，启用 `AI 数字服务价格雷达 - 云端定时与手动刷新`，点击一次 **Run workflow** 即可验证首次云端真机抓取。
4. **开启永久访问网址（GitHub Pages）**
   - 进入仓库 `Settings → Pages`；
   - `Source` 选 **Deploy from a branch**，`Branch` 选 **`main`**，文件夹选 **`/docs`**，点击 Save；
   - 等待 1 分钟，即可获得长期访问网址：`https://<你的GitHub用户名>.github.io/ai-price-radar/`（Windows、Android、iPhone 浏览器均可直接访问）。
5. **可选：在网页内一键触发云端手动刷新**
   - 在 GitHub 个人设置 `Developer settings → Fine-grained tokens` 生成仅限本仓库、权限为 `Actions: Read and write` 的 Token；
   - 打开你的雷达网站右上角 **「☁️ 云端配置」**，填入 `用户名/仓库名` 和 Token 后保存。之后每次在网页点击 **「🔄 立即刷新数据」**，就会真实触发云端 Actions 后台任务并自动拉取最新数据库快照。
