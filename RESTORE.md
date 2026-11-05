# 浪浪复盘网站：备份与换电脑恢复

备份仓库：https://github.com/yzl-yang/bitlanglang-replay （私有）。

## 保留范围

- `src/`：界面、回放、模拟交易、测试、图片，以及网站使用的交易数据（包含 4808 笔交割单的评估结果）。
- `functions/`、`wrangler.jsonc`、Vite/TypeScript 配置：Cloudflare Pages + R2 的服务端路由及构建配置。桶名与账户标识不是登录凭证。
- `package.json`、`pnpm-lock.yaml`、`pnpm-workspace.yaml`：依赖和锁定版本。
- `public*` 中的静态图片、说明图、返佣标识、Pages 路由规则。
- `validation/` 顶层脚本、测试、流程说明、模板和 `normalized/` 交易输入；以及项目说明、计划。

不上传依赖、构建产物、`.codex-tmp`、`.wrangler`、环境变量文件、私钥、运行日志、验证中间产物、旧备份、Excel 原件和大量历史 K 线。`.gitignore` 使用允许目录和排除规则；新增顶层目录时需人工判断是否应纳入。提交前仍应检查 `git diff --cached`，忽略规则不能代替敏感信息检查。

## 换电脑恢复并继续开发（不部署）

1. 安装 Git、Node.js 和 pnpm，并用自己的 GitHub 账户登录（浏览器凭据管理器或 `gh auth login`）。本次验证环境：Node.js 26.3.0、pnpm 11.3.0；锁文件格式 v9。优先使用相同版本复现。
2. 在 PowerShell 执行：

```powershell
git clone https://github.com/yzl-yang/bitlanglang-replay.git
cd bitlanglang-replay
pnpm install --frozen-lockfile
pnpm exec vite --config vite.restore.config.ts
```

打开 http://127.0.0.1:4173/ 。该恢复配置使用备份中的本地源码与交易数据，将 `/data/` 的读取请求代理到现有站点 https://replay123.pages.dev ，无需 Cloudflare 密钥，也不会写入线上网站。K 线回放仍需要能连接 Binance 的网络环境。

构建检查及本地预览：

```powershell
pnpm exec tsc --noEmit --lib 'ES2022,DOM,DOM.Iterable'
pnpm exec vite build --config vite.restore.config.ts
pnpm exec vite preview --config vite.restore.config.ts
```

`pnpm test` 可以运行现有测试；部分历史数据验收依赖未备份的完整 K 线、执行回执或外部原始文件，因此源码备份不保证所有历史数据测试可离线通过。原 README 中的 `pnpm dev` / `pnpm run build` 使用 `public-runtime`，新克隆缺少行情缓存时请先用上面的恢复配置。

当前源码中的一个测试使用了 `Array.at()`，而原 `tsconfig.json` 的库版本是 ES2020，因此直接执行 `pnpm exec tsc -b` 会在 `src/usePaperTrading.test.tsx:21` 报错。上面的类型检查命令临时指定 ES2022；保留了原项目文件，不在备份任务中修改业务代码。

## 历史行情与云端账号

本仓库是源码和必要交易数据备份，不是全量离线行情镜像。线上历史行情保存在 Cloudflare R2 的 `bitlanglang-history-prod` 桶，由 Pages 项目 `replay123` 的 `HISTORY_BUCKET` 绑定读取。只要保留 Cloudflare 账户、Pages 项目和 R2 数据，换电脑后可以继续读取。

如果 R2 或现有线上站点同时丢失，GitHub 中没有那些被排除的 K 线，无法保证逐字节还原旧行情快照。可参考 README 与 `validation/` 脚本重新取得、验证并构建历史行情，但交易所后续是否仍提供旧数据并无保证。需要完整离线灾备时，应另行给 R2/历史行情和原始 Excel 做独立备份，不要塞入 Git。

GitHub 登录、Cloudflare 登录、API token、原始 Excel 和浏览器本地的模拟交易/绘图/设置应分别保管；本备份不包含它们。建议为 GitHub、Cloudflare 保留两步验证恢复码。Python 数据重建脚本另需 Python，部分导入/验证脚本使用 `openpyxl`，Python 测试使用 `pytest`。

生产壳构建命令是 `pnpm exec vite build --config vite.cloudflare.config.ts`，输出 `dist-pages/`；后续正式发布还需重新登录 Cloudflare、确认 R2 绑定，并单独授权执行部署。本次备份不创建部署工作流，也不连接 GitHub 自动发布。

## 以后更新备份

在项目目录执行：

```powershell
git status --short
git add .
git diff --cached --stat
git diff --cached
git commit -m "Backup latest project changes"
git push
```

确认暂存文件中没有密码、密钥、个人原始表格和大量行情文件再提交。只有执行并成功完成 `git push` 后，新修改才进入 GitHub 备份；本次没有设置自动定时备份。无需每次新建仓库，也不要强制推送覆盖历史。
