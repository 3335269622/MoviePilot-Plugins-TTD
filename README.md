# MoviePilot-Plugins-TTD

MoviePilot V3 第三方插件仓库，当前包含：

- [TTD 搜索转存](plugins.v3/ttdsubscribe/README.md)：通过 TgtoDrive (TTD) OpenAPI 按关键词搜索网盘资源并转存到 115 / 123 / 光鸭。在微信（微信 ClawBot / 企业微信）里发片名或 `/ttd 片名` 搜索 TTD 全部可用来源（REO / 观影 / 插件站点），回复序号转存；不做订阅自动追更。

## 使用

1. Fork 或新建 GitHub 仓库，把本目录内容（`package.v3.json`、`plugins.v3/`）推送到 `main` 分支。
2. 在 MoviePilot「插件市场 → 设置 → 插件仓库（`PLUGIN_MARKET`）」中添加仓库地址，例如：

   ```
   你的GitHub账号/MoviePilot-Plugins-TTD
   ```

3. 刷新插件市场，安装「TTD 搜索转存」，按插件 README 配置 TTD 地址与 OpenAPI 令牌。

## 目录结构

```
package.v3.json                     # V3 插件市场索引
plugins.v3/
  ttdsubscribe/
    __init__.py                     # 插件主类 TtdSubscribe
    matcher.py                      # 搜索结果解析、集数覆盖与候选排序
    ttd_client.py                   # TTD OpenAPI 客户端（标准库 urllib）
    README.md                       # 插件使用说明
```

## 版本

- `2.0.0` 移除订阅自动追更功能，更名为「TTD 搜索转存」，仅保留关键词搜索与选序号转存（要求 MoviePilot `>=3.0.0`）
- `1.1.0` 新增微信等渠道关键词搜索与选序号转存
- `1.0.0` 初始版本（含订阅自动追更）
