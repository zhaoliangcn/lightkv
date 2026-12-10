# LightKV 网站

这是为 LightKV 项目创建的静态前端网站（HTML/CSS/原生 JS + Highlight.js）。

> `website/` 目录是站点文件的**唯一权威来源**。仓库根目录早期散落的
> `index.html`、`styles.css`、`README-Web.md`、`docs/API-文档.md` 为旧草稿，
> 内容已过时，请以本目录为准（建议删除旧草稿或在根目录加跳转说明）。

## 访问方式

### 本地访问

将 `website` 目录放在 LightKV 仓库根目录下，直接用浏览器打开 `website/index.html`
即可（代码高亮与字体来自 CDN，需联网；无网络时仅缺少高亮，页面功能正常）。

### 开发服务器

```bash
# Python 3.7+（--directory 参数需要 3.7 及以上）
python -m http.server 8080 --directory website

# 或 Node.js（需要安装 http-server）
npx http-server website
```

访问 `http://localhost:8080`。

## 网站结构

```
website/
├── index.html          # 主页面（导航 / 特性 / 架构 / 性能 / SDK / 快速开始 / 数据类型）
├── styles.css          # 样式（CSS 变量 + 768px / 480px 响应式断点）
├── API-文档.md         # API 文档（与 include/lightkv/ 头文件及 server.cpp 命令表对齐）
├── README.md           # 本文件
└── 修复报告.md         # 修复记录（v2，2026-10）
```

## 网站内容

- **首页**: 介绍 LightKV 的核心特性
- **特性**: 展示核心功能和技术亮点
- **架构**: 系统架构分层图与核心组件说明
- **性能**: 性能测试数据（标注"典型测试数据，实际受硬件影响"）
- **SDK**: 七语言 SDK 代码示例（C++/Go/Python/Node.js/Java/C#/Rust，示例与各 SDK 实际 API 对齐）
- **快速开始**: 三步搭建指南（Linux / macOS / Windows）
- **数据类型**: 已实现的 Redis 数据类型与命令（以 server.cpp 命令表为准）
- **文档**: 链接到 `API-文档.md`

## 技术栈

- HTML5 / CSS3 / JavaScript（原生）
- Highlight.js（CDN 引入，`defer` 加载）

## 更新日志

| 版本 | 日期 | 更新内容 |
|------|------|----------|
| 1.0.0 | 2024-01 | 初始版本，包含完整网站 |
| 2.0 | 2026-10-10 | 代码评审修复：锚点断链、汉堡菜单可见性、CSS 语法、数据类型命令表与真实实现对齐、API 文档按头文件重写、快速开始补 Windows 构建、hero 数字与基准报告对齐 |

## 联系方式

- GitHub: https://github.com/zhaoliangcn/lightkv
- Issue: https://github.com/zhaoliangcn/lightkv/issues
