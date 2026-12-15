# docklet-ext-sqlite

[Docklet](https://github.com/docklet-db/docklet-app) 的 SQLite 3 数据库驱动，通过 `rusqlite`（`bundled`）内置最新 SQLite 引擎，**无需安装任何系统库**。预编译发布覆盖 macOS（`arm64` / `x64`）、Linux（`x64`）与 Windows（`x64` / `arm64`）。

## 安装

在 Docklet 的 **设置 → 驱动** 中手动下载安装或升级（永不静默自动更新），也可以本地构建后选择 **从目录安装…**。

## 功能特性

驱动作为独立进程运行，实现 [docklet-driver-api](https://github.com/docklet-db/docklet-driver-api) 协议，支持：

- **灵活打开**：支持本地 SQLite 文件（支持 `~` 路径展开与启动时文件头校验）与 `:memory:` 内存库，测试连接不残留空文件，并在文件与内存库均严格强制只读保护模式。
- **完整元数据**：通过 `sqlite_master` 与 `PRAGMA table_xinfo` / `table_list` 读取表、视图、生成列、复合主键顺序、索引、外键、表与视图触发器、DDL 与导出，自动过滤 FTS5 等虚拟表 shadow 表。
- **查询与事务**：单语句与多语句脚本执行（支持触发器 `BEGIN ... END` 块）、基于 `InterruptHandle` 的即时取消、手动提交 / 自动提交与只读快照事务管理。
- **安全护栏**：`PRAGMA` 只读白名单分类器、`[bracket]` 标识符扫描、非有限浮点与尾部注释 DDL 保护，附带契约与属性测试。

## 本地开发与测试

```sh
cargo test
./scripts/package.sh    # 打包到 dist/sqlite，可在 Docklet 设置里「从目录安装」
```

## 发布

同步更新 `Cargo.toml` 与 `manifest.json` 中的 `version`，推送后打 tag `v<version>`。GitHub Actions 会构建多平台安装包并连同 `driver.json` 发布到 Releases。

## License

[MIT](./LICENSE)
