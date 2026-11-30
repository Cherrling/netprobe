# systemd 示例（可选）

这些文件仅供已有宿主机二进制部署参考；主要交付方式仍为 Docker。
不包含自动安装、创建账号或修改宿主机网络设置的脚本。

`netprobe.service` 假定以下资源已由管理员准备：

- 专用非 root 用户及组 `netprobe`。
- 二进制 `/usr/local/bin/netprobe`。
- 配置 `/etc/netprobe/config.yaml`，可参考仓库的 `config.example.yaml`。
  建议 root 所有、netprobe 组可读，权限 `0640`。
- 环境文件 `/etc/netprobe/netprobe.env`，参考 `netprobe.env.example`，
  使用独立节点的 ClickHouse INSERT 账号密码。建议 root 所有、权限 `0600`；
  systemd 在切换服务身份前读取此文件。不要提交真实密码。

将 unit 放到 `/etc/systemd/system/netprobe.service` 后，可手动执行：

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now netprobe.service
sudo systemctl status netprobe.service
sudo journalctl -u netprobe.service -f
```

`StateDirectory=netprobe` 会创建归服务账号所有的 `/var/lib/netprobe`。
程序在其中创建私有的 `spool` 子目录。配套 YAML 使用
`spool.directory: /var/lib/netprobe/spool`；如果改用其他路径，需同步调整
unit 的可写目录。`ProtectSystem=strict` 下 StateDirectory 仍可写。
配置、CA 证书应位于 `/etc/netprobe`，不要放在被 `ProtectHome` 隐藏的家目录。

默认 unit 不授予 capabilities，配套配置使用 `runtime.icmp_mode: ping`。
ICMP ping socket 要求服务组的 GID 落在主机 `net.ipv4.ping_group_range`
允许范围内；管理员应检查该设置，示例不会自动修改它。仅 TCP 探测不需要
ICMP 权限。需要 raw ICMP 时，可将 `raw-icmp.conf.example` 放到注释所示的
覆盖目录，并把 YAML 的 `icmp_mode` 改为 `raw`，只增加 `CAP_NET_RAW`。

`TimeoutStopSec=30s` 应长于 YAML 的 `runtime.shutdown_timeout`（默认 15s），
给程序停止调度、处理未完成结果和落盘留出时间。超时后 systemd 可能强制终止
进程，尚未持久化的观测不能保证恢复。修改配置或环境文件后需要重启服务；
程序不支持热重载，因此示例没有 `ExecReload`。

示例不执行数据库迁移。首次运行前需由管理员单独应用 `netprobe migrate`
输出的 SQL；正常服务账号只需 INSERT 权限。

验证范围：已用 systemd 255 的 `systemd-analyze verify` 检查 unit 语法；
检查时仅在临时副本中把尚未安装的二进制路径替换为 `/usr/bin/true`。
没有在当前宿主机安装或启动服务；真实账号、ping socket 权限和服务生命周期
仍需在使用方主机验证。
