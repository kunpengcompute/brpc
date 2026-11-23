# 版本说明书

## 版本配套说明

### 产品版本信息

<table>
  <tbody>
    <tr><th scope="row">产品名称</th><td>Kunpeng BoostKit</td></tr>
    <tr><th scope="row">产品版本</th><td>此 URMA 补丁快照未标注 BoostKit 产品版本号</td></tr>
    <tr><th scope="row">软件名称</th><td>bRPC</td></tr>
    <tr><th scope="row">软件版本</th><td>1.18.0（源码 RELEASE_VERSION）</td></tr>
  </tbody>
</table>

| 补丁文件 | 源码基线 | 应用后的源码 |
| --- | --- | --- |
| `brpc_urma.patch` | BoostKit `master` @ `82ff823902379eb68b0875ab179995ea6a7627c8` | `dev_brpc_urma` @ `546b65cd8f445405a8726c2c98da19f2586605af` |

### 与操作系统、编译器和CPU配套说明

| 操作系统 | CPU 类型 | 编译器 |
| --- | --- | --- |
| openEuler 24.03 LTS SP3 | AArch64 | GCC 12，支持 C++17 |

URMA 模式需要与内核驱动匹配的 UMDK 用户态库、设备 provider 和互通的 UB 平面。

## bRPC 1.18.0 URMA 补丁

### 更新说明

**新增特性**

| 特性描述 | 更新说明 |
| --- | --- |
| URMA 资源模式 | 新增 pooled 模式，多条连接共享 JFS/JFR。保留每连接独占 Jetty 的 exclusive 模式，通过 `--urma_resource_mode` 选择。 |
| 功能测试 | `ub_test_http` 通过 HTTP 提交回显任务并查询建链、请求和错误计数。 |
| 性能测试 | `ub_test_client` 和 `ub_test_server` 支持 TCP、exclusive URMA 和 pooled URMA；随附矩阵脚本可按消息大小和目标 QPS 批量运行 pooled 测试。 |

## 版本配套文档

### bRPC 1.18.0 URMA 补丁配套文档

| 文档名称 | 内容简介 | 交付形式 |
| --- | --- | --- |
| [安装指南](installation_guide.md) | 应用补丁并编译共享库和两个测试工具。 | 开源仓 |
| [快速入门](quick_start.md) | 运行三种传输模式的双端示例。 | 开源仓 |
| [版本说明书](release_notes.md) | 查看配套环境、源码基线和特性更新。 | 开源仓 |
| [API参考](api_reference.md) | 选择传输模式并配置 URMA 资源。 | 开源仓 |

### 获取文档的方法

可在本分支的[中文文档目录](menu_brpc.md)浏览配套文档。
