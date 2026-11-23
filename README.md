# bRPC介绍

[English](README_EN.md)

## 最新消息

- [2026-11-23]  提供 URMA 补丁。以 BoostKit `master` 的 `82ff823902379eb68b0875ab179995ea6a7627c8` 为源码基线，应用后对应 `dev_brpc_urma` 的 `546b65cd8f445405a8726c2c98da19f2586605af`。

## 项目介绍

bRPC是用C++语言编写的工业级RPC框架，常用于搜索、存储、机器学习、广告、推荐等高性能系统。

URMA 补丁支持每连接独占 Jetty（exclusive）和多连接共享 JFS/JFR（pooled），并提供 HTTP 驱动的回显程序 `ub_test_http` 与客户端/服务端基准程序 `ub_test`。两个程序均可使用 TCP 作对照。

## 目录结构

```text
brpc/
├── docs/                    # 项目文档
│   ├── en/                  # 英文文档目录
│   ├── zh/                  # 中文文档目录
│   │   ├── api_reference.md # API参考
│   │   ├── installation_guide.md # 安装指南
│   │   ├── menu_brpc.md     # 中文文档导航
│   │   ├── quick_start.md   # 快速入门
│   │   └── release_notes.md # 版本说明书
│   └── LICENSE              # 文档许可证
├── brpc_urma.patch          # 基于 BoostKit bRPC master 的 URMA 补丁
├── LICENSE                  # 软件许可证
├── README.md                # 中文项目说明
└── README_EN.md             # 英文项目说明
```

## 版本说明

每个发布版本特性变更详细信息，请参见《[版本说明书](docs/zh/release_notes.md)》。

## 快速上手

先按[安装指南](docs/zh/installation_guide.md)获取源码、应用补丁并编译两个测试程序，再按[快速入门](docs/zh/quick_start.md)运行 TCP、exclusive URMA 和 pooled URMA 示例。

## 文档

| 资源名称 | 资源简介 |
| --------- | --------- |
| [安装指南](./docs/zh/installation_guide.md) | 编译和部署 bRPC 共享库及测试程序。 |
| [快速入门](./docs/zh/quick_start.md) | 提供bRPC的快速入门指导。 |
| [版本说明书](./docs/zh/release_notes.md) | 提供bRPC发布版本的基础信息和特性更新信息。 |
| [API参考](./docs/zh/api_reference.md) | 提供接口说明、接口调用示例等。 |

## 免责声明

此代码仓计划参与bRPC软件开源，仅对bRPC部分功能进行性能优化。其中编码风格遵照原生开源软件，继承原生开源软件安全设计，不破坏原生开源软件设计及编码风格和方式。软件的任何漏洞与安全问题，均由相应的上游社区根据其漏洞和安全响应机制解决。请密切关注上游社区发布的通知和版本更新。鲲鹏计算社区对软件的漏洞及安全问题不承担任何责任。

## License

bRPC仓遵循 Apache-2.0许可证，具体请参见[LICENSE文件](LICENSE)。

本项目的文档适用CC-BY 4.0许可证，具体请参见[LICENSE文件](docs/LICENSE)。

## 贡献指南

如果使用过程中有任何问题，或者需要反馈特性需求和bug报告，可以提交issues联系我们，具体贡献方法可参考[这里](https://gitcode.com/boostkit/community/blob/master/docs/contributor/contributing.md)。

## 建议与交流

欢迎大家为社区做贡献。如果有任何疑问或建议，请提交[Issues](https://gitcode.com/boostkit/community/blob/master/docs/contributor/issue-submit.md)，我们会尽快回复。感谢您的支持。

## 致谢

感谢来自社区的每一个PR，欢迎贡献bRPC仓！
