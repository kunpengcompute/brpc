# About bRPC

[中文](README.md)

## Latest news

- [2026-11-23] The URMA patch applies to BoostKit bRPC `master` at `82ff823902379eb68b0875ab179995ea6a7627c8` and reproduces `dev_brpc_urma` at `546b65cd8f445405a8726c2c98da19f2586605af`.

## Project overview

bRPC is a C++ RPC framework for applications such as search, storage and machine learning. The patch supports a dedicated Jetty per connection (exclusive) and shared JFS/JFR queues (pooled). It includes an HTTP-driven echo test and a client/server benchmark. Both can use TCP for comparison.

## Directory structure

```text
brpc/
├── docs/
│   ├── en/
│   │   ├── api_reference.md
│   │   ├── installation_guide.md
│   │   ├── menu_brpc.md
│   │   ├── quick_start.md
│   │   └── release_notes.md
│   ├── zh/
│   └── LICENSE
├── brpc_urma.patch
├── LICENSE
├── README.md
└── README_EN.md
```

## Version information

See the [release notes](docs/en/release_notes.md) for the source revisions, environment and changes.

## Getting started

Apply the patch and build the shared library and binaries using the [installation guide](docs/en/installation_guide.md). Run the TCP, exclusive URMA and pooled URMA examples using the [quick start](docs/en/quick_start.md).

## Documentation

| Resource | Description |
| --- | --- |
| [Installation guide](docs/en/installation_guide.md) | Build and deploy the bRPC shared library and both test programs. |
| [Quick start](docs/en/quick_start.md) | Run an echo task or a benchmark on two hosts. |
| [Release notes](docs/en/release_notes.md) | Identify the source snapshot and review its features. |
| [API reference](docs/en/api_reference.md) | Select a transport and configure URMA resource sharing. |

## Disclaimer

This repository provides optimizations for bRPC and follows the upstream project's coding style and security design. The upstream community handles vulnerabilities under its security response process. Follow the upstream project's security notices. The Kunpeng Computing Community disclaims liability for software vulnerabilities and security issues.

## License

The software uses [Apache-2.0](LICENSE). The documentation uses [CC BY 4.0](docs/LICENSE).

## Contributing

See the [BoostKit contribution guide](https://gitcode.com/boostkit/community/blob/master/docs/contributor/contributing.md) for submitting changes and reporting bugs.

## Feedback and discussion

For questions and feature requests, see the [issue submission guide](https://gitcode.com/boostkit/community/blob/master/docs/contributor/issue-submit.md).

## Acknowledgments

Thank you to the bRPC community and its contributors.
