# API参考

## URMA 模式与接口

业务程序在 `brpc::ChannelOptions::socket_mode` 和 `brpc::ServerOptions::socket_mode` 选择 `brpc::SOCKET_MODE_URMA`。进程启动参数 `--urma_resource_mode=exclusive` 为每条连接分配 Jetty，`--urma_resource_mode=pooled` 让多条连接共享发送和接收队列。使用 TCP 时选择 `brpc::SOCKET_MODE_TCP`。打上补丁后可在源码的 `docs/cn/urma.md` 查看握手、内存池和队列参数。
