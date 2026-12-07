# URMA transport API

Select `brpc::SOCKET_MODE_URMA` through `brpc::ChannelOptions::socket_mode` on the client and `brpc::ServerOptions::socket_mode` on the server. Use `brpc::SOCKET_MODE_TCP` for TCP.

Set `--urma_resource_mode=exclusive` for a dedicated Jetty per connection, or `--urma_resource_mode=pooled` for shared send and receive queues. Both endpoints must select the same mode for URMA. See `docs/cn/urma.md` in the patched source for the handshake, memory pools and queue settings.
