# URMA 快速入门

完成[安装指南](installation_guide.md)中的部署。下面用 A 作服务端、B 作客户端，每种模式各跑一轮。

## 两端选择传输模式

在 A、B 各打开一个 Bash 终端，进入运行目录，并在两端选择同一行 `MODE`。每轮结束后按 Ctrl-C 停止前台服务，再切换模式。把 `DEV` 和 `EID` 改为本机实际分配的设备与 EID 索引，pooled 选用支持 CTP 的互通设备。

```bash
cd ~/brpc-run
export LD_LIBRARY_PATH="$PWD${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
DEV=udmac0d1e2
EID=0

# TCP
MODE=(--use_urma=false)
# exclusive URMA（取消下一行注释以选用）
# MODE=(--use_urma=true --urma_resource_mode=exclusive --urma_device="$DEV" --urma_eid_index="$EID" --urma_buffer_size=4096 --urma_buffer_count=8192)
# pooled URMA（取消下一行注释以选用）
# MODE=(--use_urma=true --urma_resource_mode=pooled --urma_device="$DEV" --urma_eid_index="$EID" --urma_large_transfer=auto)
```

exclusive 示例在两端显式设置 4096 字节注册块。pooled 示例使用默认池容量，并协商大包 READ。TCP 示例用同一套二进制。

## ub_test_http：提交回显任务

A、B 分别启动一个实例。B 的 HTTP 接口接收任务，业务请求从 B 发往 A。

```bash
# A
./ub_test_http "${MODE[@]}" --port=28940
```

```bash
# B
./ub_test_http "${MODE[@]}" --port=28941
```

在 B 另开 Bash 终端。把 `A_IP` 换成 B 可达的 A 地址。以下命令发送 64 个 100 KiB 附件，要求 A 回显，结束时打印计数。预期 `completed`、建链数 1、完成 64 次、错误数 0。

```bash
A_IP=192.0.2.10
API=http://127.0.0.1:28941/ub_test
TASK=$(curl -fsS -H 'Content-Type: application/json' --data-binary @- "$API/start" <<JSON | jq -er '.task_id'
{"servers":["$A_IP:28940"],"thread_num":1,"connection_type":"single","queue_depth":1,
 "expected_qps":4,"test_iterations":64,"test_seconds":0,"attachment_size":102400,
 "echo_attachment":true,"max_retry":0}
JSON
) && while result=$(curl -fsS "$API/result?task_id=$TASK"); do
  if [[ $(jq -r '.status' <<<"$result") != running ]]; then
    jq '{status,error_message,result:(.result | {established_conn_count,total_requests,total_errors})}' <<<"$result"
    break
  fi
  sleep 1
done
```

要确认实际传输路径，在任务运行期间访问 A 的 `/connections?console=1`，选择对端为 B 的 `baidu_std` 业务连接，再访问 `/sockets/<SocketId>?console=1`。URMA 成功建链时可见 `state=ESTABLISHED`。管理 HTTP 和业务 RPC 使用不同连接。

## ub_test：运行性能点

在 A、B 已设置 `MODE` 的终端执行。先启动 A，再在 B 替换 `A_IP` 并启动客户端。示例的 Protobuf 请求和响应各为 4096 字节，目标为 500 QPS，持续 20 秒。

```bash
# A
./ub_test_server "${MODE[@]}" --port=28944 --rsp_size=4096
```

```bash
# B
A_IP=192.0.2.10
./ub_test_client "${MODE[@]}" --servers="$A_IP:28944" --req_size=4096 \
  --expected_qps=500 --queue_depth=10 --initial_tokens=0 --test_seconds=20 \
  --connect_timeout_ms=6000 --rpc_timeout_ms=2000 --max_retry=0 --dummy_port=0
```

先确认 B 输出的 `Total Requests` 大于 0、`Total Errors` 为 0，再查看 `QPS` 和 `99th-Latency`。URMA 两端的启动日志中，exclusive 会打印 `resource_mode=exclusive`，pooled 会打印 `sge_mode=multi` 和 `tp=CTP`。运行期间也可在 A 的 28944 端口按上节方法检查业务连接。

批量测试 pooled 模式时，在补丁后的源码根目录运行 `python3 example/ub_test/build_package.py --help` 和 `python3 example/ub_test/run_ub_test_matrix.py --help`，查看打包、部署、选择 QPS 和消息大小的参数。矩阵使用 `req_size` 和 `rsp_size` 控制 Protobuf 字段长度。
