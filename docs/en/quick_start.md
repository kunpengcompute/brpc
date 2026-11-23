# URMA quick start

Deploy the programs on hosts A and B using the [installation guide](installation_guide.md). A serves requests and B sends them. Run each example once per transport mode.

## Select the transport on both hosts

Open Bash on A and B. Select the same `MODE` on both. For URMA, replace `DEV` and `EID` with the device and EID index allocated to each host. For pooled URMA, select connected devices with CTP support. Stop foreground servers with Ctrl-C before switching modes.

```bash
cd ~/brpc-run
export LD_LIBRARY_PATH="$PWD${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
DEV=udmac0d1e2
EID=0

# TCP
MODE=(--use_urma=false)
# exclusive URMA (uncomment to select)
# MODE=(--use_urma=true --urma_resource_mode=exclusive --urma_device="$DEV" --urma_eid_index="$EID" --urma_buffer_size=4096 --urma_buffer_count=8192)
# pooled URMA (uncomment to select)
# MODE=(--use_urma=true --urma_resource_mode=pooled --urma_device="$DEV" --urma_eid_index="$EID" --urma_large_transfer=auto)
```

The exclusive example uses 4096-byte registered blocks on both hosts. The pooled example uses the default pools and negotiates READ for large messages.

## ub_test_http – run an echo task

Start one process on each host. B receives the HTTP control request and sends business RPCs to A.

```bash
# A
./ub_test_http "${MODE[@]}" --port=28940
```

```bash
# B
./ub_test_http "${MODE[@]}" --port=28941
```

In another Bash shell on B, replace `A_IP` with A's reachable address. The task requests echoes of 64 attachments of 100 KiB each. Look for `completed`, one established connection, 64 completed calls and zero errors.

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

To confirm the data path while the task is running, open `/connections?console=1` on A, select the `baidu_std` connection from B and open `/sockets/<SocketId>?console=1`. An active URMA business socket shows `state=ESTABLISHED`. The management HTTP session uses a separate connection.

## ub_test – run a benchmark point

In the shells where you set `MODE`, start A first, then replace `A_IP` and start B. This point sends 4096-byte Protobuf request and response fields at a target of 500 QPS for 20 seconds.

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

Check that B reports a positive `Total Requests` and zero `Total Errors`, then read `QPS` and `99th-Latency`. On URMA startup, exclusive prints `resource_mode=exclusive` and pooled prints `sge_mode=multi` and `tp=CTP`. The same live socket check is available on A at port 28944.

To automate pooled benchmarks, run `python3 example/ub_test/build_package.py --help` and `python3 example/ub_test/run_ub_test_matrix.py --help` from the patched source tree. The matrix sets `req_size` and `rsp_size` to control the Protobuf field lengths.
