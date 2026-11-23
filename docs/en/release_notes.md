# Release notes

## Version compatibility

### Product versions

<table>
  <tbody>
    <tr><th scope="row">Product name</th><td>Kunpeng BoostKit</td></tr>
    <tr><th scope="row">Product version</th><td>This URMA snapshot does not specify a BoostKit product version.</td></tr>
    <tr><th scope="row">Software name</th><td>bRPC</td></tr>
    <tr><th scope="row">Software version</th><td>1.18.0 (from RELEASE_VERSION in the source tree)</td></tr>
  </tbody>
</table>

| Patch | Source baseline | Patched source |
| --- | --- | --- |
| `brpc_urma.patch` | BoostKit `master` at `82ff823902379eb68b0875ab179995ea6a7627c8` | `dev_brpc_urma` at `546b65cd8f445405a8726c2c98da19f2586605af` |

### Operating system, compiler and CPU

| Operating system | CPU architecture | Compiler |
| --- | --- | --- |
| openEuler 24.03 LTS SP3 | AArch64 | GCC 12 with C++17 support |

URMA requires UMDK userspace libraries and a device provider compatible with the kernel driver, plus a physically connected UB plane between endpoints.

## bRPC 1.18.0 URMA patch

### Changes

**Features**

| Feature | Description |
| --- | --- |
| URMA resource modes | Pooled mode shares JFS/JFR queues across connections. Exclusive mode retains a dedicated Jetty for each connection. Select the mode with `--urma_resource_mode`. |
| Functional tests | `ub_test_http` accepts echo tasks over HTTP and reports connection, request and error counts. |
| Benchmarks | `ub_test_client` and `ub_test_server` support TCP, exclusive URMA and pooled URMA. The matrix script runs pooled benchmarks across message sizes and target QPS values. |

## Version documentation

### Documents for the bRPC 1.18.0 URMA patch

| Document | Description | Availability |
| --- | --- | --- |
| [Installation guide](installation_guide.md) | Apply the patch and build the shared library and both test programs. | Repository |
| [Quick start](quick_start.md) | Run two-host examples in all three transport modes. | Repository |
| [Release notes](release_notes.md) | Check the environment, source revisions and changes. | Repository |
| [API reference](api_reference.md) | Select a transport and configure URMA resources. | Repository |

### Getting the documentation

Browse the [English documentation index](menu_brpc.md) on this branch.
