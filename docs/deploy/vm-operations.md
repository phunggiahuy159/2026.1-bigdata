# Operating the three-VM cluster: start, set up, demo, stop

Everything here runs **on the three VMs themselves**: a terminal on any VM and a browser on the laptops.
The VMs form one k3s cluster and work together; no other machine is needed.

- What each web UI shows and what to click: [`demo-guide.md`](demo-guide.md).
- How the cluster was first built: [`multinode.md`](multinode.md).

## 1. The machines

| VM | Laptop | Roles (node labels `bigd.role/*`) | Main pods |
|---|---|---|---|
| vm1 | A | k3s server (control plane), storage, kafka | Kafka broker, MinIO, Iceberg catalog, CT server and collector, Airflow, Grafana |
| vm2 | A | streaming, stream-exec, batch, kafka | Kafka broker, two `stream_detect` executors, nightly batch jobs |
| vm3 | B | streaming, serving, stream-exec, kafka | Kafka broker, `stream_detect` driver and one executor, MongoDB, Redis, Streamlit, Prometheus |

- Each VM runs Ubuntu 24.04 with 4 vCPU and about 4.9 GB RAM. The cluster is k3s v1.37.4.
- The VMs reach each other over Tailscale. Flannel runs on top of it, so the cluster works whether or not
  the laptops share a LAN.
- The two laptops should still sit on one fast network. Pod-to-pod traffic between the laptops is slower
  than inside one laptop, and Kafka feels it first (Section 6).
- VirtualBox settings that matter:
  - **Network:** Bridged Adapter on the adapter actually in use (Wi-Fi or Ethernet).
  - **Host:** Hyper-V turned off on the Windows host. VirtualBox on top of Hyper-V stalls the VM for about
    60 s every few minutes.

## 2. Start

1. Power on **vm1, then vm2, then vm3**. vm1 is the control plane, so the agents find it already up.
2. Log in to any VM. `kubectl` works for the normal user on all three VMs; its config is
   `~/.kube/config`, set in `~/.bashrc`.
3. Run:

   ```bash
   ~/scamradar/demo-up.sh
   ```

   It takes about 5 minutes and is safe to run again. It does five things:

   1. Waits for 3 `Ready` nodes.
   2. Waits for at least 2 of the 3 Kafka brokers.
   3. Restarts the CT server so it reads from the current end of each Certificate Transparency log. Without
      this, it would replay every certificate issued while the VMs were off, at about 2,500/s, and the
      speed layer would fall minutes behind.
   4. Clears the `stream_detect` checkpoints and restarts the job. The Spark Operator resubmits it, and it
      starts from the newest Kafka offsets.
   5. Prints the status screen (Section 3).
4. Wait 5–10 more minutes. Then the alert feed shows certificates issued a few minutes earlier, and Grafana
   has enough points to draw lines.

## 3. Status screen

```bash
~/scamradar/status.sh
```

It shows four things:
- the three nodes;
- which VM runs each main pod (Kafka brokers, MinIO, CT server, Spark driver and executors, MongoDB, Redis,
  Streamlit, Airflow, Grafana, Prometheus);
- certificates per second entering Kafka (`ct.raw`);
- the five web UI links, built from this VM's own address.

A NodePort answers on every VM, so any VM's address works for every UI.

## 4. During the demo: commands worth typing

Run these on any VM:

```bash
kubectl get nodes -o wide                                  # three VMs, one cluster
kubectl get pods -A -o wide | grep -E 'kafka-broker|stream-detect|mongodb|minio|serving'
kubectl get sparkapplication -n spark                      # stream-detect RUNNING
kubectl logs -n spark stream-detect-driver --tail=20       # micro-batch progress, per-brand totals
kubectl get kafkatopic -n kafka                            # ct.raw, ct.scored, alerts.v1, ...
kubectl exec -n kafka bigd-kafka-broker-0 -c kafka -- \
  /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic ct.raw   # run twice: offsets grow
```

Points to make with these commands:
- The Kafka brokers sit on three different VMs.
- The Spark driver is on vm3. Its three executors, one core each, are two on vm2 and one on vm3.
- MongoDB and Streamlit are on vm3.
- MinIO and the CT feed are on vm1.

Then open the web UIs from a laptop browser: `http://<VM address>:<port>`. The ports are in
[`demo-guide.md`](demo-guide.md), Section 1.

## 5. Stop

1. Shut down **vm3, then vm2, then vm1**, either with `sudo poweroff` in each VM or with VirtualBox
   *Close → Send the shutdown signal*.
2. Do not use *Power off*.
3. Do not use *Save the machine state*. A saved VM resumes with its CT position from hours ago and replays
   the gap (Section 2, step 3).

Cluster state is kept across a shutdown:
- MongoDB data, Iceberg tables in MinIO, and Kafka topics;
- the deployments, including the NodePorts of the web UIs.

Prometheus keeps its data only while its pod runs, so Grafana's graphs start again from the next boot.

## 6. If something looks wrong

| Symptom | Cause | What to do |
|---|---|---|
| A Kafka broker stays `0/1` for more than 10 minutes; its log repeats `still catching up` and `request timeout` | The network between the laptops is too slow for that broker to fetch the metadata log within the 2 s KRaft timeout | Put the laptops on one fast network (Ethernet, or close to the router), then `kubectl delete pod <broker> -n kafka`. Kafka keeps working on 2 of 3 brokers in the meantime. |
| The feed shows no alert newer than 15 minutes | `demo-up.sh` was not run after a long shutdown, or the speed layer is still catching up | Run `~/scamradar/demo-up.sh`, wait 5 minutes. `kubectl logs -n spark stream-detect-driver --tail=5` should show batches finishing. |
| Streamlit shows `ServerSelectionTimeoutError` | MongoDB on vm3 is busy or just restarted | Reload the page after 30 s; check `kubectl get pods -n data`. |
| A pod is `ImagePullBackOff` | Images were loaded onto the VMs in advance, and the VMs' own internet is too slow to pull | Check that the pod's image is one the VM has: `sudo k3s crictl images` on that VM. |
| `stream-detect-exec-3` is `Pending` | vm2 has room for two executors; the third needs the label `bigd.role/stream-exec=true` on vm3 | `kubectl label node <vm3 node> bigd.role/stream-exec=true` (node name from `kubectl get nodes`). The pod starts within a minute. With two executors the speed layer falls behind the feed (Section 7). |
| A UI link does not open | The browser's machine cannot reach the VM, or the service lost its NodePort after a redeploy | Use a laptop on the same LAN or tailnet as the VMs. Restore the port with the `kubectl patch` lines in [`demo-guide.md`](demo-guide.md), Section 8. |

## 7. How this cluster was deployed

The demo cluster is `make vm-deploy` with one non-default setting, plus Airflow and monitoring added by hand.
Commands run from a machine with the VM kubeconfig ([`multinode.md`](multinode.md)):

```bash
make vm-label VM_PROFILE=lite                              # needs VM1_SSH..VM3_SSH; stream-exec on the batch and serving VMs
make vm-deploy VM_PROFILE=lite VM_MINIO_MODE=standalone    # 3 stream_detect executors
make PROFILE=lite deploy-monitoring airflow-up             # not part of vm-deploy
```

- **`VM_MINIO_MODE=standalone`:** one MinIO pod, on vm1. With `VM_PROFILE=lite` the default is distributed
  MinIO, one pod per VM; that leaves room for only two `stream_detect` executors (`VM_LITE_STREAM_EXECUTORS` in
  the `Makefile`). Standalone gives three executors of one core (768 MiB heap + 1,280 MiB overhead each). On
  27 December two executors processed about 700 records/s and fell behind a feed of 590–910/s; three processed
  1,613–1,653 records/s while catching up and then kept up, with alert latency p50 109 s
  ([`docs/benchmarks/streaming.md`](../benchmarks/streaming.md), last section).
- **Airflow and monitoring:** `vm-deploy` installs neither. After `airflow-up` and `deploy-monitoring`, the pods
  were pinned with `kubectl patch` (`nodeSelector`): Airflow and Grafana on vm1, Prometheus on vm3, because
  vm2 has no memory left. Grafana's limits were raised to 1 CPU and 768 MiB; with the manifest's CPU limit it
  failed its readiness probe on the busy vm1.
- **Web UI ports:** `vm-deploy` sets only the Streamlit NodePort (30851). The MinIO console, Airflow, Grafana
  and Prometheus ports are the `kubectl patch` lines in [`demo-guide.md`](demo-guide.md), Section 8.
- **Running the nightly DAG on this cluster:** Airflow was started without `NODE_PIN=on`, so the DAG does not
  pin its jobs to the batch VM (`SPARK_NODE_PIN=off`). Its memory guard (`MIN_AVAILABLE_MB`, 2048) reads the
  free memory of the node Airflow runs on, vm1, which is usually below that. Set `SPARK_NODE_PIN=on` and lower
  `MIN_AVAILABLE_MB` before triggering it, and stop `stream_detect` first: each batch step needs about 3 GiB on
  vm2. On these VMs the steps silver, features, gold and graph ran one by one on 19 December; score failed while
  vm3 was unreachable, and campaigns and timeseries have not run here.
