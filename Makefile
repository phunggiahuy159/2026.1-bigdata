SHELL := /bin/bash
BIGD_DATA ?= $(HOME)/bigd/data

STRIMZI_VERSION := 1.3.0
MINIO_VERSION := 5.4.0
LAKEKEEPER_VERSION := 0.12.0
MONGODB_VERSION := 0.8.4
REDIS_VERSION := 2.4.8
SPARK_OPERATOR_VERSION := 2.5.2
SPARK_IMAGE_TAG := 3.5.9-2
SPARK_IMAGE := bigd/spark:$(SPARK_IMAGE_TAG)
# Nhiều node (k3s): REGISTRY=reg.local:5000/ PULL_POLICY=IfNotPresent. Mặc định (kind): rỗng và Never.
REGISTRY ?=
PULL_POLICY ?= Never
SPARK_IMAGE_FULL := $(REGISTRY)$(SPARK_IMAGE)
COLLECTOR_IMAGE_NAME = bigd/collector:$(COLLECTOR_TAG)
# Dùng chung khi apply manifest có @SPARK_IMAGE@ và @PULL_POLICY@ (job của P2-P5 gọi như các target dưới đây)
SED_IMAGE = sed -e 's\#@SPARK_IMAGE@\#$(SPARK_IMAGE_FULL)\#' -e 's\#@PULL_POLICY@\#$(PULL_POLICY)\#' $(PROFILE_SPARK) $(SPARK_EXECUTORS_SED)
KIND_CLUSTER ?= bigd
COLLECTOR_TAG ?= $(shell git rev-parse --short HEAD)

# Nhiều node (k3s), mọi biến mặc định giữ kind như cũ. Xem docs/deploy/multinode.md.
#   STORAGE=local-path   PVC động của k3s thay PV hostPath tĩnh (bigd-data)
#   KAFKA_REPLICAS=3     3 broker, replication factor 3, min.insync.replicas 2
#   NODE_PIN=on          nodeSelector theo nhãn bigd.role/<vai>=true (storage, serving, streaming, batch; một node mang được nhiều vai)
STORAGE ?= bigd-data
KAFKA_REPLICAS ?= 1
NODE_PIN ?= off
PINNED := $(filter on,$(NODE_PIN))
LOCAL_PATH := $(filter local-path,$(STORAGE))
# MINIO_MODE=distributed: MinIO nhiều pod, erasure coding (cụm VM; cần STORAGE=local-path). Mặc định standalone như cũ.
MINIO_MODE ?= standalone
MINIO_REPLICAS ?= 3
MINIO_DIST := $(filter distributed,$(MINIO_MODE))
HELM_MINIO_EXTRA = $(call PROFILE_VALUES,minio) $(if $(LOCAL_PATH),--set persistence.storageClass=local-path --set persistence.volumeName=null) $(if $(PINNED),-f deploy/pin/minio$(if $(MINIO_DIST),-distributed).yaml) $(if $(MINIO_DIST),-f deploy/minio/distributed.yaml --set replicas=$(MINIO_REPLICAS))
HELM_CATALOG_EXTRA = $(call PROFILE_VALUES,iceberg-catalog) $(if $(PINNED),-f deploy/pin/iceberg-catalog.yaml)
# MONGO_MODE=replicaset: replica set PSA (primary + secondary + arbiter, mỗi pod một node), mặc định standalone 1 node như cũ.
# Cần STORAGE=local-path; NODE_PIN=on ghim theo nhãn bigd.role/mongo (make vm-label MONGO_MODE=replicaset). Xem docs/deploy/multinode.md.
MONGO_MODE ?= standalone
MONGO_RS := $(filter replicaset,$(MONGO_MODE))
MONGO_ENV = $(if $(MONGO_RS),MONGO_MODE=replicaset )
HELM_MONGO_EXTRA = $(call PROFILE_VALUES,mongodb) $(if $(PINNED),-f deploy/pin/mongodb$(if $(MONGO_RS),-replicaset).yaml)$(if $(MONGO_RS), -f deploy/mongodb/replicaset.yaml)
HELM_REDIS_EXTRA = $(call PROFILE_VALUES,redis) $(if $(PINNED),-f deploy/pin/redis.yaml)
# affinity ghi trên một dòng (flow YAML) để chèn bằng sed; PodTemplate của Strimzi không có nodeSelector
AFFINITY = {nodeAffinity: {requiredDuringSchedulingIgnoredDuringExecution: {nodeSelectorTerms: [{matchExpressions: [{key: bigd.role/$(1), operator: Exists}]}]}}}
KAFKA_LOCAL_SED = -e 's/^    class: bigd-data$$/    class: local-path/' -e '/^    selector:$$/$(COMMA)/^      bigd.volume: kafka$$/d'
# Nhiều broker (KAFKA_REPLICAS>1): rack awareness theo node, và khi NODE_PIN=on mỗi broker một node
# mang nhãn bigd.role/kafka (podAntiAffinity bắt buộc theo hostname); kafkaExporter vẫn ở storage.
KAFKA_MULTI := $(filter-out 1,$(KAFKA_REPLICAS))
KAFKA_BROKER_ROLE := $(if $(KAFKA_MULTI),kafka,storage)
KAFKA_ANTI = podAntiAffinity: {requiredDuringSchedulingIgnoredDuringExecution: [{topologyKey: kubernetes.io/hostname$(COMMA) labelSelector: {matchLabels: {strimzi.io/cluster: bigd-kafka$(COMMA) strimzi.io/pool-name: broker}}}]}
KAFKA_ANTI_PART = $(if $(KAFKA_MULTI),$(COMMA) $(KAFKA_ANTI))
KAFKA_BROKER_AFFINITY = {nodeAffinity: {requiredDuringSchedulingIgnoredDuringExecution: {nodeSelectorTerms: [{matchExpressions: [{key: bigd.role/$(KAFKA_BROKER_ROLE)$(COMMA) operator: Exists}]}]}}$(KAFKA_ANTI_PART)}
KAFKA_RACK_SED = -e '/^    version: 4.2.2$$/a\    rack:\n      topologyKey: kubernetes.io/hostname'
# lite (chạy sau KAFKA_DEMO_SED): broker heap 256m, memory request = limit 768Mi, cpu request 200m (limit 1), topic operator cpu request 50m
KAFKA_LITE_SED = -e 's/^    -Xms: 512m$$/    -Xms: 256m/' -e 's/^    -Xmx: 512m$$/    -Xmx: 256m/' -e 's/^\(      memory:\) 1Gi$$/\1 768Mi/' \
	-e 's/^\(      cpu:\) "1"$$/\1 200m/' -e 's/^\(      cpu:\) "2"$$/\1 "1"/' -e 's/^\(          cpu:\) 100m$$/\1 50m/'
SED_KAFKA = sed -e '' $(if $(DEMO),$(KAFKA_DEMO_SED)) $(if $(LITE),$(KAFKA_LITE_SED)) $(if $(LOCAL_PATH),$(KAFKA_LOCAL_SED)) \
	$(if $(KAFKA_MULTI),-e 's/^  replicas: 1$$/  replicas: $(KAFKA_REPLICAS)/' \
	-e 's/\(offsets.topic.replication.factor\|transaction.state.log.replication.factor\|default.replication.factor\): 1$$/\1: 3/' \
	-e 's/\(transaction.state.log.min.isr\|min.insync.replicas\): 1$$/\1: 2/' $(KAFKA_RACK_SED)) \
	$(if $(PINNED),-e '/^  roles: /a\  template:\n    pod:\n      affinity: $(KAFKA_BROKER_AFFINITY)' -e '/^  kafkaExporter:$$/a\    template:\n      pod:\n        affinity: $(call AFFINITY,storage)')
SED_TOPICS = sed -e '' $(if $(filter-out 1,$(KAFKA_REPLICAS)),-e 's/^  replicas: 1$$/  replicas: $(KAFKA_REPLICAS)/')
# Ghim SparkApplication: spec.nodeSelector; job của P2-P5 gọi `$(SED_IMAGE) $(PIN_STREAMING)` hoặc `$(PIN_BATCH)`
PIN_STREAMING = $(if $(PINNED),-e '/^spec:$$/a\  nodeSelector:\n    bigd.role/streaming: "true"')
# Webhook Spark Operator 2.5.2 từ chối spec.nodeSelector cùng driver/executor.nodeSelector, nên stream-detect và stream-bronze
# (cần ghim riêng driver và executor) KHÔNG dùng PIN_STREAMING mà đặt hết xuống driver và executor:
# driver = streaming + serving (cụm 3 VM: chỉ VM2, để tắt VM còn lại không đứt job); executor = streaming, lite thêm stream-exec.
PIN_STREAM_EXEC_LABELS = $(if $(LITE),\n      bigd.role/stream-exec: "true")
PIN_STREAM = $(if $(PINNED),-e '/^  driver:$$/a\    nodeSelector:\n      bigd.role/streaming: "true"\n      bigd.role/serving: "true"' -e '/^  executor:$$/a\    nodeSelector:\n      bigd.role/streaming: "true"$(PIN_STREAM_EXEC_LABELS)')
PIN_BATCH = $(if $(PINNED),-e '/^spec:$$/a\  nodeSelector:\n    bigd.role/batch: "true"')
PIN_BATCH_POD = $(if $(PINNED),-e '/^    spec:$$/a\      nodeSelector:\n        bigd.role/batch: "true"')
PIN_SERVING_POD = $(if $(PINNED),-e '/^    spec:$$/a\      nodeSelector:\n        bigd.role/serving: "true"')

# PROFILE=demo: cấu hình cho máy ít RAM (tổng khoảng 8 GiB cho phần luôn chạy). Mặc định `default` giữ như cũ.
# Giá trị chưa đo trên cụm; số đo thật làm ở bước chạy thử trên kind nhiều node. Xem docs/deploy/multinode.md.
COMMA := ,
PROFILE ?= default
# PROFILE=lite: demo cộng thêm cấu hình rút gọn cho VM 4 GB RAM (docs/deploy/multinode.md, mục "Bản rút gọn"); mọi chỗ của demo vẫn áp.
DEMO := $(filter demo lite,$(PROFILE))
LITE := $(filter lite,$(PROFILE))
PROFILE_VALUES = $(if $(DEMO),-f deploy/profile/demo/$(1).yaml $(if $(LITE),-f deploy/profile/lite/$(1).yaml))
KAFKA_DEMO_SED = -e 's/^    -Xms: 1536m$$/    -Xms: 512m/' -e 's/^    -Xmx: 1536m$$/    -Xmx: 512m/' -e 's/^\(      memory:\) 3Gi$$/\1 1Gi/'
# SparkApplication: heap 1g thành 768m cho driver và executor; riêng executor stream-detect 2 core, heap 1g, overhead 1536m
# (768m+768m, 1g+768m rồi 1g+1g với 2 core đều bị OOMKilled exit 137 khi chạy thử trên bigd-mn).
# Không đụng stream-bronze (executor 1536m+512m là mức đã sửa sau OOMKilled) và overhead job batch (512m từng bị OOMKilled).
DEMO_SPARK_SED = -e '/^ *driver:/$(COMMA)/^ *executor:/s/memory: 1g\b/memory: 768m/' -e '/^ *executor:/$(COMMA)$$s/memory: 1g\b/memory: 768m/'
DEMO_DETECT_SED = -e '/^ *executor:/$(COMMA)$$s/memory: 768m/memory: 1g/' -e '/^ *executor:/$(COMMA)$$s/memoryOverhead: 1g\b/memoryOverhead: 1536m/'
# lite: driver heap 768m thành 512m (overhead giữ nguyên) và coreRequest nhỏ (driver 250m, executor 500m; coreLimit giữ nguyên) để tổng
# request CPU vừa VM 2 CPU. coreRequest chèn trước dòng `cores:` để các sed sau (đổi cores, coreLimit) vẫn khớp.
LITE_SPARK_SED = -e '/^ *driver:/$(COMMA)/^ *executor:/s/memory: 768m/memory: 512m/' \
	-e '/^ *driver:/$(COMMA)/^ *executor:/s/^\( *\)cores: \(.*\)$$/\1coreRequest: "250m"\n&/' \
	-e '/^ *executor:/$(COMMA)$$s/^\( *\)cores: \(.*\)$$/\1coreRequest: "500m"\n&/'
PROFILE_SPARK = $(if $(DEMO),$(DEMO_SPARK_SED)) $(if $(LITE),$(LITE_SPARK_SED))
DEMO_PREFILTER_SED = -e 's/{name: PREFILTER$(COMMA) value: "0"}/{name: PREFILTER$(COMMA) value: "1"}/'
# Đề xuất của P3 (docs/benchmarks/streaming.md): trigger 30 giây (batch lớn hơn) và executor 2 core
DEMO_TRIGGER_SED = -e 's/{name: TRIGGER_SECONDS$(COMMA) value: "10"}/{name: TRIGGER_SECONDS$(COMMA) value: "30"}/' -e '/^ *executor:/$(COMMA)$$s/cores: 1$$/cores: 2/' -e '/^ *executor:/$(COMMA)$$s/coreLimit: "1"/coreLimit: "2"/'
# STREAM_EXECUTORS>1 (đề xuất của P3, docs/deploy/multinode.md): mỗi executor 1 core (tổng 2 core như cũ), heap 1g,
# overhead 1280m = 2304 MiB mỗi executor. Một executor 2 core vẫn 1g + 1536m như trên.
DEMO_DETECT_MULTI_SED = -e '/^ *executor:/$(COMMA)$$s/cores: 2$$/cores: 1/' -e '/^ *executor:/$(COMMA)$$s/coreLimit: "2"/coreLimit: "1"/' -e '/^ *executor:/$(COMMA)$$s/memoryOverhead: 1536m/memoryOverhead: 1280m/'
# lite, nhiều executor: heap 768m (1g xuống) để 2 executor vừa VM batch 5 GB (mỗi executor 768m + 1280m = 2048 MiB); chưa đo
LITE_DETECT_MULTI_SED = -e '/^ *executor:/$(COMMA)$$s/memory: 1g$$/memory: 768m/'
PROFILE_DETECT = $(if $(DEMO),$(DEMO_DETECT_SED) $(DEMO_PREFILTER_SED) $(DEMO_TRIGGER_SED) $(if $(EXEC_MULTI),$(DEMO_DETECT_MULTI_SED) $(if $(LITE),$(LITE_DETECT_MULTI_SED))))
# Airflow: DAG scamradar_daily (P4) đọc SPARK_PROFILE và MIN_AVAILABLE_MB; ngưỡng demo theo RAM của VM batch (VM3 khoảng 3 GiB)
DEMO_MIN_AVAILABLE_MB ?= 2048
DEMO_AIRFLOW_SED = -e 's/{name: SPARK_PROFILE$(COMMA) value: "default"}/{name: SPARK_PROFILE$(COMMA) value: "demo"}/' -e 's/{name: MIN_AVAILABLE_MB$(COMMA) value: "8192"}/{name: MIN_AVAILABLE_MB$(COMMA) value: "$(DEMO_MIN_AVAILABLE_MB)"}/'
PIN_AIRFLOW_SED = -e 's/{name: SPARK_NODE_PIN$(COMMA) value: "off"}/{name: SPARK_NODE_PIN$(COMMA) value: "on"}/'
PROFILE_AIRFLOW = $(if $(DEMO),$(DEMO_AIRFLOW_SED)) $(if $(PINNED),$(PIN_AIRFLOW_SED))

# Nhiều executor (mặc định 1 = lệnh y như cũ). SPARK_EXECUTORS cho job batch và ML (nằm trong $(SED_IMAGE) nên các
# target deploy-* của P3-P5 không phải sửa); STREAM_EXECUTORS cho stream-detect và stream-bronze (target-specific bên dưới).
# N>1: executor.instances = N và executor.affinity = podAntiAffinity preferred (weight 100, topologyKey hostname,
# spark-role: executor), cùng quy ước với DAG scamradar_daily. sed chỉ đổi trong khối `executor:` (mọi mức thụt lề).
# PROFILE=demo và SPARK_EXECUTORS>1: heap executor batch 512m như DAG, overhead giữ nguyên.
SPARK_EXECUTORS ?= 1
STREAM_EXECUTORS ?= 1
EXEC_N = $(SPARK_EXECUTORS)
EXEC_HEAP_N = $(SPARK_EXECUTORS)
EXEC_MULTI = $(filter-out 1,$(EXEC_N))
EXEC_AFFINITY = affinity: {podAntiAffinity: {preferredDuringSchedulingIgnoredDuringExecution: [{weight: 100$(COMMA) podAffinityTerm: {topologyKey: kubernetes.io/hostname$(COMMA) labelSelector: {matchLabels: {spark-role: executor}}}}]}}
# affinity chèn ngay sau dòng instances (cùng mức thụt lề, trong khối executor) để không tạo pattern space nhiều dòng ở dòng `executor:`
EXEC_INSTANCES_SED = -e '/^ *executor:$$/$(COMMA)$$s|^\( *\)instances: 1$$|\1instances: $(EXEC_N)\n\1$(EXEC_AFFINITY)|'
EXEC_HEAP_SED = -e '/^ *executor:$$/$(COMMA)$$s/^\( *memory:\) 768m$$/\1 512m/'
AIRFLOW_EXEC_SED = $(if $(EXEC_MULTI),-e 's/{name: SPARK_EXECUTORS$(COMMA) value: "1"}/{name: SPARK_EXECUTORS$(COMMA) value: "$(EXEC_N)"}/')
# lite: heap executor batch 512m cả khi một executor (EXEC_BATCH_LITE rỗng cho stream-detect, giữ 1g + 1536m)
EXEC_BATCH_LITE = $(LITE)
SPARK_EXECUTORS_SED = $(if $(EXEC_MULTI),$(EXEC_INSTANCES_SED)) $(if $(and $(DEMO),$(or $(filter-out 1,$(EXEC_HEAP_N)),$(EXEC_BATCH_LITE))),$(EXEC_HEAP_SED))
deploy-stream-detect deploy-stream-bronze: EXEC_N = $(STREAM_EXECUTORS)
deploy-stream-detect deploy-stream-bronze: EXEC_HEAP_N = 1
deploy-stream-detect deploy-stream-bronze: EXEC_BATCH_LITE =

# Cụm thật 3 VM (k3s qua Tailscale). Mọi biến truyền từ dòng lệnh, không ghi IP hay host vào repo:
#   VM1_SSH VM2_SSH VM3_SSH   đích ssh (user@host hoặc alias trong ~/.ssh/config)
#   VM1_IP                    IP Tailscale của VM1 (API server k3s)
# MỌI target vm-* dùng kubeconfig riêng bên dưới, không bao giờ ~/bigd/kube/config (cụm bigd).
VM_KUBECONFIG := $(HOME)/bigd/kube/config-vm
# VM_PROFILE=lite: bản rút gọn cho VM 4 GB (PROFILE=lite, một executor mỗi loại, không Airflow và Grafana); mặc định giữ bản đầy đủ
VM_PROFILE ?= full
VM_LITE := $(filter lite,$(VM_PROFILE))
# MinIO trên cụm VM: lite dùng distributed (một pod mỗi VM mang nhãn bigd.role/minio), full giữ standalone ở VM lưu trữ.
# VM_MINIO_VMS: các VM gắn nhãn minio (mặc định cả 3; "2 3" khi chỉ 2 VM cùng một site), số pod = số VM đó.
VM_MINIO_MODE ?= $(if $(VM_LITE),distributed,standalone)
VM_MINIO_DIST := $(filter distributed,$(VM_MINIO_MODE))
VM_MINIO_VMS ?= 1 2 3
# lite: executor stream-detect x 1 core, anti-affinity preferred, cả VM serving và VM batch mang nhãn stream-exec.
# MinIO distributed thêm một pod mỗi VM nên còn 2 executor (mỗi VM một); MinIO standalone giữ 3 (2 ở VM batch, 1 ở VM serving).
VM_LITE_STREAM_EXECUTORS ?= $(if $(VM_MINIO_DIST),2,3)
VM_MAKE = KUBECONFIG=$(VM_KUBECONFIG) $(MAKE) PROFILE=$(if $(VM_LITE),lite,demo) STORAGE=local-path KAFKA_REPLICAS=3 NODE_PIN=on PULL_POLICY=IfNotPresent$(if $(VM_MINIO_DIST), MINIO_MODE=distributed MINIO_REPLICAS=$(words $(VM_MINIO_VMS))) SPARK_EXECUTORS=$(if $(VM_LITE),1,2) STREAM_EXECUTORS=$(if $(VM_LITE),$(VM_LITE_STREAM_EXECUTORS),2)$(if $(MONGO_RS), MONGO_MODE=replicaset)
# Bố cục nhãn: VM1 storage+kafka; VM2 streaming+serving+batch+kafka; VM3 batch+streaming+kafka
# lite: VM2 streaming+serving+kafka (2 CPU, không batch); VM3 batch+streaming+stream-exec+kafka (executor stream-detect và batch)
VM_ROLES_1 = storage kafka$(if $(MONGO_RS), mongo)
VM_ROLES_2 = $(if $(VM_LITE),streaming serving stream-exec kafka,streaming serving batch kafka)$(if $(MONGO_RS), mongo)
VM_ROLES_3 = $(if $(VM_LITE),batch streaming stream-exec kafka,batch streaming kafka)$(if $(MONGO_RS), mongo)
vm_labels = $(addprefix bigd.role/,$(addsuffix =true,$(1)))
# nhãn minio của VM thứ $(1) khi MinIO distributed: gắn nếu nằm trong VM_MINIO_VMS, ngược lại gỡ
vm_minio_label = $(if $(VM_MINIO_DIST),$(if $(filter $(1),$(VM_MINIO_VMS)), bigd.role/minio=true, bigd.role/minio-))
need = $(if $($(1)),,$(error thiếu biến $(1): truyền từ dòng lệnh, ví dụ $(1)=user@host))
SERVING_TAG ?= $(shell git rev-parse --short HEAD)
SERVING_IMAGE_NAME = bigd/serving:$(SERVING_TAG)
MODEL_TAR ?= $(HOME)/bigd/data/models/domain_clf-v1.tar

# Cụm thử nhiều node bigd-mn. LUÔN dùng kubeconfig riêng, không bao giờ ~/bigd/kube/config (cụm bigd).
MN_CLUSTER := bigd-mn
MN_KUBECONFIG := $(HOME)/bigd/kube/config-mn
MN_MIN_AVAILABLE_KB := 14000000
# MN_KAFKA_REPLICAS=3 để thử 3 broker (mỗi node một broker, +2 GiB RAM); mặc định 1
MN_KAFKA_REPLICAS ?= 1
MN_MAKE = KUBECONFIG=$(MN_KUBECONFIG) $(MAKE) PROFILE=demo STORAGE=local-path NODE_PIN=on PULL_POLICY=IfNotPresent KIND_CLUSTER=$(MN_CLUSTER) $(if $(filter-out 1,$(MN_KAFKA_REPLICAS)),KAFKA_REPLICAS=$(MN_KAFKA_REPLICAS))

.PHONY: help helm-repos render-core storage-dirs secrets deploy-storage deploy-kafka deploy-minio \
	deploy-catalog bootstrap-catalog deploy-topics deploy-mongo deploy-redis deploy-core \
	build-collector load-collector deploy-collector deploy-certstream-server \
	vm-kubeconfig vm-label vm-load vm-load-system vm-deploy vm-status vm-stream-pause vm-stream-resume vm-stream-clean mn-up mn-down mn-load mn-deploy mn-status report slides push-images build-spark load-spark deploy-spark-operator smoke-spark \
	deploy-monitoring grafana airflow-up airflow-down deploy-airflow \
	secrets-stream-detect deploy-stream-detect \
	deploy-stream-bronze deploy-bronze-maintenance bronze-size \
	deploy-collect-schedule collect-on collect-off detect-latency

help:
	@echo "render-core    helm template cho Kafka, MinIO, catalog (không đụng cụm)"
	@echo "storage-dirs   tạo thư mục dữ liệu trên máy chủ (không đụng cụm)"
	@echo "secrets        tạo K8s Secret từ .env, không ghi đè Secret đã có (đụng cụm)"
	@echo "bootstrap-catalog  bootstrap Lakekeeper, tạo warehouse bigd trỏ MinIO (đụng cụm)"
	@echo "deploy-mongo   cài MongoDB (đụng cụm)"
	@echo "deploy-redis   cài Redis (đụng cụm)"
	@echo "deploy-topics  tạo KafkaTopic ct.raw, ct.dlq, ct.scored, alerts.v1 (đụng cụm)"
	@echo "build-collector  docker build image bigd/collector:$(COLLECTOR_TAG) (không đụng cụm)"
	@echo "push-images      docker tag + push image spark và collector lên REGISTRY (nhiều node)"
	@echo "load-collector   kind load image collector vào cụm $(KIND_CLUSTER) (đụng cụm)"
	@echo "deploy-certstream-server  áp certstream-server-rust (nguồn CertStream trong cụm) (đụng cụm)"
	@echo "deploy-collector áp Deployment collector, thay image theo COLLECTOR_TAG (đụng cụm)"
	@echo "deploy-collect-schedule  áp CronJob bật 01:00 và tắt 07:00 (giờ VN) cho certstream-server và collector (đụng cụm)"
	@echo "collect-on     bật tay certstream-server và collector (đụng cụm)"
	@echo "collect-off    tắt tay certstream-server và collector, về 0 replica (đụng cụm)"
	@echo "detect-latency p50/p95/max độ trễ chứng chỉ -> alerts.v1, chỉ đọc; DETECT_MINUTES=15 DETECT_END=now|latest"
	@echo "deploy-stream-bronze  áp SparkApplication stream_bronze (Kafka ct.raw -> bronze.ct_certs) (đụng cụm)"
	@echo "deploy-bronze-maintenance  áp ScheduledSparkApplication dọn bronze hằng ngày (đụng cụm)"
	@echo "bronze-size    in dung lượng bronze, checkpoint và Kafka trên đĩa (chỉ đọc, đụng cụm)"
	@echo "deploy-core    cài namespace, storage, Kafka, MinIO, catalog, topic (đụng cụm)"

helm-repos:
	helm repo add strimzi https://strimzi.io/charts/
	helm repo add minio https://charts.min.io/
	helm repo add lakekeeper https://lakekeeper.github.io/lakekeeper-charts/
	helm repo add groundhog2k https://groundhog2k.github.io/helm-charts/
	helm repo add spark-operator https://kubeflow.github.io/spark-operator
	helm repo update

render-core:
	helm template strimzi strimzi/strimzi-kafka-operator --version $(STRIMZI_VERSION) -n kafka \
		-f deploy/kafka/strimzi-operator-values.yaml > /dev/null
	helm template minio minio/minio --version $(MINIO_VERSION) -n minio \
		-f deploy/minio/values.yaml > /dev/null
	helm template iceberg-catalog lakekeeper/lakekeeper --version $(LAKEKEEPER_VERSION) -n iceberg \
		-f deploy/iceberg-catalog/values.yaml > /dev/null
	helm template mongodb groundhog2k/mongodb --version $(MONGODB_VERSION) -n data \
		-f deploy/mongodb/values.yaml > /dev/null
	helm template redis groundhog2k/redis --version $(REDIS_VERSION) -n data \
		-f deploy/redis/values.yaml > /dev/null
	helm template spark-operator spark-operator/spark-operator --version $(SPARK_OPERATOR_VERSION) \
		-n spark -f deploy/spark-operator/values.yaml > /dev/null

storage-dirs:
	mkdir -p $(BIGD_DATA)
	chmod 0700 $(BIGD_DATA)
	mkdir -p -m 0777 $(BIGD_DATA)/kafka $(BIGD_DATA)/minio $(BIGD_DATA)/catalog-postgres \
		$(BIGD_DATA)/mongodb $(BIGD_DATA)/redis

secrets:
	$(MONGO_ENV)bash deploy/scripts/create-secrets.sh

deploy-storage: storage-dirs
	kubectl apply -f deploy/namespaces.yaml
	kubectl apply -f deploy/storage/$(if $(LOCAL_PATH),local-path,bigd-data).yaml

deploy-kafka:
	helm upgrade --install strimzi strimzi/strimzi-kafka-operator --version $(STRIMZI_VERSION) \
		-n kafka -f deploy/kafka/strimzi-operator-values.yaml $(if $(LITE),-f deploy/profile/lite/strimzi-operator.yaml) --wait --timeout 5m
	$(SED_KAFKA) deploy/kafka/kafka-cluster.yaml | kubectl apply -n kafka -f -
	kubectl wait kafka/bigd-kafka -n kafka --for=condition=Ready --timeout=10m

deploy-minio:
	$(if $(and $(MINIO_DIST),$(if $(LOCAL_PATH),,x)),$(error MINIO_MODE=distributed cần STORAGE=local-path))
	helm upgrade --install minio minio/minio --version $(MINIO_VERSION) -n minio \
		-f deploy/minio/values.yaml $(HELM_MINIO_EXTRA) --wait --timeout 5m

deploy-catalog:
	helm upgrade --install iceberg-catalog lakekeeper/lakekeeper --version $(LAKEKEEPER_VERSION) \
		-n iceberg -f deploy/iceberg-catalog/values.yaml $(HELM_CATALOG_EXTRA) --wait --timeout 10m

bootstrap-catalog:
	bash deploy/scripts/bootstrap-catalog.sh

deploy-topics:
	$(SED_TOPICS) ingestion/kafka/topics.yaml | kubectl apply -f -
	kubectl wait kafkatopic/ct.raw kafkatopic/ct.dlq kafkatopic/ct.scored kafkatopic/alerts.v1 -n kafka \
		--for=condition=Ready --timeout=2m

deploy-mongo: $(if $(MONGO_RS),mongo-rs-check)
	helm upgrade --install mongodb groundhog2k/mongodb --version $(MONGODB_VERSION) -n data \
		-f deploy/mongodb/values.yaml $(HELM_MONGO_EXTRA) --wait --timeout 5m

# Replica set dùng PVC động theo pod, không dùng PV hostPath tĩnh của bigd-data
mongo-rs-check:
	@test -n "$(LOCAL_PATH)" || { echo "MONGO_MODE=replicaset cần STORAGE=local-path"; exit 1; }

deploy-redis:
	helm upgrade --install redis groundhog2k/redis --version $(REDIS_VERSION) -n data \
		-f deploy/redis/values.yaml $(HELM_REDIS_EXTRA) --wait --timeout 5m

report:
	$(MAKE) -C docs/report/latex report

slides:
	$(MAKE) -C docs/slides/latex slides

build-spark:
	docker build -f docker/spark/Dockerfile -t $(SPARK_IMAGE) .

load-spark:
	kind load docker-image $(SPARK_IMAGE) --name $(KIND_CLUSTER)

deploy-spark-operator:
	helm upgrade --install spark-operator spark-operator/spark-operator \
		--version $(SPARK_OPERATOR_VERSION) -n spark -f deploy/spark-operator/values.yaml $(call PROFILE_VALUES,spark-operator) \
		--wait --timeout 5m

# Job thử: tạo, ghi, đọc lại bảng Iceberg trong warehouse bigd (bảng smoke.ping)
smoke-spark:
	kubectl delete sparkapplication smoke-iceberg -n spark --ignore-not-found
	$(SED_IMAGE) $(PIN_BATCH) deploy/spark/smoke-iceberg.yaml | kubectl apply -f -

# Secret stream-detect (namespace spark): chép từ Secret của MongoDB và Redis ở namespace data
secrets-stream-detect:
	$(MONGO_ENV)deploy/scripts/stream-detect-secret.sh

deploy-stream-detect:
	kubectl delete sparkapplication stream-detect -n spark --ignore-not-found
	$(SED_IMAGE) $(PIN_STREAM) $(PROFILE_DETECT) deploy/spark/stream-detect.yaml | kubectl apply -f -

# Prometheus + Grafana (namespace monitoring); dashboard từ deploy/monitoring/dashboards/*.json
deploy-monitoring:
	kubectl apply -f deploy/namespaces.yaml
	kubectl create configmap grafana-dashboards -n monitoring --from-file=deploy/monitoring/dashboards \
		--dry-run=client -o yaml | kubectl apply -f -
	kubectl apply -f deploy/monitoring/monitoring.yaml
	kubectl rollout status deployment/prometheus deployment/grafana -n monitoring --timeout=4m

# Mở Grafana tại http://localhost:3000 (user admin, mật khẩu GRAFANA_ADMIN_PASSWORD trong .env); Ctrl-C để thoát
grafana:
	kubectl port-forward -n monitoring svc/grafana 3000:3000

# Airflow một pod (replicas 0 mặc định). airflow-up bật, airflow-down tắt để nhường RAM.
deploy-airflow:
	kubectl apply -f deploy/namespaces.yaml
	kubectl create configmap airflow-dags -n orchestration --from-file=deploy/airflow/dags --from-file=orchestration/dags \
		--dry-run=client -o yaml | kubectl apply -f -
	$(SED_IMAGE) $(PIN_BATCH_POD) $(PROFILE_AIRFLOW) $(AIRFLOW_EXEC_SED) deploy/airflow/airflow.yaml | kubectl apply -f -

airflow-up: deploy-airflow
	kubectl scale deployment/airflow -n orchestration --replicas=1
	kubectl rollout status deployment/airflow -n orchestration --timeout=6m
	@echo "UI: kubectl port-forward -n orchestration svc/airflow 8080:8080 (http://localhost:8080)"

airflow-down:
	kubectl scale deployment/airflow -n orchestration --replicas=0

deploy-core: deploy-storage secrets deploy-kafka deploy-minio deploy-catalog bootstrap-catalog deploy-topics deploy-mongo deploy-redis

build-collector:
	docker build -f ingestion/Dockerfile -t bigd/collector:$(COLLECTOR_TAG) .

load-collector:
	kind load docker-image bigd/collector:$(COLLECTOR_TAG) --name $(KIND_CLUSTER)

# Đẩy image lên registry (nhiều node): docker tag rồi push, cần REGISTRY=host:port/ (có dấu / cuối)
push-images:
	@test -n "$(REGISTRY)" || { echo "đặt REGISTRY=host:port/ (có dấu / cuối)"; exit 1; }
	docker tag $(SPARK_IMAGE) $(SPARK_IMAGE_FULL)
	docker push $(SPARK_IMAGE_FULL)
	docker tag $(COLLECTOR_IMAGE_NAME) $(REGISTRY)$(COLLECTOR_IMAGE_NAME)
	docker push $(REGISTRY)$(COLLECTOR_IMAGE_NAME)

deploy-collector:
	sed -e 's|bigd/collector:dev|$(REGISTRY)$(COLLECTOR_IMAGE_NAME)|$(if $(REGISTRY),; s|imagePullPolicy: IfNotPresent|imagePullPolicy: $(PULL_POLICY)|)' ingestion/k8s/collector.yaml | kubectl apply -f -
	kubectl rollout status deployment/collector -n ingestion --timeout=3m

# lite: certstream-server (không ghim sẵn) ưu tiên VM lưu trữ cho VM streaming + serving 2 CPU đỡ tải; dùng
# nodeAffinity preferred (không phải nodeSelector) để VM đó chết thì pod chuyển được sang node khác.
CERTSTREAM_LITE_SED = -e '/^    spec:$$/a\      affinity:\n        nodeAffinity:\n          preferredDuringSchedulingIgnoredDuringExecution:\n            - weight: 100\n              preference:\n                matchExpressions:\n                  - {key: bigd.role/storage, operator: In, values: ["true"]}'
deploy-certstream-server:
	$(if $(and $(LITE),$(PINNED)),sed $(CERTSTREAM_LITE_SED) ingestion/k8s/certstream-server.yaml | kubectl apply -f -,kubectl apply -f ingestion/k8s/certstream-server.yaml)
	kubectl rollout status deployment/certstream-server -n ingestion --timeout=5m

deploy-collect-schedule:
	kubectl apply -f ingestion/k8s/collect-schedule.yaml

collect-on:
	kubectl scale --replicas=1 -n ingestion deployment/certstream-server deployment/collector

collect-off:
	kubectl scale --replicas=0 -n ingestion deployment/collector deployment/certstream-server

# Chỉ đọc alerts.v1 (kubectl exec vào broker); KUBECONFIG tuỳ chọn như mọi target. DETECT_END=latest cho dữ liệu cũ
DETECT_MINUTES ?= 15
DETECT_END ?= now
detect-latency:
	PYTHONPATH=.:libs python3 -m jobs.stream_detect.bench.detect_latency --minutes $(DETECT_MINUTES) --end $(DETECT_END)

deploy-stream-bronze:
	kubectl delete sparkapplication stream-bronze -n spark --ignore-not-found
	$(SED_IMAGE) $(PIN_STREAM) jobs/stream_bronze/k8s/stream-bronze.yaml | kubectl apply -f -

# ScheduledSparkApplication: nodeSelector nằm trong spec.template (PIN_BATCH sẽ thêm sai chỗ ở spec).
PIN_BATCH_TEMPLATE = $(if $(PINNED),-e '/^  template:$$/a\    nodeSelector:\n      bigd.role/batch: "true"')
deploy-bronze-maintenance:
	$(SED_IMAGE) $(PIN_BATCH_TEMPLATE) jobs/stream_bronze/k8s/bronze-maintenance.yaml | kubectl apply -f -

# Dung lượng (KB) của warehouse (gồm bronze.ct_certs), checkpoint trên MinIO và dữ liệu Kafka.
# Đo mỗi giờ: 0 * * * * make -C <repo> bronze-size >> ~/bigd/work/p2/bronze-size.log
bronze-size:
	@echo "$$(date -u +%FT%TZ) warehouse_kb=$$(kubectl exec -n minio deploy/minio -- du -sk /export/warehouse | cut -f1)" \
		"checkpoints_kb=$$(kubectl exec -n minio deploy/minio -- du -sk /export/checkpoints | cut -f1)" \
		"kafka_kb=$$(kubectl exec -n kafka bigd-kafka-broker-0 -- du -sk /var/lib/kafka/data | cut -f1)"

# --- Cụm thử nhiều node (kind, 1 control-plane + 2 worker) ---
mn-up:
	@avail=$$(awk '/^MemAvailable:/ {print $$2}' /proc/meminfo); \
	if [ "$$avail" -lt $(MN_MIN_AVAILABLE_KB) ]; then \
		echo "MemAvailable $$avail kB < $(MN_MIN_AVAILABLE_KB) kB: không tạo cụm $(MN_CLUSTER)"; exit 1; fi
	@if kind get clusters 2>/dev/null | grep -qx $(MN_CLUSTER); then echo "cụm $(MN_CLUSTER) đã có"; exit 1; fi
	mkdir -p $(dir $(MN_KUBECONFIG))
	kind create cluster --retain --name $(MN_CLUSTER) --config deploy/kind/bigd-mn.yaml --kubeconfig $(MN_KUBECONFIG) --wait 5m
	KUBECONFIG=$(MN_KUBECONFIG) kubectl taint nodes --all node-role.kubernetes.io/control-plane- || true
	KUBECONFIG=$(MN_KUBECONFIG) kubectl apply -f deploy/kind/local-path-storageclass.yaml
	KUBECONFIG=$(MN_KUBECONFIG) kubectl get nodes -L bigd.role/storage,bigd.role/streaming,bigd.role/serving,bigd.role/batch

mn-down:
	kind delete cluster --name $(MN_CLUSTER) --kubeconfig $(MN_KUBECONFIG)

# Nạp image vào cả 3 node (không cần registry); chạy build-spark build-collector build-serving trước
# (make -f serving/Makefile build-serving). Tag serving do serving/Makefile quyết định.
mn-load:
	kind load docker-image $(SPARK_IMAGE) $(COLLECTOR_IMAGE_NAME) --name $(MN_CLUSTER)
	$(MAKE) -f serving/Makefile load-serving KIND_CLUSTER=$(MN_CLUSTER)

# Nền tảng + stream-detect + collector trên cụm thử (đúng quy trình trong docs/deploy/multinode.md)
mn-deploy:
	$(MN_MAKE) deploy-core deploy-spark-operator secrets-stream-detect deploy-stream-detect \
		deploy-certstream-server deploy-collector
	KUBECONFIG=$(MN_KUBECONFIG) $(MAKE) -f serving/Makefile deploy-serving NODE_PIN=on PULL_POLICY=IfNotPresent REGISTRY= KIND_CLUSTER=$(MN_CLUSTER)

mn-status:
	KUBECONFIG=$(MN_KUBECONFIG) kubectl get pods -A -o wide

# --- Cụm thật 3 VM (k3s qua Tailscale); xem docs/deploy/multinode.md ---
# Lấy kubeconfig từ VM1, trỏ về IP Tailscale của VM1, ghi vào ~/bigd/kube/config-vm (quyền 600)
vm-kubeconfig:
	$(call need,VM1_SSH)$(call need,VM1_IP)
	mkdir -p $(dir $(VM_KUBECONFIG))
	umask 077 && ssh $(VM1_SSH) 'sudo cat /etc/rancher/k3s/k3s.yaml' | sed 's|https://127.0.0.1:6443|https://$(VM1_IP):6443|' > $(VM_KUBECONFIG).tmp
	mv $(VM_KUBECONFIG).tmp $(VM_KUBECONFIG)
	KUBECONFIG=$(VM_KUBECONFIG) kubectl get nodes

# Tên node k3s là hostname (chữ thường) của VM
vm-label:
	$(call need,VM1_SSH)$(call need,VM2_SSH)$(call need,VM3_SSH)
	n1=$$(ssh $(VM1_SSH) hostname | tr 'A-Z' 'a-z') && KUBECONFIG=$(VM_KUBECONFIG) kubectl label node "$$n1" --overwrite $(call vm_labels,$(VM_ROLES_1))$(call vm_minio_label,1)
	n2=$$(ssh $(VM2_SSH) hostname | tr 'A-Z' 'a-z') && KUBECONFIG=$(VM_KUBECONFIG) kubectl label node "$$n2" --overwrite $(call vm_labels,$(VM_ROLES_2))$(if $(VM_LITE), bigd.role/batch-)$(call vm_minio_label,2)
	n3=$$(ssh $(VM3_SSH) hostname | tr 'A-Z' 'a-z') && KUBECONFIG=$(VM_KUBECONFIG) kubectl label node "$$n3" --overwrite $(call vm_labels,$(VM_ROLES_3))$(call vm_minio_label,3)
	KUBECONFIG=$(VM_KUBECONFIG) kubectl get nodes -L bigd.role/storage,bigd.role/streaming,bigd.role/serving,bigd.role/batch,bigd.role/kafka$(if $(VM_LITE),$(COMMA)bigd.role/stream-exec)$(if $(VM_MINIO_DIST),$(COMMA)bigd.role/minio)$(if $(MONGO_RS),$(COMMA)bigd.role/mongo)

# Image Spark chỉ cần ở VM2 và VM3 (chạy driver và executor), collector và serving ở VM2 (nhãn serving).
# Đẩy trực tiếp từ máy này, nén gzip, bỏ qua nếu VM đã có (VM_LOAD_FORCE=--force để ghi đè). Chạy build-spark,
# build-collector, build-serving trước.
vm-load:
	$(call need,VM2_SSH)$(call need,VM3_SSH)
	deploy/k3s/import-image.sh $(VM2_SSH) $(SPARK_IMAGE) $(VM_LOAD_FORCE)
	deploy/k3s/import-image.sh $(VM3_SSH) $(SPARK_IMAGE) $(VM_LOAD_FORCE)
	deploy/k3s/import-image.sh $(VM2_SSH) $(COLLECTOR_IMAGE_NAME) $(VM_LOAD_FORCE)
	deploy/k3s/import-image.sh $(VM2_SSH) $(SERVING_IMAGE_NAME) $(VM_LOAD_FORCE)
	$(if $(filter on,$(VM_LOAD_SYSTEM)),$(MAKE) vm-load-system)

# VM_LOAD_SYSTEM=on: đẩy luôn image hệ thống (VM kéo qua Wi-Fi rất chậm). Danh sách từ deploy/services.yaml qua system-images.py:
# operator Strimzi vào cả 3 VM, image kafka vào mọi node Kafka (cả 3), storage -> VM1, serving -> VM2.
vm-load-system:
	$(call need,VM1_SSH)$(call need,VM2_SSH)$(call need,VM3_SSH)
	uv run --no-project --with pyyaml python deploy/k3s/system-images.py | while read -r role image; do \
		case "$$role" in all|kafka) targets="$(VM1_SSH) $(VM2_SSH) $(VM3_SSH)";; storage) targets="$(VM1_SSH)";; serving) targets="$(VM2_SSH)";; esac; \
		for t in $$targets; do deploy/k3s/import-system-image.sh "$$t" "$$image" || exit 1; done; \
	done

# Nền tảng, stream-detect, collector, serving và mô hình (cần .env cho secrets và file tar mô hình)
vm-deploy:
	@test -f "$(MODEL_TAR)" || { echo "không thấy $(MODEL_TAR): make -f jobs/batch_ml/Makefile model-export (trên cụm bigd, chỉ đọc)"; exit 1; }
	$(VM_MAKE) deploy-core deploy-spark-operator secrets-stream-detect deploy-stream-detect \
		deploy-certstream-server deploy-collector
	KUBECONFIG=$(VM_KUBECONFIG) $(MAKE) -f serving/Makefile deploy-serving NODE_PIN=on PULL_POLICY=IfNotPresent REGISTRY= SERVING_TAG=$(SERVING_TAG)$(if $(MONGO_RS), MONGO_MODE=replicaset)
	KUBECONFIG=$(VM_KUBECONFIG) kubectl patch svc serving -n serving -p '{"spec":{"type":"NodePort","ports":[{"name":"http","port":8501,"nodePort":$(or $(SERVING_NODEPORT),30851)}]}}'
	KUBECONFIG=$(VM_KUBECONFIG) $(MAKE) -f jobs/batch_ml/Makefile model-import MODEL_TAR=$(MODEL_TAR)
	$(MAKE) vm-stream-clean

vm-status:
	KUBECONFIG=$(VM_KUBECONFIG) kubectl get nodes -L bigd.role/storage,bigd.role/streaming,bigd.role/serving,bigd.role/batch,bigd.role/kafka$(if $(VM_LITE),$(COMMA)bigd.role/stream-exec)$(if $(VM_MINIO_DIST),$(COMMA)bigd.role/minio)$(if $(MONGO_RS),$(COMMA)bigd.role/mongo)
	KUBECONFIG=$(VM_KUBECONFIG) kubectl get pods -A -o wide
	@# chỉ báo, không xoá: vm-status là lệnh đọc, người vận hành tự chạy vm-stream-clean
	KUBECONFIG=$(VM_KUBECONFIG) deploy/k3s/stream-clean.sh --dry-run

# Bản rút gọn: batch cần RAM của VM batch nên tạm dừng stream-detect rồi bật lại (checkpoint trên MinIO, đọc tiếp từ offset đã commit)
vm-stream-pause:
	KUBECONFIG=$(VM_KUBECONFIG) kubectl delete sparkapplication stream-detect -n spark --ignore-not-found

vm-stream-resume:
	$(VM_MAKE) deploy-stream-detect

# Xoá executor mồ côi của lần chạy cũ (xem deploy/k3s/stream-clean.sh). Cụm kind thử: make vm-stream-clean VM_KUBECONFIG=<kubeconfig>
vm-stream-clean:
	KUBECONFIG=$(VM_KUBECONFIG) deploy/k3s/stream-clean.sh
