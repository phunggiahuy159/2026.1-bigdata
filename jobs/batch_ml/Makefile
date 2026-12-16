# Mô hình cho cụm mới (P5). Chạy từ gốc repo:
#   make -f jobs/batch_ml/Makefile model-export                      # đọc từ cụm đang trỏ tới (chỉ đọc)
#   KUBECONFIG=~/bigd/kube/config-mn make -f jobs/batch_ml/Makefile model-import
#   make -f jobs/batch_ml/Makefile demo-train DAY=2026-12-16 NODE_PIN=on
# (Makefile gốc thuộc P1; file này đứng riêng như serving/Makefile.)
MODEL_TAR ?= $(HOME)/bigd/data/models/domain_clf-v1.tar
MODEL_PATH ?= s3a://models/domain_clf/v1
DAY ?= $(shell date -u -d yesterday +%F)
# Mặc định giống Makefile gốc: lấy tag image từ đó, REGISTRY rỗng và Never (kind)
SPARK_IMAGE_TAG ?= $(shell sed -n 's/^SPARK_IMAGE_TAG := //p' Makefile)
REGISTRY ?=
PULL_POLICY ?= Never
NODE_PIN ?= off
STEP_TIMEOUT ?= 1500
BATCH_YAML := jobs/batch_ml/k8s/batch-ml.yaml
BATCH_PIN = $(if $(filter on,$(NODE_PIN)),-e '/^spec:$$/a\  nodeSelector:\n    bigd.role/batch: "true"')
# $(1)=tên app, $(2)=mảng đối số JSON
SED_STEP = sed -e 's\#@SPARK_IMAGE@\#$(REGISTRY)bigd/spark:$(SPARK_IMAGE_TAG)\#' -e 's\#@PULL_POLICY@\#$(PULL_POLICY)\#' -e 's\#@NAME@\#$(1)\#' -e 's\#@ARGS@\#$(2)\#' $(BATCH_PIN) $(BATCH_YAML)

.PHONY: model-export model-import demo-train demo-score

# (a) Xuất mô hình đã train: chỉ GET từ MinIO của cụm hiện tại, ghi một file tar ngoài repo
model-export:
	uv run --no-project --with boto3 python -m jobs.batch_ml.model_transfer export --out $(MODEL_TAR)
	@ls -l $(MODEL_TAR)

# Nạp file tar vào MinIO của cụm đích (KUBECONFIG chọn cụm); tạo bucket models nếu chưa có
model-import:
	@test -f "$(MODEL_TAR)" || { echo "không thấy $(MODEL_TAR): chạy model-export trước"; exit 1; }
	uv run --no-project --with boto3 python -m jobs.batch_ml.model_transfer import --tar $(MODEL_TAR)

# (b) Huấn luyện ngay trên cụm: label rồi train trên feature của ngày DAY (silver.domain_features phải có ngày đó).
# Giữ driver/executor 1g như batch-ml.yaml (bước train đã bị OOMKilled khi hạ heap).
demo-train:
	$(call RUN_STEP,batch-ml-label,["label"$(COMMA)"--start"$(COMMA)"$(DAY)"$(COMMA)"--end"$(COMMA)"$(DAY)"])
	$(call RUN_STEP,batch-ml-train,["train"$(COMMA)"--model-path"$(COMMA)"$(MODEL_PATH)"])

# Chấm điểm ngày DAY bằng mô hình ở MODEL_PATH (cần Secret mongodb-app-uri ở namespace spark)
demo-score:
	$(call RUN_STEP,batch-ml-score,["score"$(COMMA)"--day"$(COMMA)"$(DAY)"$(COMMA)"--model-path"$(COMMA)"$(MODEL_PATH)"])

COMMA := ,
define RUN_STEP
kubectl -n spark delete sparkapplication $(1) --ignore-not-found
$(call SED_STEP,$(1),$(2)) | kubectl apply -f -
t=0; while [ $$t -lt $(STEP_TIMEOUT) ]; do \
  s=$$(kubectl -n spark get sparkapplication $(1) -o jsonpath='{.status.applicationState.state}' 2>/dev/null); \
  [ "$$s" = COMPLETED ] && { echo "$(1): COMPLETED"; break; }; \
  [ "$$s" = FAILED ] && { echo "$(1): FAILED"; exit 1; }; \
  sleep 10; t=$$((t+10)); done; [ $$t -lt $(STEP_TIMEOUT) ] || { echo "$(1): quá $(STEP_TIMEOUT) giây"; exit 1; }
endef
