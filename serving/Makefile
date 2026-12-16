# Mục tiêu build/nạp/triển khai ứng dụng Streamlit. Chạy từ gốc repo:
#   make -f serving/Makefile build-serving load-serving deploy-serving
# (Makefile gốc thuộc P1; muốn gọi bằng `make deploy-serving` thì thêm `include serving/Makefile` ở đó.)
SERVING_TAG ?= $(shell git rev-parse --short HEAD)
KIND_CLUSTER ?= bigd
# Nhiều node (k3s): REGISTRY=reg.local:5000/ PULL_POLICY=IfNotPresent (có dấu / cuối). Mặc định (kind): rỗng.
REGISTRY ?=
PULL_POLICY ?= IfNotPresent
SERVING_IMAGE := bigd/serving:$(SERVING_TAG)

.PHONY: build-serving load-serving push-serving deploy-serving serving-secret init-mongo-indexes

build-serving:
	docker build -f serving/Dockerfile -t $(SERVING_IMAGE) .

load-serving:
	kind load docker-image $(SERVING_IMAGE) --name $(KIND_CLUSTER)

push-serving:
	@test -n "$(REGISTRY)" || { echo "đặt REGISTRY=host:port/ (có dấu / cuối)"; exit 1; }
	docker tag $(SERVING_IMAGE) $(REGISTRY)$(SERVING_IMAGE)
	docker push $(REGISTRY)$(SERVING_IMAGE)

serving-secret:
	bash serving/scripts/serving-secret.sh

deploy-serving: serving-secret
	sed 's|bigd/serving:dev|$(REGISTRY)$(SERVING_IMAGE)|$(if $(REGISTRY),; s|imagePullPolicy: IfNotPresent|imagePullPolicy: $(PULL_POLICY)|)' serving/k8s/serving.yaml | kubectl apply -f -
	kubectl rollout status deployment/serving -n serving --timeout=3m
