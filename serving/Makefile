# Mục tiêu build/nạp/triển khai ứng dụng Streamlit. Chạy từ gốc repo:
#   make -f serving/Makefile build-serving load-serving deploy-serving
# (Makefile gốc thuộc P1; muốn gọi bằng `make deploy-serving` thì thêm `include serving/Makefile` ở đó.)
SERVING_TAG ?= $(shell git rev-parse --short HEAD)
KIND_CLUSTER ?= bigd

.PHONY: build-serving load-serving deploy-serving serving-secret init-mongo-indexes

build-serving:
	docker build -f serving/Dockerfile -t bigd/serving:$(SERVING_TAG) .

load-serving:
	kind load docker-image bigd/serving:$(SERVING_TAG) --name $(KIND_CLUSTER)

serving-secret:
	bash serving/scripts/serving-secret.sh

deploy-serving: serving-secret
	sed 's|bigd/serving:dev|bigd/serving:$(SERVING_TAG)|' serving/k8s/serving.yaml | kubectl apply -f -
	kubectl rollout status deployment/serving -n serving --timeout=3m
