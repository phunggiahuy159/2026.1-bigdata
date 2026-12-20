# Image ứng dụng Streamlit. Build từ gốc repo: docker build -f serving/Dockerfile -t bigd/serving:<tag> .
# (make -f serving/Makefile build-serving). Chỉ kèm mã ứng dụng và dữ liệu mẫu; không kèm test.
FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN pip install --no-cache-dir "streamlit==1.66.1" "pymongo==4.18.3" "redis==5.3.1" \
    && useradd --uid 10002 --no-create-home serving
WORKDIR /app
COPY serving/__init__.py serving/__init__.py
COPY serving/app serving/app
USER 10002
EXPOSE 8501
ENTRYPOINT ["python", "-m", "streamlit", "run", "serving/app/main.py", \
    "--server.headless=true", "--server.address=0.0.0.0", "--server.port=8501", \
    "--browser.gatherUsageStats=false", "--server.enableXsrfProtection=true"]
