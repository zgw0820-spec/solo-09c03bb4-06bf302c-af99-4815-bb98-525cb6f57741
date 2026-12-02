FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY proxy ./proxy
COPY mirror ./mirror

# 代理默认端口 8080；镜像默认端口 8000（command 覆盖）
EXPOSE 8080 8000

CMD ["uvicorn", "proxy.app:app", "--host", "0.0.0.0", "--port", "8080"]
