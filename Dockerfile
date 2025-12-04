FROM python:3.9-slim

RUN pip install flask -i https://mirrors.aliyun.com/pypi/simple/ && \
    rm -rf /var/lib/apt/lists/*

COPY app.py /app.py

CMD ["python", "/app.py"]
