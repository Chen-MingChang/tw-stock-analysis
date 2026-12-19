FROM python:3.12-slim

ENV TZ=Asia/Taipei \
    STOCK_NO_BROWSER=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY index.html server_with_proxy.py setup_retail_balance.py fetch_mtx_total_oi.py ./

EXPOSE 8000

CMD ["python", "server_with_proxy.py"]
