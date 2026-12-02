FROM python:3.11-slim
WORKDIR /app
COPY cloud/requirements-web.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY pyproject.toml app.py /app/
COPY src /app/src
COPY sql /app/sql
RUN pip install --no-deps -e .
ENV OC_RESULTS=/tmp/pems-gold OC_LIVE=/tmp/pems-live
CMD ["sh","-c","streamlit run app.py --server.address=0.0.0.0 --server.port=${PORT:-8080} --server.headless=true --global.developmentMode=false"]
