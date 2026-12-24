# SUMO + TraCI kosucusu + karar servisi (tek surecte calisirlar).
FROM python:3.12-slim

# eclipse-sumo tekerleginin ihtiyac duydugu sistem kutuphaneleri
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgl1 libglib2.0-0 libx11-6 libxext6 libxrender1 libgomp1 libexpat1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt eclipse-sumo==1.28.0
COPY . .

ENV SUMO_HOME=/usr/local/lib/python3.12/site-packages/sumo \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "run_sim.py"]
