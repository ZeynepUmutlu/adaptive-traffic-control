# SUMO (basliksiz) + TraCI sim runner: trafik-ham'a yazar, adaptif modda sinyal-komutlari'ni uygular
FROM python:3.12-slim

# eclipse-sumo ikilileri ekran olmadan calissa da bu kutuphanelere baglidir
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgl1 libx11-6 libxext6 libxrender1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
# SUMO surumu deneylerle ayni tutulur (sonuclarin tekrarlanabilmesi icin)
# matplotlib: experiments/plots.py rapor grafikleri icin
RUN pip install --no-cache-dir -r /tmp/requirements.txt eclipse-sumo==1.29.0.1 matplotlib==3.9.2

ENV SUMO_HOME=/usr/local/lib/python3.12/site-packages/sumo \
    PYTHONUNBUFFERED=1
ENV PATH="${SUMO_HOME}/bin:${PATH}"

# Build sirasinda SUMO'nun calistigini dogrula (eksik kutuphane varsa burada patlar)
RUN sumo --version | head -1

WORKDIR /app
CMD ["python", "producer/sim_runner.py", "--help"]
