FROM apache/spark:3.5.3-python3
USER root
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir "pandas>=1.5,<2.1" "pyarrow>=12,<18" "numpy<2" "lightgbm>=4.3,<4.7"
