# The programs the any-chip checks run: the same public versions for each processor.
FROM python:3.12.12-slim-bookworm
RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends gcc make libc6-dev ffmpeg curl ca-certificates >/dev/null && rm -rf /var/lib/apt/lists/*
RUN pip install -q --no-cache-dir --extra-index-url https://download.pytorch.org/whl/cpu \
    numpy==2.3.5 scipy==1.16.3 scikit-learn==1.7.2 numba==0.62.1 pytest==8.4.2 hypothesis==6.142.1 onnxruntime==1.23.2 'torch==2.9.1+cpu'
RUN curl -fsSL https://github.com/facebook/zstd/releases/download/v1.5.7/zstd-1.5.7.tar.gz -o /zstd.tgz \
    && echo "eb33e51f49a15e023950cd7825ca74a4a2b43db8354825ac24fc1b7ee09e6fa3  /zstd.tgz" | sha256sum -c
COPY bench.py /bench.py
