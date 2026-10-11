FROM python:3.11-slim
ARG INSTALL_VAD=false
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1

RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements-vad.txt ./
RUN pip install -r requirements.txt

# VAD packages are big (torch), so install only when asked.
RUN if [ "$INSTALL_VAD" = "true" ]; then \
      pip install torch --index-url https://download.pytorch.org/whl/cpu && \
      pip install -r requirements-vad.txt ; \
    fi

COPY app ./app
COPY scripts ./scripts
