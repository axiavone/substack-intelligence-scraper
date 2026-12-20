FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /usr/src/app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY .actor ./.actor
COPY src ./src

RUN useradd --create-home --shell /bin/bash apify \
    && chown -R apify:apify /usr/src/app

USER apify

CMD ["python3", "-m", "src.main"]
