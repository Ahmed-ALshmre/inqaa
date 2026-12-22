FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DISABLE_CLIP=1 \
    SALES_RUNTIME_MODE=all

WORKDIR /app

# Screenshots from video ads, reels and customer videos.
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY account_app ./account_app

EXPOSE 5000

CMD ["sh", "-c", "gunicorn --chdir account_app app:app --bind 0.0.0.0:${PORT:-5000} --workers 1 --threads 4 --timeout 120"]
