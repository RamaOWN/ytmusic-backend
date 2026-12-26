FROM python:3.12-slim

# yt-dlp butuh JavaScript runtime (Deno) untuk memecahkan challenge YouTube
COPY --from=denoland/deno:bin /deno /usr/local/bin/deno

# Hugging Face Spaces menjalankan container sebagai user UID 1000
RUN useradd -m -u 1000 user
ENV HOME=/home/user \
    PYTHONUNBUFFERED=1
WORKDIR /home/user/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && pip install --no-cache-dir -U "yt-dlp[default]"

COPY --chown=user main.py .
USER user

EXPOSE 7860
# --no-access-log: supaya ?key=... tidak ikut tercatat di log
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "7860", "--no-access-log"]
