FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN useradd --create-home --uid 1000 app

WORKDIR /app

# Optimisation du cache de build : les dépendances sont copiées et installées
# AVANT le code source. Modifier le code ne relance donc pas le pip install.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY --chown=app:app src/ ./src/

USER app

EXPOSE 3001

CMD ["uvicorn", "src.main:app", "--host", "0.0.0.0", "--port", "3001"]
