FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

# Utilisateur dédié non-root (aucun service applicatif ne tourne en root)
RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home app

WORKDIR /app

# Dépendances d'abord : cette couche reste en cache tant que
# requirements.txt ne change pas, même si le code change.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/

USER app

CMD ["python", "src/producer.py"]
