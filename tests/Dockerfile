# Image des scripts de test (injection de cas limites, données historiques,
# empreinte des consolidations).
# Lancée à la demande : docker compose --profile tests run --rm service-tests
FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN groupadd --system --gid 10001 app \
 && useradd --system --uid 10001 --gid app --no-create-home app

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py ./

USER app

CMD ["python", "inject_edge_cases.py"]
