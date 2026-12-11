FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY packages/recorder/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY packages/ packages/
COPY infra/schema.sql /app/infra/schema.sql

RUN useradd --create-home recorder && chown -R recorder /app
USER recorder

CMD ["python", "-m", "packages.recorder.run", "--bootstrap"]
