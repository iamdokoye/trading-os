FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

COPY scripts/requirements-probe.txt scripts/requirements-probe.txt
RUN pip install --no-cache-dir -r scripts/requirements-probe.txt

COPY scripts/probe_publicnode.py scripts/probe_publicnode.py

# Run as a non-root user; probe_output is a mounted volume
RUN useradd --create-home probe && mkdir -p /app/probe_output && chown -R probe /app
USER probe

CMD ["python", "scripts/probe_publicnode.py", "--check", "grpc", "--duration", "21600"]
