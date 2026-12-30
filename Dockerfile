# Container image for the ECS Express workload type. The Lambda adapter
# (index.py) is unaffected; this serves the Flask app on port 8000.
FROM public.ecr.aws/docker/library/python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements-container.txt .
RUN pip install --no-cache-dir -r requirements-container.txt
COPY app.py container_app.py worker.py ./
COPY services ./services
RUN useradd --uid 10001 --no-create-home app
USER 10001
EXPOSE 8000
# DavDeploy probes this path over HTTPS after each deploy.
LABEL tech.davdeploy.health-path="/healthz"
LABEL tech.davdeploy.runtime-capabilities='["polly-synthesize-speech"]'
# DavDeploy's worker blueprint runs this command beside the web service when
# the app needs background jobs.
LABEL tech.davdeploy.worker-command='["python","worker.py"]'
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "2", "--access-logfile", "-", "container_app:app"]
