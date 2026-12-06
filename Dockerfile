FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[demo]"

COPY examples/fastapi-demo ./demo
WORKDIR /app/demo

EXPOSE 8000 8001
# Default: the Order Service. docker-compose overrides this for the Payment Service.
CMD ["uvicorn", "order_service:app", "--host", "0.0.0.0", "--port", "8000"]
