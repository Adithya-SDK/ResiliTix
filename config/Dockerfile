FROM python:3.12-slim
WORKDIR /srv
COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir . "fastapi>=0.115,<1" "pydantic>=2,<3"
CMD ["python", "-m", "uvicorn", "src.common.app:build_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
