FROM python:3.14.11-slim

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src/ src/
RUN --mount=type=cache,target=/root/.cache/pip python -m pip install . \
    "pipecat-ai==1.18.0" "uvicorn>=0.46.0" "pytest>=8" "pytest-asyncio>=0.24"

COPY tests/integration/test_echo.py tests/integration/
CMD ["python", "-m", "pytest", "-v", "--tb=short", "-o", "asyncio_default_fixture_loop_scope=function", "tests/integration"]
