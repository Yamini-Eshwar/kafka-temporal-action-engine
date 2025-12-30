# Liveggage Temporal Workers Dockerfile
# Python 3.13 slim image

FROM python:3.13-slim

# Set working directory
WORKDIR /app

# Install system dependencies
RUN apt-get update && apt-get install -y \
    gcc \
    g++ \
    postgresql-client \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements
COPY requirements.txt .
COPY ../shared/requirements.txt ./shared_requirements.txt

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY app/ ./app/

# Copy shared modules
COPY ../shared/ ./shared/

# Set Python path
ENV PYTHONPATH=/app

# Environment defaults
ENV TASK_QUEUE=action-processing
ENV MAX_CONCURRENT_WORKFLOWS=100
ENV MAX_CONCURRENT_ACTIVITIES=50

# Health check (check if process is running)
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD pgrep -f "python.*worker.py" || exit 1

# Run worker
CMD ["python", "-m", "app.worker"]
