FROM python:3.11-slim

WORKDIR /app

# Install system dependencies for confluent-kafka
RUN apt-get update && apt-get install -y \
    librdkafka-dev \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Install pipenv
RUN pip install pipenv

# Copy Pipfile
COPY Pipfile /app/

# Install Python dependencies
RUN pipenv install --deploy --ignore-pipfile

# Copy application code
COPY app.py /app/

# Create sample_data directory (will be mounted at runtime)
RUN mkdir -p /app/sample_data

CMD ["pipenv", "run", "python", "app.py"]
