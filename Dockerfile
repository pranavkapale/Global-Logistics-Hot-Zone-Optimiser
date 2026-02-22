FROM bitnamilegacy/spark:3.5.3

USER root

# Install dependencies for spatial processing
RUN apt-get update && apt-get install -y \
    python3-pip \
    build-essential cmake ninja-build \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements and install
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Set work directory
WORKDIR /opt/bitnami/spark/work-dir

# Expose ports
EXPOSE 8080 7077

USER 1001
