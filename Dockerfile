FROM python:3.14.11-slim

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir .
COPY config ./config

# A named volume mounted at /data inherits this ownership.
RUN useradd --system --no-create-home daq && mkdir /data && chown daq /data
USER daq

ENTRYPOINT ["daq-mq-bridge"]
