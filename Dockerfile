FROM python:3.12-slim

WORKDIR /srv
COPY pyproject.toml README.md ./
COPY app ./app
RUN pip install --no-cache-dir ".[temporal]"

EXPOSE 8080
# One image, one entrypoint per consumer: override CMD (or set APP_CONSUMER)
# per deployment with printer | temporal | transformer.
ENTRYPOINT ["consumer"]
CMD ["printer"]
