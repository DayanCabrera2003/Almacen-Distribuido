# docker/Dockerfile
FROM python:3.13-slim

WORKDIR /app

# Extra dependency groups to install, e.g. `ray`. Empty builds the gRPC-only image.
ARG EXTRAS=""

# Install dependencies from the manifest alone first. Because the source is not
# copied yet, editing a source file cannot invalidate this layer, so rebuilds
# skip re-downloading every dependency. A stub package satisfies setuptools,
# which needs the package directory to exist at install time.
COPY pyproject.toml ./
RUN mkdir -p almacen && touch almacen/__init__.py \
    && pip install --no-cache-dir ".${EXTRAS:+[$EXTRAS]}" \
    && pip uninstall -y almacen

# Now the real source, and an install that only has to wire up this package.
COPY almacen ./almacen
RUN pip install --no-cache-dir --no-deps .

# Blobs and the SQLite database live here; mounted as a volume per node.
ENV ALMACEN_DATA_DIR=/data
# One JSON object per line, so `docker logs` output can be filtered by event
# and node. Override with -e ALMACEN_LOG_FORMAT=console for readable output.
ENV ALMACEN_LOG_FORMAT=json
RUN mkdir -p /data

# Entry point for the Ray transport (image built with --build-arg EXTRAS=ray).
# The default CMD below still starts a gRPC node.
COPY docker/ray-entrypoint.sh /usr/local/bin/ray-entrypoint.sh
RUN chmod +x /usr/local/bin/ray-entrypoint.sh

EXPOSE 8000 50051

CMD ["uvicorn", "almacen.main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
