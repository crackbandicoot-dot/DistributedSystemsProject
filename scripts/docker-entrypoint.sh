#!/bin/sh
set -e

# Start the Docker daemon in the background.
# vfs is the safest default inside a container; override with
# DOCKER_STORAGE_DRIVER=fuse-overlayfs for much better performance if it works.
dockerd \
    --host=unix:///var/run/docker.sock \
    --storage-driver="${DOCKER_STORAGE_DRIVER:-vfs}" \
    >/var/log/dockerd.log 2>&1 &

# Wait for the daemon to become available before starting Ray
i=0
until docker info >/dev/null 2>&1; do
    i=$((i + 1))
    if [ "$i" -ge 30 ]; then
        echo "dockerd failed to start; last log lines:" >&2
        tail -n 50 /var/log/dockerd.log >&2 || true
        exit 1
    fi
    sleep 1
done

echo "dockerd is ready"
echo "loading test image"

#This will make development easier
if docker load -i /app/tests/fixtures/images/test_image.tar
then
    echo "test image loaded"
else
    echo "test image not loaded"
fi

# Hand off to whatever command Compose passes (e.g. `ray start ...`)
exec "$@"