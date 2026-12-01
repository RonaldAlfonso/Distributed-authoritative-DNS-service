# The console of the P18 DNS service, with the Ray prototype inside: the only thing to install on the machine is Docker.
#
# Build it from the root of the repository (the context has to hold src/ and ui/):
#
#     docker build -f ui/Dockerfile -t p18-console .
#
# Run it with the port published on the loopback of the host only (see ui/README.md for the why of every flag):
#
#     docker run --rm --init --stop-timeout 60 -p 127.0.0.1:8080:8080 -v p18-data:/data p18-console
#
# Ray prints a warning that /dev/shm is small (Docker gives 64 MB) and keeps its object store on the disk of the container. It made no difference to
# this prototype: see "With Docker" in ui/README.md for what was measured. --shm-size=8g only silences the warning.
# The base image is pinned by its digest, so that it cannot change under the build: that tag is Python 3.10.22 on Debian 13 (trixie) today.
FROM python:3.10-slim@sha256:6ff506466f8b1e981719b468cc0023b8ef000b983cdec0eafe119d01f379e31d

# dig, for the "dig" button of the console. The prototype itself needs nothing but Python and Ray.
RUN apt-get update \
 && apt-get install -y --no-install-recommends dnsutils \
 && rm -rf /var/lib/apt/lists/*

# The one dependency of the prototype, at the version that it was tested with, and its own dependencies at the versions of constraints.txt.
COPY ui/constraints.txt /tmp/constraints.txt
RUN pip install --no-cache-dir -c /tmp/constraints.txt ray==2.60.0 && rm /tmp/constraints.txt

# Not root: the group keeps its keys and files in /data, which a volume can hold.
RUN useradd --create-home --uid 10001 p18 && mkdir /data && chown p18 /data
WORKDIR /app
COPY --chown=p18 src ./src
COPY --chown=p18 ui ./ui
USER p18

# PYTHONPATH makes the prototype usable without the console too: docker run --entrypoint python p18-console -m p18.adapters.ray_demo ...
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
VOLUME /data
EXPOSE 8080

# It listens on every interface of the container, and the host publishes the port on its loopback. Only the token and the check of the Host header
# protect it, so never publish it as -p 8080:8080. Another port of the host: add --public-port N after the name of the image.
ENTRYPOINT ["python", "ui/server.py", "--bind", "0.0.0.0", "--port", "8080", "--dir", "/data", "--no-open"]
