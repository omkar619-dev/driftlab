# The image the Python driver runs from. It pins what runs, the way a .mod file
# does for a Go driver: Python's own image by digest here, and kafka-python by
# exact version and checksum in a requirements file. The tag names the version
# of kafka-python. From the repository's root:
#
#	docker build -t driftlab-python:3.0.13 drivers/python
#	bin/driftlab-run -scenario leader-kill-live -- docker run --rm -i --network host driftlab-python:3.0.13
#
# The same driver runs on kafka-python 2.3.3, whose defaults are weaker
# (DESIGN.md, The Python driver), from an image of its own:
#
#	docker build -t driftlab-python:2.3.3 --build-arg VERSION=2.3.3 drivers/python
#
# The brokers' client listeners are on the host's 127.0.0.1 (deploy/kafka.yaml),
# so the container needs the host's network.

# 3.13 is the newest Python that both versions of kafka-python list.
FROM python:3.13.18-slim-trixie@sha256:8ecf205d1da0963036b80808e1d91b2a92c6eb305ecf9e663b5b4934e33d0f1f
WORKDIR /driver
# The version of kafka-python, one that has a requirements file here.
ARG VERSION=3.0.13
COPY requirements-$VERSION.txt ./
RUN pip install --no-cache-dir --disable-pip-version-check --root-user-action=ignore --require-hashes -r requirements-$VERSION.txt
# The tests run on the way, so a driver that fails them never becomes an image.
COPY driver.py test_driver.py ./
RUN python -B -m unittest -v
USER nobody
ENTRYPOINT ["python", "driver.py"]
