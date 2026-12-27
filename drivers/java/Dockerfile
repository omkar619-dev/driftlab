# The image the Java driver runs from. It pins what runs, the way a .mod file
# does for a Go driver: both base images by digest here, and kafka-clients and
# every other library by exact version in pom.xml. The tag names the version of
# kafka-clients. From the repository's root:
#
#	docker build -t driftlab-java:4.4.0 drivers/java
#	bin/driftlab-run -scenario leader-kill-live -- docker run --rm -i --network host driftlab-java:4.4.0
#
# The brokers' client listeners are on the host's 127.0.0.1 (deploy/kafka.yaml),
# so the container needs the host's network.

# Compiles the driver and runs its tests, on the same Java it will run on, so a
# driver that fails its tests never becomes an image. The cache mount keeps what
# Maven downloads for the next build, and out of the image.
FROM maven:3.10.3-eclipse-temurin-25@sha256:76d19431f9ac48f100fc7b0ba10590c643816dfbe302edc8edeca954c4772cbd AS build
WORKDIR /src
COPY pom.xml .
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp verify

# What runs: Java, the jar and its libraries.
FROM eclipse-temurin:25.0.5.1_2-jre@sha256:daac5882d913911e9e6a8636545b89fa774963a97a2f18f57825d288246ff15a
COPY --from=build /src/target/lib /driver/lib
COPY --from=build /src/target/driftlab-java.jar /driver/
USER nobody
ENTRYPOINT ["java", "-jar", "/driver/driftlab-java.jar"]
