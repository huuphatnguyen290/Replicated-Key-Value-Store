FROM maven:3.9.11-eclipse-temurin-21 AS build
WORKDIR /src
COPY pom.xml ./
COPY modules ./modules
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp -pl modules/server -am -DskipTests package

FROM eclipse-temurin:21-jre-jammy
RUN groupadd --gid 10001 quorumkv && useradd --uid 10001 --gid 10001 quorumkv \
    && install -d -o 10001 -g 10001 /var/lib/quorumkv
COPY --from=build /src/modules/server/target/server-*-all.jar /opt/quorumkv/server.jar
USER 10001:10001
ENV QKV_DATA=/var/lib/quorumkv
EXPOSE 50051 7001 9101
ENTRYPOINT ["java", "-XX:+ExitOnOutOfMemoryError", "-jar", "/opt/quorumkv/server.jar"]
