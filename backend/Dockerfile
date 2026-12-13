# syntax=docker/dockerfile:1
# Build context: backend/. MODULE picks the service; the default suits single-container hosts.
ARG MODULE=standalone-app

FROM maven:3.10.2-eclipse-temurin-21 AS build
ARG MODULE
WORKDIR /workspace
COPY . .
# Tests run in CI (mvn verify) before any image is built.
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp -q -pl "${MODULE}" -am package -DskipTests \
    && cp "${MODULE}"/target/*-exec.jar /workspace/app.jar \
    && java -Djarmode=tools -jar app.jar extract --layers --destination extracted

FROM eclipse-temurin:21-jre-alpine
RUN addgroup -S -g 10001 app && adduser -S -u 10001 -G app app
WORKDIR /app
# Least to most frequently changing, so code edits only invalidate the last layer.
COPY --from=build /workspace/extracted/dependencies/ ./
COPY --from=build /workspace/extracted/spring-boot-loader/ ./
COPY --from=build /workspace/extracted/snapshot-dependencies/ ./
COPY --from=build /workspace/extracted/application/ ./
USER 10001:10001
EXPOSE 8080 8081
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=60", "-XX:+ExitOnOutOfMemoryError", "-jar", "app.jar"]
