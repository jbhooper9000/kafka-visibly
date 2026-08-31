# Multi-stage: the host never needs Java or Gradle installed.
FROM gradle:8.9-jdk21 AS build
WORKDIR /app
COPY settings.gradle build.gradle ./
COPY src ./src
RUN gradle --no-daemon test installDist

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /app/build/install/kafka-visibly-streams /app
ENTRYPOINT ["/app/bin/kafka-visibly-streams"]
