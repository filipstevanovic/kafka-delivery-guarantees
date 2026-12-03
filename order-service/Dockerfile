# syntax=docker/dockerfile:1

# ---- Build stage: compiles the whole reactor, but only needs to run once per module thanks
# to Docker layer caching on the ~/.m2 repository copy step below. ----
FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace

COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
COPY common-events/pom.xml common-events/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY order-processor/pom.xml order-processor/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
RUN chmod +x mvnw && ./mvnw -q -pl order-service -am dependency:go-offline

COPY common-events/src common-events/src
COPY order-service/src order-service/src
RUN ./mvnw -q -pl order-service -am package -DskipTests

# ---- Runtime stage: no JDK, no Maven, no source - just the jar. ----
FROM eclipse-temurin:25-jre AS runtime
WORKDIR /app
RUN useradd --system --create-home appuser
USER appuser

COPY --from=build /workspace/order-service/target/order-service.jar app.jar

EXPOSE 8081
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
