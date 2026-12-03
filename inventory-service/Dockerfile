# syntax=docker/dockerfile:1

FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace

COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
COPY common-events/pom.xml common-events/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY order-processor/pom.xml order-processor/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
RUN chmod +x mvnw && ./mvnw -q -pl inventory-service -am dependency:go-offline

COPY common-events/src common-events/src
COPY inventory-service/src inventory-service/src
RUN ./mvnw -q -pl inventory-service -am package -DskipTests

FROM eclipse-temurin:25-jre AS runtime
WORKDIR /app
RUN useradd --system --create-home appuser
USER appuser

COPY --from=build /workspace/inventory-service/target/inventory-service.jar app.jar

EXPOSE 8083
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
