# syntax=docker/dockerfile:1

FROM eclipse-temurin:25-jdk AS build
WORKDIR /workspace

COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
COPY common-events/pom.xml common-events/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY order-processor/pom.xml order-processor/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
RUN chmod +x mvnw && ./mvnw -q -pl order-processor -am dependency:go-offline

COPY common-events/src common-events/src
COPY order-processor/src order-processor/src
RUN ./mvnw -q -pl order-processor -am package -DskipTests

FROM eclipse-temurin:25-jre AS runtime
WORKDIR /app
RUN useradd --system --create-home appuser
USER appuser

COPY --from=build /workspace/order-processor/target/order-processor.jar app.jar

EXPOSE 8082
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
