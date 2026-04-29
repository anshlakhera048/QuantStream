FROM eclipse-temurin:17-jre-alpine
RUN apk add --no-cache docker-cli
WORKDIR /app
COPY target/*.jar app.jar
EXPOSE 8088
ENTRYPOINT ["java", "-jar", "app.jar"]
