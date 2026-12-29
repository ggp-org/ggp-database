FROM eclipse-temurin:21-jre-noble
WORKDIR /app
RUN groupadd -r ggp && useradd -r -g ggp ggp
COPY ggp-database-2.0.0.jar /app/app.jar
USER ggp
ENV PORT=8080
EXPOSE 8080
ENTRYPOINT ["java", "-XX:+UseContainerSupport", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
