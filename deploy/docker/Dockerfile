# Один Dockerfile на все сервисы: имя сервиса передаётся аргументом сборки.
#   docker build -f deploy/docker/Dockerfile --build-arg SERVICE=payment-service -t payments/payment-service:0.1.0 .
# Jar собирается Maven на хосте (mvn package), в образ только копируется.
#
# База JDK, а не JRE: в образе есть jcmd, чтобы снимать JFR и дампы прямо в поде
# (kubectl exec ... jcmd 1 JFR.start). Цена: образ заметно больше (около 0,9 ГБ). В продакшене
# обычно берут JRE или distroless, а диагностику делают через kubectl debug.
FROM eclipse-temurin:21-jdk

ARG SERVICE
RUN useradd --system --uid 10001 --create-home app
WORKDIR /app
COPY ${SERVICE}/target/${SERVICE}-0.1.0-SNAPSHOT.jar app.jar
USER 10001

# Куча считается от лимита памяти контейнера; при OutOfMemoryError процесс завершается,
# и Kubernetes перезапускает под вместо работы в полуживом состоянии
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError"
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
