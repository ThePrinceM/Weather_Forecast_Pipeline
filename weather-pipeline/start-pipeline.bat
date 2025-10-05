@echo off
echo ============================================
echo   Starting Weather Data Pipeline (Windows)
echo ============================================

REM --- Start MongoDB ---
start "MongoDB" cmd /k "cd /d C:\Program Files\MongoDB\Server\8.0\bin && mongod.exe --dbpath C:\data\db"

REM --- Start Kafka Broker ---
start "Kafka Broker" cmd /k "cd /d C:\kafka_2.13-4.1.0 && bin\windows\kafka-server-start.bat config\server.properties"

REM --- Wait a few seconds for Kafka to start ---
timeout /t 10 >nul

REM --- Create Kafka Topics (idempotent: will error if already exist, safe to ignore) ---
cd /d C:\kafka_2.13-4.1.0
bin\windows\kafka-topics.bat --create --topic api-raw-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
bin\windows\kafka-topics.bat --create --topic api-processed-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

REM --- Start Kafka Streams App ---
start "Streams App" cmd /k "cd /d E:\Docker and Kafka\Assignment1\weather-pipeline\streams-app && C:\apache-maven-3.9.11\bin\mvn.cmd exec:java"

REM --- Start Producer ---
start "Producer" cmd /k "cd /d E:\Docker and Kafka\Assignment1\weather-pipeline\producer && python producer.py"

REM --- Start Consumer ---
start "Consumer" cmd /k "cd /d E:\Docker and Kafka\Assignment1\weather-pipeline\consumer && python consumer.py"

echo ============================================
echo   All components launched in separate windows
echo   Topics: api-raw-data, api-processed-data
echo   Check MongoDB Compass at mongodb://localhost:27017
echo ============================================
pause
