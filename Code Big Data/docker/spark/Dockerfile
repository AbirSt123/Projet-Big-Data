# docker/spark/Dockerfile
FROM bde2020/spark-master:3.3.0-hadoop3.3

COPY start-spark.sh /start-spark.sh
RUN chmod +x /start-spark.sh

CMD ["/start-spark.sh"]
