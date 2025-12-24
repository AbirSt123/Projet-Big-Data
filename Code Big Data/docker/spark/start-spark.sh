# docker/spark/start-spark.sh
#!/bin/bash
/spark/sbin/start-master.sh
/spark/sbin/start-worker.sh spark://spark:7077
tail -f /dev/null
