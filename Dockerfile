FROM apache/spark:3.4.2

USER root

# Install compat lib for some older native libs if needed, though usually spark images are fine.
# We will rely on --packages to fetch Hudi, or we could download it here.
# For simplicity and caching, let's download the jar.

ENV HUDI_VERSION=0.14.0
ENV SPARK_VERSION=3.4
ENV SCALA_VERSION=2.12

# Download Hudi Spark Bundle
RUN curl -L https://repo1.maven.org/maven2/org/apache/hudi/hudi-spark${SPARK_VERSION}-bundle_${SCALA_VERSION}/${HUDI_VERSION}/hudi-spark${SPARK_VERSION}-bundle_${SCALA_VERSION}-${HUDI_VERSION}.jar -o /opt/spark/jars/hudi-spark-bundle.jar

# Set working directory
WORKDIR /app

# Default command
CMD ["/opt/spark/bin/spark-submit", "--class", "SchemaEvolutionTest", "--master", "local[*]", "/app/target/scala-2.12/schema-evolution-test_2.12-0.1.0.jar"]
