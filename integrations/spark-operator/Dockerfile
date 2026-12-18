FROM docker.io/library/spark:4.0.0
USER root
RUN mkdir -p /etc/k8s-webhook-server/serving-certs /home/spark && \
    chown -R 185:185 /etc/k8s-webhook-server /home/spark
COPY --chmod=0755 spark-operator /usr/bin/spark-operator
COPY --chmod=0755 entrypoint.sh /usr/bin/entrypoint.sh
COPY LICENSE /usr/share/doc/spark-operator/LICENSE
USER 185:185
ENTRYPOINT ["/usr/bin/entrypoint.sh"]
