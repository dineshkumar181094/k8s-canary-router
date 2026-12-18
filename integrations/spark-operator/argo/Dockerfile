ARG BASE=scratch
FROM ${BASE}
COPY --chmod=0755 bridge /usr/bin/bridge
USER 185:185
ENTRYPOINT ["/usr/bin/bridge"]
