# Cooja/Contiki-NG image for the WSN side (plan §2.3).
# Build from the repo root: docker build -f docker/cooja.Dockerfile -t wsn-mqtt-cooja .
FROM contiker/contiki-ng

USER root
# `ip` for checking tun0 and adding routes (the base image only has ifconfig)
RUN apt-get update \
 && apt-get install -y --no-install-recommends iproute2 \
 && rm -rf /var/lib/apt/lists/*

# Gradle cache dir owned by `user`, so a named volume mounted here inherits it
RUN mkdir -p /home/user/.gradle && chown user:user /home/user/.gradle

COPY docker/cooja-start.sh /usr/local/bin/cooja-start.sh

# ENTRYPOINT stays remap-user.sh: it fixes the uid and runs our CMD as `user`.
CMD ["/usr/local/bin/cooja-start.sh"]
