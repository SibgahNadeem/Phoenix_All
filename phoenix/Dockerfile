# Phoenix images. One Dockerfile, three targets:
#   docker build --target node      -t phoenix/node:latest .
#   docker build --target dashboard -t phoenix/dashboard:latest .
#   docker build --target tools     -t phoenix/tools:latest .      (workload-gen + healing-checker)
# NETTOOLS=1 installs iptables/iproute2(tc)/ping/iperf3 for fault injection inside the container
# (needs cap_add NET_ADMIN). Use --build-arg NETTOOLS=0 if your build host has no apt access.
FROM python:3.12-slim AS base
ARG NETTOOLS=1
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN if [ "$NETTOOLS" = "1" ]; then \
      apt-get update && apt-get install -y --no-install-recommends iptables iproute2 iputils-ping iperf3 curl \
      && rm -rf /var/lib/apt/lists/*; fi
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY phoenix ./phoenix

FROM base AS node
VOLUME ["/data"]
ENTRYPOINT ["python", "-m", "phoenix.main"]

FROM base AS dashboard
EXPOSE 8080
ENTRYPOINT ["python", "-m", "phoenix.dashboard.server"]

FROM base AS tools
RUN mkdir -p /results
ENTRYPOINT ["python", "-m"]
CMD ["phoenix.workload_cli", "--help"]
