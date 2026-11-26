FROM python:3.11-slim
WORKDIR /app
COPY config.py demo.py peer.py peerProcess.py protocol.py data_manager.py peer_logging.py /app/
ENTRYPOINT ["python", "/app/peerProcess.py"]
