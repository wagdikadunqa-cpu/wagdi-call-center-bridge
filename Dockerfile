FROM python:3.12-slim
WORKDIR /app
COPY server.py audio.py wsproto.py ./
RUN mkdir -p data && useradd -m app && chown -R app data
USER app
EXPOSE 8080
CMD ["python3", "server.py"]
